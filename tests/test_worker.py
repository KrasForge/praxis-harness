import asyncio

from praxis.executors.outcomes import OutcomeStatus
from praxis.executors.protocol import ExecutionRequest
from praxis.executors.remote import RemoteExecutor
from praxis.kernel.spec import ProcessSpec
from praxis.remote.asgi import WorkerApplication
from praxis.remote.heartbeat import Heartbeats, RegistryRPC
from praxis.remote.workers import WorkerRegistry
from praxis.storage.sqlite import SQLiteStore
from praxis.workspaces.local import LocalWorkspaces

from praxis_harness.model import ModelTurn, ScriptedModel, ToolCall
from praxis_harness.worker import HarnessWorker

from conftest import ASGITransport, requires_bwrap

pytestmark = requires_bwrap


def registry(tmp_path):
    store = SQLiteStore(tmp_path / "kernel.db")
    workers = WorkerRegistry(store, lambda credential, worker_id: "operator" if credential == "Bearer reg" else None)
    heartbeats = Heartbeats(workers)
    return workers, heartbeats, ASGITransport(WorkerApplication(RegistryRPC(heartbeats)), "reg")


def harness(tmp_path, transport, model_for):
    return HarnessWorker("harness-1", tmp_path / "worker", transport, "kernel", model_for,
                         heartbeat_seconds=0.05, lease_seconds=1)


def kernel_side(tmp_path, worker, node_app):
    controller = LocalWorkspaces(tmp_path / "controller")
    handle = controller.create("p")
    path = controller.path_for(handle, "p")
    adapter = RemoteExecutor(worker, "harness", controller, ASGITransport(node_app, "kernel"),
                             features=frozenset({"cancel"}))
    request = ExecutionRequest("p", "a", ProcessSpec("write result.txt", "remote"), handle.workspace_id, path)
    return adapter, request, path


def test_handshake_advertises_cancel_streaming_isolation_and_runs_end_to_end(tmp_path):
    workers, heartbeats, transport = registry(tmp_path)
    model = ScriptedModel([ModelTurn(tool_calls=(ToolCall("1", "workspace_fs",
                                                          {"op": "write", "path": "result.txt", "content": "42"}),)),
                           ModelTurn(text="wrote result.txt")])
    worker = harness(tmp_path, transport, lambda request: model)

    async def go():
        registered = await worker.register()
        assert await worker.heartbeat()
        adapter, request, path = kernel_side(tmp_path, registered, worker.app())
        assert (await adapter.start(request)).applied
        return await adapter.collect_result("a"), path, adapter
    outcome, path, adapter = asyncio.run(go())
    advertised = heartbeats.available()["harness-1"]
    assert advertised.executors[0].name == "harness"
    assert advertised.executors[0].features == {"cancel", "streaming", "isolation"}
    assert "cancel" in advertised.features
    assert adapter.descriptor.features >= {"cancel", "streaming"}
    assert outcome.status == OutcomeStatus.COMPLETED and outcome.stdout == "wrote result.txt"
    assert (path / "result.txt").read_text() == "42"


def test_kernel_cancel_reaches_the_worker(tmp_path):
    _, _, transport = registry(tmp_path)
    model = ScriptedModel([ModelTurn(tool_calls=(ToolCall("1", "workspace_exec", {"argv": ["sleep", "30"]}),))])
    worker = harness(tmp_path, transport, lambda request: model)

    async def go():
        registered = await worker.register()
        adapter, request, _ = kernel_side(tmp_path, registered, worker.app())
        await adapter.start(request)
        while not (worker.executor and worker.executor.sandboxes.get("a") and worker.executor.sandboxes["a"].running):
            await asyncio.sleep(0.01)
        control = await adapter.cancel("a")
        return control, await adapter.collect_result("a")
    control, outcome = asyncio.run(go())
    assert control.applied
    assert outcome.status == OutcomeStatus.CANCELLED


def test_a_superseded_generation_cannot_publish(tmp_path):
    workers, heartbeats, transport = registry(tmp_path)
    gate = asyncio.Event()

    class WaitingModel:
        async def complete(self, system, tools, messages):
            await gate.wait()
            return ModelTurn(tool_calls=(ToolCall("1", "workspace_fs",
                                                  {"op": "write", "path": "result.txt", "content": "stale"}),))

    old = harness(tmp_path, transport, lambda request: WaitingModel())

    async def go():
        stale = await old.register()
        assert await old.heartbeat()
        adapter, request, path = kernel_side(tmp_path, stale, old.app())
        adapter.generation_current = lambda: workers.load("harness-1").generation == stale.generation
        await adapter.start(request)
        # The worker restarts elsewhere: a new incarnation replaces generation 1.
        new = harness(tmp_path, transport, lambda request: None)
        replacement = await new.register()
        assert replacement.generation == stale.generation + 1
        assert not await old.heartbeat()          # registry rejects the stale generation
        gate.set()
        outcome = await adapter.collect_result("a")
        return outcome, path, old.fence.reason, heartbeats.available()
    outcome, path, reason, available = asyncio.run(go())
    assert reason == "registry_rejected_heartbeat"
    assert outcome.status == OutcomeStatus.PARTIAL and outcome.reason == "remote_generation_fenced"
    assert not (path / "result.txt").exists()
    assert "harness-1" not in available or available["harness-1"].capacity == 0
