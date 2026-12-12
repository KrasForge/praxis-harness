import asyncio
import json

from praxis.executors.outcomes import OutcomeStatus
from praxis.kernel.authority import Authority
from praxis.kernel.capabilities import Resource
from praxis.kernel.runtime import Kernel
from praxis.kernel.spec import ProcessSpec
from praxis.remote.asgi import WorkerApplication
from praxis.remote.delegation import ChildDelegation
from praxis.remote.heartbeat import Heartbeats, RegistryRPC
from praxis.remote.placement import DistributedScheduler, WorkerPlacement, WorkerPlacementPolicy
from praxis.remote.workers import WorkerRegistry
from praxis.storage.sqlite import SQLiteStore
from praxis.workspaces.local import LocalWorkspaces

from praxis_harness.model import ModelTurn, ScriptedModel, ToolCall
from praxis_harness.worker import HarnessWorker

from conftest import ASGITransport, requires_bwrap

pytestmark = requires_bwrap


def run(tmp_path, delegate_arguments, parent_grants=()):
    store = SQLiteStore(tmp_path / "kernel.db")
    registry = WorkerRegistry(store, lambda credential, worker_id: "operator" if credential == "Bearer reg" else None)
    heartbeats = Heartbeats(registry, ttl_seconds=60)
    models = {}

    def model_for(request):
        if request.spec.objective == "parent":
            models["parent"] = ScriptedModel([
                ModelTurn(tool_calls=(ToolCall("1", "delegate_subprocess", delegate_arguments),)),
                ModelTurn(text="parent done")])
        else:
            models["child"] = ScriptedModel([ModelTurn(text="child read 20 papers; 3 are relevant")])
        return models["parent" if request.spec.objective == "parent" else "child"]

    worker = HarnessWorker("harness-1", tmp_path / "worker", ASGITransport(WorkerApplication(RegistryRPC(heartbeats)), "reg"),
                           "kernel", model_for, capacity=2, heartbeat_seconds=0.05, lease_seconds=5)
    kernel = Kernel(store, LocalWorkspaces(tmp_path / "controller"), {},
                    authority=Authority(execution_defaults=frozenset({"harness"})))
    policy = WorkerPlacementPolicy("harness", required_features=frozenset({"cancel"}))

    async def go():
        await worker.register()
        assert await worker.heartbeat()
        scheduler = DistributedScheduler(kernel, WorkerPlacement(heartbeats), lambda w: ASGITransport(worker.app(), "kernel"))
        scheduler.request_handler = ChildDelegation(scheduler, lambda child_id: policy).handle
        parent = kernel.create(ProcessSpec("parent", "harness", budget={"tokens": 100_000}))
        for resource, actions, scope in parent_grants:
            kernel.authority.issue(parent.process_id, resource, frozenset(actions), scope)
        outcome = await scheduler.run(parent.process_id, policy)
        return kernel, parent, outcome
    kernel, parent, outcome = asyncio.run(go())
    tool_result = json.loads(models["parent"].calls[1][-1]["content"])
    return kernel, parent, outcome, tool_result, models


def test_the_parent_transcript_gets_only_the_verified_child_summary(tmp_path):
    kernel, parent, outcome, result, models = run(
        tmp_path, {"objective": "child", "capabilities": ["network:connect:api.openalex.org"], "budget_fraction": 0.5},
        parent_grants=[(Resource.NETWORK, ["connect"], "*.openalex.org")])
    assert outcome.status == OutcomeStatus.COMPLETED
    assert set(result) == {"child_id", "state", "approved", "summary", "artifacts"}
    assert result["approved"] is True and result["summary"] == "child read 20 papers; 3 are relevant"
    child = kernel.processes[result["child_id"]]
    assert child.parent_id == parent.process_id and child.spec.budget == {"tokens": 50_000}
    network = [c for c in kernel.authority.view(child.process_id) if c.resource == Resource.NETWORK]
    assert [c.scope for c in network] == ["api.openalex.org"]
    assert "child read 20 papers" not in json.dumps(models["parent"].calls[0])  # nothing leaked before the reply


def test_privilege_escalation_fails_closed_at_the_kernel(tmp_path):
    kernel, parent, outcome, result, _ = run(
        tmp_path, {"objective": "child", "capabilities": ["secret:read:prod-db-password"]},
        parent_grants=[(Resource.NETWORK, ["connect"], "*")])
    assert result == {"error": "delegation_widens_authority"}
    assert [p for p in kernel.processes.values() if p.parent_id == parent.process_id] == []
    assert outcome.status == OutcomeStatus.COMPLETED


def test_malformed_capability_strings_never_reach_the_kernel(tmp_path):
    _, parent, _, result, _ = run(tmp_path, {"objective": "child", "capabilities": ["network-connect"]})
    assert result == {"error": "invalid_capability"}
