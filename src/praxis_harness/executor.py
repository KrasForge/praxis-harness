"""Agent executor with hard cancel: the run task owns the model stream and every sandbox child."""

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any

from praxis.executors.features import ExecutorFeatures
from praxis.executors.outcomes import Outcome, OutcomeStatus
from praxis.executors.protocol import Checkpoint, CheckpointResult, ControlResult, ExecutionRequest
from praxis.observability.redaction import RedactionPolicy
from praxis.workspaces.local import LocalWorkspaces
from praxis.workspaces.protocol import WorkspaceHandle

from praxis_harness.authority import GrantView
from praxis_harness.bridge import Bridge, Connector
from praxis_harness.fence import Fence, FenceRevoked
from praxis_harness.model import Model
from praxis_harness.prefix import PrefixMutation
from praxis_harness.sandbox import Sandbox
from praxis_harness.tools import TOOL_SCHEMAS, ToolError, WorkspaceTools

SYSTEM_PROMPT = ("You are a Praxis worker. Complete the objective using the workspace tools. "
                 "Work only inside the staging workspace; your result is verified independently before it is committed.")
CANCEL_GRACE_S = 0.2


def _loop_running() -> bool:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return False
    return True


class AgentExecutor:
    """Praxis ``Executor`` running a tool-using model loop inside the staging Workspace.

    Advertises ``cancel``, ``streaming`` and ``isolation``. ``cancel`` SIGKILLs every Bubblewrap
    child and cancels the run task, which aborts the in-flight model request; it returns once the
    task has finished or ``CANCEL_GRACE_S`` has passed. Fence revocation cancels every attempt.
    """

    name = "harness"

    def __init__(self, workspaces: LocalWorkspaces, fence: Fence, model_for: Callable[[ExecutionRequest], Model | None],
                 *, max_turns: int = 32, max_output: int = 64 * 1024,
                 sandbox_for: Callable[[ExecutionRequest, Any], Sandbox] | None = None,
                 connectors: dict[str, Connector] | None = None, secret_bindings: dict[str, str] | None = None,
                 redaction: RedactionPolicy | None = None):
        self.workspaces = workspaces
        self.fence = fence
        self.model_for = model_for
        self.max_turns = max_turns
        self.max_output = max_output
        self.secret_bindings = dict(secret_bindings or {})
        self.redaction = redaction or RedactionPolicy()
        self.secrets: Callable[[ExecutionRequest, dict[str, str]], dict[str, str]] | None = None
        self.sandbox_for = sandbox_for or (lambda request, path: Sandbox(
            path, network=GrantView.from_json(request.authority_json).allows_network(),
            environment=self._secret_environment(request)))
        self.connectors = dict(connectors or {})
        self.reporter: Callable[[str, str, dict[str, int]], None] | None = None
        self.requester: Callable[[str, str, dict[str, Any]], Awaitable[dict[str, Any]]] | None = None
        self.requests: dict[str, ExecutionRequest] = {}
        self.tasks: dict[str, asyncio.Task[Outcome]] = {}
        self.sandboxes: dict[str, Sandbox] = {}
        self.cancelled: set[str] = set()
        self.usage: dict[str, list[dict[str, int]]] = {}
        fence.on_revoke(self._revoked)

    @property
    def descriptor(self) -> ExecutorFeatures:
        return ExecutorFeatures(self.name, frozenset({"cancel", "streaming", "isolation", "resource_reporting"}))

    def bind_secrets(self, resolver: Callable[[ExecutionRequest, dict[str, str]], dict[str, str]]) -> None:
        """Praxis ``SecretConsumer``: granted secrets reach sandboxed commands, nothing else."""
        self.secrets = resolver

    def _secret_environment(self, request: ExecutionRequest) -> dict[str, str]:
        if self.secrets is None or not self.secret_bindings:
            return {}
        return self.secrets(request, self.secret_bindings)

    def bind_kernel_requests(self, requester: Callable[[str, str, dict[str, Any]], Awaitable[dict[str, Any]]]) -> None:
        """Praxis ``KernelRequests``: delegate_subprocess asks the kernel for a child process."""
        self.requester = requester

    def bind_usage_reporter(self, reporter: Callable[[str, str, dict[str, int]], None]) -> None:
        """Praxis ``UsageReporting``: per-turn usage goes to the kernel as ``worker.usage`` events."""
        self.reporter = reporter

    async def start(self, request: ExecutionRequest) -> ControlResult:
        if request.attempt_id in self.requests:
            same = self.requests[request.attempt_id] == request
            return ControlResult(True, same, "duplicate" if same else "identity_conflict")
        if self.fence.revoked:
            return ControlResult(True, False, "worker_fenced")
        handle = WorkspaceHandle(request.workspace_id, request.process_id, "local")
        path = self.workspaces.path_for(handle, request.process_id)
        if request.workspace_path.resolve() != path:
            return ControlResult(True, False, "workspace_mismatch")
        try:
            grants = GrantView.from_json(request.authority_json)
        except ValueError:
            return ControlResult(True, False, "invalid_authority_view")
        model = self.model_for(request)
        if model is None:
            return ControlResult(True, False, "model_unavailable")
        try:
            sandbox = self.sandbox_for(request, path)
            sandbox.command(["true"])  # fail closed when Bubblewrap is unavailable
        except ValueError as exc:
            reason = str(exc) if str(exc).startswith(("secret_", "invalid_secret")) else "isolation_unavailable"
            return ControlResult(True, False, reason)
        self.requests[request.attempt_id] = request
        self.sandboxes[request.attempt_id] = sandbox
        bridge = Bridge(self.connectors, grants, path, self.fence) if self.connectors else None
        async def delegate(arguments: dict[str, Any]) -> dict[str, Any]:
            return await self._delegate(request.attempt_id, arguments)
        tools = WorkspaceTools(path, sandbox, self.fence, bridge, delegate if self.requester else None)
        self.tasks[request.attempt_id] = asyncio.create_task(self._run(request, model, tools))
        return ControlResult(True, True, "started")

    async def _run(self, request: ExecutionRequest, model: Model, tools: WorkspaceTools) -> Outcome:
        messages: list[dict[str, Any]] = [{"role": "user", "content": json.dumps(
            {"objective": request.spec.objective, "inputs": request.spec.inputs}, sort_keys=True)}]
        try:
            for _ in range(self.max_turns):
                self.fence.check()
                turn = await model.complete(SYSTEM_PROMPT, TOOL_SCHEMAS, messages)
                self.usage.setdefault(request.attempt_id, []).append(dict(turn.usage))
                self._report(request.attempt_id, turn.usage, len(turn.tool_calls))
                messages.append({"role": "assistant", "content": turn.text,
                                 "tool_calls": [{"call_id": c.call_id, "name": c.name, "arguments": c.arguments}
                                                for c in turn.tool_calls]})
                if not turn.tool_calls:
                    return Outcome(OutcomeStatus.COMPLETED, "harness_completed",
                                   stdout=self.redaction.scrub(turn.text[: self.max_output]))
                for call in turn.tool_calls:
                    try:
                        content = await tools.call(call.name, call.arguments)
                    except ToolError as exc:
                        content = json.dumps({"error": exc.code})
                    content = self.redaction.scrub(content)  # a printed secret never reaches the model
                    messages.append({"role": "tool", "call_id": call.call_id, "name": call.name, "content": content})
            return Outcome(OutcomeStatus.PARTIAL, "harness_turn_limit")
        except PrefixMutation as exc:
            tools.sandbox.kill_all()
            return Outcome(OutcomeStatus.FAILED, "prompt_prefix_mutated", stderr=exc.where)
        except FenceRevoked as exc:
            return Outcome(OutcomeStatus.PARTIAL, "worker_fenced", stderr=exc.reason)
        except asyncio.CancelledError:
            tools.sandbox.kill_all()
            if self.fence.revoked:
                return Outcome(OutcomeStatus.PARTIAL, "worker_fenced", stderr=self.fence.reason or "")
            return Outcome(OutcomeStatus.CANCELLED, "harness_cancelled")
        except Exception:
            tools.sandbox.kill_all()
            return Outcome(OutcomeStatus.UNAVAILABLE, "harness_model_error", retryable=True)
        finally:
            if tools.bridge is not None:
                try:
                    await tools.bridge.aclose()
                except BaseException:  # noqa: BLE001 - closing must not mask the outcome
                    pass

    def _report(self, attempt_id: str, usage: dict[str, int], tool_calls: int) -> None:
        if self.reporter is None:
            return
        cache_read = usage.get("cache_read_input_tokens", 0)
        cache_write = usage.get("cache_creation_input_tokens", 0)
        values = {"tokens": usage.get("input_tokens", 0) + usage.get("output_tokens", 0) + cache_read + cache_write,
                  "tool_calls": tool_calls, "cache_read_input_tokens": cache_read,
                  "cache_creation_input_tokens": cache_write}
        try:
            self.reporter(attempt_id, f"turn-{len(self.usage[attempt_id])}", values)
        except ValueError:
            pass  # not running under a Praxis worker node (or already terminal)

    async def _delegate(self, attempt_id: str, arguments: dict[str, Any]) -> dict[str, Any]:
        """Ask the kernel for a child process. Only the verified summary comes back to the transcript."""
        assert self.requester is not None
        objective, inputs = arguments.get("objective"), arguments.get("inputs", {})
        if not isinstance(objective, str) or not objective.strip() or not isinstance(inputs, dict):
            raise ToolError("invalid_delegation")
        capabilities = []
        for raw in arguments.get("capabilities", []):
            parts = raw.split(":", 2) if isinstance(raw, str) else []
            if len(parts) != 3 or not all(parts):
                raise ToolError("invalid_capability")  # "<resource>:<action[,action]>:<scope>"
            capabilities.append({"resource": parts[0], "actions": parts[1].split(","), "scope": parts[2]})
        self.fence.check()
        reply = await self.requester(attempt_id, "spawn", {
            "objective": objective, "inputs": inputs, "capabilities": capabilities,
            "budget_fraction": arguments.get("budget_fraction", 0.25)})
        if "error" in reply:
            raise ToolError(str(reply["error"]))
        keep = ("child_id", "state", "approved", "summary", "artifacts") if reply.get("approved") else \
            ("child_id", "state", "approved", "reason")
        return {key: reply[key] for key in keep if key in reply}

    def cache_summary(self, attempt_id: str) -> dict[str, int]:
        """Summed provider usage for an attempt, in the four normalized keys."""
        total: dict[str, int] = {}
        for usage in self.usage.get(attempt_id, []):
            for key, value in usage.items():
                total[key] = total.get(key, 0) + value
        return total

    async def collect_result(self, attempt_id: str) -> Outcome:
        task = self.tasks.get(attempt_id)
        if task is None:
            return Outcome(OutcomeStatus.UNAVAILABLE, "attempt_not_found")
        return await asyncio.shield(task)

    async def cancel(self, attempt_id: str) -> ControlResult:
        task = self.tasks.get(attempt_id)
        if task is None:
            return ControlResult(True, False, "attempt_not_found")
        if task.done():
            return ControlResult(True, False, "already_terminal")
        self.cancelled.add(attempt_id)
        self._abort(attempt_id)
        await asyncio.wait({task}, timeout=CANCEL_GRACE_S)
        return ControlResult(True, True, "cancelled")

    def _abort(self, attempt_id: str) -> None:
        self.sandboxes[attempt_id].kill_all()
        self.tasks[attempt_id].cancel()

    def _revoked(self, reason: str) -> None:
        current = asyncio.current_task() if _loop_running() else None
        for attempt_id, task in self.tasks.items():
            if task.done():
                continue
            if task is current:
                # Revoked from inside this run: its next fence check ends it with worker_fenced.
                self.sandboxes[attempt_id].kill_all()
            else:
                self._abort(attempt_id)

    async def signal(self, attempt_id: str, signal: str) -> ControlResult:
        return ControlResult(False, False, "signal_unavailable")

    async def checkpoint(self, attempt_id: str) -> CheckpointResult:
        return CheckpointResult(ControlResult(False, False, "checkpoint_unavailable"))

    async def restore(self, request: ExecutionRequest, checkpoint: Checkpoint) -> ControlResult:
        return ControlResult(False, False, "restore_unavailable")
