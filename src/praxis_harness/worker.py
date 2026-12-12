"""Worker lifecycle: register a generation, renew the heartbeat lease, serve /v1/worker."""

import asyncio
import contextlib
import hmac
import json
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from praxis.executors.protocol import ExecutionRequest
from praxis.remote.asgi import WorkerApplication
from praxis.remote.heartbeat import WorkerCapabilities
from praxis.kernel.secrets import SecretProvider
from praxis.observability.redaction import RedactionPolicy
from praxis.remote.node import WorkerNode
from praxis.remote.secrets import WorkerSecrets
from praxis.remote.workers import Worker
from praxis.storage.sqlite import SQLiteStore
from praxis.transport.http import JSONTransport, TransportError
from praxis.workspaces.local import LocalWorkspaces

from praxis_harness.bridge import Connector
from praxis_harness.executor import AgentExecutor
from praxis_harness.fence import Fence
from praxis_harness.model import Model

WORKER_FEATURES = frozenset({"dispatch", "events", "results", "cancel", "reconnect"})


class HarnessWorker:
    """One worker incarnation.

    ``registry`` reaches the Praxis ``RegistryRPC``. A restart re-registers with
    ``replace_generation``, which makes Praxis bump the generation and fence the previous
    incarnation. The local fence is revoked when the registry rejects a heartbeat (403/409, e.g.
    ``stale_worker_generation``) or when no heartbeat succeeds for ``lease_seconds``.
    """

    def __init__(self, worker_id: str, data_dir: Path, registry: JSONTransport, kernel_token: str,
                 model_for: Callable[[ExecutionRequest], Model | None], *, capacity: int = 1, locality: str = "",
                 heartbeat_seconds: float = 5.0, lease_seconds: float = 30.0,
                 clock: Callable[[], float] = time.monotonic, connectors: dict[str, Connector] | None = None,
                 secret_provider: SecretProvider | None = None, secret_bindings: dict[str, str] | None = None):
        if not kernel_token:
            raise ValueError("kernel_token_required")
        if not 0 < heartbeat_seconds < lease_seconds:
            raise ValueError("heartbeat_must_be_shorter_than_lease")
        self.worker_id = worker_id
        self.data_dir = data_dir
        self.registry = registry
        self.kernel_token = kernel_token
        self.model_for = model_for
        self.capacity = capacity
        self.locality = locality
        self.heartbeat_seconds = heartbeat_seconds
        self.lease_seconds = lease_seconds
        self.clock = clock
        self.connectors = dict(connectors or {})
        self.redaction = RedactionPolicy()
        self.secrets = WorkerSecrets(secret_provider, self.redaction) if secret_provider is not None else None
        self.secret_bindings = dict(secret_bindings or {})
        self.incarnation = uuid.uuid4().hex
        self.sequence = 0
        self.renewed_at = 0.0
        self.worker: Worker | None = None
        self.fence: Fence | None = None
        self.executor: AgentExecutor | None = None
        self.node: WorkerNode | None = None
        self._task: asyncio.Task[None] | None = None

    @property
    def state_file(self) -> Path:
        return self.data_dir / "generation.json"

    async def register(self) -> Worker:
        self.data_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        previous = json.loads(self.state_file.read_text()) if self.state_file.exists() else None
        body: dict[str, Any] = {"operation": "register", "worker_id": self.worker_id,
                                "incarnation": self.incarnation, "protocol_version": 1}
        if previous is not None and previous.get("worker_id") == self.worker_id:
            body["replace_generation"] = previous["generation"]
        reply = await self.registry.request("POST", "/v1/worker", body)
        worker = Worker(**reply["worker"])
        if worker.worker_id != self.worker_id or worker.incarnation != self.incarnation:
            raise ValueError("registry_identity_mismatch")
        self.state_file.write_text(json.dumps({"worker_id": worker.worker_id, "generation": worker.generation}))
        self.worker = worker
        self.fence = Fence(worker.generation)
        workspaces = LocalWorkspaces(self.data_dir / "workspaces")
        self.executor = AgentExecutor(workspaces, self.fence, self.model_for, connectors=self.connectors,
                                      secret_bindings=self.secret_bindings, redaction=self.redaction)
        self.node = WorkerNode(worker, SQLiteStore(self.data_dir / "worker.db"), workspaces,
                               {self.executor.name: self.executor}, self._authenticate,
                               secrets=self.secrets, redaction=self.redaction)
        self.renewed_at = self.clock()
        return worker

    def _authenticate(self, credential: str) -> bool:
        return hmac.compare_digest(credential.encode(), f"Bearer {self.kernel_token}".encode())

    def capabilities(self) -> WorkerCapabilities:
        assert self.executor is not None
        capacity = 0 if self.fence is None or self.fence.revoked else self.capacity
        return WorkerCapabilities((self.executor.descriptor,), frozenset({"local"}), capacity,
                                  self.locality, WORKER_FEATURES)

    async def heartbeat(self) -> bool:
        """Renew the lease once. Returns False once the fence is revoked."""
        if self.worker is None or self.fence is None:
            raise RuntimeError("worker_not_registered")
        if self.fence.revoked:
            return False
        self.sequence += 1
        try:
            await self.registry.request("POST", "/v1/worker", {
                "operation": "heartbeat", "worker_id": self.worker.worker_id, "generation": self.worker.generation,
                "sequence": self.sequence, "capabilities": json.loads(self.capabilities().to_json())})
            self.renewed_at = self.clock()
        except TransportError as exc:
            if exc.status in (403, 409):
                self.fence.revoke("registry_rejected_heartbeat")
            elif self.clock() - self.renewed_at >= self.lease_seconds:
                self.fence.revoke("lease_expired")
        return not self.fence.revoked

    async def run_heartbeats(self) -> None:
        while await self.heartbeat():
            await asyncio.sleep(self.heartbeat_seconds)

    def app(self) -> WorkerApplication:
        if self.node is None:
            raise RuntimeError("worker_not_registered")
        return WorkerApplication(self.node)

    def start_heartbeats(self) -> None:
        self._task = asyncio.create_task(self.run_heartbeats())

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        if self.fence is not None:
            self.fence.revoke("worker_stopped")
