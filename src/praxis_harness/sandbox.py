"""Bubblewrap confinement for workspace commands, scoped to one staging Workspace."""

import asyncio
import contextlib
import os
import signal
from dataclasses import dataclass
from pathlib import Path

from praxis.executors.isolation import LinuxIsolation


# The only variables a sandboxed command sees, plus explicitly granted secret bindings. The worker's
# own environment (kernel/registry tokens, provider API keys) never crosses into the sandbox.
BASE_ENV = {"PATH": "/usr/local/bin:/usr/bin:/bin", "HOME": "/tmp", "LANG": "C.UTF-8", "TMPDIR": "/tmp"}


@dataclass(frozen=True)
class ExecResult:
    exit_code: int | None
    stdout: str
    stderr: str
    timed_out: bool = False
    truncated: bool = False


class Sandbox:
    """Runs argv under Praxis's ``LinuxIsolation`` (empty root, read-only runtime mounts,
    private ``/tmp``, all namespaces unshared) with the workspace as the only writable bind.

    The network stays unshared unless ``network`` is set, which the executor does only when
    the process holds a Praxis ``network`` capability. Every child starts in its own session,
    so ``kill_all`` can SIGKILL the whole process group.
    """

    def __init__(self, workspace: Path, *, network: bool = False, isolation: LinuxIsolation | None = None,
                 output_limit: int = 64 * 1024, environment: dict[str, str] | None = None):
        self.workspace = workspace.resolve()
        self.network = network
        self.isolation = isolation or LinuxIsolation()
        self.output_limit = output_limit
        self.environment = {**BASE_ENV, **(environment or {})}
        self._running: set[asyncio.subprocess.Process] = set()

    def command(self, argv: list[str]) -> list[str]:
        if not argv or any(not isinstance(a, str) or "\x00" in a for a in argv):
            raise ValueError("invalid_argv")
        command = self.isolation.command(argv, self.workspace)
        if self.network:
            command.insert(command.index("--unshare-all") + 1, "--share-net")
        return command

    async def run(self, argv: list[str], *, timeout: float = 60.0, stdin: bytes | None = None) -> ExecResult:
        process = await asyncio.create_subprocess_exec(
            *self.command(argv), stdin=asyncio.subprocess.PIPE if stdin is not None else asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, start_new_session=True,
            env=dict(self.environment))
        self._running.add(process)
        try:
            try:
                out, err = await asyncio.wait_for(process.communicate(stdin), timeout)
            except TimeoutError:
                self._kill(process)
                out, err = await process.communicate()
                return self._result(None, out, err, timed_out=True)
            return self._result(process.returncode, out, err)
        except BaseException:
            self._kill(process)
            raise
        finally:
            self._running.discard(process)

    def _result(self, code: int | None, out: bytes, err: bytes, *, timed_out: bool = False) -> ExecResult:
        truncated = len(out) > self.output_limit or len(err) > self.output_limit
        return ExecResult(code, out[: self.output_limit].decode(errors="replace"),
                          err[: self.output_limit].decode(errors="replace"), timed_out, truncated)

    @staticmethod
    def _kill(process: asyncio.subprocess.Process) -> None:
        if process.returncode is None:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(process.pid, signal.SIGKILL)

    @property
    def running(self) -> tuple[int, ...]:
        return tuple(p.pid for p in self._running if p.returncode is None)

    def kill_all(self) -> None:
        for process in list(self._running):
            self._kill(process)
