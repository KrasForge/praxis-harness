"""Workspace primitives: ``workspace_exec`` (Bubblewrap) and ``workspace_fs`` (confined file ops)."""

import hashlib
import json
from pathlib import Path
from typing import Any

from praxis_harness.fence import Fence
from praxis_harness.sandbox import Sandbox

MAX_READ = 256 * 1024
MAX_WRITE = 4 * 1024 * 1024

TOOL_SCHEMAS: list[dict[str, Any]] = [
    {"name": "workspace_exec",
     "description": "Run a command (argv) inside the sandboxed staging workspace. No network unless granted.",
     "input_schema": {"type": "object", "additionalProperties": False, "required": ["argv"], "properties": {
         "argv": {"type": "array", "items": {"type": "string"}, "minItems": 1},
         "timeout_s": {"type": "number", "minimum": 1, "maximum": 600}}}},
    {"name": "workspace_fs",
     "description": "Read, write, hash or list files in the staging workspace (paths are workspace-relative).",
     "input_schema": {"type": "object", "additionalProperties": False, "required": ["op", "path"], "properties": {
         "op": {"type": "string", "enum": ["read", "write", "hash", "list"]},
         "path": {"type": "string"},
         "content": {"type": "string"}}}},
]


class ToolError(ValueError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


class WorkspaceTools:
    def __init__(self, workspace: Path, sandbox: Sandbox, fence: Fence):
        self.workspace = workspace.resolve()
        self.sandbox = sandbox
        self.fence = fence

    async def call(self, name: str, arguments: dict[str, Any]) -> str:
        self.fence.check()
        if name == "workspace_exec":
            return await self._exec(arguments)
        if name == "workspace_fs":
            return self._fs(arguments)
        raise ToolError("unknown_tool")

    async def _exec(self, arguments: dict[str, Any]) -> str:
        argv = arguments.get("argv")
        timeout = arguments.get("timeout_s", 60)
        if not isinstance(argv, list) or not argv or any(not isinstance(a, str) for a in argv):
            raise ToolError("invalid_argv")
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not 1 <= timeout <= 600:
            raise ToolError("invalid_timeout")
        result = await self.sandbox.run(argv, timeout=float(timeout))
        return json.dumps({"exit_code": result.exit_code, "stdout": result.stdout, "stderr": result.stderr,
                           "timed_out": result.timed_out, "truncated": result.truncated})

    def _resolve(self, raw: Any) -> Path:
        if not isinstance(raw, str) or not raw or "\x00" in raw or Path(raw).is_absolute():
            raise ToolError("invalid_path")
        target = (self.workspace / raw).resolve()
        if target != self.workspace and self.workspace not in target.parents:
            raise ToolError("path_outside_workspace")
        return target

    def _fs(self, arguments: dict[str, Any]) -> str:
        op = arguments.get("op")
        target = self._resolve(arguments.get("path"))
        if op == "read":
            if not target.is_file():
                raise ToolError("not_a_file")
            data = target.read_bytes()
            return json.dumps({"content": data[:MAX_READ].decode(errors="replace"), "bytes": len(data),
                               "truncated": len(data) > MAX_READ})
        if op == "hash":
            if not target.is_file():
                raise ToolError("not_a_file")
            return json.dumps({"sha256": hashlib.sha256(target.read_bytes()).hexdigest()})
        if op == "list":
            if not target.is_dir():
                raise ToolError("not_a_directory")
            return json.dumps(sorted(p.name + ("/" if p.is_dir() else "") for p in target.iterdir()))
        if op == "write":
            content = arguments.get("content")
            if not isinstance(content, str) or len(content.encode()) > MAX_WRITE:
                raise ToolError("invalid_content")
            self.fence.check()  # never write after this worker generation was superseded
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content)
            return json.dumps({"written": len(content.encode())})
        raise ToolError("invalid_op")
