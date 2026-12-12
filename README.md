# praxis-harness

The agent harness for [Praxis](https://github.com/KrasForge/Praxis). It runs model-driven agent processes as Praxis RemoteExecutor workers.

It is a separate repository so that Praxis keeps zero runtime dependencies outside the Python 3.11–3.14 standard library. The parts that need more live here:

- containerization and Bubblewrap confinement profiles;
- MCP stdio/HTTP connection pools;
- streaming model-provider transports.

## Planned scope

- **HARNESS-01:** fenced RemoteExecutor worker daemon with hard cancel and Bubblewrap confinement.
- **HARNESS-02:** prompt-cache-invariant LLM driver loop with frozen prefix assertions.
- **HARNESS-03:** Authority-filtered 8-tool MCP meta-bridge with a workspace spill for large results.
- **HARNESS-04:** disposable subagent delegation through child ProcessSpec submission.

The architecture and phased plan are in [docs/ROADMAP.md](docs/ROADMAP.md); see the [issues](https://github.com/KrasForge/praxis-harness/issues) for scope and acceptance criteria.

## Worker (HARNESS-01)

A worker hosts the `harness` executor behind Praxis's own worker node (`praxis.remote`): durable dispatch, event polling and cancel over `POST /v1/worker`, with the generation fence checked on every call.

- **Registration and lease:** the worker registers with the Praxis `RegistryRPC`. A restart re-registers with `replace_generation`, so Praxis bumps the generation and fences the old incarnation. Heartbeats advertise the executor's `cancel`, `streaming` and `isolation` features. A rejected heartbeat (403/409) or no renewal within `lease_seconds` revokes the local fence.
- **Fence:** once revoked, running attempts are cancelled, no tool call or workspace write proceeds, and new dispatches are refused (`worker_fenced`). The kernel separately refuses any result from a superseded generation.
- **Isolation:** `workspace_exec` runs under Praxis's `LinuxIsolation` (Bubblewrap): empty root, read-only runtime mounts, private `/tmp`, all namespaces unshared, the staging Workspace as the only writable bind.
- **Hard cancel:** `cancel` SIGKILLs every sandbox process group and cancels the run task, which aborts the in-flight model request. Tests assert both happen within 250 ms.

```sh
uv sync
cp examples/worker.toml worker.toml   # edit, then export the two token variables
uv run praxis-harness check --config worker.toml
uv run praxis-harness serve --config worker.toml
```

Not yet in this version:

- **No model providers.** Streaming provider adapters are HARNESS-02, so `serve` refuses every dispatch with `model_unavailable`; tests use a scripted model and a real streaming HTTP server.
- **Network always off.** A remote worker can't see a process's Praxis grants yet, so `workspace_exec` never gets the network (fails closed). That needs a Praxis change, which also blocks HARNESS-03's authority filtering.
- **No checkpoint.** The executor advertises `cancel`, not `checkpoint`; Praxis's `RemoteExecutor` only passes `cancel` through.

## Related repositories

- [Praxis](https://github.com/KrasForge/Praxis): process kernel, authority, verification and host.
- [Noesis](https://github.com/KrasForge/Noesis): knowledge engine and MCP capability plane.
- [Modulo](https://github.com/KrasForge/Modulo): workspace app and Reviewer Inbox.
- [Laplace](https://github.com/KrasForge/Laplace): time-travel debugger with an MCP interface.
