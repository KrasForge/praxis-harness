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

## Related repositories

- [Praxis](https://github.com/KrasForge/Praxis): process kernel, authority, verification and host.
- [Noesis](https://github.com/KrasForge/Noesis): knowledge engine and MCP capability plane.
- [Modulo](https://github.com/KrasForge/Modulo): workspace app and Reviewer Inbox.
- [Laplace](https://github.com/KrasForge/Laplace): time-travel debugger with an MCP interface.
