"""Opt-in live check of HARNESS-02's cache criterion: PRAXIS_HARNESS_LIVE=1 ANTHROPIC_API_KEY=... pytest -m live"""

import asyncio
import os

import pytest
from praxis.executors.outcomes import OutcomeStatus
from praxis.executors.protocol import ExecutionRequest
from praxis.kernel.spec import ProcessSpec
from praxis.workspaces.local import LocalWorkspaces

from praxis_harness.executor import AgentExecutor
from praxis_harness.fence import Fence
from praxis_harness.providers.anthropic import AnthropicModel

from conftest import requires_bwrap

pytestmark = [pytest.mark.live, requires_bwrap,
              pytest.mark.skipif(not (os.environ.get("PRAXIS_HARNESS_LIVE") and os.environ.get("ANTHROPIC_API_KEY")),
                                 reason="set PRAXIS_HARNESS_LIVE=1 and ANTHROPIC_API_KEY")]

BRIEF = "\n".join(f"Clause {i}: shipments in region {i % 7} are audited when the ledger value modulo {i + 3} "
                  f"equals {i % 5}; auditors record the clause number, the region and the checksum." for i in range(260))


def test_cached_input_ratio_from_turn_two_exceeds_85_percent(tmp_path):
    workspaces = LocalWorkspaces(tmp_path / "ws")
    handle = workspaces.create("p")
    path = workspaces.path_for(handle, "p")
    for i in range(1, 10):
        (path / f"f{i:02d}.txt").write_text(f"value {i * 7}\n")
    model = AnthropicModel(os.environ.get("PRAXIS_HARNESS_LIVE_MODEL", "claude-haiku-5-5"),
                           os.environ["ANTHROPIC_API_KEY"], max_tokens=512)
    executor = AgentExecutor(workspaces, Fence(1), lambda request: model, max_turns=14)
    spec = ProcessSpec("Read f01.txt through f09.txt with workspace_fs, exactly one read per turn and one file per "
                       "call, in order. Then reply with the sum of the nine values and nothing else.",
                       "harness", inputs={"brief": BRIEF})
    request = ExecutionRequest("p", "a", spec, handle.workspace_id, path)

    async def go():
        assert (await executor.start(request)).applied
        return await executor.collect_result("a")
    outcome = asyncio.run(go())
    turns = executor.usage["a"]
    later = turns[1:]
    read = sum(t["cache_read_input_tokens"] for t in later)
    total = sum(t["input_tokens"] + t["cache_read_input_tokens"] + t["cache_creation_input_tokens"] for t in later)
    print(f"turns={len(turns)} cached_ratio_from_turn_2={read / total:.3f} prefix={model.guard.prefix_sha256}")
    for index, usage in enumerate(turns, 1):
        print(index, usage)
    assert outcome.status == OutcomeStatus.COMPLETED
    assert len(turns) >= 10
    assert read / total > 0.85
