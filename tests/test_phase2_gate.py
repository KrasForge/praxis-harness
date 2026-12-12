"""Phase 2 exit gate: an agent run that exits 0 with an uncited claim ends failed, unapproved, and
writes nothing to noesis-memory; the same run with cited evidence commits and publishes a signed batch."""

import asyncio
import hashlib
import json

from praxis.executors.outcomes import OutcomeStatus
from praxis.host.publisher import Publisher, PublicationWorker
from praxis.kernel.authority import Authority
from praxis.kernel.capabilities import Resource
from praxis.kernel.contracts import Check, Contract
from praxis.kernel.lifecycle import State
from praxis.kernel.runtime import Kernel
from praxis.kernel.spec import ProcessSpec
from praxis.knowledge.policy import PublicationService
from praxis.knowledge.publication import NoesisExporter, NoesisMemoryExporter
from praxis.storage.sqlite import SQLiteStore
from praxis.validators.noesis import NoesisBundleValidator
from praxis.workspaces.local import LocalWorkspaces
from praxis.workspaces.transaction import CanonicalDirectory

from praxis_harness.executor import AgentExecutor
from praxis_harness.fence import Fence
from praxis_harness.model import ModelTurn, ScriptedModel, ToolCall

from conftest import requires_bwrap

pytestmark = requires_bwrap
KEY = b"shared-praxis-noesis-receipt-key"


def c14n(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":")).encode()


def digest(value):
    return "sha256:" + hashlib.sha256(c14n(value)).hexdigest()


def answer_bundle(cited):
    refs = ["evidence:doc42"] if cited else []
    objects = [{"id": "answer:1", "type": "answer", "references": refs, "payload": {"statements": [
        {"text": "Modulo ships the Praxis bridge in Q1.", "verdict": "supported", "evidence_refs": refs}]}}]
    if cited:
        objects.append({"id": "evidence:doc42", "type": "evidence", "references": [],
                        "payload": {"locator": {"cited": True, "document_id": "doc-42"}}})
    for record in objects:
        record["sha256"] = digest({k: record[k] for k in ("id", "type", "payload", "references")})
    objects.sort(key=lambda r: r["id"])
    bundle = {"contract": "noesis-evidence-bundle-v1", "created_at_ms": 0, "operation": {"type": "answer", "inputs": {}},
              "roots": ["answer:1"], "external_references": [], "completeness": {"status": "complete", "omissions": []},
              "manifest": {"canonicalization": "noesis-json-c14n-v1", "hash_algorithm": "sha256", "entry_count": len(objects),
                           "entries": [{"id": r["id"], "sha256": r["sha256"], "type": r["type"]} for r in objects]},
              "objects": objects}
    bundle["bundle_id"] = digest({k: bundle[k] for k in ("contract", "created_at_ms", "operation", "roots", "manifest",
                                                        "external_references", "completeness")})
    return bundle


class Noesis:
    def __init__(self):
        self.requests = []

    async def request(self, method, path, body=None):
        self.requests.append((path, body))
        return {"document_id": body["document_id"]} if path == "/documents/ingest" else {"batch_id": body["batch_id"]}


def run(tmp_path, cited):
    def fs_write(call_id, path, content):
        return ToolCall(call_id, "workspace_fs", {"op": "write", "path": path, "content": content})
    memory = {"schema": "praxis.memory-proposal", "schema_version": 1, "namespace": "owner",
              "assertions": [{"subject_entity": "project:modulo", "predicate": "milestone",
                              "object_value": "praxis-bridge-q1", "source_locator": "noesis:doc/42"}]}
    model = ScriptedModel([
        ModelTurn(tool_calls=(fs_write("1", "answer.bundle.json", json.dumps(answer_bundle(cited))),
                              fs_write("2", ".praxis/memory/milestone.json", json.dumps(memory)),
                              fs_write("3", "report.md", "Modulo ships the Praxis bridge in Q1."))),
        ModelTurn(tool_calls=(ToolCall("4", "attach_evidence", {
            "statement": "Modulo ships the Praxis bridge in Q1.", "locators": ["noesis:doc/42"] if cited else [],
            "status": "supported" if cited else "unverifiable", "bundle_path": "answer.bundle.json"}),)),
        ModelTurn(text="Report written.")])

    async def go():
        store = SQLiteStore(tmp_path / "runtime.db")
        workspaces = LocalWorkspaces(tmp_path / "ws")
        authority = Authority(execution_defaults=frozenset({"harness"}))
        kernel = Kernel(store, workspaces, {"harness": AgentExecutor(workspaces, Fence(1), lambda request: model)},
                        authority=authority, validators={"noesis-bundle": NoesisBundleValidator()})
        contract = Contract(required_outputs=("answer.bundle.json",), validators=(Check("evidence", "noesis-bundle"),))
        canonical = CanonicalDirectory(tmp_path / "canonical")
        (canonical.pointer.resolve() / "report.md").write_text("previous report")
        process = kernel.create(ProcessSpec("research Modulo's roadmap", "harness",
                                            contract=json.loads(contract.to_json())), canonical=canonical)
        authority.issue(process.process_id, Resource.WORKSPACE, frozenset({"commit"}), process.process_id)
        authority.issue(process.process_id, Resource.FILESYSTEM, frozenset({"read", "write"}), str(canonical.root))
        kernel.start(process.process_id)
        await kernel.tasks[process.process_id]
        noesis = Noesis()
        publisher = Publisher(kernel, store, authority, PublicationService(
            store, authority, NoesisExporter(noesis), memory=NoesisMemoryExporter(noesis), receipt_key=KEY))
        publisher.grant(process.process_id)
        await PublicationWorker(publisher).run_once()
        report = (canonical.pointer.resolve() / "report.md").read_text()
        return kernel.result(process.process_id), noesis.requests, report
    return asyncio.run(go())


def test_an_uncited_claim_fails_verification_and_writes_nothing_to_memory(tmp_path):
    result, requests, report = run(tmp_path, cited=False)
    assert result.outcome.status == OutcomeStatus.COMPLETED          # the agent exited 0
    assert result.state == State.FAILED
    assert result.verification is not None and result.verification.approved is False
    assert [path for path, _ in requests if path == "/memory/assertions"] == []    # zero rows to noesis-memory
    assert requests == [] and report == "previous report"


def test_the_same_run_with_cited_evidence_commits_and_publishes_a_signed_batch(tmp_path):
    result, requests, report = run(tmp_path, cited=True)
    assert result.state == State.COMPLETED and result.verification.approved is True
    [batch] = [body for path, body in requests if path == "/memory/assertions"]
    assert batch["praxis_receipt"]["process_id"] == result.process_id and batch["namespace"] == "owner"
    assert report == "Modulo ships the Praxis bridge in Q1."
