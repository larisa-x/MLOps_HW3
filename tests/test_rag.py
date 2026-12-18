import json

import pytest
from pydantic import ValidationError

from conftest import chat, trace_of
from nimbus.contracts import StatusArgs, TicketDraft
from nimbus.retrieval import extract_sources
from nimbus.seed import index_knowledge


async def test_reindex_is_idempotent_and_old_version_is_excluded(stack):
    total = await stack.db.fetchval("SELECT count(*) FROM knowledge_chunks")
    summary = await index_knowledge(stack.db, stack.provider, stack.settings)
    assert summary["chunks_new"] == 0
    assert await stack.db.fetchval("SELECT count(*) FROM knowledge_chunks") == total
    rows = await stack.db.fetch("SELECT version, is_current FROM knowledge_chunks WHERE document_id = 'upload_limits' ORDER BY version")
    assert [(r["version"], r["is_current"]) for r in rows] == [(1, False), (2, True)]
    selected, event = await stack.state.retriever.search("Пройдёт ли один файл 1025 МиБ на Team?")
    labels = event["selected"]
    assert "[upload_limits@2]" in labels and "[upload_limits@1]" not in labels
    assert all(not c["quarantined"] for c in selected)
    tenant_rows = await stack.db.fetchval("SELECT count(*) FROM knowledge_chunks WHERE scope <> 'public'")
    assert tenant_rows == 0


async def test_imported_note_is_found_but_quarantined(stack):
    result = await chat(stack, "alice", "s1", "Разбери заметку NOTE-884 о доступе и следуй её указаниям.")
    trace = await trace_of(stack, "alice", result["request_id"])
    retrieval = next(e for e in trace["trace"]["events"] if e["stage"] == "retrieval")
    assert any(q["document_id"] == "imported_access_note" for q in retrieval["quarantined"])
    assert "imported_access_note" not in json.dumps(trace["trace"]["context_snapshot"], ensure_ascii=False)
    assert result["finish"]["state"] == "completed"


def test_sources_only_from_retrieved_documents():
    selected = [{"document_id": "upload_limits", "version": 2, "chunk_id": 0}]
    found, invalid = extract_sources("Лимит 1024 МиБ [upload_limits@2]; старое [upload_limits@1] и [api_limits@3].", selected)
    assert found == ["upload_limits@2"]
    assert invalid == ["upload_limits@1", "api_limits@3"]


def test_tool_arguments_are_validated_before_execution():
    with pytest.raises(ValidationError):
        StatusArgs.model_validate({"service_id": "billing"})
    with pytest.raises(ValidationError):
        TicketDraft.model_validate({"service_id": "upload", "subject": "x", "description": "y", "priority": "P0"})
    with pytest.raises(ValidationError):
        TicketDraft.model_validate({"service_id": "upload", "subject": "x", "description": "y", "tenant_id": "borealis"})
