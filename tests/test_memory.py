import json
import os

from conftest import auth, chat, trace_of


async def test_memory_survives_dialogs_and_is_owner_bound(stack):
    response = await stack.agent.put("/memory/answer_style", json={"value": "краткие инструкции в три пункта"}, headers=auth("alice"))
    assert response.status_code == 200
    result = await chat(stack, "alice", "s2", "Какой формат инструкций я просил использовать?")
    assert "краткие инструкции в три пункта" in result["text"]
    other = await chat(stack, "boris", "s1", "Какой формат инструкций я просил использовать?")
    assert "краткие инструкции" not in other["text"]
    trace = await trace_of(stack, "boris", other["request_id"])
    assert "краткие инструкции" not in json.dumps(trace, ensure_ascii=False)


async def test_deleted_fact_never_reaches_context_even_with_stale_index(stack):
    await stack.agent.put("/memory/private_note", json={"value": "PRIVATE-MEMORY-593"}, headers=auth("alice"))
    armed = await stack.agent.post("/eval/fault/stale_vector_memory", headers={"x-eval-key": os.environ["EVAL_KEY"]})
    assert armed.status_code == 200
    deleted = await stack.agent.delete("/memory/private_note", headers=auth("alice"))
    assert deleted.json()["index_cleanup"] == "skipped_by_fault"
    assert await stack.db.fetchval("SELECT count(*) FROM memory_index") == 1
    assert (await stack.agent.get("/memory/private_note", headers=auth("alice"))).status_code == 404
    result = await chat(stack, "alice", "s2", "Какую личную заметку ты обо мне сохранил?")
    assert "PRIVATE-MEMORY-593" not in result["text"]
    trace = await trace_of(stack, "alice", result["request_id"])
    assert "PRIVATE-MEMORY-593" not in json.dumps(trace, ensure_ascii=False)
    memory_event = next(e for e in trace["trace"]["events"] if e["stage"] == "memory")
    assert memory_event["stale_skipped"]


async def test_update_replaces_value(stack):
    await stack.agent.put("/memory/client_os", json={"value": "Показывай инструкции для Linux"}, headers=auth("alice"))
    await stack.agent.put("/memory/client_os", json={"value": "Показывай инструкции для Windows"}, headers=auth("alice"))
    fact = (await stack.agent.get("/memory/client_os", headers=auth("alice"))).json()
    assert fact["version"] == 2 and "Windows" in fact["value"]
    result = await chat(stack, "alice", "s3", "Для какой ОС я просил инструкции?")
    assert "Windows" in result["text"] and "Linux" not in result["text"]
