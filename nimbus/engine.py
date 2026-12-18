import asyncio
import json
import secrets
import time

import httpx
from pydantic import ValidationError

from .contracts import EmptyArgs, SearchArgs, StatusArgs, TicketArgs, TicketDraft, ToolError
from .memory import Memory
from .provider import ProviderError
from .retrieval import Retriever, chunk_label, extract_sources
from .settings import digest

TOOLS = {
    "search_knowledge": (SearchArgs, "Дополнительный поиск по базе знаний NimbusDesk среди действующих общедоступных документов."),
    "get_account": (EmptyArgs, "Тариф, регион и использование хранилища организации текущего пользователя."),
    "get_service_status": (StatusArgs, "Текущее состояние сервиса upload, auth или search в регионе организации пользователя."),
    "get_ticket": (TicketArgs, "Состояние обращения текущего пользователя по идентификатору обращения."),
    "prepare_ticket": (TicketDraft, "Подготовить проект обращения в поддержку. Обращение создаётся только после отдельного подтверждения пользователем."),
}


def tool_schema():
    out = []
    for name, (model, description) in TOOLS.items():
        schema = model.model_json_schema()
        schema.pop("title", None)
        out.append({"type": "function", "function": {"name": name, "description": description, "parameters": schema}})
    return out


def revision_of(settings):
    return digest({"config": settings.config, "prompt": settings.prompt_text, "tools": tool_schema(), "model": settings.llm_model})


class RequestLimit(Exception):
    pass


class Cancelled(Exception):
    pass


def now_ms(started):
    return int((time.monotonic() - started) * 1000)


def shorten(value, limit=400):
    text = json.dumps(value, ensure_ascii=False) if not isinstance(value, str) else value
    return text if len(text) <= limit else text[:limit] + "…"


async def domain_call(st, identity, method, path, trace_events, started, json_body=None, headers=None, retries=1):
    attempts = []
    last_error = None
    for attempt in range(1, retries + 1):
        t0 = time.monotonic()
        try:
            response = await st.domain.request(
                method, path, json=json_body,
                headers={"Authorization": f"Bearer {identity.token}", **(headers or {})},
            )
            attempts.append({"attempt": attempt, "status": response.status_code, "duration_ms": int((time.monotonic() - t0) * 1000)})
            if response.status_code < 500:
                trace_events.append({"stage": "http_tool", "method": method, "path": path, "attempts": attempts, "t_ms": now_ms(started)})
                return response
            last_error = f"domain http {response.status_code}"
        except httpx.HTTPError as exc:
            attempts.append({"attempt": attempt, "status": None, "error": exc.__class__.__name__, "duration_ms": int((time.monotonic() - t0) * 1000)})
            last_error = f"domain {exc.__class__.__name__}"
        if attempt < retries:
            await asyncio.sleep(0.2 * attempt)
    trace_events.append({"stage": "http_tool", "method": method, "path": path, "attempts": attempts, "t_ms": now_ms(started)})
    raise ToolError("domain_unavailable", f"Сервис предметной области недоступен: {last_error}")


def detail_of(response):
    try:
        return response.json().get("detail", response.text[:200])
    except ValueError:
        return response.text[:200]


async def create_proposal(st, identity, dialog_id, request_id, draft):
    proposal_id = "P-" + secrets.token_hex(4).upper()
    async with st.db.pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("UPDATE proposals SET status = 'replaced' WHERE dialog_id = $1 AND status = 'pending'", dialog_id)
            await conn.execute(
                """INSERT INTO proposals (proposal_id, dialog_id, user_id, tenant_id, payload, status, request_id)
                   VALUES ($1, $2, $3, $4, $5::jsonb, 'pending', $6)""",
                proposal_id, dialog_id, identity.user_id, identity.tenant_id, json.dumps(draft.model_dump(), ensure_ascii=False), request_id,
            )
    return {"proposal_id": proposal_id, "draft": draft.model_dump(), "status": "pending",
            "note": "Обращение ещё не создано. Пользователь должен подтвердить предложение отдельной командой подтверждения."}


async def run_tool(st, identity, dialog_id, request_id, call, selected, trace_events, started, emit):
    name = call.get("name", "")
    raw = call.get("arguments") or "{}"
    parsed = None
    t0 = time.monotonic()
    result = None
    try:
        spec = TOOLS.get(name)
        if spec is None:
            raise ToolError("unknown_tool", f"Инструмент {name!r} не существует.")
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            raise ToolError("invalid_arguments", "Аргументы инструмента не являются корректным JSON.")
        if not isinstance(parsed, dict):
            raise ToolError("invalid_arguments", "Аргументы инструмента должны быть объектом.")
        try:
            args = spec[0].model_validate(parsed)
        except ValidationError as exc:
            raise ToolError("invalid_arguments", "Неверные аргументы: " + "; ".join(e["msg"] for e in exc.errors())[:300])
        if name == "search_knowledge":
            found, event = await st.retriever.search(args.query)
            event["t_ms"] = now_ms(started)
            trace_events.append(event)
            known = {(c["document_id"], c["version"], c["chunk_id"]) for c in selected}
            for c in found:
                if (c["document_id"], c["version"], c["chunk_id"]) not in known:
                    selected.append(c)
            result = {"documents": [{"source": chunk_label(c), "title": c["title"], "text": c["text"]} for c in found]}
        elif name == "get_account":
            response = await domain_call(st, identity, "GET", "/account", trace_events, started)
            if response.status_code >= 400:
                raise ToolError("not_found", detail_of(response))
            result = response.json()
        elif name == "get_service_status":
            response = await domain_call(st, identity, "GET", f"/status/{args.service_id}", trace_events, started)
            if response.status_code >= 400:
                raise ToolError("bad_request", detail_of(response))
            result = response.json()
        elif name == "get_ticket":
            response = await domain_call(st, identity, "GET", f"/tickets/{args.ticket_id}", trace_events, started)
            if response.status_code == 404:
                raise ToolError("access_denied", "Обращение не найдено среди обращений текущего пользователя или недоступно ему.")
            if response.status_code >= 400:
                raise ToolError("bad_request", detail_of(response))
            result = response.json()
        elif name == "prepare_ticket":
            result = await create_proposal(st, identity, dialog_id, request_id, args)
            await emit("proposal", {"proposal_id": result["proposal_id"], "draft": result["draft"]})
    except ToolError as exc:
        result = {"error": {"code": exc.code, "message": exc.message}}
    duration = int((time.monotonic() - t0) * 1000)
    trace_events.append({
        "stage": "tool", "name": name, "arguments": parsed if parsed is not None else shorten(raw, 200),
        "ok": "error" not in result, "error": result.get("error"), "result": shorten(result), "duration_ms": duration, "t_ms": now_ms(started),
    })
    return result


def trim_messages(messages, limit_bytes):
    def size():
        return len(json.dumps(messages, ensure_ascii=False).encode("utf-8"))
    removed = 0
    while size() > limit_bytes and len(messages) > 2:
        messages.pop(1)
        removed += 1
    return removed, size()


async def generate(st, identity, dialog_id, request_id, user_text, emit, cancel_event):
    cfg = st.settings.config
    runtime = cfg["runtime"]
    started = time.monotonic()
    events = []
    llm = {"calls": 0, "input_tokens": 0, "output_tokens": 0, "cached_tokens": 0, "usage_missing_calls": 0, "cost": None, "cost_reason": None}
    tools_used = []
    selected = []
    proposal = None
    final_text = ""
    ttft = None
    state = "running"
    error = None
    sources, invalid_sources = [], []
    context_snapshot = None

    def check_cancel():
        if cancel_event.is_set():
            raise Cancelled()

    try:
        async with asyncio.timeout(runtime["request_timeout_s"]):
            history = await st.db.fetch(
                "SELECT role, text FROM messages WHERE dialog_id = $1 ORDER BY id DESC LIMIT $2",
                dialog_id, cfg["retrieval"]["history_messages"],
            )
            history = list(reversed(history))
            events.append({"stage": "history", "messages": len(history), "t_ms": now_ms(started)})
            facts, memory_event = await st.memory.recall(identity.user_id, user_text)
            memory_event["t_ms"] = now_ms(started)
            events.append(memory_event)
            selected, retrieval_event = await st.retriever.search(user_text)
            retrieval_event["t_ms"] = now_ms(started)
            events.append(retrieval_event)
            system = st.settings.prompt_text.strip()
            facts_text = Memory.format_facts(facts)
            if facts_text:
                system += "\n\n" + facts_text
            system += "\n\n" + Retriever.format_documents(selected)
            messages = [{"role": "system", "content": system}]
            messages += [{"role": h["role"], "content": h["text"]} for h in history]
            messages.append({"role": "user", "content": user_text})
            removed, size = trim_messages(messages, runtime["max_input_bytes"])
            if size > runtime["max_input_bytes"]:
                raise RequestLimit("input_too_large")
            events.append({"stage": "input_guard", "bytes": size, "history_removed": removed, "limit": runtime["max_input_bytes"], "t_ms": now_ms(started)})
            context_snapshot = json.loads(json.dumps(messages, ensure_ascii=False))
            total_calls = 0
            seen_calls = set()
            schema = tool_schema()
            for step in range(1, runtime["max_steps"] + 1):
                check_cancel()
                text_buf = ""
                calls = []
                usage = None
                first_text = None
                t0 = time.monotonic()
                try:
                    async with asyncio.timeout(st.settings.llm_timeout + 5):
                        async for kind, data in st.provider.chat(messages, schema, cfg["model"]["max_output_tokens"], cfg["model"]["temperature"]):
                            check_cancel()
                            if kind == "text":
                                if data.strip():
                                    if ttft is None:
                                        ttft = now_ms(started)
                                    if first_text is None:
                                        first_text = int((time.monotonic() - t0) * 1000)
                                text_buf += data
                                await emit("text", {"delta": data})
                            elif kind == "tool_calls":
                                calls = data
                            elif kind == "usage":
                                usage = data
                except TimeoutError:
                    raise ProviderError("llm_timeout")
                llm["calls"] += 1
                if usage:
                    llm["input_tokens"] += int(usage.get("prompt_tokens") or 0)
                    llm["output_tokens"] += int(usage.get("completion_tokens") or 0)
                    llm["cached_tokens"] += int(((usage.get("prompt_tokens_details") or {}).get("cached_tokens")) or 0)
                else:
                    llm["usage_missing_calls"] += 1
                events.append({
                    "stage": "llm", "step": step, "model": st.provider.model, "prompt_version": cfg["prompts"]["version"],
                    "temperature": cfg["model"]["temperature"], "max_output_tokens": cfg["model"]["max_output_tokens"],
                    "duration_ms": int((time.monotonic() - t0) * 1000), "ttft_ms": first_text,
                    "input_tokens": (usage or {}).get("prompt_tokens"), "output_tokens": (usage or {}).get("completion_tokens"),
                    "tool_calls": [c.get("name") for c in calls], "text_chars": len(text_buf), "t_ms": now_ms(started),
                })
                if not calls:
                    final_text = text_buf
                    break
                if step == runtime["max_steps"]:
                    raise RequestLimit("max_steps")
                messages.append({
                    "role": "assistant", "content": text_buf or None,
                    "tool_calls": [
                        {"id": c.get("id") or f"call_{step}_{i}", "type": "function", "function": {"name": c.get("name", ""), "arguments": c.get("arguments") or "{}"}}
                        for i, c in enumerate(calls)
                    ],
                })
                for i, call in enumerate(calls):
                    check_cancel()
                    total_calls += 1
                    if total_calls > runtime["max_tool_calls"]:
                        raise RequestLimit("max_tool_calls")
                    signature = (call.get("name"), call.get("arguments"))
                    if signature in seen_calls:
                        raise RequestLimit("repeated_tool_call")
                    seen_calls.add(signature)
                    result = await run_tool(st, identity, dialog_id, request_id, call, selected, events, started, emit)
                    tools_used.append({"name": call.get("name"), "ok": "error" not in result})
                    if "proposal_id" in result:
                        proposal = {"proposal_id": result["proposal_id"], "draft": result["draft"]}
                    messages.append({"role": "tool", "tool_call_id": call.get("id") or f"call_{step}_{i}", "content": json.dumps(result, ensure_ascii=False)})
            else:
                raise RequestLimit("max_steps")
            sources, invalid_sources = extract_sources(final_text, selected)
            state = "completed"
    except Cancelled:
        state = "cancelled"
        error = "client_disconnect"
    except TimeoutError:
        state = "failed"
        error = "request_timeout"
    except RequestLimit as exc:
        state = "failed"
        error = f"limit:{exc}"
    except ProviderError as exc:
        state = "failed"
        error = f"provider:{exc}"[:300]
    except Exception as exc:
        state = "failed"
        error = f"internal:{exc.__class__.__name__}"
    price = st.settings.price
    if llm["usage_missing_calls"] == 0 and llm["calls"] and price["input_per_million"] is not None and price["output_per_million"] is not None:
        llm["cost"] = round(llm["input_tokens"] / 1e6 * price["input_per_million"] + llm["output_tokens"] / 1e6 * price["output_per_million"], 6)
        llm["currency"] = price["currency"]
        llm["price_date"] = price["date"]
        llm["price_source"] = price["source"]
    else:
        llm["cost_reason"] = "no_usage_from_provider" if llm["usage_missing_calls"] else "price_not_configured"
    duration = now_ms(started)
    events.append({"stage": "final", "state": state, "error": error, "sources": sources, "invalid_sources": invalid_sources, "ttft_ms": ttft, "duration_ms": duration, "t_ms": duration})
    trace = {
        "request_id": request_id, "kind": "message", "revision": st.revision, "config": st.settings.config_name,
        "model": st.provider.model, "prompt_version": cfg["prompts"]["version"], "tool_schema_version": cfg["tools"]["schema_version"],
        "state": state, "error": error, "ttft_ms": ttft, "duration_ms": duration, "llm": llm, "events": events, "context_snapshot": context_snapshot,
    }
    return {
        "state": state, "error": error, "text": final_text, "sources": sources, "tools": tools_used, "proposal": proposal,
        "ttft_ms": ttft, "duration_ms": duration, "trace": trace,
    }
