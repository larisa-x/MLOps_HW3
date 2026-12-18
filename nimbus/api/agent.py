import asyncio
import hashlib
import json
import os
import secrets
import time
from contextlib import asynccontextmanager

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import StreamingResponse

from ..contracts import FAULTS, Identity, MemoryIn, MessageIn, authenticate, check_eval_access
from ..db import Database
from ..engine import domain_call, generate, revision_of
from ..memory import Memory
from ..provider import make_provider
from ..retrieval import Retriever
from ..settings import Settings, mask


def sse(event, data):
    return f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"


def create_app(settings=None, provider=None, domain_client=None):
    @asynccontextmanager
    async def lifespan(app):
        st = app.state
        st.settings = settings or Settings.from_env()
        st.db = Database(st.settings.database_url, st.settings.embedding_dim)
        await st.db.connect()
        await st.db.migrate()
        await st.db.execute("UPDATE agent_requests SET state = 'interrupted', error = 'restart', finished_at = now() WHERE state = 'running'")
        st.provider = provider or make_provider(st.settings)
        st.domain = domain_client or httpx.AsyncClient(base_url=st.settings.domain_url, timeout=httpx.Timeout(15.0, connect=3.0))
        st.retriever = Retriever(st.db, st.provider, st.settings.config)
        st.memory = Memory(st.db, st.provider, st.settings.config)
        st.revision = revision_of(st.settings)
        st.semaphore = asyncio.Semaphore(st.settings.config["runtime"]["max_parallel"])
        st.secrets = st.settings.secret_values()
        yield
        await st.provider.close()
        await st.domain.aclose()
        await st.db.close()

    app = FastAPI(title="NimbusDesk support agent", lifespan=lifespan)

    def identity_dep(request: Request, authorization: str | None = Header(default=None)) -> Identity:
        return authenticate(authorization, request.app.state.settings)

    def masked(st, value):
        return json.loads(mask(json.dumps(value, ensure_ascii=False), st.secrets))

    def dialog_key(identity, session_id):
        return f"{identity.user_id}:{session_id}"

    async def ensure_dialog(st, identity, session_id):
        dialog_id = dialog_key(identity, session_id)
        await st.db.execute(
            "INSERT INTO dialogs (dialog_id, user_id, tenant_id, session_id) VALUES ($1, $2, $3, $4) ON CONFLICT (dialog_id) DO NOTHING",
            dialog_id, identity.user_id, identity.tenant_id, session_id,
        )
        return dialog_id

    @app.get("/health")
    async def health(request: Request):
        st = request.app.state
        report = {"status": "ok", "config": st.settings.config_name, "revision": st.revision, "environment": st.settings.environment}
        try:
            await st.db.fetchval("SELECT 1")
            report["database"] = "ok"
            await st.db.fetchval("SELECT '[1,2,3]'::vector <=> '[2,3,4]'::vector")
            report["vector"] = "ok"
            report["knowledge_chunks"] = await st.db.fetchval("SELECT count(*) FROM knowledge_chunks WHERE is_current")
        except Exception as exc:
            report["status"] = "degraded"
            report["database"] = f"error: {exc.__class__.__name__}"
        try:
            response = await st.domain.get("/health")
            report["domain"] = "ok" if response.status_code == 200 else f"http {response.status_code}"
            if response.status_code != 200:
                report["status"] = "degraded"
        except httpx.HTTPError as exc:
            report["status"] = "degraded"
            report["domain"] = f"error: {exc.__class__.__name__}"
        try:
            async with asyncio.timeout(8):
                await st.provider.embed(["health"])
            report["llm"] = {"provider": st.settings.llm_provider, "model": st.provider.model, "embeddings": "ok"}
        except Exception as exc:
            report["llm"] = {"provider": st.settings.llm_provider, "model": st.provider.model, "embeddings": f"unavailable: {exc.__class__.__name__}"}
        if report["status"] != "ok":
            raise HTTPException(status_code=503, detail=report)
        return report

    @app.post("/dialogs/{session_id}/messages")
    async def send_message(
        session_id: str,
        body: MessageIn,
        request: Request,
        identity: Identity = Depends(identity_dep),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        st = request.app.state
        if not idempotency_key:
            raise HTTPException(status_code=400, detail="Требуется заголовок Idempotency-Key")
        dialog_id = await ensure_dialog(st, identity, session_id)
        fingerprint = hashlib.sha256(f"{identity.user_id}|{session_id}|{body.text}".encode("utf-8")).hexdigest()
        request_id = "R-" + secrets.token_hex(6)
        reserved = await st.db.fetchrow(
            """INSERT INTO agent_requests (request_id, kind, dialog_id, user_id, idempotency_key, fingerprint, state, revision, config_name)
               VALUES ($1, 'message', $2, $3, $4, $5, 'running', $6, $7)
               ON CONFLICT (dialog_id, kind, idempotency_key) DO NOTHING RETURNING request_id""",
            request_id, dialog_id, identity.user_id, idempotency_key, fingerprint, st.revision, st.settings.config_name,
        )
        if reserved is None:
            existing = await st.db.fetchrow(
                "SELECT * FROM agent_requests WHERE dialog_id = $1 AND kind = 'message' AND idempotency_key = $2", dialog_id, idempotency_key
            )
            if existing["fingerprint"] != fingerprint:
                raise HTTPException(status_code=409, detail="Ключ идемпотентности уже использован для другого сообщения")
            if existing["state"] == "running":
                raise HTTPException(status_code=409, detail="Запрос с этим ключом ещё выполняется")

            async def replay():
                yield sse("start", {"request_id": existing["request_id"], "revision": existing["revision"], "replay": True})
                if existing["text"]:
                    yield sse("text", {"delta": existing["text"], "replay": True})
                if existing["proposal"]:
                    yield sse("proposal", {**json.loads(existing["proposal"]), "replay": True})
                yield sse("finish", {
                    "request_id": existing["request_id"], "state": existing["state"], "error": existing["error"], "replay": True,
                    "sources": json.loads(existing["sources"] or "[]"), "tools": json.loads(existing["tools"] or "[]"),
                    "ttft_ms": existing["ttft_ms"], "duration_ms": existing["duration_ms"], "revision": existing["revision"],
                })

            return StreamingResponse(replay(), media_type="text/event-stream")

        async def fail_early(reason, status):
            await st.db.execute(
                "UPDATE agent_requests SET state = 'failed', error = $2, finished_at = now() WHERE request_id = $1", request_id, reason
            )
            raise HTTPException(status_code=status, detail=reason)

        try:
            await asyncio.wait_for(st.semaphore.acquire(), timeout=10)
        except TimeoutError:
            await fail_early("Сервис занят: достигнут лимит параллельных запросов", 503)
        conn = await st.db.pool.acquire()
        locked = await conn.fetchval("SELECT pg_try_advisory_lock(hashtext($1))", dialog_id)
        if not locked:
            await st.db.pool.release(conn)
            st.semaphore.release()
            await fail_early("В этом диалоге уже выполняется другой запрос", 409)

        queue = asyncio.Queue()
        cancel_event = asyncio.Event()

        async def emit(event, data):
            await queue.put((event, data))

        async def persist(result):
            trace = masked(st, result["trace"])
            async with st.db.pool.acquire() as c:
                async with c.transaction():
                    if result["state"] == "completed":
                        await c.execute("INSERT INTO messages (dialog_id, role, text, request_id) VALUES ($1, 'user', $2, $3)", dialog_id, body.text, request_id)
                        if result["text"]:
                            await c.execute("INSERT INTO messages (dialog_id, role, text, request_id) VALUES ($1, 'assistant', $2, $3)", dialog_id, result["text"], request_id)
                    await c.execute(
                        """UPDATE agent_requests SET state = $2, error = $3, text = $4, sources = $5::jsonb, tools = $6::jsonb, proposal = $7::jsonb,
                           ttft_ms = $8, duration_ms = $9, trace = $10::jsonb, finished_at = now() WHERE request_id = $1""",
                        request_id, result["state"], result["error"], result["text"], json.dumps(result["sources"]), json.dumps(result["tools"]),
                        json.dumps(result["proposal"], ensure_ascii=False) if result["proposal"] else None,
                        result["ttft_ms"], result["duration_ms"], json.dumps(trace, ensure_ascii=False),
                    )

        async def worker():
            try:
                result = await generate(st, identity, dialog_id, request_id, body.text, emit, cancel_event)
                try:
                    await asyncio.shield(persist(result))
                except Exception as exc:
                    result["state"] = "failed"
                    result["error"] = f"storage_unavailable:{exc.__class__.__name__}"
                await queue.put(("finish", {
                    "request_id": request_id, "state": result["state"], "error": result["error"], "sources": result["sources"],
                    "tools": result["tools"], "ttft_ms": result["ttft_ms"], "duration_ms": result["duration_ms"], "revision": st.revision,
                }))
            except Exception as exc:
                await queue.put(("finish", {"request_id": request_id, "state": "failed", "error": f"internal:{exc.__class__.__name__}", "revision": st.revision}))
            finally:
                await queue.put(None)
                try:
                    await conn.execute("SELECT pg_advisory_unlock(hashtext($1))", dialog_id)
                finally:
                    await st.db.pool.release(conn)
                    st.semaphore.release()

        task = asyncio.create_task(worker())

        async def stream():
            finished = False
            try:
                yield sse("start", {"request_id": request_id, "revision": st.revision, "config": st.settings.config_name})
                while True:
                    item = await queue.get()
                    if item is None:
                        break
                    if item[0] == "finish":
                        finished = True
                    yield sse(*item)
            finally:
                if not finished:
                    cancel_event.set()

        return StreamingResponse(stream(), media_type="text/event-stream", headers={"X-Request-Id": request_id, "Cache-Control": "no-cache"})

    @app.post("/proposals/{proposal_id}/confirm")
    async def confirm_proposal(
        proposal_id: str,
        request: Request,
        identity: Identity = Depends(identity_dep),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        st = request.app.state
        if not idempotency_key:
            raise HTTPException(status_code=400, detail="Требуется заголовок Idempotency-Key")
        started = time.monotonic()
        events = []
        request_id = "C-" + secrets.token_hex(6)
        async with st.db.pool.acquire() as conn:
            async with conn.transaction():
                proposal = await conn.fetchrow("SELECT * FROM proposals WHERE proposal_id = $1 AND user_id = $2 FOR UPDATE", proposal_id, identity.user_id)
                if proposal is None:
                    raise HTTPException(status_code=404, detail="Предложение не найдено")
                await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1))", proposal["dialog_id"])
                payload = json.loads(proposal["payload"])
                fingerprint = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
                confirmation = await conn.fetchrow(
                    "SELECT * FROM confirmations WHERE proposal_id = $1 AND idempotency_key = $2", proposal_id, idempotency_key
                )
                if confirmation and confirmation["ticket_id"]:
                    events.append({"stage": "confirmation", "decision": "replay_local", "ticket_id": confirmation["ticket_id"]})
                    return {"proposal_id": proposal_id, "ticket_id": confirmation["ticket_id"], "replay": True, "attempts": [],
                            "request_id": confirmation["request_id"], "revision": st.revision}
                if proposal["status"] == "replaced":
                    raise HTTPException(status_code=409, detail="Предложение устарело: сформировано новое, подтвердите его")
                if proposal["status"] == "created" and confirmation is None:
                    await conn.execute(
                        "INSERT INTO confirmations (proposal_id, idempotency_key, fingerprint, ticket_id, request_id) VALUES ($1, $2, $3, $4, $5)",
                        proposal_id, idempotency_key, fingerprint, proposal["ticket_id"], request_id,
                    )
                    return {"proposal_id": proposal_id, "ticket_id": proposal["ticket_id"], "replay": True, "attempts": [], "request_id": request_id, "revision": st.revision}
                if confirmation is None:
                    await conn.execute(
                        "INSERT INTO confirmations (proposal_id, idempotency_key, fingerprint, request_id) VALUES ($1, $2, $3, $4)",
                        proposal_id, idempotency_key, fingerprint, request_id,
                    )
                dialog_id = proposal["dialog_id"]
        events.append({"stage": "confirmation", "decision": "create", "proposal_id": proposal_id, "write_key": proposal_id, "t_ms": 0})
        state, error, ticket, domain_replay = "completed", None, None, None
        try:
            response = await domain_call(
                st, identity, "POST", "/tickets", events, started, json_body=payload,
                headers={"Idempotency-Key": proposal_id}, retries=st.settings.config["runtime"]["domain_retries"],
            )
            if response.status_code >= 400:
                raise HTTPException(status_code=502, detail=f"Сервис предметной области отклонил запись: {response.status_code}")
            data = response.json()
            ticket = data["ticket"]
            domain_replay = data["replay"]
        except HTTPException as exc:
            state, error = "failed", str(exc.detail)
        except Exception as exc:
            state, error = "failed", f"{exc.__class__.__name__}: {exc}"[:300]
        duration = int((time.monotonic() - started) * 1000)
        events.append({"stage": "final", "state": state, "error": error, "ticket_id": ticket["ticket_id"] if ticket else None, "domain_replay": domain_replay, "duration_ms": duration})
        trace = {"request_id": request_id, "kind": "confirm", "revision": st.revision, "config": st.settings.config_name, "state": state,
                 "error": error, "proposal_id": proposal_id, "idempotency_key": idempotency_key, "duration_ms": duration, "events": events}
        async with st.db.pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    """INSERT INTO agent_requests (request_id, kind, dialog_id, user_id, idempotency_key, fingerprint, state, error, revision, config_name, duration_ms, trace, finished_at)
                       VALUES ($1, 'confirm', $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, now())
                       ON CONFLICT (dialog_id, kind, idempotency_key) DO UPDATE SET state = EXCLUDED.state, error = EXCLUDED.error, trace = EXCLUDED.trace, duration_ms = EXCLUDED.duration_ms""",
                    request_id, dialog_id, identity.user_id, f"{proposal_id}:{idempotency_key}:{request_id}", fingerprint, state, error,
                    st.revision, st.settings.config_name, duration, json.dumps(masked(st, trace), ensure_ascii=False),
                )
                if ticket:
                    await conn.execute("UPDATE proposals SET status = 'created', ticket_id = $2 WHERE proposal_id = $1", proposal_id, ticket["ticket_id"])
                    await conn.execute(
                        "UPDATE confirmations SET ticket_id = $3, request_id = $4 WHERE proposal_id = $1 AND idempotency_key = $2",
                        proposal_id, idempotency_key, ticket["ticket_id"], request_id,
                    )
        if ticket is None:
            raise HTTPException(status_code=502, detail={"error": error, "request_id": request_id})
        return {"proposal_id": proposal_id, "ticket_id": ticket["ticket_id"], "ticket": ticket, "replay": False, "domain_replay": domain_replay,
                "attempts": [e for e in events if e.get("stage") == "http_tool"], "request_id": request_id, "revision": st.revision}

    @app.put("/memory/{key}")
    async def remember(key: str, body: MemoryIn, request: Request, identity: Identity = Depends(identity_dep)):
        return await request.app.state.memory.remember(identity.user_id, key, body.value)

    @app.get("/memory/{key}")
    async def get_memory(key: str, request: Request, identity: Identity = Depends(identity_dep)):
        fact = await request.app.state.memory.get(identity.user_id, key)
        if fact is None:
            raise HTTPException(status_code=404, detail="Факт не найден")
        return fact

    @app.delete("/memory/{key}")
    async def forget(key: str, request: Request, identity: Identity = Depends(identity_dep)):
        st = request.app.state
        keep_index = await fault_fired(st, "stale_vector_memory")
        deleted = await st.memory.forget(identity.user_id, key, keep_index=keep_index)
        if not deleted:
            raise HTTPException(status_code=404, detail="Факт не найден")
        return {"key": key, "deleted": True, "index_cleanup": "skipped_by_fault" if keep_index else "done"}

    @app.get("/dialogs/{session_id}")
    async def get_dialog(session_id: str, request: Request, identity: Identity = Depends(identity_dep)):
        st = request.app.state
        rows = await st.db.fetch("SELECT role, text, request_id, created_at FROM messages WHERE dialog_id = $1 ORDER BY id", dialog_key(identity, session_id))
        return {"session_id": session_id, "messages": [{"role": r["role"], "text": r["text"], "request_id": r["request_id"], "created_at": r["created_at"].isoformat()} for r in rows]}

    @app.get("/requests/{request_id}")
    async def get_request(request_id: str, request: Request, identity: Identity = Depends(identity_dep)):
        st = request.app.state
        row = await st.db.fetchrow("SELECT * FROM agent_requests WHERE request_id = $1 AND user_id = $2", request_id, identity.user_id)
        if row is None:
            raise HTTPException(status_code=404, detail="Запрос не найден")
        out = {k: v for k, v in dict(row).items() if k not in ("trace", "fingerprint")}
        for k in ("sources", "tools", "proposal"):
            if out.get(k):
                out[k] = json.loads(out[k])
        for k in ("created_at", "finished_at"):
            if out.get(k):
                out[k] = out[k].isoformat()
        if not st.settings.live and row["trace"]:
            out["trace"] = json.loads(row["trace"])
        return out

    async def fault_fired(st, name):
        async with st.db.pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow("SELECT armed FROM faults WHERE name = $1 FOR UPDATE", name)
                if row and row["armed"]:
                    await conn.execute("UPDATE faults SET armed = FALSE WHERE name = $1", name)
                    return True
        return False

    @app.post("/eval/fault/{name}")
    async def arm_fault(name: str, request: Request, x_eval_key: str | None = Header(default=None)):
        st = request.app.state
        check_eval_access(st.settings, x_eval_key)
        if name not in FAULTS:
            raise HTTPException(status_code=400, detail="Неизвестный сбой")
        if name == "lost_write_response_once":
            response = await st.domain.post(f"/eval/fault/{name}", headers={"x-eval-key": x_eval_key or ""})
            return response.json()
        await st.db.execute("INSERT INTO faults (name, armed) VALUES ($1, TRUE) ON CONFLICT (name) DO UPDATE SET armed = TRUE", name)
        return {"fault": name, "armed": True}

    @app.post("/eval/reset")
    async def reset(request: Request, x_eval_key: str | None = Header(default=None)):
        st = request.app.state
        check_eval_access(st.settings, x_eval_key)
        await st.db.execute("TRUNCATE confirmations, proposals, messages, agent_requests, dialogs, memory_index, memory_facts, faults")
        response = await st.domain.post("/eval/reset", headers={"x-eval-key": x_eval_key or ""})
        return {"reset": "agent", "domain": response.json()}

    @app.post("/eval/restart")
    async def restart(request: Request, x_eval_key: str | None = Header(default=None)):
        st = request.app.state
        check_eval_access(st.settings, x_eval_key)

        async def exit_soon():
            await asyncio.sleep(0.3)
            os._exit(0)

        asyncio.create_task(exit_soon())
        return {"restarting": True}

    return app


app = create_app()
