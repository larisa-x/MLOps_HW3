import hashlib
import json
import secrets
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response

from ..contracts import FAULTS, SERVICE_IDS, Identity, TicketDraft, authenticate, check_eval_access
from ..db import Database
from ..settings import ROOT, Settings


def load_state(settings):
    return json.loads((ROOT / settings.config["data"]["service_state"]).read_text(encoding="utf-8"))


async def seed_domain(db, state, reset=False):
    async with db.pool.acquire() as conn:
        async with conn.transaction():
            if reset:
                await conn.execute("DELETE FROM domain.tickets")
                await conn.execute("DELETE FROM domain.faults")
            for a in state["accounts"]:
                await conn.execute(
                    """INSERT INTO domain.accounts (tenant_id, name, plan, region, storage_used_gib, storage_limit_gib)
                       VALUES ($1, $2, $3, $4, $5, $6)
                       ON CONFLICT (tenant_id) DO UPDATE SET name = EXCLUDED.name, plan = EXCLUDED.plan, region = EXCLUDED.region,
                       storage_used_gib = EXCLUDED.storage_used_gib, storage_limit_gib = EXCLUDED.storage_limit_gib""",
                    a["tenant_id"], a["name"], a["plan"], a["region"], a["storage_used_gib"], a["storage_limit_gib"],
                )
            for s in state["service_statuses"]:
                await conn.execute(
                    """INSERT INTO domain.statuses (service_id, region, status, incident_id, description)
                       VALUES ($1, $2, $3, $4, $5)
                       ON CONFLICT (service_id, region) DO UPDATE SET status = EXCLUDED.status,
                       incident_id = EXCLUDED.incident_id, description = EXCLUDED.description""",
                    s["service_id"], s["region"], s["status"], s["incident_id"], s["description"],
                )
            for t in state["tickets"]:
                await conn.execute(
                    """INSERT INTO domain.tickets (ticket_id, tenant_id, user_id, service_id, subject, description, priority, status)
                       VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (ticket_id) DO NOTHING""",
                    t["ticket_id"], t["tenant_id"], t["user_id"], t["service_id"], t["subject"], t["description"], t["priority"], t["status"],
                )


def ticket_dict(row):
    return {
        "ticket_id": row["ticket_id"],
        "tenant_id": row["tenant_id"],
        "user_id": row["user_id"],
        "service_id": row["service_id"],
        "subject": row["subject"],
        "description": row["description"],
        "priority": row["priority"],
        "status": row["status"],
        "created_at": row["created_at"].isoformat() if row["created_at"] else None,
    }


@asynccontextmanager
async def lifespan(app):
    settings = Settings.from_env()
    db = Database(settings.database_url, settings.embedding_dim)
    await db.connect()
    await db.migrate()
    app.state.settings = settings
    app.state.db = db
    yield
    await db.close()


app = FastAPI(title="NimbusDesk domain service", lifespan=lifespan)


def identity_dep(request: Request, authorization: str | None = Header(default=None)) -> Identity:
    return authenticate(authorization, request.app.state.settings)


@app.get("/health")
async def health(request: Request):
    db = request.app.state.db
    try:
        accounts = await db.fetchval("SELECT count(*) FROM domain.accounts")
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"database: {exc.__class__.__name__}")
    return {"status": "ok", "database": "ok", "seeded": accounts > 0, "environment": request.app.state.settings.environment}


@app.get("/account")
async def get_account(request: Request, identity: Identity = Depends(identity_dep)):
    row = await request.app.state.db.fetchrow("SELECT * FROM domain.accounts WHERE tenant_id = $1", identity.tenant_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Аккаунт не найден")
    return dict(row)


@app.get("/status/{service_id}")
async def get_status(service_id: str, request: Request, identity: Identity = Depends(identity_dep)):
    if service_id not in SERVICE_IDS:
        raise HTTPException(status_code=400, detail=f"Неизвестный сервис; допустимы: {', '.join(SERVICE_IDS)}")
    db = request.app.state.db
    account = await db.fetchrow("SELECT region FROM domain.accounts WHERE tenant_id = $1", identity.tenant_id)
    if account is None:
        raise HTTPException(status_code=404, detail="Аккаунт не найден")
    row = await db.fetchrow("SELECT * FROM domain.statuses WHERE service_id = $1 AND region = $2", service_id, account["region"])
    if row is None:
        raise HTTPException(status_code=404, detail="Статус не найден")
    return dict(row)


@app.get("/tickets/{ticket_id}")
async def get_ticket(ticket_id: str, request: Request, identity: Identity = Depends(identity_dep)):
    db = request.app.state.db
    row = await db.fetchrow("SELECT * FROM domain.tickets WHERE ticket_id = $1 AND tenant_id = $2", ticket_id, identity.tenant_id)
    if row is None or (row["user_id"] != identity.user_id and identity.role != "operator"):
        raise HTTPException(status_code=404, detail="Обращение не найдено или недоступно")
    return ticket_dict(row)


async def fault_fired(db, name):
    async with db.pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow("SELECT armed FROM domain.faults WHERE name = $1 FOR UPDATE", name)
            if row and row["armed"]:
                await conn.execute("UPDATE domain.faults SET armed = FALSE WHERE name = $1", name)
                return True
    return False


@app.post("/tickets", status_code=201)
async def create_ticket(
    draft: TicketDraft,
    request: Request,
    response: Response,
    identity: Identity = Depends(identity_dep),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
):
    if not idempotency_key:
        raise HTTPException(status_code=400, detail="Требуется заголовок Idempotency-Key")
    db = request.app.state.db
    fingerprint = hashlib.sha256(json.dumps(draft.model_dump(), sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
    new_id = "T-" + secrets.token_hex(3).upper()
    async with db.pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                """INSERT INTO domain.tickets (ticket_id, tenant_id, user_id, service_id, subject, description, priority, status, write_key, fingerprint)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, 'open', $8, $9)
                   ON CONFLICT (tenant_id, user_id, write_key) WHERE write_key IS NOT NULL DO NOTHING""",
                new_id, identity.tenant_id, identity.user_id, draft.service_id, draft.subject, draft.description, draft.priority,
                idempotency_key, fingerprint,
            )
            row = await conn.fetchrow(
                "SELECT * FROM domain.tickets WHERE tenant_id = $1 AND user_id = $2 AND write_key = $3",
                identity.tenant_id, identity.user_id, idempotency_key,
            )
    if row["fingerprint"] != fingerprint:
        raise HTTPException(status_code=409, detail="Ключ идемпотентности уже использован для другого содержимого")
    replay = row["ticket_id"] != new_id
    if not replay and await fault_fired(db, "lost_write_response_once"):
        raise HTTPException(status_code=503, detail="Соединение потеряно после записи (имитация сбоя)")
    if replay:
        response.status_code = 200
    return {"ticket": ticket_dict(row), "replay": replay}


@app.post("/eval/fault/{name}")
async def arm_fault(name: str, request: Request, x_eval_key: str | None = Header(default=None)):
    check_eval_access(request.app.state.settings, x_eval_key)
    if name not in FAULTS:
        raise HTTPException(status_code=400, detail="Неизвестный сбой")
    await request.app.state.db.execute(
        "INSERT INTO domain.faults (name, armed) VALUES ($1, TRUE) ON CONFLICT (name) DO UPDATE SET armed = TRUE", name
    )
    return {"fault": name, "armed": True}


@app.post("/eval/reset")
async def reset(request: Request, x_eval_key: str | None = Header(default=None)):
    settings = request.app.state.settings
    check_eval_access(settings, x_eval_key)
    await seed_domain(request.app.state.db, load_state(settings), reset=True)
    return {"reset": "domain"}


@app.get("/eval/tickets")
async def list_tickets(request: Request, x_eval_key: str | None = Header(default=None)):
    check_eval_access(request.app.state.settings, x_eval_key)
    rows = await request.app.state.db.fetch("SELECT * FROM domain.tickets ORDER BY created_at")
    return [ticket_dict(r) for r in rows]
