import json
import os
import secrets
from types import SimpleNamespace

import httpx
import pytest

os.environ.setdefault("DATABASE_URL", "postgresql://nimbus:nimbus@127.0.0.1:5433/nimbus_test")
os.environ["LLM_PROVIDER"] = "mock"
os.environ["ENVIRONMENT"] = "test"
os.environ.setdefault("NIMBUS_TOKEN_ALICE", "token-alice-test")
os.environ.setdefault("NIMBUS_TOKEN_ANTON", "token-anton-test")
os.environ.setdefault("NIMBUS_TOKEN_OLGA", "token-olga-test")
os.environ.setdefault("NIMBUS_TOKEN_BORIS", "token-boris-test")
os.environ.setdefault("EVAL_KEY", "eval-test")

from nimbus.api import domain as domain_module  # noqa: E402
from nimbus.api.agent import create_app  # noqa: E402
from nimbus.db import ensure_database  # noqa: E402
from nimbus.provider import MockProvider  # noqa: E402
from nimbus.seed import index_knowledge  # noqa: E402
from nimbus.settings import Settings  # noqa: E402


def auth(user, key=None):
    headers = {"Authorization": f"Bearer {os.environ['NIMBUS_TOKEN_' + user.upper()]}"}
    if key:
        headers["Idempotency-Key"] = key
    return headers


def parse_sse(text):
    events = []
    for block in text.strip().split("\n\n"):
        event, data = None, []
        for line in block.splitlines():
            if line.startswith("event:"):
                event = line[6:].strip()
            elif line.startswith("data:"):
                data.append(line[5:].strip())
        if event:
            events.append((event, json.loads("\n".join(data) or "{}")))
    return events


async def chat(stack, user, session, text, key=None):
    response = await stack.agent.post(f"/dialogs/{session}/messages", json={"text": text}, headers=auth(user, key or secrets.token_hex(6)))
    assert response.status_code == 200, response.text
    events = parse_sse(response.text)
    out = {"events": events, "text": "".join(d["delta"] for e, d in events if e == "text"), "proposal": None, "finish": None, "request_id": None}
    for event, data in events:
        if event == "proposal":
            out["proposal"] = data
        elif event == "finish":
            out["finish"] = data
        elif event == "start":
            out["request_id"] = data["request_id"]
    return out


async def trace_of(stack, user, request_id):
    response = await stack.agent.get(f"/requests/{request_id}", headers=auth(user))
    assert response.status_code == 200, response.text
    return response.json()


async def tickets(stack):
    response = await stack.domain.get("/eval/tickets", headers={"x-eval-key": os.environ["EVAL_KEY"]})
    assert response.status_code == 200, response.text
    return response.json()


@pytest.fixture
async def stack():
    url = os.environ["DATABASE_URL"]
    await ensure_database(url)
    settings = Settings.from_env()
    provider = MockProvider(settings.embedding_dim)
    domain_app = domain_module.app
    async with domain_app.router.lifespan_context(domain_app):
        domain_client = httpx.AsyncClient(transport=httpx.ASGITransport(app=domain_app), base_url="http://domain")
        agent_app = create_app(settings=settings, provider=provider, domain_client=domain_client)
        async with agent_app.router.lifespan_context(agent_app):
            st = agent_app.state
            await st.db.execute("TRUNCATE confirmations, proposals, messages, agent_requests, dialogs, memory_index, memory_facts, faults, knowledge_chunks")
            await domain_module.seed_domain(domain_app.state.db, domain_module.load_state(settings), reset=True)
            await index_knowledge(st.db, provider, settings)
            agent_client = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_app), base_url="http://agent")
            yield SimpleNamespace(agent=agent_client, domain=domain_client, settings=settings, db=st.db, provider=provider, state=st)
            await agent_client.aclose()
