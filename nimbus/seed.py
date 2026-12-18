import asyncio
import json
import sys

from .api.domain import load_state, seed_domain
from .db import Database, vector_literal
from .provider import ProviderError, make_provider
from .retrieval import chunk_text
from .settings import ROOT, Settings


async def index_knowledge(db, provider, settings):
    config = settings.config
    docs = [json.loads(line) for line in (ROOT / config["data"]["knowledge"]).read_text(encoding="utf-8").splitlines() if line.strip()]
    public = [d for d in docs if d["scope"] == "public"]
    existing = {
        (r["document_id"], r["version"], r["chunk_id"])
        for r in await db.fetch("SELECT document_id, version, chunk_id FROM knowledge_chunks WHERE embedding_model = $1", settings.embedding_model)
    }
    pending = []
    for d in public:
        for chunk_id, text in enumerate(chunk_text(d["text"], config["retrieval"]["chunk_chars"])):
            if (d["document_id"], d["version"], chunk_id) not in existing:
                pending.append((d, chunk_id, text))
    if pending:
        vectors = await provider.embed([f"{d['title']}. {text}" for d, _, text in pending])
        async with db.pool.acquire() as conn:
            async with conn.transaction():
                for (d, chunk_id, text), vector in zip(pending, vectors):
                    await conn.execute(
                        """INSERT INTO knowledge_chunks (document_id, version, chunk_id, title, text, scope, tenant_id, status, source_kind, is_current, embedding, embedding_model)
                           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::text::vector, $12)
                           ON CONFLICT (document_id, version, chunk_id) DO NOTHING""",
                        d["document_id"], d["version"], chunk_id, d["title"], text, d["scope"], d.get("tenant_id"), d["status"], d["source_kind"],
                        d["status"] == "current", vector_literal(vector), settings.embedding_model,
                    )
    current = {}
    for d in public:
        if d["status"] == "current":
            current[d["document_id"]] = max(current.get(d["document_id"], 0), d["version"])
    async with db.pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("UPDATE knowledge_chunks SET is_current = FALSE")
            for document_id, version in current.items():
                await conn.execute("UPDATE knowledge_chunks SET is_current = TRUE WHERE document_id = $1 AND version = $2", document_id, version)
    total = await db.fetchval("SELECT count(*) FROM knowledge_chunks")
    active = await db.fetchval("SELECT count(*) FROM knowledge_chunks WHERE is_current")
    return {"documents_public": len(public), "chunks_new": len(pending), "chunks_total": total, "chunks_current": active}


async def main():
    settings = Settings.from_env()
    db = Database(settings.database_url, settings.embedding_dim)
    await db.connect()
    await db.migrate()
    provider = make_provider(settings)
    try:
        await seed_domain(db, load_state(settings), reset=False)
        print("domain: аккаунты, статусы и исходные обращения загружены; созданные обращения сохранены")
        try:
            summary = await index_knowledge(db, provider, settings)
        except ProviderError as exc:
            print(f"knowledge: эмбеддинги недоступны ({exc}); индекс не обновлён", file=sys.stderr)
            return 1
        print("knowledge:", json.dumps(summary, ensure_ascii=False))
        return 0
    finally:
        await provider.close()
        await db.close()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
