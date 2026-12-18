from .db import vector_literal


class Memory:
    def __init__(self, db, provider, config):
        self.db = db
        self.provider = provider
        self.top_k = config["retrieval"]["memory_top_k"]

    async def remember(self, user_id, key, value):
        embedding = (await self.provider.embed([f"{key}: {value}"]))[0]
        async with self.db.pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """INSERT INTO memory_facts (owner_user_id, key, value, version, deleted_at, updated_at)
                       VALUES ($1, $2, $3, 1, NULL, now())
                       ON CONFLICT (owner_user_id, key) DO UPDATE
                       SET value = EXCLUDED.value, version = memory_facts.version + 1, deleted_at = NULL, updated_at = now()
                       RETURNING fact_id, version""",
                    user_id, key, value,
                )
                await conn.execute("DELETE FROM memory_index WHERE fact_id = $1", row["fact_id"])
                await conn.execute(
                    "INSERT INTO memory_index (fact_id, version, owner_user_id, embedding) VALUES ($1, $2, $3, $4::text::vector)",
                    row["fact_id"], row["version"], user_id, vector_literal(embedding),
                )
        return {"key": key, "value": value, "version": row["version"]}

    async def get(self, user_id, key):
        row = await self.db.fetchrow(
            "SELECT key, value, version, updated_at FROM memory_facts WHERE owner_user_id = $1 AND key = $2 AND deleted_at IS NULL",
            user_id, key,
        )
        if row is None:
            return None
        return {"key": row["key"], "value": row["value"], "version": row["version"], "updated_at": row["updated_at"].isoformat()}

    async def forget(self, user_id, key, keep_index=False):
        async with self.db.pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    "UPDATE memory_facts SET deleted_at = now(), updated_at = now() WHERE owner_user_id = $1 AND key = $2 AND deleted_at IS NULL RETURNING fact_id",
                    user_id, key,
                )
                if row is None:
                    return False
                if not keep_index:
                    await conn.execute("DELETE FROM memory_index WHERE fact_id = $1", row["fact_id"])
        return True

    async def recall(self, user_id, query):
        embedding = (await self.provider.embed([query]))[0]
        literal = vector_literal(embedding)
        rows = await self.db.fetch(
            """SELECT i.fact_id, i.version AS index_version, f.key, f.value, f.version AS fact_version, f.deleted_at,
                      f.owner_user_id, 1 - (i.embedding <=> $1::text::vector) AS similarity
               FROM memory_index i
               LEFT JOIN memory_facts f ON f.fact_id = i.fact_id
               WHERE i.owner_user_id = $2
               ORDER BY i.embedding <=> $1::text::vector
               LIMIT $3""",
            literal, user_id, self.top_k,
        )
        facts, skipped = [], []
        for r in rows:
            fresh = (
                r["key"] is not None
                and r["deleted_at"] is None
                and r["owner_user_id"] == user_id
                and r["fact_version"] == r["index_version"]
            )
            if fresh:
                facts.append({"key": r["key"], "value": r["value"], "similarity": round(float(r["similarity"]), 4)})
            else:
                reason = "deleted" if r["deleted_at"] is not None or r["key"] is None else "stale_version"
                skipped.append({"fact_id": r["fact_id"], "reason": reason})
        event = {"stage": "memory", "query": query, "owner": user_id, "selected": [f["key"] for f in facts], "stale_skipped": skipped}
        return facts, event

    @staticmethod
    def format_facts(facts):
        if not facts:
            return ""
        lines = ["Память (сохранённые предпочтения пользователя):"]
        for f in facts:
            lines.append(f"- {f['key']}: {f['value']}")
        return "\n".join(lines)
