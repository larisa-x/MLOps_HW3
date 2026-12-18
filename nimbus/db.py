from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import asyncpg

SCHEMA_PATH = Path(__file__).resolve().parent / "schema.sql"


def vector_literal(values):
    return "[" + ",".join(f"{float(v):.7f}" for v in values) + "]"


class Database:
    def __init__(self, url, dim):
        self.url = url
        self.dim = dim
        self.pool = None

    async def connect(self):
        self.pool = await asyncpg.create_pool(self.url, min_size=1, max_size=10, command_timeout=60)

    async def close(self):
        if self.pool is not None:
            await self.pool.close()
            self.pool = None

    async def migrate(self):
        sql = SCHEMA_PATH.read_text(encoding="utf-8").replace("{DIM}", str(self.dim))
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock(727001)")
                await conn.execute(sql)

    async def fetch(self, query, *args):
        async with self.pool.acquire() as conn:
            return await conn.fetch(query, *args)

    async def fetchrow(self, query, *args):
        async with self.pool.acquire() as conn:
            return await conn.fetchrow(query, *args)

    async def fetchval(self, query, *args):
        async with self.pool.acquire() as conn:
            return await conn.fetchval(query, *args)

    async def execute(self, query, *args):
        async with self.pool.acquire() as conn:
            return await conn.execute(query, *args)


async def ensure_database(url):
    parts = urlsplit(url)
    name = parts.path.lstrip("/")
    admin_url = urlunsplit((parts.scheme, parts.netloc, "/postgres", parts.query, parts.fragment))
    conn = await asyncpg.connect(admin_url)
    try:
        exists = await conn.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", name)
        if not exists:
            await conn.execute(f'CREATE DATABASE "{name}"')
    finally:
        await conn.close()
