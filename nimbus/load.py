import argparse
import asyncio
import json
import os
import secrets
import statistics
import sys
import time

import httpx

from .evaluate import AGENT, send_message, wait_health

PROMPTS = [
    "Какой максимальный размер файла на тарифе Team?",
    "Какой у нас сейчас тариф и сколько места занято?",
    "Есть ли сейчас сбой загрузки файлов?",
    "Сколько дней файл хранится в корзине на Business?",
    "Когда вышел мобильный клиент NimbusDesk?",
]


async def one(client, index, measured):
    session = f"load-{secrets.token_hex(4)}"
    started = time.monotonic()
    try:
        result = await send_message(client, "alice", session, PROMPTS[index % len(PROMPTS)])
        row = {
            "index": index, "measured": measured, "prompt": PROMPTS[index % len(PROMPTS)], "state": result["state"], "error": result["error"],
            "request_id": result["request_id"], "server_ttft_ms": result["ttft_ms"], "client_ttft_ms": result["client_ttft_ms"],
            "server_duration_ms": result["duration_ms"], "client_duration_ms": int((time.monotonic() - started) * 1000),
            "tools": [t["name"] for t in result["tools"] or []], "sources": result["sources"],
        }
    except Exception as exc:
        row = {"index": index, "measured": measured, "state": "client_error", "error": exc.__class__.__name__,
               "client_duration_ms": int((time.monotonic() - started) * 1000), "server_ttft_ms": None, "client_ttft_ms": None}
    return row


async def run(concurrency, requests, warmup):
    async with httpx.AsyncClient() as client:
        if not await wait_health(client, 120):
            sys.exit("агент не отвечает")
        for i in range(warmup):
            row = await one(client, i, False)
            print(f"warmup {i}: {row['state']} {row.get('client_duration_ms')} ms", file=sys.stderr, flush=True)
        semaphore = asyncio.Semaphore(concurrency)

        async def guarded(i):
            async with semaphore:
                row = await one(client, i, True)
                row["concurrency"] = concurrency
                print(f"request {i}: {row['state']} ttft={row.get('client_ttft_ms')} dur={row.get('client_duration_ms')}", file=sys.stderr, flush=True)
                return row

        started = time.monotonic()
        rows = await asyncio.gather(*(guarded(i) for i in range(requests)))
        wall = int((time.monotonic() - started) * 1000)
        for row in rows:
            row["wall_ms_total"] = wall
            print(json.dumps(row, ensure_ascii=False), flush=True)


def summary(stream):
    rows = [json.loads(line) for line in stream if line.strip()]
    rows = [r for r in rows if r.get("measured")]
    if not rows:
        print("нет измеренных запросов")
        return
    ok = [r for r in rows if r["state"] == "completed"]
    ttft = [r["client_ttft_ms"] for r in ok if r.get("client_ttft_ms") is not None]
    durations = [r["client_duration_ms"] for r in rows if r.get("client_duration_ms") is not None]
    print(f"concurrency: {rows[0].get('concurrency')}  requests: {len(rows)}  errors: {len(rows) - len(ok)} ({(len(rows) - len(ok)) / len(rows):.0%})")
    print(f"median TTFT (client, first non-empty text): {statistics.median(ttft) if ttft else None} ms")
    print(f"median duration (client): {statistics.median(durations) if durations else None} ms")
    print(f"wall time for the level: {rows[0].get('wall_ms_total')} ms")
    states = {}
    for r in rows:
        states[r["state"]] = states.get(r["state"], 0) + 1
    print("states:", states)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--requests", type=int, default=10)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--summary", action="store_true")
    args = parser.parse_args()
    if args.summary:
        summary(sys.stdin)
    else:
        asyncio.run(run(args.concurrency, args.requests, args.warmup))


if __name__ == "__main__":
    main()
