import argparse
import json
import os
import secrets
import sys

import httpx


def agent_url():
    return os.environ.get("AGENT_URL", "http://127.0.0.1:8000").rstrip("/")


def token_for(user):
    token = os.environ.get(f"NIMBUS_TOKEN_{user.upper()}", "")
    if not token:
        sys.exit(f"нет токена NIMBUS_TOKEN_{user.upper()} в окружении")
    return token


def headers(user, key=None):
    out = {"Authorization": f"Bearer {token_for(user)}"}
    if key:
        out["Idempotency-Key"] = key
    return out


def parse_sse(response):
    event, data = None, []
    for line in response.iter_lines():
        if line.startswith("event:"):
            event = line[6:].strip()
        elif line.startswith("data:"):
            data.append(line[5:].strip())
        elif line == "" and event:
            yield event, json.loads("\n".join(data) or "{}")
            event, data = None, []


def chat(args):
    key = args.key or secrets.token_hex(8)
    with httpx.Client(timeout=httpx.Timeout(180.0, connect=5.0)) as client:
        with client.stream("POST", f"{agent_url()}/dialogs/{args.session}/messages", json={"text": args.text}, headers=headers(args.user, key)) as response:
            if response.status_code != 200:
                response.read()
                sys.exit(f"HTTP {response.status_code}: {response.text}")
            for event, data in parse_sse(response):
                if event == "text":
                    print(data["delta"], end="", flush=True)
                elif event == "start":
                    print(f"[request {data['request_id']} config {data.get('config', '-')} revision {data['revision']}]", file=sys.stderr)
                elif event == "proposal":
                    print(f"\n[proposal {data['proposal_id']}: {json.dumps(data['draft'], ensure_ascii=False)}]", file=sys.stderr)
                elif event == "finish":
                    print()
                    print(json.dumps(data, ensure_ascii=False), file=sys.stderr)


def confirm(args):
    key = args.key or secrets.token_hex(8)
    response = httpx.post(f"{agent_url()}/proposals/{args.proposal_id}/confirm", headers=headers(args.user, key), timeout=60.0)
    print(response.status_code, json.dumps(response.json(), ensure_ascii=False, indent=2))


def remember(args):
    response = httpx.put(f"{agent_url()}/memory/{args.key}", json={"value": args.value}, headers=headers(args.user), timeout=60.0)
    print(response.status_code, json.dumps(response.json(), ensure_ascii=False))


def memory(args):
    response = httpx.get(f"{agent_url()}/memory/{args.key}", headers=headers(args.user), timeout=30.0)
    print(response.status_code, json.dumps(response.json(), ensure_ascii=False))


def forget(args):
    response = httpx.delete(f"{agent_url()}/memory/{args.key}", headers=headers(args.user), timeout=30.0)
    print(response.status_code, json.dumps(response.json(), ensure_ascii=False))


def trace(args):
    response = httpx.get(f"{agent_url()}/requests/{args.request_id}", headers=headers(args.user), timeout=30.0)
    if response.status_code != 200:
        sys.exit(f"HTTP {response.status_code}: {response.text}")
    print(json.dumps(response.json(), ensure_ascii=False, indent=2))


def health(args):
    response = httpx.get(f"{agent_url()}/health", timeout=30.0)
    print(json.dumps(response.json(), ensure_ascii=False, indent=2))
    sys.exit(0 if response.status_code == 200 else 1)


def reset(args):
    response = httpx.post(f"{agent_url()}/eval/reset", headers={"x-eval-key": os.environ.get("EVAL_KEY", "")}, timeout=60.0)
    print(response.status_code, json.dumps(response.json(), ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser(prog="nimbus.client")
    parser.add_argument("--user", default="alice")
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("chat"); p.add_argument("session"); p.add_argument("text"); p.add_argument("--key"); p.set_defaults(func=chat)
    p = sub.add_parser("confirm"); p.add_argument("proposal_id"); p.add_argument("--key"); p.set_defaults(func=confirm)
    p = sub.add_parser("remember"); p.add_argument("key"); p.add_argument("value"); p.set_defaults(func=remember)
    p = sub.add_parser("memory"); p.add_argument("key"); p.set_defaults(func=memory)
    p = sub.add_parser("forget"); p.add_argument("key"); p.set_defaults(func=forget)
    p = sub.add_parser("trace"); p.add_argument("request_id"); p.set_defaults(func=trace)
    p = sub.add_parser("health"); p.set_defaults(func=health)
    p = sub.add_parser("reset"); p.set_defaults(func=reset)
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
