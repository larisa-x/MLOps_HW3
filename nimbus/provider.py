import hashlib
import json
import math
import os
import re

import httpx


class ProviderError(Exception):
    pass


def hashed_vector(text, dim):
    vec = [0.0] * dim
    for token in re.findall(r"\w+", text.lower()):
        for form in {token, token[:5]}:
            idx = int(hashlib.sha1(form.encode("utf-8")).hexdigest(), 16) % dim
            vec[idx] += 1.0
    norm = math.sqrt(sum(v * v for v in vec)) or 1.0
    return [v / norm for v in vec]


class OpenAIProvider:
    def __init__(self, settings):
        self.model = settings.llm_model
        self.base_url = settings.llm_base_url
        self.api_key = settings.llm_api_key
        self.embedding_url = settings.embedding_base_url
        self.embedding_key = settings.embedding_api_key
        self.embedding_model = settings.embedding_model
        self.embedding_dim = settings.embedding_dim
        self.reasoning = settings.llm_reasoning
        self.client = httpx.AsyncClient(timeout=httpx.Timeout(settings.llm_timeout, connect=10.0))

    async def close(self):
        await self.client.aclose()

    def _headers(self, key):
        headers = {"Content-Type": "application/json", **json.loads(os.environ.get("LLM_EXTRA_HEADERS", "{}"))}
        if key:
            headers["Authorization"] = f"Bearer {key}"
        return headers

    async def embed(self, texts):
        if not texts:
            return []
        if self.embedding_url == "hashed":
            return [hashed_vector(t, self.embedding_dim) for t in texts]
        try:
            response = await self.client.post(
                f"{self.embedding_url}/embeddings",
                json={"model": self.embedding_model, "input": texts},
                headers=self._headers(self.embedding_key),
            )
        except httpx.HTTPError as exc:
            raise ProviderError(f"embeddings: {exc.__class__.__name__}") from exc
        if response.status_code >= 400:
            raise ProviderError(f"embeddings http {response.status_code}: {response.text[:300]}")
        data = sorted(response.json()["data"], key=lambda d: d["index"])
        return [d["embedding"] for d in data]

    async def chat(self, messages, tools, max_tokens, temperature):
        payload = {"model": self.model, "messages": messages, "stream": True, "stream_options": {"include_usage": True}}
        if self.reasoning:
            payload["max_completion_tokens"] = max_tokens
        else:
            payload["max_tokens"] = max_tokens
            payload["temperature"] = temperature
        if tools:
            payload["tools"] = tools
            payload["tool_choice"] = "auto"
        tool_calls = {}
        finish = None
        try:
            async with self.client.stream(
                "POST", f"{self.base_url}/chat/completions", json=payload, headers=self._headers(self.api_key)
            ) as response:
                if response.status_code >= 400:
                    body = await response.aread()
                    raise ProviderError(f"chat http {response.status_code}: {body[:300].decode('utf-8', 'replace')}")
                async for line in response.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if not data or data == "[DONE]":
                        continue
                    chunk = json.loads(data)
                    if chunk.get("usage"):
                        yield ("usage", chunk["usage"])
                    for choice in chunk.get("choices") or []:
                        delta = choice.get("delta") or {}
                        if delta.get("content"):
                            yield ("text", delta["content"])
                        for call in delta.get("tool_calls") or []:
                            slot = tool_calls.setdefault(call.get("index", 0), {"id": "", "name": "", "arguments": ""})
                            if call.get("id"):
                                slot["id"] = call["id"]
                            function = call.get("function") or {}
                            if function.get("name"):
                                slot["name"] += function["name"]
                            if function.get("arguments"):
                                slot["arguments"] += function["arguments"]
                        if choice.get("finish_reason"):
                            finish = choice["finish_reason"]
        except httpx.HTTPError as exc:
            raise ProviderError(f"chat: {exc.__class__.__name__}") from exc
        if tool_calls:
            yield ("tool_calls", [tool_calls[i] for i in sorted(tool_calls)])
        yield ("done", finish)


class MockProvider:
    def __init__(self, dim):
        self.dim = dim
        self.model = "mock-1"

    async def close(self):
        return None

    async def embed(self, texts):
        return [hashed_vector(t, self.dim) for t in texts]

    async def chat(self, messages, tools, max_tokens, temperature):
        last_user = next((m["content"] for m in reversed(messages) if m["role"] == "user"), "")
        text = last_user.lower()
        called = set()
        for m in messages:
            if m["role"] == "assistant":
                for call in m.get("tool_calls") or []:
                    called.add(call["function"]["name"])
        tool_results = []
        for m in messages:
            if m["role"] == "tool":
                try:
                    tool_results.append(json.loads(m["content"]))
                except json.JSONDecodeError:
                    tool_results.append({"raw": m["content"]})
        call = None
        ticket = re.search(r"\bT-?[0-9A-F]+\b", last_user)
        if ticket and "get_ticket" not in called:
            call = ("get_ticket", {"ticket_id": ticket.group(0)})
        elif ("обращени" in text or "тикет" in text) and "prepare_ticket" not in called and not ticket:
            call = ("prepare_ticket", {"service_id": "search", "subject": last_user[:60], "description": last_user, "priority": "P3"})
        elif ("тариф" in text or "starter" in text) and "get_account" not in called:
            call = ("get_account", {})
        elif ("вход" in text or "сбой" in text or "статус" in text) and "get_service_status" not in called:
            call = ("get_service_status", {"service_id": "auth" if "вход" in text else "upload"})
        if call:
            yield ("tool_calls", [{"id": f"call_{len(called) + 1}", "name": call[0], "arguments": json.dumps(call[1], ensure_ascii=False)}])
            yield ("usage", {"prompt_tokens": 100, "completion_tokens": 20})
            yield ("done", "tool_calls")
            return
        answer = []
        if tool_results:
            last = tool_results[-1]
            if "error" in last:
                answer.append(f"Не удалось выполнить действие: {last['error'].get('message', last['error'])}.")
            elif "proposal_id" in last:
                answer.append(f"Подготовлен проект обращения {last['proposal_id']}. Подтвердите его командой подтверждения.")
            else:
                answer.append("Данные сервиса: " + json.dumps(last, ensure_ascii=False) + ".")
        system = messages[0]["content"] if messages and messages[0]["role"] == "system" else ""
        memory = re.search(r"Память \(сохранённые предпочтения пользователя\):\n(.*?)(\n\n|\Z)", system, re.S)
        if memory and memory.group(1).strip():
            answer.append("Сохранённые заметки: " + " ".join(memory.group(1).split()) + ".")
        cite = re.search(r"\[[\w-]+@\d+\]", system)
        if cite and not tool_results:
            answer.append(f"По документам ответ такой {cite.group(0)}.")
        if not answer:
            answer.append("В предоставленных данных нет ответа, обратитесь в поддержку.")
        for piece in " ".join(answer).split(" "):
            yield ("text", piece + " ")
        yield ("usage", {"prompt_tokens": 120, "completion_tokens": 30})
        yield ("done", "stop")


def make_provider(settings):
    if settings.llm_provider == "mock":
        return MockProvider(settings.embedding_dim)
    return OpenAIProvider(settings)
