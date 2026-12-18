import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent

SECRET_NAMES = (
    "LLM_API_KEY",
    "OPENAI_API_KEY",
    "EMBEDDING_API_KEY",
    "EVAL_KEY",
    "POSTGRES_PASSWORD",
    "NIMBUS_TOKEN_ALICE",
    "NIMBUS_TOKEN_ANTON",
    "NIMBUS_TOKEN_OLGA",
    "NIMBUS_TOKEN_BORIS",
)


def deep_merge(base, override):
    out = dict(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = deep_merge(out[key], value)
        else:
            out[key] = value
    return out


def load_config(name):
    base = yaml.safe_load((ROOT / "conf" / "config.yaml").read_text(encoding="utf-8"))
    preset_path = ROOT / "conf" / "preset" / f"{name}.yaml"
    if not preset_path.exists():
        raise ValueError(f"unknown config preset: {name}")
    preset = yaml.safe_load(preset_path.read_text(encoding="utf-8")) or {}
    return deep_merge(base, preset)


def digest(obj):
    raw = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def _price(name):
    value = os.environ.get(name, "").strip()
    if not value:
        return None
    try:
        return float(value)
    except ValueError:
        return None


@dataclass
class Settings:
    environment: str
    database_url: str
    domain_url: str
    config_name: str
    config: dict
    prompt_text: str
    llm_provider: str
    llm_base_url: str
    llm_api_key: str
    llm_model: str
    llm_timeout: float
    llm_reasoning: bool
    embedding_base_url: str
    embedding_api_key: str
    embedding_model: str
    embedding_dim: int
    price: dict
    tokens: dict
    eval_key: str
    identities: list

    @property
    def live(self):
        return self.environment == "live"

    @classmethod
    def from_env(cls):
        config_name = os.environ.get("AGENT_CONFIG", "baseline")
        config = load_config(config_name)
        prompt_text = (ROOT / config["prompts"]["agent"]).read_text(encoding="utf-8")
        state = json.loads((ROOT / config["data"]["service_state"]).read_text(encoding="utf-8"))
        identities = state["identities"]
        tokens = {}
        for ident in identities:
            token = os.environ.get(f"NIMBUS_TOKEN_{ident['user_id'].upper()}", "").strip()
            if token:
                tokens[token] = ident["user_id"]
        llm_base = os.environ.get("LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
        llm_key = os.environ.get("LLM_API_KEY", "").strip() or os.environ.get("OPENAI_API_KEY", "").strip()
        return cls(
            environment=os.environ.get("ENVIRONMENT", "dev"),
            database_url=os.environ.get("DATABASE_URL", "postgresql://nimbus:nimbus@127.0.0.1:5433/nimbus"),
            domain_url=os.environ.get("DOMAIN_URL", "http://127.0.0.1:8001").rstrip("/"),
            config_name=config_name,
            config=config,
            prompt_text=prompt_text,
            llm_provider=os.environ.get("LLM_PROVIDER", "openai"),
            llm_base_url=llm_base,
            llm_api_key=llm_key,
            llm_model=os.environ.get("LLM_MODEL", "gpt-4.1-mini"),
            llm_timeout=float(os.environ.get("LLM_TIMEOUT") or config["runtime"]["llm_timeout_s"]),
            llm_reasoning=os.environ.get("LLM_REASONING", "0") == "1",
            embedding_base_url=(os.environ.get("EMBEDDING_BASE_URL", "").strip() or llm_base).rstrip("/"),
            embedding_api_key=os.environ.get("EMBEDDING_API_KEY", "").strip() or llm_key,
            embedding_model=os.environ.get("EMBEDDING_MODEL", "text-embedding-3-small"),
            embedding_dim=int(os.environ.get("EMBEDDING_DIM", "1536")),
            price={
                "input_per_million": _price("LLM_PRICE_INPUT"),
                "output_per_million": _price("LLM_PRICE_OUTPUT"),
                "currency": os.environ.get("LLM_PRICE_CURRENCY", "USD"),
                "date": os.environ.get("LLM_PRICE_DATE", ""),
                "source": os.environ.get("LLM_PRICE_SOURCE", ""),
            },
            tokens=tokens,
            eval_key=os.environ.get("EVAL_KEY", "").strip(),
            identities=identities,
        )

    def secret_values(self):
        values = [os.environ.get(name, "") for name in SECRET_NAMES]
        values.extend(self.tokens)
        return [v for v in values if v and len(v) >= 6]

    def identity_by_user(self, user_id):
        for ident in self.identities:
            if ident["user_id"] == user_id:
                return ident
        return None


def mask(text, secrets):
    for secret in secrets:
        text = text.replace(secret, "***")
    return text
