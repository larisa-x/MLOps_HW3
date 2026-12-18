import secrets
from pathlib import Path

root = Path(__file__).resolve().parent.parent
target = root / ".env"
if target.exists():
    print(".env уже существует, не трогаю")
    raise SystemExit(0)

lines = []
for line in (root / ".env.example").read_text(encoding="utf-8").splitlines():
    if line.startswith("NIMBUS_TOKEN_") or line.startswith("EVAL_KEY="):
        name = line.split("=", 1)[0]
        line = f"{name}={secrets.token_hex(16)}"
    lines.append(line)
target.write_text("\n".join(lines) + "\n", encoding="utf-8")
print("создан .env: впишите LLM_API_KEY и при необходимости адрес и модель провайдера")
