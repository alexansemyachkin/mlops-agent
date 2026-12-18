# Настройки окружения (адреса, секреты) + версионируемый конфиг агента (configs/*.yaml)
import hashlib
import json
import os
from functools import lru_cache
from pathlib import Path

import yaml

ROOT = Path(os.getenv("APP_ROOT", "/code"))

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/app")
QDRANT_URL = os.getenv("QDRANT_URL", "http://localhost:6333")
DOMAIN_URL = os.getenv("DOMAIN_URL", "http://localhost:8100")
DOMAIN_SERVICE_TOKEN = os.getenv("DOMAIN_SERVICE_TOKEN", "dev-domain-token")
DOMAIN_TIMEOUT_S = float(os.getenv("DOMAIN_TIMEOUT_S", "3"))
LLM_BASE_URL = os.getenv("LLM_BASE_URL", "http://localhost:8001/v1")
LLM_API_KEY = os.getenv("LLM_API_KEY", "local")
LLM_MODEL_OVERRIDE = os.getenv("LLM_MODEL", "")
EMBEDDING_MODEL = os.getenv("EMBEDDING_MODEL", "intfloat/multilingual-e5-base")
OTEL_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
KB_COLLECTION = os.getenv("KB_COLLECTION", "kb")
MEMORY_COLLECTION = os.getenv("MEMORY_COLLECTION", "memory")
DATA_DIR = Path(os.getenv("DATA_DIR", str(ROOT / "data")))
APP_CONFIG = os.getenv("APP_CONFIG", "baseline")

STATE = json.loads((DATA_DIR / "service_state.json").read_text(encoding="utf-8"))
IDENTITIES = {i["user_id"]: i for i in STATE["identities"]}


def user_tokens():
    # непрозрачные токены тестовых пользователей: TOKEN_ALICE=... в .env
    tokens = {}
    for user_id in IDENTITIES:
        tok = os.getenv(f"TOKEN_{user_id.upper()}")
        if tok:
            tokens[tok] = user_id
    return tokens


@lru_cache(maxsize=4)
def load_config(name: str = APP_CONFIG):
    path = ROOT / "configs" / f"{name}.yaml"
    raw = path.read_text(encoding="utf-8")
    cfg = yaml.safe_load(raw)
    prompt = (ROOT / cfg["prompt_file"]).read_text(encoding="utf-8")
    cfg["system_prompt"] = prompt
    if LLM_MODEL_OVERRIDE:
        cfg["model"] = LLM_MODEL_OVERRIDE
    digest = hashlib.sha256((raw + prompt + cfg["model"]).encode()).hexdigest()[:10]
    # версия кода агента + схем инструментов: хеш исходников app/*.py
    code = hashlib.sha256(b"".join(p.read_bytes() for p in sorted((ROOT / "app").glob("*.py")))).hexdigest()[:8]
    cfg["code_version"] = code
    cfg["config_version"] = f"{cfg['name']}@{digest}+code.{code}"
    return cfg
