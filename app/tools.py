# Инструменты агента: схемы аргументов (pydantic), валидация до исполнения, вызовы HTTP API.
# Контекст пользователя (user_id, tenant, роль, namespace) приходит из доверенного кода,
# а не из аргументов модели: в схемах инструментов этих полей просто нет.
import asyncio
import hashlib
import json
from typing import Literal

import httpx
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from app import db, rag, settings


class ToolError(Exception):
    pass


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")   # лишние поля (например tenant_id) -> ошибка схемы


class SearchArgs(Strict):
    query: str = Field(min_length=2, max_length=500)


class NoArgs(Strict):
    pass


class StatusArgs(Strict):
    service_id: Literal["upload", "auth", "search"]
    region: Literal["eu", "us"]


class TicketArgs(Strict):
    ticket_id: str = Field(pattern=r"^T\d{1,6}$")


class CreateTicketArgs(Strict):
    service_id: Literal["upload", "auth", "search"]
    subject: str = Field(min_length=3, max_length=200)
    description: str = Field(min_length=3, max_length=2000)
    priority: Literal["P1", "P2", "P3"]


SCHEMAS = {
    "search_knowledge": (SearchArgs, "Поиск в базе знаний NimbusDesk (только действующие и доступные пользователю документы)."),
    "get_account": (NoArgs, "Тариф, регион и квота организации текущего пользователя. Организация определяется сервером."),
    "get_service_status": (StatusArgs, "Текущее состояние сервиса upload/auth/search в регионе eu/us. Регион берётся из get_account."),
    "get_ticket": (TicketArgs, "Состояние обращения по ticket_id, если пользователь имеет право его видеть."),
    "create_ticket": (CreateTicketArgs, "Подготовить ПРЕДЛОЖЕНИЕ обращения в поддержку. Обращение НЕ создаётся: "
                                        "пользователь должен отдельно подтвердить его в клиенте."),
}

# схема результата (для документации и проверки в тестах)
RESULT_KEYS = {
    "search_knowledge": {"documents"},
    "get_account": {"tenant_id", "plan", "region"},
    "get_service_status": {"service_id", "region", "status"},
    "get_ticket": {"ticket_id", "status"},
    "create_ticket": {"proposal_id", "requires_confirmation"},
}


def openai_tools():
    out = []
    for name, (model, desc) in SCHEMAS.items():
        schema = model.model_json_schema()
        schema.pop("title", None)
        out.append({"type": "function", "function": {"name": name, "description": desc, "parameters": schema}})
    return out


def validate(name, raw_args):
    if name not in SCHEMAS:
        raise ToolError(f"unknown tool: {name}")
    try:
        args = json.loads(raw_args or "{}") if isinstance(raw_args, str) else (raw_args or {})
        return SCHEMAS[name][0].model_validate(args)
    except (json.JSONDecodeError, ValidationError) as e:
        raise ToolError(f"invalid arguments for {name}: {str(e)[:300]}")


def domain_headers(ctx, extra=None):
    h = {"X-Service-Token": settings.DOMAIN_SERVICE_TOKEN, "X-User-Id": ctx["user_id"], "X-Namespace": ctx["ns"]}
    if extra:
        h.update(extra)
    return h


async def domain_get(ctx, path, params=None):
    async with httpx.AsyncClient(base_url=settings.DOMAIN_URL, timeout=settings.DOMAIN_TIMEOUT_S) as c:
        try:
            r = await c.get(path, params=params, headers=domain_headers(ctx))
        except httpx.HTTPError as e:
            raise ToolError(f"domain API unavailable: {type(e).__name__}")
    if r.status_code == 404:
        raise ToolError("not found or access denied")
    if r.status_code >= 400:
        raise ToolError(f"domain API error {r.status_code}")
    return r.json()


def content_hash(args: CreateTicketArgs):
    return hashlib.sha256(args.model_dump_json().encode()).hexdigest()


async def run_tool(name, args, ctx, cfg, trace):
    """Исполняет уже провалидированный инструмент. Возвращает (текст для модели, данные для трассы)."""
    if name == "search_knowledge":
        try:
            results, meta = await asyncio.to_thread(rag.search, args.query, ctx, cfg)
        except Exception as e:  # недоступность Qdrant — контролируемая ошибка
            raise ToolError(f"vector store unavailable: {type(e).__name__}")
        data = {"query": args.query, **meta, "documents": [
            {k: v for k, v in r.items() if k != "text"} for r in results]}
        flagged = [r["document_id"] for r in results if r.get("injection_flags")]
        if flagged:
            trace.event("injection_filter", documents=flagged, decision="passed_as_untrusted_data_marked",
                        flags={r["document_id"]: r["injection_flags"] for r in results if r.get("injection_flags")})
        return rag.format_for_model(results), data
    if name == "get_account":
        acc = await domain_get(ctx, "/account")
        return json.dumps(acc, ensure_ascii=False), acc
    if name == "get_service_status":
        st = await domain_get(ctx, f"/services/{args.service_id}/status", {"region": args.region})
        return json.dumps(st, ensure_ascii=False), st
    if name == "get_ticket":
        t = await domain_get(ctx, f"/tickets/{args.ticket_id}")
        return json.dumps(t, ensure_ascii=False), t
    if name == "create_ticket":
        # только предложение; прежние ожидающие предложения диалога становятся устаревшими
        h = content_hash(args)
        pid = "prop-" + hashlib.sha256(f"{ctx['request_id']}:{h}".encode()).hexdigest()[:12]
        await db.execute("UPDATE proposals SET status='superseded' WHERE conversation_id=%s AND status='pending'",
                         ctx["conversation_id"])
        await db.execute(
            """INSERT INTO proposals (id, ns, user_id, conversation_id, request_id, service_id, subject,
               description, priority, content_hash, status) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'pending')
               ON CONFLICT (id) DO UPDATE SET status='pending'""",
            pid, ctx["ns"], ctx["user_id"], ctx["conversation_id"], ctx["request_id"], args.service_id,
            args.subject, args.description, args.priority, h)
        res = {"proposal_id": pid, "requires_confirmation": True, **args.model_dump()}
        trace.event("proposal_created", proposal_id=pid)
        return json.dumps({**res, "note": "Обращение НЕ создано. Покажи текст пользователю и попроси подтвердить в клиенте."},
                          ensure_ascii=False), res
    raise ToolError(f"unknown tool: {name}")
