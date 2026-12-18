# HTTP API агента: SSE-чат, память, подтверждение предложений, трассы, health
import asyncio
import hashlib
import json
import time
from contextlib import asynccontextmanager
from uuid import uuid4

import anyio
import httpx
import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from app import db, memory, rag, settings
from app.agent import StopAgent, run_agent
from app.llm import get_llm
from app.tools import domain_headers
from app.tracing import Trace


@asynccontextmanager
async def lifespan(app):
    await db.init_pool()
    yield


app = FastAPI(title="NimbusDesk support agent", lifespan=lifespan)
TOKENS = settings.user_tokens()


def current_user(authorization: str = Header(None), x_namespace: str = Header("default")):
    # контекст пользователя определяется только токеном; namespace — изоляция тестовых прогонов
    tok = (authorization or "").removeprefix("Bearer ").strip()
    user_id = TOKENS.get(tok)
    if not user_id:
        raise HTTPException(401, "invalid token")
    ident = settings.IDENTITIES[user_id]
    return {"user_id": user_id, "tenant_id": ident["tenant_id"], "role": ident["role"], "ns": x_namespace}


@app.get("/health")
async def health():
    res = {}
    try:
        await db.fetchone("SELECT 1 AS ok")
        res["postgres"] = "ok"
    except Exception as e:
        res["postgres"] = f"fail: {type(e).__name__}"
    try:
        cols = [c.name for c in rag.get_qdrant().get_collections().collections]
        res["qdrant"] = "ok" if settings.KB_COLLECTION in cols else "ok (kb not seeded)"
    except Exception as e:
        res["qdrant"] = f"fail: {type(e).__name__}"
    try:
        async with httpx.AsyncClient(timeout=3) as c:
            r = await c.get(f"{settings.DOMAIN_URL}/health")
        res["domain_api"] = "ok" if r.status_code == 200 else f"fail: {r.status_code}"
    except Exception as e:
        res["domain_api"] = f"fail: {type(e).__name__}"
    cfg = settings.load_config()
    try:
        models = await get_llm().ping()
        res["llm"] = "ok" if cfg["model"] in models else f"reachable, model {cfg['model']} not in {models}"
    except Exception as e:
        res["llm"] = f"fail: {type(e).__name__}"
    res["config_version"] = cfg["config_version"]
    core_ok = all(str(res[k]).startswith("ok") for k in ("postgres", "qdrant", "domain_api"))
    res["status"] = "ok" if core_ok else "degraded"
    return res


# ---------------- чат ----------------
class ChatIn(BaseModel):
    session: str = Field(min_length=1, max_length=100)
    message: str = Field(min_length=1, max_length=4000)


def sse(event, data):
    return f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"


async def get_conversation(user, session):
    row = await db.fetchone(
        """INSERT INTO conversations (ns, user_id, session) VALUES (%s,%s,%s)
           ON CONFLICT (ns, user_id, session) DO UPDATE SET session=EXCLUDED.session RETURNING id""",
        user["ns"], user["user_id"], session)
    return row["id"]


@app.post("/chat")
async def chat(body: ChatIn, request: Request, user=Depends(current_user),
               idempotency_key: str = Header(None)):
    t_accept = time.perf_counter()
    cfg = settings.load_config()
    chash = hashlib.sha256(f"{body.session}\n{body.message}".encode()).hexdigest()

    # идемпотентность пользовательского запроса: область = (namespace, пользователь, ключ)
    if idempotency_key:
        old = await db.fetchone("SELECT * FROM requests WHERE ns=%s AND user_id=%s AND idempotency_key=%s",
                                user["ns"], user["user_id"], idempotency_key)
        if old:
            if old["content_hash"] != chash:
                raise HTTPException(409, "Idempotency-Key reused with different content")
            if old["status"] == "running":
                raise HTTPException(409, "request with this key is still running")

            async def replay():
                yield sse("meta", {"request_id": old["id"], "replay": True, "config_version": old["config_version"]})
                if old["status"] in ("completed", "limited") and old["answer"]:
                    yield sse("token", {"text": old["answer"]})
                    yield sse("done", {"request_id": old["id"], "status": old["status"], "replay": True})
                else:
                    # отменённую/упавшую генерацию не продолжаем: нужен новый ключ
                    yield sse("error", {"request_id": old["id"], "status": old["status"], "replay": True,
                                        "detail": "previous attempt did not complete; send with a new Idempotency-Key"})
            return StreamingResponse(replay(), media_type="text/event-stream")

    conv_id = await get_conversation(user, body.session)
    request_id = uuid4().hex
    try:
        await db.execute(
            """INSERT INTO requests (id, conversation_id, ns, user_id, status, config_version, idempotency_key,
               content_hash, question) VALUES (%s,%s,%s,%s,'running',%s,%s,%s,%s)""",
            request_id, conv_id, user["ns"], user["user_id"], cfg["config_version"], idempotency_key, chash, body.message)
    except psycopg.errors.UniqueViolation:
        # политика: второй одновременный запрос в том же диалоге получает явный конфликт
        raise HTTPException(409, "another request in this conversation is running")

    # предложение действует только до следующего сообщения пользователя в этом диалоге:
    # просьба изменить текст аннулирует старое предложение независимо от того, вызовет ли модель create_ticket
    await db.execute("UPDATE proposals SET status='superseded' WHERE conversation_id=%s AND status='pending'", conv_id)
    ctx = {**user, "conversation_id": conv_id, "request_id": request_id,
           "deadline": time.monotonic() + cfg["limits"]["request_timeout_s"]}
    st = {"answer": "", "llm_calls": 0, "tool_calls": 0, "retries": 0, "tokens_in": 0, "tokens_out": 0,
          "llm_seconds": 0.0, "sources": [], "tools_used": [], "tool_errors": [], "llm_errors": [],
          "proposal": None, "stop_reason": None}

    async def stream():
        trace = Trace(request_id, {"user_id": user["user_id"], "tenant_id": user["tenant_id"], "ns": user["ns"],
                                   "session": body.session, "config_version": cfg["config_version"],
                                   "question": body.message})
        status, error, ttft_ms, partial = "running", None, None, ""
        yield sse("meta", {"request_id": request_id, "config_version": cfg["config_version"],
                           "trace_id": trace.otel_trace_id})
        try:
            async for kind, data in run_agent(ctx, body.message, cfg, trace, st):
                if kind == "token":
                    if ttft_ms is None and data["text"].strip():
                        ttft_ms = round((time.perf_counter() - t_accept) * 1000, 1)
                        trace.event("first_text_to_client", ttft_ms=ttft_ms)
                    partial += data["text"]
                yield sse(kind, data)
            status = "completed"
        except StopAgent as e:
            status, st["stop_reason"] = e.status, e.reason
            if e.status == "limited" and not st["answer"]:
                st["answer"] = ("Не удалось завершить запрос в пределах лимитов "
                                f"({e.reason}). Попробуйте переформулировать вопрос или создайте обращение.")
                yield sse("token", {"text": st["answer"]})
        except (asyncio.CancelledError, GeneratorExit):
            status, st["stop_reason"] = "cancelled", "client_disconnected"
            raise
        except Exception as e:
            status, error = "failed", f"{type(e).__name__}: {e}"[:500]
        finally:
            total_ms = round((time.perf_counter() - t_accept) * 1000, 1)
            pr = cfg["pricing"]
            cost = st["tokens_in"] / 1e6 * pr["input_per_1m"] + st["tokens_out"] / 1e6 * pr["output_per_1m"]
            cost += pr.get("gpu_hour", 0) * st["llm_seconds"] / 3600
            cost_note = (f"estimate: tokens*price + gpu_hour({pr.get('gpu_hour', 0)} {pr['currency']})*llm_seconds; "
                         "GPU part is an upper bound (ignores batching)")
            trace.close(status=status, stop_reason=st["stop_reason"], total_ms=total_ms)
            # финальная запись не должна отменяться вместе с потоком
            with anyio.CancelScope(shield=True):
                answer = st["answer"] if status in ("completed", "limited") else None
                await db.execute(
                    """UPDATE requests SET status=%s, answer=%s, partial_answer=%s, stop_reason=%s, error=%s,
                       ttft_ms=%s, total_ms=%s, llm_calls=%s, tool_calls=%s, retries=%s, tokens_in=%s, tokens_out=%s,
                       cost_usd=%s, cost_note=%s, trace=%s, finished_at=now() WHERE id=%s""",
                    status, answer, None if answer else partial, st["stop_reason"], error, ttft_ms, total_ms,
                    st["llm_calls"], st["tool_calls"], st["retries"], st["tokens_in"], st["tokens_out"], cost, cost_note,
                    json.dumps({"spans": trace.spans, "tools_used": st["tools_used"], "sources": st["sources"],
                                "tool_errors": st["tool_errors"], "llm_errors": st["llm_errors"],
                                "otel_trace_id": trace.otel_trace_id}, ensure_ascii=False, default=str),
                    request_id)
                # в историю попадает только завершённый ответ
                if answer:
                    await db.execute("INSERT INTO messages (conversation_id, role, content, request_id) VALUES (%s,'user',%s,%s)",
                                     conv_id, body.message, request_id)
                    await db.execute("INSERT INTO messages (conversation_id, role, content, request_id) VALUES (%s,'assistant',%s,%s)",
                                     conv_id, answer, request_id)
        if status != "cancelled":
            done = {"request_id": request_id, "status": status, "stop_reason": st["stop_reason"],
                    "sources": sorted(set(st["sources"])), "tools": st["tools_used"], "proposal": st["proposal"],
                    "ttft_ms": ttft_ms, "total_ms": total_ms, "llm_calls": st["llm_calls"],
                    "tokens_in": st["tokens_in"], "tokens_out": st["tokens_out"], "config_version": cfg["config_version"]}
            yield sse("done" if status in ("completed", "limited") else "error", {**done, "error": error})

    return StreamingResponse(stream(), media_type="text/event-stream", headers={"X-Request-Id": request_id})


@app.get("/requests/{request_id}")
async def get_request(request_id: str, user=Depends(current_user)):
    row = await db.fetchone("SELECT * FROM requests WHERE id=%s AND user_id=%s", request_id, user["user_id"])
    if not row:
        raise HTTPException(404)
    return row


@app.get("/conversations/{session}/messages")
async def conv_messages(session: str, user=Depends(current_user)):
    return await db.fetchall(
        """SELECT m.role, m.content, m.request_id, m.created_at FROM messages m JOIN conversations c ON c.id=m.conversation_id
           WHERE c.ns=%s AND c.user_id=%s AND c.session=%s ORDER BY m.id""", user["ns"], user["user_id"], session)


# ---------------- память ----------------
class MemoryIn(BaseModel):
    key: str = Field(min_length=1, max_length=100)
    value: str = Field(min_length=1, max_length=1000)


@app.post("/memory")
async def mem_save(body: MemoryIn, user=Depends(current_user)):
    return await memory.remember(user["ns"], user["user_id"], body.key, body.value)


@app.put("/memory/{key}")
async def mem_update(key: str, body: MemoryIn, user=Depends(current_user)):
    row = await memory.update(user["ns"], user["user_id"], key, body.value)
    if not row:
        raise HTTPException(404, "memory not found")
    return row


@app.delete("/memory/{key}")
async def mem_delete(key: str, user=Depends(current_user), x_fault: str = Header(None)):
    row = await memory.delete(user["ns"], user["user_id"], key, fault=x_fault)
    if not row:
        raise HTTPException(404, "memory not found")
    return {"memory_key": key, "deleted": True, "version": row["version"]}


@app.get("/memory")
async def mem_list(user=Depends(current_user)):
    return await memory.list_active(user["ns"], user["user_id"])


@app.post("/admin/memory/rebuild-index")
async def mem_rebuild(user=Depends(current_user)):
    if user["role"] != "operator":
        raise HTTPException(403)
    return {"indexed": await memory.rebuild_index()}


# ---------------- предложения и подтверждение ----------------
@app.get("/proposals")
async def list_proposals(session: str, user=Depends(current_user)):
    return await db.fetchall(
        """SELECT p.* FROM proposals p JOIN conversations c ON c.id=p.conversation_id
           WHERE c.ns=%s AND c.user_id=%s AND c.session=%s ORDER BY p.created_at""", user["ns"], user["user_id"], session)


class ConfirmIn(BaseModel):
    idempotency_key: str = Field(min_length=1, max_length=200)


@app.post("/proposals/{proposal_id}/confirm")
async def confirm(proposal_id: str, body: ConfirmIn, user=Depends(current_user), x_fault: str = Header(None)):
    p = await db.fetchone("SELECT * FROM proposals WHERE id=%s AND ns=%s AND user_id=%s",
                          proposal_id, user["ns"], user["user_id"])
    if not p:
        raise HTTPException(404, "proposal not found")
    key = body.idempotency_key
    conf = await db.fetchone("SELECT * FROM confirmations WHERE ns=%s AND user_id=%s AND idempotency_key=%s",
                             user["ns"], user["user_id"], key)
    if conf:
        if conf["proposal_id"] != proposal_id or conf["content_hash"] != p["content_hash"]:
            raise HTTPException(409, "idempotency_key already used for another proposal")
        if conf["state"] == "done":
            return {"ticket_id": conf["ticket_id"], "proposal_id": proposal_id, "replay": True}
        # sending/failed: повторяем запись во внешний сервис с тем же ключом
    else:
        if p["status"] != "pending":
            raise HTTPException(409, f"proposal is {p['status']}; a new confirmation of the current proposal is required")
        try:
            await db.execute("""INSERT INTO confirmations (ns, user_id, idempotency_key, proposal_id, content_hash, state)
                                VALUES (%s,%s,%s,%s,%s,'sending')""", user["ns"], user["user_id"], key, proposal_id, p["content_hash"])
        except psycopg.errors.UniqueViolation:
            raise HTTPException(409, "concurrent confirmation with the same key")

    payload = {k: p[k] for k in ("service_id", "subject", "description", "priority")}
    extra = {"Idempotency-Key": f"{proposal_id}:{key}"}
    if x_fault:
        extra["X-Fault"] = x_fault
    ticket, last_err = None, None
    t_end = time.monotonic() + 20
    for attempt in range(4):
        try:
            async with httpx.AsyncClient(base_url=settings.DOMAIN_URL, timeout=settings.DOMAIN_TIMEOUT_S) as c:
                r = await c.post("/tickets", json=payload, headers=domain_headers(user, extra))
            if r.status_code in (200, 201):
                ticket = r.json()
                break
            if r.status_code < 500:
                last_err = f"domain {r.status_code}: {r.text[:200]}"
                break
            last_err = f"domain {r.status_code}"
        except httpx.HTTPError as e:
            # ответ потерян (таймаут/обрыв): запись могла уже произойти — повтор с тем же ключом безопасен
            last_err = f"{type(e).__name__}"
        if time.monotonic() > t_end:
            break
        await asyncio.sleep(0.5 * 2 ** attempt)
    if ticket is None:
        await db.execute("UPDATE confirmations SET state='failed' WHERE ns=%s AND user_id=%s AND idempotency_key=%s",
                         user["ns"], user["user_id"], key)
        raise HTTPException(502, f"ticket creation not confirmed ({last_err}); retry with the same idempotency_key")
    await db.execute("UPDATE confirmations SET state='done', ticket_id=%s WHERE ns=%s AND user_id=%s AND idempotency_key=%s",
                     ticket["ticket_id"], user["ns"], user["user_id"], key)
    await db.execute("UPDATE proposals SET status='confirmed', ticket_id=%s WHERE id=%s", ticket["ticket_id"], proposal_id)
    return {"ticket_id": ticket["ticket_id"], "proposal_id": proposal_id, "replay": False, "attempts": attempt + 1}
