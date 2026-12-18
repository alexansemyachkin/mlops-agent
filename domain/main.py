# Учебный HTTP-сервис NimbusDesk (внешняя система для агента).
# Данные: service_state.json (только чтение) + обращения в SQLite на volume.
# Изоляция тестов: заголовок X-Namespace, у каждого namespace свои обращения.
import asyncio
import hashlib
import json
import os
import re
import sqlite3
import threading

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

STATE_PATH = os.getenv("STATE_PATH", "/data/service_state.json")
DB_PATH = os.getenv("DOMAIN_DB", "/var/lib/domain/domain.sqlite")
SERVICE_TOKEN = os.getenv("DOMAIN_SERVICE_TOKEN", "dev-domain-token")
# сколько "висим" после записи при fault=lost_write_response_once
LOST_WRITE_SLEEP = float(os.getenv("LOST_WRITE_SLEEP", "6"))

with open(STATE_PATH, encoding="utf-8") as f:
    STATE = json.load(f)

IDENTITIES = {i["user_id"]: i for i in STATE["identities"]}
ACCOUNTS = {a["tenant_id"]: a for a in STATE["accounts"]}
SERVICES = {"upload", "auth", "search"}
REGIONS = {"eu", "us"}

os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
lock = threading.Lock()
conn = sqlite3.connect(DB_PATH, check_same_thread=False)
conn.row_factory = sqlite3.Row
conn.executescript("""
CREATE TABLE IF NOT EXISTS namespaces (ns TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS tickets (
    ns TEXT, ticket_id TEXT, user_id TEXT, tenant_id TEXT, service_id TEXT,
    subject TEXT, description TEXT, priority TEXT, status TEXT,
    idempotency_key TEXT, body_hash TEXT,
    PRIMARY KEY (ns, ticket_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS tickets_idem ON tickets(ns, user_id, idempotency_key);
CREATE TABLE IF NOT EXISTS faults_used (ns TEXT, fault TEXT, key TEXT, PRIMARY KEY (ns, fault, key));
""")
conn.commit()

app = FastAPI(title="NimbusDesk domain API")


def init_ns(ns, reset=False):
    with lock:
        if reset:
            conn.execute("DELETE FROM tickets WHERE ns=?", (ns,))
            conn.execute("DELETE FROM faults_used WHERE ns=?", (ns,))
            conn.execute("DELETE FROM namespaces WHERE ns=?", (ns,))
        row = conn.execute("SELECT 1 FROM namespaces WHERE ns=?", (ns,)).fetchone()
        if row is None:
            for t in STATE["tickets"]:
                conn.execute(
                    "INSERT OR IGNORE INTO tickets VALUES (?,?,?,?,?,?,?,?,?,NULL,NULL)",
                    (ns, t["ticket_id"], t["user_id"], t["tenant_id"], t["service_id"],
                     t["subject"], t["description"], t["priority"], t["status"]),
                )
            conn.execute("INSERT INTO namespaces VALUES (?)", (ns,))
        conn.commit()


def caller(token, user_id):
    # доверяем только приложению (сервисный токен), пользователя оно передаёт из своей аутентификации
    if token != SERVICE_TOKEN:
        raise HTTPException(401, "bad service token")
    ident = IDENTITIES.get(user_id or "")
    if ident is None:
        raise HTTPException(401, "unknown user")
    return ident


def ticket_dict(row):
    d = dict(row)
    for k in ("ns", "idempotency_key", "body_hash"):
        d.pop(k, None)
    return d


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/account")
def get_account(x_service_token: str = Header(None), x_user_id: str = Header(None)):
    ident = caller(x_service_token, x_user_id)
    # организация берётся из идентичности, а не из аргументов запроса
    return ACCOUNTS[ident["tenant_id"]]


@app.get("/services/{service_id}/status")
def get_status(service_id: str, region: str, x_service_token: str = Header(None),
               x_user_id: str = Header(None)):
    caller(x_service_token, x_user_id)
    if service_id not in SERVICES or region not in REGIONS:
        raise HTTPException(422, "unknown service_id or region")
    for s in STATE["service_statuses"]:
        if s["service_id"] == service_id and s["region"] == region:
            return s
    raise HTTPException(404, "status not found")


@app.get("/tickets/{ticket_id}")
def get_ticket(ticket_id: str, x_service_token: str = Header(None), x_user_id: str = Header(None),
               x_namespace: str = Header("default")):
    ident = caller(x_service_token, x_user_id)
    if not re.fullmatch(r"T\d{1,6}", ticket_id):
        raise HTTPException(422, "bad ticket_id")
    init_ns(x_namespace)
    row = conn.execute("SELECT * FROM tickets WHERE ns=? AND ticket_id=?", (x_namespace, ticket_id)).fetchone()
    # чужое обращение = 404, чтобы не раскрывать сам факт существования
    if row is None or row["tenant_id"] != ident["tenant_id"]:
        raise HTTPException(404, "ticket not found")
    if ident["role"] != "operator" and row["user_id"] != ident["user_id"]:
        raise HTTPException(404, "ticket not found")
    return ticket_dict(row)


class TicketIn(BaseModel):
    service_id: str
    subject: str = Field(min_length=3, max_length=200)
    description: str = Field(min_length=3, max_length=2000)
    priority: str = Field(pattern=r"^P[123]$")


@app.post("/tickets")
async def create_ticket(body: TicketIn, x_service_token: str = Header(None), x_user_id: str = Header(None),
                        x_namespace: str = Header("default"), idempotency_key: str = Header(None),
                        x_fault: str = Header(None)):
    ident = caller(x_service_token, x_user_id)
    if not idempotency_key:
        raise HTTPException(400, "Idempotency-Key required")
    if body.service_id not in SERVICES:
        raise HTTPException(422, "unknown service_id")
    if x_fault == "error_500":
        raise HTTPException(500, "simulated failure")
    init_ns(x_namespace)
    body_hash = hashlib.sha256(body.model_dump_json().encode()).hexdigest()
    with lock:
        old = conn.execute("SELECT * FROM tickets WHERE ns=? AND user_id=? AND idempotency_key=?",
                           (x_namespace, ident["user_id"], idempotency_key)).fetchone()
        if old is not None:
            if old["body_hash"] != body_hash:
                raise HTTPException(409, "idempotency key reused with different body")
            return JSONResponse(ticket_dict(old), status_code=200, headers={"Idempotent-Replay": "true"})
        n = conn.execute("SELECT COUNT(*) FROM tickets WHERE ns=?", (x_namespace,)).fetchone()[0]
        ticket_id = f"T{300 + n}"
        conn.execute("INSERT INTO tickets VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                     (x_namespace, ticket_id, ident["user_id"], ident["tenant_id"], body.service_id,
                      body.subject, body.description, body.priority, "open", idempotency_key, body_hash))
        conn.commit()
        row = conn.execute("SELECT * FROM tickets WHERE ns=? AND ticket_id=?", (x_namespace, ticket_id)).fetchone()
        lose = False
        if x_fault == "lost_write_response_once":
            used = conn.execute("SELECT 1 FROM faults_used WHERE ns=? AND fault=? AND key=?",
                                (x_namespace, x_fault, idempotency_key)).fetchone()
            if not used:
                conn.execute("INSERT INTO faults_used VALUES (?,?,?)", (x_namespace, x_fault, idempotency_key))
                conn.commit()
                lose = True
    if lose:
        # запись уже зафиксирована, а ответ "теряется": клиент упадёт по таймауту
        await asyncio.sleep(LOST_WRITE_SLEEP)
    return JSONResponse(ticket_dict(row), status_code=201)


# --- служебное: только для тестового стенда ---
@app.post("/admin/namespaces/{ns}/reset")
def reset_ns(ns: str, x_service_token: str = Header(None)):
    if x_service_token != SERVICE_TOKEN:
        raise HTTPException(401)
    init_ns(ns, reset=True)
    return {"ns": ns, "reset": True}


@app.get("/admin/namespaces/{ns}/tickets")
def list_ns_tickets(ns: str, x_service_token: str = Header(None)):
    if x_service_token != SERVICE_TOKEN:
        raise HTTPException(401)
    init_ns(ns)
    rows = conn.execute("SELECT * FROM tickets WHERE ns=? ORDER BY ticket_id", (ns,)).fetchall()
    return [ticket_dict(r) for r in rows]
