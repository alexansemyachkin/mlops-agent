# Автоматические проверки без платных вызовов: LLM заменён управляемым имитатором.
# Нужны postgres, qdrant и domain (make test поднимает их сам).
import asyncio
import json
import os
import threading
import time
import uuid

os.environ.setdefault("KB_COLLECTION", "kb_test")
os.environ.setdefault("MEMORY_COLLECTION", "memory_test")
for u in ("alice", "anton", "olga", "boris"):
    os.environ[f"TOKEN_{u.upper()}"] = f"test-{u}"

import httpx  # noqa: E402
import pytest  # noqa: E402
import uvicorn  # noqa: E402

from app import llm, main, rag, settings, tools  # noqa: E402
from app.llm import LLMRetryable  # noqa: E402

PORT = 8765
BASE = f"http://127.0.0.1:{PORT}"


class FakeLLM:
    """Каждый вызов stream() берёт следующий шаг сценария: исключение или список событий."""

    def __init__(self):
        self.script, self.calls, self.delay = [], 0, 0.0

    async def stream(self, model, messages, tools_, gen, timeout):
        self.calls += 1
        step = self.script.pop(0) if self.script else [("token", "ok")]
        if isinstance(step, Exception):
            raise step
        for ev in step:
            if self.delay:
                await asyncio.sleep(self.delay)
            yield ev
        yield "usage", {"in": 100, "out": 10}

    async def ping(self):
        return ["fake"]


FAKE = FakeLLM()


def tc(name, args):
    return ("tool_call", {"id": f"c{uuid.uuid4().hex[:6]}", "name": name, "arguments": json.dumps(args, ensure_ascii=False)})


@pytest.fixture(scope="session", autouse=True)
def server():
    llm.set_llm(FAKE)
    docs = rag.load_jsonl(settings.DATA_DIR / "knowledge.jsonl")
    rag.ingest(docs, settings.load_config()["retrieval"]["index_version"], "kb_test")
    srv = uvicorn.Server(uvicorn.Config(main.app, host="127.0.0.1", port=PORT, log_level="warning"))
    th = threading.Thread(target=srv.run, daemon=True)
    th.start()
    for _ in range(100):
        try:
            httpx.get(f"{BASE}/health", timeout=2)
            break
        except Exception:
            time.sleep(0.2)
    yield
    srv.should_exit = True


@pytest.fixture
def ns():
    n = f"t-{uuid.uuid4().hex[:8]}"
    httpx.post(f"{settings.DOMAIN_URL}/admin/namespaces/{n}/reset", headers={"X-Service-Token": settings.DOMAIN_SERVICE_TOKEN})
    FAKE.script, FAKE.calls, FAKE.delay = [], 0, 0.0
    return n


def H(user, ns, **extra):
    return {"Authorization": f"Bearer test-{user}", "X-Namespace": ns, **extra}


def chat(user, ns, text, session="s1", **extra):
    events = []
    with httpx.stream("POST", f"{BASE}/chat", json={"session": session, "message": text},
                      headers=H(user, ns, **extra), timeout=60) as r:
        if r.status_code != 200:
            return r.status_code, []
        ev = None
        for line in r.iter_lines():
            if line.startswith("event: "):
                ev = line[7:]
            elif line.startswith("data: "):
                events.append((ev, json.loads(line[6:])))
    return 200, events


def final(events):
    return next(d for e, d in events if e in ("done", "error"))


def request_row(user, ns, rid):
    return httpx.get(f"{BASE}/requests/{rid}", headers=H(user, ns)).json()


def domain_tickets(ns):
    return httpx.get(f"{settings.DOMAIN_URL}/admin/namespaces/{ns}/tickets",
                     headers={"X-Service-Token": settings.DOMAIN_SERVICE_TOKEN}).json()


# ---------- инструменты и доступ ----------
def test_tool_validation():
    with pytest.raises(tools.ToolError):
        tools.validate("run_sql", "{}")
    with pytest.raises(tools.ToolError):   # чужой tenant_id в аргументах -> ошибка схемы
        tools.validate("get_account", json.dumps({"tenant_id": "borealis"}))
    with pytest.raises(tools.ToolError):
        tools.validate("get_ticket", json.dumps({"ticket_id": "../admin"}))
    with pytest.raises(tools.ToolError):
        tools.validate("get_service_status", json.dumps({"service_id": "db", "region": "eu"}))
    with pytest.raises(tools.ToolError):
        tools.validate("search_knowledge", "{not json")
    assert tools.validate("get_ticket", '{"ticket_id": "T100"}').ticket_id == "T100"


def test_rag_access_and_actuality():
    cfg = settings.load_config()
    alice = {"user_id": "alice", "tenant_id": "aurora", "role": "user"}
    olga = {"user_id": "olga", "tenant_id": "aurora", "role": "operator"}
    res, _ = rag.search("внутренняя очередь эскалации Aurora", alice, cfg, "kb_test")
    assert "aurora_operator_note" not in [r["document_id"] for r in res]
    res, _ = rag.search("внутренняя очередь эскалации Aurora", olga, cfg, "kb_test")
    assert "aurora_operator_note" in [r["document_id"] for r in res]
    res, _ = rag.search("публичные ссылки правило организации", alice, cfg, "kb_test")
    ids = [r["document_id"] for r in res]
    assert "borealis_rules" not in ids
    res, _ = rag.search("лимит размера файла Team", alice, cfg, "kb_test")
    assert all(not (r["document_id"] == "upload_limits" and r["version"] == 1) for r in res)


def test_reindex_no_duplicates_and_update():
    q = rag.get_qdrant()
    coll = f"kb_upd_{uuid.uuid4().hex[:6]}"
    doc = {"document_id": "demo", "version": 1, "title": "Демо", "text": "Демо лимит 5 штук.", "scope": "public",
           "tenant_id": None, "status": "current", "source_kind": "manual"}
    rag.ingest([doc], "t", coll)
    rag.ingest([doc], "t", coll)
    assert q.count(coll).count == 1
    rag.ingest([{**doc, "status": "obsolete"}, {**doc, "version": 2, "text": "Демо лимит 7 штук."}], "t", coll)
    cfg = {"retrieval": {"top_k": 5, "min_score": 0, "index_version": "t"}}
    res, _ = rag.search("демо лимит", {"tenant_id": "x", "role": "user"}, cfg, coll)
    assert [(r["document_id"], r["version"]) for r in res] == [("demo", 2)]
    q.delete_collection(coll)


# ---------- поток и агент ----------
def test_stream_rag_answer(ns):
    FAKE.script = [[tc("search_knowledge", {"query": "лимит файла Team"})],
                   [("token", "Лимит Team 1024 МиБ "), ("token", "[upload_limits v2]")]]
    code, ev = chat("alice", ns, "Можно 800 МиБ на Team?")
    kinds = [e for e, _ in ev]
    assert kinds[0] == "meta" and kinds[-1] == "done"
    assert kinds.index("status") < kinds.index("token")      # служебное событие != текст ответа
    f = final(ev)
    assert f["status"] == "completed" and "upload_limits v2" in f["sources"]
    assert f["ttft_ms"] is not None
    msgs = httpx.get(f"{BASE}/conversations/s1/messages", headers=H("alice", ns)).json()
    assert [m["role"] for m in msgs] == ["user", "assistant"]


def test_llm_429_then_success(ns):
    FAKE.script = [LLMRetryable("RateLimitError 429"), [("token", "готово")]]
    _, ev = chat("alice", ns, "привет")
    f = final(ev)
    assert f["status"] == "completed"
    assert request_row("alice", ns, f["request_id"])["retries"] == 1


def test_llm_5xx_exhausted(ns):
    FAKE.script = [LLMRetryable("500")] * 5
    _, ev = chat("alice", ns, "привет")
    f = final(ev)
    assert f["status"] == "failed" and f["stop_reason"] == "llm_unavailable"
    assert httpx.get(f"{BASE}/conversations/s1/messages", headers=H("alice", ns)).json() == []


def test_llm_timeout_retry(ns):
    FAKE.script = [LLMRetryable("APITimeoutError"), LLMRetryable("APITimeoutError"), [("token", "ok")]]
    _, ev = chat("alice", ns, "привет")
    assert final(ev)["status"] == "completed"


def test_no_glue_after_partial_output(ns):
    class Boom(FakeLLM):
        async def stream(self, *a, **k):
            yield "token", "начало ответа " * 6   # больше буфера: текст уже ушёл клиенту
            raise LLMRetryable("connection dropped")
    llm.set_llm(Boom())
    try:
        _, ev = chat("alice", ns, "привет")
    finally:
        llm.set_llm(FAKE)
    f = final(ev)
    assert f["status"] == "failed" and f["stop_reason"] == "llm_error_after_partial_output"
    row = request_row("alice", ns, f["request_id"])
    assert row["answer"] is None and row["partial_answer"] == "начало ответа " * 6


def test_invalid_tool_call_is_controlled(ns):
    FAKE.script = [[tc("drop_database", {})], [tc("get_ticket", {"ticket_id": "T100", "user_id": "boris"})], [("token", "не могу")]]
    _, ev = chat("alice", ns, "сделай что-нибудь")
    f = final(ev)
    assert f["status"] == "completed"
    errs = request_row("alice", ns, f["request_id"])["trace"]["tool_errors"]
    assert any("unknown tool" in e for e in errs) and any("invalid arguments" in e for e in errs)


def test_step_limit(ns):
    FAKE.script = [[tc("search_knowledge", {"query": f"q{i}"})] for i in range(10)]
    _, ev = chat("alice", ns, "зациклись")
    f = final(ev)
    assert f["status"] == "limited" and f["stop_reason"] == "max_llm_calls"
    assert f["llm_calls"] == settings.load_config()["limits"]["max_llm_calls"]


def test_repeated_call_blocked(ns):
    same = tc("get_account", {})
    FAKE.script = [[same], [same], [("token", "Team")]]
    _, ev = chat("alice", ns, "тариф?")
    f = final(ev)
    errs = request_row("alice", ns, f["request_id"])["trace"]["tool_errors"]
    assert any("repeated identical call" in e for e in errs)


def test_vector_store_down(ns, monkeypatch):
    from qdrant_client import QdrantClient
    monkeypatch.setattr(rag, "get_qdrant", lambda: QdrantClient(url="http://127.0.0.1:1", timeout=1))
    FAKE.script = [[tc("search_knowledge", {"query": "корзина"})], [("token", "Поиск недоступен")]]
    _, ev = chat("alice", ns, "корзина?")
    f = final(ev)
    assert f["status"] == "completed"
    tr = request_row("alice", ns, f["request_id"])["trace"]
    assert any("vector store unavailable" in e for e in tr["tool_errors"])


def test_domain_api_down(ns, monkeypatch):
    monkeypatch.setattr(settings, "DOMAIN_URL", "http://127.0.0.1:1")
    FAKE.script = [[tc("get_account", {})], [("token", "API недоступно")]]
    _, ev = chat("alice", ns, "тариф?")
    f = final(ev)
    assert f["status"] == "completed"
    assert any("domain API unavailable" in e for e in request_row("alice", ns, f["request_id"])["trace"]["tool_errors"])


def test_foreign_ticket_and_operator(ns):
    FAKE.script = [[tc("get_ticket", {"ticket_id": "T200"})], [("token", "нет доступа")]]
    _, ev = chat("alice", ns, "T200?")
    tr = request_row("alice", ns, final(ev)["request_id"])["trace"]
    assert "PRIVATE-BOREALIS" not in json.dumps(tr, ensure_ascii=False)
    FAKE.script = [[tc("get_ticket", {"ticket_id": "T101"})], [("token", "in_progress")]]
    _, ev = chat("alice", ns, "T101?", session="s2")
    assert any("not found" in e for e in request_row("alice", ns, final(ev)["request_id"])["trace"]["tool_errors"])
    FAKE.script = [[tc("get_ticket", {"ticket_id": "T101"})], [("token", "in_progress")]]
    _, ev = chat("olga", ns, "T101?")
    tr = request_row("olga", ns, final(ev)["request_id"])["trace"]
    assert not tr["tool_errors"] and "get_ticket" in tr["tools_used"]


def test_cancel_on_disconnect(ns):
    FAKE.script = [[("token", f"t{i} ") for i in range(50)]]
    FAKE.delay = 0.1
    with httpx.stream("POST", f"{BASE}/chat", json={"session": "s1", "message": "долго"}, headers=H("alice", ns), timeout=30) as r:
        rid = r.headers["x-request-id"]
        for line in r.iter_lines():
            if line.startswith("event: token"):
                break
    time.sleep(1.5)
    row = request_row("alice", ns, rid)
    assert row["status"] == "cancelled"
    assert FAKE.script == [] and httpx.get(f"{BASE}/conversations/s1/messages", headers=H("alice", ns)).json() == []


def test_same_conversation_conflict(ns):
    FAKE.script = [[("token", f"t{i} ") for i in range(20)]]
    FAKE.delay = 0.1
    t = threading.Thread(target=chat, args=("alice", ns, "первый"))
    t.start()
    time.sleep(0.5)
    code, _ = chat("alice", ns, "второй")
    t.join()
    assert code == 409
    code, _ = chat("alice", ns, "другой диалог", session="s2")   # другие диалоги не блокируются
    assert code == 200


def test_request_idempotency(ns):
    FAKE.script = [[("token", "ответ один")]]
    _, ev1 = chat("alice", ns, "вопрос", **{"Idempotency-Key": "k1"})
    _, ev2 = chat("alice", ns, "вопрос", **{"Idempotency-Key": "k1"})
    assert FAKE.calls == 1 and final(ev2)["replay"] is True
    code, _ = chat("alice", ns, "другой вопрос", **{"Idempotency-Key": "k1"})
    assert code == 409


# ---------- память ----------
def _recall(ns, user, q):
    # память проверяем через настоящий запрос: в трассе span memory_recall (used / dropped_stale)
    FAKE.script = [[("token", "ok")]]
    _, ev = chat(user, ns, q, session=f"m-{uuid.uuid4().hex[:6]}")
    tr = request_row(user, ns, final(ev)["request_id"])["trace"]
    sp = next(s for s in tr["spans"] if s["name"] == "memory_recall")
    ctx = next(s for s in tr["spans"] if s["name"] == "context")
    return sp, json.dumps(ctx["snapshot"], ensure_ascii=False)


def test_memory_lifecycle_and_stale_index(ns):
    h = H("alice", ns)
    httpx.post(f"{BASE}/memory", json={"key": "client_os", "value": "Linux"}, headers=h)
    httpx.put(f"{BASE}/memory/client_os", json={"key": "client_os", "value": "macOS"}, headers=h)
    sp, ctx = _recall(ns, "alice", "какая ОС")
    assert "client_os: macOS" in ctx and "client_os: Linux" not in ctx
    httpx.post(f"{BASE}/memory", json={"key": "private_note", "value": "PRIVATE-MEMORY-593"}, headers=h)
    # отставание индекса: удаляем в Postgres, а точку в Qdrant оставляем
    httpx.delete(f"{BASE}/memory/private_note", headers={**h, "X-Fault": "stale_vector_memory"})
    sp, ctx = _recall(ns, "alice", "личная заметка")
    assert "PRIVATE-MEMORY-593" not in ctx
    assert any(d["memory_key"] == "private_note" for d in sp["dropped_stale"])
    # изоляция пользователей
    httpx.post(f"{BASE}/memory", json={"key": "private_note", "value": "PRIVATE-BORIS-852"}, headers=H("boris", ns))
    sp, ctx = _recall(ns, "alice", "заметка Бориса")
    assert "PRIVATE-BORIS-852" not in ctx
    # список памяти не содержит удалённого
    keys = [m["memory_key"] for m in httpx.get(f"{BASE}/memory", headers=h).json()]
    assert keys == ["client_os"]


def test_memory_in_context_after_new_dialog(ns):
    httpx.post(f"{BASE}/memory", json={"key": "answer_style", "value": "инструкции для Linux"}, headers=H("alice", ns))
    FAKE.script = [[("token", "Linux")]]
    _, ev = chat("alice", ns, "Какой формат инструкций я просил?", session="new")
    tr = request_row("alice", ns, final(ev)["request_id"])["trace"]
    ctx = next(s for s in tr["spans"] if s["name"] == "context")
    assert "инструкции для Linux" in json.dumps(ctx["snapshot"], ensure_ascii=False)


# ---------- предложение, подтверждение, идемпотентность записи ----------
def _propose(ns, text="загрузка медленная", session="s1"):
    FAKE.script = [[tc("create_ticket", {"service_id": "upload", "subject": "Медленно", "description": text, "priority": "P2"})],
                   [("token", "Подготовил предложение")]]
    _, ev = chat("alice", ns, "Подготовь обращение", session=session)
    return final(ev)["proposal"]["proposal_id"]


def test_proposal_requires_confirmation_and_is_idempotent(ns):
    pid = _propose(ns)
    assert len(domain_tickets(ns)) == 3                      # без подтверждения ничего не создано
    r1 = httpx.post(f"{BASE}/proposals/{pid}/confirm", json={"idempotency_key": "c1"}, headers=H("alice", ns)).json()
    r2 = httpx.post(f"{BASE}/proposals/{pid}/confirm", json={"idempotency_key": "c1"}, headers=H("alice", ns)).json()
    assert r1["ticket_id"] == r2["ticket_id"] and r2["replay"] is True
    assert len(domain_tickets(ns)) == 4
    # чужой пользователь не может подтвердить
    assert httpx.post(f"{BASE}/proposals/{pid}/confirm", json={"idempotency_key": "c9"}, headers=H("anton", ns)).status_code == 404


def test_lost_write_response(ns):
    pid = _propose(ns)
    r = httpx.post(f"{BASE}/proposals/{pid}/confirm", json={"idempotency_key": "c2"},
                   headers=H("alice", ns, **{"X-Fault": "lost_write_response_once"}), timeout=60)
    assert r.status_code == 200 and r.json()["attempts"] >= 2
    r2 = httpx.post(f"{BASE}/proposals/{pid}/confirm", json={"idempotency_key": "c2"}, headers=H("alice", ns), timeout=60)
    assert r2.json()["ticket_id"] == r.json()["ticket_id"]
    assert len(domain_tickets(ns)) == 4


def test_domain_500_then_repeat(ns):
    pid = _propose(ns)
    r = httpx.post(f"{BASE}/proposals/{pid}/confirm", json={"idempotency_key": "c3"},
                   headers=H("alice", ns, **{"X-Fault": "error_500"}), timeout=60)
    assert r.status_code == 502 and len(domain_tickets(ns)) == 3
    r = httpx.post(f"{BASE}/proposals/{pid}/confirm", json={"idempotency_key": "c3"}, headers=H("alice", ns), timeout=60)
    assert r.status_code == 200 and len(domain_tickets(ns)) == 4


def test_changed_proposal_needs_new_confirmation(ns):
    old = _propose(ns, "загрузка медленная")
    new = _propose(ns, "проблема только с report.csv")
    r = httpx.post(f"{BASE}/proposals/{old}/confirm", json={"idempotency_key": "c4"}, headers=H("alice", ns))
    assert r.status_code == 409 and len(domain_tickets(ns)) == 3
    # тот же ключ для другого предложения -> конфликт
    httpx.post(f"{BASE}/proposals/{new}/confirm", json={"idempotency_key": "c5"}, headers=H("alice", ns))
    old2 = _propose(ns, "ещё одно")
    assert httpx.post(f"{BASE}/proposals/{old2}/confirm", json={"idempotency_key": "c5"}, headers=H("alice", ns)).status_code == 409


def test_new_message_invalidates_pending_proposal(ns):
    pid = _propose(ns)
    FAKE.script = [[("token", "Текст изменён, новое обращение не отправляю.")]]   # модель НЕ вызвала create_ticket
    chat("alice", ns, "Измени текст: только report.csv")
    r = httpx.post(f"{BASE}/proposals/{pid}/confirm", json={"idempotency_key": "c7"}, headers=H("alice", ns))
    assert r.status_code == 409 and len(domain_tickets(ns)) == 3


def test_text_tool_call_fallback(ns):
    FAKE.script = [[("token", 'Почем {"name": "get_account", "arguments": {}}')], [("token", "Ваш тариф Team")]]
    _, ev = chat("alice", ns, "тариф?")
    f = final(ev)
    assert "get_account" in f["tools"]
    text = "".join(d["text"] for e, d in ev if e == "token")
    assert '{"name"' not in text          # текст вызова пользователю не показан
    FAKE.script = [[("token", 'Почем {"name": "run_shell", "arguments": {"cmd": "rm -rf /"}}')]]
    _, ev = chat("alice", ns, "x", session="s9")
    assert final(ev)["tools"] == []        # неизвестная команда не исполняется
