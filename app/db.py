# PostgreSQL: источник истины для диалогов, запросов, памяти, предложений и подтверждений
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from app import settings

SCHEMA = """
CREATE TABLE IF NOT EXISTS conversations (
    id BIGSERIAL PRIMARY KEY,
    ns TEXT NOT NULL, user_id TEXT NOT NULL, session TEXT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE (ns, user_id, session)
);
CREATE TABLE IF NOT EXISTS messages (
    id BIGSERIAL PRIMARY KEY,
    conversation_id BIGINT REFERENCES conversations(id),
    role TEXT NOT NULL, content TEXT NOT NULL,
    request_id TEXT, created_at TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE IF NOT EXISTS requests (
    id TEXT PRIMARY KEY,
    conversation_id BIGINT REFERENCES conversations(id),
    ns TEXT, user_id TEXT,
    status TEXT NOT NULL,            -- running / completed / limited / cancelled / failed
    config_version TEXT,
    idempotency_key TEXT, content_hash TEXT,
    question TEXT, answer TEXT, partial_answer TEXT,
    stop_reason TEXT, error TEXT,
    ttft_ms DOUBLE PRECISION, total_ms DOUBLE PRECISION,
    llm_calls INT DEFAULT 0, tool_calls INT DEFAULT 0, retries INT DEFAULT 0,
    tokens_in INT DEFAULT 0, tokens_out INT DEFAULT 0,
    cost_usd DOUBLE PRECISION, cost_note TEXT,
    trace JSONB,
    created_at TIMESTAMPTZ DEFAULT now(), finished_at TIMESTAMPTZ
);
-- в одном диалоге одновременно выполняется только один запрос (второй получает 409)
CREATE UNIQUE INDEX IF NOT EXISTS one_running_per_conv ON requests(conversation_id) WHERE status = 'running';
CREATE UNIQUE INDEX IF NOT EXISTS req_idem ON requests(ns, user_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS memories (
    memory_id UUID PRIMARY KEY,
    ns TEXT NOT NULL, user_id TEXT NOT NULL, memory_key TEXT NOT NULL,
    value TEXT NOT NULL, version INT NOT NULL DEFAULT 1,
    deleted BOOLEAN NOT NULL DEFAULT false,
    updated_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE (ns, user_id, memory_key)
);

CREATE TABLE IF NOT EXISTS proposals (
    id TEXT PRIMARY KEY,
    ns TEXT NOT NULL, user_id TEXT NOT NULL, conversation_id BIGINT,
    request_id TEXT,
    service_id TEXT, subject TEXT, description TEXT, priority TEXT,
    content_hash TEXT NOT NULL,
    status TEXT NOT NULL,            -- pending / superseded / confirmed
    ticket_id TEXT,
    created_at TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE IF NOT EXISTS confirmations (
    ns TEXT NOT NULL, user_id TEXT NOT NULL, idempotency_key TEXT NOT NULL,
    proposal_id TEXT NOT NULL, content_hash TEXT NOT NULL,
    state TEXT NOT NULL,             -- sending / done / failed
    ticket_id TEXT, created_at TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (ns, user_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS kb_documents (
    document_id TEXT, version INT, title TEXT, scope TEXT, tenant_id TEXT,
    status TEXT, source_kind TEXT, text TEXT, content_hash TEXT, index_version TEXT,
    PRIMARY KEY (document_id, version)
);
"""

pool: AsyncConnectionPool | None = None


async def init_pool():
    global pool
    pool = AsyncConnectionPool(settings.DATABASE_URL, min_size=1, max_size=20,
                               kwargs={"autocommit": True, "row_factory": dict_row}, open=False)
    await pool.open()
    async with pool.connection() as conn:
        await conn.execute(SCHEMA)
        # запросы, оборванные падением процесса, не должны висеть в running
        await conn.execute("UPDATE requests SET status='failed', stop_reason='interrupted_by_restart', "
                           "finished_at=now() WHERE status='running'")


async def fetchone(sql, *args):
    async with pool.connection() as conn:
        cur = await conn.execute(sql, args)
        return await cur.fetchone()


async def fetchall(sql, *args):
    async with pool.connection() as conn:
        cur = await conn.execute(sql, args)
        return await cur.fetchall()


async def execute(sql, *args):
    async with pool.connection() as conn:
        await conn.execute(sql, args)
