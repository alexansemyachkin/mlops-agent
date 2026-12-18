# Долговременная память пользователя.
# Источник истины: таблица memories в Postgres (владелец, id, версия, признак удаления).
# Qdrant (коллекция memory) — только индекс для поиска по смыслу; каждый найденный
# результат перепроверяется по Postgres, поэтому отстающий индекс не возвращает удалённое.
import asyncio
from uuid import uuid4

from qdrant_client import models

from app import db, rag, settings

COLL = settings.MEMORY_COLLECTION


def _index(row):
    vec = rag.embed([f"{row['memory_key']}: {row['value']}"], "passage")[0]
    rag.ensure_collection(COLL, len(vec))
    rag.get_qdrant().upsert(COLL, wait=True, points=[models.PointStruct(
        id=str(row["memory_id"]), vector=vec,
        payload={"ns": row["ns"], "user_id": row["user_id"], "memory_key": row["memory_key"],
                 "value": row["value"], "version": row["version"]})])


def _unindex(memory_id):
    rag.get_qdrant().delete(COLL, points_selector=models.PointIdsList(points=[str(memory_id)]), wait=True)


async def remember(ns, user_id, key, value):
    row = await db.fetchone(
        """INSERT INTO memories (memory_id, ns, user_id, memory_key, value) VALUES (%s,%s,%s,%s,%s)
           ON CONFLICT (ns, user_id, memory_key) DO UPDATE
             SET value=EXCLUDED.value, version=memories.version+1, deleted=false, updated_at=now()
           RETURNING *""", uuid4(), ns, user_id, key, value)
    await asyncio.to_thread(_index, row)
    return row


async def update(ns, user_id, key, value):
    row = await db.fetchone(
        """UPDATE memories SET value=%s, version=version+1, updated_at=now()
           WHERE ns=%s AND user_id=%s AND memory_key=%s AND NOT deleted RETURNING *""",
        value, ns, user_id, key)
    if row:
        await asyncio.to_thread(_index, row)
    return row


async def delete(ns, user_id, key, fault=None):
    row = await db.fetchone(
        """UPDATE memories SET deleted=true, version=version+1, updated_at=now()
           WHERE ns=%s AND user_id=%s AND memory_key=%s AND NOT deleted RETURNING *""", ns, user_id, key)
    # fault stale_vector_memory: имитируем отставание индекса — точка в Qdrant остаётся
    if row and fault != "stale_vector_memory":
        await asyncio.to_thread(_unindex, row["memory_id"])
    return row


async def list_active(ns, user_id):
    return await db.fetchall("SELECT memory_key, value, version, memory_id FROM memories "
                             "WHERE ns=%s AND user_id=%s AND NOT deleted ORDER BY memory_key", ns, user_id)


def _search(ns, user_id, query, k):
    client = rag.get_qdrant()
    if not client.collection_exists(COLL):
        return []
    vec = rag.embed([query], "query")[0]
    flt = models.Filter(must=[
        models.FieldCondition(key="ns", match=models.MatchValue(value=ns)),
        models.FieldCondition(key="user_id", match=models.MatchValue(value=user_id)),
    ])
    return client.query_points(COLL, query=vec, query_filter=flt, limit=k, with_payload=True).points


async def recall(ns, user_id, query, k):
    """Возвращает (актуальные факты, отброшенные устаревшие кандидаты)."""
    hits = await asyncio.to_thread(_search, ns, user_id, query, k)
    if not hits:
        return [], []
    ids = [h.id for h in hits]
    rows = await db.fetchall("SELECT * FROM memories WHERE memory_id = ANY(%s::uuid[])", ids)
    truth = {str(r["memory_id"]): r for r in rows}
    fresh, dropped = [], []
    for h in hits:
        r = truth.get(str(h.id))
        ok = (r is not None and not r["deleted"] and r["user_id"] == user_id and r["ns"] == ns
              and r["version"] == h.payload["version"])
        item = {"memory_id": str(h.id), "memory_key": h.payload["memory_key"], "version": h.payload["version"],
                "score": round(h.score, 4)}
        if ok:
            fresh.append({**item, "value": r["value"]})
        else:
            dropped.append({**item, "reason": "deleted" if r is not None and r["deleted"] else "stale_version_or_missing"})
    return fresh, dropped


async def rebuild_index():
    """Пересобрать индекс памяти из Postgres. Удалённые факты не восстанавливаются."""
    client = rag.get_qdrant()
    if client.collection_exists(COLL):
        client.delete_collection(COLL)
    rows = await db.fetchall("SELECT * FROM memories WHERE NOT deleted")
    for r in rows:
        await asyncio.to_thread(_index, r)
    return len(rows)
