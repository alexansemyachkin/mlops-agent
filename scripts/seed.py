# make seed: схема БД + индексация базы знаний. Повторный запуск не создаёт дубликатов
# (детерминированные id фрагментов, upsert) и не трогает обращения/память/диалоги.
import asyncio
import hashlib
import sys

from app import db, rag, settings


async def main(path, collection):
    await db.init_pool()
    docs = rag.load_jsonl(path)
    cfg = settings.load_config()
    index_version = cfg["retrieval"]["index_version"]
    for d in docs:
        await db.execute(
            """INSERT INTO kb_documents VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT (document_id, version) DO UPDATE SET status=EXCLUDED.status, text=EXCLUDED.text,
               content_hash=EXCLUDED.content_hash, index_version=EXCLUDED.index_version""",
            d["document_id"], d["version"], d["title"], d["scope"], d["tenant_id"], d["status"], d["source_kind"],
            d["text"], hashlib.sha256(d["text"].encode()).hexdigest()[:12], index_version)
    n = rag.ingest(docs, index_version, collection)
    cnt = rag.get_qdrant().count(collection).count
    print(f"[seed] {len(docs)} docs -> {n} chunks upserted; collection {collection} has {cnt} points; index={index_version}")


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else str(settings.DATA_DIR / "knowledge.jsonl")
    collection = sys.argv[2] if len(sys.argv) > 2 else settings.KB_COLLECTION
    asyncio.run(main(path, collection))
