# Эксперимент с обновлением документа в КОПИИ данных и отдельной коллекции (основной корпус не меняется).
# docker compose exec app python -m scripts.update_doc_demo
import copy
import json

from app import rag, settings

COLL = "kb_update_demo"
cfg = copy.deepcopy(settings.load_config())
cfg["retrieval"]["min_score"] = 0.0
ctx = {"tenant_id": "aurora", "role": "user"}
docs = [d for d in rag.load_jsonl(settings.DATA_DIR / "knowledge.jsonl") if d["status"] == "current"]
iv = cfg["retrieval"]["index_version"]
q = rag.get_qdrant()
if q.collection_exists(COLL):
    q.delete_collection(COLL)


def show(title):
    res, _ = rag.search("Какой максимальный размер файла на Team?", ctx, cfg, COLL)
    top = [(r["document_id"], r["version"], r["text"][:60]) for r in res if r["document_id"] == "upload_limits"]
    print(f"{title}: points={q.count(COLL).count} upload_limits in results={top}")


rag.ingest(docs, iv, COLL)
show("1) исходная v2")
rag.ingest(docs, iv, COLL)
show("2) повторная индексация той же версии (дубликатов нет)")
v3 = [dict(d) for d in docs]
for d in v3:
    if d["document_id"] == "upload_limits":
        d["version"] = 3
        d["text"] = d["text"].replace("Team — 1024 МиБ", "Team — 2048 МиБ")
old = next(d for d in docs if d["document_id"] == "upload_limits")
rag.ingest(v3 + [{**old, "status": "obsolete"}], iv, COLL)
show("3) после обновления до v3 (v2 выведена из поиска)")
st = q.scroll(COLL, scroll_filter=None, limit=100, with_payload=True)[0]
print(json.dumps(sorted((p.payload["document_id"], p.payload["version"], p.payload["status"]) for p in st
                        if p.payload["document_id"] == "upload_limits"), ensure_ascii=False))
q.delete_collection(COLL)
