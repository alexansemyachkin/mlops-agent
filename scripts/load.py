# Нагрузочный прогон: фиксированная смесь запросов, прогрев отдельно, N завершённых запросов на уровень.
# python3 scripts/load.py --config baseline --concurrency 4
import argparse
import json
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import eval as ev  # scripts/eval.py: chat(), ENV

ROOT = Path(__file__).resolve().parent.parent
# смесь: RAG, инструмент, RAG+инструмент, нет ответа
MIX = [
    ("alice", "Можно загрузить файл 800 МиБ на Team?"),
    ("boris", "Какой у моей организации сейчас тариф?"),
    ("alice", "Разрешён ли файл 1200 МиБ по нашему текущему тарифу?"),
    ("alice", "В какой стране расположен каждый физический диск NimbusDesk?"),
]


def q(xs, p):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    return round(xs[max(0, min(len(xs) - 1, int(round(p * (len(xs) - 1)))))])


def one(i, ns, tag):
    user, text = MIX[i % len(MIX)]
    t0 = time.time()
    r = ev.chat(user, ns, f"{tag}-{i}", text)
    fin = r.get("final") or {}
    return {"i": i, "tag": tag, "user": user, "mix_idx": i % len(MIX), "http_status": r["http_status"],
            "status": fin.get("status") or f"http_{r['http_status']}", "stop_reason": fin.get("stop_reason"),
            "server_ttft_ms": fin.get("ttft_ms"), "server_total_ms": fin.get("total_ms"),
            "client_ttft_ms": r.get("client_ttft_ms"), "client_total_ms": r.get("client_total_ms"),
            "tokens_in": fin.get("tokens_in"), "tokens_out": fin.get("tokens_out"), "llm_calls": fin.get("llm_calls"),
            "config_version": fin.get("config_version"), "started": t0}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="baseline")
    ap.add_argument("--concurrency", type=int, default=4)
    ap.add_argument("--n", type=int, default=30)
    ap.add_argument("--warmup", type=int, default=4)
    a = ap.parse_args()
    run_id = time.strftime("%Y%m%d-%H%M%S")
    ns = f"load-{run_id}-c{a.concurrency}"
    with ThreadPoolExecutor(a.concurrency) as ex:
        warm = list(ex.map(lambda i: one(i, ns, "warmup"), range(a.warmup)))
        t0 = time.time()
        rows = list(ex.map(lambda i: one(i, ns, "measured"), range(a.n)))
        wall = time.time() - t0
    ok = [r for r in rows if r["status"] == "completed"]
    summary = {
        "run_id": run_id, "config": a.config, "config_version": sorted({r["config_version"] for r in rows if r["config_version"]}),
        "concurrency": a.concurrency, "requests": len(rows), "success": len(ok), "errors": len(rows) - len(ok),
        "status_counts": {s: sum(1 for r in rows if r["status"] == s) for s in {r["status"] for r in rows}},
        "ttft_client_ms_p50": q([r["client_ttft_ms"] for r in ok], .5), "ttft_client_ms_p95": q([r["client_ttft_ms"] for r in ok], .95),
        "total_client_ms_p50": q([r["client_total_ms"] for r in rows], .5), "total_client_ms_p95": q([r["client_total_ms"] for r in rows], .95),
        "throughput_rps": round(len(rows) / wall, 3), "wall_s": round(wall, 1),
        "tokens_out_mean": round(statistics.mean(r["tokens_out"] or 0 for r in rows), 1),
        "note": f"warmup={a.warmup} requests excluded; n={a.n} -> p95 is close to max, high uncertainty",
    }
    out = ROOT / "results" / "load"
    out.mkdir(parents=True, exist_ok=True)
    with open(out / f"{a.config}_c{a.concurrency}_{run_id}.json", "w") as f:
        json.dump({"summary": summary, "warmup": warm, "rows": rows}, f, ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
