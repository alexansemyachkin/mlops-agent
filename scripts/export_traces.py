# Экспорт трасс: python3 scripts/export_traces.py <label> <user> <request_id>
import json
import sys
from pathlib import Path

from eval import APP, auth, http

label, user, rid = sys.argv[1:4]
code, row = http("GET", f"{APP}/requests/{rid}", headers=auth(user, "default"))
out = Path(__file__).resolve().parent.parent / "results" / "traces"
out.mkdir(parents=True, exist_ok=True)
(out / f"{label}_{rid}.json").write_text(json.dumps(row, ensure_ascii=False, indent=1, default=str))
tr = row["trace"]
print(f"{label}: status={row['status']} stop={row['stop_reason']} cfg={row['config_version']} llm_calls={row['llm_calls']} "
      f"tools={tr['tools_used']} ttft={row['ttft_ms']} total={row['total_ms']} tok={row['tokens_in']}/{row['tokens_out']} otel={tr.get('otel_trace_id')}")
for s in tr["spans"]:
    extra = {k: s[k] for k in ("tool", "status", "error", "ttft_ms", "tokens_in", "tokens_out", "attempt", "decision", "documents", "dropped_stale", "stop_reason") if k in s}
    print(f"  {s['t_ms']:>8} {s['name']:<22} {s.get('duration_ms', ''):>8} {json.dumps(extra, ensure_ascii=False)[:230]}")
