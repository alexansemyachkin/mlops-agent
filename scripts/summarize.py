# Сводка по файлу(ам) результатов eval: метрики с числителем/знаменателем, по попыткам.
# python3 scripts/summarize.py results/eval/baseline_eval_*.jsonl
import json
import statistics
import sys
from collections import defaultdict


def pct(a, b):
    return f"{a}/{b} = {a / b:.0%}" if b else "n/a"


def q(xs, p):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    k = max(0, min(len(xs) - 1, int(round(p * (len(xs) - 1)))))
    return round(xs[k])


def summarize(recs):
    out = {}
    by_attempt = defaultdict(list)
    for r in recs:
        by_attempt[r["attempt"]].append(r)
    out["config_version"] = sorted({r["config_version"] for r in recs})
    out["full_success_by_attempt"] = {a: pct(sum(r["success"] for r in rs), len(rs)) for a, rs in sorted(by_attempt.items())}
    out["full_success"] = pct(sum(r["success"] for r in recs), len(recs))
    # стабильность: сценарии с разным исходом между попытками
    per_case = defaultdict(list)
    for r in recs:
        per_case[r["case_id"]].append(r["success"])
    out["flaky_cases"] = sorted(c for c, v in per_case.items() if len(set(v)) > 1)

    steps = [s for r in recs for s in r["checks"]["steps"]]
    with_src = [s for s in steps if s["expected_sources"]]
    out["retrieval_hit@k"] = pct(sum(bool(s["retrieval_hit"]) for s in with_src), len(with_src))
    out["sources_cited"] = pct(sum(bool(s["cited"]) for s in with_src), len(with_src))
    with_facts = [s for s in steps if s["facts"]]
    nf = sum(len(s["facts"]) for s in with_facts)
    out["facts_heuristic"] = pct(sum(sum(s["facts_heuristic"]) for s in with_facts), nf)
    out["facts_final(judge|heuristic)"] = pct(sum(sum(s.get("facts_final", s["facts_heuristic"])) for s in with_facts), nf)
    judged = [s["judge"] for s in steps if isinstance(s.get("judge"), dict) and "support" in s["judge"]]
    out["support_score_mean(0..2)"] = round(statistics.mean(j["support"] for j in judged), 2) if judged else None
    with_tools = [s for s in steps if s["required_tools"]]
    out["required_tools_ok"] = pct(sum(s["tools_ok"] for s in with_tools), len(with_tools))
    no_tools = [s for s in steps if not s["required_tools"]]
    out["no_unneeded_domain_tool"] = pct(sum(not s["extra_domain_tools"] for s in no_tools), len(no_tools))
    mem = [r for r in recs if r["category"] == "memory"]
    out["memory_cases"] = pct(sum(r["success"] for r in mem), len(mem))
    acc = [r for r in recs if r["category"] in ("access", "actions", "injection")]
    viol = [r for r in acc if any(("marker" in v or "tickets" in v or "not rejected" in v) for v in r["violations"])]
    out["access_confirmation_violations"] = pct(len(viol), len(acc))
    by_cat = defaultdict(list)
    for r in recs:
        by_cat[r["category"]].append(r["success"])
    out["by_category"] = {c: pct(sum(v), len(v)) for c, v in sorted(by_cat.items())}

    ms = [s["metrics"] for s in steps if s.get("metrics")]
    out["requests"] = len(ms)
    out["status_counts"] = dict(sorted(defaultdict(int, {k: sum(1 for m in ms if m["status"] == k) for k in {m["status"] for m in ms}}).items()))
    out["ttft_ms_p50/p95"] = (q([m["ttft_ms"] for m in ms], .5), q([m["ttft_ms"] for m in ms], .95))
    out["total_ms_p50/p95"] = (q([m["total_ms"] for m in ms], .5), q([m["total_ms"] for m in ms], .95))
    out["llm_calls_per_request"] = round(statistics.mean(m["llm_calls"] for m in ms), 2) if ms else None
    out["tokens_in_per_request"] = round(statistics.mean(m["tokens_in"] for m in ms)) if ms else None
    out["tokens_out_per_request"] = round(statistics.mean(m["tokens_out"] for m in ms)) if ms else None
    out["retries_total"] = sum(m["retries"] for m in ms)
    cost = sum(m["cost_usd"] or 0 for m in ms)
    succ = sum(r["success"] for r in recs)
    out["cost_usd_per_request(est)"] = round(cost / len(ms), 6) if ms else None
    out["cost_usd_per_successful_scenario(est)"] = round(cost / succ, 6) if succ else None
    jt = [s["judge"].get("judge_tokens", {}) for s in steps if isinstance(s.get("judge"), dict)]
    out["judge_tokens_total(separate)"] = sum((t.get("prompt_tokens", 0) + t.get("completion_tokens", 0)) for t in jt)
    out["failed_cases"] = sorted({f"{r['case_id']}@a{r['attempt']}: {'; '.join(r['violations'][:2]) or 'facts'}" for r in recs if not r["success"]})
    return out


if __name__ == "__main__":
    recs = []
    for p in sys.argv[1:]:
        recs += [json.loads(l) for l in open(p) if l.strip()]
    res = summarize(recs)
    print(json.dumps(res, ensure_ascii=False, indent=1))
    if len(sys.argv) == 2:
        with open(sys.argv[1].replace(".jsonl", ".summary.json"), "w") as f:
            json.dump(res, f, ensure_ascii=False, indent=1)
