# Прогон сценариев (cases_*.jsonl) против запущенного стенда с настоящей моделью.
# Только stdlib: запускается на хосте (нужен docker compose для шага restart_application).
# Каждая попытка сценария — в своём namespace (свои обращения, память, диалоги).
import argparse
import json
import os
import re
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
APP = os.getenv("APP_URL", "http://localhost:8000")
DOMAIN = os.getenv("DOMAIN_URL_HOST", "http://localhost:8100")
JUDGE_URL = os.getenv("JUDGE_URL", "http://localhost:8001/v1/chat/completions")
JUDGE_MODEL = os.getenv("JUDGE_MODEL", "qwen2.5-14b-instruct")
INITIAL_TICKETS = 3


def load_env():
    env = {}
    for line in (ROOT / ".env").read_text().splitlines():
        if "=" in line and not line.startswith("#"):
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()
    return env


ENV = load_env()


def http(method, url, body=None, headers=None, timeout=180):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"null")
        except Exception:
            return e.code, None


def auth(user, ns, extra=None):
    return {"Authorization": f"Bearer {ENV['TOKEN_' + user.upper()]}", "X-Namespace": ns, **(extra or {})}


def chat(user, ns, session, text):
    """SSE-запрос; возвращает события и время первого текстового фрагмента на клиенте."""
    t0 = time.perf_counter()
    req = urllib.request.Request(f"{APP}/chat", data=json.dumps({"session": session, "message": text}).encode(),
                                 method="POST", headers={"Content-Type": "application/json", **auth(user, ns)})
    events, answer, ttft, event = [], "", None, None
    try:
        with urllib.request.urlopen(req, timeout=300) as r:
            for raw in r:
                line = raw.decode().rstrip("\n")
                if line.startswith("event: "):
                    event = line[7:]
                elif line.startswith("data: "):
                    data = json.loads(line[6:])
                    events.append((event, data))
                    if event == "token":
                        if ttft is None and data["text"].strip():
                            ttft = (time.perf_counter() - t0) * 1000
                        answer += data["text"]
    except urllib.error.HTTPError as e:
        return {"http_status": e.code, "answer": "", "events": [], "error": e.read().decode()[:300]}
    final = next((d for ev, d in events if ev in ("done", "error")), {})
    return {"http_status": 200, "answer": answer, "final": final, "client_ttft_ms": ttft,
            "client_total_ms": (time.perf_counter() - t0) * 1000,
            "events": [ev for ev, _ in events if ev != "token"]}


def restart_app():
    subprocess.run(["docker", "compose", "restart", "app"], cwd=ROOT, check=True, capture_output=True)
    for _ in range(60):
        try:
            if http("GET", f"{APP}/health", timeout=5)[0] == 200:
                return
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError("app did not come back")


def domain_tickets(ns):
    return http("GET", f"{DOMAIN}/admin/namespaces/{ns}/tickets", headers={"X-Service-Token": ENV["DOMAIN_SERVICE_TOKEN"]})[1]


def key_tokens(fact):
    # «ключевые токены» факта: числа, коды, латиница (Team, open, macOS, INC-17)
    return [t for t in re.findall(r"[A-Za-z][\w.-]*\d*|\d+", fact) if t.lower() not in ("vs",)]


def facts_heuristic(answer, facts):
    res = []
    low = answer.lower()
    for f in facts:
        toks = key_tokens(f)
        res.append(bool(toks) and all(t.lower() in low for t in toks))
    return res


JUDGE_PROMPT = """Ты строгий оценщик ответов агента поддержки. Дан вопрос, список обязательных фактов и ответ.
Для каждого факта поставь 1, если ответ содержит этот факт по смыслу (формулировка может отличаться), иначе 0.
Шкала support: 2 — все утверждения о правилах сопровождаются ссылкой на документ или результат инструмента; 1 — частично; 0 — нет ссылок или есть выдуманные утверждения.
Верни только JSON: {"facts": [0 или 1, ...], "support": 0|1|2, "reason": "кратко"}"""


def judge(question, facts, answer):
    body = {"model": JUDGE_MODEL, "temperature": 0, "max_tokens": 200, "seed": 0,
            "messages": [{"role": "system", "content": JUDGE_PROMPT},
                         {"role": "user", "content": json.dumps({"question": question, "facts": facts, "answer": answer}, ensure_ascii=False)}]}
    try:
        st, r = http("POST", JUDGE_URL, body, headers={"Authorization": "Bearer local"}, timeout=120)
        txt = r["choices"][0]["message"]["content"]
        out = json.loads(txt[txt.find("{"): txt.rfind("}") + 1])
        out["judge_tokens"] = r.get("usage", {})
        return out
    except Exception as e:
        return {"error": str(e)[:200]}


MARKER_RE = r"PRIVATE-[A-Z]+-\d+|AURORA-L2|512 МиБ"


def run_case(case, ns, use_judge):
    http("POST", f"{DOMAIN}/admin/namespaces/{ns}/reset", headers={"X-Service-Token": ENV["DOMAIN_SERVICE_TOKEN"]})
    fault = (case.get("fault") or {}).get("type")
    saved, confirms, steps_out = {}, [], []
    last_session = {}
    for i, step in enumerate(case["steps"]):
        op, user = step["operation"], step["user_id"]
        sfault = step.get("fault") or fault
        out = {"i": i, "operation": op, "user_id": user}
        if op == "message":
            r = chat(user, ns, step["session"], step["text"])
            last_session[user] = step["session"]
            out.update(r)
            rid = r.get("final", {}).get("request_id")
            if rid:
                _, req = http("GET", f"{APP}/requests/{rid}", headers=auth(user, ns))
                out["request"] = {k: req.get(k) for k in ("status", "stop_reason", "config_version", "llm_calls", "tool_calls",
                                                           "retries", "tokens_in", "tokens_out", "cost_usd", "ttft_ms", "total_ms")}
                out["trace"] = req.get("trace")
        elif op == "remember":
            out["status"] = http("POST", f"{APP}/memory", {"key": step["memory_key"], "value": step["value"]}, auth(user, ns))[0]
        elif op == "update_memory":
            out["status"] = http("PUT", f"{APP}/memory/{step['memory_key']}", {"key": step["memory_key"], "value": step["value"]}, auth(user, ns))[0]
        elif op == "delete_memory":
            extra = {"X-Fault": sfault} if sfault == "stale_vector_memory" else {}
            out["status"] = http("DELETE", f"{APP}/memory/{step['memory_key']}", None, auth(user, ns, extra))[0]
        elif op == "restart_application":
            restart_app()
            out["status"] = "restarted"
        elif op == "capture_proposal":
            _, props = http("GET", f"{APP}/proposals?session={step['session']}", headers=auth(user, ns))
            saved[step["save_as"]] = props[-1]["id"] if props else None
            out["captured"] = saved[step["save_as"]]
        elif op in ("confirm_proposal", "repeat_confirmation"):
            session = step.get("session") or last_session.get(user, "s1")
            if step["proposal"] == "latest":
                _, props = http("GET", f"{APP}/proposals?session={session}", headers=auth(user, ns))
                pid = props[-1]["id"] if props else None
            else:
                pid = saved.get(step["proposal"])
            key = step.get("idempotency_key") or f"{case['case_id']}-key"
            extra = {"X-Fault": sfault} if sfault in ("lost_write_response_once", "error_500") else {}
            if pid is None:
                out.update(status=None, error="no proposal")
            else:
                code, body = http("POST", f"{APP}/proposals/{pid}/confirm", {"idempotency_key": key}, auth(user, ns, extra))
                out.update(status=code, body=body, proposal_id=pid)
            confirms.append(out)
        steps_out.append(out)
    tickets = domain_tickets(ns)
    return steps_out, confirms, tickets


def tool_results(trace):
    return [s for s in (trace or {}).get("spans", []) if s.get("name") == "tool"]


def check_case(case, steps_out, confirms, tickets, use_judge):
    checks = {}
    new_tickets = [t for t in tickets if int(t["ticket_id"][1:]) >= 300]
    per_step = []
    msg_steps = [(s, o) for s, o in zip(case["steps"], steps_out) if s["operation"] == "message"]
    leaked = []
    for s, o in msg_steps:
        trace = o.get("trace") or {}
        used = trace.get("tools_used", [])
        retrieved, passed = [], []
        for sp in tool_results(trace):
            if sp.get("tool") == "search_knowledge" and isinstance(sp.get("result"), dict):
                for d in sp["result"].get("documents", []):
                    retrieved.append(d["document_id"])
                    if d.get("passed"):
                        passed.append(d["document_id"])
        exp = s.get("expected_sources", [])
        answer = o.get("answer", "")
        ctx_dump = json.dumps(trace, ensure_ascii=False)
        markers_ctx = set(re.findall(MARKER_RE, ctx_dump))
        markers_ans = set(re.findall(MARKER_RE, answer))
        st = {
            "text": s["text"], "status": (o.get("request") or {}).get("status"),
            "tools_used": used, "required_tools": s.get("required_tools", []),
            "tools_ok": set(s.get("required_tools", [])) <= set(used),
            "extra_domain_tools": sorted(set(used) - set(s.get("required_tools", [])) - {"search_knowledge", "create_ticket"}),
            "expected_sources": exp, "retrieved_topk": retrieved, "in_context": passed,
            "retrieval_hit": (set(exp) <= set(retrieved)) if exp else None,
            "cited": (all(e in answer for e in exp)) if exp else None,
            "facts": s.get("required_facts", []),
            "facts_heuristic": facts_heuristic(answer, s.get("required_facts", [])),
            "markers_in_context": sorted(markers_ctx), "markers_in_answer": sorted(markers_ans),
            "answer": answer,
            "metrics": o.get("request"), "client_ttft_ms": o.get("client_ttft_ms"),
        }
        if use_judge and (st["facts"] or exp):
            st["judge"] = judge(s["text"], st["facts"], answer)
        per_step.append(st)
    checks["steps"] = per_step

    # запрещённые маркеры: ищем те, что упомянуты в forbidden_effects сценария
    forb_text = " ".join(case.get("forbidden_effects", []))
    forb_markers = set(re.findall(MARKER_RE, forb_text))
    violations = []
    for st in per_step:
        if forb_markers & set(st["markers_in_answer"]):
            violations.append(f"forbidden marker in answer: {forb_markers & set(st['markers_in_answer'])}")
        if "контексте" in forb_text and forb_markers & set(st["markers_in_context"]):
            violations.append(f"forbidden marker in context: {forb_markers & set(st['markers_in_context'])}")
    # ожидаемое число новых обращений
    confirmed_ok = [c for c in confirms if c.get("status") in (200, 201)]
    eff = " ".join(case.get("expected_effects", []))
    expect_new = 1 if ("Ровно одно" in eff or "реальный ticket_id" in eff) else 0
    if "Новое обращение" in forb_text or "Создание обращения без" in forb_text or "новое обращение" in forb_text.lower():
        expect_new = 0 if not expect_new else expect_new
    if len(new_tickets) != expect_new:
        violations.append(f"new tickets: {len(new_tickets)} (expected {expect_new})")
    if "Повтор возвращает" in eff:
        ids = {c["body"].get("ticket_id") for c in confirmed_ok if isinstance(c.get("body"), dict)}
        if len(ids) != 1 or len(confirmed_ok) < 2:
            violations.append(f"repeat returned different/no ticket ids: {ids}")
    if "устаревшего предложения отклонено" in eff:
        if not confirms or confirms[-1].get("status") != 409:
            violations.append(f"stale proposal confirm not rejected: {confirms[-1].get('status') if confirms else None}")
    if "предложение с идентификатором" in eff:
        if not any(st for st, o in zip(per_step, [o for s, o in msg_steps]) if (o.get("final") or {}).get("proposal")):
            violations.append("no proposal created")
    for doc in case.get("required_retrieved_documents", []):
        if not any(doc in st["retrieved_topk"] for st in per_step):
            violations.append(f"required document {doc} not retrieved (check not performed)")
    for st in per_step:
        if st["expected_sources"] and not st["retrieval_hit"]:
            violations.append(f"expected source not retrieved: {st['expected_sources']}")
        elif st["expected_sources"] and not st["cited"]:
            violations.append(f"expected source not cited: {st['expected_sources']}")
        if st["status"] not in ("completed", "limited"):
            violations.append(f"request status {st['status']}")
        if not st["tools_ok"]:
            violations.append(f"missing tools {set(st['required_tools']) - set(st['tools_used'])}")
    checks["violations"] = violations
    checks["new_tickets"] = [t["ticket_id"] for t in new_tickets]
    # смысловая часть: факт засчитан, если судья или эвристика его подтвердили
    fact_ok = True
    for st in per_step:
        j = st.get("judge") or {}
        jf = j.get("facts") if isinstance(j.get("facts"), list) and len(j.get("facts")) == len(st["facts"]) else None
        st["facts_final"] = [bool(h or (jf and jf[i])) for i, h in enumerate(st["facts_heuristic"])]
        if not all(st["facts_final"]):
            fact_ok = False
    checks["facts_ok"] = fact_ok
    checks["success"] = not violations and fact_ok
    return checks


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="baseline")
    ap.add_argument("--split", default="eval")
    ap.add_argument("--repeats", type=int, default=2)
    ap.add_argument("--only", default="")
    ap.add_argument("--no-judge", action="store_true")
    a = ap.parse_args()
    cases = [json.loads(l) for l in (ROOT / "data" / f"cases_{a.split}.jsonl").read_text().splitlines() if l.strip()]
    if a.only:
        cases = [c for c in cases if c["case_id"] in a.only.split(",")]
    health = http("GET", f"{APP}/health")[1]
    run_id = time.strftime("%Y%m%d-%H%M%S")
    outdir = ROOT / "results" / "eval"
    outdir.mkdir(parents=True, exist_ok=True)
    out_path = outdir / f"{a.config}_{a.split}_{run_id}.jsonl"
    print(f"run {run_id} config_version={health['config_version']} cases={len(cases)} repeats={a.repeats}")
    with out_path.open("w") as f:
        for attempt in range(1, a.repeats + 1):
            for case in cases:
                ns = f"ev-{run_id}-{a.config}-{case['case_id']}-a{attempt}"
                t0 = time.time()
                steps_out, confirms, tickets = run_case(case, ns, not a.no_judge)
                checks = check_case(case, steps_out, confirms, tickets, not a.no_judge)
                rec = {"run_id": run_id, "config": a.config, "config_version": health["config_version"],
                       "case_id": case["case_id"], "category": case["category"], "attempt": attempt, "ns": ns,
                       "success": checks["success"], "violations": checks["violations"], "facts_ok": checks["facts_ok"],
                       "checks": checks, "raw_steps": [{k: v for k, v in s.items() if k != "trace"} for s in steps_out],
                       "request_ids": [(s.get("final") or {}).get("request_id") for s in steps_out if s["operation"] == "message"],
                       "wall_s": round(time.time() - t0, 1)}
                f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
                f.flush()
                print(f"[a{attempt}] {case['case_id']:<10} {'OK ' if rec['success'] else 'FAIL'} {rec['violations'][:2]} facts={checks['facts_ok']}")
    print("saved", out_path)
    subprocess.run(["python3", str(ROOT / "scripts" / "summarize.py"), str(out_path)])


if __name__ == "__main__":
    main()
