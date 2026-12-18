# Минимальный CLI-клиент. python3 scripts/cli.py alice [session]
# Команды: /remember key value | /forget key | /memory | /confirm [proposal_id] | /quit
import json
import sys
import uuid

from eval import APP, auth, chat, http

user = sys.argv[1] if len(sys.argv) > 1 else "alice"
session = sys.argv[2] if len(sys.argv) > 2 else "cli"
ns = "default"
last_proposal = None
print(f"user={user} session={session}. /quit для выхода")
while True:
    try:
        line = input("> ").strip()
    except EOFError:
        break
    if not line:
        continue
    if line == "/quit":
        break
    if line.startswith("/remember "):
        _, key, value = line.split(" ", 2)
        print(http("POST", f"{APP}/memory", {"key": key, "value": value}, auth(user, ns)))
    elif line.startswith("/forget "):
        key = line.split(" ", 1)[1]
        print(http("DELETE", f"{APP}/memory/{key}", None, auth(user, ns)))
    elif line == "/memory":
        print(http("GET", f"{APP}/memory", None, auth(user, ns))[1])
    elif line.startswith("/confirm"):
        parts = line.split()
        pid = parts[1] if len(parts) > 1 else last_proposal
        key = f"cli-{uuid.uuid4().hex[:8]}"
        print(f"confirm {pid} idempotency_key={key}")
        print(http("POST", f"{APP}/proposals/{pid}/confirm", {"idempotency_key": key}, auth(user, ns)))
    else:
        r = chat(user, ns, session, line)
        print(r["answer"])
        fin = r.get("final") or {}
        print(f"  [{fin.get('status')}] tools={fin.get('tools')} sources={fin.get('sources')} request_id={fin.get('request_id')}")
        if fin.get("proposal"):
            last_proposal = fin["proposal"]["proposal_id"]
            print(f"  Предложение {last_proposal}: {fin['proposal']['subject']} / {fin['proposal']['priority']}. "
                  f"Подтвердите командой /confirm")
