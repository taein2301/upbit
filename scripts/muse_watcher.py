#!/usr/bin/env python3
"""Execute fresh BTC-only Muse decisions through the owner's local Upbit API."""

import fcntl
import http.client
import json
import os
import re
import sqlite3
import stat
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
STATE_DIR = PROJECT_ROOT / "state"
DECISION_PATH = STATE_DIR / "muse-decision.json"
STATE_PATH = STATE_DIR / "muse-state.json"
STOP_PATH = STATE_DIR / "muse-stop"
LOG_PATH = STATE_DIR / "muse-watcher.log"
POLL_SECONDS = 5
STALE_SECONDS = 600
API_TIMEOUT_SECONDS = 10


def now_iso():
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def log(message):
    line = f"[{now_iso()}] {message}\n"
    try:
        with LOG_PATH.open("a", encoding="utf-8") as out:
            out.write(line)
    except OSError:
        pass
    print(line, end="", flush=True)


def endpoint():
    # Read the deployment's YAML with the same parser and types as the runtime.
    result = subprocess.run(
        [PROJECT_ROOT / "target/release/upbit", "local-api-config", "--config",
         PROJECT_ROOT / "config.yaml"],
        capture_output=True, check=True, timeout=5,
    )
    settings = json.loads(result.stdout)
    schema, port = settings["schema"], settings["port"]
    if not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", schema) or type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("invalid local order API settings")
    path = STATE_DIR / "prod" / ".control" / f"{schema}.http-header"
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, encoding="ascii") as stream:
        meta = os.fstat(fd)
        if not stat.S_ISREG(meta.st_mode) or meta.st_uid != os.geteuid() or meta.st_mode & 0o077:
            raise ValueError("invalid local order API credential permissions")
        header = stream.read(128)
    match = re.fullmatch(r"Authorization: (Bearer [0-9a-f]{64})\n", header)
    if not match:
        raise ValueError("invalid local order API credential")
    return port, match[1]


def call_local_api(port, authorization, action):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=API_TIMEOUT_SECONDS)
    try:
        conn.request("POST", f"/muse/{action}", headers={"Authorization": authorization})
        response = conn.getresponse()
        payload = json.loads(response.read())
        if not isinstance(payload, dict) or payload.get("status") not in {
            "error", "accepted", "blocked", "rejected", "unchanged", "pending", "unknown"
        }:
            raise ValueError("invalid order response")
        return {**payload, "http": response.status}
    except (http.client.HTTPException, OSError, ValueError) as error:
        return {"http": None, "status": "unknown", "message": f"order response unavailable: {type(error).__name__}"}
    finally:
        conn.close()


def is_stale(decision, now=None):
    try:
        raw = decision["issued_at"]
        if not isinstance(raw, str):
            return True
        issued = datetime.fromisoformat(raw[:-1] + "+00:00" if raw.endswith("Z") else raw)
        if issued.utcoffset() is None:
            return True
        age = ((now or datetime.now(timezone.utc)) - issued).total_seconds()
        return not 0 <= age <= STALE_SECONDS
    except (KeyError, TypeError, ValueError, OverflowError):
        return True


def execute(decision, connection):
    action = decision.get("action")
    if is_stale(decision):
        return {"status": "ignored", "message": "missing, invalid or expired issued_at"}
    if action not in ("buy", "sell"):
        return {"status": "ignored", "message": "no order"}
    symbol = decision.get("symbol")
    if not isinstance(symbol, str) or symbol.strip().upper() not in ("KRW-BTC", "BTC", "비트코인"):
        return {"status": "refused", "message": "only BTC is accepted"}
    if action == "buy" and STOP_PATH.exists():
        return {"status": "refused", "message": "stop file present"}
    if connection is None:
        return {"status": "refused", "message": "local order API configuration unavailable"}
    return call_local_api(*connection, action)


def initialize(db, previous):
    db.execute("PRAGMA synchronous=FULL")
    with db:
        db.execute("CREATE TABLE IF NOT EXISTS decisions (id TEXT PRIMARY KEY, state TEXT NOT NULL)")
        if previous and previous.get("last_decision_id"):
            db.execute("INSERT OR IGNORE INTO decisions VALUES (?,?)",
                       (previous["last_decision_id"], json.dumps(previous)))


def process(db, decision, connection):
    decision_id = decision.get("id")
    if not isinstance(decision_id, str) or not decision_id.strip():
        return
    state = {
        "last_decision_id": decision_id,
        "last_action": decision.get("action"),
        "last_symbol": decision.get("symbol"),
        "last_reason": decision.get("reason"),
        "last_executed_at": now_iso(),
        "last_result": {"status": "unknown", "message": "claimed before dispatch; reconcile before further action"},
    }
    with db:
        inserted = db.execute("INSERT OR IGNORE INTO decisions VALUES (?,?)",
                              (decision_id, json.dumps(state))).rowcount
    if inserted:
        state["last_result"] = execute(decision, connection)
        with db:
            db.execute("UPDATE decisions SET state=? WHERE id=?", (json.dumps(state), decision_id))
        log(f"decision {decision_id} -> {state['last_result']['status']}")


def write_state(state):
    with tempfile.NamedTemporaryFile(mode="w", dir=STATE_DIR, delete=False, encoding="utf-8") as out:
        try:
            json.dump(state, out, ensure_ascii=False)
            out.flush()
            os.fsync(out.fileno())
            out.close()
            os.replace(out.name, STATE_PATH)
        finally:
            Path(out.name).unlink(missing_ok=True)


def main():
    os.umask(0o077)
    STATE_DIR.mkdir(exist_ok=True)
    with (STATE_DIR / "muse-watcher.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        previous = json.loads(STATE_PATH.read_text()) if STATE_PATH.exists() else None
        db = sqlite3.connect(STATE_DIR / "muse-decisions.sqlite3")
        initialize(db, previous)
        log("Muse watcher started")
        while True:
            try:
                connection = endpoint()
            except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
                connection = None
            try:
                decision = json.loads(DECISION_PATH.read_text())
            except (OSError, ValueError):
                decision = None
            try:
                if isinstance(decision, dict):
                    process(db, decision, connection)
                last = db.execute("SELECT state FROM decisions ORDER BY rowid DESC LIMIT 1").fetchone()
            except sqlite3.Error as error:
                log(f"decision journal unavailable: {error}")
                time.sleep(POLL_SECONDS)
                continue
            state = json.loads(last[0]) if last else {"last_decision_id": None}
            state.update(watcher_heartbeat=now_iso(), api_port=connection[0] if connection else None)
            try:
                write_state(state)
            except OSError as error:
                log(f"cannot publish watcher state: {error}")
            time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
