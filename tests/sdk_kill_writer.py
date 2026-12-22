"""One writer of core's SDK kill scenario (make integration-cluster-sdk-kill,
core's internal/integration/sdk_kill_writer_test.go has the protocol): its
plan, one JSON line, on stdin; then write i, a data-API row, a cache key or a
vault credential (i % 3) under its own key, never sent again, through the
plan's node until stdin closes, the call in flight finished. One JSON line
per write once the call returned: acknowledged, or the error exactly as the
SDK raised it. After an acknowledged write it waits its pace (pace_ms, until
a "pace <ms>" line changes it); after a failed one pause_after_error_ms."""

import json
import sys
import threading
import time

from localitas_client import APIError, LocalitasClient

OPS = ("row", "cache", "vault")


def main() -> None:
    plan = json.loads(sys.stdin.readline())
    pace = [plan["pace_ms"]]
    stop = threading.Event()

    def read_stdin() -> None:
        for line in sys.stdin:
            if line.startswith("pace "):
                pace[0] = int(line.split()[1])
        stop.set()

    threading.Thread(target=read_stdin, daemon=True).start()
    client = LocalitasClient(plan["node_url"], plan["token"])
    cache = client.cache(plan["cache"])
    insert = f"INSERT INTO {plan['table']} (k, v, n) VALUES (?, ?, ?)"
    i = 0
    while not stop.is_set():
        op = OPS[i % len(OPS)]
        key = f"{plan['tag']}-{plan['writer']}-{i}"
        value = "v-" + key
        event = {"writer": plan["writer"], "i": i, "op": op, "key": key, "ok": False, "status": 0,
                 "error_type": "", "error": "", "public_id": ""}
        started_ms, started = int(time.time() * 1000), time.monotonic()
        try:
            if op == "row":
                client.sql_exec(plan["database_id"], insert, key, value, i)
            elif op == "cache":
                cache.set(key, value)
            else:
                event["public_id"] = client.vault_create_credential(key, data={"k": value, "n": str(i)})["public_id"]
            event["ok"] = True
        except Exception as e:  # noqa: BLE001 - every failure is recorded as the SDK raised it
            event["error_type"], event["error"] = type(e).__name__, str(e)
            if isinstance(e, APIError):
                event["status"] = e.status_code
        event["start_ms"], event["ms"] = started_ms, int((time.monotonic() - started) * 1000)
        print(json.dumps(event), flush=True)
        i += 1
        wait = pace[0] if event["ok"] else plan["pause_after_error_ms"]
        if wait:
            stop.wait(wait / 1000)


if __name__ == "__main__":
    main()
