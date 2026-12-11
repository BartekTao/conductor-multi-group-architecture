#!/usr/bin/env python3
"""Conductor 3.21.22 smoke client (see smoke-32122.sh).

Verifies against the Maven Central boot jar
(org.conductoross:conductor-server:3.21.22, -boot classifier):
health, metadata register, create -> SCHEDULED publisher event ->
poll/complete -> COMPLETED, ES index prefix isolation + search hit.
Prints SMOKE32122 lines; exit 0 only if all checks pass.
"""
import json
import os
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import socket

BASE = "http://127.0.0.1:8381"
ES = "http://127.0.0.1:19203"
EVENTS = []


class Receiver(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        try:
            payload = json.loads(body or b"{}")
        except Exception:
            payload = {}
        EVENTS.append({"t": time.time(), "path": self.path,
                       "taskType": payload.get("taskType"),
                       "status": payload.get("status"),
                       "workflowId": payload.get("workflowId"),
                       "scheduledTime": payload.get("scheduledTime")})
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"{}")


class V6Server(ThreadingHTTPServer):
    address_family = socket.AF_INET6
    daemon_threads = True


def call(method, url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def main():
    threading.Thread(target=V6Server(("::1", 18299), Receiver).serve_forever,
                     daemon=True).start()
    time.sleep(1)
    s, b = call("GET", BASE + "/health")
    print(f"SMOKE32122 health {s} {b[:120]}")
    assert s == 200

    s, b = call("POST", BASE + "/api/metadata/taskdefs", [{
        "name": "smoke32122_task", "retryCount": 0, "timeoutSeconds": 3600,
        "responseTimeoutSeconds": 60, "inputKeys": ["message"],
        "outputKeys": ["result"], "timeoutPolicy": "TIME_OUT_WF",
        "retryLogic": "FIXED", "retryDelaySeconds": 5,
        "ownerEmail": "smoke@example.com"}])
    print(f"SMOKE32122 taskdef {s}")
    assert s < 300, b
    s, b = call("POST", BASE + "/api/metadata/workflow", {
        "name": "smoke32122_workflow", "version": 1, "schemaVersion": 2,
        "tasks": [{"name": "smoke32122_task", "taskReferenceName": "t_ref",
                   "type": "SIMPLE",
                   "inputParameters": {"message": "${workflow.input.message}"}}],
        "inputParameters": ["message"], "ownerEmail": "smoke@example.com"})
    print(f"SMOKE32122 workflowdef {s}")
    assert s < 300, b

    t0 = time.time()
    s, b = call("POST", BASE + "/api/workflow/smoke32122_workflow",
                {"message": "hello-3.21.22"})
    assert s < 300, b
    wf = b.strip().strip('"')
    print(f"SMOKE32122 created {wf}")

    # SCHEDULED publisher event must arrive (task_publisher config).
    ev = None
    while time.time() - t0 < 30:
        ev = next((e for e in EVENTS if e["workflowId"] == wf
                   and e["status"] == "SCHEDULED"), None)
        if ev:
            break
        time.sleep(0.5)
    assert ev, f"no SCHEDULED event; got {EVENTS}"
    print(f"SMOKE32122 SCHEDULED event at +{ev['t']-t0:.2f}s "
          f"path={ev['path']} scheduledTime={ev['scheduledTime']}")

    # Poll + complete manually.
    task = None
    while time.time() - t0 < 60 and not task:
        s, b = call("GET", BASE + "/api/tasks/poll/smoke32122_task?workerid=smoke")
        if s == 200 and b.strip() not in ("", "null"):
            task = json.loads(b)
        else:
            time.sleep(0.5)
    assert task, "task never pollable"
    s, b = call("POST", BASE + "/api/tasks", {
        "workflowInstanceId": wf, "taskId": task["taskId"],
        "status": "COMPLETED", "outputData": {"result": "ok"}})
    assert s < 300, b
    status = None
    while time.time() - t0 < 90:
        s, b = call("GET", f"{BASE}/api/workflow/{wf}")
        status = json.loads(b)["status"]
        if status == "COMPLETED":
            break
        time.sleep(0.5)
    print(f"SMOKE32122 workflow status={status} in {time.time()-t0:.2f}s")
    assert status == "COMPLETED"

    # ES: index prefix isolation + search hit.
    s, b = call("GET", ES + "/_cat/indices?h=index")
    indices = [x.strip() for x in b.splitlines() if x.strip()]
    print(f"SMOKE32122 ES indices {indices}")
    prefixed = [i for i in indices if i.startswith("conductor_smoke32122")]
    assert prefixed, "indexPrefix conductor_smoke32122 not found in ES indices"

    hits = 0
    deadline = time.time() + 90
    while time.time() < deadline:
        s, b = call("GET", BASE + "/api/workflow/search?start=0&size=10"
                    "&query=workflowType%20%3D%20'smoke32122_workflow'")
        if s == 200:
            hits = json.loads(b)["totalHits"]
            if hits >= 1:
                break
        time.sleep(3)
    print(f"SMOKE32122 search totalHits={hits}")
    assert hits >= 1
    print("SMOKE32122_PASS=yes")


if __name__ == "__main__":
    main()
