#!/usr/bin/env python3
"""A1 spike client: verify built-in task status publisher events.

Phase 1 (receiver up): register defs on both groups, create workflow on
group-a, wait for SCHEDULED event, poll+complete, check IN_PROGRESS /
COMPLETED events; fail a task and check retry re-SCHEDULED; domain
workflow; create on group-b to check per-group URL path.
Phase 2 (receiver down, restarted by shell after): create+complete a
workflow, assert Conductor unaffected; shell restarts receiver, phase 3
checks whether missed events are redelivered.
Events are read from the receiver JSONL file (A1_EVENTS).
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request

GROUPS = {"group-a": "http://127.0.0.1:8081", "group-b": "http://127.0.0.1:8082"}
EVENTS = os.environ["A1_EVENTS"]
WORK = os.environ["A1_WORK"]
WF = "a1_echo_workflow"
TASK = "a1_echo_task"


def call(method, url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except urllib.error.URLError as e:
        return 0, str(e)


def events():
    if not os.path.exists(EVENTS):
        return []
    out = []
    with open(EVENTS) as f:
        for line in f:
            line = line.strip()
            if line:
                out.append(json.loads(line))
    return out


def parsed(ev):
    try:
        return json.loads(ev["body"])
    except Exception:
        return {}


def wait_event(pred, timeout=30, label=""):
    t0 = time.time()
    while time.time() - t0 < timeout:
        for ev in events():
            if pred(ev, parsed(ev)):
                return ev, time.time() - t0
        time.sleep(0.2)
    raise AssertionError(f"timeout waiting event: {label}")


def register(base):
    s, b = call("POST", f"{base}/api/metadata/taskdefs", [{
        "name": TASK, "retryCount": 2, "retryLogic": "FIXED",
        "retryDelaySeconds": 2, "timeoutSeconds": 120,
        "responseTimeoutSeconds": 60, "ownerEmail": "a1@example.com"}])
    assert s < 300, f"taskdef {s} {b}"
    s, b = call("POST", f"{base}/api/metadata/workflow", {
        "name": WF, "version": 1, "schemaVersion": 2,
        "tasks": [{"name": TASK, "taskReferenceName": "echo_ref",
                   "type": "SIMPLE",
                   "inputParameters": {"message": "${workflow.input.message}"}}],
        "inputParameters": ["message"],
        "outputParameters": {"result": "${echo_ref.output.result}"},
        "ownerEmail": "a1@example.com"})
    assert s < 300, f"workflowdef {s} {b}"


def start(base, message, domain=None):
    body = {"name": WF, "version": 1, "input": {"message": message},
            "correlationId": "corr-" + message}
    if domain:
        body["taskToDomain"] = {TASK: domain}
    t0 = time.time()
    s, b = call("POST", f"{base}/api/workflow", body)
    assert s < 300, f"start {s} {b}"
    return b.strip().strip('"'), t0


def poll(base, domain=None):
    q = f"?workerid=a1-worker" + (f"&domain={domain}" if domain else "")
    for _ in range(50):
        s, b = call("GET", f"{base}/api/tasks/poll/{TASK}{q}")
        if s == 200 and b.strip():
            return json.loads(b)
        time.sleep(0.5)
    raise AssertionError("poll got no task")


def update(base, task, status, output=None):
    s, b = call("POST", f"{base}/api/tasks", {
        "workflowInstanceId": task["workflowInstanceId"],
        "taskId": task["taskId"], "status": status,
        "outputData": output or {}})
    assert s < 300, f"update {status} {s} {b}"


def phase1():
    for base in GROUPS.values():
        register(base)
    print("registered defs on both groups")

    # 1) SCHEDULED on create (group-a), latency
    wf, t0 = start(GROUPS["group-a"], "hello-a1")
    ev, _ = wait_event(lambda e, p: p.get("workflowId") == wf
                       or p.get("workflowInstanceId") == wf,
                       label="SCHEDULED group-a")
    print(f"EVENT1 path={ev['path']} latency_from_start_return="
          f"{time.time()-t0:.2f}s body={ev['body'][:600]}")
    print(f"EVENT1 headers={json.dumps(ev['headers'])}")

    # 2) poll -> IN_PROGRESS?, complete -> COMPLETED?
    task = poll(GROUPS["group-a"])
    print(f"polled taskId={task['taskId']} domain={task.get('domain')}")
    time.sleep(3)
    update(GROUPS["group-a"], task, "COMPLETED", {"result": "done"})
    time.sleep(3)
    sts = [(e["path"], parsed(e).get("status")) for e in events()]
    print(f"statuses after complete: {sts}")

    # 3) retry: fail once, expect re-SCHEDULED after retryDelaySeconds=2
    wf2, _ = start(GROUPS["group-a"], "retry-me")
    wait_event(lambda e, p: (p.get("workflowId") == wf2 or
                             p.get("workflowInstanceId") == wf2)
               and p.get("status") == "SCHEDULED", label="retry wf SCHEDULED")
    task2 = poll(GROUPS["group-a"])
    n_before = len(events())
    t_fail = time.time()
    update(GROUPS["group-a"], task2, "FAILED", {"error": "boom"})
    ev, waited = wait_event(
        lambda e, p: (p.get("workflowId") == wf2 or
                      p.get("workflowInstanceId") == wf2)
        and p.get("status") == "SCHEDULED" and events().index(e) >= n_before,
        timeout=40, label="retry re-SCHEDULED")
    print(f"RETRY re-SCHEDULED after fail: {time.time()-t_fail:.2f}s "
          f"retryCount={parsed(ev).get('retryCount')}")
    task2b = poll(GROUPS["group-a"])
    update(GROUPS["group-a"], task2b, "COMPLETED", {"result": "done2"})

    # 4) domain
    wf3, _ = start(GROUPS["group-a"], "domain-me", domain="gpu")
    ev, _ = wait_event(lambda e, p: (p.get("workflowId") == wf3 or
                                     p.get("workflowInstanceId") == wf3)
                       and p.get("status") == "SCHEDULED",
                       label="domain SCHEDULED")
    print(f"DOMAIN event domain field={parsed(ev).get('domain')!r} "
          f"keys={sorted(parsed(ev).keys())}")
    task3 = poll(GROUPS["group-a"], domain="gpu")
    update(GROUPS["group-a"], task3, "COMPLETED", {"result": "done3"})

    # 5) group-b path distinction
    wf4, _ = start(GROUPS["group-b"], "hello-b")
    ev, _ = wait_event(lambda e, p: (p.get("workflowId") == wf4 or
                                     p.get("workflowInstanceId") == wf4)
                       and p.get("status") == "SCHEDULED",
                       label="group-b SCHEDULED")
    print(f"GROUPB event path={ev['path']}")
    task4 = poll(GROUPS["group-b"])
    update(GROUPS["group-b"], task4, "COMPLETED", {"result": "done4"})

    time.sleep(2)
    all_ev = events()
    print(f"TOTAL_EVENTS={len(all_ev)}")
    for e in all_ev:
        p = parsed(e)
        print(f"  {e['ts']} {e['method']} {e['path']} status={p.get('status')} "
              f"taskType={p.get('taskType')} domain={p.get('domain')} "
              f"retryCount={p.get('retryCount')}")
    with open(os.path.join(WORK, "phase1-wfs.json"), "w") as f:
        json.dump({"wf": wf, "wf2": wf2, "wf3": wf3, "wf4": wf4}, f)
    print("PHASE1_OK")


def phase2():
    """Receiver is DOWN (shell killed it). Conductor must stay healthy."""
    n_before = len(events())
    wf, _ = start(GROUPS["group-a"], "receiver-down")
    task = poll(GROUPS["group-a"])
    update(GROUPS["group-a"], task, "COMPLETED", {"result": "done-down"})
    s, b = call("GET", f"{GROUPS['group-a']}/api/workflow/{wf}")
    status = json.loads(b).get("status")
    print(f"receiver-down workflow status={status} events_before={n_before}")
    assert status == "COMPLETED"
    with open(os.path.join(WORK, "phase2.json"), "w") as f:
        json.dump({"wf": wf, "events_before": n_before}, f)
    print("PHASE2_OK")


def phase3():
    """Receiver restarted by shell; check redelivery of missed events."""
    with open(os.path.join(WORK, "phase2.json")) as f:
        info = json.load(f)
    time.sleep(8)
    missed = [e for e in events()
              if (parsed(e).get("workflowId") == info["wf"] or
                  parsed(e).get("workflowInstanceId") == info["wf"])]
    print(f"REDELIVERED missed events for receiver-down wf: {len(missed)}")
    for e in missed:
        print(f"  {e['ts']} {e['path']} status={parsed(e).get('status')}")
    # fresh workflow to prove receiver works again
    wf, _ = start(GROUPS["group-a"], "after-restart")
    ev, _ = wait_event(lambda e, p: (p.get("workflowId") == wf or
                                     p.get("workflowInstanceId") == wf)
                       and p.get("status") == "SCHEDULED",
                       label="after-restart SCHEDULED")
    print(f"AFTER_RESTART event path={ev['path']} ok")
    task = poll(GROUPS["group-a"])
    update(GROUPS["group-a"], task, "COMPLETED", {"result": "done5"})
    print("PHASE3_OK")


if __name__ == "__main__":
    {"phase1": phase1, "phase2": phase2, "phase3": phase3}[sys.argv[1]]()
