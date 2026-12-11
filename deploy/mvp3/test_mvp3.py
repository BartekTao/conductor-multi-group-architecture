#!/usr/bin/env python3
"""MVP-3 real test client. Shell orchestrates service kill/restart
between phases; this client drives workflows and asserts on worker /
notify logs plus workflow status.

Phases:
 1 register + idle poll count + wake latency + group/domain isolation
 2 retry (failFirst, retryDelaySeconds=2) wake + short re-poll
 3 K=3: many subscribers, one event wakes at most 3 (extra workers
   started by shell before this phase)
 4 notify down: fallback poll completes; (shell restarts notify)
 5 wake works again after notify restart
 6 redis down: fallback completes; (shell restarts redis)
 7 wake works again after redis restart
 8 stream resume: shell XADDs + leaves pending unacked while notify
   down, restarts notify; assert wake dispatched from pending replay
"""
import glob
import json
import os
import sys
import time
import urllib.error
import urllib.request

GROUPS = {"group-a": "http://127.0.0.1:8081", "group-b": "http://127.0.0.1:8082"}
LOGDIR = os.environ["MVP3_LOGDIR"]
WF = "mvp3_echo_workflow"
TASK = "mvp3_echo_task"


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


def loglines(name):
    path = os.path.join(LOGDIR, name)
    if not os.path.exists(path):
        return []
    with open(path, errors="replace") as f:
        return f.read().splitlines()


def count(name, needle, since=0):
    return sum(1 for l in loglines(name)[since:] if needle in l)


def mark(name):
    return len(loglines(name))


def register(base):
    s, b = call("POST", f"{base}/api/metadata/taskdefs", [{
        "name": TASK, "retryCount": 3, "retryLogic": "FIXED",
        "retryDelaySeconds": 2, "timeoutSeconds": 120,
        "responseTimeoutSeconds": 60, "ownerEmail": "mvp3@example.com"}])
    assert s < 300, f"taskdef {s} {b}"
    s, b = call("POST", f"{base}/api/metadata/workflow", {
        "name": WF, "version": 1, "schemaVersion": 2,
        "tasks": [{"name": TASK, "taskReferenceName": "echo_ref",
                   "type": "SIMPLE",
                   "inputParameters": {
                       "message": "${workflow.input.message}",
                       "failFirst": "${workflow.input.failFirst}"}}],
        "inputParameters": ["message", "failFirst"],
        "outputParameters": {"result": "${echo_ref.output.result}"},
        "ownerEmail": "mvp3@example.com"})
    assert s < 300, f"workflowdef {s} {b}"


def start(group, message, domain=None, fail_first=False):
    body = {"name": WF, "version": 1,
            "input": {"message": message, "failFirst": fail_first},
            "correlationId": "corr-" + message}
    if domain:
        body["taskToDomain"] = {TASK: domain}
    t0 = time.time()
    s, b = call("POST", f"{GROUPS[group]}/api/workflow", body)
    assert s < 300, f"start {s} {b}"
    return b.strip().strip('"'), t0


def wait_completed(group, wf, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        s, b = call("GET", f"{GROUPS[group]}/api/workflow/{wf}")
        if s == 200:
            status = json.loads(b).get("status")
            if status == "COMPLETED":
                return time.time() - t0
            assert status not in ("FAILED", "TERMINATED"), f"wf {status} {b[:400]}"
        time.sleep(0.25)
    raise AssertionError(f"workflow {wf} not COMPLETED in {timeout}s")


def phase1():
    for base in GROUPS.values():
        register(base)
    print("registered defs on both groups")
    time.sleep(3)  # let workers subscribe + startup poll

    # Idle: fallback is 8s in test config; in 10s idle expect <=3 polls
    # (vs empty-polling every second = 10).
    m = mark("worker-w-a1.log")
    time.sleep(10)
    idle_polls = count("worker-w-a1.log", "poll reason=", m)
    print(f"IDLE polls_in_10s={idle_polls} (fallback=8s)")
    assert idle_polls <= 3, f"worker empty-polling: {idle_polls} polls/10s"

    # Wake latency group-a
    m_a, m_b = mark("worker-w-a1.log"), mark("worker-w-b1.log")
    wf, t0 = start("group-a", "wake-a")
    dt = wait_completed("group-a", wf, 30)
    wakes_a = [l for l in loglines("worker-w-a1.log")[m_a:] if "wakeup group=" in l]
    print(f"WAKE_A completed_in={dt:.2f}s wakeups={wakes_a}")
    assert wakes_a, "w-a1 not woken"
    assert dt < 5, f"wake path too slow {dt:.2f}s"
    assert count("worker-w-b1.log", "wakeup group=", m_b) == 0, \
        "group-b worker woken by group-a task"

    # Group isolation the other way
    m_a, m_b = mark("worker-w-a1.log"), mark("worker-w-b1.log")
    wf, _ = start("group-b", "wake-b")
    dt = wait_completed("group-b", wf, 30)
    print(f"WAKE_B completed_in={dt:.2f}s")
    assert count("worker-w-b1.log", "wakeup group=group-b", m_b) >= 1
    assert count("worker-w-a1.log", "wakeup group=", m_a) == 0, \
        "group-a worker woken by group-b task"

    # Domain isolation: gpu task wakes only gpu worker
    m_a, m_g = mark("worker-w-a1.log"), mark("worker-w-gpu.log")
    wf, _ = start("group-a", "gpu-task", domain="gpu")
    dt = wait_completed("group-a", wf, 30)
    print(f"WAKE_GPU completed_in={dt:.2f}s")
    assert count("worker-w-gpu.log", 'wakeup group=group-a', m_g) >= 1
    assert count("worker-w-a1.log", "wakeup group=", m_a) == 0, \
        "domain-less worker woken by gpu task"
    print("PHASE1_OK")


def phase2():
    m = mark("worker-w-a1.log")
    t0 = time.time()
    wf, _ = start("group-a", "retry-me", fail_first=True)
    dt = wait_completed("group-a", wf, 40)
    time.sleep(1)  # worker log line lands after update response returns
    lines = loglines("worker-w-a1.log")[m:]
    print(f"RETRY completed_in={dt:.2f}s")
    for l in lines:
        print("  " + l)
    assert any("status=FAILED" in l for l in lines), "first attempt not failed"
    assert any("retryCount=1" in l and "COMPLETED" in l for l in lines), \
        "retry attempt not executed by worker"
    # retryDelay=2s; wake+repoll should finish well under fallback (8s+)
    assert dt < 12, f"retry too slow {dt:.2f}s"
    print("PHASE2_OK")


def phase3():
    # Shell started w-a2..w-a7 (total 7 group-a subscribers).
    time.sleep(3)
    logs = sorted(glob.glob(os.path.join(LOGDIR, "worker-w-a*.log")))
    marks = {os.path.basename(p): mark(os.path.basename(p)) for p in logs}
    m_notify = mark("notify.log")
    wf, _ = start("group-a", "k-test")
    dt = wait_completed("group-a", wf, 30)
    time.sleep(2)
    total_wakes = sum(count(name, "wakeup group=", m) for name, m in marks.items())
    dispatch = [l for l in loglines("notify.log")[m_notify:] if "wake group=group-a" in l]
    print(f"K_TEST completed_in={dt:.2f}s subscribers={len(logs)} "
          f"total_wakeups={total_wakes} dispatch={dispatch}")
    assert total_wakes <= 3, f"woke {total_wakes} workers, K=3 violated"
    assert total_wakes >= 1
    print("PHASE3_OK")


def phase_down(label):
    """Notify or Redis is down: fallback poll must still complete."""
    wf, _ = start("group-a", label)
    dt = wait_completed("group-a", wf, 60)
    print(f"{label.upper()} completed_via_fallback_in={dt:.2f}s")
    print(f"PHASE_{label.upper()}_OK")


def wait_subscribers(n=3, timeout=30):
    t0 = time.time()
    while time.time() - t0 < timeout:
        s, b = call("GET", "http://[::1]:18090/health")
        if s == 200 and json.loads(b).get("subscribers", 0) >= n:
            print(f"subscribers ready: {b.strip()}")
            return
        time.sleep(0.5)
    raise AssertionError("workers did not resubscribe")


def phase_up(label):
    wait_subscribers()  # reconnect backoff can take seconds
    time.sleep(1)  # poll-first settles
    m = mark("worker-w-a1.log")
    wf, _ = start("group-a", label)
    dt = wait_completed("group-a", wf, 30)
    wakes = count("worker-w-a1.log", "wakeup group=", m)
    print(f"{label.upper()} completed_in={dt:.2f}s wakeups={wakes}")
    assert wakes >= 1, f"no wakeup after {label}"
    assert dt < 5
    print(f"PHASE_{label.upper()}_OK")


def phase8():
    # Shell: notify was down, an event was XADDed and read by consumer
    # notify-1 without ack (pending), then notify restarted.
    time.sleep(3)
    wakes = [l for l in loglines("worker-w-a1.log") if "wakeup group=" in l]
    print(f"STREAM_RESUME total_wakeups_w_a1={len(wakes)} last={wakes[-1:] }")
    wait_subscribers()
    time.sleep(2)  # held pending dispatch retries every 1s
    # Marker file written by shell before restart records prior count.
    with open(os.environ["MVP3_WORK"] + "/phase8-before.txt") as f:
        before = int(f.read().strip())
    assert len(wakes) > before, "pending stream event not replayed after notify restart"
    print("PHASE8_OK")


if __name__ == "__main__":
    phase = sys.argv[1]
    {
        "phase1": phase1,
        "phase2": phase2,
        "phase3": phase3,
        "phase4": lambda: phase_down("notify-down"),
        "phase5": lambda: phase_up("notify-back"),
        "phase6": lambda: phase_down("redis-down"),
        "phase7": lambda: phase_up("redis-back"),
        "phase8": phase8,
    }[phase]()
