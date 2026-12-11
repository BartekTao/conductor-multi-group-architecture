#!/usr/bin/env python3
"""MVP-4 probe: unverified SCHEDULED events + capacity measurements.

Runs against the environment started by probe-events.sh:
3 Conductor groups (8281/8282/8283, 3.22.0 jar), Coordinator 2-group
(18280) and 3-group (18281) and slow-group (18282, group-b via a
delaying proxy on 18295), Notify (ingest [::1]:18290), workers for
probe_echo_task on each group.

This process also hosts:
- the publisher receiver on [::1]:18292: records every task/workflow
  status event with receive timestamp, forwards to Notify ingest
  (so workers still wake), and can be switched to slow/no-forward
  mode for the publisher-queue-full test;
- the slow-group proxy on 127.0.0.1:18295 -> group-b, delay toggle.

Output: JSON results to $PROBE_WORK/results.json + printed summary.
VM environment numbers: trends only, not production capacity.
"""
import concurrent.futures
import json
import os
import statistics
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

WORK = os.environ["PROBE_WORK"]
TOKEN = os.environ["PROBE_TOKEN"]
API_KEY = os.environ["PROBE_API_KEY"]
GROUPS = {"group-a": "http://127.0.0.1:8281", "group-b": "http://127.0.0.1:8282",
          "group-c": "http://127.0.0.1:8283"}
COORD2 = "http://127.0.0.1:18280"
COORD3 = "http://127.0.0.1:18281"
COORD_SLOW = "http://127.0.0.1:18282"
NOTIFY_INGEST = "http://[::1]:18290"
ECHO_WF = "probe_echo_workflow"
RESULTS = {"environment": "VM variant: Podman --network host, MariaDB unix socket, "
           "ES IPv6, host Java, Conductor 3.22.0 jar, 4 vCPU/7.8GiB shared"}

# ---------------- receiver + slow proxy (hosted here) ----------------
EVENTS = []
EV_LOCK = threading.Lock()
RECV = {"delaySec": 0.0, "forward": True}
PROXY = {"delaySec": 0.0}


class Receiver(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        try:
            payload = json.loads(body or b"{}")
        except Exception:
            payload = {}
        parts = self.path.strip("/").split("/")
        rec = {"t": time.time(), "path": self.path,
               "group": parts[1] if len(parts) > 1 else "?",
               "kind": parts[2] if len(parts) > 2 else "?",
               "taskId": payload.get("taskId"), "workflowId": payload.get("workflowId"),
               "taskType": payload.get("taskType"), "status": payload.get("status"),
               "retryCount": payload.get("retryCount"),
               "scheduledTime": payload.get("scheduledTime"),
               "domain": payload.get("domain")}
        with EV_LOCK:
            EVENTS.append(rec)
        if RECV["forward"]:
            def fwd():
                req = urllib.request.Request(NOTIFY_INGEST + self.path, data=body, method="POST")
                req.add_header("Content-Type", "application/json")
                try:
                    urllib.request.urlopen(req, timeout=5).read()
                except Exception:
                    pass
            threading.Thread(target=fwd, daemon=True).start()
        if RECV["delaySec"]:
            time.sleep(RECV["delaySec"])
        try:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"{}")
        except (BrokenPipeError, ConnectionResetError):
            pass  # publisher read-timeout hung up first (slow mode)


class SlowProxy(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _handle(self, method):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0))) or None
        if PROXY["delaySec"]:
            time.sleep(PROXY["delaySec"])
        req = urllib.request.Request(GROUPS["group-b"] + self.path, data=body, method=method)
        for k in ("Content-Type", "Accept", "Authorization"):
            if self.headers.get(k):
                req.add_header(k, self.headers[k])
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                data, code = r.read(), r.status
        except urllib.error.HTTPError as e:
            data, code = e.read(), e.code
        except Exception as e:
            data, code = str(e).encode(), 502
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self._handle("GET")

    def do_POST(self):
        self._handle("POST")

    def do_PUT(self):
        self._handle("PUT")


class V6Server(ThreadingHTTPServer):
    address_family = __import__("socket").AF_INET6
    daemon_threads = True


def start_servers():
    threading.Thread(target=V6Server(("::1", 18292), Receiver).serve_forever, daemon=True).start()
    srv = ThreadingHTTPServer(("127.0.0.1", 18295), SlowProxy)
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()


def events_for(wf=None, task_type=None, since=0.0):
    with EV_LOCK:
        return [e for e in EVENTS if e["t"] >= since
                and (wf is None or e["workflowId"] == wf)
                and (task_type is None or e["taskType"] == task_type)
                and e["kind"] == "task_status"]


# ---------------- http helpers ----------------
def call(method, url, body=None, headers=None, timeout=30):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data:
        req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    t0 = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, dict(r.headers), r.read().decode(), time.time() - t0
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read().decode(), time.time() - t0
    except Exception as e:
        return 0, {}, str(e), time.time() - t0


def coord_api(method, coord, path, body=None):
    return call(method, coord + path, body, {"X-API-Key": API_KEY})


def pct(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    k = min(len(s) - 1, max(0, int(round(p / 100 * (len(s) - 1)))))
    return round(s[k], 3)


def stats(vals):
    return {"n": len(vals), "p50": pct(vals, 50), "p95": pct(vals, 95),
            "p99": pct(vals, 99), "max": round(max(vals), 3) if vals else None,
            "mean": round(statistics.mean(vals), 3) if vals else None}


def register(base, taskdefs, wfdefs):
    s, _, b, _ = call("POST", base + "/api/metadata/taskdefs", taskdefs)
    assert s < 300, f"taskdefs {base} {s} {b[:200]}"
    for wf in wfdefs:
        s, _, b, _ = call("POST", base + "/api/metadata/workflow", wf)
        assert s < 300, f"wfdef {wf['name']} {base} {s} {b[:200]}"


def taskdef(name, **kw):
    d = {"name": name, "retryCount": 0, "timeoutSeconds": 3600,
         "responseTimeoutSeconds": 60, "inputKeys": ["message"],
         "outputKeys": ["result"], "timeoutPolicy": "TIME_OUT_WF",
         "retryLogic": "FIXED", "retryDelaySeconds": 5,
         "ownerEmail": "probe@example.com"}
    d.update(kw)
    return d


def wfdef(name, tasks):
    return {"name": name, "version": 1, "schemaVersion": 2, "tasks": tasks,
            "inputParameters": ["message"], "ownerEmail": "probe@example.com"}


def simple(name, ref=None, **kw):
    t = {"name": name, "taskReferenceName": ref or (name + "_ref"), "type": "SIMPLE",
         "inputParameters": {"message": "${workflow.input.message}"}}
    t.update(kw)
    return t


def create_direct(group, wf, msg="x"):
    s, _, b, dt = call("POST", f"{GROUPS[group]}/api/workflow/{wf}", {"message": msg})
    assert s < 300, f"create {wf} on {group}: {s} {b[:200]}"
    return b.strip().strip('"'), dt


def get_wf(group, wf):
    s, _, b, _ = call("GET", f"{GROUPS[group]}/api/workflow/{wf}")
    assert s == 200, f"get wf {s} {b[:200]}"
    return json.loads(b)


def poll(group, task_type, worker="probe-driver"):
    s, _, b, _ = call("GET", f"{GROUPS[group]}/api/tasks/poll/{task_type}?workerid={worker}")
    if s == 200 and b.strip() and b.strip() != "null":
        return json.loads(b)
    return None


def complete(group, task):
    s, _, b, _ = call("POST", f"{GROUPS[group]}/api/tasks", {
        "workflowInstanceId": task["workflowInstanceId"], "taskId": task["taskId"],
        "status": "COMPLETED", "outputData": {"result": "ok"}})
    assert s < 300, f"complete {s} {b[:200]}"


def wait_status(group, wf, want="COMPLETED", timeout=90):
    t0 = time.time()
    while time.time() - t0 < timeout:
        w = get_wf(group, wf)
        if w["status"] == want:
            return w
        assert w["status"] not in ("FAILED", "TERMINATED"), w["status"]
        time.sleep(0.5)
    raise AssertionError(f"{wf} not {want} in {timeout}s")


# ---------------- phase: setup ----------------
def setup():
    echo_td = taskdef("probe_echo_task")
    for g, base in GROUPS.items():
        register(base, [echo_td], [wfdef(ECHO_WF, [simple("probe_echo_task")])])
    # group-a only: event-probe definitions
    register(GROUPS["group-a"],
             [taskdef("probe_delay_next"), taskdef("probe_startdelay_task"),
              taskdef("probe_ratelimit_task", rateLimitPerFrequency=1,
                      rateLimitFrequencyInSeconds=20),
              taskdef("probe_timeout_task", responseTimeoutSeconds=10,
                      timeoutPolicy="RETRY", retryCount=3, retryDelaySeconds=0)],
             [wfdef("probe_wait_workflow", [
                 {"name": "wait_ref", "taskReferenceName": "wait_ref", "type": "WAIT",
                  "inputParameters": {"duration": "15s"}},
                 simple("probe_delay_next")]),
              wfdef("probe_startdelay_workflow",
                    [simple("probe_startdelay_task", startDelaySeconds=15)]),
              wfdef("probe_ratelimit_workflow", [simple("probe_ratelimit_task")]),
              wfdef("probe_timeout_workflow", [simple("probe_timeout_task")])])
    print("setup: metadata registered on 3 groups + probe defs on group-a")
    time.sleep(3)  # workers subscribe


# ---------------- phase: unverified events ----------------
def probe_delay():
    t0 = time.time()
    wf_wait, _ = create_direct("group-a", "probe_wait_workflow", "wait")
    wf_sd, _ = create_direct("group-a", "probe_startdelay_workflow", "sd")
    print(f"delay: created wait={wf_wait} startDelay={wf_sd} at t0")
    # Observe task state mid-delay.
    time.sleep(5)
    for label, wf in (("WAIT->SIMPLE", wf_wait), ("startDelay", wf_sd)):
        w = get_wf("group-a", wf)
        print(f"delay[{label}] t+5 tasks=" + json.dumps(
            [{k: t.get(k) for k in ("taskType", "status", "scheduledTime", "startTime")}
             for t in w.get("tasks", [])]))
    # Precise pollability for startDelay: attempt poll every 1s from
    # t+8 (early attempts return empty until the delay expires).
    sd_task, sd_pollable = None, None
    while time.time() - t0 < 40:
        if time.time() - t0 >= 8:
            sd_task = poll("group-a", "probe_startdelay_task")
            if sd_task:
                sd_pollable = round(time.time() - t0, 2)
                complete("group-a", sd_task)
                break
            time.sleep(1)
        else:
            time.sleep(0.5)
    print(f"delay[startDelay] first pollable at t+{sd_pollable}s (delay=15s)")
    out = {}
    for label, wf, tt in (("wait_then_simple", wf_wait, "probe_delay_next"),
                          ("start_delay", wf_sd, "probe_startdelay_task")):
        deadline = t0 + 45
        evs = []
        while time.time() < deadline:
            evs = events_for(wf=wf, task_type=tt)
            if evs:
                break
            time.sleep(0.5)
        # Pollability check right after event (or at deadline).
        task = poll("group-a", tt)
        poll_t = time.time() - t0
        if task:
            complete("group-a", task)
        if label == "start_delay" and sd_pollable is not None:
            poll_t, task = sd_pollable, sd_task
        w = wait_status("group-a", wf, timeout=30)
        task_rec = [t for t in w["tasks"] if t["taskType"] == tt][0]
        out[label] = {
            "eventCount": len(evs),
            "eventAtSec": round(evs[0]["t"] - t0, 2) if evs else None,
            "eventScheduledTime": evs[0]["scheduledTime"] if evs else None,
            "pollableAtSec": round(poll_t, 2) if task else None,
            "taskScheduledTimeMs": task_rec.get("scheduledTime"),
            "taskStartTimeMs": task_rec.get("startTime"),
            "delaySec": 15}
        print(f"delay[{label}] {json.dumps(out[label])}")
    RESULTS["delay"] = out


def probe_ratelimit():
    # Verify the stored taskdef really carries the rate limit fields.
    s, _, b, _ = call("GET", GROUPS["group-a"] + "/api/metadata/taskdefs/probe_ratelimit_task")
    stored = json.loads(b) if s == 200 else {}
    print(f"ratelimit: stored taskdef rateLimitPerFrequency="
          f"{stored.get('rateLimitPerFrequency')} "
          f"rateLimitFrequencyInSeconds={stored.get('rateLimitFrequencyInSeconds')}")
    t0 = time.time()
    wfs = [create_direct("group-a", "probe_ratelimit_workflow", f"rl{i}")[0]
           for i in range(4)]
    print(f"ratelimit: created 4 workflows (limit 1/20s)")
    # Poll and HOLD (do not complete): if the limit gates execution
    # starts, only the first poll should succeed inside the window.
    held, poll_ok = [], []
    deadline = t0 + 55
    while len(poll_ok) < 4 and time.time() < deadline:
        task = poll("group-a", "probe_ratelimit_task")
        if task:
            held.append(task)
            poll_ok.append({"wf": task["workflowInstanceId"],
                            "atSec": round(time.time() - t0, 2)})
            print(f"ratelimit: poll ok (held) {poll_ok[-1]}")
            if len(poll_ok) == 1:
                # Complete the first after 3s: does completion release
                # the next one, or does the 20s window gate it?
                time.sleep(3)
                complete("group-a", held.pop(0))
                print(f"ratelimit: completed first at t+{time.time()-t0:.2f}")
        else:
            time.sleep(1)
    for task in held:
        complete("group-a", task)
    evs = [e for e in events_for(task_type="probe_ratelimit_task", since=t0 - 1)
           if e["workflowId"] in wfs]
    out = {"limit": "1 per 20s",
           "storedRateLimitPerFrequency": stored.get("rateLimitPerFrequency"),
           "storedRateLimitFrequencyInSeconds": stored.get("rateLimitFrequencyInSeconds"),
           "pollOkHeld": poll_ok,
           "events": [{"wf": e["workflowId"], "atSec": round(e["t"] - t0, 2),
                       "scheduledTime": e["scheduledTime"]} for e in evs]}
    print(f"ratelimit: {json.dumps(out)}")
    RESULTS["ratelimit"] = out
    for wf in wfs:
        wait_status("group-a", wf, timeout=30)


def probe_response_timeout():
    t0 = time.time()
    wf, _ = create_direct("group-a", "probe_timeout_workflow", "to")
    task = None
    while time.time() - t0 < 20 and not task:
        task = poll("group-a", "probe_timeout_task")
        if not task:
            time.sleep(0.5)
    assert task, "timeout task never pollable"
    poll1_t = time.time() - t0
    print(f"timeout: polled task {task['taskId']} at t+{poll1_t:.2f}, "
          f"responseTimeout=10s, not reporting")
    # Watch for requeue: second SCHEDULED event and/or pollable again.
    task2, poll2_t = None, None
    deadline = t0 + 60
    while time.time() < deadline:
        evs = events_for(wf=wf, task_type="probe_timeout_task")
        if len(evs) >= 2 or time.time() - t0 > poll1_t + 12:
            task2 = poll("group-a", "probe_timeout_task")
            if task2:
                poll2_t = time.time() - t0
                break
        time.sleep(0.5)
    evs = events_for(wf=wf, task_type="probe_timeout_task")
    out = {"poll1AtSec": round(poll1_t, 2), "responseTimeoutSec": 10,
           "events": [{"atSec": round(e["t"] - t0, 2), "retryCount": e["retryCount"],
                       "scheduledTime": e["scheduledTime"]} for e in evs],
           "repollableAtSec": round(poll2_t, 2) if poll2_t else None,
           "repollRetryCount": task2.get("retryCount") if task2 else None}
    print(f"timeout: {json.dumps(out)}")
    RESULTS["responseTimeout"] = out
    if task2:
        complete("group-a", task2)
        wait_status("group-a", wf, timeout=30)


# ---------------- phase: capacity ----------------
def create_via_coord(coord, i):
    s, hd, b, dt = coord_api("POST", coord, f"/api/workflow/{ECHO_WF}",
                             {"message": f"cap-{i}"})
    return s, hd.get("X-Conductor-Group"), b.strip().strip('"'), dt


def capacity_create():
    out = {}
    for conc, n in ((1, 30), (8, 120), (32, 240)):
        t0 = time.time()
        with concurrent.futures.ThreadPoolExecutor(max_workers=conc) as ex:
            res = list(ex.map(lambda i: create_via_coord(COORD3, i), range(n)))
        wall = time.time() - t0
        lat = [r[3] for r in res]
        errs = sum(1 for r in res if r[0] >= 300 or r[0] == 0)
        dist = {}
        for r in res:
            dist[r[1]] = dist.get(r[1], 0) + 1
        out[f"conc{conc}"] = {"n": n, "reqPerSec": round(n / wall, 1),
                              "latencySec": stats(lat), "errors": errs,
                              "groupDist": dist}
        print(f"capacity create conc={conc} {json.dumps(out[f'conc{conc}'])}")
        time.sleep(5)  # let workers drain
    RESULTS["createThroughput"] = out


def wait_indexed(min_hits, timeout=180):
    t0 = time.time()
    while time.time() - t0 < timeout:
        qs = urllib.parse.urlencode({"start": 0, "size": 1,
                                     "query": f"workflowType = '{ECHO_WF}'"})
        s, _, b, _ = coord_api("GET", COORD3, f"/api/workflow/search?{qs}")
        if s == 200:
            hits = json.loads(b)["totalHits"]
            if hits >= min_hits:
                print(f"search indexed totalHits(3 groups)={hits}")
                return hits
        time.sleep(3)
    print("WARN search indexing slow")
    return None


def capacity_search():
    wait_indexed(300)
    out = {}
    for label, coord in (("2groups", COORD2), ("3groups", COORD3)):
        for start, size in ((0, 100), (900, 100)):
            lat, hits = [], None
            for _ in range(10):
                qs = urllib.parse.urlencode(
                    {"start": start, "size": size,
                     "query": f"workflowType = '{ECHO_WF}'", "sort": "startTime:DESC"})
                s, _, b, dt = coord_api("GET", coord, f"/api/workflow/search?{qs}")
                assert s == 200, f"search {label} {s} {b[:200]}"
                hits = json.loads(b)["totalHits"]
                lat.append(dt)
            out[f"{label}_window{start+size}"] = {"totalHits": hits,
                                                  "latencySec": stats(lat)}
            print(f"capacity search {label} window={start+size} "
                  f"{json.dumps(out[f'{label}_window{start+size}'])}")
    RESULTS["searchFanout"] = out


def capacity_wake():
    time.sleep(8)  # workers idle, fallback is 60s so completion implies wake
    n = 60
    t0 = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
        res = list(ex.map(lambda i: create_via_coord(COORD3, 1000 + i), range(n)))
    created = {r[2]: r[1] for r in res if r[0] < 300}
    print(f"wake: created {len(created)}/{n} in {time.time()-t0:.2f}s")
    sched_to_event, sched_to_complete, create_to_complete = [], [], []
    deadline = time.time() + 120
    pending = dict(created)
    done = {}
    while pending and time.time() < deadline:
        for wf, g in list(pending.items()):
            w = get_wf(g, wf)
            if w["status"] == "COMPLETED":
                done[wf] = w
                del pending[wf]
        if pending:
            time.sleep(0.5)
    for wf, w in done.items():
        task = w["tasks"][0]
        sched_ms, end_ms = task.get("scheduledTime"), task.get("endTime")
        if sched_ms and end_ms:
            sched_to_complete.append((end_ms - sched_ms) / 1000)
        if w.get("createTime") and end_ms:
            create_to_complete.append((end_ms - w["createTime"]) / 1000)
        evs = events_for(wf=wf, task_type="probe_echo_task")
        if evs and sched_ms:
            sched_to_event.append(evs[0]["t"] - sched_ms / 1000)
    out = {"batch": n, "completed": len(done),
           "scheduledToEventSec": stats(sched_to_event),
           "scheduledToCompleteSec": stats(sched_to_complete),
           "createToCompleteSec": stats(create_to_complete)}
    print(f"capacity wake {json.dumps(out)}")
    RESULTS["wakeLatency"] = out


def capacity_mariadb_interference():
    def measure_b(n=40, conc=4):
        def one(i):
            s, _, b, dt = call("POST", f"{GROUPS['group-b']}/api/workflow/{ECHO_WF}",
                               {"message": f"mb-{i}"})
            return s, dt
        with concurrent.futures.ThreadPoolExecutor(max_workers=conc) as ex:
            res = list(ex.map(one, range(n)))
        return stats([r[1] for r in res]), sum(1 for r in res if r[0] >= 300)

    base, base_err = measure_b()
    print(f"mariadb baseline group-b create {json.dumps(base)} err={base_err}")
    time.sleep(5)

    def hammer_a():
        def one(i):
            return call("POST", f"{GROUPS['group-a']}/api/workflow/{ECHO_WF}",
                        {"message": f"hammer-{i}"})[0]
        with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
            return list(ex.map(one, range(320)))

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as ex:
        fut = ex.submit(hammer_a)
        time.sleep(1)
        loaded, loaded_err = measure_b()
        a_res = fut.result()
    a_err = sum(1 for s in a_res if s >= 300 or s == 0)
    out = {"groupB_baseline": base, "groupB_underGroupALoad": loaded,
           "groupB_errors": [base_err, loaded_err],
           "groupALoad": {"n": 320, "conc": 32, "errors": a_err}}
    print(f"capacity mariadb interference {json.dumps(out)}")
    RESULTS["mariadbInterference"] = out
    time.sleep(8)


# ---------------- phase: slow group + publisher ----------------
def probe_slow_group():
    PROXY["delaySec"] = 6.0  # > fanoutTimeoutMs=3000
    try:
        qs = urllib.parse.urlencode({"start": 0, "size": 10,
                                     "query": f"workflowType = '{ECHO_WF}'"})
        lat = []
        partial = failed = None
        for _ in range(3):
            s, hd, b, dt = coord_api("GET", COORD_SLOW, f"/api/workflow/search?{qs}")
            assert s == 200, f"slow search {s} {b[:200]}"
            partial, failed = hd.get("X-Partial"), hd.get("X-Failed-Groups")
            lat.append(dt)
        out = {"proxyDelaySec": 6, "fanoutTimeoutMs": 3000,
               "searchLatencySec": stats(lat), "xPartial": partial,
               "xFailedGroups": failed}
        print(f"slow-group {json.dumps(out)}")
        RESULTS["slowGroup"] = out
    finally:
        PROXY["delaySec"] = 0.0


def probe_publisher():
    # Baseline create latency on group-a with healthy ingest.
    def burst(n, conc, tag):
        def one(i):
            s, _, b, dt = call("POST", f"{GROUPS['group-a']}/api/workflow/{ECHO_WF}",
                               {"message": f"{tag}-{i}"})
            return s, b.strip().strip('"'), dt
        with concurrent.futures.ThreadPoolExecutor(max_workers=conc) as ex:
            return list(ex.map(one, range(n)))

    base = burst(20, 4, "pub-base")
    base_lat = stats([r[2] for r in base])
    print(f"publisher baseline create {json.dumps(base_lat)}")
    time.sleep(5)

    # Slow ingest: receiver sleeps 4s (> publisher read timeout 3s),
    # no forwarding. Burst 60 creates on group-a.
    RECV["delaySec"], RECV["forward"] = 4.0, False
    t0 = time.time()
    # Control: group-b creates during group-a publisher stall
    # (receiver delay applies to all groups' events, but only
    # group-a gets the burst; b's publisher queue stays shallow).
    def burst_b():
        time.sleep(3)
        def one(i):
            s, _, b, dt = call("POST", f"{GROUPS['group-b']}/api/workflow/{ECHO_WF}",
                               {"message": f"pub-ctrl-b-{i}"}, timeout=20)
            return s, dt
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            return list(ex.map(one, range(20)))
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as ex:
        fut_b = ex.submit(burst_b)
        res = burst(60, 20, "pub-slow")
        ctrl_b = fut_b.result()
    burst_wall = time.time() - t0
    wfs = {r[1] for r in res if 200 <= r[0] < 300}
    ctrl_b_lat = stats([r[1] for r in ctrl_b])
    ctrl_b_err = sum(1 for r in ctrl_b if r[0] >= 300 or r[0] == 0)
    print(f"publisher control group-b create during stall "
          f"{json.dumps(ctrl_b_lat)} errors={ctrl_b_err}")
    slow_lat = stats([r[2] for r in res])
    errs = sum(1 for r in res if r[0] >= 300 or r[0] == 0)
    print(f"publisher slow-ingest burst create {json.dumps(slow_lat)} "
          f"errors={errs} wall={burst_wall:.2f}s")
    time.sleep(45)
    evs = [e for e in events_for(task_type="probe_echo_task", since=t0)
           if e["workflowId"] in wfs]
    uniq = {e["taskId"] for e in evs}
    out = {"baselineCreateLatencySec": base_lat,
           "slowIngestDelaySec": 4, "burst": 60, "burstConc": 20,
           "slowCreateLatencySec": slow_lat, "createErrors": errs,
           "controlGroupBCreateLatencySec": ctrl_b_lat,
           "controlGroupBErrors": ctrl_b_err,
           "after45s": {"deliveries": len(evs), "uniqueTaskEvents": len(uniq),
                        "expected": len(wfs)}}
    print(f"publisher after45s {json.dumps(out['after45s'])}")

    # Ingest healthy again: how long until a fresh event gets through
    # (publisher queue backlog drain) and do the burst events arrive?
    RECV["delaySec"], RECV["forward"] = 0.0, True
    t1 = time.time()
    wf_new, _ = create_direct("group-a", ECHO_WF, "pub-recovery")
    deadline = t1 + 180
    recovery = None
    while time.time() < deadline:
        if events_for(wf=wf_new, task_type="probe_echo_task"):
            recovery = round(time.time() - t1, 2)
            break
        time.sleep(1)
    evs = [e for e in events_for(task_type="probe_echo_task", since=t0)
           if e["workflowId"] in wfs]
    out["recoveryNewEventSec"] = recovery
    out["finalBurstDeliveries"] = len(evs)
    out["finalBurstUnique"] = len({e["taskId"] for e in evs})
    print(f"publisher recovery newEventSec={recovery} "
          f"burstUnique={out['finalBurstUnique']}/{len(wfs)} "
          f"deliveries={len(evs)}")
    RESULTS["publisherSlowIngest"] = out
    # Publisher loss rate under the slow-ingest burst (unique/expected).
    RESULTS["publisherLoss"] = {
        "expected": len(wfs), "uniqueDelivered": out["finalBurstUnique"],
        "lossRate": round(1 - out["finalBurstUnique"] / max(1, len(wfs)), 3)}


def resource_sample(stop, samples):
    pids = {}
    try:
        pids = json.load(open(os.path.join(WORK, "pids.json")))
    except Exception:
        return
    while not stop.is_set():
        row = {}
        for name, pid in pids.items():
            try:
                stat = open(f"/proc/{pid}/stat").read().split()
                rss = int(open(f"/proc/{pid}/statm").read().split()[1]) * 4096
                row[name] = {"cpuTicks": int(stat[13]) + int(stat[14]),
                             "rssMB": round(rss / 1e6, 1)}
            except Exception:
                pass
        samples.append((time.time(), row))
        time.sleep(1)


def main():
    start_servers()
    time.sleep(1)
    setup()
    # Resource sampling across the whole run (coord/notify CPU+RSS).
    samples, stop = [], threading.Event()
    sampler = threading.Thread(target=resource_sample, args=(stop, samples),
                               daemon=True)
    sampler.start()
    t_start = time.time()
    probe_delay()
    probe_ratelimit()
    probe_response_timeout()
    capacity_create()
    capacity_search()
    capacity_wake()
    capacity_mariadb_interference()
    probe_slow_group()
    probe_publisher()  # last: clogs group-a publisher queue
    stop.set()
    sampler.join(timeout=3)
    if len(samples) >= 2:
        hz = os.sysconf("SC_CLK_TCK")
        res = {}
        names = samples[0][1].keys()
        for name in names:
            first = next((r[name] for _, r in samples if name in r), None)
            last = next((r[name] for _, r in reversed(samples) if name in r), None)
            rss = [r[name]["rssMB"] for _, r in samples if name in r]
            if first and last:
                res[name] = {
                    "avgCpuPctOfOneCore": round(
                        (last["cpuTicks"] - first["cpuTicks"]) / hz
                        / (samples[-1][0] - samples[0][0]) * 100, 1),
                    "rssMB_max": max(rss), "rssMB_last": rss[-1]}
        RESULTS["resources"] = res
        print(f"resources {json.dumps(res)}")
    RESULTS["totalSec"] = round(time.time() - t_start, 1)
    with open(os.path.join(WORK, "results.json"), "w") as f:
        json.dump(RESULTS, f, indent=2, ensure_ascii=False)
    print("PROBE_DONE results.json written")


if __name__ == "__main__":
    main()
