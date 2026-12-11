#!/usr/bin/env python3
"""MVP-4 core real test client. Shell orchestrates process
kill/restart/expansion between phases; this client drives the
Coordinator/Notify/worker behaviour and asserts.

Phases:
 1 auth separation, metadata register, 20 creates alternating two
   Coordinator replicas (10/10, cross-replica sticky), concurrent
   same Idempotency-Key on both replicas (one workflow), same key
   different body 409, replay, merged search
 2 one Coordinator replica down (shell): creates + sticky continue
 3a Notify dual replica: one group-a event wakes workers on BOTH
   replicas (total <= K x replicas)
 3b Notify replica 2 down (shell): its worker reconnects to replica 1
   and wakeups resume
 4 drain group-b (new creates all group-a, sticky/search/metadata
   normal), disabled group-b (workflow GET 410, search partial),
   back to active
 creator: background creates during expansion (shell), LB-style
   failover between Coordinator replicas, must see zero failures
 5 expansion verify: metadata replay to group-c, no drift 409,
   draining c receives nothing, active c shares ~1/3, c worker woken
 7 unknown outcome via FAKE upstream (labelled): hanging upstream ->
   502 + quarantine, resend 409 without re-forwarding; definite 400
   is not quarantined and the key may retry
 8 TTL cleanup: short-TTL Coordinator, admin cleanup deletes expired
   route+idem rows, route backfilled by fan-out, key reusable
 6a group-b down: search partial, sticky 502, creates avoid b
 6b all groups down: search/metadata 502, create 503
 6c groups back: search + create + sticky recover
"""
import concurrent.futures
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

COORDS = ["http://127.0.0.1:18180", "http://127.0.0.1:18183"]
GROUPS = {"group-a": "http://127.0.0.1:8181", "group-b": "http://127.0.0.1:8182",
          "group-c": "http://127.0.0.1:8183"}
API_KEY = "mvp4-api-key-dev"
ADMIN_KEY = "mvp4-admin-key-dev"
LOGDIR = os.environ["MVP4_LOGDIR"]
WORK = os.environ["MVP4_WORK"]
STATE_FILE = os.path.join(WORK, "state.json")
WF = "mvp4_echo_workflow"
TASK = "mvp4_echo_task"


def call(method, url, body=None, headers=None, timeout=30):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data:
        req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers), resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read().decode()
    except Exception:
        return 0, {}, ""


def api(method, coord, path, body=None, key=API_KEY, headers=None):
    h = dict(headers or {})
    if key:
        h["X-API-Key"] = key
    return call(method, coord + path, body, h)


def create(coord, message, idem=None):
    h = {"Idempotency-Key": idem} if idem else None
    s, hd, b = api("POST", coord, f"/api/workflow/{WF}", {"message": message}, headers=h)
    return s, hd, b.strip().strip('"')


def set_state(group, state, coord=COORDS[0]):
    s, _, b = api("PUT", coord, f"/admin/groups/{group}/state", {"state": state}, key=ADMIN_KEY)
    assert s == 200, f"set {group}={state}: {s} {b}"
    print(f"admin: {group} -> {state}")


def wait_completed(wf, coord=COORDS[0], timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        s, _, b = api("GET", coord, f"/api/workflow/{wf}")
        if s == 200:
            status = json.loads(b).get("status")
            if status == "COMPLETED":
                return time.time() - t0
            assert status not in ("FAILED", "TERMINATED"), f"wf {status} {b[:300]}"
        time.sleep(0.3)
    raise AssertionError(f"workflow {wf} not COMPLETED in {timeout}s")


def search(coord=COORDS[0], size=50):
    qs = urllib.parse.urlencode(
        {"start": 0, "size": size, "query": f"workflowType = '{WF}'"})
    return api("GET", coord, f"/api/workflow/search?{qs}")


def wait_search_hits(expected, timeout=120):
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        s, _, b = search(size=1)
        if s == 200:
            last = json.loads(b)["totalHits"]
            if last >= expected:
                print(f"search indexed totalHits={last}")
                return last
        time.sleep(3)
    raise AssertionError(f"search totalHits stuck at {last}, want {expected}")


def loglines(name):
    path = os.path.join(LOGDIR, name)
    if not os.path.exists(path):
        return []
    with open(path, errors="replace") as f:
        return f.read().splitlines()


def mark(name):
    return len(loglines(name))


def count(name, needle, since=0):
    return sum(1 for l in loglines(name)[since:] if needle in l)


def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f)


def load_state():
    with open(STATE_FILE) as f:
        return json.load(f)


def phase1():
    # Auth separation
    s, _, _ = api("GET", COORDS[0], "/api/workflow/search", key=None)
    assert s == 401, f"no key search: {s}"
    s, _, _ = api("POST", COORDS[0], f"/api/workflow/{WF}", {"message": "x"}, key="wrong")
    assert s == 401, f"wrong key create: {s}"
    s, _, _ = api("GET", COORDS[0], "/admin/groups", key=API_KEY)
    assert s == 403, f"api key on admin: {s}"
    s, _, _ = api("GET", COORDS[0], "/admin/groups", key=None)
    assert s == 401, f"no key admin: {s}"
    s, _, b = api("GET", COORDS[0], "/admin/groups", key=ADMIN_KEY)
    assert s == 200, f"admin groups: {s} {b}"
    print("AUTH no-key=401 wrong-key=401 api-on-admin=403 admin=200", b.strip())
    s, _, b = call("GET", COORDS[0] + "/health")
    assert s == 200, f"health exempt: {s}"
    print("HEALTH exempt from auth:", b.strip())

    # Metadata via Coordinator (fan-out to both groups)
    s, _, b = api("POST", COORDS[0], "/api/metadata/taskdefs", [{
        "name": TASK, "retryCount": 0, "timeoutSeconds": 3600,
        "responseTimeoutSeconds": 60, "inputKeys": ["message"],
        "outputKeys": ["result"], "timeoutPolicy": "TIME_OUT_WF",
        "retryLogic": "FIXED", "retryDelaySeconds": 5,
        "ownerEmail": "mvp4@example.com"}])
    assert s < 300, f"taskdefs {s} {b}"
    s, _, b = api("POST", COORDS[0], "/api/metadata/workflow", {
        "name": WF, "version": 1, "schemaVersion": 2,
        "tasks": [{"name": TASK, "taskReferenceName": "echo_ref", "type": "SIMPLE",
                   "inputParameters": {"message": "${workflow.input.message}"}}],
        "inputParameters": ["message"],
        "outputParameters": {"result": "${echo_ref.output.result}"},
        "ownerEmail": "mvp4@example.com"})
    assert s < 300, f"workflowdef {s} {b}"
    print("metadata registered via coordinator")
    time.sleep(3)  # workers subscribe

    # 20 creates alternating replicas
    created = []
    counts = {}
    for i in range(20):
        coord = COORDS[i % 2]
        s, hd, wf = create(coord, f"p1-{i}", idem=f"mvp4-p1-{i}")
        assert s < 300 and wf, f"create {i}: {s} {wf}"
        group = hd.get("X-Conductor-Group")
        counts[group] = counts.get(group, 0) + 1
        created.append({"wf": wf, "group": group, "via": i % 2})
    print(f"CREATE20 distribution={counts}")
    assert counts == {"group-a": 10, "group-b": 10}, counts

    # Cross-replica sticky: query each via the other replica
    for c in created:
        other = COORDS[1 - c["via"]]
        s, hd, b = api("GET", other, f"/api/workflow/{c['wf']}")
        assert s == 200, f"sticky {c['wf']}: {s} {b[:200]}"
        assert hd.get("X-Conductor-Group") == c["group"], (hd, c)
    print("STICKY cross-replica 20/20 ok")
    dt = wait_completed(created[0]["wf"], COORDS[1])
    print(f"worker completed sample in {dt:.2f}s")

    # Concurrent same key on both replicas -> exactly one workflow
    def concurrent_create(i):
        return create(COORDS[i % 2], "concurrent", idem="mvp4-concurrent")
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
        results = list(ex.map(concurrent_create, range(10)))
    ids = {wf for _, _, wf in results}
    replays = sum(1 for _, hd, _ in results if hd.get("X-Idempotent-Replay") == "true")
    print(f"CONCURRENT_IDEM statuses={[s for s, _, _ in results]} ids={ids} replays={replays}")
    assert all(s < 300 for s, _, _ in results)
    assert len(ids) == 1, ids
    assert replays == 9, replays
    conc_wf = ids.pop()

    # Same key, different body -> 409; same body -> replay original
    s, _, b = create(COORDS[1], "different-body", idem="mvp4-concurrent")
    assert s == 409, f"digest mismatch: {s} {b}"
    s, hd, wf = create(COORDS[1], "concurrent", idem="mvp4-concurrent")
    assert s < 300 and wf == conc_wf and hd.get("X-Idempotent-Replay") == "true"
    print("IDEM digest-mismatch=409 replay=same-id")

    wait_search_hits(21)
    s, hd, b = search()
    assert s == 200 and "X-Partial" not in hd
    page = json.loads(b)
    groups_seen = {r.get("conductorGroup") for r in page["results"]}
    print(f"SEARCH totalHits={page['totalHits']} groups={groups_seen}")
    assert groups_seen == {"group-a", "group-b"}

    state = {
        "created": created,
        "a_wf": next(c["wf"] for c in created if c["group"] == "group-a"),
        "b_wf": next(c["wf"] for c in created if c["group"] == "group-b"),
        "coord2_wf": next(c["wf"] for c in created if c["via"] == 1),
    }
    save_state(state)
    print("PHASE1_OK")


def phase2():
    state = load_state()
    for i in range(6):
        s, hd, wf = create(COORDS[0], f"p2-{i}", idem=f"mvp4-p2-{i}")
        assert s < 300 and wf, f"create with replica2 down: {s}"
    s, _, b = api("GET", COORDS[0], f"/api/workflow/{state['coord2_wf']}")
    assert s == 200, f"sticky for replica2-created wf via replica1: {s}"
    print("COORD_REPLICA_DOWN creates=6/6 sticky ok")
    print("PHASE2_OK")


def create_on_group_a(message, idem):
    """Force a group-a create by draining b for one request."""
    set_state("group-b", "draining")
    try:
        s, hd, wf = create(COORDS[0], message, idem=idem)
        assert s < 300 and hd.get("X-Conductor-Group") == "group-a", (s, hd, wf)
        return wf
    finally:
        set_state("group-b", "active")


def phase3a():
    marks = {w: mark(f"worker-{w}.log") for w in ("w-a1", "w-a2", "w-b1")}
    wf = create_on_group_a("dual-wake", "mvp4-dual-wake")
    dt = wait_completed(wf, timeout=30)
    time.sleep(1)
    wakes = {w: count(f"worker-{w}.log", "wakeup group=", m) for w, m in marks.items()}
    print(f"DUAL_WAKE completed_in={dt:.2f}s wakes={wakes} bound KxReplicas=6")
    assert wakes["w-a1"] >= 1, "worker on notify-1 not woken"
    assert wakes["w-a2"] >= 1, "worker on notify-2 not woken"
    assert wakes["w-a1"] + wakes["w-a2"] <= 6
    assert wakes["w-b1"] == 0
    state = load_state()
    state["w_a2_mark"] = mark("worker-w-a2.log")
    save_state(state)
    print("PHASE3A_OK")


def phase3b():
    # Shell killed notify-2; w-a2 must reconnect to notify-1.
    deadline = time.time() + 40
    while time.time() < deadline:
        if any("subscribed notify=127.0.0.1:18191" in l
               for l in loglines("worker-w-a2.log")):
            break
        time.sleep(1)
    else:
        raise AssertionError("w-a2 did not reconnect to notify-1")
    print("w-a2 reconnected to notify-1 (18191)")
    m = mark("worker-w-a2.log")
    wf = create_on_group_a("reconnect-wake", "mvp4-reconnect-wake")
    dt = wait_completed(wf, timeout=30)
    time.sleep(1)
    wakes = count("worker-w-a2.log", "wakeup group=", m)
    print(f"RECONNECT_WAKE completed_in={dt:.2f}s w-a2 wakes={wakes}")
    assert wakes >= 1
    print("PHASE3B_OK")


def phase4():
    state = load_state()
    set_state("group-b", "draining")
    groups = []
    for i in range(6):
        s, hd, wf = create(COORDS[i % 2], f"drain-{i}", idem=f"mvp4-drain-{i}")
        assert s < 300, f"drain create {s}"
        groups.append(hd.get("X-Conductor-Group"))
    print(f"DRAIN creates went to {groups}")
    assert groups == ["group-a"] * 6
    s, hd, b = api("GET", COORDS[1], f"/api/workflow/{state['b_wf']}")
    assert s == 200 and hd.get("X-Conductor-Group") == "group-b", f"draining sticky {s}"
    s, hd, b = search()
    assert s == 200 and "X-Partial" not in hd
    assert "group-b" in {r.get("conductorGroup") for r in json.loads(b)["results"]}
    s, hd, b = api("GET", COORDS[0], "/api/metadata/workflow")
    assert s == 200 and "X-Partial" not in hd, f"draining metadata list {s} {hd}"
    print("DRAIN sticky/search/metadata normal")

    set_state("group-b", "disabled")
    s, _, b = api("GET", COORDS[0], f"/api/workflow/{state['b_wf']}")
    assert s == 410, f"disabled sticky: {s} {b}"
    s, hd, b = search()
    assert s == 200 and hd.get("X-Partial") == "true" and "group-b" in hd.get("X-Failed-Groups", "")
    assert "group-b" not in {r.get("conductorGroup") for r in json.loads(b)["results"]}
    print(f"DISABLED sticky=410 search partial failed={hd.get('X-Failed-Groups')}")

    set_state("group-b", "active")
    groups = set()
    for i in range(8):
        s, hd, wf = create(COORDS[i % 2], f"undrain-{i}", idem=f"mvp4-undrain-{i}")
        assert s < 300
        groups.add(hd.get("X-Conductor-Group"))
    print(f"UNDRAIN groups receiving again: {groups}")
    assert groups == {"group-a", "group-b"}
    print("PHASE4_OK")


def creator():
    """Background creates during expansion; LB-style failover."""
    stop = os.path.join(WORK, "creator-stop")
    ok = fail = 0
    groups = {}
    n = 0
    while not os.path.exists(stop):
        n += 1
        s, hd, wf = create(COORDS[n % 2], f"creator-{n}",
                           idem=f"mvp4-creator-{int(time.time())}-{n}")
        if s == 0:  # replica restarting: fail over like an LB retry
            s, hd, wf = create(COORDS[1 - n % 2], f"creator-{n}",
                               idem=f"mvp4-creator-{int(time.time())}-{n}-retry")
        if s < 300 and wf:
            ok += 1
            g = hd.get("X-Conductor-Group")
            groups[g] = groups.get(g, 0) + 1
        else:
            fail += 1
            print(f"creator failure n={n} status={s}", flush=True)
        time.sleep(0.4)
    result = {"ok": ok, "fail": fail, "groups": groups}
    with open(os.path.join(WORK, "creator-result.json"), "w") as f:
        json.dump(result, f)
    print("CREATOR", result)


def phase5():
    # Metadata replay: read merged definitions, register back through
    # the Coordinator so group-c (draining) receives them.
    s, _, b = api("GET", COORDS[0], "/api/metadata/taskdefs")
    assert s == 200, f"taskdefs list {s}"
    taskdefs = [t for t in json.loads(b) if t["name"] == TASK]
    s, _, b = api("GET", COORDS[0], "/api/metadata/workflow")
    assert s == 200, f"workflow list {s} {b[:200]}"
    wfdefs = [d for d in json.loads(b) if d["name"] == WF]
    assert taskdefs and wfdefs
    def strip_ts(items):
        return [{k: v for k, v in d.items() if k not in ("createTime", "updateTime")}
                for d in items]
    s, hd, b = api("POST", COORDS[0], "/api/metadata/taskdefs", strip_ts(taskdefs))
    assert s < 300, f"replay taskdefs {s} {b}"
    # POST workflow def is create-only in Conductor (500 if the
    # version exists), so expansion replay registers it directly on
    # the new group; PUT through the Coordinator then proves the
    # update-sync path across all three groups.
    for d in strip_ts(wfdefs):
        s, _, b = call("POST", GROUPS["group-c"] + "/api/metadata/workflow", d)
        assert s < 300, f"replay workflowdef to group-c {s} {b}"
    s, hd, b = api("PUT", COORDS[0], "/api/metadata/workflow", strip_ts(wfdefs))
    assert s < 300, f"PUT workflowdef sync {s} {b}"
    print("METADATA_REPLAY to group-c done (+ PUT sync via coordinator)")
    s, _, b = call("GET", GROUPS["group-c"] + "/api/metadata/workflow")
    assert s == 200 and WF in b, f"group-c metadata {s} {b[:200]}"
    s, hd, b = api("GET", COORDS[1], "/api/metadata/workflow")
    assert s == 200, f"metadata list after replay (drift=409): {s} {b[:300]}"
    assert "X-Partial" not in hd
    print("METADATA three groups consistent, no 409, no partial")

    # group-c still draining: receives no creates
    groups = []
    for i in range(4):
        s, hd, wf = create(COORDS[i % 2], f"prec-{i}", idem=f"mvp4-prec-{i}")
        assert s < 300
        groups.append(hd.get("X-Conductor-Group"))
    assert "group-c" not in groups, groups
    print(f"EXPANSION draining group-c receives none: {groups}")

    set_state("group-c", "active")
    counts, c_wf = {}, None
    for i in range(30):
        s, hd, wf = create(COORDS[i % 2], f"p5-{i}", idem=f"mvp4-p5-{i}")
        assert s < 300, f"p5 create {i}: {s}"
        g = hd.get("X-Conductor-Group")
        counts[g] = counts.get(g, 0) + 1
        if g == "group-c" and c_wf is None:
            c_wf = (wf, i % 2)
    print(f"EXPANSION 30 creates distribution={counts}")
    assert all(counts.get(g, 0) >= 7 for g in ("group-a", "group-b", "group-c")), counts
    assert c_wf
    s, hd, b = api("GET", COORDS[1 - c_wf[1]], f"/api/workflow/{c_wf[0]}")
    assert s == 200 and hd.get("X-Conductor-Group") == "group-c"
    dt = wait_completed(c_wf[0], timeout=40)
    wakes_c = count("worker-w-c1.log", "wakeup group=group-c")
    print(f"group-c workflow completed_in={dt:.2f}s w-c1 wakes={wakes_c}")
    assert wakes_c >= 1
    print("PHASE5_OK")


# --- phase 7: unknown outcome against a labelled fake upstream ------

FAKE_COUNTS = {}
FAKE_LOCK = threading.Lock()


class FakeUpstream(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"healthy":true}')

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        self.rfile.read(length)
        name = self.path.rsplit("/", 1)[-1]
        with FAKE_LOCK:
            FAKE_COUNTS[name] = FAKE_COUNTS.get(name, 0) + 1
            n = FAKE_COUNTS[name]
        if name == "hang_wf":
            time.sleep(6)  # coordinator create timeout is 2s
            body = b"fake-hang-id"
        elif name == "bad_wf" and n == 1:
            self.send_response(400)
            self.end_headers()
            self.wfile.write(b"bad request (fake)")
            return
        else:
            body = f"fake-{name}-id".encode()
        try:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass


def spawn_coordinator(config, name):
    cfg_path = os.path.join(WORK, name)
    with open(cfg_path, "w") as f:
        json.dump(config, f)
    log = open(os.path.join(LOGDIR, name + ".log"), "w")
    env = {k: v for k, v in os.environ.items()
           if k.lower() not in ("http_proxy", "https_proxy")}
    proc = subprocess.Popen([os.environ["MVP4_COORD_BIN"], "-config", cfg_path],
                            stdout=log, stderr=subprocess.STDOUT, env=env)
    base = "http://" + config["listen"]
    for _ in range(50):
        s, _, _ = call("GET", base + "/health", timeout=2)
        if s in (200, 503):
            return proc, base
        time.sleep(0.3)
    raise AssertionError(f"spawned coordinator {name} did not start")


def base_config(listen, groups):
    return {
        "listen": listen, "storeType": "mariadb",
        "mariadbDSN": os.environ["MVP4_MARIA_DSN"],
        "apiKeys": [API_KEY], "adminAPIKeys": [ADMIN_KEY],
        "groups": groups,
    }


def phase7():
    fake = ThreadingHTTPServer(("127.0.0.1", 18186), FakeUpstream)
    threading.Thread(target=fake.serve_forever, daemon=True).start()
    cfg = base_config("127.0.0.1:18184",
                      [{"name": "group-a", "baseURL": "http://127.0.0.1:18186"}])
    cfg["createTimeoutMs"] = 2000
    proc, base = spawn_coordinator(cfg, "coord-fake.json")
    try:
        print("FAKE_UPSTREAM labelled: hang_wf sleeps 6s, coord timeout 2s")
        s, hd, b = api("POST", base, "/api/workflow/hang_wf", {"message": "hang"},
                       headers={"Idempotency-Key": "mvp4-unknown-1"})
        print(f"UNKNOWN first: status={s} state={hd.get('X-Idempotency-State')} body={b.strip()[:160]}")
        assert s == 502 and hd.get("X-Idempotency-State") == "unknown"
        s, hd, b = api("POST", base, "/api/workflow/hang_wf", {"message": "hang"},
                       headers={"Idempotency-Key": "mvp4-unknown-1"})
        print(f"UNKNOWN resend: status={s} fake_hang_requests={FAKE_COUNTS.get('hang_wf')}")
        assert s == 409 and FAKE_COUNTS.get("hang_wf") == 1, "quarantined key must not re-forward"
        s, _, _ = api("POST", base, "/api/workflow/hang_wf", {"message": "other"},
                      headers={"Idempotency-Key": "mvp4-unknown-1"})
        assert s == 409 and FAKE_COUNTS.get("hang_wf") == 1

        # Definite rejection (400) is not quarantined: key may retry.
        s, _, _ = api("POST", base, "/api/workflow/bad_wf", {"message": "bad"},
                      headers={"Idempotency-Key": "mvp4-bad-1"})
        assert s == 400, s
        s, hd, b = api("POST", base, "/api/workflow/bad_wf", {"message": "bad"},
                       headers={"Idempotency-Key": "mvp4-bad-1"})
        print(f"REJECTED retry: status={s} id={b.strip()} fake_bad_requests={FAKE_COUNTS.get('bad_wf')}")
        assert s == 200 and FAKE_COUNTS.get("bad_wf") == 2
    finally:
        proc.terminate()
        fake.shutdown()
    print("PHASE7_OK")


def phase8():
    cfg = base_config("127.0.0.1:18185",
                      [{"name": n, "baseURL": u} for n, u in GROUPS.items()])
    cfg.update({"routeTTLSeconds": 1, "idemTTLSeconds": 1, "cleanupIntervalSec": -1})
    proc, base = spawn_coordinator(cfg, "coord-ttl.json")
    try:
        s, hd, wf1 = api("POST", base, f"/api/workflow/{WF}", {"message": "ttl"},
                         headers={"Idempotency-Key": "mvp4-ttl-1"})
        wf1 = wf1.strip().strip('"')
        assert s < 300 and wf1, (s, wf1)
        group = hd.get("X-Conductor-Group")
        print(f"TTL created wf={wf1} group={group}, waiting for expiry")
        time.sleep(2.5)
        s, _, b = api("POST", base, "/admin/cleanup", {}, key=ADMIN_KEY)
        assert s == 200, (s, b)
        deleted = json.loads(b)
        print(f"TTL cleanup deleted={deleted}")
        assert deleted["routesDeleted"] >= 1 and deleted["idemDeleted"] >= 1
        # Route gone: GET must fan out and backfill.
        s, hd, b = api("GET", base, f"/api/workflow/{wf1}")
        assert s == 200 and hd.get("X-Conductor-Group") == group, (s, hd)
        print("TTL route backfilled via fan-out after cleanup")
        # Key expired+cleaned: reusable, creates a new workflow.
        s, hd, wf2 = api("POST", base, f"/api/workflow/{WF}", {"message": "ttl"},
                         headers={"Idempotency-Key": "mvp4-ttl-1"})
        wf2 = wf2.strip().strip('"')
        assert s < 300 and wf2 and wf2 != wf1, (s, wf1, wf2)
        print(f"TTL key reused: new wf={wf2}")
    finally:
        proc.terminate()
    print("PHASE8_OK")


def phase6a():
    state = load_state()
    s, hd, b = search(size=100)
    assert s == 200 and hd.get("X-Partial") == "true", (s, hd)
    assert "group-b" in hd.get("X-Failed-Groups", "")
    assert "group-b" not in {r.get("conductorGroup") for r in json.loads(b)["results"]}
    print(f"FAULT search partial failed={hd.get('X-Failed-Groups')}")
    s, _, _ = api("GET", COORDS[0], f"/api/workflow/{state['b_wf']}")
    assert s == 502, f"sticky to down group: {s} (must not be 404)"
    groups = set()
    for i in range(4):
        s, hd, wf = create(COORDS[i % 2], f"fault-{i}", idem=f"mvp4-fault-{i}")
        assert s < 300
        groups.add(hd.get("X-Conductor-Group"))
    assert "group-b" not in groups
    print(f"FAULT creates avoid group-b: {groups}, sticky=502")
    print("PHASE6A_OK")


def phase6b():
    s, _, b = search()
    assert s == 502, f"all-down search: {s} {b[:200]}"
    s, _, b = api("GET", COORDS[0], "/api/metadata/workflow")
    assert s == 502, f"all-down metadata: {s}"
    s, _, b = create(COORDS[0], "all-down", idem="mvp4-all-down")
    assert s == 503, f"all-down create: {s} {b}"
    print("ALL_DOWN search=502 metadata=502 create=503")
    print("PHASE6B_OK")


def phase6c():
    state = load_state()
    # Health OK does not mean search is ready (ES reconnect after
    # restart); poll until the fan-out fully recovers.
    deadline = time.time() + 120
    attempts = 0
    while True:
        attempts += 1
        s, hd, b = search(size=10)
        if s == 200 and "X-Partial" not in hd:
            break
        assert time.time() < deadline, f"search not recovered: {s} {hd} {b[:200]}"
        time.sleep(3)
    print(f"search recovered after {attempts} attempt(s)")
    s, hd, wf = create(COORDS[0], "recovery", idem="mvp4-recovery")
    assert s < 300 and wf
    s, _, _ = api("GET", COORDS[1], f"/api/workflow/{state['a_wf']}")
    assert s == 200, f"sticky after recovery: {s}"
    print(f"RECOVERY search=200 create group={hd.get('X-Conductor-Group')} sticky=200")
    print("PHASE6C_OK")


if __name__ == "__main__":
    phase = sys.argv[1]
    {"phase1": phase1, "phase2": phase2, "phase3a": phase3a, "phase3b": phase3b,
     "phase4": phase4, "creator": creator, "phase5": phase5, "phase6a": phase6a,
     "phase6b": phase6b, "phase6c": phase6c, "phase7": phase7,
     "phase8": phase8}[phase]()
