#!/usr/bin/env python3
"""Composite (綜合) real-test driver.

Topology (shell starts infra): 2 Conductor groups (3.21.22 jar),
1 Coordinator (MariaDB store), 1 Notify, Redis. This driver starts
6 worker instances itself so it can kill/restart them mid-scenario:
alpha x2, beta/gamma/delta/epsilon x1. Each worker subscribes to
wakeups for BOTH groups and polls both groups.

Workflows:
  comp_linear_workflow: alpha -> beta -> gamma
  comp_fork_workflow:   alpha -> fork(beta,gamma) -> join -> delta -> epsilon
"""
import concurrent.futures
import json
import os
import re
import signal
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

COORD = "http://127.0.0.1:18280"
API_KEY = "comp-api-key-dev"
ADMIN_KEY = "comp-admin-key-dev"
TOKEN = "comp-notify-token-dev"
WORK = os.environ["COMP_WORK"]
LOGDIR = os.environ["COMP_LOGDIR"]
WORKER_BIN = os.environ["COMP_WORKER_BIN"]
NOTIFY_BIN = os.environ["COMP_NOTIFY_BIN"]
NOTIFY_CONFIG = os.environ["COMP_NOTIFY_CONFIG"]
NOTIFY_PID = int(os.environ["COMP_NOTIFY_PID"])
RESULTS = {"scenarios": [], "metrics": {}, "created": {}}
TYPES = ["comp_alpha", "comp_beta", "comp_gamma", "comp_delta", "comp_epsilon"]
WORKERS = [("alpha-1", "comp_alpha"), ("alpha-2", "comp_alpha"),
           ("beta-1", "comp_beta"), ("gamma-1", "comp_gamma"),
           ("delta-1", "comp_delta"), ("epsilon-1", "comp_epsilon")]
procs = {}


def save():
    with open(os.path.join(WORK, "results.json"), "w") as f:
        json.dump(RESULTS, f, ensure_ascii=False, indent=1)


def scenario(name, evidence):
    RESULTS["scenarios"].append({"name": name, "pass": True, "evidence": evidence})
    print(f"PASS {name}: {evidence}", flush=True)
    save()


def call(method, url, body=None, headers=None, timeout=30):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data:
        req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, dict(r.headers), r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read().decode()
    except Exception as e:
        return 0, {}, str(e)


def api(method, path, body=None, key=API_KEY, headers=None):
    h = dict(headers or {})
    if key:
        h["X-API-Key"] = key
    return call(method, COORD + path, body, h)


def body(value, alpha=0, beta=0, gamma=0, fail_beta=False, alpha_first_only=False):
    return {"value": value, "alphaSleepMs": alpha, "betaSleepMs": beta,
            "gammaSleepMs": gamma, "failBeta": fail_beta,
            "alphaSleepFirstOnly": alpha_first_only}


def create(wf_name, b, idem=None):
    h = {"Idempotency-Key": idem} if idem else None
    s, hd, text = api("POST", f"/api/workflow/{wf_name}", b, headers=h)
    wf = text.strip().strip('"')
    assert s < 300 and wf, f"create {wf_name}: {s} {text[:200]}"
    RESULTS["created"][wf] = hd.get("X-Conductor-Group")
    return wf, hd.get("X-Conductor-Group"), hd


def detail(wf):
    s, hd, b = api("GET", f"/api/workflow/{wf}")
    assert s == 200, f"get {wf}: {s} {b[:200]}"
    return json.loads(b), hd.get("X-Conductor-Group")


def wait_completed(wf, timeout=120):
    t0 = time.time()
    while time.time() - t0 < timeout:
        d, _ = detail(wf)
        if d["status"] == "COMPLETED":
            return d, time.time() - t0
        assert d["status"] not in ("FAILED", "TERMINATED"), f"{wf} {d['status']}"
        time.sleep(0.3)
    raise AssertionError(f"{wf} not COMPLETED in {timeout}s")


def tasks_by_ref(d):
    return {t["referenceTaskName"]: t for t in d.get("tasks", [])}


def logtext(name):
    p = os.path.join(LOGDIR, name)
    return open(p, errors="replace").read() if os.path.exists(p) else ""


def executed():
    """All worker 'executed' lines: list of dicts."""
    out = []
    pat = re.compile(r"worker=(\S+) executed group=(\S+) type=(\S+) task=(\S+) "
                     r"workflow=(\S+) status=(\S+) retryCount=(\d+)")
    for wid, _ in WORKERS:
        for line in logtext(f"worker-{wid}.log").splitlines():
            m = pat.search(line)
            if m:
                out.append({"worker": m[1], "group": m[2], "type": m[3],
                            "task": m[4], "workflow": m[5], "status": m[6],
                            "retry": int(m[7])})
    return out


def start_worker(wid, task_type):
    cfg = {"workerId": wid,
           "groups": [{"groupId": "group-a", "conductorURL": "http://127.0.0.1:8281"},
                      {"groupId": "group-b", "conductorURL": "http://127.0.0.1:8282"}],
           "notifyAddrs": ["127.0.0.1:18291"], "token": TOKEN,
           "taskTypes": [task_type], "domain": "", "fallbackPollSec": 8}
    path = os.path.join(WORK, f"worker-{wid}.json")
    with open(path, "w") as f:
        json.dump(cfg, f)
    log = open(os.path.join(LOGDIR, f"worker-{wid}.log"), "a")
    env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()}
    procs[wid] = subprocess.Popen([WORKER_BIN, "-config", path],
                                  stdout=log, stderr=subprocess.STDOUT, env=env)


def register():
    defs = []
    for t in TYPES:
        defs.append({
            "name": t, "retryCount": 3, "timeoutSeconds": 300,
            "responseTimeoutSeconds": 15 if t == "comp_alpha" else 60,
            "inputKeys": ["value", "sleepMs", "failFirst", "sleepFirstAttemptOnly"],
            "outputKeys": ["result", "worker"], "timeoutPolicy": "TIME_OUT_WF",
            "retryLogic": "FIXED", "retryDelaySeconds": 2,
            "ownerEmail": "comp@example.com"})
    s, _, b = api("POST", "/api/metadata/taskdefs", defs)
    assert s < 300, f"taskdefs {s} {b[:300]}"

    def task(name, ref, value_expr, sleep_expr, extra=None):
        ip = {"value": value_expr, "sleepMs": sleep_expr}
        ip.update(extra or {})
        return {"name": name, "taskReferenceName": ref, "type": "SIMPLE",
                "inputParameters": ip}

    alpha = task("comp_alpha", "alpha_ref", "${workflow.input.value}",
                 "${workflow.input.alphaSleepMs}",
                 {"sleepFirstAttemptOnly": "${workflow.input.alphaSleepFirstOnly}"})
    beta = task("comp_beta", "beta_ref", "${alpha_ref.output.result}",
                "${workflow.input.betaSleepMs}",
                {"failFirst": "${workflow.input.failBeta}"})
    gamma_lin = task("comp_gamma", "gamma_ref", "${beta_ref.output.result}",
                     "${workflow.input.gammaSleepMs}")
    gamma_fork = task("comp_gamma", "gamma_ref", "${alpha_ref.output.result}",
                      "${workflow.input.gammaSleepMs}")
    delta = task("comp_delta", "delta_ref", "${beta_ref.output.result}", 0)
    epsilon = task("comp_epsilon", "epsilon_ref", "${delta_ref.output.result}", 0)
    inputs = ["value", "alphaSleepMs", "betaSleepMs", "gammaSleepMs",
              "failBeta", "alphaSleepFirstOnly"]
    for name, tasks, out in [
            ("comp_linear_workflow", [alpha, beta, gamma_lin],
             {"result": "${gamma_ref.output.result}"}),
            ("comp_fork_workflow",
             [alpha,
              {"name": "fork_ref", "taskReferenceName": "fork_ref",
               "type": "FORK_JOIN", "forkTasks": [[beta], [gamma_fork]]},
              {"name": "join_ref", "taskReferenceName": "join_ref",
               "type": "JOIN", "joinOn": ["beta_ref", "gamma_ref"]},
              delta, epsilon],
             {"result": "${epsilon_ref.output.result}",
              "gammaResult": "${gamma_ref.output.result}"})]:
        s, _, b = api("POST", "/api/metadata/workflow", {
            "name": name, "version": 1, "schemaVersion": 2, "tasks": tasks,
            "inputParameters": inputs, "outputParameters": out,
            "ownerEmail": "comp@example.com"})
        assert s < 300, f"workflowdef {name}: {s} {b[:300]}"
    print("metadata registered: 5 taskdefs + linear + fork workflows", flush=True)


def main():
    notify_pid = NOTIFY_PID
    try:
        register()
        for wid, tt in WORKERS:
            start_worker(wid, tt)
        time.sleep(4)
        subs = sum(logtext(f"worker-{w}.log").count("subscribed notify=")
                   for w, _ in WORKERS)
        assert subs >= 12, f"subscriptions {subs} want 12 (6 workers x 2 groups)"
        print(f"workers up: 6 instances, {subs} group subscriptions", flush=True)

        # 1. Correctness: linear data flow + fork parallelism
        wf, grp, _ = create("comp_linear_workflow",
                            body("seed", alpha=200, beta=200, gamma=200))
        d, dt = wait_completed(wf, 60)
        want = "seed>comp_alpha>comp_beta>comp_gamma"
        assert d["output"]["result"] == want, d["output"]
        tb = tasks_by_ref(d)
        order = [tb[r]["taskDefName"] for r in ("alpha_ref", "beta_ref", "gamma_ref")]
        assert tb["alpha_ref"]["endTime"] <= tb["beta_ref"]["startTime"] + 50
        assert tb["beta_ref"]["endTime"] <= tb["gamma_ref"]["startTime"] + 50
        scenario("1a 線性 workflow 正確性",
                 f"group={grp} output={d['output']['result']} order={order} "
                 f"完成 {dt:.2f}s")

        wf, grp, _ = create("comp_fork_workflow",
                            body("seed", alpha=200, beta=1000, gamma=3000))
        d, dt = wait_completed(wf, 60)
        tb = tasks_by_ref(d)
        b, g = tb["beta_ref"], tb["gamma_ref"]
        overlap = min(b["endTime"], g["endTime"]) - max(b["startTime"], g["startTime"])
        assert overlap > 500, f"fork branches did not overlap: {overlap}ms"
        assert tb["delta_ref"]["startTime"] >= g["endTime"] - 100, "join did not wait"
        want = "seed>comp_alpha>comp_beta>comp_delta>comp_epsilon"
        assert d["output"]["result"] == want, d["output"]
        assert d["output"]["gammaResult"] == "seed>comp_alpha>comp_gamma"
        timeline = {r: [tb[r]["startTime"], tb[r]["endTime"]]
                    for r in ("alpha_ref", "beta_ref", "gamma_ref",
                              "delta_ref", "epsilon_ref")}
        RESULTS["metrics"]["fork_timeline_ms"] = timeline
        RESULTS["metrics"]["fork_overlap_ms"] = overlap
        scenario("1b Fork workflow 平行與 join",
                 f"group={grp} beta/gamma 重疊 {overlap}ms（beta 睡1s gamma 睡3s，"
                 f"總時長 {dt:.2f}s≈慢分支而非相加）delta 在 gamma 完成後啟動，"
                 f"output={d['output']['result']}")

        # 2. Concurrency: 20 workflows, exactly-once, 10/10, alpha split
        def one(i):
            name = "comp_linear_workflow" if i % 2 == 0 else "comp_fork_workflow"
            return create(name, body(f"c{i}", alpha=300, beta=200, gamma=200))
        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
            created = list(ex.map(one, range(20)))
        dist = {}
        for _, grp, _ in created:
            dist[grp] = dist.get(grp, 0) + 1
        t0 = time.time()
        details = [wait_completed(wf, 120)[0] for wf, _, _ in created]
        total_dt = time.time() - t0
        assert dist == {"group-a": 10, "group-b": 10}, dist
        want_tasks = {}
        for d in details:
            for t in d["tasks"]:
                if t.get("taskDefName") in TYPES:
                    want_tasks[t["taskId"]] = d["workflowId"]
        done = [e for e in executed()
                if e["task"] in want_tasks and e["status"] == "COMPLETED"]
        per_task = {}
        for e in done:
            per_task[e["task"]] = per_task.get(e["task"], 0) + 1
        assert len(per_task) == len(want_tasks), (len(per_task), len(want_tasks))
        assert all(v == 1 for v in per_task.values()), "duplicate execution"
        alpha_by = {}
        for e in done:
            if e["type"] == "comp_alpha":
                alpha_by[e["worker"]] = alpha_by.get(e["worker"], 0) + 1
        assert set(alpha_by) == {"alpha-1", "alpha-2"}, alpha_by
        RESULTS["metrics"]["concurrency"] = {
            "distribution": dist, "simple_tasks": len(want_tasks),
            "alpha_split": alpha_by, "wall_sec": round(total_dt, 2)}
        scenario("2 併發 20 workflow 不重複執行",
                 f"分組 {dist}，{len(want_tasks)} 個 SIMPLE task 各執行恰好 1 次，"
                 f"alpha 雙 instance 分工 {alpha_by}，全部完成牆鐘 {total_dt:.1f}s")

        # 3. Retry: beta fails first, wake + short re-poll recovers
        wf, grp, _ = create("comp_linear_workflow",
                            body("retry", fail_beta=True))
        d, dt = wait_completed(wf, 60)
        tb = tasks_by_ref(d)
        assert tb["beta_ref"]["retryCount"] >= 1, tb["beta_ref"]
        scenario("3 Retry 喚醒恢復",
                 f"group={grp} beta retryCount={tb['beta_ref']['retryCount']} "
                 f"workflow 完成 {dt:.2f}s output={d['output']['result']}")

        # 7. Idempotency (before destructive scenarios)
        wf1, g1, _ = create("comp_linear_workflow", body("idem"), idem="comp-idem-1")
        wf2, g2, hd = create("comp_linear_workflow", body("idem"), idem="comp-idem-1")
        assert wf1 == wf2 and hd.get("X-Idempotent-Replay") == "true", (wf1, wf2, hd)
        wait_completed(wf1, 60)
        scenario("7 Idempotency 同 key 不重複建單",
                 f"兩次回傳同一 workflowId（group={g1}），第二次 X-Idempotent-Replay=true")

        # 4. Worker killed mid-task: alpha response timeout -> peer takes over
        wf, grp, _ = create("comp_linear_workflow",
                            body("kill", alpha=20000, alpha_first_only=True))
        victim = None
        t0 = time.time()
        while time.time() - t0 < 30 and victim is None:
            for wid in ("alpha-1", "alpha-2"):
                if f"executing" in logtext(f"worker-{wid}.log") and \
                        wf in logtext(f"worker-{wid}.log"):
                    victim = wid
            time.sleep(0.3)
        assert victim, "no alpha instance picked up kill-scenario task"
        procs[victim].kill()
        procs[victim].wait()
        print(f"killed {victim} mid-task (sleeping 20s)", flush=True)
        d, dt = wait_completed(wf, 120)
        tb = tasks_by_ref(d)
        alpha_exec = [e for e in executed()
                      if e["workflow"] == wf and e["type"] == "comp_alpha"
                      and e["status"] == "COMPLETED"]
        assert alpha_exec and alpha_exec[0]["worker"] != victim, alpha_exec
        scenario("4 Worker 陣亡接手",
                 f"{victim} 執行中被 kill，alpha responseTimeout=15s 後由 "
                 f"{alpha_exec[0]['worker']} 接手完成，workflow 總時長 {dt:.1f}s，"
                 f"alpha pollCount={tb['alpha_ref'].get('pollCount')}")
        start_worker(victim, "comp_alpha")  # restore pool
        time.sleep(3)

        # 5. Notify down: fallback poll; restart: wake latency
        os.kill(notify_pid, signal.SIGKILL)
        time.sleep(1)
        wf, grp, _ = create("comp_linear_workflow", body("nonotify"))
        d, dt = wait_completed(wf, 90)
        scenario("5a Notify 故障保底 poll",
                 f"停 Notify 後建單（group={grp}）靠保底 poll（測試設定 8s，"
                 f"生產 30-60s）完成 {dt:.1f}s，零遺失")
        env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()}
        nlog = open(os.path.join(LOGDIR, "notify-restarted.log"), "a")
        nproc = subprocess.Popen([NOTIFY_BIN, "-config", NOTIFY_CONFIG],
                                 stdout=nlog, stderr=subprocess.STDOUT, env=env)
        notify_pid = nproc.pid
        # Wait until every worker has reconnected both group
        # subscriptions (reconnect backoff may take >4s), so the
        # measurement below is wake latency, not reconnect latency.
        def sub_count():
            return sum(logtext(f"worker-{w}.log").count("subscribed notify=")
                       for w, _ in WORKERS)
        before = sub_count()
        deadline = time.time() + 60
        while sub_count() < before + 12 and time.time() < deadline:
            time.sleep(0.5)
        assert sub_count() >= before + 12, f"reconnect subs {sub_count()-before}/12"
        time.sleep(1)  # poll-first drains
        wf, grp, _ = create("comp_linear_workflow", body("wake"))
        d, dt = wait_completed(wf, 60)
        tb = tasks_by_ref(d)
        wake_ms = tb["alpha_ref"]["startTime"] - d["createTime"]
        RESULTS["metrics"]["wake_create_to_alpha_start_ms"] = wake_ms
        scenario("5b Notify 恢復喚醒",
                 f"重啟 Notify 後建單到 alpha 開始 {wake_ms}ms，"
                 f"workflow 完成 {dt:.2f}s")

        # 6. Drain group-b
        s, _, b = api("PUT", "/admin/groups/group-b/state",
                      {"state": "draining"}, key=ADMIN_KEY)
        assert s == 200, f"drain {s} {b}"
        drained = [create("comp_linear_workflow", body(f"drain{i}"))
                   for i in range(4)]
        assert all(g == "group-a" for _, g, _ in drained), drained
        for wf, _, _ in drained:
            wait_completed(wf, 60)
        s, _, b = api("PUT", "/admin/groups/group-b/state",
                      {"state": "active"}, key=ADMIN_KEY)
        assert s == 200, f"undrain {s} {b}"
        scenario("6 Drain group-b",
                 "draining 後 4 個新 workflow 全落 group-a 並完成，之後恢復 active")

        # 8. Cross-group search finds everything with correct group tags
        want = dict(RESULTS["created"])
        deadline = time.time() + 120
        found = {}
        while time.time() < deadline:
            qs = urllib.parse.urlencode({"start": 0, "size": 100,
                                         "sort": "startTime:DESC"})
            s, hd, b = api("GET", f"/api/workflow/search?{qs}")
            assert s == 200, f"search {s} {b[:200]}"
            data = json.loads(b)
            found = {r["workflowId"]: r.get("conductorGroup")
                     for r in data["results"]
                     if r["workflowId"] in want}
            if len(found) == len(want):
                break
            time.sleep(3)
        assert len(found) == len(want), f"search found {len(found)}/{len(want)}"
        mismatch = {k: (found[k], want[k]) for k in want if found[k] != want[k]}
        assert not mismatch, mismatch
        scenario("8 跨組 search",
                 f"search 找到全部 {len(want)} 個 workflow，conductorGroup "
                 f"標示與建單落點全數一致，totalHits={data['totalHits']}")

        RESULTS["pass"] = True
        save()
        print("COMP_PASS=yes", flush=True)
    finally:
        for p in procs.values():
            try:
                p.kill()
            except Exception:
                pass
        try:
            os.kill(notify_pid, signal.SIGKILL)
        except Exception:
            pass
        save()


if __name__ == "__main__":
    main()
