#!/usr/bin/env python3
"""MVP-2 real test client: cross-group fan-out merge via the Coordinator.

Phase 1 (both groups up): metadata via Coordinator, create 20 workflows
(10 per group by round-robin), complete tasks, then verify merged search
pagination/filter, metadata list de-duplication, and 400 guards.
Phase 2 (Coordinator restarted with an empty mapping): unknown-id GET
must fan out, backfill the mapping, then go sticky; metadata drift on
one group must surface as 409.
Phase 3 (group-b stopped by the shell script): search and metadata
lists return partial results from group-a with X-Partial headers.
"""
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

COORD = "http://127.0.0.1:18080"
GROUPS = {"group-a": "http://127.0.0.1:8081", "group-b": "http://127.0.0.1:8082"}
WORK = os.environ.get("MVP2_WORK", ".local/mvp2")
CREATED_FILE = os.path.join(WORK, "created.json")
STATE_FILE = os.path.join(WORK, "coordinator-state.json")
WF = "mvp2_echo_workflow"
TASK = "mvp2_echo_task"


def call(method, url, body=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data:
        req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status, dict(resp.headers), resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read().decode()
    except urllib.error.URLError:
        return 0, {}, ""


def workflow_def(description="mvp2 echo"):
    return {
        "name": WF, "version": 1, "description": description,
        "schemaVersion": 2,
        "tasks": [{"name": TASK, "taskReferenceName": "echo_ref",
                   "type": "SIMPLE",
                   "inputParameters": {"message": "${workflow.input.message}"}}],
        "inputParameters": ["message"],
        "outputParameters": {"result": "${echo_ref.output.result}"},
        "ownerEmail": "mvp2@example.com"}


def complete_all_tasks():
    done = 0
    for name, base in GROUPS.items():
        while True:
            status, _, body = call(
                "GET", f"{base}/api/tasks/poll/{TASK}?workerid=mvp2-{name}")
            if status != 200 or not body.strip():
                break
            task = json.loads(body)
            status, _, _ = call("POST", f"{base}/api/tasks", {
                "workflowInstanceId": task["workflowInstanceId"],
                "taskId": task["taskId"],
                "status": "COMPLETED",
                "outputData": {"result": "done-by-" + name},
            })
            assert status < 300, f"complete task on {name}: {status}"
            done += 1
    return done


def search(params):
    qs = urllib.parse.urlencode(params)
    return call("GET", f"{COORD}/api/workflow/search?{qs}")


def wait_indexed(expected):
    query = f"workflowType = '{WF}'"
    deadline = time.time() + 120
    last = None
    while time.time() < deadline:
        status, _, body = search({"start": 0, "size": 1, "query": query})
        if status == 200:
            last = json.loads(body)["totalHits"]
            if last >= expected:
                print(f"search indexed: totalHits={last}")
                return
        time.sleep(3)
    raise AssertionError(f"search totalHits stuck at {last}, want {expected}")


def phase1():
    status, _, body = call("GET", f"{COORD}/health")
    print("coordinator health:", status, body.strip())
    assert status == 200

    status, _, body = call("POST", f"{COORD}/api/metadata/taskdefs", [{
        "name": TASK, "retryCount": 0, "timeoutSeconds": 3600,
        "responseTimeoutSeconds": 60, "inputKeys": ["message"],
        "outputKeys": ["result"], "timeoutPolicy": "TIME_OUT_WF",
        "retryLogic": "FIXED", "retryDelaySeconds": 5,
        "ownerEmail": "mvp2@example.com"}])
    assert status < 300, f"taskdefs: {status} {body}"
    status, _, body = call("POST", f"{COORD}/api/metadata/workflow",
                           workflow_def())
    assert status < 300, f"workflow def: {status} {body}"
    print("metadata synced to all groups via coordinator")

    created = []
    for i in range(20):
        status, headers, body = call(
            "POST", f"{COORD}/api/workflow/{WF}",
            {"message": f"mvp2-{i}"}, {"Idempotency-Key": f"mvp2-{i}"})
        assert status < 300, f"create {i}: {status} {body}"
        created.append({"workflowId": body.strip().strip('"'),
                        "group": headers.get("X-Conductor-Group")})
    counts = {}
    for item in created:
        counts[item["group"]] = counts.get(item["group"], 0) + 1
    print("distribution:", counts)
    assert counts == {"group-a": 10, "group-b": 10}, counts
    with open(CREATED_FILE, "w") as f:
        json.dump(created, f)

    done = complete_all_tasks()
    print("tasks completed by group workers:", done)
    assert done == 20, done

    wait_indexed(20)
    for name, base in GROUPS.items():
        qs = urllib.parse.urlencode(
            {"start": 0, "size": 1, "query": f"workflowType = '{WF}'"})
        status, _, body = call("GET", f"{base}/api/workflow/search?{qs}")
        print(f"direct search {name}: status={status} body={body[:300]}")
    status, _, body = call("GET", "http://127.0.0.1:19200/_cat/indices?format=json")
    print("es indices:", status, body[:1000])

    # Merged pagination: 4 pages of 5 must union to all 20, globally
    # sorted startTime DESC with workflowId tie-breaker, group labelled.
    by_id = {c["workflowId"]: c["group"] for c in created}
    seen = []
    for page in range(4):
        status, headers, body = search({
            "start": page * 5, "size": 5, "sort": "startTime:DESC",
            "query": f"workflowType = '{WF}'"})
        assert status == 200, f"search page {page}: {status} {body}"
        assert "X-Partial" not in headers, headers
        data = json.loads(body)
        assert data["totalHits"] == 20, data["totalHits"]
        assert len(data["results"]) == 5, len(data["results"])
        seen += data["results"]
        print(f"page {page}: " + ", ".join(
            f"{r['conductorGroup']}:{r['workflowId'][:8]}@{r['startTime']}"
            for r in data["results"]))
    ids = [r["workflowId"] for r in seen]
    assert len(set(ids)) == 20, "duplicate/missing across pages"
    assert set(ids) == set(by_id), "search union != created set"
    for r in seen:
        assert r["conductorGroup"] == by_id[r["workflowId"]], r
    # startTime is an ISO-8601 string; check DESC order with workflowId
    # ascending as tie-breaker.
    for a, b in zip(seen, seen[1:]):
        assert a["startTime"] > b["startTime"] or (
            a["startTime"] == b["startTime"]
            and a["workflowId"] < b["workflowId"]), (a, b)
    print("search pagination: union=20 unique, global order OK, "
          "conductorGroup matches creation group")

    # Filtered query: totalHits is the sum across groups.
    status, _, body = search({
        "start": 0, "size": 5,
        "query": f"workflowType = '{WF}' AND status = 'COMPLETED'"})
    assert status == 200, f"filtered search: {status} {body}"
    data = json.loads(body)
    assert data["totalHits"] == 20, data["totalHits"]
    assert all(r["status"] == "COMPLETED" for r in data["results"])
    print("filtered search: totalHits=20 (sum of both groups)")

    # Metadata lists: identical definitions de-duplicate to one copy.
    status, _, body = call("GET", f"{COORD}/api/metadata/workflow")
    assert status == 200, f"metadata workflow list: {status} {body}"
    defs = [d for d in json.loads(body) if d["name"] == WF]
    assert len(defs) == 1 and defs[0]["version"] == 1, defs
    status, _, body = call("GET", f"{COORD}/api/metadata/taskdefs")
    assert status == 200, f"metadata taskdefs list: {status} {body}"
    defs = [d for d in json.loads(body) if d["name"] == TASK]
    assert len(defs) == 1, defs
    print("metadata lists: de-duplicated to one copy each")

    # Guards: deep pagination and non-whitelisted sort are 400.
    for params in ({"start": 995, "size": 6},
                   {"sort": "workflowId:DESC"},
                   {"sort": "startTime:UP"}):
        status, _, body = search(params)
        assert status == 400, f"{params}: {status} {body}"
    print("guards: start+size>1000 and bad sort -> 400")
    print(json.dumps({"phase1": "PASS", "distribution": counts}))


def phase2():
    with open(CREATED_FILE) as f:
        created = json.load(f)
    target = created[0]
    # Coordinator was restarted with an empty mapping by the shell script.
    status, headers, body = call(
        "GET", f"{COORD}/api/workflow/{target['workflowId']}")
    assert status == 200, f"unknown-id lookup: {status} {body}"
    assert headers.get("X-Conductor-Group") == target["group"], headers
    assert json.loads(body)["status"] == "COMPLETED"
    with open(STATE_FILE) as f:
        state = json.load(f)
    assert state["workflows"][target["workflowId"]] == target["group"], state
    print(f"unknown-id lookup: fan-out found {target['workflowId']} on "
          f"{target['group']}, mapping backfilled")

    status, headers, _ = call(
        "GET", f"{COORD}/api/workflow/{target['workflowId']}")
    assert status == 200 and headers.get("X-Conductor-Group") == target["group"]
    status, _, _ = call("GET", f"{COORD}/api/workflow/00000000-0000-0000-0000-000000000000")
    assert status == 404, status
    print("second query sticky OK; nonexistent id -> 404")

    # Drift: change the definition on group-b only, list must 409.
    status, _, body = call("PUT", f"{GROUPS['group-b']}/api/metadata/workflow",
                           [workflow_def(description="drifted on group-b")])
    assert status < 300, f"drift setup: {status} {body}"
    status, _, body = call("GET", f"{COORD}/api/metadata/workflow")
    assert status == 409, f"drift list: {status} {body}"
    assert "group-a" in body and "group-b" in body, body
    print("metadata drift -> 409:", body.strip()[:200])
    print(json.dumps({"phase2": "PASS"}))


def phase3():
    # group-b is stopped: search returns group-a only, marked partial.
    status, headers, body = search({
        "start": 0, "size": 5, "sort": "startTime:DESC",
        "query": f"workflowType = '{WF}'"})
    assert status == 200, f"partial search: {status} {body}"
    assert headers.get("X-Partial") == "true", headers
    assert headers.get("X-Failed-Groups") == "group-b", headers
    data = json.loads(body)
    assert data["totalHits"] == 10, data["totalHits"]
    assert all(r["conductorGroup"] == "group-a" for r in data["results"])
    print(f"partial search: totalHits={data['totalHits']} (group-a only), "
          "X-Partial=true X-Failed-Groups=group-b")

    for path in ("/api/metadata/workflow", "/api/metadata/taskdefs"):
        status, headers, body = call("GET", COORD + path)
        assert status == 200, f"partial {path}: {status} {body}"
        assert headers.get("X-Partial") == "true", headers
        assert headers.get("X-Failed-Groups") == "group-b", headers
    print("partial metadata lists: 200 from group-a with partial headers")
    print(json.dumps({"phase3": "PASS"}))


if __name__ == "__main__":
    {"phase1": phase1, "phase2": phase2, "phase3": phase3}[sys.argv[1]]()
