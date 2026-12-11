#!/usr/bin/env python3
"""MVP-1 real test client: drives the Coordinator and per-group workers.

Phase 1 (both groups up): metadata via Coordinator, create N workflows,
check round-robin distribution + idempotency replay, complete tasks by
polling each group directly, verify sticky COMPLETED queries.
Phase 2 (group-b stopped by the shell script): create more workflows,
all must land on group-a.
"""
import json
import sys
import urllib.request

COORD = "http://127.0.0.1:18080"
GROUPS = {"group-a": "http://127.0.0.1:8081", "group-b": "http://127.0.0.1:8082"}


def call(method, url, body=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data:
        req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, dict(resp.headers), resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read().decode()
    except urllib.error.URLError:
        return 0, {}, ""  # group down (phase2 polls a stopped group)


def complete_all_tasks():
    """Poll every group and complete whatever tasks are waiting."""
    done = 0
    for name, base in GROUPS.items():
        while True:
            status, _, body = call("GET", f"{base}/api/tasks/poll/mvp1_echo_task?workerid=mvp1-{name}")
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


def create(n, prefix):
    created = []
    for i in range(n):
        status, headers, body = call(
            "POST", f"{COORD}/api/workflow/mvp1_echo_workflow",
            {"message": f"{prefix}-{i}"},
            {"Idempotency-Key": f"{prefix}-{i}"})
        assert status < 300, f"create {i}: {status} {body}"
        created.append({"workflowId": body.strip().strip('"'),
                        "group": headers.get("X-Conductor-Group")})
    return created


def verify_sticky(created):
    for item in created:
        status, headers, body = call("GET", f"{COORD}/api/workflow/{item['workflowId']}")
        assert status == 200, f"query {item['workflowId']}: {status}"
        assert headers.get("X-Conductor-Group") == item["group"], \
            f"sticky mismatch {item} vs {headers.get('X-Conductor-Group')}"
        wf = json.loads(body)
        assert wf["status"] == "COMPLETED", f"{item['workflowId']} status={wf['status']}"


def phase1():
    status, _, body = call("GET", f"{COORD}/health")
    print("coordinator health:", status, body.strip())
    assert status == 200

    status, _, body = call("POST", f"{COORD}/api/metadata/taskdefs", [{
        "name": "mvp1_echo_task", "retryCount": 0, "timeoutSeconds": 3600,
        "responseTimeoutSeconds": 60, "inputKeys": ["message"],
        "outputKeys": ["result"], "timeoutPolicy": "TIME_OUT_WF",
        "retryLogic": "FIXED", "retryDelaySeconds": 5,
        "ownerEmail": "mvp1@example.com"}])
    assert status < 300, f"taskdefs: {status} {body}"
    status, _, body = call("POST", f"{COORD}/api/metadata/workflow", {
        "name": "mvp1_echo_workflow", "version": 1, "schemaVersion": 2,
        "tasks": [{"name": "mvp1_echo_task", "taskReferenceName": "echo_ref",
                   "type": "SIMPLE",
                   "inputParameters": {"message": "${workflow.input.message}"}}],
        "inputParameters": ["message"],
        "outputParameters": {"result": "${echo_ref.output.result}"},
        "ownerEmail": "mvp1@example.com"})
    assert status < 300, f"workflow def: {status} {body}"
    print("metadata synced to all groups via coordinator")

    created = create(10, "mvp1")
    counts = {}
    for item in created:
        counts[item["group"]] = counts.get(item["group"], 0) + 1
    print("distribution:", counts)
    for item in created:
        print(" ", item["group"], item["workflowId"])
    assert counts == {"group-a": 5, "group-b": 5}, f"uneven distribution {counts}"

    # Idempotency: replaying a key must return the same workflow, not a new one.
    status, headers, body = call(
        "POST", f"{COORD}/api/workflow/mvp1_echo_workflow",
        {"message": "mvp1-0"}, {"Idempotency-Key": "mvp1-0"})
    assert body.strip().strip('"') == created[0]["workflowId"], "idempotency replay created a new workflow"
    assert headers.get("X-Idempotent-Replay") == "true"
    print("idempotency replay OK:", created[0]["workflowId"])

    done = complete_all_tasks()
    print("tasks completed by group workers:", done)
    assert done == 10, done
    verify_sticky(created)
    print("sticky queries: all 10 COMPLETED via original group")

    # Isolation: a workflow must not exist on the other group.
    for item in created[:2]:
        other = "group-b" if item["group"] == "group-a" else "group-a"
        status, _, _ = call("GET", f"{GROUPS[other]}/api/workflow/{item['workflowId']}")
        assert status == 404, f"{item['workflowId']} visible on {other}: {status}"
    print("isolation: workflows not visible on the other group (404)")
    print(json.dumps({"phase1": "PASS", "distribution": counts,
                      "workflows": created}))


def phase2():
    created = create(4, "mvp1-after-b-down")
    groups = {item["group"] for item in created}
    print("after group-b down, distribution:", groups,
          [i["workflowId"] for i in created])
    assert groups == {"group-a"}, groups
    done = complete_all_tasks()
    assert done == 4, done
    verify_sticky(created)
    print("phase2: all 4 on group-a, COMPLETED, sticky OK")
    print(json.dumps({"phase2": "PASS", "workflows": created}))


if __name__ == "__main__":
    {"phase1": phase1, "phase2": phase2}[sys.argv[1]]()
