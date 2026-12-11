#!/usr/bin/env bash
# MVP-0 smoke test: register task+workflow, start, poll, complete, verify, search.
set -euo pipefail
API="${API:-http://127.0.0.1:8080/api}"

echo "== register task definition"
curl -sf -X POST "$API/metadata/taskdefs" -H 'Content-Type: application/json' -d '[{
  "name": "mvp0_echo_task", "retryCount": 0, "timeoutSeconds": 3600, "responseTimeoutSeconds": 60,
  "inputKeys": ["message"], "outputKeys": ["result"],
  "timeoutPolicy": "TIME_OUT_WF", "retryLogic": "FIXED", "retryDelaySeconds": 5,
  "ownerEmail": "mvp0@example.com"
}]'; echo

echo "== register workflow definition"
curl -sf -X POST "$API/metadata/workflow" -H 'Content-Type: application/json' -d '{
  "name": "mvp0_echo_workflow", "version": 1, "schemaVersion": 2,
  "tasks": [{
    "name": "mvp0_echo_task", "taskReferenceName": "echo_ref",
    "type": "SIMPLE", "inputParameters": {"message": "${workflow.input.message}"}
  }],
  "inputParameters": ["message"],
  "outputParameters": {"result": "${echo_ref.output.result}"},
  "ownerEmail": "mvp0@example.com"
}'; echo

echo "== start workflow"
WF_ID=$(curl -sf -X POST "$API/workflow/mvp0_echo_workflow" \
  -H 'Content-Type: application/json' -d '{"message": "hello-mvp0"}')
echo "workflowId=$WF_ID"

echo "== poll task (worker)"
TASK=$(curl -sf "$API/tasks/poll/mvp0_echo_task?workerid=mvp0-worker")
echo "$TASK"
TASK_ID=$(echo "$TASK" | python3 -c 'import sys,json; print(json.load(sys.stdin)["taskId"])')

echo "== complete task"
curl -sf -X POST "$API/tasks" -H 'Content-Type: application/json' -d "{
  \"workflowInstanceId\": \"$WF_ID\", \"taskId\": \"$TASK_ID\",
  \"status\": \"COMPLETED\", \"outputData\": {\"result\": \"hello-mvp0-done\"}
}"; echo

sleep 2
echo "== workflow status"
curl -sf "$API/workflow/$WF_ID" | python3 -m json.tool | head -40

echo "== search"
curl -sf "$API/workflow/search?query=workflowType%20%3D%20%27mvp0_echo_workflow%27" | head -c 2000; echo
