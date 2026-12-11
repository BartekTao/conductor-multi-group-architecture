# Notify 設計（MVP-3）

## 結論先行

Conductor 純設定 `task_publisher` 發 SCHEDULED 事件 → Notify（Go）HTTP ingest →
Redis Streams → gRPC stream 喚醒至多 K=3 個配對 worker。喚醒是提示不是指派；
worker 保底 poll 不能拿掉（publisher 事件會遺失，A1 spike 實測）。

Event 規格實測見 `docs/mvp3-a1-spike-spec.html`；MVP-3 驗證見
`reports/mvp3-report.html`，重跑 `bash deploy/mvp3/real-test.sh`。

## 拓撲

```text
Conductor group-a ─POST /{token}/group-a/task_status─┐
Conductor group-b ─POST /{token}/group-b/task_status─┤
                                                     ▼
                              Notify ingest（Go, HTTP）
                                驗 token 路徑 + group、只取必要欄位
                                丟棄 input/output（不落盤、不 log）
                                                     │ XADD
                                                     ▼
                              Redis Streams（單一 stream）
                                consumer group 讀取、去重、coalesce
                                                     │ gRPC server stream
                                                     ▼
                              Worker（group+taskType+domain 配對，至多 K 個）
                                醒來 poll 自己那組到空；保底 poll 30–60s+jitter
```

## Conductor 設定（每組一份，僅 url 路徑不同）

```properties
conductor.task-status-listener.type=task_publisher
# 必要：RestClientManager bean 只在此設定下定義（3.22.0 實測，缺了啟動失敗）
conductor.workflow-status-listener.type=workflow_publisher
conductor.status-notifier.notification.url=http://notify:18090/{token}/group-a
conductor.status-notifier.notification.endpointTask=task_status
conductor.status-notifier.notification.endpointWorkflow=workflow_status
conductor.status-notifier.notification.subscribedTaskStatuses=SCHEDULED
conductor.status-notifier.notification.request-timeout-msread=3000
conductor.status-notifier.notification.request-time-out-ms-connect=1000
```

副作用：workflow COMPLETED 也會 POST 到 `/{token}/{group}/workflow_status`，
Notify 回 200 丟棄。

## 介面

- Ingest：`POST /{token}/{group}/task_status`（token 未設定時省略該段）。
  未知 group/token → 404；非 SCHEDULED → 200 丟棄；Redis 不可用 → 503
  （publisher 重試 3 次後遺失，保底 poll 兜底）。`GET /health` 回 Redis
  連通與訂閱者數。
- gRPC：`api/notify/v1/notify.proto`，`Subscribe(SubscribeRequest) returns
  (stream Wakeup)`，含 HEARTBEAT。產碼：
  `protoc -I api/notify/v1 --go_out=internal/notify/notifyv1
  --go_opt=paths=source_relative --go-grpc_out=internal/notify/notifyv1
  --go-grpc_opt=paths=source_relative api/notify/v1/notify.proto`
  （protoc-gen-go v1.34.2、protoc-gen-go-grpc 對齊 grpc v1.64.0）。
- Redis stream 欄位：`groupId, taskType, domain, taskId, retryCount,
  scheduledTime`；consumer group `notify`，ack 在喚醒派發後，
  `MAXLEN ~100000` approximate trim。

## 語意與取捨

- 去重鍵 `groupId+taskId+retryCount+scheduledTime`（記憶體、TTL 5 分鐘）。
- 同鍵（group+taskType+domain）150ms coalesce，只喚醒 K=3 個（round-robin
  輪流挑），防 thundering herd。
- 無配對訂閱者時事件保留重試約 15 秒（worker 重連中），之後 ack 丟棄；
  worker 重連先 poll 一次兜底。
- Notify 重啟：同 consumer name 的 pending（未 ack）先重播；其他 consumer
  idle >60s 的 pending 由 XAUTOCLAIM 回收（多副本 HA）。
- Worker：喚醒 poll 到空 → 短重 poll 0.5s→1s→2s→5s（retry 事件提早發）→
  睡；保底 poll 30–60s+jitter（測試縮短為 8s）；gRPC 斷線指數退避重連
  （成功訂閱後重置退避）、重連先 poll。
- 認證：MVP 路徑 token + worker token，網路隔離；mTLS 後補（proto 已預留）。

## 已知限制

- Publisher 投遞不可靠、單 consumer thread 吞吐未測；事件延遲實測約
  0.03–0.5s。
- delay task、rate limit、response timeout requeue 的 SCHEDULED 事件未驗證。
- 去重為單程序記憶體；Notify 多副本時同一事件只被一個 consumer 處理，
  但訂閱者註冊表不共享——多副本部署需 worker 連任一副本且事件派發到
  持有訂閱者的副本，目前未做（單副本 + Streams 重播先行）。
- 實跑映像 3.22.0；3.21.22 本體未驗證（無映像）。
