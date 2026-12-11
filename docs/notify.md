# Notify 設計（MVP-3 + MVP-4 多副本）

## 結論先行

Conductor 純設定 `task_publisher` 發 SCHEDULED 事件 → Notify（Go）HTTP ingest →
Redis Streams → gRPC stream 喚醒至多 K=3 個配對 worker。喚醒是提示不是指派；
worker 保底 poll 不能拿掉（publisher 事件會遺失，A1 spike 實測）。

MVP-4 多副本（spec 方案 D）：**每副本用自己的 consumer group 消費全部 stream**，
各自去重/coalesce/配對本機訂閱者。無訂閱者註冊表共享、無事件路由；代價是
全域喚醒上限 **≤ K × 副本數**（worker 分散連不同副本時），poll 本身是搶占
語意，多喚醒只是多幾次空 poll。任一副本掛掉，其 worker 重連他副本即可。

Event 規格實測見 `docs/mvp3-a1-spike-spec.html`；MVP-3 驗證見
`reports/mvp3-report.html`，重跑 `bash deploy/mvp3/real-test.sh`；
MVP-4 雙副本驗證在 `bash deploy/mvp4/real-test.sh`。

## 拓撲

```text
Conductor group-a ─POST /{token}/group-a/task_status─┐
Conductor group-b ─POST /{token}/group-b/task_status─┤  (ingest 任一副本，
Conductor group-c ─POST /{token}/group-c/task_status─┘   生產置於 LB 後)
                                                     ▼
                              Notify ingest（Go, HTTP）x M 副本
                                驗 token 路徑 + group、只取必要欄位
                                丟棄 input/output（不落盤、不 log）
                                                     │ XADD
                                                     ▼
                              Redis Streams（單一 stream）
                                每副本自己的 consumer group 全量消費
                                各自去重、coalesce、配對本機訂閱者
                                                     │ gRPC server stream (TLS+token)
                                                     ▼
                              Worker（group+taskType+domain 配對，每副本至多 K 個）
                                醒來 poll 自己那組到空；保底 poll 30–60s+jitter
```

Ingest 注意：Conductor publisher 只有單一 URL、無法自行 failover，生產應把
ingest 置於 LB 後（或等效的虛擬 IP）；MVP-4 real test 的 publisher 只指向
notify-1，worker failover 則真實演練。Ingest 任一副本皆可（XADD 無狀態）。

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

## 介面與設定

- Ingest：`POST /{token}/{group}/task_status`（token 未設定時省略該段）。
  未知 group/token → 404；非 SCHEDULED → 200 丟棄；Redis 不可用 → 503
  （publisher 重試 3 次後遺失，保底 poll 兜底）。路徑 token 保留
  （publisher 無法自訂 header，實測限制）+ 網路隔離只允許 Conductor 來源；
  token 輪替：先在 Notify 換新 token 並同步改各組 publisher URL 重啟組別，
  窗口期事件遺失由保底 poll 兜底。`GET /health` 回 Redis 連通、訂閱者數、
  `replicaId`、`consumerGroup`。
- gRPC：`api/notify/v1/notify.proto`，`Subscribe(SubscribeRequest) returns
  (stream Wakeup)`，含 HEARTBEAT。產碼：
  `protoc -I api/notify/v1 --go_out=internal/notify/notifyv1
  --go_opt=paths=source_relative --go-grpc_out=internal/notify/notifyv1
  --go-grpc_opt=paths=source_relative api/notify/v1/notify.proto`
  （protoc-gen-go v1.34.2、protoc-gen-go-grpc 對齊 grpc v1.64.0）。
- Redis stream 欄位：`groupId, taskType, domain, taskId, retryCount,
  scheduledTime`；consumer group `notify-{replicaId}`，ack 在喚醒派發後，
  `MAXLEN ~100000` approximate trim。
- 設定（JSON）：`httpListen`、`grpcListen`、`redisAddr`、`stream`、
  `replicaId`、`consumerGroup`（覆寫用，副本間不可共用）、`consumerName`、
  `token`、`groups`、`wakeK`、`coalesceMs`、`heartbeatSec`、`streamMaxLen`、
  `tlsCertFile`/`tlsKeyFile`（gRPC TLS，見下）。
  - `replicaId`：生產應穩定設定（如 StatefulSet ordinal）。穩定 id 使重啟後
    沿用同一 consumer group、未 ack pending 重播。預設 hostname+隨機後綴，
    避免同機兩副本默默共用 group（會破壞方案 D），代價是重啟產生新 group、
    舊 group 殘留（需人工 `XGROUP DESTROY` 清理）且不重播 pending。
- Worker 設定：`notifyAddr` 或 `notifyAddrs`（副本清單，偏好序；重連時輪替
  下一址 failover）、`token`、`tlsCAFile`（驗證 Notify server 憑證；
  空值為明文 gRPC，僅本機開發）、`tlsServerName`（覆寫驗證名稱）。

## 認證 / TLS（MVP-4）

- Worker gRPC：**token + TLS server 端驗證**（spec D8 選項之一；mTLS 未做）。
  Notify 設定 `tlsCertFile`/`tlsKeyFile` 後 gRPC 只接受 TLS（≥1.2）；
  worker 以 `tlsCAFile` 驗證 server（SAN 需涵蓋 dial 位址），stream 內仍驗
  token，錯 token 回 `Unauthenticated`。明文連 TLS server 直接失敗。
  測試憑證由 `deploy/mvp4/real-test.sh` 以 openssl 產生自簽 CA + server
  cert 於 `.local/mvp4/tls/`（不提交私鑰）；生產用既有 PKI 發放，
  憑證輪替為換檔重啟副本（worker 重連 failover 吸收）。
- Ingest：路徑 token + 網路隔離（見上）；如需 TLS 在 ingest 前置反向代理。

## 語意與取捨

- 去重鍵 `groupId+taskId+retryCount+scheduledTime`（每副本記憶體、TTL 5 分鐘；
  各副本各自去重同一事件，正確）。
- 同鍵（group+taskType+domain）150ms coalesce，每副本只喚醒 K=3 個
  （round-robin 輪流挑），防 thundering herd；**全域喚醒 ≤ K × 副本數**。
  若容量量測顯示空 poll 成本不可接受，再升級訂閱者註冊表定向投遞（方案 B）。
- 無配對訂閱者時事件保留重試約 15 秒（worker 重連中），之後 ack 丟棄；
  worker 重連先 poll 一次兜底。
- **Pending 重播語意（方案 D 下）**：同 replicaId 重啟沿用 consumer group，
  未 ack pending 先重播（MVP-3 語意保留）；同 group 內其他 consumer
  idle >60s 的 pending 由 XAUTOCLAIM 回收（前一 incarnation 改名時）。
  掛掉副本的 pending **不**被其他副本回收——也不需要：其他副本已透過
  各自 group 消費同一事件，掛掉副本的 worker 重連他副本並 poll-first。
  新 replicaId 的 group 從 stream 尾端 `$` 建立，只讀新事件，不重播歷史
  喚醒（避免喚醒風暴）；加入前發生的事件由 worker poll-first + 保底 poll 兜底。
- Worker：喚醒 poll 到空 → 短重 poll 0.5s→1s→2s→5s（retry 事件提早發）→
  睡；保底 poll 30–60s+jitter（測試縮短）；gRPC 斷線指數退避重連並輪替
  `notifyAddrs` 下一副本（成功訂閱後重置退避）、重連先 poll。

## 未驗證事件補測結論（MVP-4 probe，3.22.0 真實啟動，兩輪一致）

重跑：`bash deploy/mvp4/probe-events.sh`（結果 JSON 在
`.local/mvp4-probe/results.json`；VM 環境數字只看趨勢）。

| 情境 | SCHEDULED 事件 | 實測 |
|---|---|---|
| WAIT（15s）到期後接 SIMPLE | **到期才發** | SIMPLE 在 WAIT 到期後才被排程（15s delay 實際約 19–20s，含 decider 掃描粒度），事件在排程後約 1s 內到，隨即 pollable。喚醒可靠 |
| SIMPLE `startDelaySeconds=15` | **提前發** | 事件在排程當下就發（約 +1.7–1.9s，`scheduledTime` 是排程時刻不含 delay 到期時刻，Notify 無法推算到期時間）；實際 pollable 時間兩輪分別約 +9s、+21s（delay 本身不精確）。worker 短重 poll 鏈（0.5→1→2→5s）可能涵蓋不了，**保底 poll 是此類任務的實際喚醒上限**；長 startDelay 任務建議改用 WAIT 前置或縮短保底間隔 |
| Rate limit（`rateLimitPerFrequency=1` / 20s，taskdef 儲存值已驗證） | **排程即發，且 limit 未阻擋 poll** | 4 個任務事件在 0.6s 內全發；第一個完成後其餘 3 個立即同時 pollable 並可同時持有——在此堆疊（MariaDB queue）rate limit 未生效，不要依賴它做流量整形；需要整形在 worker/Coordinator 層做 |
| Response timeout requeue（`responseTimeoutSeconds=10`，policy=RETRY） | **發** | 第二個 SCHEDULED 事件帶 `retryCount=1`，但在 poll 後約 29.6–30.1s 才到（timeout 10s + 約 20s 掃描粒度），隨即 pollable。喚醒可靠，恢復延遲由 Conductor 掃描粒度主導、非 Notify |
| Publisher queue 滿載（ingest 故意延遲 4s > read timeout 3s，單組 burst 60 建單） | **阻塞該組建單路徑** | 該組建單 p50 0.86s / p95 30.0s、6/60 client timeout（結果不明，Coordinator idempotency quarantine 正是為此）；對照組同時建單 p50 0.44s 不受影響。45s 後僅 9/54 事件送達；ingest 恢復後佇列排空、54/54 全送達（72 次投遞含重試）、新事件 3.4s 內到。結論：ingest 必須快回（Notify ingest 只做 XADD）、置於 LB 後且監控延遲；ingest 長時間慢會反壓 Conductor decider/建單，不只是丟喚醒 |
| 慢組逾時（proxy 延遲 group-b 6s > `fanoutTimeoutMs=3000`） | — | search 總延遲有界約 3.00s，回 200 + `X-Partial: true` + `X-Failed-Groups: group-b` |

容量量測（同 probe，VM 趨勢）：建單經 Coordinator（3 組）併發 1/8/32
約 1.9/7.5–10.3/14.5–16.3 req/s、p95 1.4/1.0–1.7/2.9–3.1s、零錯誤、
三組均分；瓶頸在 Conductor/MariaDB（VM 共用 4 vCPU），Coordinator 本身
CPU 約 0.3% 單核、RSS 約 15MB，Notify 約 0.6%、RSS 約 18MB。
Search fan-out 2 組 p50 約 0.21–0.27s、3 組約 0.30s，頁深
window=100 與 1000 差異小（資料量約 390 筆，深頁成本未顯現）。
喚醒：批次 60 建單 `scheduledTime`→事件到達 p50 0.18–0.21s /
p95 0.36–0.59s；→完成 p50 約 6.0s（每組 3 worker）至 25.7s
（每組 1 worker），由 worker 串行 poll/update 與 Conductor 負載主導，
不是 Notify。MariaDB 跨組干擾：group-a 併發 32 灌 320 單時 group-b
建單 p50 由 0.40–0.52s 升至 0.60–0.77s、p95 0.50–0.73→0.89–1.10s，
零錯誤——共用 instance 有可量測干擾但不崩潰。

## 已知限制

- Publisher 投遞不可靠（ingest 全掛時重試後遺失，A1 spike 實測）；
  單 consumer thread，ingest 慢會反壓建單（見上表）。
- `startDelaySeconds` 任務事件提前發、rate limit 在此堆疊未生效（見上表）。
- Ingest 生產需 LB（publisher 單 URL）；real test 只指向 notify-1。
- 預設隨機 replicaId 重啟會殘留舊 consumer group，需人工清理；生產請穩定設定。
- 3.21.22 已以 Maven Central boot jar 真實啟動 smoke 通過
  （`bash deploy/mvp4/smoke-32122.sh`：health、建單完成、SCHEDULED
  事件、`indexPrefix` 隔離、search 命中；與 3.22.0 設定鍵相同。
  兩版 Flyway schema 皆遷移至 v8；但跨版本共用同一 database
  切換未實測，仍需另行評估）。
