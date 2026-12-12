# V1 凍結聲明（2026-12-11）

## 結論先行

Conductor **3.21.22** 為 V1 驗證基準。MVP-0～MVP-4 的 real test 已用官方
`org.conductoross:conductor-server:3.21.22` boot jar（Maven Central，sha256
`f6d3cc8ddd45c963eb14a7e04a022faef4df3b1d135b08637eacb26a04e9a540`）全鏈重跑通過，
不再以 3.22.0 映像結果作為版本依據。重跑：

```bash
bash deploy/v1-32122/full-chain.sh          # MVP-0..4 全部
bash deploy/v1-32122/full-chain.sh mvp3     # 單階段
```

腳本自動下載並驗證 jar 到 `.local/`（不入庫），以 `CONDUCTOR_JAR` 環境變數
注入各 `deploy/mvp*/real-test*.sh`；不設變數時維持原本抽取的 3.22.0 jar。

## 全鏈結果（3.21.22，VM 變體：MariaDB socket / ES IPv6 / host Java）

| 階段 | 結果 | 關鍵證據 |
|---|---|---|
| MVP-0 單組 | PASS（112s） | MariaDB DB+queue（`conductor.queue.type=mysql`）、pollCount=1、queueWaitTime=287ms、COMPLETED、ES search totalHits=1 |
| MVP-1 兩組 | PASS（171s） | round-robin 5/5、sticky 10/10 COMPLETED、idempotency replay、停 group-b 後 4 單全落 group-a |
| MVP-2 fan-out | PASS（182s） | 兩組各 10、search totalHits=20、每組 direct search=10（indexPrefix 隔離）、metadata 漂移 409、partial 只回 group-a |
| MVP-3 喚醒 | PASS（236s） | idle 10s 只 poll 1 次、喚醒完成 0.54–1.07s、retry 2.88s、7 訂閱者只喚醒 3、停 Notify/Redis 保底零遺失 |
| MVP-4 穩定性 | PASS（429s） | 雙副本 20 建單 10/10、同 key 10 併發只建 1（9 replay）、digest 不符 409、drain/disabled 410、擴 group-c 三組 10/10/10、認證/TLS |

單元測試 `go test ./...` 全過。

## 與 3.22.0 的差異（實測）

1. **`ownerEmail` 強制**：3.21.22 對 task/workflow definition 缺 `ownerEmail`
   回 `ConstraintViolationException: ownerEmail cannot be empty`；3.22.0 寬鬆接受。
   測試 fixture 已補齊（雙版本相容）。**生產註冊 definition 必須帶 ownerEmail。**
2. 其餘設定鍵與行為一致：`conductor.queue.type=mysql`、`indexPrefix` 隔離、
   Flyway v8、`task_publisher` SCHEDULED 事件（含 retry 提早發）、
   workflow publisher 連帶啟用副作用、search 參數與排序，皆與 3.22.0 實測相同。
3. 喚醒延遲同量級（event_age 約 0.74s、完成約 1s），無可辨識退化；
   VM 趨勢值，不作容量承諾。

## V1 凍結介面清單

以下介面在 V1 內不做破壞性變更；新增欄位/端點可，改語意需升版並重跑全鏈。

### Coordinator HTTP（Go）

| 介面 | 語意 |
|---|---|
| `GET /health` | 各組 healthy/state；免 API key（LB probe） |
| `POST /api/workflow/{name}` | round-robin 選健康 active 組建單；`Idempotency-Key` 選填、digest 綁 body、同 key 不同 body 409、unknown outcome 409 不重打；回 `X-Conductor-Group` |
| `GET /api/workflow/{id}` | sticky 直送原組；未知 id fan-out 查找並回填；disabled 組 410 |
| `GET /api/workflow/search` | fan-out over-fetch 全域排序切頁；`totalHits` 總和、每筆 `conductorGroup`；partial 200 + `X-Partial`/`X-Failed-Groups`、全掛 502、`start+size>1000` 或非法 sort 400 |
| `POST/PUT /api/metadata/taskdefs`、`POST/PUT /api/metadata/workflow` | fan-out 同步全部組（PUT 為更新） |
| `GET /api/metadata/taskdefs`、`GET /api/metadata/workflow` | fan-out 去重；內容漂移 409 列衝突組 |
| `GET /admin/groups`、`PUT /admin/groups/{name}/state`、`POST /admin/cleanup` | 管理 API（admin key）：組狀態 active/draining/disabled、TTL 清理 |
| 認證 | `X-API-Key`（api/admin 分離，401/403）；未設定 key 時停用（僅本機開發） |

### Notify

| 介面 | 語意 |
|---|---|
| HTTP ingest `POST /{token}/{group}/task_status`（及 workflow_status） | 驗路徑 token 與 group 白名單；只取 SCHEDULED 關鍵欄位，input/output 丟棄不落盤；Redis 不可用回 503 |
| Redis Stream `notify:task-scheduled` | consumer group、ack 在派發後、pending 重播、trim；每副本 own consumer group 全量消費 |
| gRPC `notify.v1.Notify/Subscribe` | server stream：`SubscribeRequest{worker_id, group_id, task_types, domain, token}` → `Wakeup{kind, group_id, task_type, domain, event_time_ms, coalesced_count}` + HEARTBEAT；只喚醒配對（group+taskType+domain）K=3 個（多副本上限 K×副本數） |

### Worker 行為約定

喚醒是 hint 不是指派；保底 poll 30–60s+jitter 不可移除；重連先 poll；
喚醒 poll 到空短重 poll 0.5→1→2→5s（retry 提早喚醒）。

### Conductor 設定基準（每組）

`conductor.db.type=mysql`、`conductor.queue.type=mysql`（必須明設）、
同 MariaDB instance 每組獨立 database/帳號、`conductor.indexing.type=elasticsearch`、
`conductor.elasticsearch.indexPrefix` 每組不同（`indexName` 無效）、
`task_publisher` + 連帶 `workflow_publisher`、只訂閱 SCHEDULED、
publisher timeout 調大（read 3000/connect 1000ms）。

## 已知限制（V1 接受，文件明記）

- 慢 ingest 反壓阻塞該組建單：生產 ingest 必須快回 + LB + 監控（HA 未驗）。
- rate limit 在此堆疊未阻擋 poll，勿依賴。
- 容量數字為 VM 趨勢值；生產需在目標環境量測。
- 認證為 API key / 路徑 token / worker token+TLS；mTLS 與 OIDC 後補。
- 既有 private notify/shard 專案整合暫緩，未移植 private 程式碼。

## 補遺（2026-12-12，綜合測試後）

V1 凍結聲明（commit `f5a6d14`）之後，綜合測試（commit `2121545`，issue #8）
抓到並修了一個凍結介面內的 bug：Notify 訂閱註冊表原本只用 `workerId` 當 key，
同一 worker 同時訂閱兩個 Conductor group 時，第二條訂閱靜默覆蓋第一條，
被覆蓋的組只能靠保底 poll（喚醒失效但不遺失）。已改為 `workerId+groupId`，
gRPC 介面不變。**驗證基準因此更新為 commit `2121545`**（本補遺 commit 起以
tag `v1.0.1` 標記）；照舊基準 `f5a6d14` 重現會拿到有此 bug 的版本。

- 綜合測試證據（3.21.22、兩組）：線性三 task（alpha→beta→gamma）資料流逐欄正確；
  fork 五 task（alpha→fork(beta,gamma)→join→delta→epsilon）平行重疊 1108ms、
  join 等慢者、總時長 6.01s；6 worker instance（alpha 雙 instance）；
  20 併發 workflow 兩組 10/10、80 task 各恰執行一次、alpha 分工 9/11；
  retry 後完成；worker kill 後 15s responseTimeout 接手；
  Notify 停機保底 poll 零遺失、恢復喚醒 702ms；drain、idempotency、
  跨組 search 31/31 全正確。報告見 reports/comp-test-report.html，重跑：

```bash
bash deploy/comp-test/real-test.sh
```

- **Notify 訂閱語意明記**：同一 worker 可同時訂閱多個 group，每條
  `(worker_id, group_id)` 是獨立訂閱，互不覆蓋；worker 應對每個可能收到
  任務的 group 各開一條 Subscribe stream，並對每組 poll
  （喚醒仍是 hint，保底 poll 不可移除）。
- 已知限制不變：慢 ingest 需快回 + LB + 監控、rate limit 未阻擋 poll 勿依賴、
  mTLS/OIDC 後補、private notify/shard 整合暫緩、容量為 VM 趨勢值。
