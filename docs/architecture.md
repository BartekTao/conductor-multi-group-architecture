# 架構設計

## 結論先行

多組獨立 Conductor + Coordinator gateway + Redis/notify 喚醒。不改 Conductor 3.21.22 核心；擴展靠加組，每組 Shared-Nothing。

## 儲存選型（每組）

| 用途 | 選型 | 備註 |
|---|---|---|
| Queue | MariaDB | MVP-0 先驗證 3.21.22 社群版 MySQL queue DAO 在 MariaDB 上是否完整可用 |
| DB（persistence） | MariaDB | `conductor.db.type=mysql`，JDBC 連 MariaDB |
| Search（indexing） | Elasticsearch 7 | 3.21.22 官方 mysql 設定使用 ES7（`conductor.elasticsearch.version=7`） |

已知證據（v3.21.22 原始碼）：

- `mysql-persistence` 的 `MySQLConfiguration` 在 `conductor.db.type=mysql` 時註冊 Metadata / Execution / **Queue** 三個 DAO。
- 官方 `docker/server/config/config-mysql.properties` 卻把 queue 設為 `redis_standalone`（Redis queue bean 帶 `@Primary`），且文件寫 MySQL 需要獨立 queue backend。
- 因此「queue 也用 MariaDB」是**待 MVP-0 實測**的假設：不設 `conductor.queue.type` 時 MySQLQueueDAO 是否能單獨運作、Flyway migration 在 MariaDB 上是否通過，都要真實啟動驗證。

## Coordinator gateways（Go）

處理所有流量，三種路由：

1. **Create workflow**：round-robin 在健康組之間輪轉（進階：加權 + 健康檢查 + drain）。
2. **帶 workflowId 的請求**（查詢、signal、terminate 等）：直送 workflow 所在原組。需要 group 映射：workflowId 編碼 group，或 Coordinator 維護對照表。
3. **跨組查詢**（search、metadata 列表等）：fan-out 到全部組，合併結果；需定義全域排序/分頁、逾時預算與部分失敗（partial result）語意。

關鍵設計點：

- 建單重試要有 idempotency key，避免 timeout 重送到下一組造成重複 workflow。
- Workflow / task definition 要先同步到所有組並處理版本一致性。
- Coordinator 本身無狀態、多副本；組別健康與容量資訊來自 registry（設定或服務發現）。

## Redis + Notify 喚醒（Go）

```text
Conductor（各組）──task status event──► Redis ──► Notify ──gRPC stream──► Worker
                                                              喚醒後才 poll task
```

- 目的：低任務量 worker 不用一直空 poll。
- Notify 註冊/訂閱 Redis event；worker 用 gRPC stream 連 notify，收到喚醒後去對應組 poll。
- 事件必須帶 groupId + taskType + domain，worker 只能被自己那組的任務喚醒。
- 喚醒是最佳化、不是正確性依賴：Pub/Sub 會漏訊，worker 必須保留低頻保底 poll（加 jitter）；重連後先 poll 一次。
- Notify 多副本 HA 時評估 Redis Streams + consumer group（ack / 重播）取代 Pub/Sub。
- 防 thundering herd：只喚醒少數 worker，或隨機延遲 / capacity credit。
- 事件要涵蓋「任務變得可 poll」的時機：新建、retry、timeout requeue、delay 到期。

## 隔離原則

- **MariaDB 同 instance、多 database（使用者定案，2026-12-10）**：多個 Conductor 組別使用同一個 MariaDB instance，用不同的 database（schema）區隔每組（例如 `conductor_group_a`、`conductor_group_b`），不需要每組獨立 MariaDB instance。
  - 取捨（已接受）：同 instance 有資源競爭與共同故障域；隔離靠每組獨立 database、獨立 DB 帳號權限（帳號只能存取自己那組的 database）、連線池上限與監控。
  - 設定命名慣例：database 與帳號同名 `conductor_group_<組別>`；JDBC URL 指向該組 database。
- 每組獨立 ES index、獨立 Conductor。
- 單組故障：新流量切到其他組；在途 workflow 等該組恢復，不跨組重跑（避免重複副作用）。
- 擴組：只調整新 workflow 的分配（round-robin 權重 ramp），不搬移執行中 workflow（新單換組、在途不動）。
