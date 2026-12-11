# Coordinator（MVP-1 + MVP-2 + MVP-4）

## 結論先行

Go 實作的 Coordinator gateway：create workflow 在健康組間 round-robin、workflow 查詢依對照表 sticky 直送原組、metadata 註冊 fan-out 到所有組、建單以 `Idempotency-Key` 防重送。MVP-2 加入跨組 fan-out 合併：search 全域排序分頁、metadata 列表去重、partial result header、未知 workflowId fan-out 查找並回填對照表。MVP-4 把對照表搬進共用 MariaDB `coordinator` database 使 Coordinator 可多副本無狀態部署，並加入 drain/disabled 組狀態、API key 認證（管理 key 分離）、idempotency digest 綁定與 unknown-outcome quarantine、對照 TTL 清理。

## 介面

| 路由 | 認證 | 行為 |
|---|---|---|
| `GET /health` | 免（LB 探活） | 回報每組 `{healthy, state}`；任一 **active** 組不健康回 503（draining/disabled 組不影響） |
| `POST /api/metadata/taskdefs` | API key | fan-out 到所有非 disabled 組，全部成功才回 200；跳過的 disabled 組以 `X-Skipped-Disabled-Groups` 標示 |
| `POST /api/metadata/workflow` | API key | 同上（Conductor POST workflow def 為 create-only，已存在回 500） |
| `PUT /api/metadata/taskdefs`、`PUT /api/metadata/workflow` | API key | metadata 更新 fan-out（同步已存在定義用 PUT） |
| `GET /api/metadata/taskdefs` | API key | fan-out 合併去重（依 name）；內容漂移回 409 |
| `GET /api/metadata/workflow` | API key | fan-out 合併去重（依 name+version）；內容漂移回 409 |
| `POST /api/workflow/{name}` | API key | round-robin 選 active+健康組建單；回傳 workflowId，`X-Conductor-Group` 標示落點組 |
| `GET /api/workflow/search` | API key | 跨組 search 合併（見下） |
| `GET /api/workflow/{id}` | API key | 依對照表直送原組；原組 disabled 回 410；未知 id fan-out 查找並回填，全部 404 才回 404（有 disabled 組未查時回 410） |
| `GET /admin/groups` | admin key | 列組別狀態與健康 |
| `PUT /admin/groups/{name}/state` | admin key | 切換 `active`/`draining`/`disabled`，body `{"state":"draining"}` |
| `POST /admin/cleanup` | admin key | 立即執行過期對照清理，回 `{routesDeleted, idemDeleted}` |

認證：`X-API-Key` header。`apiKeys` 可多把（輪替用）；`adminAPIKeys` 與 API key 分離——API key 打管理 API 回 403，無/錯 key 回 401；admin key 可打一般 API（超集）。`apiKeys` 與 `adminAPIKeys` 皆空時認證停用（僅本機開發）；未設定 `adminAPIKeys` 時管理 API 一律 403。`/health` 免認證只回組別 up/down，仍應以網路政策限制來源。`X-API-Key` 不轉發上游。TLS 由 LB/反向代理終止（spec D7 建議），Coordinator 本身為 HTTP。

### Idempotency（MVP-4 強化）

建單可帶 `Idempotency-Key` header（選填，≤191 字元）。語意是 **at-least-once 建單 + key 去重**，不是 exactly-once（「Conductor 已建單但 Coordinator 崩潰未寫表」窗口無法消除，靠未知 id fan-out 回填與客戶端以 correlationId 查詢兜底）：

- **Digest 綁定**：key 綁 `sha256(workflow name + body bytes)`。同 key 不同 digest 回 409，不默默回放第一筆。body 需 byte-identical（JSON 空白不同視為不同請求）。
- **併發序列化**：帶 key 的建單先取 advisory lock（MariaDB `GET_LOCK('idem:'+hash(key))`），鎖內查表 → 建單 → 寫表（route + idem 同一交易）→ 放鎖。同 key 併發打不同副本只建一個，其餘回放原 workflowId（`X-Idempotent-Replay: true`）。鎖等待逾時（`idemLockTimeoutSec`，預設 15s）回 409 + `Retry-After: 1`。
- **Unknown outcome quarantine**：forward 結果不明（送出後 timeout/reset、上游 5xx、2xx 但無 workflowId）時寫入 `state=unknown` 隔離紀錄，首次回 502 + `X-Idempotency-State: unknown`；同 key 重送回 409，**不自動重打**，避免重複建單。人工以 correlationId search 對帳後，改用新 key 或等紀錄過期。
- **明確拒絕不隔離**：上游 4xx、或請求確定未送出（dial/DNS 失敗、connection refused）不寫紀錄，同 key 可重試。
- 無 key 建單結果不明回 502 並明示重試可能重複。
- idem 紀錄 TTL 預設 7 天（`idemTTLDays`）；過期後同 key 視為新請求。

### Drain / disabled（MVP-4）

組狀態存 store 的 `group_state` 表，多副本一致，管理 API 切換：

- `draining`：round-robin 跳過（不接新單）；sticky 查詢、search fan-out、metadata 同步/列表照常；在途 workflow 由該組 worker 繼續完成。Drain 完成判準：search 查該組 RUNNING 數 = 0 或逾時人工確認。
- `disabled`（已下線）：不接新單、不參與 fan-out（search/metadata 列表以 `X-Partial` + `X-Failed-Groups` 標示未涵蓋）；其 workflow 查詢回 **410 Gone**（spec D4）；metadata 註冊跳過並以 header 標示。
- `active`：恢復接單。
- 擴組：可先對尚未進任何 Coordinator 設定檔的新組預註冊 `draining`（管理 API 不要求組別已在設定中），再滾動更新各副本設定加入新組、metadata 重放（以列表 API 讀出；workflow def 直接註冊新組、taskdef 經 Coordinator fan-out，PUT 可同步既有定義）、驗證無漂移 409 後切 `active`。等權 round-robin 下新組直接拿 1/N；漸進 ramp（weighted）待容量數據。

### 跨組 search（MVP-2）

`GET /api/workflow/search?start&size&sort&query&freeText`（參數同 Conductor）：

- 並行 fan-out 全部非 disabled 組，每組改寫為 `start=0&size=start+size`（over-fetch），其餘參數原樣轉發；合併後全域排序再切 `[start, start+size)`。直接把同一頁丟給每組會漏/重，不可。
- `sort` 白名單 `startTime` / `endTime` / `updateTime`（`:ASC` / `:DESC`，預設 `startTime:DESC`），tie-breaker 為 workflowId；白名單外回 400。
- `start+size > 1000` 回 400（deep pagination 成本 O(start+size)/組，先擋；cursor/search_after 之後再評估）。
- 回應 `{totalHits, results[]}`：`totalHits` 為各組總和，每筆加 `conductorGroup` 標示來源組。
- 部分組失敗或有 disabled 組未查：200 + `X-Partial: true` + `X-Failed-Groups: group-b`，body 維持原 schema；全部失敗回 502。

### Metadata 列表與 partial 語意（MVP-2）

- 列表 fan-out 後去重：workflow 依 `name+version`、taskdef 依 `name`；比較內容時忽略 `createTime`/`updateTime`（各組註冊時間不同）。
- 同 key 內容不一致代表 metadata 同步漂移：回 409，body 列出衝突 key 與組別，不默默選一份。
- 部分組失敗同 search：200 + partial header；全部失敗 502。
- 未知 workflowId 查找：任一組 200 即回傳並回填對照表（self-healing）；全部 404 才 404；部分失敗且無命中回 502（不誤報不存在）；有 disabled 組未查且無命中回 410。
- Fan-out 並行執行，單組逾時預算由設定 `fanoutTimeoutMs` 控制（預設 3000）。不先用健康檢查過濾組別，避免剛恢復的組被漏查且無標示。
- 轉發層保留 query string 與 `Content-Type` / `Accept` / `Authorization` header。

## Store：JSON（本機）/ MariaDB（多副本）

- `storeType: "json"`（預設）：本機檔案持久化（atomic rename），單程序開發用；帶 key 建單以程序 mutex 序列化（所有 key 互斥）。舊版 `idemKeys` 格式開啟時自動遷移（無 digest 的舊紀錄以舊語意回放）。
- `storeType: "mariadb"`：共用 MariaDB instance 上的 `coordinator` database（與各組 database 隔離、獨立帳號只授權該 database，見 `deploy/mvp4/init/01-groups.sql`）。三表：`workflow_route(workflow_id PK, group_name, created_at, expires_at)`、`idempotency_key(idem_key PK, digest, state, workflow_id, group_name, created_at, expires_at)`、`group_state(group_name PK, state, updated_at)`。表由 init SQL 建立，Coordinator 啟動時亦 `CREATE TABLE IF NOT EXISTS` 保底。DSN 優先用環境變數 `COORDINATOR_MARIADB_DSN`（密碼不進設定檔），格式為 go-sql-driver/mysql DSN，如 `coordinator:***@tcp(127.0.0.1:3306)/coordinator?parseTime=true`。
- **Round-robin counter** 每副本自有、隨機起始偏移（零協調、零熱點；近似均勻、長期偏差有界）。健康檢查快取每副本自有（2s TTL）。
- **TTL 清理**：route 預設 90 天（`routeTTLDays`）、idem 7 天（`idemTTLDays`），另有 `routeTTLSeconds`/`idemTTLSeconds` 供測試覆寫。背景 job 每 `cleanupIntervalSec`（預設 3600，負值停用）執行，MariaDB 以 advisory lock 搶執行權（多副本只跑一個），分批 DELETE；亦可 `POST /admin/cleanup` 手動觸發。route 過期清除後查詢走 fan-out 回填，不影響正確性。
- 建單成功但寫表失敗回 500 並在錯誤訊息帶 workflowId（fan-out 回填可自癒 route）。

## 設定

```json
{
  "listen": "127.0.0.1:18180",
  "storeType": "mariadb",
  "fanoutTimeoutMs": 3000,
  "createTimeoutMs": 30000,
  "idemLockTimeoutSec": 15,
  "routeTTLDays": 90,
  "idemTTLDays": 7,
  "cleanupIntervalSec": 3600,
  "apiKeys": ["..."],
  "adminAPIKeys": ["..."],
  "groups": [
    {"name": "group-a", "baseURL": "http://127.0.0.1:8181"},
    {"name": "group-b", "baseURL": "http://127.0.0.1:8182"}
  ]
}
```

DSN 以環境變數提供：`COORDINATOR_MARIADB_DSN=... go run ./cmd/coordinator -config coordinator.json`。本機 JSON 模式見 `deploy/mvp2/coordinator.json`（`stateFile`）。

## 設計取捨

- **workflowId → group 對照表**：不用把 group 編進 workflowId（Conductor UUID 無法自訂，改格式影響所有下游）。MVP-4 前 JSON 單程序；現 MariaDB 共用表使副本無狀態，未知 id fan-out 回填讓對照遺失仍可自癒。
- **健康檢查**在建單時即時查每組 `/health`，結果快取 2 秒。不健康/draining/disabled 組被跳過；全部不可用回 503，不把流量送進死組。
- **round-robin**目前等權、每副本隨機偏移。weighted 待容量數據（spec D5）。
- **metadata 同步**採註冊時 fan-out 全部非 disabled 組、任一失敗整體回 502。taskdef POST 與 PUT 更新可重送；workflow def POST 為 create-only，同步既有定義用 PUT，擴組重放則把 workflow def 直接註冊到新組、taskdef 經 Coordinator fan-out。列表合併的 409 漂移偵測是同步正確性的守門員。
- **partial 只用 header**，body 不加欄位，維持 Conductor 原 schema 相容；客戶端必須檢查 `X-Partial` 才知道結果不完整。
- Worker 仍直接 poll 自己那組（group affinity），不經 Coordinator；notify 喚醒帶 groupId，維持這個邊界。
- Advisory lock 持有時間含上游建單延遲（同 key 併發者等待、不同 key 不互斥）；連線池上限 32，帶 key 建單併發度受此約束，量測後再調。

## Real test

- `bash deploy/mvp1/real-test.sh`：兩組 + Coordinator（JSON store），驗證分配均勻、sticky 查詢、idempotency、database 隔離、停一組後流量只去健康組。
- `bash deploy/mvp2/real-test.sh`：兩組各建 10 workflow，驗證 search 分頁聯集/全域排序/conductorGroup、query 篩選 totalHits、metadata 去重與漂移 409、清空對照後未知 id 回填、超限/非法 sort 400、停 group-b 後 partial。
- `bash deploy/mvp4/probe-events.sh`：未驗證事件補測（delay/rate limit/response timeout requeue/慢組逾時/publisher 滿載）+ 容量量測六項，輸出 `MVP4_PROBE_PASS=yes`，結果 JSON 在 `.local/mvp4-probe/results.json`（VM 趨勢值）。結論見 `docs/notify.md`。
- `bash deploy/mvp4/smoke-32122.sh`：Conductor 3.21.22（Maven Central boot jar，sha256 驗證）單組 smoke：建單完成、SCHEDULED 事件、indexPrefix、search。
- `go test ./...`：核心邏輯單元測試（round-robin/draining 跳過、search 合併排序切頁/partial、metadata 去重漂移、idempotency digest/replay、Notify 去重/coalesce/K 輪替/配對/ingest 欄位過濾、worker 退避/jitter）。
- `bash deploy/mvp4/real-test.sh`：Coordinator×2 + Notify×2 + 2 組擴 3 組，驗證多副本均分/跨副本 sticky/停副本不中斷、同 key 併發只建一個、digest 409、unknown quarantine（假上游標明）、drain/disabled、擴組期間建單零失敗、單組故障 partial、全部組停 502、認證分權、TTL 清理、worker TLS+token。輸出 `MVP4_CORE_PASS=yes`。
