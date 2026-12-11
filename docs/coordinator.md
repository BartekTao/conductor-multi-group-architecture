# Coordinator（MVP-1 + MVP-2）

## 結論先行

Go 實作的 Coordinator gateway：create workflow 在健康組間 round-robin、workflow 查詢依對照表 sticky 直送原組、metadata 註冊 fan-out 到所有組、建單以 `Idempotency-Key` 防重送。MVP-2 加入跨組 fan-out 合併：search 全域排序分頁、metadata 列表去重、partial result header、未知 workflowId fan-out 查找並回填對照表。

## 介面

| 路由 | 行為 |
|---|---|
| `GET /health` | 回報每組健康狀態；任一組不健康回 503 |
| `POST /api/metadata/taskdefs` | fan-out 到所有組，全部成功才回 200 |
| `POST /api/metadata/workflow` | fan-out 到所有組，全部成功才回 200 |
| `GET /api/metadata/taskdefs` | fan-out 合併去重（依 name）；內容漂移回 409 |
| `GET /api/metadata/workflow` | fan-out 合併去重（依 name+version）；內容漂移回 409 |
| `POST /api/workflow/{name}` | round-robin 選健康組建單；回傳 workflowId，`X-Conductor-Group` 標示落點組 |
| `GET /api/workflow/search` | 跨組 search 合併（見下） |
| `GET /api/workflow/{id}` | 依對照表直送原組；未知 id fan-out 查找並回填，全部 404 才回 404 |

建單可帶 `Idempotency-Key` header：重送同 key 回傳原 workflowId 與原組（`X-Idempotent-Replay: true`），不會在另一組重複建單。

### 跨組 search（MVP-2）

`GET /api/workflow/search?start&size&sort&query&freeText`（參數同 Conductor）：

- 並行 fan-out 全部組，每組改寫為 `start=0&size=start+size`（over-fetch），其餘參數原樣轉發；合併後全域排序再切 `[start, start+size)`。直接把同一頁丟給每組會漏/重，不可。
- `sort` 白名單 `startTime` / `endTime` / `updateTime`（`:ASC` / `:DESC`，預設 `startTime:DESC`），tie-breaker 為 workflowId；白名單外回 400。
- `start+size > 1000` 回 400（deep pagination 成本 O(start+size)/組，先擋；cursor/search_after 之後再評估）。
- 回應 `{totalHits, results[]}`：`totalHits` 為各組總和，每筆加 `conductorGroup` 標示來源組。
- 部分組失敗：200 + `X-Partial: true` + `X-Failed-Groups: group-b`，body 維持原 schema；全部失敗回 502。

### Metadata 列表與 partial 語意（MVP-2）

- 列表 fan-out 後去重：workflow 依 `name+version`、taskdef 依 `name`；比較內容時忽略 `createTime`/`updateTime`（各組註冊時間不同）。
- 同 key 內容不一致代表 metadata 同步漂移：回 409，body 列出衝突 key 與組別，不默默選一份。
- 部分組失敗同 search：200 + partial header；全部失敗 502。
- 未知 workflowId 查找：任一組 200 即回傳並回填對照表（self-healing）；全部 404 才 404；部分失敗且無命中回 502（不誤報不存在）。
- Fan-out 並行執行，單組逾時預算由設定 `fanoutTimeoutMs` 控制（預設 3000）。不先用健康檢查過濾組別，避免剛恢復的組被漏查且無標示。
- 轉發層保留 query string 與 `Content-Type` / `Accept` / `Authorization` header。

## 設定

見 `deploy/mvp2/coordinator.json`：`listen`、`stateFile`、`fanoutTimeoutMs`（選填，預設 3000）、`groups[]`（`name`、`baseURL`）。

```bash
go run ./cmd/coordinator -config deploy/mvp2/coordinator.json
```

## 設計取捨

- **workflowId → group 對照表**先用本機 JSON 檔持久化（atomic rename 寫入）。取捨：單一 Coordinator 程序可運作、重啟不遺失；多副本 Coordinator 前必須換成共享儲存（如 MariaDB 表），否則各副本對照表不一致。替代方案是把 group 編進 workflowId，但 Conductor 產生的 UUID 無法自訂，改 ID 格式會影響所有下游，因此不用。MVP-2 的未知 id fan-out 回填讓對照遺失可自癒，但不取代共享儲存。
- **健康檢查**在建單時即時查每組 `/health`，結果快取 2 秒。不健康組被跳過，其餘組維持輪詢順序；全部不健康回 503，不把流量送進死組。
- **round-robin**目前等權。組別容量不同或 drain 時需要加權/權重調整，留待 MVP-4 穩定性階段依量測再加，不過度設計。
- **metadata 同步**採註冊時 fan-out 全部組、任一失敗整體回 502。註冊是 upsert，重送安全；新組加入時需重放既有 definition，擴組 playbook 在 MVP-4 處理。列表合併的 409 漂移偵測是同步正確性的守門員。
- **partial 只用 header**，body 不加欄位，維持 Conductor 原 schema 相容；客戶端必須檢查 `X-Partial` 才知道結果不完整。
- Worker 仍直接 poll 自己那組（group affinity），不經 Coordinator；MVP-3 的 notify 喚醒會帶 groupId，維持這個邊界。

## Real test

- `bash deploy/mvp1/real-test.sh`：兩組 + Coordinator，驗證分配均勻、sticky 查詢、idempotency、database 隔離、停一組後流量只去健康組。
- `bash deploy/mvp2/real-test.sh`：兩組各建 10 workflow，驗證 search 分頁聯集/全域排序/conductorGroup、query 篩選 totalHits、metadata 去重與漂移 409、清空對照後未知 id 回填、超限/非法 sort 400、停 group-b 後 partial。
