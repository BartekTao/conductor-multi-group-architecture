# Coordinator（MVP-1）

## 結論先行

Go 實作的最小 Coordinator gateway：create workflow 在健康組間 round-robin、workflow 查詢依對照表 sticky 直送原組、metadata 註冊 fan-out 到所有組、建單以 `Idempotency-Key` 防重送。跨組 search fan-out/merge 是 MVP-2，本階不做。

## 介面

| 路由 | 行為 |
|---|---|
| `GET /health` | 回報每組健康狀態；任一組不健康回 503 |
| `POST /api/metadata/taskdefs` | fan-out 到所有組，全部成功才回 200 |
| `POST /api/metadata/workflow` | fan-out 到所有組，全部成功才回 200 |
| `POST /api/workflow/{name}` | round-robin 選健康組建單；回傳 workflowId，`X-Conductor-Group` 標示落點組 |
| `GET /api/workflow/{id}` | 依對照表直送原組；未知 id 回 404 |

建單可帶 `Idempotency-Key` header：重送同 key 回傳原 workflowId 與原組（`X-Idempotent-Replay: true`），不會在另一組重複建單。

## 設定

見 `deploy/mvp1/coordinator.json`：`listen`、`stateFile`、`groups[]`（`name`、`baseURL`）。

```bash
go run ./cmd/coordinator -config deploy/mvp1/coordinator.json
```

## 設計取捨

- **workflowId → group 對照表**先用本機 JSON 檔持久化（atomic rename 寫入）。取捨：單一 Coordinator 程序可運作、重啟不遺失；多副本 Coordinator 前必須換成共享儲存（如 MariaDB 表），否則各副本對照表不一致。替代方案是把 group 編進 workflowId，但 Conductor 產生的 UUID 無法自訂，改 ID 格式會影響所有下游，因此不用。
- **健康檢查**在建單時即時查每組 `/health`，結果快取 2 秒。不健康組被跳過，其餘組維持輪詢順序；全部不健康回 503，不把流量送進死組。
- **round-robin**目前等權。組別容量不同或 drain 時需要加權/權重調整，留待 MVP-4 穩定性階段依量測再加，不過度設計。
- **metadata 同步**採註冊時 fan-out 全部組、任一失敗整體回 502。註冊是 upsert，重送安全；新組加入時需重放既有 definition，擴組 playbook 在 MVP-4 處理。
- Worker 仍直接 poll 自己那組（group affinity），不經 Coordinator；MVP-3 的 notify 喚醒會帶 groupId，維持這個邊界。

## Real test

`bash deploy/mvp1/real-test.sh`：真實啟動 MariaDB（同 instance、兩 database）+ ES（每組一 index）+ 兩組 Conductor + Coordinator，驗證分配均勻、sticky 查詢、idempotency、database 隔離、停一組後流量只去健康組。
