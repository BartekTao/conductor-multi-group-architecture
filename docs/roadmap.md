# Roadmap：MVP 階梯與待辦

## 結論先行

五階 MVP，每階真實啟動、真實測試、過關才進下一階。

## MVP-0：單組最小閉環

- [x] 驗證 Conductor 3.21.22 MariaDB persistence/queue 支援完整度（原始碼 + 真實啟動）
- [x] Podman 真實啟動 Conductor + MariaDB + Elasticsearch
- [x] 註冊最小 task / workflow definition
- [x] 啟動 workflow，worker poll 並完成 task
- [x] 查詢 workflow 狀態為 COMPLETED，search 能命中
- [x] 啟動腳本與設定進 repo，HTML top-down 報告

**過關條件**：上述全部以真實服務完成，證據可重現。若 MariaDB queue 不支援，記錄證據並提出替代（Redis queue 或補 queue DAO），不假裝成功。

## MVP-1：兩組 + Coordinator 基本路由

- [x] 兩組 Conductor（同一個 MariaDB instance、每組獨立 database 如 `conductor_group_a`/`conductor_group_b` + 各自 ES index，不同 port）
- [x] Coordinator（Go）：create workflow round-robin、帶 workflowId 直送原組
- [x] definition 同步到兩組
- [x] 建單 idempotency

**過關條件**：連續建單分散兩組；查詢/signal/terminate 命中原組；重試不重複建單。

## MVP-2：fan-out 合併

- [x] 跨組 search 合併（排序/分頁語意）
- [x] metadata 列表合併
- [x] 逾時與部分失敗（partial result）語意

**過關條件**：停掉一組時查詢仍回傳其餘組結果並標示 partial；合併結果順序正確。

**結果（2026-12-11 通過）**：兩組各建 10 workflow，search size=5 四頁聯集 20 不重複、全域排序正確、conductorGroup 一致；metadata 去重、漂移 409；空對照重啟後未知 id fan-out 回填；停 group-b 後 partial 只回 group-a。證據見 reports/mvp2-report.html，重跑 `bash deploy/mvp2/real-test.sh`。發現 ES 每組隔離須用 `conductor.elasticsearch.indexPrefix`（`indexName` 在 3.22.0 被忽略，MVP-1 腳本已修正）。

## MVP-3：Redis + notify 喚醒

- [x] task status event 進 Redis
- [x] Notify（Go）訂閱 event，gRPC stream 喚醒 worker
- [x] worker 保底 poll + 重連先 poll
- [x] 防 thundering herd

**過關條件**：低任務量下空 poll 大幅下降；停 Redis/notify 10 分鐘期間任務零遺失、恢復後正常完成。

**結果（2026-12-11 通過）**：Conductor 純設定 task_publisher（A1，見 #4）→ Notify ingest → Redis Streams → gRPC 喚醒 K=3；idle 10s 只 poll 1 次、喚醒完成 0.6–1.6s、group/domain 隔離、retry 短重 poll、停 Notify/Redis 保底零遺失且恢復喚醒、stream pending 重播。證據見 reports/mvp3-report.html，重跑 `bash deploy/mvp3/real-test.sh`。

## MVP-4：穩定性與 V1

- [x] 單組故障演練、擴組 ramp、drain
- [x] 容量與資源用量量測（VM 趨勢值）
- [x] 第一版穩定後補單元測試（16 個，go test 全過）
- [x] 對照既有 notify / shard Go 專案（分析完成，整合暫緩，private 程式碼不進公開 repo）
- [x] 3.21.22 全鏈對照（MVP-0～4 boot jar 重跑全過）→ V1 凍結，見 docs/v1-freeze.md
- [x] 綜合測試（線性/fork workflow、6 worker instance、併發/retry/worker kill/Notify 故障/drain）全過，修 Notify 多組訂閱 key 碰撞；基準 commit `2121545`、tag `v1.0.1`，見 docs/v1-freeze.md 補遺

**過關條件**：故障情境下其他組照常接單完成；擴組不影響在途 workflow。
