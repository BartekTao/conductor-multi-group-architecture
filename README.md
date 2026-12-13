# Conductor 多組架構（水平擴展）

## 結論先行

把 Conductor 3.21.22 從單組改成**多組獨立 Conductor**：每組在同一個 MariaDB instance 上有自己的 database（queue + DB，例如 `conductor_group_a`），並有自己的 Elasticsearch index（search），前面用 Coordinator gateway 統一入口、後面用 Redis + notify 喚醒 worker。目標是靠「加組」水平擴展，而不是把單組做大。

## 架構一覽

```text
Client / 上游系統
        │
        ▼
┌──────────────────┐   create workflow：round-robin 選健康組
│ Coordinator      │   帶 workflowId：直送原組（sticky）
│ gateways（Go）    │   跨組查詢：fan-out 全部組並合併結果
└───┬────┬────┬────┘
    ▼    ▼    ▼
 Group A Group B Group C     每組 = Conductor 3.21.22
    │    │    │                 + MariaDB database（同 instance、每組獨立 schema）
    │    │    │                 + Elasticsearch（search）
    └────┴────┴── task status event
                  │
                  ▼
               Redis ──► Notify（Go）──gRPC stream──► Worker（被喚醒才 poll）
```

- **Coordinator**：處理所有流量；知道請求該去哪一組，或應該呼叫全部組並組合結果。Create workflow 使用輪詢（round-robin）。
- **Notify**：註冊 Redis 的 task status event；低任務量的 worker 用 gRPC stream 連在 notify 上接收喚醒，不用一直空 poll。
- 每組獨立 database / queue / search index；MariaDB 為同 instance 多 database（已接受資源競爭與共同故障域取捨，靠獨立帳號權限、連線池上限與監控隔離）。在途 workflow 不跨組搬移。

## MVP 階梯（real test 為主軸）

| 階梯 | 範圍 | 過關條件（真實啟動驗證） |
|---|---|---|
| MVP-0 | 單組 Conductor + MariaDB + ES | 服務真實啟動；註冊 workflow/task；啟動 workflow；worker poll 完成 task；查狀態與 search 命中 |
| MVP-1 | 兩組 + Coordinator | round-robin 建單分散兩組；查詢/signal 直送原組 |
| MVP-2 | fan-out 合併 | 跨組搜尋與 metadata 合併；逾時與部分失敗語意明確 |
| MVP-3 | Redis + notify 喚醒 | 空 poll 大幅下降；停 Redis/notify 一段時間零遺失（保底 poll） |
| MVP-4 | 穩定性 | 單組故障、擴組 ramp、drain；第一版穩定後補單元測試 |

詳見 [docs/roadmap.md](docs/roadmap.md)。

## 開發原則

- **Real test 為主軸**：從小 MVP 逐漸放進完整功能；每一步都真實啟動服務、真實測試。
- **第一版穩定才補單元測試**，不在探索期被測試綁住。
- **Go 語言**（Coordinator、Notify、worker 範例），維持良好 coding style，不過度設計。
- **回報用 HTML top-down 報告**：結論先行 → 狀態 → 測試證據 → 問題與下一步，快速閱讀、易於理解。

詳見 [docs/development.md](docs/development.md) 與 [docs/architecture.md](docs/architecture.md)。

## macOS 本機執行

Docker Desktop 環境可使用 [本機驗證入口](deploy/local/README.md)：
安裝 Go 後，執行 `python3 deploy/local/download-runtime.py` 下載專案內的 Java 21
與 Conductor，再執行 `bash deploy/local/real-test.sh` 跑兩組完整綜合測試。
測試結束會清理測試服務，結果與日誌留在 `.local/`。

## 目前狀態

- 架構設計空間已完成（Coordinator + notify 版本）。
- MVP-0 已通過（MariaDB DB+queue、ES search 全流程）；MVP-1 已通過（兩組 + Go Coordinator round-robin、sticky、idempotency、database 隔離、停組切流），見 reports/mvp1-report.html；MVP-2 已通過（跨組 fan-out 合併：search 全域排序分頁、metadata 去重/漂移 409、未知 id 回填、partial header），見 reports/mvp2-report.html；MVP-3 已通過（Redis Streams + Notify gRPC 喚醒），見 reports/mvp3-report.html；MVP-4 已通過（Coordinator/Notify 多副本、MariaDB 對照表、idempotency advisory lock+digest+unknown 409、drain/擴組、認證/TLS、容量量測、未驗證事件補測、3.21.22 boot jar smoke、核心單元測試），見 reports/mvp4-report.html。注意 ES 每組隔離須用 `conductor.elasticsearch.indexPrefix`，官方範例的 `indexName` 被忽略。
- 既有 private notify / shard 專案整合分析已完成、暫緩整合（private 程式碼不進公開 repo）。
- **V1 已凍結（2026-12-11）**：Conductor 3.21.22 為驗證基準，MVP-0～4 已用官方 3.21.22 boot jar 全鏈重跑通過（`bash deploy/v1-32122/full-chain.sh`）；凍結介面清單與 3.22.0 差異見 [docs/v1-freeze.md](docs/v1-freeze.md)，報告見 reports/v1-32122-report.html。注意 3.21.22 強制 definition 帶 `ownerEmail`。綜合測試（線性三 task + fork 五 task、6 worker instance、20 併發）全過並修 Notify 多組訂閱 key 碰撞，驗證基準更新為 commit `2121545`、tag `v1.0.1`，見 docs/v1-freeze.md 補遺與 reports/comp-test-report.html（`bash deploy/comp-test/real-test.sh`）。
