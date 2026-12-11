# 開發方法

## 結論先行

Real test 為主軸、從小 MVP 長大、第一版穩定才補單元測試；Go、好 style、不過度設計；HTML top-down 回報。

## 原則

1. **Real test 為主軸**
   - 真實啟動整套服務（Conductor、MariaDB、ES、Redis、Coordinator、Notify），用真實請求與資料驗證。
   - 主動做真故障演練（停組、停 Redis/notify、斷線重連），不用 mock 代替關鍵路徑。
   - 每個 MVP 階梯有明確過關條件，過關才往下一階。
2. **從小 MVP 逐漸放進完整功能**
   - 先跑通最小閉環，再加路由、合併、喚醒、穩定性。
   - 刻意延後的功能寫進 roadmap，不先做。
3. **第一版穩定才補單元測試**
   - 探索期以 real test 快速驗證假設；V1 穩定後補齊核心邏輯單元測試（路由決策、合併排序、喚醒去重等）。
4. **Go + 良好 coding style**
   - Coordinator、Notify、worker 範例一律 Go。
   - 小而清楚的 package、明確錯誤處理、不過度抽象；需要時才加介面。
5. **HTML top-down 工程報告**
   - 格式：結論先行 → 狀態 → 測試證據（指令與關鍵輸出）→ 問題與下一步。
   - 快速閱讀、易於理解；證據要可重現（附啟動腳本與指令）。
   - 工程風格：表格與程式碼區塊呈現介面，章節編號、目錄先行；範例以 real test 實際請求/回應為準。

## 工程報告模板（必備章節）

每份 MVP 報告（HTML，存 `reports/` 並同步交付）依序包含下列章節，缺一不可；內容以實際實作與 real test 證據為準，未實作的介面明確標示，不杜撰。

1. **結論**：通過/未通過、關鍵數字、重跑指令、對應 issue/commit。
2. **系統拓撲**：元件圖（文字圖即可）+ 元件表（位址、隔離方式、版本）。
3. **關鍵介面設計**（必備，工程報告核心）：
   - API 端點總表：method/path、用途、請求、回應、錯誤碼。
   - Header / 訊息欄位語意表（如 `Idempotency-Key`、`X-Conductor-Group`；gRPC 則列 message 欄位）。
   - 請求/回應範例（real test 實際使用）。
   - 設定檔 schema：範例 + 欄位表（型別、必填、驗證規則）。
   - 內部型別與儲存 schema（Go struct、狀態檔/DB 表格式、方法語意）。
   - 核心流程時序（create / sticky / fan-out / 喚醒等，含失敗分支）。
   - 併發與持久化（鎖、atomic 操作、持久化方式與遺失語意）。
   - 錯誤與 partial failure 語意表（情境 → 回應 → 系統狀態/客戶端應對）。
4. **設計取捨與限制**：決策表（決策、取捨、演進時機）+ 已知限制清單（未實作明說）。
5. **測試證據對照表**：每個介面/行為對應 real test 證據與結果；未覆蓋項標示「未驗證」。
6. **未解問題與下一步**：版本/環境變體、下一 MVP 範圍與待決策事項。

## 本機 / VM 測試環境注意

- 容器用 Podman，限制：`--network host`、storage 放在 home、`keyring=false`。
- 記憶體約 7.8 GiB：ES heap 與 Conductor JVM heap 都要壓小，多組測試用不同 host port 區分。
- 服務啟動腳本與設定都進 repo（`deploy/`），確保可重現。
