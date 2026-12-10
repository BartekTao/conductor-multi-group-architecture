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
5. **HTML top-down 回報**
   - 格式：結論先行 → 狀態 → 測試證據（指令與關鍵輸出）→ 問題與下一步。
   - 快速閱讀、易於理解；證據要可重現（附啟動腳本與指令）。

## 本機 / VM 測試環境注意

- 容器用 Podman，限制：`--network host`、storage 放在 home、`keyring=false`。
- 記憶體約 7.8 GiB：ES heap 與 Conductor JVM heap 都要壓小，多組測試用不同 host port 區分。
- 服務啟動腳本與設定都進 repo（`deploy/`），確保可重現。
