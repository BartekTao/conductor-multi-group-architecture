# macOS / Docker 本機驗證

此入口沿用 `deploy/comp-test/test_comp.py`，啟動兩組 Conductor 3.21.22、
Coordinator、Notify 與六個 worker，執行既有綜合測試。基礎服務透過 Docker
Compose 執行，改用 TCP 連接 MariaDB，適用 Docker Desktop 的虛擬機網路。

需求：Go >= 1.23、Python >= 3.12、curl、Docker Compose 與運作中的 Docker 引擎。
Java 21 由下載工具放在專案 `.local/tools/java21`，不修改系統 Java。

從專案根目錄執行：

```sh
python3 deploy/local/download-runtime.py
go test ./...
go vet ./...
bash deploy/local/real-test.sh
```

下載工具核對 Java 官方 SHA-256 與固定版本 JAR 的 SHA-256。
也可透過 `JAVA=/path/to/java`、`GO=/path/to/go` 指定工具。

測試使用本機 port：13308、16381、19202、8281、8282、18280、18290、18291。
MariaDB、Redis 與 Elasticsearch 僅發布到 `127.0.0.1`；帳密為本機測試用途。
請勿同時執行兩次本測試或原本的 composite 測試。

測試完成會停止測試服務並刪除 Compose 專案 `conductor-local-check` 的測試資料。
映像與下載的 runtime 保留供重跑使用。結果及日誌保留於：

- `.local/local-comp/results.json`
- `.local/local-comp-logs/comp.log`
- `.local/local-comp-logs/conductor-group-a.log` 與 `conductor-group-b.log`

原有 `deploy/mvp*` 與 `deploy/v1-32122/full-chain.sh` 仍為 Linux VM / Podman 入口。
