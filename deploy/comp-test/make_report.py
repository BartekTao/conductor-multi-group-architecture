#!/usr/bin/env python3
"""Generate the composite test HTML report from .local/comp/results.json."""
import html
import json
import os
import shutil

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
res = json.load(open(os.path.join(ROOT, ".local/comp/results.json")))
assert res.get("pass"), "results.json not passing"

EXPECTED = {
    "1a": "alpha→beta→gamma 順序執行，輸出逐級串接 seed>alpha>beta>gamma",
    "1b": "beta(1s)/gamma(3s) 平行重疊、join 等慢者、總時長≈慢分支",
    "2": "20 workflow 分組 10/10、每 task 恰好執行一次、alpha 雙 instance 都分工",
    "3": "beta 首跑失敗後 retry 成功，workflow 完成",
    "7": "同 Idempotency-Key 重送回同一 workflowId，不重複建單",
    "4": "alpha instance 執行中被 kill，response timeout 後另一 instance 接手完成",
    "5a": "停 Notify 後靠保底 poll 完成，零遺失",
    "5b": "Notify 恢復且 worker 重連後，建單到 alpha 開始為喚醒級延遲",
    "6": "drain group-b 後新單全落 group-a 並完成",
    "8": "跨組 search 找到全部 workflow，來源組標示正確",
}
rows = ""
for sc in res["scenarios"]:
    key = sc["name"].split(" ")[0]
    rows += (f"<tr><td>{html.escape(sc['name'])}</td>"
             f"<td>{html.escape(EXPECTED.get(key, ''))}</td>"
             f"<td>{html.escape(sc['evidence'])}</td>"
             f"<td class='pass'>PASS</td></tr>\n")

tl = res["metrics"]["fork_timeline_ms"]
t0 = min(v[0] for v in tl.values())
span = max(v[1] for v in tl.values()) - t0
labels = {"alpha_ref": "alpha", "beta_ref": "beta（睡1s）",
          "gamma_ref": "gamma（睡3s）", "delta_ref": "delta",
          "epsilon_ref": "epsilon"}
gantt = ""
for ref in ("alpha_ref", "beta_ref", "gamma_ref", "delta_ref", "epsilon_ref"):
    s, e = tl[ref]
    left = (s - t0) / span * 100
    width = max((e - s) / span * 100, 1.5)
    gantt += (f"<div class='g-row'><span class='g-label'>{labels[ref]}</span>"
              f"<div class='g-track'><div class='g-bar' style='left:{left:.1f}%;"
              f"width:{width:.1f}%'></div></div>"
              f"<span class='g-ms'>{(e-s)/1000:.2f}s</span></div>\n")
conc = res["metrics"]["concurrency"]
wake = res["metrics"]["wake_create_to_alpha_start_ms"]

doc = f"""<!DOCTYPE html>
<html lang="zh-TW"><head><meta charset="utf-8">
<title>Conductor 多組綜合測試報告</title>
<style>
body{{font-family:system-ui,-apple-system,"Noto Sans TC",sans-serif;max-width:960px;margin:32px auto;padding:0 20px;line-height:1.65;color:#1a1a1a}}
h1{{font-size:24px}}h2{{font-size:18px;margin-top:28px;border-bottom:2px solid #eee;padding-bottom:4px}}
table{{border-collapse:collapse;width:100%;margin:12px 0;font-size:14px}}
th,td{{border:1px solid #ddd;padding:7px 9px;text-align:left;vertical-align:top}}
th{{background:#f6f6f6}}code{{background:#f2f2f2;padding:1px 5px;border-radius:4px;font-size:13px}}
pre{{background:#111;color:#eee;padding:14px;border-radius:8px;overflow:auto;font-size:13px}}
.verdict{{background:#eef6ee;border-left:4px solid #3a7d44;padding:12px 16px}}
.warn{{background:#fff8e6;border-left:4px solid #d9a400;padding:12px 16px}}
.pass{{color:#2e7d32;font-weight:700;white-space:nowrap}}
.g-row{{display:flex;align-items:center;gap:8px;margin:4px 0;font-size:13px}}
.g-label{{width:110px;text-align:right}}.g-ms{{width:60px}}
.g-track{{position:relative;flex:1;height:16px;background:#f0f0f0;border-radius:3px}}
.g-bar{{position:absolute;top:2px;height:12px;background:#3a7d44;border-radius:3px}}
</style></head><body>
<h1>Conductor 多組綜合測試報告</h1>
<p>2026-12-11 · Conductor 3.21.22 官方 boot jar · VM 變體（MariaDB socket / ES IPv6 / host Java）·
重跑：<code>bash deploy/comp-test/real-test.sh</code> → <code>COMP_PASS=yes</code></p>

<div class="verdict"><strong>結論：綜合情境矩陣全數通過。</strong>
線性與 fork 兩種 workflow 在兩組 Conductor 上由 6 個 worker instance
（5 種 task type、alpha 雙 instance）正確執行；併發 20 workflow 分組
10/10、80 個 task 各執行恰好一次；retry、worker 陣亡接手、Notify 故障保底、
drain、idempotency、跨組 search 皆符合預期。
測試中抓到並修正一個真 bug：Notify 訂閱註冊表只用 workerId 當 key，
同一 worker 訂閱兩組會互相覆蓋（見第 5 節）。</div>

<h2>1. 測試拓撲</h2>
<pre>客戶端 ── Coordinator (18280, MariaDB store, API key)
              │ round-robin / sticky / fan-out search
        ┌─────┴─────┐
   group-a (8281)  group-b (8282)     Conductor 3.21.22 x2
   conductor_group_a / conductor_group_b（同 MariaDB instance）
   ES indexPrefix 隔離 · task_publisher SCHEDULED 事件
              │ HTTP ingest
           Notify (18290/18291) ── Redis Streams ── gRPC stream 喚醒
              │
   workers: alpha-1, alpha-2, beta-1, gamma-1, delta-1, epsilon-1
   （每 instance 訂閱兩組喚醒、poll 兩組；保底 poll 測試設定 8s）</pre>

<h2>2. Workflow 與 Worker 配置</h2>
<table><tr><th>項目</th><th>定義</th></tr>
<tr><td>comp_linear_workflow</td><td><code>alpha → beta → gamma</code>，每步輸出
<code>value&gt;taskType</code> 傳給下一步，逐欄驗證資料流</td></tr>
<tr><td>comp_fork_workflow</td><td><code>alpha → fork(beta,gamma) → join → delta → epsilon</code>
（5 個 SIMPLE task）；beta 睡 1s、gamma 睡 3s 驗證平行與 join</td></tr>
<tr><td>Task types</td><td>comp_alpha/beta/gamma/delta/epsilon，各專屬 worker；
alpha 開 2 instance。definition 帶 ownerEmail（3.21.22 強制）；
alpha responseTimeoutSeconds=15（陣亡接手），beta retryDelaySeconds=2</td></tr>
<tr><td>Worker 介面（測試工具改進）</td><td>設定新增 <code>groups[]</code>：一個 worker
process 對每組各開一條 Notify 訂閱並 poll 每組；handler 依 input 約定
<code>sleepMs/failFirst/value</code> 行為。不改 V1 凍結介面語意</td></tr></table>

<h2>3. 情境矩陣：預期 / 證據 / 判定</h2>
<table><tr><th>情境</th><th>預期</th><th>證據（實測）</th><th>判定</th></tr>
{rows}</table>

<h2>4. Fork 時間軸（Gantt）</h2>
{gantt}
<p>beta 與 gamma 重疊 {res['metrics']['fork_overlap_ms']}ms，證明平行執行；
delta 在 gamma（慢分支）完成後才啟動，join 語意正確。</p>

<h2>5. 測試抓到的 bug：Notify 訂閱註冊表 key 碰撞</h2>
<div class="warn">首跑 fork 分支未重疊（beta 完成後 gamma 才開始）。
根因：Notify 註冊表以 <code>workerId</code> 為 key，同一 worker 對兩組的
第二條訂閱靜默覆蓋第一條，該組事件 matched=0、只能靠保底 poll。
修正：key 改為 <code>workerId + groupId</code>（<code>internal/notify/notify.go</code>），
不改 gRPC 介面。修正後 fork 重疊 {res['metrics']['fork_overlap_ms']}ms，
併發 alpha 雙 instance 分工 {html.escape(str(conc['alpha_split']))}。
這正是綜合測試的價值：單組 worker 測不到多組訂閱碰撞。</div>

<h2>6. 關鍵數字</h2>
<table><tr><th>指標</th><th>實測</th></tr>
<tr><td>併發 20 workflow（10 線性+10 fork）</td>
<td>分組 {html.escape(str(conc['distribution']))}，{conc['simple_tasks']} task
各執行一次，牆鐘 {conc['wall_sec']}s</td></tr>
<tr><td>Notify 恢復後建單→alpha 開始</td><td>{wake}ms</td></tr>
<tr><td>Fork 分支重疊</td><td>{res['metrics']['fork_overlap_ms']}ms</td></tr></table>

<h2>7. 限制與說明</h2>
<ul>
<li>VM 變體數字為趨勢值，非容量承諾；保底 poll 測試縮短為 8s（生產 30–60s）。</li>
<li>Worker 同時 poll 兩組是測試部署方式；生產若採 worker group affinity，
每組需各自的 worker pool（或 poll 聚合），本次未測該拓撲。</li>
<li>單 Coordinator / 單 Notify 副本（多副本已在 MVP-4 驗證，本次不重測）。</li>
<li>alpha responseTimeout 設 15s 加速陣亡接手驗證；生產值依 task 特性調整。</li>
</ul>
</body></html>
"""
out = os.path.join(ROOT, "reports/comp-test-report.html")
open(out, "w").write(doc)
dest_dir = os.path.expanduser("~/workspace/your_files/conductor-comp-test-bao-gao")
os.makedirs(dest_dir, exist_ok=True)
shutil.copy(out, os.path.join(dest_dir, "conductor-comp-test-bao-gao.html"))
print("report written:", out)
