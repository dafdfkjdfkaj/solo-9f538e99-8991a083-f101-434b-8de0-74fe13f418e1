#!/usr/bin/env python3
"""fd 对账按钮的 HTTP 端到端自测（模拟人在原演练页点“开始对账”）。

前置：tests/run_integration.sh 已拉起 receiver(9000) + Flask 网页(8000)。
也可用 WEB_BASE 指向其它已运行的网页（其背后 receiver 需带本次新增的
/reconcile 控制指令与未登记孤儿样例）。

验收：
  1) 把 receiver 真实推到 fd 满额（spare=0）；
  2) POST /api/reconcile 返回同一时点快照：清单行数=实测总数=限额，
     实测/账本/匹配/未登记计数恒等，每行 fd+内核指向+登记用途完整；
  3) 设备行数、诊断行数与 status.json 账本计数一致；
  4) 自带的“已打开但未登记诊断文件样例”被标为 unregistered；
  5) 满额对账后，网页所有在页设备批量上报仍 100% 收到 ACK（对账只读、不动句柄）；
  6) 设备重连 / 诊断文件开关造成同号复用时，新快照把编号归到新对象，
     旧设备号/旧文件不残留归属；并统计是否真实观察到同号不同 inode。

结果写入 test-results/reconcile-web.json。
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request

BASE = os.environ.get("WEB_BASE", "http://127.0.0.1:8000")
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

checks: list[tuple[str, bool, dict]] = []


def check(name: str, ok: bool, detail: dict) -> bool:
    checks.append((name, bool(ok), detail))
    print(("PASS" if ok else "FAIL"), name,
          json.dumps(detail, ensure_ascii=False)[:300])
    return bool(ok)


def call(method: str, path: str, body=None, timeout: float = 30.0):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data,
        headers={"Content-Type": "application/json"}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        # 409 等也带 JSON 体（对账重试失败时），交给断言处理
        try:
            return json.load(e)
        except Exception:
            raise


def status() -> dict:
    return call("GET", "/api/status", timeout=10)


def wait_status(predicate, timeout: float = 8.0) -> dict:
    t0 = time.time()
    last = {}
    while time.time() - t0 < timeout:
        last = status()
        if predicate(last):
            return last
        time.sleep(0.15)
    return last


def reconcile(tries: int = 4) -> dict:
    r = call("POST", "/api/reconcile", {"tries": tries}, timeout=40)
    if not r.get("ok"):
        return {"_http_ok": False, **r}
    snap = r["reconcile"]
    snap["_http_attempts"] = r.get("attempts")
    return snap


def free_diag_slots(target_spare: int = 2, max_closes: int = 4) -> dict:
    """关诊断文件腾出名额；满额门控下新连接会在 backlog 排队，关文件后
    接收端会先把队列里已超时关闭的陈旧连接 accept 后按 EOF 清掉。"""
    stx = status()
    closes = 0
    while stx.get("spare_slots", 0) < target_spare and closes < max_closes:
        call("POST", "/api/diag/close", timeout=15)
        closes += 1
        time.sleep(0.35)
        stx = status()
    # 给主循环几个 select 节拍排空 backlog 里的陈旧连接（EOF 后立即销账）
    time.sleep(1.0)
    return stx


def open_page_device_with_retry(retries: int = 3):
    """通过页面 API 建 1 条设备，满额/队列残留时配合腾位重试。"""
    last = {}
    for attempt in range(retries):
        last = call("POST", "/api/devices/open", {"count": 1}, timeout=15)
        if last.get("opened"):
            return last["opened"][0], last
        free_diag_slots(target_spare=1, max_closes=2)
    return None, last


def wait_device_gone(device_id: str, timeout: float = 4.0) -> bool:
    t0 = time.time()
    while time.time() - t0 < timeout:
        snap = reconcile(tries=2)
        if not any(device_id in (r.get("purpose") or "") for r in snap.get("rows", [])):
            return True
        time.sleep(0.25)
    return False


def main() -> int:
    failures = 0
    st = wait_status(lambda s: s.get("available") is not False and "pid" in s,
                     timeout=15)
    if "pid" not in st:
        print("FATAL: 网页/接收进程状态不可用:", json.dumps(st, ensure_ascii=False)[:300])
        return 2
    limit = int(st["fd_limit"])
    print(f"目标栈: {BASE} receiver pid={st['pid']} fd_limit={limit} "
          f"diag_init 当前 diag_open={st.get('diag_open')}")

    # ---- 1) 推到满额：补建若干设备，再用诊断文件吃掉剩余名额 ---------------
    opened = call("POST", "/api/devices/open", {"count": 6}, timeout=30)
    check("准备：补建 6 条页面样例连接（允许满额拒连，仅记录）",
          isinstance(opened.get("opened"), list),
          {"opened": len(opened.get("opened", [])),
           "failed": len(opened.get("failed", []))})

    for _ in range(24):
        st = status()
        if st.get("spare_slots") == 0:
            break
        call("POST", "/api/diag/open", timeout=15)
        time.sleep(0.2)
    st = wait_status(lambda s: s.get("spare_slots") == 0, timeout=6)
    full_ok = (st.get("spare_slots") == 0 and st.get("open_fds") == limit)
    if not check("1-真实推到 fd 满额（spare=0 且 open_fds=限额）", full_ok,
                 {k: st.get(k) for k in
                  ("open_fds", "fd_limit", "spare_slots", "devices",
                   "diag_open", "reserve_held", "pid")}):
        failures += 1

    # ---- 2) 第一次满额对账 ------------------------------------------------
    snap = reconcile()
    if snap.get("_http_ok") is False:
        check("2-对账 API 返回一致快照", False,
              {"error": snap.get("error"), "reasons": snap.get("inconsistent_reasons")})
        return 1
    rows = snap.get("rows", [])
    check("2a-快照一致性闸门通过", snap.get("consistent") is True,
          {"consistent": snap.get("consistent"), "reasons": snap.get("reasons"),
           "http_attempts": snap.get("_http_attempts")})

    identity_ok = (
        snap.get("actual_total") == len(rows)
        and snap.get("actual_total") == limit
        and snap.get("actual_total") == snap.get("registered_total")
        + snap.get("unregistered_total")
        and snap.get("ledger_total") == snap.get("registered_total")
        + len(snap.get("ledger_unresolved", []))
        and all((snap.get("counts") or {}).values())
    )
    check("2b-清单行数=实测总数=限额，三类计数同一时点恒等", identity_ok,
          {"actual_total": snap.get("actual_total"),
           "ledger_total": snap.get("ledger_total"),
           "registered_total": snap.get("registered_total"),
           "unregistered_total": snap.get("unregistered_total"),
           "ledger_unresolved": len(snap.get("ledger_unresolved", [])),
           "counts": snap.get("counts"),
           "rows_len": len(rows)})
    if not identity_ok:
        failures += 1

    field_bad = [r for r in rows
                 if not isinstance(r.get("fd"), int)
                 or not r.get("kernel_target")
                 or (r.get("registered") and not r.get("purpose"))
                 or (r.get("registered") and r.get("inode") is None)]
    check("2c-每行都有 fd 编号/内核指向/inode，登记行有用途", not field_bad,
          {"bad_rows": field_bad[:3], "row_sample": rows[:2]})
    if field_bad:
        failures += 1

    st2 = status()
    dev_rows = [r for r in rows if r.get("kind") == "device_conn"]
    diag_rows = [r for r in rows if r.get("kind") == "diag_file"]
    std_rows = [r for r in rows if r.get("kind") == "stdio"]
    ledger_cross_ok = (
        len(dev_rows) == st2.get("devices")
        and len(diag_rows) == st2.get("diag_open")
        and len(std_rows) == 3
        and snap.get("pid") == st2.get("pid")
        and snap.get("req_id")
        and snap.get("ts", 0) > 0
    )
    check("2d-对账账本行数与 status 账本计数（设备/诊断/标准流/PID）对应",
          ledger_cross_ok,
          {"snap_device_rows": len(dev_rows), "status_devices": st2.get("devices"),
           "snap_diag_rows": len(diag_rows), "status_diag": st2.get("diag_open"),
           "stdio_rows": len(std_rows), "snap_pid": snap.get("pid"),
           "status_pid": st2.get("pid"), "req_id": snap.get("req_id")})
    if not ledger_cross_ok:
        failures += 1

    orphan_rows = [r for r in rows
                   if not r.get("registered")
                   and "diag-orphan-unregistered.log" in r.get("kernel_target", "")]
    orphan_ok = (len(orphan_rows) == 1
                 and orphan_rows[0].get("status") == "unregistered")
    check("2e-自带「已打开但未登记诊断文件样例」被逐项标出", orphan_ok,
          {"orphan_rows": [{"fd": r["fd"], "target": r["kernel_target"],
                            "status": r["status"], "note": r.get("note")}
                           for r in orphan_rows],
           "all_unregistered": [{"fd": r["fd"], "target": r["kernel_target"],
                                 "status": r["status"]}
                                for r in rows if not r.get("registered")]})
    if not orphan_ok:
        failures += 1

    # 快照按 fd 升序、编号都在限额内
    fds = [r["fd"] for r in rows]
    check("2f-清单按 fd 升序且编号在 [0,limit)", fds == sorted(fds)
          and all(0 <= f < limit for f in fds), {"fds": fds})

    # ---- 3) 对账只读：满额时所有在页设备照常上报并收到 ACK --------------
    b = call("POST", "/api/devices/readings/broadcast",
             {"voltage": 221.7}, timeout=60)
    broadcast_ok = bool(b.get("ok")) and b.get("ok_count") == b.get("total") \
        and b.get("total", 0) > 0
    check("3-满额对账后在用句柄保持打开，全部设备批量上报收到 ACK", broadcast_ok,
          {"ok_count": b.get("ok_count"), "total": b.get("total"),
           "failures": [x for x in b.get("results", []) if not x.get("ok")][:3]})
    if not broadcast_ok:
        failures += 1

    # ---- 4) 设备重连同号复用：先腾名额，D1 对账 -> 断开销账 -> D2 -> 再对账 -
    free_st = free_diag_slots(target_spare=2)
    d1, op1 = open_page_device_with_retry()
    if d1 is None:
        check("4-设备重连同号复用（腾位后仍无法建立 D1）", False,
              {"op1": op1, "status_after_free": {k: free_st.get(k) for k in
               ("open_fds", "spare_slots", "devices", "diag_open", "reserve_held")}})
        failures += 1
    else:
        s1 = reconcile()
        row1 = next((x for x in s1.get("rows", [])
                     if d1 in (x.get("purpose") or "")), None)
        if row1 is None:
            check("4a-新设备 D1 在对账清单中有登记行", False, {"d1": d1,
                  "consistent": s1.get("consistent"), "reasons": s1.get("reasons")})
            failures += 1
        else:
            fd1, ino1 = row1["fd"], row1["inode"]
            call("POST", f"/api/devices/{d1}/close", timeout=10)
            gone = wait_device_gone(d1)  # 等接收端 EOF 销账，避免拿旧快照比编号

            d2, op2 = open_page_device_with_retry()
            s2 = reconcile()
            row2 = next((x for x in s2.get("rows", [])
                         if d2 and d2 in (x.get("purpose") or "")), None)
            ok4 = (gone and d2 is not None and s2.get("consistent") is True
                   and row2 is not None and row2.get("registered")
                   and d2 in (row2.get("purpose") or "")
                   and not any(d1 in (x.get("purpose") or "")
                               for x in s2.get("rows", [])))
            detail4 = {"d1": d1, "d2": d2, "d1_gone_from_ledger": gone,
                       "fd1": fd1, "ino1": ino1,
                       "row2": None if row2 is None else
                       {"fd": row2["fd"], "inode": row2["inode"],
                        "target": row2["kernel_target"], "purpose": row2["purpose"]},
                       "same_fd_number": row2 is not None and row2["fd"] == fd1,
                       "inode_changed": row2 is not None and row2["inode"] != ino1,
                       "reasons": s2.get("reasons")}
            if row2 is not None and row2["fd"] == fd1:
                detail4["assertion"] = "同号复用：新行 inode 不同且用途是 D2，未归 D1"
                ok4 = ok4 and row2["inode"] != ino1
            check("4-设备重连同号复用后归属新设备、旧号销账", ok4, detail4)
            if not ok4:
                failures += 1

    # ---- 5) 诊断文件开关同号复用循环 --------------------------------------
    # 当前可能满额，先关一个诊断腾出名额，保证后续 open 一定成功
    call("POST", "/api/diag/close", timeout=15)
    time.sleep(0.3)
    reuse_seen = False
    rounds = []
    diag_round_ok = True
    for i in range(3):
        oa = call("POST", "/api/diag/open", timeout=15)
        pa = (oa.get("status") or {}).get("last_diag_path")
        sa = reconcile()
        ra = next((x for x in sa.get("rows", [])
                   if x.get("kernel_target") == pa), None)
        if not (ra and ra.get("registered") and os.path.basename(pa or "")
                in (ra.get("purpose") or "")):
            diag_round_ok = False
            rounds.append({"round": i, "phase": "open-A", "path": pa,
                           "row": None if ra is None else
                           {"fd": ra["fd"], "status": ra["status"]}})
            break
        fda, inoa = ra["fd"], ra["inode"]

        call("POST", "/api/diag/close", timeout=15)  # 关闭最新登记 = pa
        time.sleep(0.25)
        ob = call("POST", "/api/diag/open", timeout=15)
        pb = (ob.get("status") or {}).get("last_diag_path")
        sb = reconcile()
        rb = next((x for x in sb.get("rows", [])
                   if x.get("kernel_target") == pb), None)
        round_ok = (sb.get("consistent") is True and rb is not None
                    and rb.get("registered")
                    and os.path.basename(pb or "") in (rb.get("purpose") or "")
                    and not any(os.path.basename(pa) in (x.get("purpose") or "")
                                and x["fd"] == rb["fd"]
                                for x in sb.get("rows", [])))
        same = rb is not None and rb["fd"] == fda
        changed = rb is not None and rb["inode"] != inoa
        if same and changed:
            reuse_seen = True
        rounds.append({"round": i, "path_a": os.path.basename(pa),
                       "fd_a": fda, "ino_a": inoa,
                       "path_b": os.path.basename(pb) if pb else None,
                       "fd_b": rb["fd"] if rb else None,
                       "ino_b": rb["inode"] if rb else None,
                       "same_fd": same, "inode_changed": changed,
                       "consistent": sb.get("consistent"), "round_ok": round_ok})
        diag_round_ok = diag_round_ok and round_ok
        # 保留 pb 打开，下一轮开头的 close 会关掉它（它是最新登记）
        call("POST", "/api/diag/close", timeout=15)
        time.sleep(0.2)

    check("5a-诊断开关三轮对账均一致且新文件正确登记", diag_round_ok,
          {"rounds": rounds})
    if not diag_round_ok:
        failures += 1
    check("5b-实测观察到诊断 fd 同号复用且 inode 切换（编号复用场景）",
          reuse_seen, {"reuse_seen": reuse_seen, "rounds": rounds})
    # 注意：内核是否恰好把同号分给新文件有调度偶然性；引擎测试 D3 已确定性覆盖，
    # 这里若三轮都没撞上同号不算功能失败，但要如实记录。
    if not reuse_seen:
        print("  （提示：HTTP 三轮未撞同号复用；确定性同号复用由 reconcile_engine_test D3 覆盖）")

    # ---- 6) 收尾再对一次账，确认最终快照仍自洽 -----------------------------
    sf = reconcile()
    final_ok = sf.get("consistent") is True and sf.get("actual_total") == len(sf.get("rows", []))
    check("6-收尾对账快照仍一致", final_ok,
          {"consistent": sf.get("consistent"), "reasons": sf.get("reasons"),
           "totals": {k: sf.get(k) for k in
                      ("actual_total", "ledger_total", "registered_total",
                       "unregistered_total")}})
    if not final_ok:
        failures += 1

    report = {
        "ts": int(time.time()), "suite": "reconcile-web", "base": BASE,
        "total": len(checks),
        "passed": sum(1 for c in checks if c[1]),
        "failed": sum(1 for c in checks if not c[1]),
        "results": [{"step": n, "ok": ok, "detail": d} for n, ok, d in checks],
    }
    out = os.path.join(ROOT, "test-results")
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, "reconcile-web.json"), "w") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print(f"\n==== 对账 HTTP 联调汇总: {report['passed']}/{report['total']} 通过 ====")
    print("明细已写入 test-results/reconcile-web.json")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
