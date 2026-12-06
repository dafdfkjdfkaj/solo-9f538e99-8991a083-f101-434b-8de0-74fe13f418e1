#!/usr/bin/env python3
"""fd 对账引擎的确定性自测（不依赖 Flask / Docker，直接导入 receiver.receiver）。

覆盖任务点名的两件事：
  1) 满额对账的账本/实测对应关系（在真实 Receiver 实例上构造真实 fd）；
  2) 同号复用：旧句柄关闭、新句柄拿到同一个 fd 编号时，快照必须按
     (fd, inode) 身份把新编号归到新对象名下，绝不能把新句柄归到旧对象。

另外验证一致性闸门：两遍扫描期间 fd->inode 变化、账本登记与实测对不上时，
assemble_reconcile 必须给出 consistent=False 和原因（网页据此提示重试）。

结果写入 test-results/reconcile-engine.json。
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)

import receiver.receiver as R  # noqa: E402  (import 包不会执行 main)

results: list[dict] = []


def record(name: str, ok: bool, detail: dict) -> bool:
    results.append({"step": name, "ok": bool(ok), "detail": detail})
    print(("[PASS] " if ok else "[FAIL] ") + name + ": "
          + json.dumps(detail, ensure_ascii=False)[:400])
    return ok


def srow(fd: int, target: str, inode: int, kind: str = "file") -> dict:
    return {"fd": fd, "kernel_target": target, "inode": inode,
            "mode": 0, "kernel_kind": kind}


def main() -> int:
    failures = 0
    out_dir = os.path.join(ROOT, "test-results")
    os.makedirs(out_dir, exist_ok=True)
    tmp = tempfile.mkdtemp(prefix="reconcile-engine-")

    # ---- A. 纯装配：预期中的“未登记孤儿”不破坏一致性 -----------------------
    orphan_scan = {20: srow(20, f"{tmp}/diag/{R.ORPHAN_DIAG_NAME}", 555)}
    snap = R.assemble_reconcile(
        req_id="pure-orphan", pid=1, fd_limit=24,
        scan_a=orphan_scan, scan_b=orphan_scan, ledger=[])
    ok = (snap["consistent"] is True and snap["actual_total"] == 1
          and snap["registered_total"] == 0 and snap["unregistered_total"] == 1
          and snap["rows"][0]["status"] == "unregistered"
          and all(snap["counts"].values()))
    if not record("A-无账本时实测孤儿被标 unregistered 且计数恒等", ok,
                  {"consistent": snap["consistent"], "counts": snap["counts"],
                   "reasons": snap["reasons"]}):
        failures += 1

    # ---- B. 一致性闸门：两遍扫描之间 fd 表变化 -> 必须不一致 ---------------
    scan_a = {7: srow(7, "/shared/diag/diag-1.log", 101)}
    scan_b = {7: srow(7, "/shared/diag/diag-2.log", 102)}
    snap = R.assemble_reconcile(
        req_id="pure-churn", pid=1, fd_limit=24,
        scan_a=scan_a, scan_b=scan_b, ledger=[])
    ok = (snap["consistent"] is False
          and "scan_table_churn" in snap["reasons"])
    if not record("B-扫描期间编号/inode 变化触发重试闸门", ok,
                  {"consistent": snap["consistent"], "reasons": snap["reasons"]}):
        failures += 1

    # ---- C. 陈旧账本 + 同号新句柄：不得把新句柄归到旧用途 ----------------
    new_scan = {6: srow(6, "/shared/diag/diag-new.log", 999)}
    stale_ledger = [{
        "kind": "diag_file",
        "purpose": "账本登记诊断文件 #1：diag-old.log（/shared/diag/diag-old.log）",
        "fd": 6, "inode": 111, "path": "/shared/diag/diag-old.log",
    }]
    snap = R.assemble_reconcile(
        req_id="pure-reuse", pid=1, fd_limit=24,
        scan_a=new_scan, scan_b=new_scan, ledger=stale_ledger)
    row6 = snap["rows"][0]
    ok = (snap["consistent"] is False
          and "ledger_mismatch" in snap["reasons"]
          and row6["status"] == "fd_reused"
          and row6["registered"] is False and row6["purpose"] is None
          and "diag-new.log" in row6["kernel_target"]
          and "diag-old.log" in (row6.get("reuse_note") or ""))
    if not record("C-同号复用且账本陈旧：标 fd_reused，新句柄不沿用旧用途", ok,
                  {"consistent": snap["consistent"], "reasons": snap["reasons"],
                   "row_status": row6["status"], "row_purpose": row6["purpose"],
                   "reuse_note": row6.get("reuse_note")}):
        failures += 1

    # ---- D. 真实 Receiver + 真实 fd：登记 -> 对账 -> 关闭 -> 同号复用 ------
    recv = R.Receiver(fd_limit=40)  # 不启动主循环；build_reconcile 以 40 为扫描上限

    old_path = os.path.join(tmp, "diag-old.log")
    old_f = open(old_path, "a", buffering=1)
    recv.diag_files.append(old_f)
    snap1 = recv.build_reconcile("eng-before-reuse")
    row_old = next((x for x in snap1["rows"] if x["fd"] == old_f.fileno()), None)
    ok = (snap1["consistent"] and row_old is not None
          and row_old["registered"] and row_old["status"] == "registered"
          and old_path in row_old["kernel_target"]
          and "diag-old.log" in row_old["purpose"]
          and row_old["inode"] == os.fstat(old_f.fileno()).st_ino
          and snap1["actual_total"] == len(snap1["rows"])
          and snap1["ledger_total"] == len(recv.build_ledger_entries()))
    if not record("D1-真实登记诊断文件按(fd,inode)匹配到账本用途", ok,
                  {"fd": old_f.fileno(), "inode": row_old["inode"] if row_old else None,
                   "consistent": snap1["consistent"],
                   "totals": [snap1["actual_total"], snap1["ledger_total"],
                              snap1["registered_total"], snap1["unregistered_total"]]}):
        failures += 1

    old_fd = old_f.fileno()
    # 模拟 receiver.close_diag 的正确销账顺序：先出账本，再关 fd
    recv.diag_files.remove(old_f)
    old_f.close()

    new_path = os.path.join(tmp, "diag-new.log")
    new_f = open(new_path, "a", buffering=1)
    same_number = (new_f.fileno() == old_fd)
    recv.diag_files.append(new_f)  # 新对象重新入账（新 inode）

    snap2 = recv.build_reconcile("eng-after-reuse")
    row_new = next((x for x in snap2["rows"] if x["fd"] == new_f.fileno()), None)
    stale_purpose = [x for x in snap2["rows"]
                    if "diag-old.log" in (x.get("purpose") or "")]
    ok = (snap2["consistent"] and row_new is not None
          and row_new["registered"] and "diag-new.log" in row_new["purpose"]
          and new_path in row_new["kernel_target"]
          and row_new["inode"] == os.fstat(new_f.fileno()).st_ino
          and not stale_purpose)
    # 同号但 inode 切换的强断言在 D3 用 D1 记录的旧 inode 完成
    if not record("D2-同号复用后新句柄归新对象、旧用途无残留", ok,
                  {"old_fd": old_fd, "new_fd": new_f.fileno(),
                   "same_fd_number": same_number,
                   "new_inode": row_new["inode"] if row_new else None,
                   "consistent": snap2["consistent"], "reasons": snap2["reasons"],
                   "new_purpose": row_new["purpose"] if row_new else None,
                   "stale_purpose_rows": len(stale_purpose)}):
        failures += 1

    # 显式记录“同号但 inode 不同”的强断言（D1 行 inode 已在上面取到）
    old_inode = row_old["inode"]
    inode_changed = row_new is not None and row_new["inode"] != old_inode
    if same_number:
        if not record("D3-同号复用事件确实发生且 inode 已切换（新内核对象）",
                       inode_changed,
                       {"fd": old_fd, "old_inode": old_inode,
                        "new_inode": row_new["inode"] if row_new else None}):
            failures += 1
    else:
        record("D3-本次内核未把同编号分配给新文件（编号不同，身份匹配仍正确）", True,
               {"old_fd": old_fd, "new_fd": new_f.fileno()})

    # ---- E. 加入“已打开但未登记”的孤儿样例，必须被标出且总数对账 ----------
    rogue_path = os.path.join(tmp, R.ORPHAN_DIAG_NAME)
    rogue_f = open(rogue_path, "a", buffering=1)  # 故意不 append 进 recv.diag_files
    snap3 = recv.build_reconcile("eng-orphan")
    rogue_row = next((x for x in snap3["rows"] if x["fd"] == rogue_f.fileno()), None)
    ok = (snap3["consistent"] and rogue_row is not None
          and rogue_row["status"] == "unregistered"
          and rogue_row["registered"] is False
          and R.ORPHAN_DIAG_NAME in rogue_row["kernel_target"]
          and snap3["unregistered_total"] >= 1
          and snap3["actual_total"] == snap3["registered_total"] + snap3["unregistered_total"]
          and snap3["ledger_total"] == snap3["registered_total"]
          and all(snap3["counts"].values()))
    if not record("E-未登记诊断样例被逐项标出且三类总数同点对应", ok,
                  {"rogue_fd": rogue_f.fileno(),
                   "rogue_target": rogue_row["kernel_target"] if rogue_row else None,
                   "totals": {k: snap3[k] for k in
                              ("actual_total", "ledger_total", "registered_total",
                               "unregistered_total")},
                   "counts": snap3["counts"]}):
        failures += 1

    rogue_f.close()
    new_f.close()

    report = {"ts": int(time.time()), "suite": "reconcile-engine",
              "total": len(results),
              "passed": sum(1 for r in results if r["ok"]),
              "failed": sum(1 for r in results if not r["ok"]),
              "results": results}
    with open(os.path.join(out_dir, "reconcile-engine.json"), "w") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print("\n==== 对账引擎自测汇总 ====")
    print(json.dumps({k: report[k] for k in ("total", "passed", "failed")},
                     ensure_ascii=False))
    print("明细已写入 test-results/reconcile-engine.json")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
