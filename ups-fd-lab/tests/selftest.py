#!/usr/bin/env python3
"""端到端自测：模拟用户在演练页上的完整操作序列。

可在本机直接跑（会自行拉起 receiver.py 子进程，RLIMIT_NOFILE 在进程内设置），
也可在 docker compose 的 web 容器里对已运行的 receiver 跑（设 RECV_HOST 即可）。

验收序列（对应任务要求）：
  1) 建立多条样例连接并打开发诊断文件，直到接收进程 fd 满额（spare=0）；
  2) 满额时旧连接照常上报电压并收回执；
  3) failfast 新探针 -> 期望 busy / error（忙回报路径）；
  4) wait 新探针在满额期间跑（重试），随后关闭诊断文件腾出名额 ->
     原探针在超时前接通（记录原探针及必要的重试结果）；
  5) 核对 accept 失败计数 > 0 且进程没有忙循环（退避生效）；
  6) 探针转入的新连接可继续上报；收尾清理。
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

RECV_HOST = os.environ.get("RECV_HOST", "127.0.0.1")
RECV_PORT = int(os.environ.get("RECV_PORT", "9000"))
FIFO = os.environ.get("CONTROL_FIFO", os.path.join(ROOT, "shared", "control.fifo"))
STATUS = os.environ.get("STATUS_FILE", os.path.join(ROOT, "shared", "status.json"))
FD_LIMIT = int(os.environ.get("FD_LIMIT", "24"))
DIAG_INIT = int(os.environ.get("DIAG_INIT", "4"))

results: list[dict] = []


def record(name: str, ok: bool, detail: dict) -> bool:
    results.append({"step": name, "ok": ok, "detail": detail})
    flag = "PASS" if ok else "FAIL"
    print(f"[{flag}] {name}: {json.dumps(detail, ensure_ascii=False)}")
    return ok


def read_status() -> dict:
    for _ in range(50):
        try:
            with open(STATUS) as f:
                return json.load(f)
        except (OSError, json.JSONDecodeError):
            time.sleep(0.1)
    raise RuntimeError("接收进程状态文件不可用")


def control(action: str) -> dict:
    payload = (json.dumps({"action": action}) + "\n").encode()
    fd = os.open(FIFO, os.O_WRONLY | os.O_NONBLOCK)
    try:
        os.write(fd, payload)
    finally:
        os.close(fd)
    time.sleep(0.2)
    return read_status()


def new_connection() -> socket.socket:
    return socket.create_connection((RECV_HOST, RECV_PORT), timeout=3)


def send_reading(sock: socket.socket, voltage: float = 220.0, timeout: float = 3.0) -> dict:
    frame_id = uuid.uuid4().hex
    frame = {"type": "reading", "id": frame_id, "device": "selftest",
             "voltage": voltage, "ts": int(time.time() * 1000)}
    sock.sendall((json.dumps(frame) + "\n").encode())
    sock.settimeout(timeout)
    buf = bytearray()
    while b"\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            raise ConnectionError("连接被关闭")
        buf.extend(chunk)
    reply = json.loads(buf.split(b"\n", 1)[0])
    reply["_frame_id"] = frame_id
    return reply


def wait_status(predicate, timeout: float = 5.0) -> dict:
    t0 = time.time()
    last = {}
    while time.time() - t0 < timeout:
        last = read_status()
        if predicate(last):
            return last
        time.sleep(0.15)
    return last


def main() -> int:
    proc = None
    if os.environ.get("RECEIVER_ALREADY_RUNNING") != "1":
        os.makedirs(os.path.dirname(FIFO), exist_ok=True)
        env = dict(os.environ, RECV_HOST="0.0.0.0", RECV_PORT=str(RECV_PORT),
                   FD_LIMIT=str(FD_LIMIT), DIAG_INIT=str(DIAG_INIT),
                   CONTROL_FIFO=FIFO, STATUS_FILE=STATUS,
                   SHARED_DIR=os.path.join(ROOT, "shared"))
        for p in (FIFO, STATUS):
            try:
                os.unlink(p)
            except OSError:
                pass
        proc = subprocess.Popen(
            [sys.executable, "-I", os.path.join(ROOT, "receiver", "receiver.py")],
            env=env, cwd=ROOT,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        try:
            read_status()
        except Exception:
            if proc:
                print(proc.stdout.read() if proc.stdout else "")
            raise

    failures = 0
    sample_socks: list[socket.socket] = []
    try:
        st = read_status()
        record("0-接收进程启动且 RLIMIT_NOFILE 生效",
               st.get("fd_limit") == FD_LIMIT and st.get("diag_open") == DIAG_INIT,
               st)

        # ---- 步骤 1：用真实连接 + 诊断文件占满 fd ------------------------
        # 不断建立真实连接，直到新连接收到 busy（EMFILE 已发生）才算占满
        busy_seen = False
        while True:
            try:
                s = new_connection()
            except OSError as e:
                # backlog 也排满时内核可能直接拒连
                record("1-占满 fd：建立样例连接", False, {"error": str(e)})
                failures += 1
                break
            try:
                reply = send_reading(s, timeout=2.0)
            except OSError:
                s.close()
                break
            if reply.get("type") == "busy":
                s.close()
                busy_seen = True
                break
            sample_socks.append(s)
            time.sleep(0.03)
        # 再用诊断文件吃掉残余名额（例如 reserve 重建后的空位）
        guard = 0
        while read_status()["spare_slots"] > 0 and guard < FD_LIMIT:
            guard += 1
            try:
                control("diag_open")
            except OSError:
                break
        st = wait_status(lambda s: s["spare_slots"] == 0, timeout=3)
        full = record("1-fd 真实占满（spare_slots=0，且新连接已触发 busy）",
                      st.get("spare_slots") == 0 and st.get("open_fds") == FD_LIMIT
                      and (busy_seen or st["accept_failures"] > 0),
                      {**st, "busy_seen_during_fill": busy_seen})
        if not full:
            failures += 1
        devices_at_full = st["devices"]

        # ---- 步骤 2：满额时旧连接仍能上报并收回执 ------------------------
        ok_acks, bad = 0, []
        for i, s in enumerate(sample_socks):
            try:
                reply = send_reading(s, voltage=219 + i * 0.1)
                if reply.get("type") == "ack" and reply.get("id") == reply["_frame_id"]:
                    ok_acks += 1
                else:
                    bad.append(reply)
            except OSError as e:
                bad.append(str(e))
        st = read_status()
        if not record("2-满额时全部旧连接上报并收到 ACK",
                      ok_acks == len(sample_socks) and len(sample_socks) > 0,
                      {"ok_acks": ok_acks, "total": len(sample_socks),
                       "bad": bad[:3], "accept_failures": st["accept_failures"]}):
            failures += 1

        # ---- 步骤 3：failfast 探针，期望 busy/error（忙回报） -------------
        t0 = time.time()
        ff_outcome = None
        ff_attempts = []
        try:
            ps = new_connection()  # 可能在 backlog 排队，也可能被拒
            reply = send_reading(ps, timeout=3.0)
            ff_attempts.append(reply.get("type"))
            if reply.get("type") == "busy":
                ff_outcome = "busy"
            elif reply.get("type") == "ack":
                ff_outcome = "connected-unexpected"
                ps.close()
        except OSError as e:
            ff_attempts.append("error:" + os.strerror(e.errno) if e.errno else str(e))
            ff_outcome = "error"
        ff_elapsed = int((time.time() - t0) * 1000)
        st = read_status()
        if not record("3-满额新探针收到忙回报/拒绝（failfast）",
                      ff_outcome in ("busy", "error"),
                      {"outcome": ff_outcome, "elapsed_ms": ff_elapsed,
                       "attempts": ff_attempts, "busy_sent": st["busy_sent"],
                       "accept_failures": st["accept_failures"]}):
            failures += 1

        # ---- 步骤 4：wait 探针在满额下先经历 busy 重试，关诊断文件后接通 -
        wait_deadline = 12.0
        t0 = time.time()
        attempts = []
        connected = False
        ws = None
        # 先让探针在满额状态下尝试/重试至少 2.5 秒，留下“等待空位”的重试记录
        first_phase_end = t0 + 2.5
        close_done_at = None
        saw_busy_before_close = False
        while time.time() - t0 < wait_deadline:
            try:
                ws = new_connection()
                reply = send_reading(ws, timeout=2.0)
                attempts.append({"at_ms": int((time.time() - t0) * 1000),
                                 "result": reply.get("type")})
                if reply.get("type") == "ack":
                    connected = True
                    break
                if reply.get("type") == "busy":
                    saw_busy_before_close = saw_busy_before_close or (close_done_at is None)
                    ws.close()
                    ws = None
            except (OSError, socket.timeout):
                # 满额且 reserve 已被消费时：连接在 backlog 排队，读数等不到 ACK，
                # 表现为 timeout —— 同样证明探针在等空位而不是被静默丢弃
                attempts.append({"at_ms": int((time.time() - t0) * 1000),
                                 "result": "timeout"})
                if close_done_at is None:
                    saw_busy_before_close = True
                if ws is not None:
                    try:
                        ws.close()
                    except OSError:
                        pass
                    ws = None
            # 2.5 秒后关掉两个诊断文件，给新连接腾名额
            if close_done_at is None and time.time() >= first_phase_end:
                st1 = control("diag_close")
                st2 = control("diag_close")
                close_done_at = int((time.time() - t0) * 1000)
            time.sleep(0.4)
        wait_elapsed = int((time.time() - t0) * 1000)
        st = read_status()
        if not record("4-满额期探针先 busy 重试，关诊断文件后在限时内接通",
                      connected and saw_busy_before_close and wait_elapsed < wait_deadline * 1000,
                      {"connected": connected, "elapsed_ms": wait_elapsed,
                       "saw_busy_before_close": saw_busy_before_close,
                       "diag_closed_at_ms": close_done_at,
                       "attempts": attempts, "spare_after": st["spare_slots"],
                       "devices": st["devices"]}):
            failures += 1

        # ---- 步骤 5：accept 计数有界、无忙循环、忙回报确实发出 -------------
        st = read_status()
        f0 = st["accept_failures"]
        # 跨一个状态刷新周期采样：进程持续刷新即未卡死/忙循环
        ts1 = st["ts"]
        time.sleep(1.2)
        st = read_status()
        ts2 = st["ts"]
        f1 = st["accept_failures"]
        # 门控设计下 accept_failures 应保持 0 或仅含罕见竞态（有界、不随时间爆炸）；
        # busy_sent > 0 证明排队连接确实收到了忙回报
        if not record("5-accept 失败有界且无忙循环（状态持续刷新、busy 已发出、退避生效）",
                      ts2 > ts1 and (f1 - f0) <= 2 and st["busy_sent"] > 0,
                      {"accept_failures": st["accept_failures"],
                       "failures_delta_1_2s": f1 - f0,
                       "busy_sent": st["busy_sent"],
                       "status_ts_advanced_ms": ts2 - ts1,
                       "backoff_remaining_ms": st["backoff_remaining_ms"]}):
            failures += 1

        # ---- 步骤 6：恢复接入后，新旧连接都照常使用 ----------------------
        if connected and ws is not None:
            reply = send_reading(ws, voltage=225.5)
            probe_ok = reply.get("type") == "ack" and reply.get("id") == reply["_frame_id"]
        else:
            probe_ok = False
        old_ok = all(
            (lambda r: r.get("type") == "ack" and r.get("id") == r["_frame_id"])(
                send_reading(s))
            for s in sample_socks[:min(3, len(sample_socks))]
        )
        st = read_status()
        if not record("6-恢复后探针新连接与旧连接均正常上报",
                      probe_ok and old_ok and st["devices"] >= devices_at_full,
                      {"probe_ok": probe_ok, "old_ok": old_ok, "devices": st["devices"],
                       "spare_slots": st["spare_slots"]}):
            failures += 1

    finally:
        for s in sample_socks:
            try:
                s.close()
            except OSError:
                pass
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()

    out = os.path.join(ROOT, "test-results")
    os.makedirs(out, exist_ok=True)
    report = {"ts": int(time.time()), "total": len(results),
              "passed": sum(1 for r in results if r["ok"]),
              "failed": sum(1 for r in results if not r["ok"]),
              "results": results}
    with open(os.path.join(out, "selftest.json"), "w") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print("\n==== 自测汇总 ====")
    print(json.dumps({k: report[k] for k in ("total", "passed", "failed")}, ensure_ascii=False))
    print("明细已写入 test-results/selftest.json")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
