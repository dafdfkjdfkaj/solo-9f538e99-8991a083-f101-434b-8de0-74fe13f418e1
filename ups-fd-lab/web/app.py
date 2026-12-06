#!/usr/bin/env python3
"""UPS fd 耗尽演练 —— Flask 本地演练页（驱动端）。

职责：
* 维持多条到接收进程的真实 TCP 样例设备连接，并发送电压读数、收 ACK；
* 通过 named pipe 开关接收进程里的诊断文件（真实 fd 占用）；
* 发起“限时新连接探针”：
    - wait 模式：拿到 busy 回报或连接失败时按间隔重试，直到接通或超时；
    - failfast 模式：拿到 busy/拒绝立即结束，结果记为 busy/error；
  只有收到本次读数的 ACK 回执才算接通（connected），到期无答复记为 timeout。
"""

from __future__ import annotations

import errno
import json
import os
import socket
import threading
import time
import uuid

from flask import Flask, jsonify, render_template, request

RECV_HOST = os.environ.get("RECV_HOST", "127.0.0.1")
RECV_PORT = int(os.environ.get("RECV_PORT", "9000"))
FIFO_PATH = os.environ.get("CONTROL_FIFO", "/shared/control.fifo")
STATUS_PATH = os.environ.get("STATUS_FILE", "/shared/status.json")
DEFAULT_TIMEOUT = float(os.environ.get("PROBE_TIMEOUT", "8.0"))
DEFAULT_RETRY_INTERVAL = float(os.environ.get("PROBE_RETRY_INTERVAL", "0.5"))

app = Flask(__name__)
_lock = threading.RLock()
_devices: dict[str, dict] = {}          # device_id -> 连接信息
_probes: list[dict] = []                # 最近的探针结果（新的在前）
_seq = 0


def next_seq() -> int:
    global _seq
    _seq += 1
    return _seq


# ---------------------------------------------------------------------------
# TCP 帧收发（换行分隔 JSON）
# ---------------------------------------------------------------------------
def _send_frame(sock: socket.socket, obj: dict) -> None:
    sock.sendall((json.dumps(obj, ensure_ascii=False) + "\n").encode())


def _recv_frame(sock: socket.socket, timeout: float) -> dict:
    sock.settimeout(timeout)
    buf = bytearray()
    deadline = time.time() + timeout
    while b"\n" not in buf:
        remain = deadline - time.time()
        if remain <= 0:
            raise socket.timeout("等待回执超时")
        sock.settimeout(remain)
        chunk = sock.recv(4096)
        if not chunk:
            raise ConnectionError("对端关闭连接")
        buf.extend(chunk)
    line, _ = buf.split(b"\n", 1)
    return json.loads(line.decode())


def _open_connection(device_id: str, timeout: float = 3.0) -> socket.socket:
    sock = socket.create_connection((RECV_HOST, RECV_PORT), timeout=timeout)
    sock.settimeout(timeout)
    return sock


# ---------------------------------------------------------------------------
# 控制 FIFO
# ---------------------------------------------------------------------------
def send_control_line(obj: dict) -> None:
    """向控制 FIFO 写一条 JSON 指令（writer fd 只在写入瞬间存在，用完即关）。

    接收进程在每个 writer 关闭后会读到 EOF 并短暂重开读端；跨容器共享卷上
    偶发的 ENXIO/ENOENT 属于这个重开窗口，做几次短重试而不是直接把失败抛给页面。
    """
    payload = (json.dumps(obj, ensure_ascii=False) + "\n").encode()
    last_err: OSError | None = None
    for attempt in range(6):
        try:
            if not os.path.exists(FIFO_PATH):
                os.makedirs(os.path.dirname(FIFO_PATH), exist_ok=True)
                try:
                    os.mkfifo(FIFO_PATH)
                except FileExistsError:
                    pass
            # O_NONBLOCK 打开：若接收进程没在读端会立刻 ENXIO
            fd = os.open(FIFO_PATH, os.O_WRONLY | os.O_NONBLOCK)
            try:
                os.write(fd, payload)
            finally:
                os.close(fd)
            return
        except OSError as e:
            last_err = e
            if e.errno in (errno.ENXIO, errno.ENOENT, errno.EAGAIN) and attempt < 5:
                time.sleep(0.05 * (attempt + 1))
                continue
            raise
    if last_err is not None:
        raise last_err


def send_control(action: str) -> dict:
    """向接收进程发一条控制指令（FIFO 只在写入瞬间占用一个 fd）。"""
    send_control_line({"action": action, "ts": int(time.time() * 1000)})
    # 给接收进程一点处理时间，再读最新状态
    time.sleep(0.15)
    return read_status()


def wait_reconcile(req_id: str, timeout: float = 5.0) -> dict | None:
    """轮询 status.json，取回来接收进程为本次 req_id 生成的对账快照。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = read_status()
        snap = st.get("reconcile") if isinstance(st, dict) else None
        if isinstance(snap, dict) and snap.get("req_id") == req_id:
            return snap
        time.sleep(0.05)
    return None


def read_status() -> dict:
    # 接收进程用常驻 fd 原地重写状态文件，极端情况下可能读到半包，重试一次
    for _ in range(2):
        try:
            with open(STATUS_PATH) as f:
                return json.load(f)
        except (OSError, json.JSONDecodeError):
            time.sleep(0.05)
    return {"available": False}


# ---------------------------------------------------------------------------
# 样例设备连接
# ---------------------------------------------------------------------------
@app.post("/api/devices/open")
def api_device_open():
    n = int(request.json.get("count", 1))
    n = max(1, min(n, 32))
    opened, failed = [], []
    with _lock:
        for _ in range(n):
            device_id = f"dev-{uuid.uuid4().hex[:8]}"
            try:
                sock = _open_connection(device_id)
            except OSError as e:
                failed.append({"device": device_id,
                               "error": os.strerror(e.errno) if e.errno else str(e)})
                continue
            # 握手：必须收到本次握手读数的 ACK 才算真正接通。
            # 满额时接收端可能在该连接上回 busy 后关闭，那条 busy 会留在接收缓冲，
            # 这里当场识别为失败，避免把已拒连接当成活设备。
            frame_id = uuid.uuid4().hex
            try:
                _send_frame(sock, {"type": "reading", "id": frame_id,
                                   "device": device_id, "voltage": 220.0,
                                   "ts": int(time.time() * 1000)})
                reply = _recv_frame(sock, timeout=3.0)
            except OSError as e:
                failed.append({"device": device_id, "error": str(e)})
                sock.close()
                continue
            if reply.get("type") != "ack" or reply.get("id") != frame_id:
                failed.append({"device": device_id,
                               "error": f"握手未通过（收到 {reply.get('type')}）"})
                sock.close()
                continue
            _devices[device_id] = {
                "sock": sock,
                "opened_at": time.time(),
                "readings": 1,
                "acks": 1,
                "last_voltage": 220.0,
                "last_ack_ms": None,
                "last_error": None,
            }
            opened.append(device_id)
    return jsonify({"opened": opened, "failed": failed, "status": read_status()})


@app.post("/api/devices/<device_id>/reading")
def api_device_reading(device_id):
    body = request.json or {}
    voltage = float(body.get("voltage", 220.0))
    with _lock:
        entry = _devices.get(device_id)
        if entry is None:
            return jsonify({"ok": False, "error": "设备不存在或已断开"}), 404
        frame_id = uuid.uuid4().hex
        frame = {
            "type": "reading",
            "id": frame_id,
            "device": device_id,
            "voltage": voltage,
            "ts": int(time.time() * 1000),
        }
        t0 = time.time()
        try:
            _send_frame(entry["sock"], frame)
            ack = _recv_frame(entry["sock"], timeout=3.0)
        except OSError as e:
            entry["last_error"] = str(e)
            return jsonify({"ok": False, "error": str(e)}), 502
        elapsed_ms = int((time.time() - t0) * 1000)
        if ack.get("type") != "ack" or ack.get("id") != frame_id:
            entry["last_error"] = f"回执不匹配: {ack}"
            return jsonify({"ok": False, "error": "回执不匹配", "raw": ack}), 502
        entry["readings"] += 1
        entry["acks"] += 1
        entry["last_voltage"] = voltage
        entry["last_ack_ms"] = elapsed_ms
        entry["last_error"] = None
        return jsonify({"ok": True, "ack": ack, "elapsed_ms": elapsed_ms})


@app.post("/api/devices/readings/broadcast")
def api_devices_broadcast():
    """所有已连接设备各发一次电压（验证 fd 满时旧连接仍可上报并收回执）。"""
    results = []
    with _lock:
        ids = list(_devices.keys())
    for device_id in ids:
        rv = api_device_reading(device_id)
        # 出错时视图返回 (response, status) 元组，需兼容解包
        payload = rv[0].get_json() if isinstance(rv, tuple) else rv.get_json()
        results.append({
            "device": device_id,
            "ok": payload.get("ok", False),
            "elapsed_ms": payload.get("elapsed_ms"),
            "error": payload.get("error"),
        })
    ok_count = sum(1 for r in results if r["ok"])
    return jsonify({"ok": ok_count == len(results), "ok_count": ok_count,
                    "total": len(results), "results": results})


@app.post("/api/devices/<device_id>/close")
def api_device_close(device_id):
    with _lock:
        entry = _devices.pop(device_id, None)
    if entry is None:
        return jsonify({"ok": False, "error": "设备不存在"}), 404
    try:
        entry["sock"].close()
    except OSError:
        pass
    return jsonify({"ok": True, "status": read_status()})


@app.get("/api/devices")
def api_devices_list():
    with _lock:
        items = [{
            "device": k,
            "opened_at": int(v["opened_at"]),
            "readings": v["readings"],
            "acks": v["acks"],
            "last_voltage": v["last_voltage"],
            "last_ack_ms": v["last_ack_ms"],
            "last_error": v["last_error"],
            "from_probe": v.get("from_probe", False),
        } for k, v in _devices.items()]
    return jsonify({"devices": items})


# ---------------------------------------------------------------------------
# 诊断文件开关
# ---------------------------------------------------------------------------
@app.post("/api/diag/<action>")
def api_diag(action):
    if action not in ("open", "close"):
        return jsonify({"ok": False, "error": "非法动作"}), 400
    try:
        status = send_control(f"diag_{action}")
    except OSError as e:
        return jsonify({"ok": False, "error": f"控制通道失败: {e}"}), 502
    return jsonify({"ok": True, "status": status})


# ---------------------------------------------------------------------------
# fd 对账：页面“对账”按钮的后端。
# 网页容器看不到接收进程的 /proc，因此通过控制 FIFO 请接收进程自己扫描，
# 快照随 status.json 回来并按 req_id 关联；网页只负责重试与透传，绝不自行
# 拼接不同时点的 fd 编号与账本。
# ---------------------------------------------------------------------------
@app.post("/api/reconcile")
def api_reconcile():
    body = request.json or {}
    try:
        max_tries = max(1, min(int(body.get("tries", 4)), 8))
    except (TypeError, ValueError):
        max_tries = 4

    last_snap = None
    for attempt in range(1, max_tries + 1):
        req_id = f"web-{uuid.uuid4().hex[:12]}"
        try:
            send_control_line({
                "action": "reconcile",
                "req_id": req_id,
                "ts": int(time.time() * 1000),
            })
        except OSError as e:
            return jsonify({"ok": False, "retry": True, "attempts": attempt,
                            "error": f"控制通道不可用（FIFO 写入失败）: {e}"}), 502

        snap = wait_reconcile(req_id, timeout=5.0)
        last_snap = snap
        if snap is not None and snap.get("consistent"):
            return jsonify({"ok": True, "reconcile": snap, "attempts": attempt})

        # 快照缺失或一致性闸门未过（扫描期间编号在复用/账本对不上）：
        # 换一个新 req_id 取新时点快照，而不是把旧编号归属硬凑成结论。
        if attempt < max_tries:
            time.sleep(0.15)

    reason = None
    if last_snap is not None:
        reason = ",".join(last_snap.get("reasons") or []) or "unknown"
    return jsonify({
        "ok": False,
        "retry": True,
        "attempts": max_tries,
        "error": "多次对账都未取得同一时点的一致快照（设备重连/诊断开关可能正使 fd 编号快速复用），"
                 "请稍后点击「重新对账」重试",
        "inconsistent_reasons": reason,
        "reconcile": last_snap,
    }), 409


# ---------------------------------------------------------------------------
# 限时新连接探针
# ---------------------------------------------------------------------------
def _run_probe(mode: str, timeout: float, retry_interval: float) -> dict:
    """一次完整探针。wait 模式内含重试；每次尝试都有独立记录。"""
    probe_id = f"probe-{uuid.uuid4().hex[:8]}"
    deadline = time.time() + timeout
    attempts: list[dict] = []
    result = "timeout"
    final_sock: socket.socket | None = None
    receiver_stats = None
    t_start = time.time()

    while True:
        attempt_no = len(attempts) + 1
        att: dict = {"attempt": attempt_no, "ts": int(time.time() * 1000)}
        sock = None
        try:
            # 1) 建立新 TCP 连接（可能被拒 / 排队）
            connect_timeout = max(0.2, min(1.0, deadline - time.time()))
            sock = socket.create_connection((RECV_HOST, RECV_PORT), timeout=connect_timeout)
            # 2) 发读数，等本次读数的 ACK；也可能先收到 busy 回报
            frame_id = uuid.uuid4().hex
            frame = {"type": "reading", "id": frame_id, "device": probe_id,
                     "voltage": 220.0, "ts": int(time.time() * 1000)}
            remaining = deadline - time.time()
            if remaining <= 0:
                raise socket.timeout("探针到期")
            _send_frame(sock, frame)
            reply = _recv_frame(sock, timeout=min(remaining, 3.0))
            receiver_stats = reply.get("stats")
            if reply.get("type") == "ack" and reply.get("id") == frame_id:
                att["result"] = "connected"
                att["elapsed_ms"] = int((time.time() - t_start) * 1000)
                attempts.append(att)
                final_sock = sock
                result = "connected"
                break
            if reply.get("type") == "busy":
                att["result"] = "busy"
                att["reason"] = reply.get("reason")
                attempts.append(att)
                sock.close()
                sock = None
                if mode == "failfast":
                    result = "busy"
                    break
            else:
                att["result"] = "unexpected"
                att["raw"] = reply
                attempts.append(att)
                sock.close()
                sock = None
        except socket.timeout:
            att["result"] = "timeout"
            attempts.append(att)
            if sock is not None:
                sock.close()
        except OSError as e:
            att["result"] = "error"
            att["error"] = os.strerror(e.errno) if e.errno else str(e)
            attempts.append(att)
            if sock is not None:
                sock.close()
            if mode == "failfast":
                result = "error"
                break

        # 没接通：wait 模式睡到下一次重试或到期
        if time.time() >= deadline:
            break
        if mode == "failfast":
            break
        time.sleep(min(retry_interval, max(0.0, deadline - time.time())))

    elapsed_ms = int((time.time() - t_start) * 1000)
    record = {
        "probe_id": probe_id,
        "mode": mode,
        "result": result,
        "elapsed_ms": elapsed_ms,
        "timeout_s": timeout,
        "attempts": attempts,
        "receiver_stats": receiver_stats,
        "ts": int(t_start * 1000),
    }
    with _lock:
        _probes.insert(0, record)
        del _probes[20:]
        # 接通的探针作为新设备保留在设备表里，便于随后验证“旧连接照常使用”
        if final_sock is not None:
            _devices[probe_id] = {
                "sock": final_sock,
                "opened_at": t_start,
                "readings": 1,
                "acks": 1,
                "last_voltage": 220.0,
                "last_ack_ms": elapsed_ms,
                "last_error": None,
                "from_probe": True,
            }
    return record


@app.post("/api/probe")
def api_probe():
    body = request.json or {}
    mode = body.get("mode", "wait")
    if mode not in ("wait", "failfast"):
        return jsonify({"ok": False, "error": "mode 必须是 wait 或 failfast"}), 400
    timeout = float(body.get("timeout", DEFAULT_TIMEOUT))
    retry_interval = float(body.get("retry_interval", DEFAULT_RETRY_INTERVAL))
    timeout = max(0.5, min(timeout, 60.0))
    # 探针在后台线程跑（可能要重试到超时），前端轮询结果列表
    threading.Thread(target=_run_probe,
                     args=(mode, timeout, retry_interval), daemon=True).start()
    return jsonify({"ok": True, "started": True})


@app.get("/api/probes")
def api_probes_list():
    with _lock:
        return jsonify({"probes": list(_probes)})


# ---------------------------------------------------------------------------
# 状态与页面
# ---------------------------------------------------------------------------
@app.get("/api/status")
def api_status():
    return jsonify(read_status())


@app.get("/")
def index():
    return render_template("index.html")


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("WEB_PORT", "8000")), threaded=True)
