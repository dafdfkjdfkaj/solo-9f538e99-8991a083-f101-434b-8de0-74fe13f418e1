#!/usr/bin/env python3
"""UPS 电压接收进程 —— 文件描述符耗尽演练目标。

本进程独立于 Flask 网页运行，是一个基于 selectors 的 TCP 服务：

* 启动时通过 resource.setrlimit(RLIMIT_NOFILE, ...) 把本进程的文件描述符
  上限压到一个很低的值（默认 24），用真实 socket / 真实诊断文件占满；
* 每个接入的设备占用一条真实 TCP 连接（一个 fd），电压读数走
  换行分隔 JSON，收到读数后回 ACK 回执；
* “诊断文件”是真实 open() 句柄（shared/diag/diag-N.log），可由网页
  远程开关，用于人为占用 / 释放 fd；
* 满额（无空位）时的 accept 策略——从源头杜绝 accept 忙循环：
    - 若还持有 reserve fd：关闭 reserve 腾出一个名额，把内核全连接队列
      里的下一个连接取出来，立即回 busy 帧（type=busy）后关闭，
      该连接不占用长连接名额；随后在出现充足空位时补回 reserve；
    - 若连 reserve 都没有：直接门控、不发起 accept 系统调用，排队连接
      留在 backlog，等出现空位（如关闭诊断文件）后再被普通 accept 接入，
      客户端侧表现为等待/超时；
    - 因此可预测的 EMFILE 根本不会被发起；只有“spare 检查与 accept 之间
      名额被抢占”的罕见竞态才真正返回 EMFILE，计入 accept_failures 并退避。
* 控制面走 named pipe（shared/control.fifo），不占用常驻 TCP fd；
* 状态文件用启动时预开的常驻 fd 原地重写，fd 耗尽期间页面仍能读到最新计数。
"""

from __future__ import annotations

import errno
import json
import os
import resource
import selectors
import signal
import socket
import sys
import time

# ---------------------------------------------------------------------------
# 配置（环境变量覆盖，docker-compose 里也在此处集中定义）
# ---------------------------------------------------------------------------
HOST = os.environ.get("RECV_HOST", "0.0.0.0")
PORT = int(os.environ.get("RECV_PORT", "9000"))
FD_LIMIT = int(os.environ.get("FD_LIMIT", "24"))          # RLIMIT_NOFILE 软/硬上限
BACKLOG = int(os.environ.get("RECV_BACKLOG", "8"))        # listen 全连接队列
DIAG_COUNT = int(os.environ.get("DIAG_INIT", "4"))        # 启动时默认打开的诊断文件数
FIFO_PATH = os.environ.get("CONTROL_FIFO", "/shared/control.fifo")
STATUS_PATH = os.environ.get("STATUS_FILE", "/shared/status.json")
SHARED_DIR = os.environ.get("SHARED_DIR", "/shared")

# 常驻 fd（不随设备/诊断文件数量变化），运行时统一由 open_fds() 实测：
#   stdin/stdout/stderr(3) + epoll(1) + listen(1) + 控制 FIFO(1) +
#   状态文件(1) + reserve(0/1)；每个设备连接、每个诊断文件各占 1 个。
BUSY_BACKOFF_MIN = 0.05      # 罕见 EMFILE 竞态后的最短退避（秒）
BUSY_BACKOFF_MAX = 0.25      # EMFILE 后退避上限
RESERVE_REOPEN_INTERVAL = 0.2
# reserve 补回的安全余量：当前空闲 fd 必须 > 该值才允许重新持有 reserve，
# 否则“补 reserve 占掉唯一空位 -> 下一连接必 EMFILE -> 关 reserve -> 再补”
# 会形成无限乒乓，把 accept_failures 刷爆。
RESERVE_HEADROOM = 2
SELECT_TICK = 0.2            # 空闲时 select 超时，也是状态刷新节拍


def log(msg: str) -> None:
    print(f"[receiver {time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ---------------------------------------------------------------------------
# 1) 尽早压低 RLIMIT_NOFILE（在创建任何业务 fd 之前）
# ---------------------------------------------------------------------------
def apply_fd_limit() -> int:
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    target = min(FD_LIMIT, hard)
    resource.setrlimit(resource.RLIMIT_NOFILE, (target, target))
    soft2, hard2 = resource.getrlimit(resource.RLIMIT_NOFILE)
    log(f"RLIMIT_NOFILE 已设置: soft={soft2} hard={hard2} (系统原值 soft={soft} hard={hard})")
    return soft2


# ---------------------------------------------------------------------------
# 数据结构
# ---------------------------------------------------------------------------
class Client:
    def __init__(self, conn: socket.socket, addr, idx: int):
        self.conn = conn
        self.addr = addr
        self.idx = idx
        self.inbuf = bytearray()
        self.readings = 0
        self.connected_at = time.time()


def now_ms() -> int:
    return int(time.time() * 1000)


class Receiver:
    def __init__(self, fd_limit: int):
        self.fd_limit = fd_limit
        self.selector = selectors.DefaultSelector()
        self.clients: dict[int, Client] = {}          # fd -> Client
        self.diag_files: list = []                    # 真实 open() 句柄
        self.reserve_fd: int | None = None
        self.listen_sock: socket.socket | None = None
        self.fifo_fd: int | None = None
        self.accept_failures = 0
        self.busy_sent = 0
        self.started_at = time.time()
        self.emu_file_counter = 0
        self.backoff_until = 0.0
        self.reserve_reopen_at = 0.0
        self.status_fd: int | None = None
        # EMFILE 关闭 reserve 后置位：下一次成功 accept 的排队连接必须回 busy，
        # 即使中间发生 EAGAIN 也保持，避免腾出来的 fd 被普通连接永久吞掉
        self.pending_reject = False
        # 满额期高频失败的日志节流（只在状态翻转时打一条）
        self._reserve_err_logged = False
        self._status_err_logged = False
        self.stop = False

    # ----- fd 核算 ---------------------------------------------------------
    def open_fds(self) -> int:
        """进程当前实际打开的 fd 数（直接数 /proc/self/fd，最权威）。

        注意：os.listdir 打开 /proc/self/fd 目录本身会占用一个瞬时目录 fd，
        该 fd 也会出现在枚举结果中，因此减 1 得到真实数。
        若 fd 表已满导致连这个目录 fd 都打不开（EMFILE），退回按账本估算。
        """
        try:
            return len(os.listdir("/proc/self/fd")) - 1
        except OSError:
            # 账本（每个对象一个 fd）：
            #   stdin/stdout/stderr=3, epoll=1, listen=1, FIFO=1,
            #   status 常驻文件=1, reserve=0/1, 每设备=1, 每诊断文件=1
            return (3 + 1 + 1 + 1 + 1
                    + (1 if self.reserve_fd is not None else 0)
                    + len(self.clients) + len(self.diag_files))

    def spare_slots(self) -> int:
        return max(0, self.fd_limit - self.open_fds())

    # ----- 预留 fd：accept 撞 EMFILE 时的“救命 fd” -------------------------
    def open_reserve(self) -> None:
        """只在“严格存在多余空位”时补回 reserve，杜绝与真实连接抢名额的乒乓。"""
        if self.reserve_fd is not None:
            return
        # 必须留出 RESERVE_HEADROOM：补回 reserve 后还要至少剩 1 个空位给新连接
        if self.spare_slots() < RESERVE_HEADROOM:
            return
        try:
            self.reserve_fd = os.open("/dev/null", os.O_RDONLY)
            self._reserve_err_logged = False
            log(f"reserve fd 已补回 (fd={self.reserve_fd})，当前 fd={self.open_fds()}/{self.fd_limit}")
        except OSError:
            # 满额期间每个 select 周期都会尝试重开，只在首次失败时打日志
            if not self._reserve_err_logged:
                self._reserve_err_logged = True
                log("reserve fd 暂无法打开（fd 已满，将在出现充足空位后自动补回）")

    def close_reserve(self) -> None:
        if self.reserve_fd is not None:
            os.close(self.reserve_fd)
            self.reserve_fd = None

    # ----- 诊断文件（真实 fd 占用） ---------------------------------------
    def open_diag(self) -> dict:
        self.emu_file_counter += 1
        n = self.emu_file_counter
        path = os.path.join(SHARED_DIR, "diag", f"diag-{n}.log")
        f = open(path, "a", buffering=1)  # 行缓冲，真实持有一个 fd
        self.diag_files.append(f)
        log(f"诊断文件已打开: {path} (fd={f.fileno()})，当前 fd={self.open_fds()}/{self.fd_limit}")
        return {"ok": True, "path": path, "diag_open": len(self.diag_files)}

    def close_diag(self) -> dict:
        if not self.diag_files:
            return {"ok": False, "error": "没有打开的诊断文件"}
        f = self.diag_files.pop()
        path = f.name
        f.close()
        log(f"诊断文件已关闭: {path}，当前 fd={self.open_fds()}/{self.fd_limit}")
        return {"ok": True, "path": path, "diag_open": len(self.diag_files)}

    # ----- 状态落盘（供网页轮询读取） --------------------------------------
    def stats(self) -> dict:
        return {
            "ts": now_ms(),
            "pid": os.getpid(),
            "fd_limit": self.fd_limit,
            "open_fds": self.open_fds(),
            "spare_slots": self.spare_slots(),
            "devices": len(self.clients),
            "diag_open": len(self.diag_files),
            "reserve_held": self.reserve_fd is not None,
            "accept_failures": self.accept_failures,
            "busy_sent": self.busy_sent,
            "backoff_remaining_ms": max(0, int((self.backoff_until - time.time()) * 1000)),
            "uptime_s": int(time.time() - self.started_at),
        }

    def open_status_file(self) -> None:
        """状态文件在启动时预开并常驻，fd 耗尽期间仍可 ftruncate+rewrite 刷新。"""
        os.makedirs(os.path.dirname(STATUS_PATH), exist_ok=True)
        self.status_fd = os.open(STATUS_PATH, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)

    def write_status(self) -> None:
        # 先在没有任何临时 fd 的情况下取快照，避免状态文件自身被计入 open_fds
        snapshot = self.stats()
        payload = json.dumps(snapshot, ensure_ascii=False).encode()
        if self.status_fd is None:
            return
        try:
            os.ftruncate(self.status_fd, 0)
            os.lseek(self.status_fd, 0, os.SEEK_SET)
            os.write(self.status_fd, payload)
        except OSError as e:
            if not self._status_err_logged:
                self._status_err_logged = True
                log(f"状态写入失败: {e}")

    # ----- 控制 FIFO -------------------------------------------------------
    def open_fifo(self) -> None:
        os.makedirs(os.path.dirname(FIFO_PATH), exist_ok=True)
        if not os.path.exists(FIFO_PATH):
            os.mkfifo(FIFO_PATH)
        # 非阻塞只读打开；所有 writer 关闭后会读到 EOF，届时重新打开
        self.fifo_fd = os.open(FIFO_PATH, os.O_RDONLY | os.O_NONBLOCK)
        self.selector.register(self.fifo_fd, selectors.EVENT_READ, ("fifo", None))

    def reopen_fifo(self) -> None:
        try:
            self.selector.unregister(self.fifo_fd)
        except (KeyError, ValueError):
            pass
        try:
            os.close(self.fifo_fd)
        except OSError:
            pass
        self.fifo_fd = os.open(FIFO_PATH, os.O_RDONLY | os.O_NONBLOCK)
        self.selector.register(self.fifo_fd, selectors.EVENT_READ, ("fifo", None))
        log("控制 FIFO 读端已重新打开")

    def handle_fifo_read(self) -> None:
        try:
            data = os.read(self.fifo_fd, 65536)
        except OSError:
            return
        if not data:  # writer 全部关闭 -> EOF，重开读端避免持续可读忙循环
            self.reopen_fifo()
            return
        for line in data.splitlines():
            if not line.strip():
                continue
            try:
                cmd = json.loads(line)
            except json.JSONDecodeError:
                log(f"非法控制指令，已忽略: {line!r}")
                continue
            self.run_control(cmd)

    def run_control(self, cmd: dict) -> None:
        action = cmd.get("action")
        log(f"收到控制指令: {action}")
        if action == "diag_open":
            try:
                self.open_diag()
            except OSError as e:
                log(f"打开诊断文件失败: {e}")
        elif action == "diag_close":
            self.close_diag()
        elif action == "status":
            pass
        elif action == "shutdown":
            self.stop = True
        else:
            log(f"未知控制指令: {action}")
        self.write_status()

    # ----- accept 与 EMFILE 处理 -------------------------------------------
    def send_frame(self, conn: socket.socket, obj: dict) -> None:
        conn.sendall((json.dumps(obj, ensure_ascii=False) + "\n").encode())

    def reject_with_busy(self, conn: socket.socket, addr) -> None:
        """fd 满时取出的排队连接：立刻回 busy，然后关闭。"""
        try:
            conn.setblocking(False)
            self.send_frame(conn, {
                "type": "busy",
                "ts": now_ms(),
                "reason": "EMFILE: receiver file descriptors exhausted",
                "stats": self.stats(),
            })
            self.busy_sent += 1
        except OSError as e:
            log(f"busy 回报发送失败 {addr}: {e}")
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _register_client(self, conn: socket.socket, addr) -> None:
        conn.setblocking(False)
        fd = conn.fileno()
        idx = len(self.clients) + 1
        client = Client(conn, addr, idx)
        self.clients[fd] = client
        self.selector.register(fd, selectors.EVENT_READ, ("client", client))
        log(f"设备接入 #{idx} fd={fd} from {addr}，当前 fd={self.open_fds()}/{self.fd_limit}")

    def accept_one(self) -> bool:
        """排空 accept 队列一个连接。返回 False 表示本轮无需/无法再取。

        满额策略（从源头杜绝 accept 忙循环）：
          * 有空位 -> 普通 accept 注册为长连接；
          * 无空位但持有 reserve -> 关 reserve 腾位，取下一个排队连接回 busy，
            不占用长连接名额，随后在出现充足空位时补回 reserve；
          * 无空位且无 reserve -> 直接门控返回，不发起 accept 系统调用，
            排队连接留在 backlog，等出现空位（如关闭诊断文件）后再接入。
        """
        # pending_reject：已关 reserve 腾位，队列下一个连接必须回 busy，
        # 即使中间发生 EAGAIN 也保持，避免腾位名额被普通连接吞掉
        if self.pending_reject:
            try:
                conn, addr = self.listen_sock.accept()
            except BlockingIOError:
                return False  # 队列还没准备好，保持 pending，下个周期再取
            except OSError as e:
                if e.errno in (errno.EMFILE, errno.ENFILE):
                    # 腾位名额已被其它对象（如诊断文件）占用：取消 pending 转门控
                    self.pending_reject = False
                self._note_accept_failure(e)
                return False
            self.pending_reject = False
            log(f"取出排队连接 {addr}，按 EMFILE 预案回 busy")
            self.reject_with_busy(conn, addr)
            self.reserve_reopen_at = time.time() + RESERVE_REOPEN_INTERVAL
            return True

        # 门控：没有空位时，优先用 reserve 发忙回报；连 reserve 都没有就不取
        if self.spare_slots() == 0:
            if self.reserve_fd is None:
                # 不发 accept，避免可预测的 EMFILE；排队连接留待空位出现
                return False
            # 关 reserve 腾一个名额，置 pending，由上面的分支取出并回 busy
            os.close(self.reserve_fd)
            self.reserve_fd = None
            self.pending_reject = True
            self.reserve_reopen_at = time.time() + RESERVE_REOPEN_INTERVAL
            log("fd 已满：临时关闭 reserve 腾位，给排队连接发 busy 回报")
            return self.accept_one()

        # 正常路径：有空位，普通 accept
        try:
            conn, addr = self.listen_sock.accept()
        except BlockingIOError:
            return False  # 队列为空，正常
        except OSError as e:
            # 仅在罕见竞态（spare 检查与 accept 之间被其它 fd 占用）才会到这里
            self._note_accept_failure(e)
            return False

        self._register_client(conn, addr)
        return True

    def _note_accept_failure(self, e: OSError) -> None:
        # 真实的 fd 耗尽（EMFILE/ENFILE）才计数；正常路径有门控，这里只在竞态出现
        if e.errno in (errno.EMFILE, errno.ENFILE):
            self.accept_failures += 1
            self.backoff_until = time.time() + min(
                BUSY_BACKOFF_MAX, BUSY_BACKOFF_MIN * (2 ** min(self.accept_failures, 4))
            )
            self.accept_cooldown_until = time.time() + BUSY_BACKOFF_MAX
            log(f"accept 失败 #{self.accept_failures}: errno={e.errno} ({e.strerror})，"
                f"进入退避 {int((self.backoff_until - time.time()) * 1000)}ms")
        else:
            log(f"accept 出现非 fd 类错误: errno={e.errno} ({e.strerror})")

    def drain_accept_queue(self) -> None:
        # 一次事件最多连续取 16 个，避免饿死已连接设备的读数处理
        for _ in range(16):
            # 真实 EMFILE 退避期内暂停普通 accept（pending_reject 不受限，尽快回 busy）
            if not self.pending_reject and time.time() < self.backoff_until:
                break
            if not self.accept_one():
                break

    # ----- 已连接设备的读数 / 回执 -----------------------------------------
    def handle_client_read(self, client: Client) -> None:
        try:
            chunk = client.conn.recv(65536)
        except (BlockingIOError, InterruptedError):
            return
        except OSError as e:
            log(f"设备 #{client.idx} 接收异常，断开: {e}")
            self.close_client(client)
            return
        if not chunk:
            log(f"设备 #{client.idx} 断开连接")
            self.close_client(client)
            return
        client.inbuf.extend(chunk)
        while b"\n" in client.inbuf:
            line, client.inbuf = client.inbuf.split(b"\n", 1)
            if not line.strip():
                continue
            try:
                frame = json.loads(line)
            except json.JSONDecodeError:
                log(f"设备 #{client.idx} 非法帧，已忽略: {line[:120]!r}")
                continue
            if frame.get("type") == "reading":
                client.readings += 1
                ack = {
                    "type": "ack",
                    "id": frame.get("id"),
                    "device": frame.get("device"),
                    "ts": now_ms(),
                    "seq": client.readings,
                    "voltage": frame.get("voltage"),
                    "stats": self.stats(),
                }
                try:
                    self.send_frame(client.conn, ack)
                except OSError as e:
                    log(f"设备 #{client.idx} 回执发送失败，断开: {e}")
                    self.close_client(client)
                    return
            else:
                log(f"设备 #{client.idx} 未知帧类型: {frame.get('type')}")

    def close_client(self, client: Client) -> None:
        fd = client.conn.fileno()
        try:
            self.selector.unregister(fd)
        except (KeyError, ValueError):
            pass
        try:
            client.conn.close()
        except OSError:
            pass
        self.clients.pop(fd, None)

    # ----- 主循环 ----------------------------------------------------------
    def run(self) -> None:
        signal.signal(signal.SIGTERM, lambda *_: setattr(self, "stop", True))
        signal.signal(signal.SIGINT, lambda *_: setattr(self, "stop", True))

        self.listen_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listen_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listen_sock.bind((HOST, PORT))
        self.listen_sock.listen(BACKLOG)
        self.listen_sock.setblocking(False)
        self.selector.register(self.listen_sock, selectors.EVENT_READ, ("listen", None))
        log(f"TCP 监听 {HOST}:{PORT} backlog={BACKLOG}")

        # 状态文件常驻 fd：fd 耗尽期间页面仍能读到最新计数
        self.open_status_file()
        self.open_fifo()
        self.open_reserve()

        # 启动时预开诊断文件，制造“一开始就没几个空位”的机房现场
        for _ in range(DIAG_COUNT):
            try:
                self.open_diag()
            except OSError as e:
                log(f"预开诊断文件失败（fd 预算不足？）: {e}")
                break

        self.write_status()
        log(f"启动完成: {json.dumps(self.stats(), ensure_ascii=False)}")
        last_status_flush = time.time()

        while not self.stop:
            # reserve 被用掉后，在有空位时补回
            now = time.time()
            if self.reserve_fd is None and now >= self.reserve_reopen_at:
                self.open_reserve()

            # select 超时决定是否会忙循环：
            #  - pending_reject：稍短节拍，尽快给排队连接回 busy；
            #  - 真实 EMFILE 退避中：睡到退避结束；
            #  - 正常/门控满额：固定节拍（满额时 drain 直接返回，不会空转 accept）。
            if self.pending_reject:
                timeout = 0.05
            elif self.backoff_until > now:
                timeout = max(0.01, min(SELECT_TICK, self.backoff_until - now))
            else:
                timeout = SELECT_TICK
            events = self.selector.select(timeout)
            for key, mask in events:
                kind, ctx = key.data
                if kind == "fifo":
                    self.handle_fifo_read()
                elif kind == "client":
                    # 关键：fd 耗尽只影响 accept，已连接设备的读数/回执永远可处理
                    self.handle_client_read(ctx)
                # listen 事件不在此处处理，统一在下面按退避状态排空，
                # 避免“可读 -> EMFILE -> 立即可读”的 accept 忙循环

            # 每轮统一排空 accept 队列（内部尊重 backoff，pending_reject 优先）
            self.drain_accept_queue()

            # 周期刷新状态（页面 1s 轮询，0.3s 落盘足够及时）
            if time.time() - last_status_flush > 0.3:
                self.write_status()
                last_status_flush = time.time()

        self._shutdown()

    def _shutdown(self) -> None:
        log("收到退出信号，开始清理 ...")
        for client in list(self.clients.values()):
            self.close_client(client)
        for f in self.diag_files:
            try:
                f.close()
            except OSError:
                pass
        self.close_reserve()
        if self.listen_sock:
            self.listen_sock.close()
        if self.fifo_fd is not None:
            try:
                os.close(self.fifo_fd)
            except OSError:
                pass
        if self.status_fd is not None:
            try:
                os.close(self.status_fd)
            except OSError:
                pass
        try:
            os.unlink(STATUS_PATH)
        except OSError:
            pass
        log("已退出")


def main() -> int:
    fd_limit = apply_fd_limit()
    receiver = Receiver(fd_limit)
    receiver.run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
