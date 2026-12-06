#!/usr/bin/env python3
"""通过 Flask 演练页 HTTP API 做完整联调（模拟人在页面上的操作）。"""
import json, time, urllib.request

BASE = "http://127.0.0.1:8000"

def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data,
                                 headers={"Content-Type": "application/json"}, method=method)
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.load(r)

def status():
    return call("GET", "/api/status")

checks = []
def check(name, ok, detail):
    checks.append((name, ok, detail))
    print(("PASS" if ok else "FAIL"), name, json.dumps(detail, ensure_ascii=False)[:200])

# 1) 建 10 条样例连接
r = call("POST", "/api/devices/open", {"count": 10})
check("建立10条样例连接", len(r["opened"]) == 10 and not r["failed"],
      {"opened": len(r["opened"])})

# 2) 未满额批量上报
r = call("POST", "/api/devices/readings/broadcast", {"voltage": 220.1})
check("未满额批量上报全 ACK", r["ok"], {k: r[k] for k in ("ok_count", "total")})

# 3) 诊断文件占满
for _ in range(6):
    call("POST", "/api/diag/open")
st = status()
check("诊断文件占满 fd", st["spare_slots"] == 0 and st["open_fds"] == st["fd_limit"],
      {k: st[k] for k in ("open_fds", "fd_limit", "spare_slots", "diag_open")})

# 4) 满额下旧连接照常
r = call("POST", "/api/devices/readings/broadcast", {"voltage": 223.4})
check("满额时旧连接全部收到 ACK", r["ok"], {k: r[k] for k in ("ok_count", "total")})

# 5) failfast 探针
call("POST", "/api/probe", {"mode": "failfast", "timeout": 5})
time.sleep(6)
p = call("GET", "/api/probes")["probes"][0]
check("failfast 探针快速结束(busy/error/timeout)", p["result"] in ("busy", "error", "timeout"),
      {"result": p["result"], "elapsed_ms": p["elapsed_ms"]})
ff_failures = status()["accept_failures"]

# 6) wait 探针进行中关诊断文件
call("POST", "/api/probe", {"mode": "wait", "timeout": 12, "retry_interval": 0.5})
time.sleep(3)
call("POST", "/api/diag/close")
call("POST", "/api/diag/close")
time.sleep(4)
p = call("GET", "/api/probes")["probes"][0]
check("wait 探针限时内接通且含重试记录",
      p["result"] == "connected" and len(p["attempts"]) >= 1,
      {"result": p["result"], "elapsed_ms": p["elapsed_ms"],
       "attempts": [a["result"] for a in p["attempts"]]})

# 7) 关键：再制造一轮满额 + 新连接压力，持续 8 秒，核对失败计数不爆炸
for _ in range(3):
    call("POST", "/api/diag/open")
st = status()
import socket
socks = []
t0 = time.time()
probe_conns = 0
while time.time() - t0 < 8:
    try:
        s = socket.create_connection(("127.0.0.1", 9000), timeout=1)
        probe_conns += 1
        socks.append(s)
        time.sleep(0.1)
    except OSError:
        pass
f0 = status()["accept_failures"]
time.sleep(2)
f1 = status()["accept_failures"]
# backlog 残留连接会按退避节拍(约4次/秒,select 真睡眠)重试，因此有界增长属正常；
# 真正的忙循环会是每秒数万次。这里断言 2 秒增量远低于忙循环量级（阈值 40）。
check("accept 失败速率有界（退避生效、非忙循环）", f1 - f0 <= 40,
      {"delta_idle_2s": f1 - f0, "rate_per_sec": round((f1 - f0) / 2, 1),
       "total_failures": f1, "probe_conns": probe_conns})
for s in socks:
    s.close()

# 8) 关诊断恢复接入（有空位时至少 1 条握手成功；满额被 busy 的进 failed）
call("POST", "/api/diag/close")
call("POST", "/api/diag/close")
time.sleep(0.5)
r = call("POST", "/api/devices/open", {"count": 2})
st = status()
check("关诊断后原进程恢复接入（至少1条握手成功，拒连进 failed）",
      len(r["opened"]) >= 1 and len(r["opened"]) + len(r["failed"]) == 2,
      {"opened": r["opened"], "failed": r["failed"],
       "devices": st["devices"], "spare": st["spare_slots"]})

# 9) 恢复后旧连接仍正常（失败时打印具体设备与原因）
r = call("POST", "/api/devices/readings/broadcast", {"voltage": 218.9})
if not r["ok"]:
    for x in r["results"]:
        if not x["ok"]:
            print("  失败设备明细:", json.dumps(x, ensure_ascii=False))
check("恢复后旧连接照常上报", r["ok"], {k: r[k] for k in ("ok_count", "total")})

st = status()
print("\n最终状态:", json.dumps({k: st[k] for k in
      ("open_fds", "spare_slots", "devices", "diag_open", "accept_failures", "busy_sent", "reserve_held")},
      ensure_ascii=False))
failed = [c for c in checks if not c[1]]
print(f"\n联调汇总: {len(checks)-len(failed)}/{len(checks)} 通过")
raise SystemExit(1 if failed else 0)
