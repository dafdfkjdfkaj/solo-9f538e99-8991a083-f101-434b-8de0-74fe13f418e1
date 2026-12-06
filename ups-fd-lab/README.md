# 机房 UPS 接收进程 · 文件描述符（RLIMIT_NOFILE）耗尽演练

模拟机房 UPS 电压接收进程被占满文件描述符的现场：**已连接设备照常上报电压并收到
回执，新连接要么等空位、要么收到忙回报，且接收进程绝不能陷入 accept 忙循环。**

## 组件

| 组件 | 文件 | 角色 |
| --- | --- | --- |
| 接收进程（独立 TCP 进程） | `receiver/receiver.py` | 启动即 `setrlimit(RLIMIT_NOFILE)` 压低上限，基于 `selectors`（epoll）的非阻塞 TCP 服务 |
| Flask 本地演练页 | `web/app.py` + `web/templates/index.html` | 维持多条真实样例连接、发读数、开关诊断文件、发起限时探针 |
| 自测脚本 | `tests/selftest.py`、`tests/web_api_test.py`、`tests/run_integration.sh` | 端到端验收 |
| 编排 | `Dockerfile`、`docker-compose.yml` | 两个容器 + 共享卷 |

两个进程解耦：

* **数据面**：设备 → 接收进程的真实 TCP 长连接，换行分隔 JSON（`reading`/`ack`/`busy`）。
* **控制面**：网页 → named pipe（`shared/control.fifo`），只在写入瞬间占一个 fd，
  不常驻 TCP。
* **状态面**：接收进程用**启动时预开的常驻 fd** 原地重写 `shared/status.json`，
  即使 fd 耗尽，页面仍能读到最新计数（`open_fds`、`spare_slots`、`accept_failures`、
  `busy_sent`、退避剩余等）。

## fd 预算（FD_LIMIT=24，运行时实测为准）

```
stdin/out/err 3 + epoll 1 + listen 1 + 控制FIFO 1 + 状态文件 1 + reserve 0/1
+ 每条设备连接 1 + 每个诊断文件 1
```

诊断文件是接收进程里真实的 `open()` 句柄（`shared/diag/diag-N.log`），用真实连接 +
真实文件把 fd 占满。

## 满额时的 accept 策略（核心）

1. **有空位** → 普通 `accept`，注册为非阻塞长连接，后续读数/回执正常处理。
2. **无空位但持有 reserve fd** → 关闭 reserve 腾出 1 个名额，取出 backlog 里的下一个
   连接，立即回 `busy` 帧后关闭（`pending_reject` 保证腾位名额不会被普通连接吞掉），
   之后在出现 ≥2 个空位（`RESERVE_HEADROOM`）时补回 reserve。
3. **无空位且无 reserve** → **直接门控，不发起 `accept` 系统调用**，排队连接留在
   backlog 等空位（客户端表现为等待/超时）。

这样可预测的 EMFILE 根本不会被发起；只有「spare 检查与 accept 之间名额被抢占」的
罕见竞态才真正返回 EMFILE，计入 `accept_failures` 并指数退避（50ms→250ms 封顶）。
主循环的 `select` 在退避/门控期间真正睡眠，**不会 accept 忙循环**。

> 开发中实测过两个反模式并已修复：① reserve「补开占掉唯一空位 → 再 EMFILE → 再补」
> 的乒乓，会把失败计数刷到每秒数万；② 满额仍反复发起注定 EMFILE 的 accept。
> 现在用「reserve 安全余量 + 满额门控」从源头消除。

## 探针语义（网页可配）

* `wait`：拿到 busy/超时就按间隔重试，直到接通或限时到期。
* `failfast`：拿到 busy/拒绝/超时立即结束。
* 判定：**收到本次读数的 ACK 回执才算 `connected`**；收到 busy 记 `busy`；
  连接错误记 `error`；到期无答复记 `timeout`。页面展示每次尝试、总耗时与
  接收进程实际 `accept_failures`。

## 运行

### Docker Compose（推荐交付方式）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

`docker-compose.yml` 同时在容器层面给 receiver 设了 `ulimits.nofile`，进程内部再
`setrlimit` 收紧到 24，便于在小预算下真实占满。

### 不用 Docker 的本地自测

```bash
# 1) 接收进程端到端（脚本会自行拉起 receiver 子进程）
python3 -I tests/selftest.py

# 2) 网页 HTTP API 全链路（脚本内拉起 receiver + web 再测试）
bash tests/run_integration.sh
```

## 实测结果（本机，FD_LIMIT=24）

`tests/selftest.py` 与 `tests/web_api_test.py` 均全绿（7/7、9/9，且多次复跑稳定）：

* 用 12 条真实连接 + 诊断文件把 fd 占满到 `open_fds=24/24, spare_slots=0`；
* **满额时旧连接批量上报 12/12、10/10 全部收到匹配 ACK**；
* 满额新探针：`failfast` 收到超时/busy；`wait` 探针先经历 `timeout → busy` 重试，
  关闭 2 个诊断文件后在限时内 `connected`（含每次尝试与毫秒级耗时）；
* 关诊断文件腾出名额后原进程恢复接入，新连接握手通过、旧连接照常上报；
* 整轮 `accept_failures` 仅 0~2 次（罕见竞态），无连接压力的 2 秒窗口增量为 0，
  接收进程 `%CPU≈0`，日志无刷屏——确认无忙循环；
* 满额期间 `status.json` 持续刷新，页面计数不中断。

## 待补项 / 已知边界

* 本机环境无 Docker，**compose 文件已按规范编写但未在本环境实跑**，仅在同等进程
  模型下完成自测；上线前应执行一次 `docker compose up --build` 复核。
* 状态文件用常驻 fd 原地重写（非原子 rename），读者在重写瞬间可能读到半包，
  网页/测试已做一次重试容忍；要求强一致可改为双缓冲 rename（满额时 rename 需
  额外 fd，需要重新设计预算）。
* backlog 固定为 8；极端高并发且长时间满额时，超出队列的新连接会被内核直接拒连，
  当前由探针 `error` 结果体现，未做自动限流/告警。
* 网页为单进程内存态（样例连接、探针结果存内存），重启即清空，仅用于本地演练。
* 未做鉴权/TLS，控制 FIFO 与页面都只面向可信本地环境。
