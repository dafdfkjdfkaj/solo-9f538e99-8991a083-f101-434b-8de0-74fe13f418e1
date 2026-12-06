# 机房 UPS 接收进程 · 文件描述符（RLIMIT_NOFILE）耗尽演练

模拟机房 UPS 电压接收进程被占满文件描述符的现场：**已连接设备照常上报电压并收到
回执，新连接要么等空位、要么收到忙回报，且接收进程绝不能陷入 accept 忙循环。**

## 组件

| 组件 | 文件 | 角色 |
| --- | --- | --- |
| 接收进程（独立 TCP 进程） | `receiver/receiver.py` | 启动即 `setrlimit(RLIMIT_NOFILE)` 压低上限，基于 `selectors`（epoll）的非阻塞 TCP 服务；内置 **fd 对账引擎**（`/proc/self/fd` 逐编号实测 + 账本 `(fd,inode)` 身份比对 + 双遍一致性闸门） |
| Flask 本地演练页 | `web/app.py` + `web/templates/index.html` | 维持多条真实样例连接、发读数、开关诊断文件、发起限时探针；新增 **「fd 对账」按钮**与 `POST /api/reconcile`（经 FIFO 取接收进程同一时点快照） |
| 自测脚本 | `tests/selftest.py`、`tests/web_api_test.py`、`tests/reconcile_web_test.py`、`tests/reconcile_engine_test.py`、`tests/run_integration.sh` | 端到端验收；对账两套新测分别覆盖**满额对账 HTTP 全链路**与**同号复用/一致性闸门确定性自测** |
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
+ 每条设备连接 1 + 每个登记诊断文件 1 + 未登记孤儿诊断样例 1（对账专用，不进账本）
```

启动实测基线为 `open_fds=13/24`（4 个启动诊断 + 1 个孤儿样例 + 全部常驻 fd + reserve）。
诊断文件是接收进程里真实的 `open()` 句柄（`shared/diag/diag-N.log`），用真实连接 +
真实文件把 fd 占满。

## fd 对账按钮（值班员排查“谁占着描述符”）

原演练页在「诊断文件开关」下方新增整张 **fd 对账**卡片，点「开始对账」即可逐项核对：

* **实测侧（内核指向）**：接收进程对 `0..RLIMIT_NOFILE-1` 逐编号
  `readlink(/proc/self/fd/N)` + `os.stat` 取 **fd 编号、内核指向**
  （`socket:[inode]` / 文件路径 / `pipe:[…]` / `anon_inode:[eventpoll]` / `/dev/null`）
  与 **inode**。扫描只发系统调用、**不 open 任何新 fd**，所以 `24/24` 满额时照样能清点
  （旧的 `os.listdir('/proc/self/fd')-1` 实现满额会 EMFILE 并退回不含孤儿的账本估算，
  已替换为该数值扫描；`open_fds()` 计数随之成为最权威实测值）。
* **账本侧（接收端登记用途）**：把标准流、epoll、listen、控制 FIFO 读端、状态常驻文件、
  reserve、每条 `Client`（含首帧回填的页面设备号 `dev-xxxx/probe-xxxx`、对端地址、
  累计读数）、每个登记诊断文件整理成带 `(fd, inode)` 身份的登记项。
* **逐项判定**：`(fd,inode)` 完全一致 → 绿色「已登记」并显示用途；fd 编号在账本出现过
  但 inode 对不上（编号已被新句柄复用）→ 红色「同号复用」，**只展示冲突说明，绝不把新
  句柄归到旧用途**；实测存在而账本无登记 → 黄色「未登记」。
* **未登记样例**：接收进程启动时额外打开
  `shared/diag/diag-orphan-unregistered.log`（真实占用 1 个 fd、写入说明头），
  但**故意不加入 `diag_files` 账本**，每次对账都稳定出现在清单中（本机实测 fd=12）。
* **同一时点**：一次快照内先扫两遍 fd 表、再取账本、再扫一遍，以第二遍出清单；
  卡片底部给出恒等式 `清单行数 = 实测总数 = 已匹配 + 未登记` 与
  `账本总数 = 已匹配 + 账外缺失`，并显示快照时刻、`req_id`、表指纹。
* **一致性闸门与重试**：两遍 `fd→(inode,target)` 不一致（扫描期间编号被复用/句柄开合）、
  或账本登记项在实测表中找不到同一 `(fd,inode)`、或计数恒等式不成立时，快照
  `consistent=false` 并带 `reasons`（`scan_table_churn` / `ledger_mismatch` /
  `count_mismatch`）；网页 `/api/reconcile` 会换新 `req_id` 最多重试 4 次，仍不一致则
  返回 `retry:true`，页面显示红色提示与「重试对账」按钮，**不渲染归属结论**。
  对账全程只读，不关闭/不占用任何业务句柄；满额对账后批量上报仍 100% 收到 ACK。
* **链路**：网页 `POST /api/reconcile` → 经 `shared/control.fifo` 发
  `{action:"reconcile",req_id}` → 接收进程在主循环同一线程内生成快照，随
  `shared/status.json` 的 `reconcile` 字段（复用启动预开的常驻 status fd，满额可写）
  返回 → 网页按 `req_id` 关联并透传。网页容器不需要、也看不到接收容器的 `/proc`。

> 演示实录（本机满额 24/24 一次成功，54ms）见 `test-results/reconcile-demo.md`
> 与 `reconcile-demo.json`：24 行 = 23 项账本匹配 + fd 12 孤儿未登记。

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
# 1) 接收进程端到端（脚本会自行拉起 receiver 子进程；仅需 Python 标准库）
python3 -I tests/selftest.py

# 2) 网页 HTTP API 全链路 + 对账两套新测（脚本内拉起 receiver + web 再测试）
#    web 依赖 Flask：本机可用 python3 -m venv /tmp/venv && /tmp/venv/bin/pip install flask==3.1.3
PATH=/tmp/venv/bin:$PATH bash tests/run_integration.sh
```

`run_integration.sh` 依次跑三套：`tests/web_api_test.py`（原 9 项页面联调）、
`tests/reconcile_web_test.py`（**满额对账 13 项**：24 行逐项完整、计数同点恒等、
孤儿样例标记、满额广播全 ACK、设备/诊断同号复用归属）、
`tests/reconcile_engine_test.py`（**对账引擎 7 项**：纯装配闸门 + 真实 fd 同号复用
确定性验证，结果落 `test-results/reconcile-*.json`）。

## 实测结果（本机，FD_LIMIT=24，2026-12-06 复跑）

本沙箱**没有 Docker 守护进程/CLI 且无 root 能力**，无法实际 `docker compose up`
（见文末待补）；以下结果用与 compose 完全相同的环境变量与双进程拓扑取得
（receiver 用系统 Python 以 `python -m receiver.receiver` 同款模块方式验证过，
web 用装有 `flask==3.1.3` 的 venv），`docker-compose.yml` 已做 YAML/环境变量/
构建输入校验。

三套自动化全绿，`tests/run_integration.sh` 退出码 0：

* `tests/selftest.py`：**7/7**（含新增孤儿后预算重算：启动 `open_fds=13/24`；
  占满时 `24/24, spare=0`，11 条真实设备 + 5 个登记诊断 + fd12 孤儿；
  **满额旧连接批量上报 11/11 全部收到匹配 ACK**；wait 探针关诊断后 5.2s 接通；
  `accept_failures=0`、状态时间戳持续前进、无忙循环）。
* `tests/web_api_test.py`：**9/9**（原页面全链路，含满额 10/10 广播 ACK、
  wait 探针 `timeout→connected`、失败速率有界）。
* `tests/reconcile_web_test.py`：**13/13**（页面按钮同款 `POST /api/reconcile`）：
  * 满额对账快照 `consistent=true`、一次请求即成功（54ms 量级）；
    **清单 24 行 = 实测总数 24 = 已匹配 23 + 未登记 1**，
    **账本总数 23 = 已匹配 23 + 账外缺失 0**，三个计数恒等式全部成立；
  * 每行 fd 编号升序落在 `[0,24)`，内核指向/inode/用途完整；
    设备行数 13 与 `status.devices`、诊断行数 3 与 `status.diag_open`、
    3 个标准流、PID 全部同点对应；
  * 孤儿样例稳定在 **fd 12 → `shared/diag/diag-orphan-unregistered.log`**
    被标 `unregistered`；
  * 满额对账后页面全部 **13/13** 设备批量上报收到 ACK（对账只读、句柄不关）；
  * **设备同号复用**：`dev-150a11c2` 在 fd 8 断开销账后，新设备
    `dev-3b917be6` 恰好复用 **fd 8**（inode 切换为 20284598），快照把 fd 8
    正确归属给新设备、旧设备号无残留（每次复跑都能稳定观察到同号不同 inode）；
  * **诊断同号复用**三轮全部观察到同一 fd（如 fd 10）不同 inode 反复回收
    （如 diag-18/diag-19 一轮 inode 18268493 → 18272014），每轮快照一致、
    新文件用途登记正确。
* `tests/reconcile_engine_test.py`：**7/7** 确定性引擎测试：纯装配验证孤儿标记、
  扫描期间变化 → `scan_table_churn` 闸门、陈旧账本+同号新句柄 → `fd_reused`
  且 `purpose=null` 不张冠李戴；真实 Receiver 进程内复现
  **fd 4 上 old.log(inode …414) 关闭 → new.log 复用 fd 4(inode …415)**，
  快照归属新对象、旧用途零残留。
* 完整逐项实录见 `test-results/reconcile-demo.md`（满额 24 行表格）、
  `reconcile-demo.json` 与 `reconcile-web.json`、`reconcile-engine.json`。

基线行为在加入对账功能后保持不变：可预测的 EMFILE 不发起 accept；罕见竞态的
`accept_failures` 有界（整轮 0~5 次，2 秒增量远低于忙循环阈值），退避期间 select
真睡眠，接收进程 `%CPU≈0`、日志无刷屏；满额期间 `status.json` 持续刷新。

## 待补项 / 已知边界

* **本沙箱无 Docker**（无 `docker`/`dockerd`/podman，`CapEff=0`，无
  newuidmap/rootlesskit，user namespace 被禁），`docker compose up --build`
  未在本环境实跑；已用同一镜像内运行方式（`python -m receiver.receiver`）、
  同一 compose 环境变量与共享卷拓扑完成全部自测，并校验了 compose YAML 与构建
  输入。交付到有 Docker 的机器后应执行一次
  `docker compose up --build` 并打开 http://localhost:8000 点「开始对账」复核
  （新代码已修复全新命名卷下 `shared/diag/` 不存在导致启动预开诊断失败的隐患：
  `open_diag()` 现在会 `makedirs`）。
* 对账快照是“点击时刻”的冻结结果，前端不会用 1 秒轮询刷新它；多次点击各自独立、
  按 `req_id` 关联。极端高 churn 下若两遍扫描不一致，接口会重试 4 次后要求人工
  点「重试对账」——这是有意的保守策略（宁可提示重试，不产出可能错配的归属）。
* 状态文件用常驻 fd 原地重写（非原子 rename），读者在重写瞬间可能读到半包，
  网页/测试已做重试容忍；对账快照随状态文件下发，体积约数 KB，0.3s 节拍可承受。
  要求强一致可改双缓冲 rename（满额时 rename 需额外 fd，需重新设计预算）。
* backlog 固定为 8；极端高并发且长时间满额时，超出队列的新连接会被内核直接拒连，
  当前由探针 `error` 结果体现，未做自动限流/告警。
* 网页为单进程内存态（样例连接、探针结果存内存），重启即清空，仅用于本地演练；
  对账本身在接收进程，重启接收进程后孤儿样例会重新生成、账本重新建立。
* 未做鉴权/TLS，控制 FIFO 与页面都只面向可信本地环境。
* 页面未接无头浏览器做截图级回归（本环境无 Chromium/Playwright）；内联 JS 已通过
  `node --check`，接口契约由 13 项 HTTP 测试覆盖。
