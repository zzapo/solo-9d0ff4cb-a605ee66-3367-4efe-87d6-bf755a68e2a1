# 老化架控台 · 父退急停（PR_SET_PDEATHSIG）排障网页

一个**真实运行本地 Linux ELF** 的排障演示，用来定位并复现下面这个典型故障，
同时给出稳态修复并可一键对比。

## 一、故障现象与根因

老化架槽位初温 25℃。1 号槽两段升温 `15、10`，本应跑到 `40℃、50℃` 并出具合格单。
控台改造为“由短命接单线程拉起带父退急停的槽位子进程”后：

- 接单线程一退出，**控台主进程仍活着**；
- 槽位子进程却在首段到 `40℃` 后收到终止信号停机，不出合格单。

### 根因：`PR_SET_PDEATHSIG` 是线程级语义，不是进程级

槽位子进程启动时调用：

```c
prctl(PR_SET_PDEATHSIG, SIGTERM);
```

内核把这个“父退急停”信号绑定到 **调用 `fork()` 的那个线程**（准确地说是子进程
创建时父进程中实际执行 fork 的线程），而不是整个父进程。因此：

| 模式 | 谁 fork 槽位子进程 | 接单线程退出后 | 结果 |
|------|------------------|--------------|------|
| `buggy`（原样复现） | 每次派单新建的**短命接单线程**亲自 fork | 该线程消失 → pdeath 触发 | 子进程在首段 40℃ 收 `SIGTERM` 停机 |
| `steady`（稳态修复） | 与控台同生命周期的**常驻监督线程** fork | 接单线程只转交、派完即退，监督线程不退出 | 在途子进程不被误杀，正常跑完全段 |

> 本仓库 `tests/pdeath_probe.c` 是一个最小内核探针，可独立验证上述线程级语义。

## 二、两种模式的设计

### buggy —— 原样复现
- 每条派单由新建的 `order-acceptor`（接单线程）**亲自 fork+exec** 槽位子进程；
- 子进程 `prctl(PR_SET_PDEATHSIG, SIGTERM)` 绑定到该接单线程；
- 接单线程陪跑到首段到温、完成停检交接后退出（真实系统中接单线程要做收尾），
  它一退出，子进程立即收到 `SIGTERM`，落 `ESTOP@40`，**不出合格单**；
- 控台主进程与收尸线程不受影响、继续存活。

### steady —— 稳态联动
- 控台启动即拉起常驻 `slot-supervisor`（监督线程），所有子进程都由它 fork；
- 短命接单线程只把请求经管道转交给监督线程，**派完即退、不留驻**；
- 监督线程不退出，所以在途子进程不会被误杀；
- 网页强杀控台主进程（`SIGKILL`，不做退出清理）时，监督线程随之消亡，
  两个在途子进程 **1 秒内**被 pdeath 急停，**不留孤儿、不出合格单**；
- 重拉控台后自动扫描数据目录装载历史槽位状态，旧合格单照常可查、可继续派单。

## 三、目录结构

```
.
├── src/
│   ├── aging_console.c   # 控台 ELF：UNIX socket 服务，双模式，线程/状态/收尸/监督
│   └── slot_worker.c     # 槽位子进程 ELF：升温曲线、停检、pdeath、急停、合格单
├── web/
│   ├── app.py            # 排障网页后端（Python 标准库，无第三方依赖）
│   └── static/index.html # 排障前端（进程/线程/信号/温度/合格单一目了然）
├── tests/
│   ├── pdeath_probe.c    # 内核线程级 pdeath 语义探针
│   ├── e2e_scenarios.py  # 三场景端到端断言（43 项）
│   ├── incident_records_e2e.py # 事故记录回归（SIGHUP@40/重拉/代次围栏/原因未知/完检，41 项）
│   ├── web_api_e2e.py    # 网页 HTTP API 全链路测试
│   └── console_cli.py    # 控台 socket 命令行小工具
├── Dockerfile
├── docker-compose.yml
└── Makefile
```

## 四、运行方式

### 方式 A：Docker Compose（推荐）

```bash
docker compose up --build -d
# 打开浏览器
open http://localhost:8080      # macOS
# 或浏览器手动访问 http://<主机IP>:8080
docker compose down             # 停止
```

容器内编译并运行两个 ELF，再启动 Web 后端。`prctl`、`fork/exec`、`/proc`
都是宿主机内核原生能力，compose 使用 `pid: host` 以便页面做孤儿进程检查，
**不需要特权容器**。

### 方式 B：本地直接运行（无 Docker）

依赖：`gcc`、`python3`（仅标准库）、`procps`（提供 pgrep）。

```bash
make build          # 编译 bin/aging_console 与 bin/slot_worker
make run            # 启动排障网页，默认 :8080
# 浏览器访问 http://localhost:8080
```

### 方式 C：只跑自动化测试

```bash
make test                       # 三场景 43 项端到端断言
make test-incident              # 事故记录回归 41 项（SIGHUP/重拉/围栏/未知原因/完检）
python3 -I tests/web_api_e2e.py # 网页 HTTP API 全链路
gcc -O2 -pthread tests/pdeath_probe.c -o /tmp/probe && /tmp/probe  # 内核探针
```

也可以直接跑事故回归（自带临时端口与独立数据目录）：

```bash
python3 -I tests/incident_records_e2e.py
```

## 五、页面操作与验收路径

1. 模式选 **buggy**，点“拉起/重拉控台”；对 1 号槽派单 `15,10`（停首段）。
   - 页面可见：控台主进程号、存活线程数（接单线程退出后回落到 2）、
     **已退出的接单线程 TID**；
   - 槽位卡片：子进程号、**实收 SIGTERM(15)**、停在 **40℃ 的 ESTOP 未完检**、无合格单。
2. 模式切 **steady**，重拉控台；点“稳态并发：同时派 1、2 号槽并停首段”。
   - 两槽分别停在 **40 / 45**，接单线程均登记为已退出、不留驻，稳定线程数 3；
   - 分别点“放行次段”，两槽各跑到 **50 / 60**，各出一份合格单。
3. 两槽同停首段时，点“**网页强杀主进程 (SIGKILL)**”：
   - 主进程不做退出清理；两个在途子进程 1 秒内急停，进程表无 slot-worker、无孤儿、无合格单。
4. 再点“拉起/重拉控台”：历史槽位状态被重新装载，旧合格单在“合格单”区照常可查，且可继续派单。

## 六、关键实现细节（排障要点）

- **握手管道**：子进程装好 `PR_SET_PDEATHSIG` 后通过管道回一个字节，父进程确认后
  才让接单线程进入退出流程，避免“信号先于 prctl 安装”的竞态。
- **fd 隔离**：fork 后子进程遍历关闭除握手管道写端外的所有 fd，防止继承客户端
  连接 socket 导致 `recv` 永远等不到 EOF。
- **引用计数 + 独立条件变量**：`spawn_req` 在 conn 线程、接单线程、监督线程间共享，
  用引用计数管理生命周期；`spawned` 条件只有 conn 一个等待者，杜绝多重等待丢信号。
- **状态原子落盘**：所有 JSON 状态先写临时文件再 `rename`，页面轮询不会读到半截文件。
- **急停不出单**：worker 收到信号后只落 `ESTOP` 状态（含实收信号、停检温度），
  只有全部段位完成才写合格单。

## 七、事故记录与槽位卡对账（SIGHUP / 重拉 / 代次围栏 / 原因未知）

排障页的槽位卡不再只信 worker 自己的状态文件，而是把四方证据按“派单代次”对账：

1. **工单账本 `data/orders/order-<seq>.json`**：控台每次成功拉起子进程就建一笔
   单调递增的工单（`order_seq`/`order_id`），绑定本次 `worker_pid`、温升段、目标温度，
   并原子落盘；收尸、对账、完检、未知判定都会更新它。`data/events.log` 则追加保存事件流。
2. **四方对账**（`web/app.py::_reconcile_card` 与控台 `order_reconcile`）：
   工单账本（控台 `waitpid` 亲见的信号/退出码）＋ worker 的 `slotN_state.json`
   （最后实测温度、相位、ESTOP/合格单）＋ `console_state.json` 槽位记录 ＋ `/proc` 存活。
   worker 被 **SIGHUP(1)** 等未安装处理器的信号直接带走时来不及写 ESTOP，状态文件会停在
   `HOLD@40, alive:true`；控台收尸仍记下“被信号 1 终止”，卡片据此显示
   **`因 SIGHUP 退出（信号 1）`、最后实测 40℃、未完检、无合格单**，并显示本次 PID。
3. **重拉不丢**：控台重启时扫描 `orders/` 与 `events.log` 回填账本和事件流；
   旧的 SIGHUP 记录（同单号、同 PID、40℃、信号 1）在新控台与网页上仍完整可见。
4. **代次围栏**：槽位卡只渲染每槽 `order_seq` 最大的当前工单；收尸回报按 `pid→工单`
   精确归属，旧工单的退出只更新它自己的账本与历史表，**不会覆盖同槽下一笔新进程**
   （新 PID、在途、新温度）。页面 ⑤b 表格保留全部代次记录。
5. **原因未知**：若控台先退出（SIGKILL/被杀），子进程随后才消失，且控台没能 `waitpid`、
   worker 也没来得及落 ESTOP（如被 SIGKILL），任何一侧都没有退出原因，则卡片显示
   **`已退出 · 原因未知`**（不编造信号）；重拉控台后对账线程会把该历史单落为
   `exited_unknown`。若任一側留下了证据（例如 pdeath 的 SIGTERM 被 worker 捕获并落了
   ESTOP/15），则仍如实显示对应信号与温度。

对应自动化回归：`make test-incident`（`tests/incident_records_e2e.py`，41 项），
覆盖 B/C/D/E 四条路径；原有 `make test` 43 项与 `tests/web_api_e2e.py` 保持全绿。
