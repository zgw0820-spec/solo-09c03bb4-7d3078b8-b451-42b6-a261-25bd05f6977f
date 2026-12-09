# 过磅采集 · 调试管道卡单排障演练（FastAPI + Docker Compose）

> 场景：过磅单已经归档，但调试采集器暂停读取后，模拟地磅收不到回执。
> 本项目用一套可复现的演练把故障机理、strace 取证、网页在线修复、原进程补积压、
> 重报幂等去重、恢复后重新启用调试输出完整做了出来，并附带**真实试跑报告与 strace 原始记录**。

- 排障页：FastAPI 单页控制台（`http://localhost:8000/`），可在线暂停读端、抓取 strace、
  **一键停用/重新启用调试输出**、触发重报原单，并对照切换前后的 PID、回执单号、归档条数与补齐耗时。
- 模拟地磅：持续以约 6 单/秒、24 并发线程报送含 `ticket_no` + `weight_kg` 的过磅单，
  自带控制口可由它本人重报指定原单（走真实 HTTP 链路）。
- 演练编排：`docker-compose.yml` 三个服务 `collector` / `scale` / `drill(profile)`；
  也提供本机无 Docker 的 `scripts/native_run.sh`（同一套代码 + 用户态 strace 包装）。

---

## 1. 故障机理（为什么“单已归档、回执却没了”）

采集器受理每张过磅单的顺序被刻意固定为：

```
POST /api/tickets
  ├─ 1) SQLite 归档 tickets（ticket_no 主键，幂等）
  ├─ 2) 向“本地调试管道”同步写一行 DBG 调试记录   ← 阻塞点
  └─ 3) 生成并落库 receipts，HTTP 返回回执给地磅
```

调试管道是采集器进程内一条真实的 Unix `pipe()`，写端在请求线程，读端是专用读线程，
读出来追加到 `data/debug-pipe.log`。演练把管道容量用 `F_SETPIPE_SZ` 压到最小页 **4096 字节**。

1. 网页/API“暂停调试读端”后，读线程停止 `read`（读端 fd 保持打开），调试行只进不出；
2. 约 20~50 行（约 7 秒）后管道写满，之后每个请求线程的 `os.write()` 同步阻塞在内核里；
3. 因为阻塞发生在“归档之后、回执之前”，现象正是：
   **`tickets` 归档条数持续上涨，`receipts` 与地磅收到的回执全部停滞**；
4. `strace -f -tt -T -yy` 实测到工作线程停在
   `write(7<pipe:[1348129649]>, "DBG ... ticket=WB...", 113 <unfinished ...>)`，
   恢复时续行为 `<... write resumed>) = -1 EPIPE (Broken pipe) <8.5s>`，
   且 `/proc/<pid>/fd` 映射显示 `6/7 -> pipe:[同一 inode]` —— 拖住回执的就是这条调试管道；
5. 网页点“停用调试输出”：置开关 `enabled=False`，并**关闭管道读端 fd**。
   内核立即把所有阻塞写唤醒为 `EPIPE`；调试写异常被受理层吞掉（调试永远不能拖死回执），
   **同一个 PID 的原进程**在约百毫秒内补回全部 24 张积压回执，并继续受理新单；
   此时调试读端始终处于暂停状态、进程没有重启；
6. 重报卡单原单：`tickets.ticket_no` 主键保证该单号始终只有 1 行，`report_count+1`，
   并幂等返回原回执单号；
7. 全部恢复后点“重新启用调试输出”：建立**全新管道（新 inode/新读线程）**，调试流恢复。

> 实现中还修掉了一个真实的线程池饥饿陷阱：受理路径若用 `async def + asyncio.to_thread`，
> 在 8 核机器上 asyncio 默认执行器只有 12 个线程，全部被管道阻塞写占满后，
> 停用接口自己的 `to_thread(close)` 会排队等死锁。最终受理与控制端点都改为 FastAPI
> 同步端点（AnyIO 线程池，启动时把上限提到 256），关键关闭动作一定能拿到线程。

---

## 2. 架构与组件

```
                         Docker Compose 网络
┌──────────────────────┐   POST /api/tickets (单号+重量)   ┌─────────────────────────────┐
│  scale (模拟地磅)     │ ───────────────────────────────▶ │  collector (FastAPI)          │
│  scale/scale_sim.py   │                                  │  collector/app/main.py       │
│  · 6 单/s, 24 并发    │ ◀─────────────────────────────── │  · 排障页 GET /              │
│  · 事件 JSONL         │        回执 receipt_no           │  · 受理: 归档→调试管→回执     │
│  · 控制口 :8081       │   POST /control/replay (本机)    │  · /api/debug/* 在线开关      │
│    (触发真实重报)      │ ◀────────────────────────────── │  · /api/drill/* 演练/对照     │
└──────────┬───────────┘                                  │  · SQLite: archive.db        │
           │ 共享卷 ./data                                 │  · DebugPipeManager (pipe)   │
           ▼                                               │  · strace 采集/解析           │
   data/scale-events.jsonl                                └──────────────┬──────────────┘
                                                                          │ 共享卷 ./data
                                                          data/archive.db, data/traces/*.log
                                                          data/debug-pipe.log
┌──────────────────────┐
│ drill (profile=drill) │  一次性驱动器 scripts/run_drill.py：
│  scripts/run_drill.py │  重置→暂停→等写满→strace→网页停用→等补齐
│                       │  →地磅重报原单→交叉直报→重新启用→出报告
└──────────────────────┘
```

| 组件 | 说明 |
|---|---|
| `collector` | FastAPI + uvicorn，端口 `8000`；镜像内已装 `strace`；compose 授予 `SYS_PTRACE` 以便网页触发 `strace -p 1` |
| `scale` | 与 collector 共用同一镜像、不同 `command`；模拟地磅，控制口 `8081` 映射到宿主便于手工触发重报 |
| `drill` | `profiles: ["drill"]`，不会随 `docker compose up` 启动；运行端到端演练并把报告写到 `./reports` |
| 卷 | `./data`（SQLite、地磅事件、调试日志、strace）、`./reports`（报告与原始证据） |

---

## 3. 目录结构

```
.
├── docker-compose.yml          # 三服务编排（collector / scale / drill profile）
├── requirements.txt            # fastapi + uvicorn（演练脚本与地磅仅用标准库）
├── .dockerignore
├── collector/
│   ├── Dockerfile              # python:3.12-slim + strace，COPY 全部组件
│   └── app/
│       ├── main.py             # FastAPI 路由：受理、排障页、控制、演练、strace
│       ├── dashboard.html      # 排障页（单文件原生 JS，中文控制台）
│       ├── event_reader.py     # 地磅事件新旧读取方式：legacy 整文件 / tail 尾部反向块读 + 运行中开关
│       ├── debug_pipe.py       # 调试管道：pipe/读线程暂停/写满阻塞/停用唤醒/换代
│       ├── storage.py          # SQLite：tickets 主键幂等、receipts、drill_events
│       ├── drill.py            # 演练状态机、前后对照快照、补齐判定、重报核验
│       ├── trace.py            # strace 采集 + 日志解析（合并 unfinished/resumed 行）
│       └── config.py
├── scale/
│   └── scale_sim.py            # 模拟地磅：持续报送 + 事件流 + :8081 重报控制口
├── scripts/
│   ├── run_drill.py            # 端到端演练驱动器（标准库，compose/本机通用）
│   ├── gen_sample_logs.py      # 本地生成约 16MiB / 128MiB 地磅事件 JSONL 样例
│   ├── verify_event_reader.py  # 新旧读取方式 31 项端到端验证（轮转/空文件/半行/慢查询并发）
│   ├── compose_drill.sh        # Docker Compose 一键演练包装
│   ├── native_run.sh           # 无 Docker 本机试跑（venv + 解包 strace 外部包装）
│   └── native_stop.sh
└── reports/
    ├── drill-report-<ts>.md    # 最近一次真实演练报告（人读）
    ├── drill-result-<ts>.json  # 全量结构化结果（.gitignore）
    └── artifacts/              # strace 原始日志、fd 映射、卡单快照、组件日志
```

---

## 4. 用 Docker Compose 演练（交付主路径）

前置：Docker Engine + Compose v2，能访问 PyPI 与 Debian 源（构建镜像时安装依赖与 strace）。

```bash
# 1) 构建并启动 collector + scale（后台）
docker compose up -d --build

# 2) 打开排障页
#    浏览器: http://localhost:8000

# 3a) 手动演练（在网页上按顺序点按钮，每步都有实时数据）：
#     ① 暂停调试读端
#     → 等“积压待回执/管道阻塞写线程”上涨到 ~24、管道内核积压 ≈ 4096
#     → 点“🔍 抓取 strace 实测”（选 16s；可在采集窗口内点②）
#     ② 网页停用调试输出（关键修复）
#     → 观察“补齐耗时”横幅、右侧补回回执清单、PID 前后一致
#     → 点“↻ 重报卡单原单（经模拟地磅）”核验只留一条归档
#     ③ 恢复后点“重新启用调试输出”，确认新管道 inode 与字节流恢复
#
# 3b) 或一键自动演练（等价于把上面的点击用同一组 API 自动化）：
docker compose --profile drill run --rm drill
# 等价包装： bash scripts/compose_drill.sh
```

自动演练结束后：

- 终端打印 `检查 11/11 通过`；
- 报告：`reports/drill-report-<时间戳>.md`
- 结构化数据：`reports/drill-result-<时间戳>.json`
- 原始证据：`reports/artifacts/stuck-*.log`（容器内 strace 记录）、`fd-map-*.txt`

常用运维：

```bash
docker compose ps
docker compose logs -f collector scale
docker compose down          # 停止；加 -v 可连同 ./data 数据卷内容清理（卷是 bind mount）
```

---

## 5. 本机无 Docker 时的等价试跑（本次交付前实际执行的方式）

当前交付环境没有 Docker 守护进程、无 root/`CAP_SYS_PTRACE`、用户命名空间被禁，
因此无法在这里真正执行 `docker compose`；我用**同一套应用代码**在本机完成了真实试跑：

```bash
bash scripts/native_run.sh            # 建 venv 装依赖、解包用户态 strace 6.1+libunwind、
                                      # strace 作为父进程 -f 包装启动 collector、启动 scale、
                                      # 运行 scripts/run_drill.py，产出报告
bash scripts/native_run.sh --keep     # 演练后保留进程，可开 http://127.0.0.1:8000 看页面
bash scripts/native_stop.sh           # 停止
```

`native_run.sh` 把 strace 的 `LD_LIBRARY_PATH` 指向解包到 `.tools/` 的 libunwind，
不需要 root；外部 strace 从进程启动就跟踪全部线程，完整录到“阻塞入口 → 停用 → EPIPE 返回”。

---

## 6. 实测结果（最近一次全绿演练 `20261208-165553`，本机真实运行）

> 完整内容见 `reports/drill-report-20261208-165553.md` 与
> `reports/drill-result-20261208-165553.json`；原始 strace：`reports/artifacts/native-strace.log`
> （619 KB，24 条 EPIPE 样本）、fd 映射：`reports/artifacts/fd-map-20261208-165107.txt`。

| 环节 | 实测数字 |
|---|---|
| 采集器 PID（切换前/后） | `1464` → `1464`（**原进程未重启**） |
| 调试管道 | 容量 4096 B；暂停后约 6.6 s 写满，内核积压 4025 B；故障代次 inode `1348129649` |
| 卡单规模 | 停用 T0 冻结积压 **24 张**已归档未回执单（24 个地磅并发请求全部阻塞在管道 write） |
| strace 取证 | 对 `pipe:[1348129649]` 的 write：78 次调用，其中 **24 次长阻塞/EPIPE**，最大单次阻塞 **8.515 s**；日志含 `write(7<pipe:[…]>, "DBG … ticket=WB20261208-WB01-000082 …", 113 <unfinished …>)` 与 `<... write resumed>) = -1 EPIPE <…s>`；`/proc/1464/fd` 中 `6/7 -> pipe:[1348129649]` |
| 网页停用后补齐 | 服务端时间差 **168 ms** 补回 24 张回执；驱动器轮询观测 **480 ms** |
| 地磅视角 | 24 条原始回执事件覆盖 24 张单；首批/末批回执到达相对 T0 为 **+28 ms / +313 ms**；地磅侧单请求测得等待 4.8~8.7 s（即真实卡单时长） |
| 前后归档/回执条数 | 基线 **18 归档 / 18 回执** → 补齐后 **108 / 108**（报告对照表）；恢复后继续受理，归档 124 → 145 |
| 重报原单 `WB20261208-WB01-000082` | 该单号归档行数 **1→1（Δ=0）**，`report_count 1→2`；返回原回执 `R20261208-000055`；驱动器再直接重报一次仍 `duplicate=true`、回执不变 |
| 重新启用调试输出 | 新代次 gen2、新 inode `1348137859`、新读线程立即消费（`bytes_read=230B` 并持续增长） |
| 自动检查 | **11/11 PASS，进程退出码 0** |

页面“切换前后对照”面板展示的就是上述结构：两张快照卡（PID/调试状态/归档条数/回执条数/
基线回执单号 vs 本次补回的 `R… ← WB… · 重量 · 等待 ms` 清单）、大号补齐耗时横幅、
重报去重卡与四项 verdict 徽章；strace 面板给出元凶 inode、统计与关键实测行。

---

## 7. 排障页与 API 一览

页面 `GET /` 为自包含单文件（无构建步骤、无外部 CDN），每秒轮询状态。主要 API：

| 方法/路径 | 作用 |
|---|---|
| `POST /api/tickets` | 地磅报送过磅单 `{ticket_no, weight_kg, vehicle?}` → 回执（主键幂等） |
| `GET /api/health` / `GET /api/status` | PID、uptime、归档/回执/积压计数、管道 inode/积压字节/阻塞线程明细 |
| `POST /api/debug/reader/pause` / `/resume` | 暂停/恢复调试管道读端 |
| `POST /api/debug/output/disable` | **在线停用调试输出并关闭读端，唤醒阻塞写**（关键修复） |
| `POST /api/debug/output/enable` | 重建管道与读线程，恢复调试输出 |
| `POST /api/drill/reset` | 清空业务数据并换新管道（演练可重复） |
| `POST /api/drill/strace` `{seconds}` | 容器内 `strace -f -p <pid>` 限时采集并解析 |
| `GET /api/drill/traces` / `/trace/analyze?name=` / `/trace/raw?name=` | trace 清单、结构化解析、原始日志 |
| `POST /api/drill/replay-original` `{ticket_no?}` | 经地磅控制口触发重报并核验去重 |
| `GET /api/drill/state` / `/comparison` | 演练状态机与前后对照（PID/单号/条数/耗时/verdict） |
| `GET /api/receipts` / `/api/tickets` / `/api/scale/events` | 明细与地磅事件流（事件端点支持 `mode=tail|legacy`、`delay_ms`，返回本次读入字节与同期回执耗时，见第 11 节） |
| `GET/POST /api/event-reader/mode` | 运行中切换地磅事件读取方式（`tail` 新方式 / `legacy` 旧方式），进程不重启 |
| `http://localhost:8081/control/replay`（scale 容器） | 模拟地磅控制口：`POST {ticket_no, weight_kg}` 触发本人重报 |

---

## 8. 交付前试跑中实际发现并修复的问题

不是一次性写对的——按要求“核对改动并试跑卡单和恢复”，前几轮真实试跑暴露并修复了：

1. **线程池饥饿自锁（最关键）**：首跑在卡单后停用请求 30s 超时。根因是受理用
   `asyncio.to_thread` 占用 asyncio 默认池（8 核→12 线程），12 个线程全阻塞在管道写，
   停用动作的 `to_thread(close)` 排队等死锁。改为同步端点走 AnyIO 大线程池（256）后，
   24 个地磅并发全部能同时阻塞、停用瞬间执行并唤醒全部写者。
2. **重跑去重的统计口径**：初版用“全库 `COUNT(*)` 前后差”判定，重报等待窗口内地磅仍在
   报新单号导致 Δ=1 误报 FAIL。改为按**被重报单号自身的归档行数（恒为 1）**判定，
   全库增长仅作对照展示。
3. **strace 长阻塞行是两段式**：`write(...) <unfinished ...>` 与 `<... write resumed>) = EPIPE <dur>`
   分行，初版解析器只认完整行导致样本为 0；解析器改为按 TID 合并入口/续行后，
   稳定提取 24 条 EPIPE 与秒级耗时。
4. **报告快照时序**：报告最初在重报/重新启用之前取 comparison，导致第 3 节“未执行重报”、
   恢复信息为空；改为全部步骤完成后取最终对照。
5. **观测反馈膨胀**：曾让采集器进程内解析正在被外层 strace 跟踪的实时日志，读取 syscall
   被 strace 回记进同一文件造成日志涨到 GB 级、解析超时；改为演练驱动器在独立进程本地解析
   外部 trace，且本机 strace 收窄跟踪范围，证据日志降到 ~0.6 MB。

每轮修复后都重跑了完整卡单→恢复流程，最终 `11/11 PASS`。

---

## 9. 未完成 / 限制事项（如实说明）

- **本沙箱没有 Docker 守护进程，且无 root/CAP_SYS_PTRACE、用户命名空间被禁**，
  因此 `docker compose up` 与容器内 `strace -p 1` 这条具体路径**未在本机实际执行**；
  Compose 文件、Dockerfile、drill 服务与 `compose_drill.sh` 已做 YAML/语法校验，
  但镜像构建与 Compose 编排需要在具备 Docker 的环境中按第 4 节执行一次确认。
  应用代码、管道机制、API、演练脚本与 strace 解析均已在本机用 venv + 真实 strace
  对**同一套代码**完成端到端验证（报告即实测产物）。
- 容器内网页触发的 `strace -p 1` 依赖镜像内 strace 与 compose 的 `CAP_SYS_PTRACE`；
  若目标 Docker 环境的 seccomp/AppArmor 更严格，可改用
  `docker compose exec collector strace -f -tt -T -yy -p 1 -o /data/traces/manual.log`，
  再在页面“解析所选记录”中选择该文件。
- 演练使用固定的 4096 字节管道与 6 单/s、24 并发参数以保证数十秒内可复现；
  生产语义的“调试日志异步化/背压丢弃/独立调试消费者”是本次故障的工程化收口建议，
  当前实现已保证调试写失败不影响回执（停用即丢弃 + EPIPE 吞掉），但未做带界队列等
  生产级调试通道。
- 未提交 git commit（按约定仅在明确要求时提交）；所有改动在工作区，初始提交为空树。

---

## 10. 复现实验速查

```bash
# Docker（交付形态，推荐）
bash scripts/compose_drill.sh
# 然后阅读 reports/drill-report-*.md，浏览器开 http://localhost:8000

# 本机无 Docker（已在本环境验证通过）
bash scripts/native_run.sh
cat "$(ls -t reports/drill-report-*.md | head -1)"
```

---

## 11. 地磅事件读取：新旧方式运行中切换（大日志少读字节、慢查询不拖回执）

值班员在排障页查看最近的地磅事件。旧方式每次刷新都把整个
`data/scale-events.jsonl` 读入内存（`readlines`）再取最后 N 行——日志越长
读入越多，并且这个读取跑在事件循环线程上，慢查询会直接拖住新单回执。

新增 `collector/app/event_reader.py` 提供两种**可在采集进程运行中切换**的方式，
排障页新增「🗂️ 地磅事件读取方式 · 新旧对比」面板：

| 维度 | 旧方式 `legacy` | 新方式 `tail`（默认） |
|---|---|---|
| 读取动作 | 整文件 `readlines`，读入字节 = 文件大小 | 从 EOF 按 64 KiB 块反向读取，凑够 N 条即停 |
| 完整记录 | 末尾半行不展示 | **只返回以 `\n` 结束的完整记录**；正在写入的半行、块边界残行一律不返回 |
| 日志轮转 | — | 每次按路径重新 `open`，改名轮转后**只看新文件**；新文件为空 → 无事件、读入 0 字节 |
| 执行位置 | 事件循环线程（保留历史行为，真实复现拖慢） | AnyIO 工作线程，**慢查询期间新单仍能在查询返回前收到回执** |
| 运行中切换 | `POST /api/event-reader/mode {"mode":"legacy"}` | `POST ... {"mode":"tail"}`（也可在事件端点单次 `?mode=` 指定，不改开关） |

### 11.1 API 与响应（沿用原格式，仅追加字段）

- `GET /api/scale/events?limit=50&mode=tail|legacy&delay_ms=3000`
  保留原 `events` 数组；追加：
  - `query`：`mode`、**`bytes_read`（本次读入日志字节）**、`blocks_read`、
    `elapsed_ms`、`file_size`/`file_inode`、`rotated`/`truncated`/`empty_file`、
    `complete_records`、`skipped_partial_lines` 等；
  - `receipt_latency`：**同期地磅回执耗时**，基于本次返回事件中的
    `receipt`/`replay_receipt` 计算 `count/min/avg/p95/max`（`latency_ms`）；
  - `event_reader`：当前方式开关、块大小、累计切换次数、最近一次查询统计。
- `GET /api/status`：原字段全部保留，追加 `event_reader`；其 `scale_last_event`
  改为始终走新方式尾部块读 1 条——**即使开关切到旧方式，每秒轮询也不会整文件读入**。
- `GET/POST /api/event-reader/mode`：读取/切换方式（非法值返回 400）。
- `delay_ms`（上限 10000 ms）在读取线程内注入模拟慢查询，用于现场对比慢查询期间
  新单回执是否被拖慢。

### 11.2 本地生成大日志样例（约 16 MiB / 128 MiB）

```bash
# 标准库即可，生成 samples/scale-events-{16,128}MiB.jsonl（字段与真实地磅事件一致）
python3 -I scripts/gen_sample_logs.py
# 或直接安装为采集器读取的事件文件：
python3 -I scripts/gen_sample_logs.py --install data/scale-events.jsonl --size-mib 128
```

### 11.3 实测结果（本机真实 HTTP 端到端，`scripts/verify_event_reader.py`，31/31 PASS）

首次各查最近 50 条，新方式读入字节均不到旧方式的十分之一：

| 日志大小 | 旧方式读入 | 新方式读入 | 比例 | 新方式块数 |
|---|---:|---:|---:|---:|
| 16 MiB（16,777,464 B，59,709 行） | 16,777,464 B | **65,536 B** | 0.39%（约 1/256） | 1 |
| 128 MiB（134,217,831 B，477,665 行） | 134,217,831 B（查询 428 ms） | **65,536 B**（0.47 ms） | 0.05%（约 1/2048） | 1 |

其余关键验证：新方式丢弃文件末尾未结束半行（`skipped_partial_lines=1`，只返回 50 条
完整记录）；日志改名轮转 + 新文件为空时返回无事件、`bytes_read=0`、`rotated=true`；
注入 3 s 慢查询时，**新方式下新单回执 3 ms 返回（查询 3.0 s 才返回），旧方式下
回执被拖住 2604 ms**；切换方式前后采集器 PID 不变（原进程运行中切换）。

```bash
# 函数级（无需起服务，自动生成样例）
python3 -I scripts/verify_event_reader.py --unit-only
# 端到端（先启动采集器，例如 docker compose up -d 或本机 uvicorn）
python3 -I scripts/verify_event_reader.py --base-url http://127.0.0.1:8000 --data-dir ./data
```
