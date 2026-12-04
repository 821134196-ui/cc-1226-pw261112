# drillrunner —— 本地故障演练器

一个**只控制本机测试进程**的故障演练器：在 `127.0.0.1` 上拉起真实的多进程拓扑
（依赖源站 / 限速代理 / 负载生成器 / 信号延迟中继 / 控制器），用**真实 loopback
HTTP 流量**完成「降低依赖速度 → 多故障步骤共享限速点 → 撤回与释放 → 监测恢复 →
对照实验 → 零残留验证」的完整闭环。

- 仅依赖 **Python 3.11 标准库**，无需 pip 安装、无需网络、无需 Docker。
- 所有被控制对象都是本包自带的内置角色进程；计划文件是纯 JSON 数据，**不含任何
  可执行命令**；所有角色强制绑定 `127.0.0.1` 与内核分配的临时端口。
- 一键入口 `bash run_demo.sh`：先跑 29 个 unittest（含真实子进程/真实流量/真实
  SIGKILL 的端到端测试），再跑完整时序对照实验，生成中文报告 `results/REPORT.md`。

> 本 README 中的实测数字全部来自交付运行
> `results/runs/20261204-104143-1667/`（2026-12-04，`bash run_demo.sh` 最后一次
> 完整运行）。同一实验此前还跑过 3 次完整时序，关键指标高度稳定（见文末
> 「可复现性」）。

---

## 1. 任务需求与实现对照

| 原始要求 | 实现方式 | 实测证据 |
|---|---|---|
| 只控制本地测试进程 | 监督器只会 `subprocess` 拉起 `python3 -m drillrunner <内置角色>`；计划 JSON 无命令字段；全部监听 127.0.0.1 | `supervisor.py` 白名单角色；`is_loopback` 校验；`run_demo.sh` 全程无外部连接 |
| 降低依赖速度 | shaper 数据面每限速点一个**令牌桶**（速率+突发）+ 可选附加延迟；令牌等待超时返回**真实 429 + `Retry-After`** | 共享核验 A=80rps 实测 79.96；B=30rps+80ms 实测 29.98；压测中真实出现 429 |
| 释放限制 | 租约 `release` / 批量释放 / `reset`；策略回调即时重配数据面；最后一个租约撤回后桶移除、直通 | 撤 B 后实测 179.89 rps（基线 179.86），状态 `effective=null, lease_count=0` |
| 监测恢复 | monitor 每 200ms 采样 shaper 累计计数器，算区间良好吞吐并对照基线；`wait_recovery` 判定 ≥90% 基线且零 429 增量、连续 2 样本 | 两次 campaign 停止后恢复均约 **412–417ms** 判定完成；crash 后 0.4–0.6s |
| 多故障步骤共享同一限速点，撤回一个不清掉另一个仍需要的限制 | 租约引用计数注册表 + 逐点**最严调和**（`rate=min, burst=min, delay=max`）；只有最后一个租约消失才清空该点 | A/B 同点 interleaving 4 项检查全过：撤 A 后仍有 1 个 B 租约、有效策略仍是 30rps/80ms、实测 30.48rps |
| 安排保护信号延迟 | 独立 relay 进程，可运行时设置 `delay_ms`，每个信号独立投递线程并记录 recv/forward/delivered 时间线 | 0ms 组端到端 **1ms**；1200ms 组 **1201ms**（通道延迟 1201ms） |
| 控制进程掉线 | controller 以独立子进程运行，crash 模式注入带 TTL 的租约与心跳后 `os.kill(SIGKILL)`，不做任何清理 | 编排观测退出码 **-9**；TTL=1200ms 租约在 **1228ms** 被 shaper 后台 sweep 自动清空 |
| 比较并行注入 vs 逐项注入的影响范围/停止时延/恢复完整性 | 同一注入集合、同一保持窗口、同一协调停止，唯一变量是注入调度；14 项对比指标自动入表 | `results/REPORT.md` 第 3 节 + `report.json` 的 `comparison_rows` |
| 用真实本地流量验证最后没有残留限制 | 独立 verify 探针：控制面零租约 + 96 请求/24 并发突发 + 2.5s/8 工人持续流 + 直连源站耗时对照 | 3 点突发 **96/96 全 200、0 个 429**；持续 **952–982 rps**；直连耗时比 ≤1.55；`residual_limits=[]` |

---

## 2. 架构与进程拓扑

```
                         实验编排 experiment.py（python3 -m drillrunner demo）
                         │  以独立子进程启动 controller（可被 SIGKILL）
                         ▼
   负载生成器 load ──真实 loopback HTTP──► 限速代理 shaper ──转发──► 依赖源站 dep
   （3 路由 × 4/5/6 工作线程，          （反向代理 + 每点令牌桶/延迟；        （确定性 JSON，
     每线程独立 Pacer，~180/120/100     控制面 /control/leases 租约注册表；   /orders 24 项、
     rps；每点熔断器）                   TTL 心跳 + 0.1s sweep）               /catalog 64、
                                         ▲                                    /search 12；
             controller 的监测线程        │ 租约 acquire/release/heartbeat       2ms 基础延迟）
             按 goodput 阈值发 protect ──┘
                         │
                         ▼
                  信号延迟中继 relay（runtime 可调 delay_ms，逐信号时间线）
                         │  POST /control/protect
                         ▼
                  load 熔断器 open（本地 shed，不再发请求）/ close
```

四个常驻角色 + 控制器都是独立 OS 进程，端口由内核分配，地址写入
`results/runs/<run>/ready/*.json` 与 `topology.json`，日志在 `logs/*.log`。

| 模块 | 职责 |
|---|---|
| `drillrunner/model.py` | 计划 JSON 模型、加载、`--quick` 时序缩放（保留显式 0 延迟） |
| `drillrunner/registry.py` | **核心**：租约引用计数、TTL/心跳、逐点最严调和、过期 sweep、变更回调 |
| `drillrunner/tokens.py` | 线程安全令牌桶（真实 monotonic 超时）与每线程 Pacer |
| `drillrunner/shaper.py` | shaper 角色：数据面限速/延迟/429/反代 + 控制面 HTTP API + 指标 |
| `drillrunner/dep.py` | 内置依赖源站（确定性响应、可选基础延迟、计数、重置） |
| `drillrunner/loadgen.py` | load 角色：多路由多线程真实流量、分位延迟、每点熔断器与保护事件 |
| `drillrunner/relay.py` | relay 角色：可配置延迟的保护信号中继与完整时间线 |
| `drillrunner/monitor.py` | 采样/goodput 基线/阈值判定/保护信号；基线测量与恢复轮询 |
| `drillrunner/controller.py` | 五种模式：`shared-check` / `parallel` / `sequential` / `signal-delay` / `crash` |
| `drillrunner/experiment.py` | 编排：起拓扑 → 逐阶段子进程跑控制器 → 崩溃观测 → 独立验证 → 汇总报告 |
| `drillrunner/verify.py` | 最终残留验证探针（突发/持续/直连对照） |
| `drillrunner/report.py` | `report.json` + 中文 `REPORT.md` 渲染与对比行抽取 |
| `drillrunner/supervisor.py` | 进程监督：启动/就绪探测/进程组 SIGTERM→SIGKILL 清理/残留与端口检查 |
| `drillrunner/clients.py` / `httpapi.py` / `util.py` / `cli.py` | loopback HTTP 客户端、JSON 服务器基类、原子写、命令行入口 |

---

## 3. 核心机制与实测结果

### 3.1 共享限速点：引用计数 + 最严调和（系统正确性核心）

每个故障注入动作获得一个全局唯一 `lease_id`（带 owner/step/point/速率/突发/
延迟/可选 TTL）。一个限速点的有效策略由该点上**所有未过期租约**调和：

```
effective.rate   = min(各租约 rate_rps)     # 最严限速生效
effective.burst  = min(各租约 burst)
effective.delay  = max(各租约 delay_ms)     # 最大附加延迟生效
```

- 任意 acquire/release/TTL 回收都会在注册表锁内重调和，并通过 `on_change` 回调
  把新策略即时应用到数据面的 `PointRuntime`（桶运行时 `reconfigure` 保留残余令牌）。
- **撤回一个情景只删自己的租约并重新调和；只要同点还有别的租约，该点绝不清空。**
  只有最后一个租约消失，有效策略才变为 `None`，数据面移除桶、恢复直通。

`shared-check` 模式在真实流量上按 A→A+B→撤 A→撤 B  interleaving 验证
（共享点 `p.orders`，A=80rps/burst16，B=30rps/burst6/延迟80ms；交付运行基线
179.86 rps，负载设计 180rps/6 工人）：

| 阶段 | 租约数 | 调和策略 | 实测良好吞吐 | 结论 |
|---|---:|---|---:|---|
| 仅 A | 1 | 80 rps | **79.96 rps** | 限速精确生效 |
| A+B 同点 | 2 | **30 rps / 80 ms**（min+max） | **29.98 rps** | 更严的 B 收紧 |
| 撤回 A 后 | 1（仅剩 B） | **30 rps / 80 ms 仍在** | **30.48 rps** | ✅ 没有误清 B 的限制 |
| 撤回最后 B | 0 | 无策略（直通） | **179.89 rps** | ✅ 彻底释放、回到基线 |

4 项判定（含「撤 A 后 `lease_count==1` 且有效速率==B 速率且 rps≤1.7×30」的
核心不变量）全部通过；单元层 `tests/test_registry.py` 另有 8 个用例覆盖
引用计数、放松调和、owner 隔离、TTL 假时钟、心跳续租与回调。

### 3.2 真实限速数据面与恢复监测

- 令牌桶在 `Condition` 下用真实 `time.monotonic()` 截止时间做带超时 acquire；
  令牌不足且等待超过 `--queue-timeout-ms`（计划 500ms）时，shaper 返回
  `429 {"error":"rate_limited","retry_after_ms":500}`，与生产限速点行为一致。
- 放行后按调和 `delay_ms` 真实 sleep，总延迟 ≥ `slow_threshold_ms`（120ms）
  计入 `slow_forwarded`；指标含请求/转发/429/上游错误/慢转发计数、等待与延迟
  均值、p50/p95/p99 延迟直方图。
- 负载生成器为**每个工作线程持有独立 Pacer**（每线程速率 = 路由 offered/工人
  数），避免「多线程共享一个在锁内 sleep 的 Pacer」把聚合速率错误串行化。
- `CampaignMonitor` 在控制器进程内每 `sample_ms` 拉 `/stats`，用相邻计数器差
  除以真实 dt 得区间 goodput；连续 `confirm_samples=2` 个采样低于基线
  `rps_ratio=0.6` 即经 relay 发出 `protect open`；load 收到后该点熔断器打开，
  工作线程在**本地短路计数 shed**，不再向限速点发请求。停止时并发释放全部租约、
  relay 延迟清零、经 relay 发 close 并直接 `close-all` 双保险。

### 3.3 保护信号延迟对照（0 ms vs 1200 ms）

`signal-delay` 模式对单点强限速探针（25rps）跑两轮，其余条件完全相同：

| relay 配置延迟 | 实测端到端保护时延 | relay 通道延迟 | 保护动作前进入 shaper 的请求 | 转发 / 429 | 保护后 1.2s 内本地 shed |
|---:|---:|---:|---:|---|---:|
| 0 ms | **1 ms** | 0 ms | **20** | 14 / 0 | 198 |
| 1200 ms | **1201 ms** | 1201 ms | **54** | 45 / 3 | 199 |

信号延迟把「保护真正生效前穿过限速点的真实请求量」放大约 **2.7×**（20→54），
且端到端时延与配置差 1200ms 精确一致。这量化了保护信号链路本身的延迟代价；
campaign 对照中也统一安排了 1500ms 的信号延迟（两模式相同，最大端到端均
1502ms）。

### 3.4 控制进程掉线（真实 SIGKILL + TTL 自愈）

`crash` 模式启动两个带 TTL 的租约（`p.orders` 40rps/TTL1200ms、
`p.catalog` 30rps/TTL1200ms）与 400ms 间隔心跳线程，注入 1600ms 后控制器
把崩溃元数据落盘，随后 `os.kill(os.getpid(), SIGKILL)`——进程被真实杀死，
**没有任何释放清理**。实验编排观测：

- 控制器子进程退出码 **-9**（`SIGKILL`）；
- 心跳随进程消失；shaper 内 0.1s 周期 sweep 回收过期租约，状态轨迹
  `elapsed=847ms 时 lease_count=2` → **1228ms 时 `lease_count=0`**
  （≈ TTL 1200ms + 一个 sweep 周期）；
- 编排器再执行显式 `recover`（reset 租约 / relay 延迟归零 / 熔断闭合），
  `wait_recovery` 在 **0.604s** 内确认三點真实流量回到崩溃前基线
  （orders 179.88 / catalog 119.37 / search 99.38 rps，对设计值 180/120/100）；
- 恢复后控制面 `{lease_count:0, point_count:0}`，4 项崩溃检查全过。

这证明限制释放**不依赖控制进程存活**：TTL + 后台 sweep 是崩溃安全的兜底，
编排器 recover 与独立验证是第二、第三道保险。

### 3.5 并行注入 vs 逐项（pointwise）注入对照

**实验控制**：两种模式使用完全相同的 4 个注入（`inj-A` 70rps 与 `inj-B`
30rps+80ms 共享 `p.orders`；`inj-C` 45rps 于 `p.catalog`；`inj-D` 20rps+120ms
于 `p.search`），相同的 9s 影响保持窗口、相同的 200ms 采样/0.6 阈值/2 确认
保护、相同的 1500ms 信号延迟、**完全同构的协调停止**（并发撤回 4 租约 →
清 relay → close 熔断）。唯一变量是注入调度：并行=4 个 acquire 线程并发；
逐项=按序 acquire、每次间隔 `stagger_ms=900`。

交付运行实测对比（`results/REPORT.md` 第 3 节同源数据）：

| 维度 / 指标 | 并行注入 | 逐项注入 | 解读 |
|---|---:|---:|---|
| **影响范围**：注入编排耗时（首租约→末租约生效） | **3.9 ms** | **2,704.5 ms** | 唯一被实验操纵的变量，差异≈3×900ms stagger |
| 注入开始→停止指令（绝对时间轴） | 9,004 ms | 11,705 ms | 逐项的爬坡发生在 9s 保持窗口之前，总窗口长 2.7s |
| 峰值同时受限点数 | 3 | 3 | 逐项在末个注入 D 生效后也达到 3 点；但并行从 t≈0 起即 3 点同时受限，逐项需 ~2.7s 爬坡 |
| 限速点·秒足迹（各点租约区间并集） | 27.02 | 30.62 点·秒 | 时钟口径见下「口径说明」 |
| 受影响请求（shaper 侧 429+慢转发） | 125 | 103 | 保护闭环约 2s 内打开熔断，绝大部分越限流量在 load 侧被 shed |
| 良好吞吐降级面积（亏空 req·s） | 3,379.6 | 3,961.0 | 逐项总窗口更长故面积更大 |
| 归一化单位时间亏空（req/s） | **375.5** | 335.7 | 按监测覆盖时长归一后，并行在注入即刻全点收紧，单位时间冲击略高 |
| 峰值良好吞吐跌幅 | 100% | 100% | 熔断打开后对应点采样 goodput≈0（本地 shed） |
| 保护信号最大端到端时延（含 1500ms 中继） | 1502 ms | 1502 ms | 两模式信号链路安排相同 |
| 保护本地短路 shed 请求 | 2,779 | 3,351 | 逐项早期租约存活到统一停止的绝对时间更长，熔断 open 窗口累计 shed 更多 |
| **停止时延**：停止→控制面租约清空 | **7.6 ms** | **6.5 ms** | 4 个 DELETE 并发 + 状态轮询，两模式无差别 |
| **停止时延**：停止→真实流量恢复基线 | **417.1 ms** | **412.6 ms** | 90% 基线 + 连续 2 样本 + 零 429 增量判定，两模式无差别 |
| **恢复完整性**：租约清零且流量回基线 | ✅ | ✅ | 两模式 `final_lease_count=0`、recovery complete、无上游错误、控制器自检全过 |

**口径说明（避免误读）**：点·秒足迹与降级面积按「每个租约从获取到统一停止」
的真实区间积分。由于保持窗口在「全部注入完成之后」才开始计 9s，逐项模式的
首个租约比并行早约 2.7s 生效、也早 2.7s 进入区间，因此其累计足迹/面积更大；
表中同时给出 `注入开始→停止` 绝对时长与归一化亏空，可完整还原这一时钟效应。
若把停止时刻对齐到「首个注入」的固定绝对偏移，两模式的停止/恢复指标依然一致。

**结论（三轴）**：

1. **影响范围**：并行注入把全部限速点的受限 onset 压缩到毫秒级同时发生，
   初始冲击更集中（归一化亏空 375.5 vs 335.7 req/s）；逐项注入把冲击沿
   2.7s 爬坡摊开，单步影响更可控、更接近「故障逐步展开」的真实情景，但
   早期步骤的限制在统一停止前存活更久，累计点·秒足迹更大。在本演练的
   保护闭环下，shaper 侧实际进入限速点的受影响请求两模式同量级（125 vs 103），
   因为熔断在注入后约 2s 内即动作，越限流量主要在负载端被本地短路。
2. **停止时延**：两种编排的协调停止路径完全同构（引用计数并发撤回 +
   控制面轮询 + 熔断闭合），控制面清空均为 **6–9ms**，真实流量回到基线均为
   **约 0.41s**；注入调度方式不影响停止时延。
3. **恢复完整性**：两模式都达到租约零残留与流量基线恢复，并通过独立探针的
   最终零残留闸门（见 3.6）。配合 3.1 的引用计数不变量，「撤回一个情景」
   永远不会误删共享点上其他情景仍需要的限制，而统一停止能精确清到零。

### 3.6 最终真实流量零残留验证

所有阶段结束后，编排器先停止 campaign 负载生成器（使独立探针成为唯一背景
流量），再用 `verify.py` 对每个限速点执行**独立于负载生成器**的真实探针，
并与绕过 shaper 直连 dep 的同规格突发对照。交付运行结果：

| 限速点 | 突发 200/总数 | 429 | 连接错误 | 突发墙钟 | p95 延迟 | 直连墙钟 | shaper/直连比 | 持续 2.5s×8 工人 ok_rps | 持续 p95 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `p.orders` | 96/96 | 0 | 0 | 0.085 s | 20.8 ms | 0.071 s | 1.20 | **981.8** | 23.6 ms |
| `p.catalog` | 96/96 | 0 | 0 | 0.107 s | 45.2 ms | 0.074 s | 1.45 | **952.8** | 26.3 ms |
| `p.search` | 96/96 | 0 | 0 | 0.102 s | 39.1 ms | 0.066 s | 1.55 | **962.4** | 23.9 ms |

闸门判据全部满足：控制面 `lease_count=0, point_count=0`；突发必须全部 200、
无 429/连接错误、墙钟 ≤5s；持续流 `ok_rps ≥ 150` 且零 429；shaper/直连
突发墙钟比 ≤3.0（实测 ≤1.55，代理开销可忽略）。`residual_limits=[]`，
结论：**最后没有任何残留限制**。随后 `stop_all` 按 relay→load→shaper→dep
逆序关闭进程组，复查 4 个角色进程全部退出、4 个端口均不再监听
（`teardown.clean=true`）。

---

## 4. 快速开始

环境要求：Linux/macOS + Python 3.11（开发与验证环境为 Python 3.11.2，
WSL2 Linux 6.6）。**无第三方依赖**。

```bash
# 一键：29 个测试 + 完整时序对照实验（约 3 分钟，全部本地回环）
bash run_demo.sh

# 或只跑实验（产物直接写入 results/）
python3 -m drillrunner demo            # 完整时序（报告引用的数字来自此模式）
python3 -m drillrunner demo --quick    # 压缩时序冒烟（约 1 分钟，判据随配置自适应）

# 只跑测试
python3 -m unittest discover -s tests -v
```

运行后查看：

- `results/REPORT.md` —— 中文完整报告（拓扑、共享点核验、并行 vs 逐项 14 项
  对比表、信号延迟、崩溃时间线、最终验证、复现命令）；
- `results/report.json` —— 全量结构化结果（每阶段控制器报告、事件时间线、
  采样序列、检查明细、拓扑端口）；
- `results/runs/<时间戳>-<pid>/artifacts/` —— 各模式原始控制器 JSON、
  `verification.json`、`crash-report.json`、`plan.json`；
- `results/runs/<时间戳>-<pid>/logs/<角色>.log` —— 各进程日志；
  `ready/*.json` 与 `topology.json` —— PID/端口。

### 手动操作常驻拓扑（便于手工 curl 观察）

```bash
python3 -m drillrunner up                 # 启动常驻拓扑，打印四个 URL 与 curl 示例
# 输出示例（端口每次随机，以实际打印/topology.json 为准）：
#   dep    : http://127.0.0.1:41593
#   shaper : http://127.0.0.1:38071   # 数据面经此访问 /orders /catalog /search
#   load   : http://127.0.0.1:37317
#   relay  : http://127.0.0.1:34739

curl -s http://127.0.0.1:<shaper端口>/orders | head -c 200; echo
curl -s http://127.0.0.1:<shaper端口>/control/state | python3 -m json.tool | head -40
curl -s http://127.0.0.1:<relay端口>/relay/events | python3 -m json.tool | head

# 紧急释放全部租约并复位信号延迟/熔断
python3 -m drillrunner recover --shaper-url http://127.0.0.1:<shaper> \
    --relay-url http://127.0.0.1:<relay> --load-url http://127.0.0.1:<load>

# 对运行中的 shaper 做独立残留验证
python3 -m drillrunner verify --shaper-url http://127.0.0.1:<shaper> \
    --direct-url http://127.0.0.1:<dep>

python3 -m drillrunner down               # 按 ready 文件停止 up 启动的全部角色
```

也可以直接以角色方式启动单个进程（通常由监督器调用）：
`python3 -m drillrunner {dep,shaper,relay,load,controller} --help`。

---

## 5. 计划文件 `plans/drill-plan.json`

纯数据，关键字段：

- `topology`：`host=127.0.0.1`、dep 基础延迟 2ms、shaper 队列超时 500ms、
  慢请求阈值 120ms；
- `points`：三个限速点 `p.orders→/orders`、`p.catalog→/catalog`、
  `p.search→/search`；
- `load.routes`： offered rps / 工人数（180/6、120/5、100/4）；
- `timing`：基线 2500ms、采样 200ms、campaign 保持 9000ms、逐项 stagger
  900ms、恢复超时 12000ms、心跳 4000ms；`shared` / `signal_trial`
  （延迟对照 0 vs 1200ms）/ `crash`（pre 1600ms、TTL 1200ms、心跳 400ms、
  清空超时 8000ms）；
- `protect`：goodput 比例阈值 0.6、连续确认 2 样本；
- `campaign.signal_delay_ms=1500` 与 4 个注入（含共享 `p.orders` 的 A/B）；
- `shared_check.lease_a/lease_b` 与 `signal_delay_probe`。

替换为自己的计划只需改 JSON（速率/时序/路径需与内置 dep 的数据路径对应，
或自行扩展 dep）；实验与报告代码不包含任何硬编码业务命令。

---

## 6. 测试矩阵（29 个 unittest，全部通过）

| 测试模块 | 数量 | 覆盖 |
|---|---:|---|
| `tests/test_registry.py` | 8 | 单租约获取/释放、共享点 A/B 引用计数不变量、严租约撤回后放松、未知释放、owner 重置隔离、TTL 假时钟 sweep、心跳续租、变更回调 |
| `tests/test_tokens.py` | 5 | 桶容量/突发、超时返回 False 且不卡死（真实 monotonic 截止）、50rps 实速计数、运行时 reconfigure、Pacer 间距 |
| `tests/test_shaper_traffic.py` | 5 | 真实 dep+shaper 子进程：基线突发全 200；20rps 租约压出真实 429 且释放后 ≥150rps；HTTP 上的 A/B 共享引用计数序列；TTL 500ms 自动过期；未知点 400 |
| `tests/test_relay.py` | 2 | 300ms 延迟真实投递且通道延迟≥250ms；0 延迟即时投递 |
| `tests/test_e2e_experiment.py` | 9 | 紧凑计划跑完整 `run_experiment`：总体 ok、共享不变量、两模式恢复、≥10 对比行与关键指标名、信号延迟排序、crash rc=-9 与 TTL 清空/恢复、最终验证零残留/3 路由、teardown 干净、报告文件存在 |

---

## 7. 可复现性与说明

- 本 README 引用的交付运行（`results/runs/20261204-104143-1667`）由
  `bash run_demo.sh` 一次性产出，脚本退出码 0，测试 `Ran 29 tests ... OK`，
  七阶段 `phase_ok` 全 `true`。
- 完整时序在同一台机器上的 4 次运行中，关键指标波动很小，例如：
  并行注入编排耗时 3.9–5.9ms / 逐项 2703.6–2704.7ms；停止→控制面清空
  6.5–8.5ms；停止→流量恢复 410–417ms；crash TTL 清空 1228–1250ms
  （TTL 设定 1200ms）；信号延迟组实测 1201–1202ms。
- 所有时序/吞吐数字都是本机真实测量值，会随机器负载与调度小幅波动；
  各判定阈值均留有裕量（如恢复要求 ≥90% 基线、验证持续门槛 150rps 而实测
  950+、直连比门槛 3.0 而实测 ≤1.55、信号时差判据随配置差自适应）。
- 指标计数器为高频路径上的简单整数自增（未逐次加锁），极端并发下可能有
  个位数计数误差；所有**判定**基于注册表状态机与带连续确认的采样阈值，
  不依赖这些近似计数的精确个位。
- 系统严格限定在 loopback 与自带角色：不访问任何外部地址、不执行计划外命令、
  不触碰宿主其他进程；清理仅针对监督器自己启动的进程组与 ready 文件中的 PID。
