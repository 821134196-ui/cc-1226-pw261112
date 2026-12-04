# 本地故障演练报告：共享限速点引用计数 · 并行 vs 逐项注入对照

- 计划: `local-shared-point-parallel-vs-pointwise`  
- 生成时间: 2026-12-04T10:41:43  
- 运行模式: full(完整时序)  
- 总体结论: **✅ 全部核验通过，结束后无残留限制**

## 1. 演练拓扑(全部为 127.0.0.1 真实本地进程与真实 HTTP 流量)

```
负载生成器 load(6/5/4 工作线程, 节奏 ~180/120/100 rps)
   │  真实 loopback HTTP GET (/orders /catalog /search)
   ▼
限速代理 shaper(反向代理 + 每点令牌桶/延迟 + 租约控制面 + TTL 回收)
   │  转发
   ▼
依赖源站 dep(确定性 JSON, ~2ms 基础延迟, 请求计数)

演练控制器 controller(独立进程): 注入/撤回租约、采样指标、判定保护
   └─ protect 信号 ─► 信号延迟中继 relay(可配置 delay_ms) ─► load 熔断器 open/close
实验编排 experiment: 起拓扑、以子进程跑各模式、可 SIGKILL 控制器、汇总与最终验证
```

端口: dep=33153 shaper=32971 load=44891 relay=43801

## 2. 共享限速点的引用计数核验(核心不变量)

共享点: `p.orders`; 注入前基线: **179.86 rps**

| 阶段 | 租约数 | 调和后有效速率 | 实测良好吞吐 | 说明 |
|---|---|---|---|---|
| 仅情景 A(80 rps) | 1 | 80 rps | 79.96 rps | 429=0 |
| A+B 共享同点(B=30 rps+80ms 延迟, 最严调和) | 2 | 30 rps / 80 ms | 29.98 rps | 429=0 |
| 撤回 A 后(B 仍需要) | 1 | 30 rps / 80 ms(必须保留) | 30.48 rps | 429=1 |
| 撤回最后一个 B | 0 | 无策略(直通) | 179.89 rps | 429=0 |

判定明细:
- ✅ 通过 `A 单独限速生效(真实流量被压到 A 速率附近)` — `{"configured": 80.0, "measured_rps": 79.96}`
- ✅ 通过 `A+B 共享点调和为最严 B(rate=min, delay=max)` — `{"effective": {"point": "p.orders", "rate_rps": 30.0, "burst": 6, "delay_ms": 80.0, "lease_ids": ["drill-20261204-104143-shared-shared-A", "drill-20261204-104143-shared-shared-B"]}, "measured_rps": 29.98}`
- ✅ 通过 `撤回情景 A 后, 共享点未被清空: B 的租约与 30rps 限制仍生效` — `{"lease_count": 1, "effective": {"point": "p.orders", "rate_rps": 30.0, "burst": 6, "delay_ms": 80.0, "lease_ids": ["drill-20261204-104143-shared-shared-B"]}, "measured_rps": 30.48}`
- ✅ 通过 `撤回最后一个情景 B 后, 限速点彻底释放且真实流量回到基线` — `{"base_rps": 179.86, "after_b_rps": 179.89, "state": {"effective": null, "lease_count": 0, "leases": []}}`

## 3. 并行注入 vs 逐项注入: 影响范围 / 停止时延 / 恢复完整性

两种模式使用**完全相同的注入集合**(4 个租约, 其中 inj-A/inj-B 共享 `p.orders`),
相同的影响保持窗口、相同的协调停止(并发撤回全部租约 + 清信号延迟 + 熔断闭合)。
差异仅在注入编排: 并行=4 个获取并发; 逐项=按序获取、间隔 stagger。

| 指标 | 并行注入 | 逐项注入 | 单位 |
|---|---:|---:|---|
| 注入编排耗时(首租约→末租约生效) | 3.9 | 2,704.5 | ms |
| 注入开始→停止指令 | 9,004.1 | 11,705.0 | ms |
| 峰值同时受限点数 | 3.0 | 3.0 | 个 |
| 限速点·秒足迹(各点租约区间并集) | 27.0 | 30.6 | 点·秒 |
| 受影响请求数(429 + 慢转发) | 125 | 103 | 次 |
| 良好吞吐降级面积(累计亏空) | 3,379.6 | 3,961.0 | req·s |
| 单位时间降级亏空(归一化) | 375.5 | 335.7 | req/s |
| 峰值良好吞吐跌幅 | 100.0 | 100.0 | % |
| 保护信号最大端到端时延(含延迟中继) | 1,502 | 1,502 | ms |
| 保护本地短路(shed)请求数 | 2,779 | 3,351 | 次 |
| 停止→控制面租约清空 | 7.6 | 6.5 | ms |
| 停止→真实流量恢复基线 | 417.1 | 412.6 | ms |
| 恢复完整性(租约清零+流量回基线) | ✅ | ✅ |  |
| 控制器自检全部通过 | ✅ | ✅ |  |

各点明细(并行):

| 点 | 总请求 | 转发 | 429 | 慢转发 | 受影响 | 末态 p95(ms) |
|---|---:|---:|---:|---:|---:|---:|
| `p.orders` | 594 | 594 | 0 | 49 | **49** | 165.29 |
| `p.catalog` | 456 | 456 | 0 | 33 | **33** | 135.514 |
| `p.search` | 332 | 336 | 0 | 43 | **43** | 199.267 |

各点明细(逐项):

| 点 | 总请求 | 转发 | 429 | 慢转发 | 受影响 | 末态 p95(ms) |
|---|---:|---:|---:|---:|---:|---:|
| `p.orders` | 638 | 638 | 0 | 37 | **37** | 132.827 |
| `p.catalog` | 678 | 675 | 2 | 23 | **25** | 93.481 |
| `p.search` | 602 | 601 | 0 | 41 | **41** | 149.156 |

保护信号链路(emit → relay → load 熔断动作)见各控制器 JSON 的 `protection.timeline`。

## 4. 保护信号延迟安排(零延迟对照 vs 延迟组)

对单个强限速点重复两轮, relay 配置延迟 0 ms vs 1200 ms; 监测到退化后经 relay 发出 protect open:

| 配置延迟 | 实测端到端保护时延 | relay 通道延迟 | 保护动作前进入限速点请求 | 其中转发/429 | 保护后 shed |
|---:|---:|---:|---:|---|---:|
| 0 ms | 1.0 ms | 0.0 ms | 20 | 14 / 0 | 198 |
| 1200 ms | 1,201 ms | 1,201 ms | 54 | 45 / 3 | 199 |

- ✅ 通过 `延迟对照: 延迟组保护端到端时延随配置延迟显著增大(与配置差一致)` — `{"delay_config_ms": [0, 1200], "delay0_ms": 1, "delay_b_ms": 1201, "configured_gap_ms": 1200, "measured_gap_ms": 1200, "required_gap_floor_ms": 720}`
- ✅ 通过 `延迟对照: 信号延迟确实放大了保护前穿过限速点的真实请求量` — `{"requests_delay0": 20, "requests_delay_b": 54}`

## 5. 控制进程掉线(SIGKILL)与自动恢复

- 控制器在注入 2 个 TTL=1200 ms 租约（点: p.orders, p.catalog）后, 于 `1796352165879` 被 SIGKILL(无任何撤回调用)。
- 实验编排观测: 进程退出码 `-9`; 控制面租约归零耗时 **1,228 ms** (TTL 过期 + shaper 后台 sweep)。
- 掉线后真实流量恢复: **✅ 通过** (编排器执行 recover: 清空租约/relay 延迟/闭合熔断, 并轮询真实吞吐)。
- 恢复后状态: `{"lease_count": 0, "point_count": 0}`
- ✅ 通过 `控制进程确实被 SIGKILL 终止(exit code -9)` — `{"exit_code": -9}`
- ✅ 通过 `掉线后 TTL(1200ms)+后台 sweep 自动清空全部租约` — `{"crash_to_state_clear_ms": 1228, "timeout_ms": 8000, "state_trace_tail": [{"elapsed_ms": 824, "lease_count": 2, "point_count": 2}, {"elapsed_ms": 925, "lease_count": 2, "point_count": 2}, {"elapsed_ms": 1026, "lease_cou`
- ✅ 通过 `显式 recover 后控制面零租约` — `{"lease_count": 0, "point_count": 0}`
- ✅ 通过 `恢复后真实流量回到崩溃前基线(≥90%)且无 429 增量` — `{"recovery": {"recovered": true, "waited_s": 0.604}, "baseline_rps": {"p.orders": 179.88, "p.catalog": 119.37, "p.search": 99.38}, "load_routes": {"p.orders": {"breaker_open": false, "ok": 1556, "throttled_429": 7, "shed`

## 6. 最终真实本地流量残留限制验证

> 探针在 campaign 负载生成器停止后执行, 突发/持续探针流量为唯一背景流量;
> 同时对每个点用**直连 dep 源站**的同规格突发做耗时对照(绕过 shaper)。

结论: **未发现残留限制: 控制面租约为 0, 真实突发/持续流量全部正常放行**

| 检查 | 结果 | 关键数据 |
|---|---|---|
| `control_state_zero_leases` | ✅ 通过 | `{"lease_count": 0, "point_count": 0, "points": {"p.catalog": {"effective": null, "lease_count": 0, "leases": []}, "p.orders": {"effective": null, "lease_count":` |
| `burst_no_residual_limit:p.orders` | ✅ 通过 | `{"requests": 96, "ok_2xx": 96, "rate_limited_429": 0, "connection_errors": 0, "wall_s": 0.085, "rps": 1127.2, "latency_p95_ms": 20.8}` |
| `sustained_throughput_baseline:p.orders` | ✅ 通过 | `{"ok_rps": 981.8, "min_required": 150.0, "throttled": 0, "latency_p95_ms": 23.62}` |
| `proxy_overhead_vs_direct:p.orders` | ✅ 通过 | `{"shaper_wall_s": 0.085, "direct_wall_s": 0.071, "wall_ratio": 1.2, "max_allowed": 3.0, "direct_statuses": {"200": 96}}` |
| `burst_no_residual_limit:p.catalog` | ✅ 通过 | `{"requests": 96, "ok_2xx": 96, "rate_limited_429": 0, "connection_errors": 0, "wall_s": 0.107, "rps": 894.8, "latency_p95_ms": 45.22}` |
| `sustained_throughput_baseline:p.catalog` | ✅ 通过 | `{"ok_rps": 952.8, "min_required": 150.0, "throttled": 0, "latency_p95_ms": 26.25}` |
| `proxy_overhead_vs_direct:p.catalog` | ✅ 通过 | `{"shaper_wall_s": 0.107, "direct_wall_s": 0.074, "wall_ratio": 1.45, "max_allowed": 3.0, "direct_statuses": {"200": 96}}` |
| `burst_no_residual_limit:p.search` | ✅ 通过 | `{"requests": 96, "ok_2xx": 96, "rate_limited_429": 0, "connection_errors": 0, "wall_s": 0.102, "rps": 937.3, "latency_p95_ms": 39.13}` |
| `sustained_throughput_baseline:p.search` | ✅ 通过 | `{"ok_rps": 962.4, "min_required": 150.0, "throttled": 0, "latency_p95_ms": 23.91}` |
| `proxy_overhead_vs_direct:p.search` | ✅ 通过 | `{"shaper_wall_s": 0.102, "direct_wall_s": 0.066, "wall_ratio": 1.55, "max_allowed": 3.0, "direct_statuses": {"200": 96}}` |

各路由突发探针(96 并发):

| 点 | 200/总数 | 429 | 连接错误 | 墙钟(s) | 突发 rps | p95(ms) | 对直连耗时比 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `p.orders` | 96/96 | 0 | 0 | 0.085 | 1127.2 | 20.8 | 1.2 |
| `p.catalog` | 96/96 | 0 | 0 | 0.107 | 894.8 | 45.22 | 1.45 |
| `p.search` | 96/96 | 0 | 0 | 0.102 | 937.3 | 39.13 | 1.55 |

## 7. 进程与端口清理

- 受管角色残留进程: `无`
- 端口探测(stop 后): `{"dep": false, "shaper": false, "load": false, "relay": false}`
- 清理检查: ✅ 通过

## 8. 复现实验

```bash
# 单元/集成测试(标准库 unittest, 无需第三方依赖)
python3 -m unittest discover -s tests -v

# 一键完整对照实验 + 残留验证(生成 results/REPORT.md 与 results/report.json)
bash run_demo.sh

# 或单独运行演练器
python3 -m drillrunner demo            # 完整时序
python3 -m drillrunner demo --quick    # 快速冒烟
```
