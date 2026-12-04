"""把各阶段结果聚合成 comparison.json 与 REPORT.md(中文)。"""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

from .util import write_json


def _ms(v: Any) -> str:
    if v is None:
        return "—"
    if isinstance(v, (int, float)):
        return f"{v:,.0f}" if abs(v) >= 100 else f"{v:,.1f}"
    return str(v)


def _yesno(ok: Any) -> str:
    return "✅ 通过" if ok else "❌ 失败"


def build_comparison_rows(parallel: dict, sequential: dict) -> list[dict[str, Any]]:
    """从两个 campaign 控制器报告抽取对比行。"""
    cp = parallel.get("campaign", {})
    cs = sequential.get("campaign", {})

    def row(label: str, key_path: tuple[str, ...], unit: str = "", better: str = "") -> dict:
        def get(rep: dict) -> Any:
            cur = rep
            for k in key_path:
                if not isinstance(cur, dict):
                    return None
                cur = cur.get(k)
            return cur
        pv, sv = get(cp), get(cs)
        return {"metric": label, "parallel": pv, "sequential": sv, "unit": unit, "better": better}

    prot_p = cp.get("protection", {}).get("timeline", [])
    prot_s = cs.get("protection", {}).get("timeline", [])

    def max_e2e(timeline: list[dict]) -> Any:
        vals = [t.get("end_to_end_protect_latency_ms") for t in timeline
                if t.get("end_to_end_protect_latency_ms") is not None]
        return max(vals) if vals else None

    return [
        row("注入编排耗时(首租约→末租约生效)", ("timing_ms", "inject_span"), "ms"),
        row("注入开始→停止指令", ("timing_ms", "inject_to_stop"), "ms"),
        row("峰值同时受限点数", ("blast_radius", "peak_constrained_points"), "个"),
        row("限速点·秒足迹(各点租约区间并集)", ("blast_radius", "point_seconds"), "点·秒"),
        row("受影响请求数(429 + 慢转发)", ("blast_radius", "affected_requests"), "次"),
        row("良好吞吐降级面积(累计亏空)", ("blast_radius", "goodput_deficit_area_req_s"), "req·s"),
        row("单位时间降级亏空(归一化)", ("blast_radius", "goodput_deficit_per_s"), "req/s"),
        row("峰值良好吞吐跌幅", ("blast_radius", "peak_goodput_drop_pct"), "%"),
        {"metric": "保护信号最大端到端时延(含延迟中继)",
         "parallel": max_e2e(prot_p), "sequential": max_e2e(prot_s), "unit": "ms"},
        row("保护本地短路(shed)请求数", ("protection", "total_shed_requests"), "次"),
        row("停止→控制面租约清空", ("timing_ms", "stop_to_control_clear"), "ms"),
        row("停止→真实流量恢复基线", ("timing_ms", "stop_to_traffic_recover"), "ms"),
        {"metric": "恢复完整性(租约清零+流量回基线)",
         "parallel": cp.get("recovery", {}).get("complete"),
         "sequential": cs.get("recovery", {}).get("complete"), "unit": "", "better": "both"},
        {"metric": "控制器自检全部通过", "parallel": parallel.get("ok"),
         "sequential": sequential.get("ok"), "unit": "", "better": "both"},
    ]


def render_markdown(agg: dict[str, Any]) -> str:
    phases = agg.get("phases", {})
    sc = phases.get("shared_check", {})
    par = phases.get("parallel", {})
    seq = phases.get("sequential", {})
    sd = phases.get("signal_delay", {})
    crash = phases.get("crash", {})
    ver = phases.get("verification", {})
    teardown = agg.get("teardown", {})
    rows = agg.get("comparison_rows", [])

    L: list[str] = []
    L.append("# 本地故障演练报告：共享限速点引用计数 · 并行 vs 逐项注入对照")
    L.append("")
    L.append(f"- 计划: `{agg.get('plan', 'drill-plan')}`  ")
    L.append(f"- 生成时间: {agg.get('generated_at')}  ")
    L.append(f"- 运行模式: {'quick(压缩时序)' if agg.get('quick') else 'full(完整时序)'}  ")
    L.append(f"- 总体结论: **{'✅ 全部核验通过，结束后无残留限制' if agg.get('overall_ok') else '❌ 存在未通过项，见下文'}**")
    L.append("")
    L.append("## 1. 演练拓扑(全部为 127.0.0.1 真实本地进程与真实 HTTP 流量)")
    L.append("")
    L.append("```")
    L.append("负载生成器 load(6/5/4 工作线程, 节奏 ~180/120/100 rps)")
    L.append("   │  真实 loopback HTTP GET (/orders /catalog /search)")
    L.append("   ▼")
    L.append("限速代理 shaper(反向代理 + 每点令牌桶/延迟 + 租约控制面 + TTL 回收)")
    L.append("   │  转发")
    L.append("   ▼")
    L.append("依赖源站 dep(确定性 JSON, ~2ms 基础延迟, 请求计数)")
    L.append("")
    L.append("演练控制器 controller(独立进程): 注入/撤回租约、采样指标、判定保护")
    L.append("   └─ protect 信号 ─► 信号延迟中继 relay(可配置 delay_ms) ─► load 熔断器 open/close")
    L.append("实验编排 experiment: 起拓扑、以子进程跑各模式、可 SIGKILL 控制器、汇总与最终验证")
    L.append("```")
    L.append("")
    topo = agg.get("topology", {})
    L.append(f"端口: dep={_port(topo, 'dep')} shaper={_port(topo, 'shaper')} "
             f"load={_port(topo, 'load')} relay={_port(topo, 'relay')}")
    L.append("")

    # ---- 共享点 ----
    L.append("## 2. 共享限速点的引用计数核验(核心不变量)")
    L.append("")
    scc = sc.get("shared_check", {}) if isinstance(sc, dict) else {}
    L.append(f"共享点: `{scc.get('point', 'p.orders')}`; 注入前基线: "
             f"**{scc.get('baseline_rps', '—')} rps**")
    L.append("")
    L.append("| 阶段 | 租约数 | 调和后有效速率 | 实测良好吞吐 | 说明 |")
    L.append("|---|---|---|---|---|")
    stages = scc.get("stages", {})
    stage_meta = [
        ("A_only", "仅情景 A(80 rps)"),
        ("A_plus_B", "A+B 共享同点(B=30 rps+80ms 延迟, 最严调和)"),
        ("after_release_A", "撤回 A 后(B 仍需要)"),
        ("after_release_B", "撤回最后一个 B"),
    ]
    state_map = {
        "A_only": (1, "80 rps"),
        "A_plus_B": (2, "30 rps / 80 ms"),
        "after_release_A": (1, "30 rps / 80 ms(必须保留)"),
        "after_release_B": (0, "无策略(直通)"),
    }
    for key, label in stage_meta:
        st = stages.get(key, {})
        cnt, eff = state_map[key]
        L.append(f"| {label} | {cnt} | {eff} | {st.get('measured_rps', '—')} rps | "
                 f"429={st.get('counters', {}).get('throttled', '—')} |")
    L.append("")
    L.append("判定明细:")
    for c in sc.get("checks", []):
        L.append(f"- {_yesno(c.get('passed'))} `{c.get('name')}` — `{json.dumps(c.get('detail'), ensure_ascii=False)[:220]}`")
    L.append("")

    # ---- 对比表 ----
    L.append("## 3. 并行注入 vs 逐项注入: 影响范围 / 停止时延 / 恢复完整性")
    L.append("")
    L.append("两种模式使用**完全相同的注入集合**(4 个租约, 其中 inj-A/inj-B 共享 `p.orders`),")
    L.append("相同的影响保持窗口、相同的协调停止(并发撤回全部租约 + 清信号延迟 + 熔断闭合)。")
    L.append("差异仅在注入编排: 并行=4 个获取并发; 逐项=按序获取、间隔 stagger。")
    L.append("")
    L.append("| 指标 | 并行注入 | 逐项注入 | 单位 |")
    L.append("|---|---:|---:|---|")
    for r in rows:
        pv = r["parallel"]; sv = r["sequential"]
        if isinstance(pv, bool):
            pv_s = "✅" if pv else "❌"
            sv_s = "✅" if sv else "❌"
        elif isinstance(pv, float):
            pv_s = f"{pv:,.1f}"
            sv_s = f"{sv:,.1f}" if isinstance(sv, (int, float)) else "—"
        else:
            pv_s = _ms(pv)
            sv_s = _ms(sv)
        L.append(f"| {r['metric']} | {pv_s} | {sv_s} | {r.get('unit', '')} |")
    L.append("")
    L.append("各点明细(并行):")
    L.append("")
    L.append("| 点 | 总请求 | 转发 | 429 | 慢转发 | 受影响 | 末态 p95(ms) |")
    L.append("|---|---:|---:|---:|---:|---:|---:|")
    for pt, st in par.get("campaign", {}).get("blast_radius", {}).get("per_point", {}).items():
        L.append(f"| `{pt}` | {st['requests_total']} | {st['forwarded']} | {st['throttled_429']} | "
                 f"{st['slow_forwarded']} | **{st['affected_requests']}** | {st['latency_p95_ms_final']} |")
    L.append("")
    L.append("各点明细(逐项):")
    L.append("")
    L.append("| 点 | 总请求 | 转发 | 429 | 慢转发 | 受影响 | 末态 p95(ms) |")
    L.append("|---|---:|---:|---:|---:|---:|---:|")
    for pt, st in seq.get("campaign", {}).get("blast_radius", {}).get("per_point", {}).items():
        L.append(f"| `{pt}` | {st['requests_total']} | {st['forwarded']} | {st['throttled_429']} | "
                 f"{st['slow_forwarded']} | **{st['affected_requests']}** | {st['latency_p95_ms_final']} |")
    L.append("")
    L.append("保护信号链路(emit → relay → load 熔断动作)见各控制器 JSON 的 `protection.timeline`。")
    L.append("")

    # ---- 信号延迟 ----
    L.append("## 4. 保护信号延迟安排(零延迟对照 vs 延迟组)")
    L.append("")
    sd_trials = sd.get("signal_delay", {}).get("trials", [])
    if len(sd_trials) >= 2:
        L.append(f"对单个强限速点重复两轮, relay 配置延迟 "
                 f"{sd_trials[0].get('configured_delay_ms')} ms vs {sd_trials[1].get('configured_delay_ms')} ms; "
                 "监测到退化后经 relay 发出 protect open:")
    else:
        L.append("对单个强限速点(25 rps)重复两轮, 监测到退化后经 relay 发出 protect open:")
    L.append("")
    L.append("| 配置延迟 | 实测端到端保护时延 | relay 通道延迟 | 保护动作前进入限速点请求 | 其中转发/429 | 保护后 shed |")
    L.append("|---:|---:|---:|---:|---|---:|")
    for tr in sd.get("signal_delay", {}).get("trials", []):
        L.append(
            f"| {tr.get('configured_delay_ms')} ms | {_ms(tr.get('measured_end_to_end_protect_latency_ms'))} ms | "
            f"{_ms(tr.get('relay_channel_delay_ms'))} ms | {tr.get('requests_entered_before_protect')} | "
            f"{tr.get('forwarded_before_protect')} / {tr.get('throttled_before_protect')} | "
            f"{tr.get('shed_after_protect')} |"
        )
    L.append("")
    for c in sd.get("checks", []):
        L.append(f"- {_yesno(c.get('passed'))} `{c.get('name')}` — `{json.dumps(c.get('detail'), ensure_ascii=False)[:220]}`")
    L.append("")

    # ---- 掉线 ----
    L.append("## 5. 控制进程掉线(SIGKILL)与自动恢复")
    L.append("")
    if crash:
        L.append(f"- 控制器在注入 {crash.get('lease_count', 2)} 个 TTL={crash.get('ttl_ms', '—')} ms 租约"
                 f"（点: {', '.join(crash.get('lease_points', []) or []) or '—'}）后, "
                 f"于 `{crash.get('crash_at_epoch_ms')}` 被 SIGKILL(无任何撤回调用)。")
        L.append(f"- 实验编排观测: 进程退出码 `{crash.get('exit_code')}`; "
                 f"控制面租约归零耗时 **{_ms(crash.get('crash_to_state_clear_ms'))} ms** "
                 f"(TTL 过期 + shaper 后台 sweep)。")
        L.append(f"- 掉线后真实流量恢复: **{_yesno(crash.get('traffic_recovered_after_recover'))}** "
                 f"(编排器执行 recover: 清空租约/relay 延迟/闭合熔断, 并轮询真实吞吐)。")
        L.append(f"- 恢复后状态: `{json.dumps(crash.get('post_recover_state', {}), ensure_ascii=False)[:300]}`")
        for c in crash.get("checks", []):
            L.append(f"- {_yesno(c.get('passed'))} `{c.get('name')}` — `{json.dumps(c.get('detail'), ensure_ascii=False)[:220]}`")
    else:
        L.append("(未执行 crash 阶段)")
    L.append("")

    # ---- 最终验证 ----
    L.append("## 6. 最终真实本地流量残留限制验证")
    L.append("")
    if ver.get("load_generator_stopped_before_probe"):
        L.append("> 探针在 campaign 负载生成器停止后执行, 突发/持续探针流量为唯一背景流量;")
        L.append("> 同时对每个点用**直连 dep 源站**的同规格突发做耗时对照(绕过 shaper)。")
        L.append("")
    L.append(f"结论: **{ver.get('conclusion', '—')}**")
    L.append("")
    L.append("| 检查 | 结果 | 关键数据 |")
    L.append("|---|---|---|")
    for c in ver.get("checks", []):
        detail = c.get("detail", {})
        key = next((k for k in ("lease_count", "ok_rps", "wall_ratio") if k in detail), "")
        val = json.dumps(detail, ensure_ascii=False)[:160]
        L.append(f"| `{c.get('name')}` | {_yesno(c.get('passed'))} | `{val}` |")
    L.append("")
    L.append("各路由突发探针(96 并发):")
    L.append("")
    L.append("| 点 | 200/总数 | 429 | 连接错误 | 墙钟(s) | 突发 rps | p95(ms) | 对直连耗时比 |")
    L.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in ver.get("routes", []):
        b = r.get("burst", {})
        L.append(f"| `{r.get('point')}` | {b.get('ok_2xx')}/{b.get('requests')} | {b.get('rate_limited_429')} | "
                 f"{b.get('connection_errors')} | {b.get('wall_s')} | {b.get('rps')} | {b.get('latency_p95_ms')} | "
                 f"{r.get('burst_wall_ratio_vs_direct', '—')} |")
    L.append("")

    # ---- 清理 ----
    L.append("## 7. 进程与端口清理")
    L.append("")
    L.append(f"- 受管角色残留进程: `{teardown.get('leftover_roles', []) or '无'}`")
    L.append(f"- 端口探测(stop 后): `{json.dumps(teardown.get('ports_listening_after_stop', {}), ensure_ascii=False)}`")
    L.append(f"- 清理检查: {_yesno(teardown.get('clean'))}")
    L.append("")
    L.append("## 8. 复现实验")
    L.append("")
    L.append("```bash")
    L.append("# 单元/集成测试(标准库 unittest, 无需第三方依赖)")
    L.append("python3 -m unittest discover -s tests -v")
    L.append("")
    L.append("# 一键完整对照实验 + 残留验证(生成 results/REPORT.md 与 results/report.json)")
    L.append("bash run_demo.sh")
    L.append("")
    L.append("# 或单独运行演练器")
    L.append("python3 -m drillrunner demo            # 完整时序")
    L.append("python3 -m drillrunner demo --quick    # 快速冒烟")
    L.append("```")
    L.append("")
    return "\n".join(L)


def _port(topo: dict, name: str) -> Any:
    return topo.get("ports", {}).get(name) if isinstance(topo, dict) else None


def write_reports(agg: dict[str, Any], results_dir: Path) -> tuple[Path, Path]:
    results_dir.mkdir(parents=True, exist_ok=True)
    json_path = write_json(results_dir / "report.json", agg)
    md_path = results_dir / "REPORT.md"
    md_path.write_text(render_markdown(agg), encoding="utf-8")
    return json_path, md_path
