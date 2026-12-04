#!/usr/bin/env bash
# =============================================================================
# 演练器一键交付脚本:
#   1) 运行全部标准库 unittest(单元 + 真实子进程/真实流量集成 + 端到端对照)
#   2) 运行完整时序的对照实验(共享点引用计数 / 并行 vs 逐项 / 信号延迟 /
#      控制器 SIGKILL 掉线 / 最终真实流量零残留验证)
#   产物: results/REPORT.md(中文报告) 与 results/report.json(全部实测数据)
# 仅依赖 Python 3.11 标准库; 所有进程只监听 127.0.0.1。
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")"

PYTHON="${PYTHON:-python3}"

echo "==> [1/2] 运行测试套件: ${PYTHON} -m unittest discover -s tests -v"
"${PYTHON}" -m unittest discover -s tests -v

echo
echo "==> [2/2] 运行完整演练对照实验: ${PYTHON} -m drillrunner demo"
"${PYTHON}" -m drillrunner demo

echo
echo "==> 完成。报告: results/REPORT.md"
echo "    结构化数据: results/report.json"
echo "    本次运行原始产物(各控制器 JSON/日志/拓扑): results/runs/<时间戳>-<pid>/"
