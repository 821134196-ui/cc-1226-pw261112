"""drillrunner — 只控制本地测试进程的故障演练器。

模块组成:
  tokens      令牌桶 / 节奏器(真实限速原语)
  registry    租约注册表(共享限速点的引用计数与策略调和)
  httpapi     标准库 HTTP 服务/客户端辅助
  model       演练计划与报告数据结构
  dep         本地依赖源站进程 (role: dep)
  shaper      限速代理进程 (role: shaper, 数据面 + 租约控制面)
  relay       保护信号延迟中继进程 (role: relay)
  loadgen     真实流量生成 + 熔断器进程 (role: load)
  clients     各角色的 HTTP 客户端
  supervisor  本地测试进程管理器(只 spawn 内置角色)
  monitor     指标采样与保护信号判定
  controller  演练控制进程(并行/逐项/共享核验/信号延迟/掉线)
  verify      真实本地流量残留限制验证
  experiment  对比实验编排
  report      JSON/Markdown 报告
  cli         命令行入口 (python -m drillrunner)
"""

__version__ = "1.0.0"
