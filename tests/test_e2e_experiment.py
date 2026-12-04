"""端到端: 用紧凑计划跑完整 experiment(真实子进程 + 真实流量 + 崩溃 SIGKILL),
断言共享点不变量、两种注入模式、信号延迟对照、掉线 TTL 恢复与最终零残留。"""
import tempfile
import unittest
from pathlib import Path

from drillrunner.experiment import run_experiment
from drillrunner.model import Plan

COMPACT_PLAN = {
    "name": "e2e-compact",
    "topology": {"host": "127.0.0.1", "dep_base_latency_ms": 1,
                 "shaper_queue_timeout_ms": 300, "slow_threshold_ms": 80},
    "points": [
        {"point": "p.orders", "path": "/orders"},
        {"point": "p.catalog", "path": "/catalog"},
        {"point": "p.search", "path": "/search"},
    ],
    "load": {"routes": [
        {"point": "p.orders", "path": "/orders", "offered_rps": 120, "workers": 4},
        {"point": "p.catalog", "path": "/catalog", "offered_rps": 80, "workers": 3},
        {"point": "p.search", "path": "/search", "offered_rps": 60, "workers": 3},
    ]},
    "timing": {
        "baseline_ms": 1200, "sample_ms": 150,
        "campaign_hold_ms": 2500, "stagger_ms": 300,
        "recover_timeout_ms": 8000, "heartbeat_ms": 1000,
        "shared": {"baseline_ms": 800, "settle_ms": 500, "measure_ms": 1000},
        "signal_trial": {"baseline_ms": 800, "protect_timeout_ms": 5000,
                         "recover_ms": 800, "delay_a_ms": 0, "delay_b_ms": 900},
        "crash": {"pre_crash_ms": 900, "ttl_ms": 600, "heartbeat_ms": 200,
                  "clear_timeout_ms": 6000},
    },
    "protect": {"rps_ratio": 0.6, "confirm_samples": 2},
    "campaign": {"signal_delay_ms": 600, "injections": [
        {"id": "inj-A", "scenario": "S1", "point": "p.orders", "rate_rps": 60, "burst": 12},
        {"id": "inj-B", "scenario": "S2", "point": "p.orders", "rate_rps": 25, "burst": 5, "delay_ms": 60},
        {"id": "inj-C", "scenario": "S3", "point": "p.catalog", "rate_rps": 40, "burst": 8},
        {"id": "inj-D", "scenario": "S4", "point": "p.search", "rate_rps": 18, "burst": 4, "delay_ms": 80},
    ]},
    "shared_check": {
        "lease_a": {"id": "shared-A", "point": "p.orders", "rate_rps": 70, "burst": 12},
        "lease_b": {"id": "shared-B", "point": "p.orders", "rate_rps": 25, "burst": 5, "delay_ms": 60},
    },
    "signal_delay_probe": {"id": "probe", "point": "p.orders", "rate_rps": 20, "burst": 4},
}


class TestEndToEndDrill(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp(prefix="drill-e2e-"))
        cls.plan = Plan.from_dict(COMPACT_PLAN)
        cls.agg = run_experiment(
            cls.plan,
            run_dir=cls.tmp / "run",
            results_dir=cls.tmp / "results",
            quick=False,
        )

    def test_00_overall_ok(self):
        if not self.agg["overall_ok"]:
            import json
            msg = json.dumps(self.agg.get("phase_ok"), indent=2)
            for phase, rep in self.agg["phases"].items():
                if isinstance(rep, dict) and rep.get("checks"):
                    failed = [c for c in rep["checks"] if not c.get("passed")]
                    if failed:
                        msg += f"\n{phase} failed checks: {json.dumps(failed, ensure_ascii=False)[:2000]}"
                if isinstance(rep, dict) and rep.get("error"):
                    msg += f"\n{phase} error: {rep['error']}"
            self.fail(f"实验未全部通过:\n{msg}")

    def test_01_shared_refcount_invariant(self):
        sc = self.agg["phases"]["shared_check"]
        self.assertTrue(sc.get("ok"), sc.get("checks"))
        self.assertTrue(sc["shared_check"]["refcount_invariant_held"])

    def test_02_both_modes_recover_completely(self):
        for mode in ("parallel", "sequential"):
            rep = self.agg["phases"][mode]
            self.assertTrue(rep.get("ok"), f"{mode}: {rep.get('checks')}")
            camp = rep["campaign"]
            self.assertEqual(camp["recovery"]["final_lease_count"], 0)
            self.assertTrue(camp["recovery"]["complete"])
            self.assertIsNotNone(camp["timing_ms"]["stop_to_traffic_recover"])

    def test_03_comparison_rows_present(self):
        self.assertGreaterEqual(len(self.agg["comparison_rows"]), 10)
        for r in self.agg["comparison_rows"]:
            self.assertIn("parallel", r)
            self.assertIn("sequential", r)
        self.assertTrue(any("停止→控制面租约清空" in r["metric"] for r in self.agg["comparison_rows"]))
        self.assertTrue(any("峰值同时受限点数" in r["metric"] for r in self.agg["comparison_rows"]))

    def test_04_signal_delay_measured(self):
        sd = self.agg["phases"]["signal_delay"]
        self.assertTrue(sd.get("ok"), sd.get("checks"))
        trials = sd["signal_delay"]["trials"]
        self.assertEqual(len(trials), 2)
        self.assertGreater(
            trials[1]["measured_end_to_end_protect_latency_ms"],
            trials[0]["measured_end_to_end_protect_latency_ms"],
        )

    def test_05_crash_controller_killed_and_ttl_recovers(self):
        crash = self.agg["phases"]["crash"]
        self.assertEqual(crash["exit_code"], -9, crash)
        self.assertIsNotNone(crash["crash_to_state_clear_ms"])
        self.assertLess(crash["crash_to_state_clear_ms"], 6000)
        self.assertTrue(crash["traffic_recovered_after_recover"])
        for c in crash["checks"]:
            self.assertTrue(c["passed"], c)

    def test_06_final_verification_no_residual(self):
        ver = self.agg["phases"]["verification"]
        self.assertTrue(ver["ok"], ver.get("checks"))
        self.assertEqual(ver["residual_limits"], [])
        self.assertEqual(len(ver["routes"]), 3)

    def test_07_teardown_clean(self):
        self.assertTrue(self.agg["teardown"]["clean"], self.agg["teardown"])
        self.assertEqual(self.agg["teardown"]["leftover_roles"], [])

    def test_08_reports_written(self):
        self.assertTrue((self.tmp / "results" / "REPORT.md").exists())
        self.assertTrue((self.tmp / "results" / "report.json").exists())
        self.assertTrue((self.tmp / "run" / "artifacts" / "crash-report.json").exists())


if __name__ == "__main__":
    unittest.main()
