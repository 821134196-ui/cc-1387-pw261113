"""锁定规范场景的关键数字，并在种子扫描上验证两策略的空间/风险排序。

同时冒烟测试 Markdown/JSON 报告管线。
"""
import json
import unittest

from backup_repo.compare import build_comparison, render_markdown
from backup_repo.scenario import run_canonical
from backup_repo.sweep import aggregate, run_sweep


class TestCanonicalNumbersLocked(unittest.TestCase):
    def test_space_and_risk_numbers_are_stable(self):
        w = run_canonical("wait-all-ack")
        m = w.metrics()
        # GC 点：W 只回收 B 已确认的 a0/a1/b0 = 16 KiB
        self.assertEqual(w.freed, {"A": 16 * 1024})
        # 终态：A=82 KiB（保留集 72 + 游标屏障 b2 10），B=98 KiB 全量
        final = m["final_space"]
        self.assertEqual(final["A_bytes"], 82 * 1024)
        self.assertEqual(final["B_bytes"], 98 * 1024)
        self.assertEqual(final["total_physical_bytes"], 180 * 1024)
        self.assertEqual(m["post_change_failures"], 0)
        self.assertEqual(m["cursor_gaps"], 0)

        mr = run_canonical("mrs")
        mm = mr.metrics()
        # MRS 在 A 上回收全部目录垃圾 a0/a1/b0/b2 = 26 KiB
        self.assertEqual(mr.freed, {"A": 26 * 1024})
        mf = mm["final_space"]
        self.assertEqual(mf["A_bytes"], 72 * 1024)
        self.assertEqual(mf["B_bytes"], 28 * 1024)  # 游标在 b2 缺口停住
        self.assertEqual(mf["total_physical_bytes"], 100 * 1024)
        self.assertEqual(mm["post_change_failures"], 3)
        self.assertEqual(mm["cursor_gaps"], 1)

        nn = run_canonical("naive-catalog")
        self.assertEqual(nn.freed, {"A": 26 * 1024, "B": 16 * 1024})
        nf = nn.metrics()["final_space"]
        self.assertEqual(nf["B_bytes"], 12 * 1024)  # 仅后来送达的 b1
        self.assertEqual(nn.metrics()["post_change_failures"], 4)

    def test_check_matrix_labels_complete(self):
        out = run_canonical("mrs")
        labels = [c.label for c in out.checks]
        for expected in [
            "T1-新快照S3@A", "T1-部分S1@B", "T1-旧S1@A", "T1-旧S0@B",
            "T3-回滚后S1@cluster", "T3-回滚后S2@cluster",
            "T4-A故障后S3@B", "T4-A故障后S1@B", "T4-A故障后S0@B",
        ]:
            self.assertIn(expected, labels)


class TestSweepOrdering(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.results = run_sweep(n_trials=30)
        cls.agg = {s: aggregate(rs) for s, rs in cls.results.items()}

    def test_wait_all_has_zero_failures_and_gaps(self):
        a = self.agg["wait-all-ack"]
        self.assertEqual(a["total_recovery_failures"], 0)
        self.assertEqual(a["total_cluster_failures"], 0)
        self.assertEqual(a["total_replica_failures"], 0)
        self.assertEqual(a["trials_with_cursor_gap"], 0)
        self.assertEqual(a["total_missing_KiB"], 0.0)

    def test_mrs_and_naive_show_risk(self):
        m = self.agg["mrs"]
        n = self.agg["naive-catalog"]
        self.assertGreater(m["total_recovery_failures"], 0)
        self.assertGreater(m["trials_with_cursor_gap"], 0)
        self.assertGreater(n["total_recovery_failures"], m["total_recovery_failures"])
        self.assertGreaterEqual(n["trials_with_cursor_gap"], m["trials_with_cursor_gap"])

    def test_space_tradeoff_ordering(self):
        w = self.agg["wait-all-ack"]
        m = self.agg["mrs"]
        n = self.agg["naive-catalog"]
        # GC 点空间：naive(双节点 prune) <= mrs(仅 A 最小集) <= wait(游标屏障)
        self.assertLessEqual(n["mean_space_at_gc_KiB"], m["mean_space_at_gc_KiB"] + 1e-9)
        self.assertGreaterEqual(w["mean_space_at_gc_KiB"], m["mean_space_at_gc_KiB"] - 1e-9)
        # 失败数单调
        self.assertGreaterEqual(
            n["total_recovery_failures"], m["total_recovery_failures"]
        )
        self.assertGreaterEqual(
            m["total_recovery_failures"], w["total_recovery_failures"]
        )

    def test_report_pipeline_renders_and_serializes(self):
        payload = build_comparison(n_trials=8)
        # 整个 payload 必须可 JSON 序列化（compare 会落盘）
        json.dumps(payload, ensure_ascii=False)
        md = render_markdown(payload)
        for section in ["结论速览", "恢复检查矩阵", "随机压力扫描", "空间与恢复风险对比"]:
            self.assertIn(section, md)
        self.assertIn("wait-all-ack", md)
        self.assertIn("mrs", md)


if __name__ == "__main__":
    unittest.main()
