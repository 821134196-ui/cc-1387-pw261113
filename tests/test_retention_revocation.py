"""测试“保留策略缩短 -> 回收 -> 撤销（回滚）-> 恢复”的完整时序。

覆盖题目要求的“保留策略撤销”，并断言两种回收门槛在策略变化后的
恢复风险差异。
"""
import unittest

from backup_repo.scenario import run_canonical


def by_label(outcome, label):
    return next(c for c in outcome.checks if c.label == label)


class TestRetentionRevocationCanonical(unittest.TestCase):
    def test_wait_all_strategy_survives_policy_rollback_and_node_failure(self):
        out = run_canonical("wait-all-ack")
        m = out.metrics()
        # 回滚后（T3 两条）与 A 故障后（T4 三条）全部可恢复
        self.assertEqual(m["post_change_failures"], 0)
        self.assertEqual(m["post_change_checks"], 5)
        self.assertEqual(m["cursor_gaps"], 0)

        t3_s1 = by_label(out, "T3-回滚后S1@cluster")
        self.assertTrue(t3_s1.ok, t3_s1.missing_names)
        self.assertEqual(t3_s1.missing_names, [])
        # S1 的 a1,b0 已从 A 回收，集群恢复必须从慢副本 B 跨链路取块
        sources = {r["source"] for r in t3_s1.records if r["ok"]}
        self.assertIn("B", sources)
        self.assertIn("A", sources)  # b1,b2 仍在 A

        for label in ("T4-A故障后S3@B", "T4-A故障后S1@B", "T4-A故障后S0@B"):
            c = by_label(out, label)
            self.assertTrue(c.ok, f"{label} 失败: {c.missing_names}")
            self.assertTrue(all(r["verified"] for r in c.records))

        # 脚本结束时 A 已故障；直接用世界引擎对 B 再做一次全快照恢复
        w = out.world
        self.assertTrue(w.nodes["A"].failed)
        for sid in ("S0", "S1", "S2", "S3"):
            job = w.recovery.restore(sid, mode="B")
            self.assertEqual(job.status, "succeeded",
                             f"wait-all 下 B 应能单独恢复 {sid}: {job.missing}")

    def test_mrs_strategy_loses_cursor_block_after_revocation(self):
        out = run_canonical("mrs")
        m = out.metrics()
        self.assertGreaterEqual(m["post_change_failures"], 3)
        self.assertEqual(m["cursor_gaps"], 1)

        # 回滚后恢复旧快照 S1：唯一缺失的正是游标在途、被 MRS 回收的 b2
        t3_s1 = by_label(out, "T3-回滚后S1@cluster")
        self.assertFalse(t3_s1.ok)
        self.assertEqual(t3_s1.missing_names, ["b2"])

        # A 故障后只能靠 B：新快照 S3 的块因游标缺口从未复制
        t4_s3 = by_label(out, "T4-A故障后S3@B")
        self.assertFalse(t4_s3.ok)
        self.assertEqual(set(t4_s3.missing_names), {"c1", "d0"})

        # b2 在两个节点上都已不存在 -> 永久丢失
        w = out.world
        b2 = w.registry["b2"].bid
        self.assertNotIn(b2, w.nodes["A"].store_ids())
        self.assertNotIn(b2, w.nodes["B"].store_ids())

        # 最旧的 S0 在两种策略下都还能从 B 恢复（B 早已完整复制 S0）
        t4_s0 = by_label(out, "T4-A故障后S0@B")
        self.assertTrue(t4_s0.ok)

    def test_naive_catalog_prune_is_worst(self):
        out = run_canonical("naive-catalog")
        m = out.metrics()
        self.assertEqual(m["post_change_failures"], 4)
        # 连早就完整复制到 B 的 S0 都因 B 被独立 prune 而无法恢复
        t4_s0 = by_label(out, "T4-A故障后S0@B")
        self.assertFalse(t4_s0.ok)
        self.assertEqual(set(t4_s0.missing_names), {"a0", "a1"})

    def test_t1_partial_replication_state_is_accurately_reported(self):
        """缩短/GC 之前的断线时刻：B 对 S1 是部分块复制，检查结果符合游标。"""
        for strategy in ("wait-all-ack", "mrs"):
            out = run_canonical(strategy)
            c = by_label(out, "T1-部分S1@B")
            self.assertFalse(c.ok)
            self.assertEqual(set(c.missing_names), {"b1", "b2"})
            # B 已读到的 a1,b0 都经过哈希校验（CheckResult.records 是字典）
            fetched = [r for r in c.records if r["ok"]]
            self.assertEqual(len(fetched), 2)
            self.assertTrue(all(r["verified"] for r in fetched))
            self.assertEqual({r["source"] for r in fetched}, {"B"})


if __name__ == "__main__":
    unittest.main()
