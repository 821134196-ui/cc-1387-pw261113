"""测试慢恢复：慢节点耗时对比、分步推进、游标续跑、预算中断与哈希校验。"""
import unittest

from backup_repo.recovery import STATUS_DEADLINE, STATUS_SUCCEEDED, RecoveryEngine
from backup_repo.replication import Link
from backup_repo.scenario import World


def build_slow_world() -> World:
    # B 磁盘读延迟 20 tick/块；A 为默认快盘
    w = World(replica_read_latency=20)
    for name, size in [("s1", 1024), ("s2", 2048), ("s3", 4096)]:
        w.ingest(name, size)
    w.commit("BIG", ["s1", "s2", "s3"])
    w.pump(3)  # 全部复制到 B（链路默认快）
    return w


class TestSlowRecovery(unittest.TestCase):
    def test_slow_replica_takes_longer_than_primary(self):
        w = build_slow_world()
        job_a = w.recovery.restore("BIG", mode="A")
        job_b = w.recovery.restore("BIG", mode="B")
        self.assertEqual(job_a.status, STATUS_SUCCEEDED)
        self.assertEqual(job_b.status, STATUS_SUCCEEDED)
        # A 每块约 2t（1 固定 + 1 数据 tick）；B 每块 21t
        self.assertLess(job_a.duration_ticks, 12)
        self.assertGreaterEqual(job_b.duration_ticks, 60)
        self.assertGreater(job_b.duration_ticks, job_a.duration_ticks * 5)
        # 所有取回块都通过内容哈希校验
        self.assertTrue(all(r.verified for r in job_b.records))

    def test_recovery_job_is_pointwise_and_resumable(self):
        w = build_slow_world()
        job = w.recovery.create_job("BIG", mode="B")

        # 先只恢复 2 块（模拟慢恢复中途暂停）
        w.recovery.run(job, max_blocks=2)
        self.assertEqual(job.cursor, 2)
        self.assertEqual(len(job.records), 2)
        self.assertNotEqual(job.status, STATUS_SUCCEEDED)
        duration_after_two = job.duration_ticks
        self.assertEqual(duration_after_two, 2 * 21)

        # 凭恢复游标续跑剩余块
        w.recovery.run(job)
        self.assertEqual(job.cursor, 3)
        self.assertEqual(job.status, STATUS_SUCCEEDED)
        self.assertEqual(job.duration_ticks, 3 * 21)

    def test_deadline_budget_suspends_and_resume_completes(self):
        w = build_slow_world()
        job = w.recovery.create_job("BIG", mode="B")
        # 预算 21t：恰好够第一块（21t），随后进入 deadline
        w.recovery.run(job, deadline_ticks=21)
        self.assertEqual(job.status, STATUS_DEADLINE)
        self.assertEqual(job.cursor, 1)
        # 新预算下续跑完成
        w.recovery.run(job, deadline_ticks=10**6)
        self.assertEqual(job.status, STATUS_SUCCEEDED)
        self.assertEqual(job.cursor, 3)

    def test_cluster_mode_charges_link_and_respects_partition(self):
        w = World()
        w.ingest("only_b", 2048)
        w.commit("R", ["only_b"])
        w.pump(1)  # B 持有该块
        bid = w.registry["only_b"].bid

        # 手动让 A 失去该块（例如 A 已按门槛回收），只剩 B
        self.assertTrue(w.nodes["A"].delete(bid))

        # 链路中断：cluster 模式下远端 B 不可达 -> 恢复失败并给出原因
        w.link.set_down()
        job = w.recovery.restore("R", mode="cluster")
        self.assertNotEqual(job.status, STATUS_SUCCEEDED)
        self.assertEqual(job.missing, [bid])
        self.assertIn("链路中断", job.records[0].reason)

        # 链路恢复为慢速：cluster 可从 B 取块，耗时 = B 读 + 链路传输
        w.link.set_slow(latency=5, bandwidth=1024)
        job2 = w.recovery.restore("R", mode="cluster")
        self.assertEqual(job2.status, STATUS_SUCCEEDED)
        rec = job2.records[0]
        self.assertEqual(rec.source, "B")
        # B 读成本（默认 latency 8 + 1）= 9；慢链路 5 + ceil(2048/1024)=2 -> 7
        self.assertEqual(rec.ticks, 9 + 7)

    def test_explicit_engine_without_link_uses_node_costs_only(self):
        w = build_slow_world()
        engine = RecoveryEngine(w.catalog, w.nodes, link=None, local_node="A")
        job = engine.restore("BIG", mode="cluster", prefer=("B",))
        self.assertEqual(job.status, STATUS_SUCCEEDED)
        self.assertEqual({r.source for r in job.records}, {"B"})


if __name__ == "__main__":
    unittest.main()
