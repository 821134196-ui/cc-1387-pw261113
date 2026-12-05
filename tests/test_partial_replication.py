"""测试部分块复制、复制游标以及回收门槛与游标的联动。"""
import unittest

from backup_repo.model import RetentionEvaluator, RetentionPolicy
from backup_repo.reclaim import ReclaimContext, apply_plan, make_strategy
from backup_repo.replication import Link
from backup_repo.scenario import World


def build_lag_world() -> World:
    """构造迷你因果场景：

    t=0 提交 OLD=[o1,o2]，B 只收到 o1（游标停在 e1=o2 前）；
    t=100 提交 NEW=[n1] 并把保留期缩短到 10 -> OLD 过期、NEW 保留。
    """
    w = World()
    w.ingest("o1", 1024)
    w.ingest("o2", 2048)
    w.ingest("n1", 4096)
    w.commit("OLD", ["o1", "o2"])  # now=0
    w.pump(1)                     # 只送达 e0=o1
    w.advance(100)                # now=100
    w.commit("NEW", ["n1"])
    w.policy.shorten(10, at=w.now)
    return w


def gc(w: World, strategy: str):
    decision = RetentionEvaluator.evaluate(w.catalog, w.policy, w.now)
    ctx = ReclaimContext(w.catalog, decision, w.nodes, {"B": w.cursor}, "A", w.now)
    plan = make_strategy(strategy).plan(ctx)
    freed = apply_plan(plan, w.nodes)
    return plan, decision, freed


class TestPartialReplicationCursor(unittest.TestCase):
    def test_snapshot_progress_reports_partial_distinct_blocks(self):
        w = build_lag_world()
        entries_done, total_entries, acked_blocks, total_blocks = w.cursor.snapshot_progress(
            w.catalog, "OLD"
        )
        self.assertEqual((entries_done, total_entries), (1, 2))
        # OLD 清单有 2 个不同块，B 只确认了 o1
        self.assertEqual((acked_blocks, total_blocks), (1, 2))
        self.assertFalse(w.cursor.is_snapshot_complete(w.catalog, "OLD"))
        self.assertTrue(w.cursor.acked)  # 至少 o1

    def test_link_down_stalls_cursor(self):
        w = World()
        w.ingest("x", 1024)
        w.commit("X", ["x"])
        w.link.set_down()
        recs = w.pump(1)
        self.assertEqual(recs[0]["status"], "stalled")
        self.assertEqual(w.cursor.next_entry, 0)
        self.assertTrue(w.cursor.stalled)
        self.assertFalse(w.nodes["B"].has(w.registry["x"].bid))

    def test_dedup_entry_advances_without_source_block(self):
        """同一 bid 在后续快照中再次出现且副本已持有 -> 去重推进，不依赖源。"""
        w = World()
        w.ingest("shared", 1024)
        w.commit("S0", ["shared"])
        w.pump(1)  # B 收到 shared，游标 1
        w.commit("S1", ["shared"])  # 流中追加 e1
        # 即使把 A 上的 shared 删掉（模拟已回收但 B 有副本），泵取仍应去重通过
        w.nodes["A"].delete(w.registry["shared"].bid)
        recs = w.pump(1)
        self.assertEqual(recs[0]["status"], "dedup")
        self.assertEqual(w.cursor.next_entry, 2)


class TestThresholdCursorLinkage(unittest.TestCase):
    def test_wait_all_gate_keeps_unacked_garbage_on_primary(self):
        w = build_lag_world()
        o1 = w.registry["o1"].bid
        o2 = w.registry["o2"].bid
        n1 = w.registry["n1"].bid

        plan, decision, freed = gc(w, "wait-all-ack")
        self.assertEqual(decision.expired, frozenset({"OLD"}))
        self.assertEqual(decision.retained, frozenset({"NEW"}))
        # o1 已被 B 确认 -> 可从 A 回收；o2 游标未送达 -> 门槛拦住
        self.assertEqual(plan.delete_on["A"], {o1})
        self.assertEqual(freed, {"A": 1024})
        self.assertIn(o2, w.nodes["A"].store_ids())
        self.assertNotIn(o1, w.nodes["A"].store_ids())
        # 理由中必须能看到游标屏障
        self.assertTrue(any("cursor-barrier" in r for r in plan.keep_reasons[o2]))
        self.assertIn(n1, plan.keep_reasons)  # 受保留保护

        # 重连排空：o2 仍在 A -> 复制成功，游标走完全流，无缺口
        w.link.set_up()
        w.engine.drain()
        self.assertEqual(len(w.cursor.gaps), 0)
        self.assertEqual(w.cursor.next_entry, len(w.catalog.stream()))
        self.assertTrue(w.nodes["B"].has(o2))
        self.assertTrue(w.nodes["B"].has(n1))

    def test_mrs_deletes_cursor_pending_block_and_poisons_stream(self):
        w = build_lag_world()
        o2 = w.registry["o2"].bid
        n1 = w.registry["n1"].bid

        plan, _decision, freed = gc(w, "mrs")
        # MRS 只认当前保留集：OLD 的 o1/o2 都是目录垃圾，全部从 A 回收
        self.assertEqual(plan.delete_on["A"], {w.registry["o1"].bid, o2})
        self.assertEqual(freed["A"], 3072)
        self.assertNotIn(o2, w.nodes["A"].store_ids())

        # 重连泵取：游标在 e1=o2 处遇到缺口并停住；
        # 有序游标被“毒化”，后面 NEW 的 n1 也无法送达 B
        w.link.set_up()
        w.engine.drain()
        self.assertEqual(len(w.cursor.gaps), 1)
        self.assertEqual(w.cursor.gaps[0].status, "gap")
        self.assertEqual(w.cursor.next_entry, 1)  # 停在 o2 条目
        self.assertFalse(w.nodes["B"].has(o2))
        self.assertFalse(w.nodes["B"].has(n1))  # 后续受保护快照块被连带卡住

    def test_naive_prunes_replica_too(self):
        w = build_lag_world()
        o1 = w.registry["o1"].bid
        o2 = w.registry["o2"].bid
        plan, _, freed = gc(w, "naive-catalog")
        # 所有节点上的非保留块都删：A 删 o1,o2；B 删掉仅有的 o1
        self.assertEqual(plan.delete_on["A"], {o1, o2})
        self.assertEqual(plan.delete_on["B"], {o1})
        self.assertEqual(freed["B"], 1024)
        self.assertEqual(len(w.nodes["B"].store_ids()), 0)


if __name__ == "__main__":
    unittest.main()
