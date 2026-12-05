"""快照目录、内容寻址块与保留策略（含缩短/撤销 pin）的单元测试。"""
import unittest

from backup_repo.model import (
    Block,
    BlockChecksumError,
    Catalog,
    Node,
    RetentionEvaluator,
    RetentionPolicy,
    sha256_hex,
)


class TestContentAddressedBlocks(unittest.TestCase):
    def test_block_id_is_content_hash_and_dedup(self):
        data = b"hello-backup-block" * 100
        b1 = Block.from_data(data)
        b2 = Block.from_data(data)
        self.assertEqual(b1.bid, sha256_hex(data))
        self.assertEqual(b1.bid, b2.bid)
        self.assertEqual(b1.size, len(data))

        node = Node("A")
        node.put(data)
        node.put(data)  # 内容寻址 -> 同一 bid，存储仍只有一份
        self.assertEqual(len(node.store_ids()), 1)
        self.assertEqual(node.bytes_used(), len(data))

    def test_put_block_verifies_checksum(self):
        node = Node("A")
        good = Block.make("x", 128)
        with self.assertRaises(BlockChecksumError):
            node.put_block(good.bid, good.data + b"corrupt")
        self.assertFalse(node.has(good.bid))

    def test_node_failure_hides_blocks_but_accounting_remains(self):
        node = Node("A")
        b = node.put(b"abc")
        self.assertTrue(node.has(b.bid))
        node.fail()
        self.assertFalse(node.has(b.bid))
        with self.assertRaises(RuntimeError):
            node.get(b.bid)
        # 空间核算仍能看到磁盘上的块
        self.assertEqual(node.bytes_used(), 3)
        node.repair()
        self.assertTrue(node.has(b.bid))


class TestCatalogStreamAndRefs(unittest.TestCase):
    def test_commit_refs_and_ordered_stream(self):
        cat = Catalog()
        b1 = Block.make("b1", 10)
        b2 = Block.make("b2", 20)
        cat.commit("S0", [b1, b2], at=0)
        cat.commit("S1", [b2], at=5)  # b2 跨快照共享

        snaps = cat.snapshots()
        self.assertEqual([s.sid for s in snaps], ["S0", "S1"])
        self.assertEqual(snaps[1].seq, 1)
        self.assertEqual(cat.refs(b2.bid), frozenset({"S0", "S1"}))
        self.assertEqual(cat.refs(b1.bid), frozenset({"S0"}))

        stream = cat.stream()
        self.assertEqual([(e.sid, e.index) for e in stream],
                         [("S0", 0), ("S0", 1), ("S1", 0)])
        first, last = cat.stream_index_for_snapshot("S0")
        self.assertEqual((first, last), (0, 2))
        self.assertEqual(len(cat.all_block_ids()), 2)

    def test_duplicate_sid_rejected(self):
        cat = Catalog()
        cat.commit("S0", [], at=0)
        with self.assertRaises(ValueError):
            cat.commit("S0", [], at=1)


class TestRetentionPolicy(unittest.TestCase):
    def _catalog(self):
        cat = Catalog()
        cat.commit("old", [Block.make("o", 1)], at=0)
        cat.commit("mid", [Block.make("m", 1)], at=10)
        cat.commit("new", [Block.make("n", 1)], at=20)
        return cat

    def test_horizon_boundary_and_shorten(self):
        cat = self._catalog()  # old@0, mid@10, new@20
        policy = RetentionPolicy(horizon=100)
        d = RetentionEvaluator.evaluate(cat, policy, now=30)
        self.assertEqual(d.retained, frozenset({"old", "mid", "new"}))

        # now=20, horizon=10：new(age0) 与 mid(age 恰好 10，边界 <=) 保留；
        # old(age20) 过期
        policy.shorten(10, at=20)
        d = RetentionEvaluator.evaluate(cat, policy, now=20)
        self.assertEqual(d.retained, frozenset({"mid", "new"}))
        self.assertEqual(d.expired, frozenset({"old"}))
        self.assertEqual(d.cutoff_seq, 1)
        self.assertEqual(len(policy.changes), 1)
        self.assertEqual(policy.changes[0]["action"], "shorten")

        # 时间再推进 1 tick，边界快照 mid(age11) 也过期
        d2 = RetentionEvaluator.evaluate(cat, policy, now=21)
        self.assertEqual(d2.retained, frozenset({"new"}))

    def test_forever_horizon(self):
        cat = self._catalog()
        policy = RetentionPolicy(horizon=None)
        d = RetentionEvaluator.evaluate(cat, policy, now=10**6)
        self.assertEqual(len(d.retained), 3)
        self.assertEqual(d.expired, frozenset())

    def test_pin_holds_through_shorten_and_revoke(self):
        cat = self._catalog()
        policy = RetentionPolicy(horizon=5)
        policy.pin("old", at=100)  # 法律冻结：即使 age 很大也保留
        d = RetentionEvaluator.evaluate(cat, policy, now=100)
        self.assertIn("old", d.retained)
        self.assertEqual(d.reasons["old"], "pin")
        # old 的块必须进入受保护集合
        old_bid = cat.get("old").blocks[0]
        self.assertIn(old_bid, d.protected_blocks)

        # 撤销固定保留 -> 立即按缩短后的策略过期（“保留策略撤销”）
        policy.revoke_pin("old", at=100)
        d = RetentionEvaluator.evaluate(cat, policy, now=100)
        self.assertNotIn("old", d.retained)
        self.assertIn("old", d.expired)
        self.assertNotIn(old_bid, d.protected_blocks)
        actions = [c["action"] for c in policy.changes]
        self.assertIn("pin", actions)
        self.assertIn("revoke-pin", actions)

    def test_policy_rollback_restores_protection(self):
        cat = self._catalog()  # old@0, mid@10, new@20
        policy = RetentionPolicy(horizon=5)
        policy.shorten(5, at=25)
        # now=25：new age=5 恰好边界保留；mid age=15、old age=25 过期
        d = RetentionEvaluator.evaluate(cat, policy, now=25)
        self.assertEqual(d.retained, frozenset({"new"}))
        policy.restore_horizon(10**9, at=26)
        d2 = RetentionEvaluator.evaluate(cat, policy, now=26)
        self.assertEqual(len(d2.retained), 3)
        self.assertEqual(policy.changes[-1]["action"], "rollback")


if __name__ == "__main__":
    unittest.main()
