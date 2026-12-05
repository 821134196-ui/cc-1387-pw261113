"""带种子的随机压力扫描：在大量不同的断线/部分复制/缩短保留脚本上
比较两种策略的空间与恢复风险，避免结论只依赖一个手工场景。

每个种子先生成一份与策略无关的 :class:`TrialSpec`，然后用同一脚本分别
跑 ``wait-all-ack`` 与 ``mrs``（外加 ``naive-catalog`` 基线）。
"""
from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any

from .model import Catalog, Node, RetentionEvaluator, RetentionPolicy, Block
from .reclaim import ReclaimContext, apply_plan, make_strategy
from .recovery import RecoveryEngine
from .replication import Link, ReplicaCursor, ReplicationEngine

BLOCK_POOL = ["p0", "p1", "p2", "p3", "p4", "p5", "p6", "p7"]


@dataclass
class TrialSpec:
    seed: int
    sizes: dict[str, int]
    snapshots: list[list[str]]            # 每个快照引用的块名
    gaps: list[int]                       # 提交前等待 tick
    pumps_after: list[int]                # 每次提交后泵取的表项上限
    disconnect_after: int | None          # 在第几个快照后断线
    keep_newest: int                      # 缩短后保留最新几个快照
    b_read_latency: int
    fail_primary: bool
    check_snapshot_index: list[int]        # 回滚后集群恢复的快照下标


@dataclass
class TrialResult:
    seed: int
    strategy: str
    space_gc_total: int
    space_final_total: int
    A_bytes_final: int
    B_bytes_final: int
    failures_cluster: int
    failures_replica: int
    missing_bytes_cluster: int
    missing_bytes_replica: int
    cursor_gaps: int
    stream_len: int
    max_restore_ticks: int
    checks: int = 0

    def as_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


def generate_spec(seed: int) -> TrialSpec:
    rng = random.Random(seed)
    sizes = {name: rng.randint(1, 24) * 1024 for name in BLOCK_POOL}
    n_snaps = rng.randint(5, 9)
    snapshots: list[list[str]] = []
    for _ in range(n_snaps):
        k = rng.randint(2, 5)
        snaps_blocks = rng.sample(BLOCK_POOL, k=min(k, len(BLOCK_POOL)))
        # 允许重复引用同一池块（sample 已不重复）；跨快照复用由池共享实现
        snapshots.append(snaps_blocks)
    gaps = [rng.randint(1, 6) for _ in range(n_snaps)]
    pumps_after = [rng.randint(0, 4) for _ in range(n_snaps)]
    disconnect_after = rng.choice([None] + list(range(n_snaps)))
    keep_newest = rng.randint(1, 3)
    b_read_latency = rng.randint(1, 12)
    fail_primary = rng.random() < 0.6
    check_idx = list(range(n_snaps))  # 所有快照都做回滚后恢复检查
    return TrialSpec(
        seed=seed,
        sizes=sizes,
        snapshots=snapshots,
        gaps=gaps,
        pumps_after=pumps_after,
        disconnect_after=disconnect_after,
        keep_newest=keep_newest,
        b_read_latency=b_read_latency,
        fail_primary=fail_primary,
        check_snapshot_index=check_idx,
    )


def run_trial(spec: TrialSpec, strategy: str) -> TrialResult:
    catalog = Catalog()
    nodes = {"A": Node("A", read_latency=1), "B": Node("B", read_latency=spec.b_read_latency)}
    policy = RetentionPolicy(horizon=10**9)
    link = Link("A<->B", state="up", latency=1, bandwidth=1 << 20)
    cursor = ReplicaCursor("B")
    engine = ReplicationEngine(nodes["A"], nodes["B"], catalog, link, cursor)
    size_by_bid: dict[str, int] = {}
    name_to_bid: dict[str, str] = {}

    def ingest_name(name: str) -> str:
        if name in name_to_bid:
            return name_to_bid[name]
        data = bytes((i * 31 + spec.seed) % 256 for i in range(spec.sizes[name]))
        # 用与 model 一致的内容寻址
        block = Block.from_data(data)
        nodes["A"].put_block(block.bid, data)
        name_to_bid[name] = block.bid
        size_by_bid[block.bid] = block.size
        return block.bid

    now = 0
    snap_ids: list[str] = []
    for i, names in enumerate(spec.snapshots):
        now += spec.gaps[i]
        bids = [ingest_name(n) for n in names]
        sid = f"S{i}"
        catalog.commit(sid, bids, at=now)
        snap_ids.append(sid)
        engine.pump(max_blocks=spec.pumps_after[i])
        if spec.disconnect_after == i:
            link.set_down()

    # 缩短保留：保留最新 keep_newest 个快照（按其提交时刻反推 horizon）
    n = len(snap_ids)
    keep = min(spec.keep_newest, n)
    oldest_kept = catalog.get(snap_ids[n - keep])
    horizon = max(1, now - oldest_kept.committed_at + 1)
    policy.shorten(horizon, at=now, reason="sweep-shorten")

    decision = RetentionEvaluator.evaluate(catalog, policy, now)
    ctx = ReclaimContext(catalog, decision, nodes, {"B": cursor}, primary="A", now=now)
    plan = make_strategy(strategy).plan(ctx)
    apply_plan(plan, nodes)

    space_gc = nodes["A"].bytes_used() + nodes["B"].bytes_used()

    # 重连（快速链路）并把游标尽力排空：wait-all 应能完整追上；
    # mrs/naive 会在回收造成的缺口处停住（游标缺口即策略后果）。
    link.set_up(latency=1, bandwidth=1 << 20)
    engine.drain()
    # 回滚保留策略 -> 所有快照重新成为恢复目标
    policy.restore_horizon(10**9, at=now + 1, reason="sweep-rollback")

    recovery = RecoveryEngine(catalog, nodes, link=link, local_node="A",
                              size_of=lambda b: size_by_bid.get(b, 0))

    failures_cluster = 0
    missing_cluster = 0
    max_ticks = 0
    checks = 0
    for idx in spec.check_snapshot_index:
        job = recovery.restore(f"S{idx}", mode="cluster")
        checks += 1
        max_ticks = max(max_ticks, job.duration_ticks)
        if job.status != "succeeded":
            failures_cluster += 1
            missing_cluster += sum(size_by_bid.get(b, 0) for b in job.missing)

    failures_replica = 0
    missing_replica = 0
    if spec.fail_primary:
        nodes["A"].fail()
        for idx in spec.check_snapshot_index:
            job = recovery.restore(f"S{idx}", mode="B")
            checks += 1
            max_ticks = max(max_ticks, job.duration_ticks)
            if job.status != "succeeded":
                failures_replica += 1
                missing_replica += sum(size_by_bid.get(b, 0) for b in job.missing)

    space_final = nodes["A"].bytes_used() + nodes["B"].bytes_used()
    return TrialResult(
        seed=spec.seed,
        strategy=strategy,
        space_gc_total=space_gc,
        space_final_total=space_final,
        A_bytes_final=nodes["A"].bytes_used(),
        B_bytes_final=nodes["B"].bytes_used(),
        failures_cluster=failures_cluster,
        failures_replica=failures_replica,
        missing_bytes_cluster=missing_cluster,
        missing_bytes_replica=missing_replica,
        cursor_gaps=len(cursor.gaps),
        stream_len=len(catalog.stream()),
        max_restore_ticks=max_ticks,
        checks=checks,
    )


def run_sweep(n_trials: int = 120, strategies: tuple[str, ...] = ("wait-all-ack", "mrs", "naive-catalog")) -> dict[str, list[TrialResult]]:
    specs = [generate_spec(1000 + i) for i in range(n_trials)]
    out: dict[str, list[TrialResult]] = {s: [] for s in strategies}
    for spec in specs:
        for s in strategies:
            out[s].append(run_trial(spec, s))
    return out


def aggregate(results: list[TrialResult]) -> dict[str, Any]:
    n = len(results)
    def mean(key: str) -> float:
        return sum(getattr(r, key) for r in results) / n

    total_fail = sum(r.failures_cluster + r.failures_replica for r in results)
    total_missing = sum(r.missing_bytes_cluster + r.missing_bytes_replica for r in results)
    return {
        "trials": n,
        "mean_space_at_gc_KiB": round(mean("space_gc_total") / 1024, 1),
        "mean_space_final_KiB": round(mean("space_final_total") / 1024, 1),
        "mean_A_final_KiB": round(mean("A_bytes_final") / 1024, 1),
        "mean_B_final_KiB": round(mean("B_bytes_final") / 1024, 1),
        "total_cluster_failures": sum(r.failures_cluster for r in results),
        "total_replica_failures": sum(r.failures_replica for r in results),
        "total_recovery_failures": total_fail,
        "trials_with_any_failure": sum(
            1 for r in results if r.failures_cluster + r.failures_replica > 0
        ),
        "total_missing_KiB": round(total_missing / 1024, 1),
        "trials_with_cursor_gap": sum(1 for r in results if r.cursor_gaps > 0),
        "total_cursor_gaps": sum(r.cursor_gaps for r in results),
        "max_restore_ticks_observed": max(r.max_restore_ticks for r in results),
    }
