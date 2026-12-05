"""确定性的规范场景与世界装配。

规范场景（同时被测试与对比实验复用）讲述完整的因果链：

1. 两个存储节点 A（接入/主）与 B（复制副本，磁盘较慢）；
2. 依次提交 S0..S3，块按内容寻址并跨快照去重；
3. B 只点式收到 S0 全部与 S1 的前两块表项后链路断线（部分块复制）；
4. 断线期间 S2/S3 提交，保留期从很长缩短到 31 tick，S0/S1 过期；
5. 在 t=40 用不同回收策略跑门槛；
6. t=42 链路以慢速恢复并泵取游标；
7. t=50 撤销缩短（保留策略回滚），旧快照重新需要恢复；
8. t=60 A 节点故障，只能从 B 做灾难恢复，并测量慢恢复耗时。

``run_canonical(strategy)`` 对每种策略用**完全相同的脚本**重建世界，
因此空间与恢复风险的差异只来自回收门槛。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from .model import (
    Block,
    Catalog,
    Node,
    RetentionEvaluator,
    RetentionPolicy,
)
from .reclaim import ReclaimContext, ReclaimPlan, apply_plan, make_strategy
from .recovery import RecoveryEngine, RecoveryJob
from .replication import Link, ReplicaCursor, ReplicationEngine
from .util import human_bytes, kib

# 语义块名册：name -> (字节数)。尺寸取整 KiB，便于手工核对。
CANONICAL_BLOCKS: dict[str, int] = {
    "a0": 4 * 1024,    # 仅 S0
    "a1": 4 * 1024,    # S0, S1（跨快照去重）
    "b0": 8 * 1024,    # 仅 S1（断线前已复制）
    "b1": 12 * 1024,   # S1, S2（游标尚未送达，但被 S2 保留集保护）
    "b2": 10 * 1024,   # 仅 S1（游标缺口候选：过期且未确认）
    "c0": 16 * 1024,   # 仅 S2
    "c1": 20 * 1024,   # S2, S3
    "d0": 24 * 1024,   # 仅 S3
}

CANONICAL_SNAPSHOTS: list[tuple[str, list[str], int]] = [
    # sid, 块名（清单顺序）, 提交时刻
    ("S0", ["a0", "a1"], 0),
    ("S1", ["a1", "b0", "b1", "b2"], 5),
    ("S2", ["b1", "c0", "c1"], 10),
    ("S3", ["c1", "d0"], 12),
]

SHORTEN_AT = 40
SHORTEN_HORIZON = 31
RECONNECT_AT = 42
ROLLBACK_AT = 50
FAIL_AT = 60


@dataclass
class CheckResult:
    label: str
    phase: str
    sid: str
    mode: str
    ok: bool
    status: str
    missing: list[str]
    missing_names: list[str]
    missing_bytes: int
    duration_ticks: int
    records: list[dict]
    at: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "label": self.label,
            "phase": self.phase,
            "sid": self.sid,
            "mode": self.mode,
            "ok": self.ok,
            "status": self.status,
            "missing": self.missing,
            "missing_names": self.missing_names,
            "missing_bytes": self.missing_bytes,
            "duration_ticks": self.duration_ticks,
            "at": self.at,
            "records": self.records,
        }


@dataclass
class SpaceSample:
    phase: str
    at: int
    A_bytes: int
    B_bytes: int
    total_physical_bytes: int
    unique_cluster_bytes: int
    A_blocks: int
    B_blocks: int
    cursor_next_entry: int
    stream_len: int
    cursor_acked: int
    link_state: str
    retained: list[str]
    expired: list[str]

    def as_dict(self) -> dict[str, Any]:
        d = dict(self.__dict__)
        d["A_human"] = human_bytes(self.A_bytes)
        d["B_human"] = human_bytes(self.B_bytes)
        d["total_human"] = human_bytes(self.total_physical_bytes)
        d["unique_human"] = human_bytes(self.unique_cluster_bytes)
        d["A_KiB"] = kib(self.A_bytes)
        d["B_KiB"] = kib(self.B_bytes)
        d["total_KiB"] = kib(self.total_physical_bytes)
        d["unique_KiB"] = kib(self.unique_cluster_bytes)
        return d


@dataclass
class CanonicalOutcome:
    strategy: str
    world: Any = None
    events: list[dict] = field(default_factory=list)
    samples: list[SpaceSample] = field(default_factory=list)
    checks: list[CheckResult] = field(default_factory=list)
    plan: Optional[ReclaimPlan] = None
    freed: dict[str, int] = field(default_factory=dict)
    gaps: list[dict] = field(default_factory=list)
    final_cursor: Optional[ReplicaCursor] = None

    def metrics(self) -> dict[str, Any]:
        post = [c for c in self.checks if c.phase in ("rollback", "after-fail")]
        gc_damage = [c for c in self.checks if c.phase in ("rollback", "after-fail")]
        return {
            "strategy": self.strategy,
            "checks_total": len(self.checks),
            "post_change_failures": sum(1 for c in gc_damage if not c.ok),
            "post_change_checks": len(gc_damage),
            "all_failures": sum(1 for c in self.checks if not c.ok),
            "post_change_missing_bytes": sum(c.missing_bytes for c in gc_damage),
            "cursor_gaps": len(self.gaps),
            "freed_bytes": self.freed,
            "final_space": self.samples[-1].as_dict() if self.samples else {},
            "gc_space": next(
                (s.as_dict() for s in self.samples if s.phase == "post-gc"), {}
            ),
        }


class World:
    """把目录、节点、策略、链路、游标、复制/恢复引擎装在一起的测试世界。"""

    def __init__(
        self,
        *,
        primary_read_latency: int = 1,
        replica_read_latency: int = 8,
        link: Optional[Link] = None,
    ) -> None:
        self.catalog = Catalog()
        self.nodes: dict[str, Node] = {
            "A": Node("A", read_latency=primary_read_latency),
            "B": Node("B", read_latency=replica_read_latency),
        }
        self.policy = RetentionPolicy(horizon=10**9)
        self.link = link or Link("A<->B", state="up", latency=1, bandwidth=1 << 20)
        self.cursor = ReplicaCursor(replica_name="B")
        self.engine = ReplicationEngine(self.nodes["A"], self.nodes["B"], self.catalog, self.link, self.cursor)
        self._size_by_bid: dict[BlockID, int] = {}
        self.registry: dict[str, Block] = {}
        self.recovery = RecoveryEngine(
            self.catalog,
            self.nodes,
            link=self.link,
            local_node="A",
            size_of=lambda bid: self._size_by_bid.get(bid, 0),
        )
        self.now = 0
        self.events: list[dict] = []

    # -- 脚本辅助 ---------------------------------------------------------
    def log(self, phase: str, message: str, **data: Any) -> dict:
        ev = {"at": self.now, "phase": phase, "message": message, **data}
        self.events.append(ev)
        return ev

    def advance(self, ticks: int) -> None:
        self.now += ticks

    def ingest(self, name: str, size: int, seed: int = 0) -> Block:
        if name in self.registry:
            return self.registry[name]
        block = Block.make(name, size, seed=seed)
        self.nodes["A"].put_block(block.bid, block.data)
        self.registry[name] = block
        self._size_by_bid[block.bid] = block.size
        return block

    def commit(self, sid: str, names: list[str], at: Optional[int] = None, label: str = "") -> None:
        ts = self.now if at is None else at
        for n in names:
            if n not in self.registry:
                self.ingest(n, CANONICAL_BLOCKS.get(n, 4096))
        bids = [self.registry[n].bid for n in names]
        snap = self.catalog.commit(sid, bids, at=ts, label=label)
        self.log(
            "commit",
            f"提交快照 {sid}（seq={snap.seq}, t={ts}），块={names}",
            sid=sid,
            seq=snap.seq,
            at=ts,
            blocks=names,
        )

    def pump(self, max_blocks: int = 1) -> list[dict]:
        recs = self.engine.pump(max_blocks=max_blocks)
        for r in recs:
            self.log(
                "replicate",
                f"游标 {r.sid}#{r.block_index} -> {r.status}（{r.detail}）",
                **r.as_dict(),
            )
        return [r.as_dict() for r in recs]

    def evaluate(self):
        return RetentionEvaluator.evaluate(self.catalog, self.policy, self.now)

    def gc(self, strategy: str) -> tuple[ReclaimPlan, Any, dict[str, int]]:
        decision = self.evaluate()
        ctx = ReclaimContext(
            catalog=self.catalog,
            decision=decision,
            nodes=self.nodes,
            cursors={"B": self.cursor},
            primary="A",
            now=self.now,
        )
        plan = make_strategy(strategy).plan(ctx)
        freed = apply_plan(plan, self.nodes)
        self.log(
            "gc",
            f"回收策略 {strategy}：A 删除 {sorted(plan.delete_on.get('A', ()))}；"
            f"释放 {freed}",
            strategy=strategy,
            delete_on={k: sorted(v) for k, v in plan.delete_on.items()},
            freed=freed,
            retained=sorted(decision.retained),
            expired=sorted(decision.expired),
            notes=plan.notes,
        )
        return plan, decision, freed

    def space_sample(self, phase: str) -> SpaceSample:
        decision = self.evaluate()
        union_ids = self.nodes["A"].store_ids() | self.nodes["B"].store_ids()
        unique_bytes = sum(self._size_by_bid.get(b, 0) for b in union_ids)
        sample = SpaceSample(
            phase=phase,
            at=self.now,
            A_bytes=self.nodes["A"].bytes_used(),
            B_bytes=self.nodes["B"].bytes_used(),
            total_physical_bytes=self.nodes["A"].bytes_used() + self.nodes["B"].bytes_used(),
            unique_cluster_bytes=unique_bytes,
            A_blocks=len(self.nodes["A"].store_ids()),
            B_blocks=len(self.nodes["B"].store_ids()),
            cursor_next_entry=self.cursor.next_entry,
            stream_len=len(self.catalog.stream()),
            cursor_acked=len(self.cursor.acked),
            link_state=self.link.state,
            retained=sorted(decision.retained),
            expired=sorted(decision.expired),
        )
        return sample

    def check_recovery(
        self,
        label: str,
        phase: str,
        sid: str,
        mode: str,
        *,
        prefer: tuple[str, ...] = ("A", "B"),
    ) -> CheckResult:
        job: RecoveryJob = self.recovery.restore(sid, mode=mode, prefer=prefer)
        missing_names = [self._name_of_bid(b) for b in job.missing]
        missing_bytes = sum(self._size_by_bid.get(b, 0) for b in job.missing)
        result = CheckResult(
            label=label,
            phase=phase,
            sid=sid,
            mode=mode,
            ok=job.status == "succeeded",
            status=job.status,
            missing=list(job.missing),
            missing_names=missing_names,
            missing_bytes=missing_bytes,
            duration_ticks=job.duration_ticks,
            records=[r.as_dict() for r in job.records],
            at=self.now,
        )
        self.log(
            "recovery",
            f"恢复检查 {label}: {sid}@{mode} -> {job.status} "
            f"missing={missing_names} duration={job.duration_ticks}t",
            result=result.as_dict(),
        )
        return result

    def _name_of_bid(self, bid: BlockID) -> str:
        for name, block in self.registry.items():
            if block.bid == bid:
                return name
        return bid[:12]


def build_canonical_world(*, replica_read_latency: int = 8) -> World:
    w = World(replica_read_latency=replica_read_latency)
    for name, size in CANONICAL_BLOCKS.items():
        w.ingest(name, size)
    return w


def run_canonical(strategy: str, *, replica_read_latency: int = 8) -> CanonicalOutcome:
    """按固定脚本运行规范场景；strategy 取 wait-all-ack / mrs / naive-catalog。"""
    w = build_canonical_world(replica_read_latency=replica_read_latency)
    out = CanonicalOutcome(strategy=strategy, world=w)

    def add_sample(phase: str) -> None:
        s = w.space_sample(phase)
        out.samples.append(s)

    def check(label: str, phase: str, sid: str, mode: str) -> None:
        out.checks.append(w.check_recovery(label, phase, sid, mode))

    # ---- t=0..12：提交与部分复制 ---------------------------------------
    # 逻辑时钟只由 advance 推进（传输耗时计入作业/记录的 duration，不改时钟），
    # 因此所有快照时间戳与保留评估使用同一个 now。
    w.commit("S0", ["a0", "a1"])  # now=0
    w.pump(2)  # S0 两个块全部确认；游标 4 个表项中的前 2 个
    w.advance(5)  # now=5
    w.commit("S1", ["a1", "b0", "b1", "b2"])
    w.pump(1)  # e2: a1 去重命中（游标 -> 3）
    w.pump(1)  # e3: b0 送达（游标 -> 4，停在 e4=b1 之前）
    w.link.set_down()
    w.log("link", "链路中断：B 停在 S1 的部分块状态（已确认不同块 a1,b0）")
    w.advance(5)  # now=10
    w.commit("S2", ["b1", "c0", "c1"])
    w.advance(2)  # now=12
    w.commit("S3", ["c1", "d0"])
    w.advance(SHORTEN_AT - w.now)  # now=40

    add_sample("pre-gc")

    # ---- t=40：缩短保留期并执行回收门槛 ---------------------------------
    w.policy.shorten(SHORTEN_HORIZON, at=w.now, reason="operator-shorten")
    w.log(
        "retention",
        f"保留期缩短为 {SHORTEN_HORIZON} tick：S0(age40)/S1(age35) 过期，"
        "S2(age30)/S3(age28) 仍受保护",
        horizon=SHORTEN_HORIZON,
    )
    plan, _decision, freed = w.gc(strategy)
    out.plan = plan
    out.freed = freed
    add_sample("post-gc")

    # ---- T1：断线期间的节点级恢复（链路仍 down） ------------------------
    check("T1-新快照S3@A", "t1-partition", "S3", "A")
    check("T1-部分S1@B", "t1-partition", "S1", "B")
    check("T1-旧S1@A", "t1-partition", "S1", "A")
    check("T1-旧S0@B", "t1-partition", "S0", "B")
    add_sample("t1-checks")

    # ---- t=42：链路慢速恢复，泵取游标 ----------------------------------
    w.advance(RECONNECT_AT - w.now)  # 40 -> 42
    w.link.set_slow(latency=6, bandwidth=1024)
    w.log("link", "链路以慢速恢复（6t 固定延迟 + 1 KiB/tick），继续点式复制")
    w.pump(12)  # 一次泵取最多 12 个表项；缺口处会停住
    out.gaps = [g.as_dict() for g in w.cursor.gaps]
    add_sample("post-reconnect-pump")

    # ---- t=50：撤销保留期缩短（策略回滚），旧快照重新需要 ---------------
    w.advance(ROLLBACK_AT - w.now)  # 42 -> 50
    w.policy.restore_horizon(10**9, at=w.now, reason="revoke-shortening")
    w.log("retention", "保留策略撤销/回滚：恢复长保留，S0/S1 重新成为恢复目标")

    # ---- T3：回滚后的集群恢复（慢速链路，A 存活） -----------------------
    check("T3-回滚后S1@cluster", "rollback", "S1", "cluster")
    check("T3-回滚后S2@cluster", "rollback", "S2", "cluster")
    add_sample("rollback-checks")

    # ---- t=60：主节点 A 故障，仅能从 B 恢复 ----------------------------
    w.advance(FAIL_AT - w.now)  # 50 -> 60
    w.nodes["A"].fail()
    w.log("failure", "主存储节点 A 故障；灾难恢复只能依赖副本 B（且 B 磁盘较慢）")
    check("T4-A故障后S3@B", "after-fail", "S3", "B")
    check("T4-A故障后S1@B", "after-fail", "S1", "B")
    check("T4-A故障后S0@B", "after-fail", "S0", "B")
    add_sample("final")

    out.events = w.events
    out.final_cursor = w.cursor
    return out


def all_canonical() -> dict[str, CanonicalOutcome]:
    return {name: run_canonical(name) for name in ("wait-all-ack", "mrs", "naive-catalog")}
