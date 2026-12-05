"""回收门槛（GC threshold）：把快照目录、复制游标和保留决策串起来。

输入是 :class:`ReclaimContext`（目录 + 保留评估 + 各节点持有情况 + 各副本
游标），输出 :class:`ReclaimPlan`（每个节点上允许删除的块集合与理由）。

本仿真的拓扑是“一个接入/主存储节点 A + 一个复制副本节点 B”（仓库共两个
存储节点）。回收协调发生在 A 上；B 作为复制目标与恢复数据源，不独立做
破坏性 prune。三种策略构成一个安全谱：

* :class:`CatalogNaive` —— 只看目录保留集，对**所有节点**做 prune，
  完全不看复制游标（反面基线）；
* :class:`WaitAllAck` —— “等所有副本确认”门槛：A 上的目录垃圾块只有在
  每个副本游标都已确认（``acked`` 且节点确实持有）后才可回收；
* :class:`MinimumRecoverableSet` —— “保留最小可恢复集合”：只保留使当前
  受保护快照在两节点并集上仍可恢复的块（即目录保留集），其余从 A 回收，
  不等待游标确认，但会做回收后可恢复性校验。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Mapping, Protocol

from .model import (
    BlockID,
    Catalog,
    Node,
    RetentionDecision,
)
from .replication import ReplicaCursor


@dataclass
class ReclaimContext:
    catalog: Catalog
    decision: RetentionDecision
    nodes: Mapping[str, Node]
    cursors: Mapping[str, ReplicaCursor]
    primary: str = "A"
    now: int = 0


@dataclass
class ReclaimPlan:
    strategy: str
    delete_on: dict[str, set[BlockID]]
    keep_reasons: dict[BlockID, list[str]] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)
    recoverability_after: dict[str, bool] = field(default_factory=dict)

    def deletion_bytes(self, nodes: Mapping[str, Node]) -> dict[str, int]:
        out: dict[str, int] = {}
        for name, bids in self.delete_on.items():
            node = nodes[name]
            out[name] = sum(node.size_of(b) for b in bids if b in node.store_ids())
        return out


class ReclamationStrategy(Protocol):
    name: str

    def plan(self, ctx: ReclaimContext) -> ReclaimPlan: ...


class CatalogNaive:
    """单信号目录 prune：受保护块之外，每个节点上的块都删。"""

    name = "naive-catalog"

    def plan(self, ctx: ReclaimContext) -> ReclaimPlan:
        protected = set(ctx.decision.protected_blocks)
        delete_on: dict[str, set[BlockID]] = {}
        reasons: dict[BlockID, list[str]] = {b: ["retention-protected"] for b in protected}
        for name, node in ctx.nodes.items():
            candidates = set(node.store_ids()) - protected
            delete_on[name] = candidates
            for b in candidates:
                reasons.setdefault(b, []).append("catalog-garbage(ignores-cursor)")
        return ReclaimPlan(
            strategy=self.name,
            delete_on=delete_on,
            keep_reasons=reasons,
            notes=[
                "仅依据快照目录保留集回收；不检查复制游标，也不保留副本上的历史块。",
                "断线副本游标尚未送达的块可能被直接删除，造成复制缺口与恢复失败。",
            ],
        )


class WaitAllAck:
    """全副本确认门槛（wait for all replicas to confirm）。

    对主节点 A 上的每个块：若属于保留集则硬保留；否则只有当**所有**副本
    都已在其游标账本中确认该块、且副本节点当前确实持有它时，才允许从 A
    回收。未确认的目录垃圾块继续留在 A 上，直到慢副本追上。
    """

    name = "wait-all-ack"

    def plan(self, ctx: ReclaimContext) -> ReclaimPlan:
        protected = set(ctx.decision.protected_blocks)
        primary = ctx.nodes[ctx.primary]
        replica_names = [n for n in ctx.cursors if n != ctx.primary]

        delete: set[BlockID] = set()
        reasons: dict[BlockID, list[str]] = {}
        for b in sorted(primary.store_ids()):
            if b in protected:
                reasons.setdefault(b, []).append(
                    f"retention:{_protection_sids(ctx, b)}"
                )
                continue
            missing_ack: list[str] = []
            for rname in replica_names:
                cur = ctx.cursors[rname]
                rnode = ctx.nodes.get(rname)
                confirmed = b in cur.acked and rnode is not None and rnode.has(b)
                if not confirmed:
                    where = "not-acked" if b not in cur.acked else "acked-but-absent"
                    missing_ack.append(f"{rname}:{where}")
            if missing_ack:
                reasons.setdefault(b, []).append(
                    "cursor-barrier|" + ",".join(missing_ack)
                )
            else:
                delete.add(b)
                reasons.setdefault(b, []).append("all-replicas-confirmed")

        return ReclaimPlan(
            strategy=self.name,
            delete_on={ctx.primary: delete},
            keep_reasons=reasons,
            notes=[
                "回收水位不超过最慢副本的确认游标：未被所有副本确认的块一律保留在主节点。",
                "已确认的目录垃圾块从主节点回收，但副本仍持有副本（本仿真副本不 prune）。",
            ],
        )


class MinimumRecoverableSet:
    """最小可恢复集合（minimum recoverable set, MRS）。

    回收后的保留目标 = 当前仍受保留策略保护的快照所需块的并集（最小集合）。
    对主节点上的目录垃圾块一律标记可删，但在计划上做一次回收后可恢复性
    校验：每个受保护快照的每个块在“删除计划生效后的节点并集”中至少有一个
    可读持有者；若校验失败则否决相关删除（本模型中受保护块本身不会被删，
    校验主要用于让风险可见）。
    """

    name = "mrs"

    def plan(self, ctx: ReclaimContext) -> ReclaimPlan:
        protected = set(ctx.decision.protected_blocks)
        primary = ctx.nodes[ctx.primary]

        delete: set[BlockID] = {b for b in primary.store_ids() if b not in protected}
        reasons: dict[BlockID, list[str]] = {}
        for b in protected:
            reasons.setdefault(b, []).append(
                f"mrs-retention:{_protection_sids(ctx, b)}"
            )
        for b in delete:
            reasons.setdefault(b, []).append("outside-minimum-recoverable-set")

        # 回收后可恢复性校验（按计划删除后的视图）。
        recoverable_after: dict[str, bool] = {}
        vetoed: set[BlockID] = set()
        for sid in sorted(ctx.decision.retained):
            snap = ctx.catalog.get(sid)
            ok = True
            for b in snap.blocks:
                holders = []
                for name, node in ctx.nodes.items():
                    if node.failed:
                        continue
                    if not node.has(b):
                        continue
                    if name == ctx.primary and b in delete:
                        continue  # 该块将被主节点删除
                    holders.append(name)
                if not holders:
                    ok = False
                    # 理论上不会发生（受保护块不在删除集）；保守否决。
                    if b in delete:
                        vetoed.add(b)
            recoverable_after[sid] = ok

        delete -= vetoed
        notes = [
            "保留集 = 当前保留快照的块并集（最小可恢复集合）；不等待副本游标确认。",
            "隐含假设：保留策略不会被撤销/回滚，且两节点并集始终可用于恢复。",
        ]
        if vetoed:
            notes.append(f"可恢复性校验否决了删除: {sorted(vetoed)}")
        return ReclaimPlan(
            strategy=self.name,
            delete_on={ctx.primary: delete},
            keep_reasons=reasons,
            notes=notes,
            recoverability_after=recoverable_after,
        )


STRATEGIES: dict[str, type] = {
    CatalogNaive.name: CatalogNaive,
    WaitAllAck.name: WaitAllAck,
    MinimumRecoverableSet.name: MinimumRecoverableSet,
}


def make_strategy(name: str) -> ReclamationStrategy:
    if name not in STRATEGIES:
        raise KeyError(f"未知回收策略: {name}（可选 {sorted(STRATEGIES)}）")
    return STRATEGIES[name]()


def apply_plan(plan: ReclaimPlan, nodes: Mapping[str, Node]) -> dict[str, int]:
    """在节点上执行回收计划，返回每个节点释放的字节数。"""
    freed: dict[str, int] = {}
    for name, bids in plan.delete_on.items():
        node = nodes[name]
        total = 0
        for b in list(bids):
            if b in node.store_ids():
                total += node.size_of(b)
                node.delete(b)
        freed[name] = total
    return freed


def _protection_sids(ctx: ReclaimContext, bid: BlockID) -> str:
    sids = sorted(ctx.catalog.refs(bid) & set(ctx.decision.retained))
    return ",".join(sids) if sids else "?"
