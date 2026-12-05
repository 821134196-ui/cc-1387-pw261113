"""恢复引擎：按快照清单逐块装配，支持分步/可恢复的慢恢复。

三种取块模式：

* ``mode="A"`` / ``mode="B"``：只从指定节点恢复（例如主节点故障后仅能
  依赖副本 B 的灾难恢复）；耗时只计该节点的磁盘读成本。
* ``mode="cluster"``：按 ``prefer`` 顺序在所有可达节点中为每个块选择持有者；
  从非本地节点取块时叠加链路传输成本，链路 ``down`` 时远端块不可达。

:class:`RecoveryJob` 记录恢复游标（已装配到清单的第几块），可以
:meth:`RecoveryEngine.step` 一块一块推进，也可以用步数/时间预算驱动，
从而测试“慢恢复中途暂停后继续”。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Optional, Sequence

from .model import BlockID, Catalog, Node, sha256_hex
from .replication import Link

STATUS_PENDING = "pending"
STATUS_RUNNING = "running"
STATUS_SUCCEEDED = "succeeded"
STATUS_FAILED = "failed"
STATUS_DEADLINE = "deadline"


@dataclass
class FetchRecord:
    index: int
    bid: BlockID
    source: Optional[str]
    ticks: int
    ok: bool
    verified: bool = False
    reason: str = ""

    def as_dict(self) -> dict:
        return {
            "index": self.index,
            "bid": self.bid,
            "source": self.source,
            "ticks": self.ticks,
            "ok": self.ok,
            "verified": self.verified,
            "reason": self.reason,
        }


@dataclass
class RecoveryJob:
    sid: str
    mode: str
    manifest: tuple[BlockID, ...]
    prefer: tuple[str, ...] = ("A", "B")
    cursor: int = 0
    records: list[FetchRecord] = field(default_factory=list)
    missing: list[BlockID] = field(default_factory=list)
    duration_ticks: int = 0
    status: str = STATUS_PENDING

    @property
    def progress(self) -> tuple[int, int]:
        return self.cursor, len(self.manifest)

    def as_dict(self, size_of: Optional[Callable[[BlockID], int]] = None) -> dict:
        missing_bytes = sum(size_of(b) or 0 for b in self.missing) if size_of else 0
        return {
            "sid": self.sid,
            "mode": self.mode,
            "status": self.status,
            "cursor": self.cursor,
            "total_blocks": len(self.manifest),
            "ok": self.status == STATUS_SUCCEEDED,
            "duration_ticks": self.duration_ticks,
            "missing": list(self.missing),
            "missing_bytes": missing_bytes,
            "fetched": [r.as_dict() for r in self.records if r.ok],
            "records": [r.as_dict() for r in self.records],
        }


class RecoveryEngine:
    def __init__(
        self,
        catalog: Catalog,
        nodes: dict[str, Node],
        link: Optional[Link] = None,
        local_node: str = "A",
        size_of: Optional[Callable[[BlockID], int]] = None,
    ) -> None:
        self.catalog = catalog
        self.nodes = nodes
        self.link = link
        self.local_node = local_node
        self.size_of_fn = size_of

    def create_job(
        self,
        sid: str,
        mode: str = "cluster",
        prefer: Sequence[str] = ("A", "B"),
    ) -> RecoveryJob:
        snap = self.catalog.get(sid)
        return RecoveryJob(
            sid=sid,
            mode=mode,
            manifest=tuple(snap.blocks),
            prefer=tuple(prefer),
        )

    def _choose(self, job: RecoveryJob, bid: BlockID) -> tuple[Optional[str], int, str]:
        """返回 (源节点名, 本块耗时, 失败原因)。"""
        if job.mode in ("A", "B"):
            name = job.mode
            node = self.nodes.get(name)
            if node is None:
                return None, 0, f"节点 {name} 不存在"
            if not node.has(bid):
                if node.failed:
                    return None, 0, f"指定节点 {name} 故障"
                return None, 0, f"节点 {name} 缺少该块"
            return name, node.read_cost(bid), ""

        # cluster：按偏好顺序找持有者
        for name in job.prefer:
            node = self.nodes.get(name)
            if node is None or not node.has(bid):
                continue
            ticks = node.read_cost(bid)
            if name != self.local_node and self.link is not None:
                if not self.link.is_up:
                    # 远端节点因链路中断不可达（即便它磁盘上有块）
                    continue
                size = node.size_of(bid)
                ticks += self.link.transfer_ticks(size)
            return name, ticks, ""
        # 给出更具体的原因
        holders = [n for n, node in self.nodes.items() if node.store_ids().__contains__(bid)]
        if not holders:
            return None, 0, "两个节点上都不存在该块（已被回收且副本未持有）"
        if any(self.nodes[n].failed for n in holders):
            return None, 0, f"仅存于故障节点 {holders}"
        if self.link is not None and not self.link.is_up:
            return None, 0, f"块仅在远端节点 {holders}，链路中断不可达"
        return None, 0, f"cluster 视图中无可达持有者（holders={holders}）"

    def step(self, job: RecoveryJob) -> Optional[FetchRecord]:
        """推进恢复游标一块；清单耗尽时收尾并返回 None。"""
        if job.cursor >= len(job.manifest):
            self._finalize(job)
            return None
        bid = job.manifest[job.cursor]
        source, ticks, reason = self._choose(job, bid)
        if source is None:
            rec = FetchRecord(
                index=job.cursor,
                bid=bid,
                source=None,
                ticks=0,
                ok=False,
                reason=reason,
            )
            job.missing.append(bid)
        else:
            data = self.nodes[source].get(bid)
            verified = sha256_hex(data) == bid
            rec = FetchRecord(
                index=job.cursor,
                bid=bid,
                source=source,
                ticks=ticks,
                ok=True,
                verified=verified,
            )
        job.records.append(rec)
        job.duration_ticks += rec.ticks
        job.cursor += 1
        job.status = STATUS_RUNNING
        if job.cursor >= len(job.manifest):
            self._finalize(job)
        return rec

    def _finalize(self, job: RecoveryJob) -> None:
        job.status = STATUS_SUCCEEDED if not job.missing else STATUS_FAILED

    def run(
        self,
        job: RecoveryJob,
        max_blocks: Optional[int] = None,
        deadline_ticks: Optional[int] = None,
    ) -> RecoveryJob:
        """驱动作业。

        ``max_blocks`` 限制本次推进的块数（用于分步/暂停测试）；
        ``deadline_ticks`` 是累计耗时预算，超时后状态置为 ``deadline``，
        作业游标保留，可再次调用 ``run`` 续跑。
        """
        steps = 0
        while job.cursor < len(job.manifest):
            if max_blocks is not None and steps >= max_blocks:
                break
            if deadline_ticks is not None and job.duration_ticks >= deadline_ticks:
                job.status = STATUS_DEADLINE
                break
            self.step(job)
            steps += 1
            if deadline_ticks is not None and job.status == STATUS_RUNNING \
                    and job.duration_ticks >= deadline_ticks and job.cursor < len(job.manifest):
                job.status = STATUS_DEADLINE
                break
        if job.cursor >= len(job.manifest) and job.status != STATUS_DEADLINE:
            self._finalize(job)
        return job

    def restore(
        self,
        sid: str,
        mode: str = "cluster",
        prefer: Sequence[str] = ("A", "B"),
        deadline_ticks: Optional[int] = None,
    ) -> RecoveryJob:
        job = self.create_job(sid, mode=mode, prefer=prefer)
        return self.run(job, deadline_ticks=deadline_ticks)
