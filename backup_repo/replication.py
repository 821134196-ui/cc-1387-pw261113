"""点式复制：链路状态、逐块游标与复制引擎。

复制流是快照目录的**有序展开**：先按快照提交顺序、再按清单内块顺序排列
为 :class:`~backup_repo.model.StreamEntry`。每个副本维护一个前缀游标
``next_entry`` 与已校验确认的块集合 ``acked``。

* 链路 ``down`` 时泵取不前进（断线副本停在旧游标）；
* 链路 ``slow`` 时每个块按大小/延迟累积仿真耗时（慢复制）；
* 游标停在某个块上时，该快照对副本而言就是“部分块复制”；
* 若源节点已被回收掉游标尚未送达的块，泵取会产生 :class:`ReplicationGap`
  并让有序游标停住——这正是回收门槛必须把复制游标串进来的原因。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from .model import BlockID, Catalog, Node, StreamEntry
from .util import cost_ticks

LINK_UP = "up"
LINK_DOWN = "down"
LINK_SLOW = "slow"


class ReplicationGap(RuntimeError):
    """复制游标指向的块在源节点上已不存在（通常是被过早回收）。"""

    def __init__(self, entry: StreamEntry, missing_bid: BlockID, source: str):
        self.entry = entry
        self.missing_bid = missing_bid
        self.source = source
        super().__init__(
            f"复制缺口: 游标条目 {entry.sid}#{entry.index} ({entry.bid[:12]}...) "
            f"在源节点 {source} 上缺失，有序游标停在 entry={entry.seq}:{entry.sid}"
        )


@dataclass
class Link:
    """两节点之间的复制链路。"""

    name: str = "A<->B"
    state: str = LINK_UP
    latency: int = 1          # 每块固定延迟（tick）
    bandwidth: int = 1 << 20  # bytes / tick

    def set_up(self, latency: int = 1, bandwidth: int = 1 << 20) -> None:
        self.state = LINK_UP
        self.latency, self.bandwidth = latency, bandwidth

    def set_down(self) -> None:
        self.state = LINK_DOWN

    def set_slow(self, latency: int = 6, bandwidth: int = 1024) -> None:
        self.state = LINK_SLOW
        self.latency, self.bandwidth = latency, bandwidth

    @property
    def is_up(self) -> bool:
        return self.state != LINK_DOWN

    def transfer_ticks(self, size: int) -> int:
        if self.state == LINK_DOWN:
            return 0
        return cost_ticks(self.latency, size, self.bandwidth)


@dataclass
class TransferRecord:
    """一次游标泵取（一个流表项）的结果。"""

    entry_index: int
    sid: str
    block_index: int
    bid: BlockID
    status: str               # transferred | dedup | stalled | gap
    ticks: int = 0
    size: int = 0
    detail: str = ""

    def as_dict(self) -> dict:
        return {
            "entry_index": self.entry_index,
            "sid": self.sid,
            "block_index": self.block_index,
            "bid": self.bid,
            "status": self.status,
            "ticks": self.ticks,
            "size": self.size,
            "detail": self.detail,
        }


@dataclass
class ReplicaCursor:
    """单个副本的复制游标（点式前缀 + 已确认块账本）。"""

    replica_name: str
    next_entry: int = 0
    acked: set[BlockID] = field(default_factory=set)
    transferred: int = 0
    dedups: int = 0
    gaps: list[TransferRecord] = field(default_factory=list)
    stalled: bool = False

    def snapshot_progress(
        self, catalog: Catalog, sid: str
    ) -> tuple[int, int, int, int]:
        """返回 ``(已送达表项数, 该快照表项总数, 副本已确认的不同块数, 清单块数)``。"""
        first, last = catalog.stream_index_for_snapshot(sid)
        entries_done = max(0, min(self.next_entry, last) - first)
        snap = catalog.get(sid)
        acked_blocks = sum(1 for bid in snap.blocks if bid in self.acked)
        return entries_done, last - first, acked_blocks, len(snap.blocks)

    def is_snapshot_complete(self, catalog: Catalog, sid: str) -> bool:
        _, _, acked_blocks, total = self.snapshot_progress(catalog, sid)
        return acked_blocks >= total


class ReplicationEngine:
    """把目录流从源节点泵送到副本节点，并推进副本游标。"""

    def __init__(
        self,
        source: Node,
        replica: Node,
        catalog: Catalog,
        link: Link,
        cursor: Optional[ReplicaCursor] = None,
    ) -> None:
        self.source = source
        self.replica = replica
        self.catalog = catalog
        self.link = link
        self.cursor = cursor or ReplicaCursor(replica_name=replica.name)

    def pump(self, max_blocks: int = 1) -> list[TransferRecord]:
        """最多推进 ``max_blocks`` 个流表项；遇到断线/缺口/流尾即停止。"""
        records: list[TransferRecord] = []
        entries = self.catalog.stream()
        done = 0
        while done < max_blocks:
            cur = self.cursor
            if cur.next_entry >= len(entries):
                break
            entry = entries[cur.next_entry]

            if not self.link.is_up:
                rec = TransferRecord(
                    entry_index=cur.next_entry,
                    sid=entry.sid,
                    block_index=entry.index,
                    bid=entry.bid,
                    status="stalled",
                    detail=f"链路 {self.link.state}，游标停在 {entry.sid}#{entry.index}",
                )
                cur.stalled = True
                records.append(rec)
                break

            # 副本已持有该块（跨快照去重或此前已送达）-> 仅推进游标。
            if self.replica.has(entry.bid):
                ticks = self.link.transfer_ticks(0)
                cur.acked.add(entry.bid)
                cur.dedups += 1
                cur.next_entry += 1
                done += 1
                records.append(
                    TransferRecord(
                        entry_index=cur.next_entry - 1,
                        sid=entry.sid,
                        block_index=entry.index,
                        bid=entry.bid,
                        status="dedup",
                        ticks=ticks,
                        size=0,
                        detail="副本已持有（去重命中）",
                    )
                )
                continue

            # 副本没有 -> 源节点必须还在。
            if not self.source.has(entry.bid):
                rec = TransferRecord(
                    entry_index=cur.next_entry,
                    sid=entry.sid,
                    block_index=entry.index,
                    bid=entry.bid,
                    status="gap",
                    detail=f"源节点 {self.source.name} 已无此块（回收越界）",
                )
                cur.gaps.append(rec)
                cur.stalled = True
                records.append(rec)
                # 有序游标在缺口处停住：后续表项（可能含受保护快照的块）
                # 也无法继续送达。缺口记录随返回值交给调用方。
                break

            size = self.source.size_of(entry.bid)
            ticks = self.link.transfer_ticks(size)
            data = self.source.get(entry.bid)
            self.replica.put_block(entry.bid, data, verify=True)
            cur.acked.add(entry.bid)
            cur.transferred += 1
            cur.next_entry += 1
            cur.stalled = False
            done += 1
            records.append(
                TransferRecord(
                    entry_index=cur.next_entry - 1,
                    sid=entry.sid,
                    block_index=entry.index,
                    bid=entry.bid,
                    status="transferred",
                    ticks=ticks,
                    size=size,
                    detail=f"传输 {size} B，耗时 {ticks} tick",
                )
            )
        return records

    def drain(self, max_blocks: int = 10_000_000) -> list[TransferRecord]:
        """尽量泵完整个流；缺口处抛出 :class:`ReplicationGap`（调用方可捕获）。"""
        all_records: list[TransferRecord] = []
        while self.cursor.next_entry < len(self.catalog.stream()):
            before = self.cursor.next_entry
            all_records.extend(self.pump(max_blocks=max_blocks))
            if self.cursor.next_entry == before:
                break  # stalled / gap / down
        return all_records
