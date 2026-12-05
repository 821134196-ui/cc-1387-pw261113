"""核心领域模型。

三个被串联起来的对象都在本模块定义：

* :class:`Block` / :class:`Node` —— 内容寻址块与两个存储节点；
* :class:`Catalog` / :class:`Snapshot` —— 快照目录（快照 -> 块清单）；
* :class:`RetentionPolicy` / :class:`RetentionEvaluator` —— 保留策略与
  回收门槛的“目录侧”输入（缩短保留期、撤销固定保留都在这里生效）。

复制游标见 :mod:`backup_repo.replication`，回收决策见
:mod:`backup_repo.reclaim`，恢复见 :mod:`backup_repo.recovery`。
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Iterable, Mapping

BlockID = str


def sha256_hex(data: bytes) -> BlockID:
    return hashlib.sha256(data).hexdigest()


def make_block_payload(name: str, size: int, seed: int = 0) -> bytes:
    """生成由名字/尺寸/种子决定的确定性块内容（仿真用，非随机）。"""
    if size <= 0:
        return b""
    out = bytearray()
    counter = 0
    while len(out) < size:
        chunk = hashlib.sha256(
            name.encode("utf-8")
            + seed.to_bytes(4, "little")
            + counter.to_bytes(8, "little")
        ).digest()
        out.extend(chunk)
        counter += 1
    return bytes(out[:size])


class BlockChecksumError(ValueError):
    """块内容的哈希与 BlockID 不一致（传输/存储损坏）。"""


class NodeFailed(RuntimeError):
    """存储节点故障，当前不可读。"""


class MissingBlock(KeyError):
    """节点上不存在指定块。"""


@dataclass(frozen=True)
class Block:
    """内容寻址块：``bid`` 即内容的 sha256。"""

    bid: BlockID
    data: bytes

    @property
    def size(self) -> int:
        return len(self.data)

    @staticmethod
    def from_data(data: bytes) -> "Block":
        return Block(sha256_hex(data), data)

    @staticmethod
    def make(name: str, size: int, seed: int = 0) -> "Block":
        return Block.from_data(make_block_payload(name, size, seed))


@dataclass
class Node:
    """一个存储节点（仓库中的一块存储）。

    ``read_latency`` / ``read_bandwidth`` 用于慢恢复的耗时建模；
    ``failed=True`` 模拟节点整体故障（数据仍保留在 ``_blocks`` 中以便核算）。
    """

    name: str
    read_latency: int = 1
    read_bandwidth: int = 1 << 20  # bytes / tick
    failed: bool = False
    _blocks: dict[BlockID, bytes] = field(default_factory=dict, repr=False)

    # -- 写入 -------------------------------------------------------------
    def put(self, data: bytes) -> Block:
        block = Block.from_data(data)
        self._blocks[block.bid] = data
        return block

    def put_block(self, bid: BlockID, data: bytes, verify: bool = True) -> Block:
        """按已知 BlockID 放入块（复制接收端），可选校验哈希。"""
        if verify and sha256_hex(data) != bid:
            raise BlockChecksumError(
                f"节点 {self.name} 收到的块校验失败: 期望 {bid[:12]}..., "
                f"实际 {sha256_hex(data)[:12]}..."
            )
        self._blocks[bid] = data
        return Block(bid, data)

    # -- 读取 / 查询 ------------------------------------------------------
    def has(self, bid: BlockID) -> bool:
        return (not self.failed) and bid in self._blocks

    def get(self, bid: BlockID) -> bytes:
        if self.failed:
            raise NodeFailed(f"节点 {self.name} 已故障，不可读")
        if bid not in self._blocks:
            raise MissingBlock(f"节点 {self.name} 缺少块 {bid[:12]}...")
        return self._blocks[bid]

    def size_of(self, bid: BlockID) -> int:
        if bid not in self._blocks:
            raise MissingBlock(f"节点 {self.name} 缺少块 {bid[:12]}...")
        return len(self._blocks[bid])

    def read_cost(self, bid: BlockID) -> int:
        from .util import cost_ticks

        return cost_ticks(self.read_latency, self.size_of(bid), self.read_bandwidth)

    def delete(self, bid: BlockID) -> bool:
        return self._blocks.pop(bid, None) is not None

    def store_ids(self) -> frozenset[BlockID]:
        """本地实际持有的全部块（不受 failed 影响，用于空间核算）。"""
        return frozenset(self._blocks)

    def visible_ids(self) -> frozenset[BlockID]:
        """当前可读取的块（节点故障时为空）。"""
        return frozenset(self._blocks) if not self.failed else frozenset()

    def bytes_used(self) -> int:
        return sum(len(data) for data in self._blocks.values())

    def fail(self) -> None:
        self.failed = True

    def repair(self) -> None:
        self.failed = False


@dataclass(frozen=True)
class Snapshot:
    """快照目录中的一条快照记录：有序块清单。"""

    sid: str
    seq: int
    committed_at: int
    blocks: tuple[BlockID, ...]
    label: str = ""


@dataclass(frozen=True)
class StreamEntry:
    """复制流中的一个点式（逐块）表项：按快照提交顺序、清单内顺序展开。"""

    seq: int
    sid: str
    index: int
    bid: BlockID


class Catalog:
    """快照目录：快照元数据、块引用计数关系与有序复制流。"""

    def __init__(self) -> None:
        self._snapshots: dict[str, Snapshot] = {}
        self._order: list[str] = []
        self._stream: list[StreamEntry] = []
        self._refs: dict[BlockID, set[str]] = {}

    def commit(
        self,
        sid: str,
        blocks: Iterable[BlockID | Block],
        at: int,
        label: str = "",
    ) -> Snapshot:
        if sid in self._snapshots:
            raise ValueError(f"快照 {sid} 已存在")
        bids = tuple(b.bid if isinstance(b, Block) else b for b in blocks)
        seq = len(self._order)
        snap = Snapshot(sid=sid, seq=seq, committed_at=at, blocks=bids, label=label)
        self._snapshots[sid] = snap
        self._order.append(sid)
        for index, bid in enumerate(bids):
            self._stream.append(StreamEntry(seq, sid, index, bid))
            self._refs.setdefault(bid, set()).add(sid)
        return snap

    def get(self, sid: str) -> Snapshot:
        return self._snapshots[sid]

    def __contains__(self, sid: str) -> bool:
        return sid in self._snapshots

    def snapshots(self) -> list[Snapshot]:
        return [self._snapshots[sid] for sid in self._order]

    def stream(self) -> tuple[StreamEntry, ...]:
        return tuple(self._stream)

    def stream_index_for_snapshot(self, sid: str) -> tuple[int, int]:
        """返回该快照在全局复制流中的 [first, last+1) 下标区间。"""
        first = last = -1
        for i, entry in enumerate(self._stream):
            if entry.sid == sid:
                if first < 0:
                    first = i
                last = i
        if first < 0:
            raise KeyError(f"快照 {sid} 不在复制流中")
        return first, last + 1

    def refs(self, bid: BlockID) -> frozenset[str]:
        return frozenset(self._refs.get(bid, ()))

    def all_block_ids(self) -> frozenset[BlockID]:
        return frozenset(self._refs)

    def __len__(self) -> int:
        return len(self._order)


@dataclass
class RetentionPolicy:
    """保留策略。

    ``horizon`` 为保留时长（逻辑 tick）：``now - committed_at <= horizon``
    的快照受保护；``None`` 表示永久保留。``pins`` 是显式保留/法律冻结
    （hold），可被单独撤销。所有变更写入 ``changes`` 审计日志。
    """

    horizon: int | None = 10**9
    pins: set[str] = field(default_factory=set)
    changes: list[dict] = field(default_factory=list)

    def shorten(
        self,
        new_horizon: int | None,
        at: int,
        reason: str = "shorten",
        action: str = "shorten",
    ) -> dict:
        old = self.horizon
        self.horizon = new_horizon
        change = {
            "at": at,
            "action": action,
            "reason": reason,
            "old_horizon": old,
            "new_horizon": new_horizon,
        }
        self.changes.append(change)
        return change

    def restore_horizon(self, horizon: int | None, at: int, reason: str = "rollback") -> dict:
        """撤销此前的缩短（保留策略回滚）。"""
        return self.shorten(horizon, at, reason=reason, action="rollback")

    def pin(self, sid: str, at: int, reason: str = "pin") -> dict:
        self.pins.add(sid)
        change = {"at": at, "action": "pin", "sid": sid, "reason": reason}
        self.changes.append(change)
        return change

    def revoke_pin(self, sid: str, at: int, reason: str = "revoke-pin") -> dict:
        self.pins.discard(sid)
        change = {"at": at, "action": "revoke-pin", "sid": sid, "reason": reason}
        self.changes.append(change)
        return change


@dataclass(frozen=True)
class RetentionDecision:
    """某时刻的保留评估结果——回收门槛的目录侧输入。"""

    now: int
    horizon: int | None
    retained: frozenset[str]
    expired: frozenset[str]
    protected_blocks: frozenset[BlockID]
    cutoff_seq: int | None
    reasons: Mapping[str, str]


class RetentionEvaluator:
    @staticmethod
    def evaluate(catalog: Catalog, policy: RetentionPolicy, now: int) -> RetentionDecision:
        retained: set[str] = set()
        expired: set[str] = set()
        reasons: dict[str, str] = {}
        for snap in catalog.snapshots():
            if snap.sid in policy.pins:
                retained.add(snap.sid)
                reasons[snap.sid] = "pin"
                continue
            if policy.horizon is None:
                retained.add(snap.sid)
                reasons[snap.sid] = "forever"
                continue
            age = now - snap.committed_at
            if age <= policy.horizon:
                retained.add(snap.sid)
                reasons[snap.sid] = f"horizon(age={age}<={policy.horizon})"
            else:
                expired.add(snap.sid)
                reasons[snap.sid] = f"expired(age={age}>{policy.horizon})"
        protected: set[BlockID] = set()
        cutoff_seq: int | None = None
        for sid in retained:
            snap = catalog.get(sid)
            protected.update(snap.blocks)
            cutoff_seq = snap.seq if cutoff_seq is None else min(cutoff_seq, snap.seq)
        return RetentionDecision(
            now=now,
            horizon=policy.horizon,
            retained=frozenset(retained),
            expired=frozenset(expired),
            protected_blocks=frozenset(protected),
            cutoff_seq=cutoff_seq,
            reasons=dict(reasons),
        )
