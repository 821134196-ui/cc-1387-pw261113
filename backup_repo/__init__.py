"""两节点备份仓库仿真包。

把快照目录（Catalog）、点式复制游标（ReplicaCursor）与回收门槛
（reclaim 策略）串起来，并用确定性场景与随机扫描比较：

* ``wait-all-ack``：等所有副本确认后才回收主节点块；
* ``mrs``：只保留当前保留策略所需的最小可恢复集合；
* ``naive-catalog``：只看目录的激进 prune（反面基线）。
"""

__version__ = "1.0.0"

from .model import (
    Block,
    BlockID,
    Catalog,
    Node,
    RetentionDecision,
    RetentionEvaluator,
    RetentionPolicy,
    Snapshot,
)
from .reclaim import (
    CatalogNaive,
    MinimumRecoverableSet,
    ReclaimContext,
    ReclaimPlan,
    WaitAllAck,
    apply_plan,
    make_strategy,
)
from .recovery import RecoveryEngine, RecoveryJob
from .replication import Link, ReplicaCursor, ReplicationEngine, TransferRecord
from .scenario import run_canonical, all_canonical, CanonicalOutcome

__all__ = [
    "__version__",
    "Block",
    "BlockID",
    "Catalog",
    "Node",
    "RetentionDecision",
    "RetentionEvaluator",
    "RetentionPolicy",
    "Snapshot",
    "CatalogNaive",
    "MinimumRecoverableSet",
    "WaitAllAck",
    "ReclaimContext",
    "ReclaimPlan",
    "apply_plan",
    "make_strategy",
    "RecoveryEngine",
    "RecoveryJob",
    "Link",
    "ReplicaCursor",
    "ReplicationEngine",
    "TransferRecord",
    "run_canonical",
    "all_canonical",
    "CanonicalOutcome",
]
