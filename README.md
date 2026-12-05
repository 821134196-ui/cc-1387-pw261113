# 两节点备份仓库：快照目录 × 复制游标 × 回收门槛

一个**零第三方依赖**（Python 3.11 标准库）的确定性仿真与测试工程，回答一个具体的备份工程问题：

> 提交快照后可以缩短保留期，但断线副本可能还没有新快照，也可能持有恢复中需要的块。
> 回收门槛应该如何同时读取**快照目录**、**复制游标**和**保留策略**？
> “等所有副本确认再回收”与“只保留最小可恢复集合”在**空间**和**恢复风险**上的代价分别是什么？

工程包含可运行的领域模型、三种回收策略、三个指定场景的测试，以及一个
规范场景 + 120 组种子随机扫描的对比实验（自动产出 Markdown/JSON 报告）。

## 快速开始

```bash
# 全部 30 个单元测试
python3 -m unittest discover -s tests -v

# 打印规范场景的完整事件流（wait-all-ack / mrs / naive-catalog）
python3 -m backup_repo.compare demo wait-all-ack
python3 -m backup_repo.compare demo mrs

# 跑对比实验并生成 results/COMPARISON.md 与 results/comparison.json
python3 -m backup_repo.compare --trials 120

# 或者一条命令完成编译检查 + 测试 + 实验
./scripts/run_checks.sh
```

## 系统模型

```
                        快照目录 Catalog
                 S0=[a0,a1]  S1=[a1,b0,b1,b2] ...
                        │  保留评估 RetentionEvaluator
                        │  horizon / pin / 缩短 / 撤销回滚
                        ▼
                 受保护块集 K_ret（回收的目录硬地板）
                        │
  提交写入 A（主/接入节点，内容寻址块，sha256）
                        │  有序点式复制流 = 快照seq × 清单index 展开
                        ▼
        Link(up/down/slow, 延迟+带宽成本)
                        │
                        ▼
        B（副本节点，慢盘）+ ReplicaCursor(next_entry, acked 块集)
                        │
                        ▼
   ReclaimContext(目录, 保留决策, 两节点持有, 各副本游标)
                        │
                        ▼
                 ReclaimPlanner → ReclaimPlan(每节点删除集 + 理由)
                        │
                        ▼
   RecoveryEngine：按清单逐块装配（A-only / B-only / cluster 并集）
                   可分步、可 Deadline 中断、带恢复游标续跑、逐块哈希校验
```

关键设计约定（在代码与报告中保持一致）：

1. **块内容寻址**：`BlockID = sha256(块内容)`，跨快照天然去重；接收端强制校验哈希。
2. **点式复制游标**：复制流是快照清单的有序展开，`ReplicaCursor.next_entry` 是前缀
   游标，`acked` 是已校验确认的不同块集合。游标停在某个块上 = 该快照的**部分块复制**；
   若源块在游标越过前被回收，泵取产生 `gap` 且有序游标停住，连带后续表项无法送达。
3. **回收发生在协调的主节点 A**；副本 B 是复制目标与灾难恢复数据源，本仿真中不独立
   prune（这对应“主仓库回收 + 副本 vault 保留”的常见拓扑）。空间指标同时统计 A/B。
4. **逻辑时钟**只由脚本显式 `advance` 推进（用于保留龄期）；传输/读取耗时由成本模型
   单独累计为 tick（慢复制/慢恢复的 RTO 指标），两者不互相污染，保证三种策略跑同一脚本。

## 三种回收门槛（对比对象）

| 策略 | 回收规则 | 定位 |
|---|---|---|
| `wait-all-ack` | A 上的目录垃圾块，只有被**所有副本游标确认且节点确实持有**时才可删除；未确认块被游标屏障保留 | 题目要求的“等所有副本确认”，最保守 |
| `mrs` | 只保留当前保留快照的块并集（**最小可恢复集合**），其余目录垃圾立即从 A 删除；仅做回收后并集可恢复校验 | 题目要求的“保留最小可恢复集合”，最省空间 |
| `naive-catalog` | 只看目录保留集，对**所有节点**（含副本 B）prune，完全不看游标 | 反面基线，展示单信号门槛的灾难后果 |

## 三个必测场景（对应测试文件）

| 题目要求 | 测试 | 验证内容 |
|---|---|---|
| 保留策略撤销（缩短→GC→回滚） | `tests/test_retention_revocation.py`、`tests/test_model_retention.py` | horizon 边界、缩短、pin 撤销、策略回滚；回滚后 `wait-all` 5/5 恢复成功，`mrs` 3/5 失败且 `b2` 永久缺失 |
| 部分块复制 | `tests/test_partial_replication.py` | 游标进度 `(表项/总表项, 已确认块/清单块)`、断线 stalled、去重推进、门槛拦截未确认块、MRS 造成 gap 毒化后续游标 |
| 慢恢复 | `tests/test_slow_recovery.py` | 慢副本恢复耗时显著高于快主节点；按块 `step`/`max_blocks` 暂停续跑；Deadline 挂起后续跑；cluster 跨链路计费与断线不可达；哈希校验 |
| 策略空间/风险对比 | `tests/test_comparison_sweep.py` | 锁定规范场景精确字节数；30/120 组种子扫描的失败数与空间排序；报告管线可生成 |

## 规范场景（确定性，t=0..60）

块名册（KiB）：`a0=4, a1=4, b0=8, b1=12, b2=10, c0=16, c1=20, d0=24`
（唯一逻辑块合计 98 KiB）。

- t=0 S0=`[a0,a1]`，B 完整确认；t=5 S1=`[a1,b0,b1,b2]`，B 仅再确认 a1(去重)、b0，
  游标停在 e4=b1 前；t=8 链路中断。
- t=10 S2=`[b1,c0,c1]`、t=12 S3=`[c1,d0]` 均在断线期间提交。
- **t=40 保留期缩短为 31 tick**：S0(age40)/S1(age35) 过期，S2(age30)/S3(age28) 保留。
  此时 B 已确认集合 `{a0,a1,b0}`；游标在途的过期独有块是 `b2`（b1 被 S2 共享保护）。
- t=42 链路慢速恢复并泵取；**t=50 撤销缩短**（S0/S1 重新成为恢复目标）；**t=60 A 故障**。

### 关键结果（完整矩阵见 `results/COMPARISON.md`）

| 指标 | wait-all-ack | mrs | naive-catalog |
|---|---:|---:|---:|
| t=40 GC 时 A 释放 | 16 KiB（a0,a1,b0） | 26 KiB（再加 b2） | A 26 + B 16 KiB |
| t=40 GC 后集群物理占用 | 98 KiB（A 82 + B 16） | 88 KiB（A 72 + B 16） | 72 KiB（A 72 + B 0） |
| 重连排空后游标 | 11/11，零缺口，B=98 KiB 全量 | 5/11，**b2 缺口停住**，B=28 KiB | 5/11 缺口，B=12 KiB |
| 回滚+A 故障后恢复失败 | **0/5** | 3/5（S1 缺 b2；S3 缺 c1,d0 等） | 4/5（连 S0 都缺 a0,a1） |
| 120 组随机扫描：恢复失败总数 | **0** | 233 | 585 |
| 120 组随机扫描：游标缺口试验 | 0/120 | 45/120 | 74/120 |
| 120 组随机扫描：平均终态占用 | 153.9 KiB | 131.8 KiB | 112.3 KiB |

**权衡结论**：`wait-all-ack` 在规范场景终态多占约 80 KiB 物理空间（其中 70 KiB 是
游标健康推进后副本补齐的新快照块——这正是备份的意义），换得策略撤销与主节点故障下
的零恢复失败；`mrs` 在 GC 点只省 10 KiB（一个块），却因删除游标在途的过期块制造
复制缺口，使有序游标连带卡住，在“保留策略回滚 + A 故障”的复合事件中造成不可恢复的
数据丢失。建议把回收门槛取为**目录保留水位与最慢副本游标水位的较小值**；若采用 MRS，
必须把在途块与策略回滚窗口纳入最小可恢复集合，并显式处理复制缺口。

## 代码布局

```
backup_repo/
  model.py        # Block/Node（内容寻址+成本）、Catalog/Snapshot/StreamEntry、RetentionPolicy/Evaluator
  replication.py  # Link(up/down/slow)、ReplicaCursor（点式游标+acked）、ReplicationEngine（泵取/缺口）
  reclaim.py       # ReclaimContext/Plan、WaitAllAck、MinimumRecoverableSet、CatalogNaive、apply_plan
  recovery.py     # RecoveryJob（恢复游标/分步/Deadline/续跑）、RecoveryEngine（三种模式+哈希校验）
  scenario.py     # World 装配 + 确定性规范场景 run_canonical(strategy)
  sweep.py        # 带种子随机试验生成/执行/聚合
  compare.py      # CLI：demo / compare，生成 results/COMPARISON.md + comparison.json
  util.py         # 字节格式化与耗时成本模型
tests/            # 30 个 unittest（可被 pytest 直接收集）
scripts/run_checks.sh
results/          # 生成的报告与原始 JSON
```

所有随机行为使用固定种子（`random.Random(1000+i)`），场景与测试完全确定性，
不依赖网络、外部服务或第三方包。
