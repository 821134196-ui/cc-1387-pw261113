"""对比实验入口：运行规范场景 + 随机扫描，产出 JSON 与 Markdown 报告。

用法：

    python -m backup_repo.compare              # 跑全部对比，写 results/
    python -m backup_repo.compare demo         # 打印 wait-all-ack 场景事件流
    python -m backup_repo.compare demo mrs     # 打印指定策略事件流
    python -m backup_repo.compare --trials 60 # 调整随机扫描组数
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

from .scenario import CanonicalOutcome, all_canonical, run_canonical
from .sweep import aggregate, run_sweep
from .util import human_bytes

RESULTS_DIR = Path(
    os.environ.get(
        "BACKUP_REPO_RESULTS",
        str(Path(__file__).resolve().parent.parent / "results"),
    )
)
STRATEGY_LABELS = {
    "wait-all-ack": "等所有副本确认 (wait-all-ack)",
    "mrs": "最小可恢复集合 (mrs)",
    "naive-catalog": "仅目录 prune (naive-catalog)",
}
STRATEGY_ORDER = ["wait-all-ack", "mrs", "naive-catalog"]


def canonical_payload(outcomes: dict[str, CanonicalOutcome]) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    for name, out in outcomes.items():
        payload[name] = {
            "label": STRATEGY_LABELS[name],
            "metrics": out.metrics(),
            "space_samples": [s.as_dict() for s in out.samples],
            "checks": [c.as_dict() for c in out.checks],
            "gaps": out.gaps,
            "freed": out.freed,
            "events": out.events,
        }
    return payload


def build_comparison(n_trials: int = 120) -> dict[str, Any]:
    outcomes = all_canonical()
    sweep = run_sweep(n_trials=n_trials, strategies=tuple(STRATEGY_ORDER))
    sweep_agg = {s: aggregate(res) for s, res in sweep.items()}
    return {
        "n_trials": n_trials,
        "canonical": canonical_payload(outcomes),
        "sweep_aggregate": sweep_agg,
        "sweep_trials": {
            s: [r.as_dict() for r in results] for s, results in sweep.items()
        },
    }


# ---------------------------------------------------------------------------
# Markdown 渲染
# ---------------------------------------------------------------------------

def _fmt_status(ok: bool, status: str) -> str:
    if ok:
        return f"✅ {status}"
    return f"❌ {status}"


def render_markdown(payload: dict[str, Any]) -> str:
    canon = payload["canonical"]
    sweep_agg = payload["sweep_aggregate"]
    lines: list[str] = []
    w = lines.append

    w("# 两节点备份仓库：回收门槛 × 复制游标 × 快照目录 对比报告\n")
    w(f"随机压力扫描组数：**{payload['n_trials']}**（每个种子对三种策略跑同一脚本）。\n")

    # ---- 1. 结论速览 -----------------------------------------------------
    w("## 1. 结论速览\n")
    w("| 维度 | 等所有副本确认 `wait-all-ack` | 最小可恢复集合 `mrs` | 仅目录 prune `naive-catalog` |")
    w("|---|---|---|---|")
    m_w = canon["wait-all-ack"]["metrics"]
    m_m = canon["mrs"]["metrics"]
    m_n = canon["naive-catalog"]["metrics"]
    w(
        f"| 规范场景：缩短保留后 A 立即释放 | "
        f"{human_bytes(sum(m_w['freed_bytes'].values()))} | "
        f"{human_bytes(sum(m_m['freed_bytes'].values()))} | "
        f"{human_bytes(sum(m_n['freed_bytes'].values()))}（含副本 B） |"
    )
    w(
        f"| 规范场景：策略回滚+A故障后恢复失败数 | "
        f"**{m_w['post_change_failures']}/{m_w['post_change_checks']}** | "
        f"**{m_m['post_change_failures']}/{m_m['post_change_checks']}** | "
        f"{m_n['post_change_failures']}/{m_n['post_change_checks']} |"
    )
    w(
        f"| 规范场景：游标缺口数 | {m_w['cursor_gaps']} | {m_m['cursor_gaps']} | {m_n['cursor_gaps']} |"
    )
    w(
        f"| 规范场景：终态集群物理占用 | "
        f"{m_w['final_space']['total_human']}（A {m_w['final_space']['A_KiB']} KiB + B {m_w['final_space']['B_KiB']} KiB） | "
        f"{m_m['final_space']['total_human']}（A {m_m['final_space']['A_KiB']} KiB + B {m_m['final_space']['B_KiB']} KiB） | "
        f"{m_n['final_space']['total_human']}（A {m_n['final_space']['A_KiB']} KiB + B {m_n['final_space']['B_KiB']} KiB） |"
    )
    sa_w, sa_m, sa_n = sweep_agg["wait-all-ack"], sweep_agg["mrs"], sweep_agg["naive-catalog"]
    w(
        f"| 随机扫描：平均终态集群占用 | {sa_w['mean_space_final_KiB']} KiB | "
        f"{sa_m['mean_space_final_KiB']} KiB | {sa_n['mean_space_final_KiB']} KiB |"
    )
    w(
        f"| 随机扫描：恢复失败总数（集群+副本） | **{sa_w['total_recovery_failures']}** | "
        f"{sa_m['total_recovery_failures']} | {sa_n['total_recovery_failures']} |"
    )
    w(
        f"| 随机扫描：出现游标缺口的试验数 | {sa_w['trials_with_cursor_gap']}/{sa_w['trials']} | "
        f"{sa_m['trials_with_cursor_gap']}/{sa_m['trials']} | {sa_n['trials_with_cursor_gap']}/{sa_n['trials']} |"
    )
    w("")
    w("> 解读：`wait-all-ack` 用更多暂存空间与更慢的回收速度，换来回滚/节点故障下的"
      "可恢复性；`mrs` 按当前保留集最小化占用，但把“保留策略可能撤销、断线副本游标"
      "可能停在过期块上、主节点可能故障”这些风险排除在模型外，一旦发生就出现永久缺口。\n")

    # ---- 2. 机制串联 -----------------------------------------------------
    w("## 2. 三个机制如何串起来\n")
    w("```")
    w("快照目录 Catalog ──保留评估(horizon/pin)──▶ 受保护块集 K_ret")
    w("        │                                      │")
    w("        └──有序复制流(快照seq × 块index)──▶ ReplicaCursor(next_entry, acked)")
    w("                                               │")
    w("回收门槛 ReclaimPlanner ◀── ReclaimContext(目录, 保留决策, 节点持有, 游标)")
    w("        │")
    w("        ├─ wait-all-ack: 垃圾块 b 可从 A 删除 ⇔ 所有副本 b∈acked 且持有")
    w("        ├─ mrs:         删除 K_ret 之外的全部 A 块（仅做并集可恢复校验）")
    w("        └─ naive:       所有节点删除 K_ret 之外的全部块（不看游标）")
    w("```")
    w("关键因果：复制流是**点式有序**的，游标停在某个块上时该快照就是“部分块复制”；"
      "若门槛在游标越过该块之前把它从源节点回收，重连泵取会产生 `gap` 并让有序游标"
      "停住，连带后面（可能属于仍保留快照的）块也无法送达。\n")

    # ---- 3. 规范场景时间线 ----------------------------------------------
    w("## 3. 规范场景脚本（确定性）\n")
    w("| t(tick) | 事件 |")
    w("|---|---|")
    timeline = [
        ("0", "提交 S0=[a0,a1]；泵取 2 表项，B 完整确认 S0"),
        ("5", "提交 S1=[a1,b0,b1,b2]（a1 去重，b1 与 S2 共享）"),
        ("6–8", "B 仅再确认 a1(去重)、b0；游标停在 e4=b1 之前"),
        ("8", "A↔B 链路中断（断线副本）"),
        ("10", "断线期间提交 S2=[b1,c0,c1]"),
        ("12", "断线期间提交 S3=[c1,d0]"),
        ("40", "保留期由 ~∞ 缩短为 31 tick：S0/S1 过期，S2/S3 保留；执行回收门槛"),
        ("40", "T1：链路仍断，做节点级恢复检查（部分复制状态）"),
        ("42", "链路以慢速恢复（6t 固定延迟 + 1 KiB/tick），继续泵取游标"),
        ("50", "**撤销缩短**（保留策略回滚）：S0/S1 重新成为恢复目标；T3 集群恢复"),
        ("60", "**主节点 A 故障**：只能从慢副本 B 恢复；T4 灾难恢复 + 慢恢复计时"),
    ]
    for t, msg in timeline:
        w(f"| {t} | {msg} |")
    w("")
    w("块尺寸（KiB）：a0=4, a1=4, b0=8, b1=12, b2=10, c0=16, c1=20, d0=24；"
      "目录中唯一逻辑块合计 98 KiB。\n")

    # ---- 4. 空间采样 -----------------------------------------------------
    w("## 4. 空间与游标随阶段变化\n")
    phases = ["pre-gc", "post-gc", "t1-checks", "post-reconnect-pump", "rollback-checks", "final"]
    phase_title = {
        "pre-gc": "GC 前",
        "post-gc": "GC 后(t=40)",
        "t1-checks": "T1 后",
        "post-reconnect-pump": "重连泵取后(t=42)",
        "rollback-checks": "回滚检查后(t=50)",
        "final": "A 故障后(t=60)",
    }
    w("| 阶段 | 策略 | A 占用 KiB | B 占用 KiB | 集群物理 KiB | 游标 next/len | B 已确认块数 | 链路 |")
    w("|---|---|---:|---:|---:|---:|---:|---|")
    for phase in phases:
        for sname in STRATEGY_ORDER:
            sample = next((s for s in canon[sname]["space_samples"] if s["phase"] == phase), None)
            if sample is None:
                continue
            w(
                f"| {phase_title[phase]} | {sname} | {sample['A_KiB']} | {sample['B_KiB']} | "
                f"{sample['total_KiB']} | {sample['cursor_next_entry']}/{sample['stream_len']} | "
                f"{sample['cursor_acked']} | {sample['link_state']} |"
            )
    w("")

    # ---- 5. 恢复检查矩阵 -------------------------------------------------
    w("## 5. 恢复检查矩阵（规范场景）\n")
    check_labels = [c["label"] for c in canon["wait-all-ack"]["checks"]]
    w("| 检查 | 模式 | " + " | ".join(STRATEGY_ORDER) + " |")
    w("|---|---|" + "---|" * len(STRATEGY_ORDER))
    for i, label in enumerate(check_labels):
        mode = canon["wait-all-ack"]["checks"][i]["mode"]
        cells = []
        for sname in STRATEGY_ORDER:
            c = canon[sname]["checks"][i]
            miss = f"，缺 {','.join(c['missing_names'])}" if c["missing"] else ""
            cells.append(f"{_fmt_status(c['ok'], c['status'])}{miss}")
        w(f"| {label} | {mode} | " + " | ".join(cells) + " |")
    w("")

    # ---- 6. 慢恢复计时 ---------------------------------------------------
    w("## 6. 慢恢复耗时（仿真 tick）\n")
    w("| 检查 | 策略 | 耗时 tick | 取块来源 |")
    w("|---|---|---:|---|")
    for i, label in enumerate(check_labels):
        for sname in STRATEGY_ORDER:
            c = canon[sname]["checks"][i]
            if not c["ok"]:
                continue
            sources = ",".join(sorted({r["source"] for r in c["records"] if r["ok"]}))
            w(f"| {label} | {sname} | {c['duration_ticks']} | {sources} |")
    w("")
    w("单元测试 `tests/test_slow_recovery.py` 另以 B 盘 20t/块 的配置验证："
      "从慢副本恢复显著慢于从 A 恢复，且作业可按块分步、带游标续跑、逐块哈希校验。\n")

    # ---- 7. 随机扫描 -----------------------------------------------------
    w("## 7. 随机压力扫描汇总（每策略 %d 个同脚本试验）\n" % payload["n_trials"])
    w("| 指标 | wait-all-ack | mrs | naive-catalog |")
    w("|---|---:|---:|---:|")
    metric_rows = [
        ("平均 GC 后集群占用 (KiB)", "mean_space_at_gc_KiB"),
        ("平均终态集群占用 (KiB)", "mean_space_final_KiB"),
        ("平均 A 终态占用 (KiB)", "mean_A_final_KiB"),
        ("平均 B 终态占用 (KiB)", "mean_B_final_KiB"),
        ("集群恢复失败总数", "total_cluster_failures"),
        ("副本恢复失败总数（A 故障后）", "total_replica_failures"),
        ("恢复失败总数", "total_recovery_failures"),
        ("出现任一失败的试验数", "trials_with_any_failure"),
        ("缺失块总量 (KiB)", "total_missing_KiB"),
        ("出现游标缺口的试验数", "trials_with_cursor_gap"),
        ("游标缺口总数", "total_cursor_gaps"),
        ("观测到的最长恢复耗时 (tick)", "max_restore_ticks_observed"),
    ]
    for label, key in metric_rows:
        w(f"| {label} | {sa_w[key]} | {sa_m[key]} | {sa_n[key]} |")
    w("")

    # ---- 8. 对比与建议 --------------------------------------------------
    w("## 8. 空间与恢复风险对比\n")
    w("### 8.1 `wait-all-ack`（等所有副本确认）")
    w("- **空间**：回收水位被最慢副本的确认游标拖住。断线/慢复制期间，未确认的过期块"
      "继续占用 A；已确认块从 A 回收但副本保留，集群物理占用短期偏高。规范场景 GC 点"
      f"共释放 {human_bytes(sum(m_w['freed_bytes'].values()))}（A 上 "
      f"{m_w['freed_bytes'].get('A', 0)} B）。")
    w("- **恢复风险**：最低。回滚后 S1 可由 A/B 并集装配（A 持 b1,b2，B 持 a1,b0,b1…）；"
      "A 故障后 B 已完整追上，S0–S3 全部可从 B 恢复；游标零缺口。代价是慢副本追不上时"
      "空间持续增长、回收滞后。")
    w("")
    w("### 8.2 `mrs`（保留最小可恢复集合）")
    w("- **空间**：GC 点只保留当前保留快照的块并集，A 上把目录垃圾（含游标尚未送达的 "
      "b2）全部回收；规范场景 GC 点比 wait-all 多释放 10 KiB（b2），随机扫描平均占用"
      f" {sa_m['mean_space_at_gc_KiB']} KiB vs {sa_w['mean_space_at_gc_KiB']} KiB。")
    w("- **恢复风险**：显著更高，且风险在策略变化/故障时才兑现：")
    w("  1. 保留缩短被**撤销**后，旧快照 S1 需要 b2，而 b2 已从 A 删除、B 从未收到 → 永久缺失；")
    w("  2. 重连泵取在游标 e5(b2) 处产生 gap，有序游标停住，S2/S3 的 c0/c1/d0 也未能复制到 B；")
    w("  3. A 故障后只能从 B 恢复：S3 缺 c1,d0、S1 缺 b2，仅最旧的 S0 完整——"
      "等于把复制滞后+回收越界叠加成数据丢失。随机扫描中 mrs 共出现 "
      f"{sa_m['total_recovery_failures']} 次恢复失败、{sa_m['trials_with_cursor_gap']} 个试验游标缺口。")
    w("")
    w("### 8.3 工程建议")
    w("1. **回收门槛取目录水位与副本游标水位的较小值**：即 wait-all-ack 的实质——"
      "“块被所有副本确认”是回收的必要条件，而不是可选项；保留策略缩短只改变目录水位，"
      "不能越过游标水位。")
    w("2. 若要采用 MRS 省空间，必须把“最小可恢复集合”的定义从**当前保留集**扩展为"
      "**保留集 ∪ 任意副本游标在途块 ∪ 策略可能回滚窗口内的快照**（带宽限期/双保留期），"
      "并对有序复制流的缺口做显式处理（跳过缺口或阻断后续游标）。")
    w("3. 恢复链路要内置逐块游标与哈希校验、限速/ Deadline 与续跑；慢副本恢复的 RTO "
      "应纳入容量与演练（见 T4 与慢恢复测试）。")
    w("4. 保留策略变更（缩短/撤销/pin）应进入审计日志并触发一次门槛重算；"
      "测试应覆盖“缩短→GC→回滚→恢复”的完整时序，而不是只测静态 GC。\n")
    w("---")
    w("*本报告由 `python -m backup_repo.compare` 自动生成；原始数据见 `results/comparison.json`。*")
    return "\n".join(lines) + "\n"


def write_outputs(n_trials: int) -> tuple[Path, Path]:
    payload = build_comparison(n_trials=n_trials)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    json_path = RESULTS_DIR / "comparison.json"
    md_path = RESULTS_DIR / "COMPARISON.md"
    json_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    md_path.write_text(render_markdown(payload), encoding="utf-8")
    return md_path, json_path


def print_demo(strategy: str) -> None:
    out = run_canonical(strategy)
    print(f"=== 规范场景事件流（策略 {strategy}）===\n")
    for ev in out.events:
        print(f"[t={ev['at']:>3} | {ev['phase']:<11}] {ev['message']}")
    print("\n=== 空间采样 ===")
    for s in out.samples:
        print(
            f"  {s.phase:<24} t={s.at:>3} A={human_bytes(s.A_bytes):>9} "
            f"B={human_bytes(s.B_bytes):>9} cursor={s.cursor_next_entry}/{s.stream_len} "
            f"acked={s.cursor_acked} link={s.link_state}"
        )
    print("\n=== 恢复检查 ===")
    for c in out.checks:
        miss = f" missing={c.missing_names}" if c.missing else ""
        print(f"  {c.label:<26} {c.sid}@{c.mode:<8} -> {c.status:<9} "
              f"{c.duration_ticks}t{miss}")
    print(f"\n指标: {json.dumps(out.metrics(), ensure_ascii=False, indent=2)}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="两节点备份仓库对比实验")
    parser.add_argument("command", nargs="?", default="compare", choices=["compare", "demo"])
    parser.add_argument("strategy", nargs="?", default="wait-all-ack",
                        choices=list(STRATEGY_ORDER))
    parser.add_argument("--trials", type=int, default=120)
    args = parser.parse_args(argv)

    if args.command == "demo":
        print_demo(args.strategy)
        return 0

    md_path, json_path = write_outputs(args.trials)
    payload = json.loads(json_path.read_text(encoding="utf-8"))
    print(f"已生成 {md_path}")
    print(f"已生成 {json_path}")
    print("\n关键结果（规范场景，回滚+A故障后恢复失败数）:")
    for name in STRATEGY_ORDER:
        m = payload["canonical"][name]["metrics"]
        print(f"  {name:<15} failures={m['post_change_failures']}/{m['post_change_checks']} "
              f"gaps={m['cursor_gaps']} final={m['final_space']['total_human']}")
    print("\n随机扫描汇总:")
    for name in STRATEGY_ORDER:
        a = payload["sweep_aggregate"][name]
        print(f"  {name:<15} failures={a['total_recovery_failures']:>4} "
              f"gap_trials={a['trials_with_cursor_gap']:>3}/{a['trials']} "
              f"mean_final={a['mean_space_final_KiB']:>8} KiB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
