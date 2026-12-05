"""通用格式化与成本模型工具。"""
from __future__ import annotations

KiB = 1024
MiB = 1024 * 1024


def human_bytes(n: int) -> str:
    """把字节数格式化为可读字符串（仿真中的空间指标）。"""
    if n < KiB:
        return f"{n} B"
    if n < MiB:
        return f"{n / KiB:.1f} KiB"
    return f"{n / MiB:.2f} MiB"


def cost_ticks(latency: int, size: int, bandwidth: int) -> int:
    """一次块访问/传输的仿真耗时（tick）。

    latency 是固定延迟；bandwidth 是每 tick 可处理的字节数。
    size 为 0（去重命中、无需传数据）时只计固定延迟。
    """
    if size <= 0:
        return max(0, latency)
    data_ticks = max(1, (size + bandwidth - 1) // bandwidth)
    return latency + data_ticks


def kib(n: int) -> float:
    return round(n / KiB, 2)
