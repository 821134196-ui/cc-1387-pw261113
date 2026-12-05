#!/usr/bin/env bash
# 运行全部单元测试并重新生成对比报告。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

TRIALS="${TRIALS:-120}"

echo "==> 编译检查"
python3 -m compileall -q backup_repo tests

echo "==> 单元测试 (python -m unittest discover -s tests)"
python3 -m unittest discover -s tests -v

echo "==> 对比实验 (TRIALS=${TRIALS})"
python3 -m backup_repo.compare --trials "${TRIALS}"

echo "==> 完成：报告见 results/COMPARISON.md，原始数据见 results/comparison.json"
