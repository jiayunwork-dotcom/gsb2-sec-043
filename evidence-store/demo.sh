#!/usr/bin/env bash
# 演示：两案共用原件 → 留置保护 → 快照独立可读 → 释放后清理回收 → 崩溃自愈
# 全部数据在临时目录中生成，内容是无敏感样例字节，脚本退出时自动清理。
set -euo pipefail
cd "$(dirname "$0")"

PY="${PYTHON:-python3}"
ROOT="$(mktemp -d)"
trap 'rm -rf "$ROOT"' EXIT
STORE="$ROOT/store"
WORK="$ROOT/work"
mkdir -p "$WORK"

E() { "$PY" evidence_store.py "$@" --store "$STORE"; }

blobs() { ls -1 "$STORE/blobs" 2>/dev/null | grep -v '^\.tmp-' || true; }
show_blobs() { local b; b="$(blobs)"; if [ -n "$b" ]; then echo "$b"; else echo "(空)"; fi; }
banner() { printf '\n\033[1m=== %s ===\033[0m\n' "$1"; }

NOW="$(date +%s)"
PAST=$((NOW - 60))

banner "0. 初始化证据库（$STORE）"
E init

banner "1. 同一文件入两份案卷：SHA-256 相同 → 全库只存一份原件"
printf 'public-sample-v1\n' > "$WORK/report.txt"
E ingest --case caseA --file "$WORK/report.txt" --expires-at "$PAST"
E ingest --case caseB --file "$WORK/report.txt" --expires-at "$PAST"
echo "--- blobs/ 内容（注意只有 1 份原件）:"; show_blobs

banner "2. caseA 加留置后清理：caseB 的到期条目被移除，caseA 受留置保护"
E hold-add --case caseA --note "等待复核"
E cleanup --cutoff "$NOW"
echo "--- caseA 条目:"; E list --case caseA
echo "--- blobs/ 内容（caseA 仍在引用，原件保留）:"; show_blobs

banner "3. 对 caseA 开始导出，拿到快照编号（固定当前清单与原件）"
E export --case caseA

banner "4. 解除留置并再次清理：caseA/1 被移除，但原件因快照引用而保留"
E hold-release --case caseA --hold 1
E cleanup --cutoff "$NOW"
echo "--- caseA 条目（已查不到）:"; E list --case caseA
echo "--- blobs/ 内容（快照钉住，仍在）:"; show_blobs

banner "5. 只剩快照引用，仍可按编号读出原件字节（每条命令都是新进程 = 重开库）"
E snapshot-list --snapshot 1
printf '快照读出的字节: '; E snapshot-cat --snapshot 1 --evidence 1

banner "6. 释放快照（重复释放无额外效果），再清理：原件被回收"
E snapshot-release --snapshot 1
E snapshot-release --snapshot 1
E snapshot-list --snapshot 1 2>/dev/null || echo "（已释放，读不到 ✓）"
E cleanup --cutoff "$NOW"
echo "--- blobs/ 内容:"; show_blobs

banner "7. 崩溃自愈：模拟清理做到一半进程退出"
printf 'crash-test\n' > "$WORK/c.txt"
E ingest --case caseC --file "$WORK/c.txt" --expires-at "$PAST"
set +e
EVSTORE_CRASH_AFTER_ENTRIES=1 E cleanup --cutoff "$NOW"
code=$?
set -e
echo "清理进程退出码: $code（模拟中途崩溃）"
echo "--- 重开库：caseC 条目（删条目已提交，查不到）:"; E list --case caseC
echo "--- blobs/ 内容（回收未执行，原件残留）:"; show_blobs

banner "8. 再执行清理：回收无引用的原件"
E cleanup --cutoff "$NOW"
echo "--- blobs/ 内容:"; show_blobs

banner "演示结束"
