#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
evidence_store.py — 本机证据库（多个终端进程共享同一个证据库目录）

存储布局（证据库目录）：
    store.db          SQLite 元数据：案卷、证据条目、留置、快照、原件索引
    blobs/<sha256>    原件字节；SHA-256 相同的文件全库只存一份

语义：
  * 入库时在指定案卷内分配单调递增、不复用的证据编号，并记录到期时刻
    （UTC Unix 整数秒；缺省长期保留）；
  * 案卷可有多项留置，逐项解除；清理只移除“到期时刻 <= 截止时刻 且 所属
    案卷没有任何有效留置”的条目，移除后在案卷里查不到；
  * 导出时把案卷当前清单复制进快照并钉住原件，之后入库/改留置/清理都不
    影响按快照编号读出的内容；显式释放后不可再读，重复释放无额外效果；
  * 原件按引用回收：没有任何案卷条目、也没有任何未释放快照引用时，清理
    将其删除，回执列出移除的条目和回收的原件摘要。

并发与崩溃安全：
  * 所有变更都在 SQLite BEGIN IMMEDIATE 事务中完成，写者互斥，提交顺序
    即串行顺序，因此并发操作总能按实际先后排出一个串行顺序；
  * 原件先写临时文件（.tmp-*）再 os.replace 原子更名；
  * 清理分“删条目 / 回收原件”两个阶段、各自独立提交；进程中途退出后
    重开库，已提交的操作仍然有效，现存条目和未释放快照仍能读到原件，
    重跑清理会回收无引用的原件（含崩溃遗留的孤儿文件和临时文件）。

环境变量：
  * EVSTORE_STORE                 默认证据库目录（被 --store 覆盖）
  * EVSTORE_CRASH_AFTER_ENTRIES   测试钩子：清理在“删条目”提交后立刻
                                  以退出码 3 模拟进程崩溃
"""

import argparse
import contextlib
import hashlib
import json
import os
import sqlite3
import sys
import tempfile
import time

CHUNK = 1 << 20          # 1 MiB 读写块
TMP_PREFIX = ".tmp-"     # 原件临时文件前缀

SCHEMA = """
CREATE TABLE IF NOT EXISTS casefiles(
  case_id          TEXT PRIMARY KEY,
  next_evidence_no INTEGER NOT NULL DEFAULT 1,
  next_hold_id     INTEGER NOT NULL DEFAULT 1,
  created_at       INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS entries(
  case_id      TEXT NOT NULL,
  evidence_no  INTEGER NOT NULL,
  digest       TEXT NOT NULL,
  orig_name    TEXT NOT NULL,
  size         INTEGER NOT NULL,
  ingested_at  INTEGER NOT NULL,
  expires_at   INTEGER,                 -- NULL = 长期保留
  PRIMARY KEY(case_id, evidence_no)
);
CREATE TABLE IF NOT EXISTS holds(
  case_id    TEXT NOT NULL,
  hold_id    INTEGER NOT NULL,
  note       TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY(case_id, hold_id)
);
CREATE TABLE IF NOT EXISTS snapshots(
  snapshot_id INTEGER PRIMARY KEY,
  case_id     TEXT NOT NULL,
  created_at  INTEGER NOT NULL,
  released    INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS snapshot_entries(
  snapshot_id INTEGER NOT NULL,
  evidence_no INTEGER NOT NULL,
  digest      TEXT NOT NULL,
  orig_name   TEXT NOT NULL,
  size        INTEGER NOT NULL,
  ingested_at INTEGER NOT NULL,
  expires_at  INTEGER,
  PRIMARY KEY(snapshot_id, evidence_no)
);
CREATE TABLE IF NOT EXISTS blobs(
  digest    TEXT PRIMARY KEY,
  size      INTEGER NOT NULL,
  stored_at INTEGER NOT NULL
);
"""

ENTRY_COLS = "case_id, evidence_no, digest, orig_name, size, ingested_at, expires_at"


# ---------------------------------------------------------------- 基础工具

def die(msg, code=1):
    print(f"错误: {msg}", file=sys.stderr)
    sys.exit(code)


def now():
    return int(time.time())


def emit(obj):
    json.dump(obj, sys.stdout, ensure_ascii=False, indent=2)
    sys.stdout.write("\n")


def rowdict(row):
    return {k: row[k] for k in row.keys()}


def safe_unlink(path):
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass


def fsync_dir(path):
    try:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def store_paths(store):
    return os.path.join(store, "store.db"), os.path.join(store, "blobs")


def connect(store):
    db_file, _ = store_paths(store)
    if not os.path.isfile(db_file):
        die(f"证据库不存在: {store}（请先运行 init）")
    conn = sqlite3.connect(db_file, timeout=30.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    # 回滚日志 + 文件锁即可串行化多进程读写，对各种文件系统最稳；
    # busy_timeout 让并发进程排队等待而不是直接报错。
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA journal_mode=DELETE")
    return conn


@contextlib.contextmanager
def txn(conn):
    """写事务：BEGIN IMMEDIATE 立刻拿写锁，事务间互斥 → 可串行化。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except BaseException:
        conn.rollback()
        raise
    else:
        conn.commit()


def hash_file(path):
    h = hashlib.sha256()
    size = 0
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(CHUNK), b""):
            h.update(chunk)
            size += len(chunk)
    return h.hexdigest(), size


def write_blob_tmp(blobs_dir, src):
    """把源文件写进 blobs 目录下的临时文件，同时算摘要。返回 (digest, size, tmp)。"""
    h = hashlib.sha256()
    size = 0
    fd, tmp = tempfile.mkstemp(dir=blobs_dir, prefix=TMP_PREFIX)
    try:
        with os.fdopen(fd, "wb") as w, open(src, "rb") as r:
            for chunk in iter(lambda: r.read(CHUNK), b""):
                h.update(chunk)
                w.write(chunk)
                size += len(chunk)
            w.flush()
            os.fsync(w.fileno())
    except BaseException:
        safe_unlink(tmp)
        raise
    return h.hexdigest(), size, tmp


def ensure_case(conn, case_id):
    if conn.execute("SELECT 1 FROM casefiles WHERE case_id=?",
                    (case_id,)).fetchone() is None:
        conn.execute("INSERT INTO casefiles(case_id, created_at) VALUES(?,?)",
                     (case_id, now()))


def require_case(conn, case_id):
    if conn.execute("SELECT 1 FROM casefiles WHERE case_id=?",
                    (case_id,)).fetchone() is None:
        die(f"案卷不存在: {case_id}")


def require_snapshot(conn, snapshot_id):
    row = conn.execute("SELECT * FROM snapshots WHERE snapshot_id=?",
                       (snapshot_id,)).fetchone()
    if row is None:
        die(f"快照 {snapshot_id} 不存在")
    if row["released"]:
        die(f"快照 {snapshot_id} 已释放，不可读取")
    return row


def write_blob_to_stdout(blobs_dir, digest):
    path = os.path.join(blobs_dir, digest)
    if not os.path.isfile(path):
        die(f"原件缺失: {digest}")
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(CHUNK), b""):
            sys.stdout.buffer.write(chunk)
    sys.stdout.buffer.flush()


# ---------------------------------------------------------------- 命令实现

def cmd_init(args):
    store = args.store
    os.makedirs(store, exist_ok=True)
    db_file, blobs_dir = store_paths(store)
    os.makedirs(blobs_dir, exist_ok=True)
    created = not os.path.exists(db_file)
    conn = sqlite3.connect(db_file, timeout=30.0, isolation_level=None)
    try:
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.executescript(SCHEMA)
    finally:
        conn.close()
    emit({"store": os.path.abspath(store), "initialized": True, "created": created})


def cmd_ingest(args):
    if not os.path.isfile(args.file):
        die(f"源文件不存在: {args.file}")
    digest, size = hash_file(args.file)          # 事务外先算摘要（只读）
    _, blobs_dir = store_paths(args.store)
    conn = connect(args.store)
    try:
        with txn(conn):
            ensure_case(conn, args.case)
            final = os.path.join(blobs_dir, digest)
            if not os.path.exists(final):
                # 在写锁保护下写临时文件并复算摘要，防止源文件中途被改
                d2, size2, tmp = write_blob_tmp(blobs_dir, args.file)
                if d2 != digest:
                    safe_unlink(tmp)
                    raise RuntimeError("源文件在入库过程中被修改，请重试")
                os.replace(tmp, final)
                fsync_dir(blobs_dir)
                size = size2
            conn.execute(
                "INSERT OR IGNORE INTO blobs(digest, size, stored_at) VALUES(?,?,?)",
                (digest, size, now()))
            no = conn.execute(
                "SELECT next_evidence_no FROM casefiles WHERE case_id=?",
                (args.case,)).fetchone()["next_evidence_no"]
            conn.execute("UPDATE casefiles SET next_evidence_no=? WHERE case_id=?",
                         (no + 1, args.case))
            name = args.name or os.path.basename(args.file)
            ts = now()
            conn.execute(
                "INSERT INTO entries(case_id, evidence_no, digest, orig_name,"
                "                  size, ingested_at, expires_at)"
                " VALUES(?,?,?,?,?,?,?)",
                (args.case, no, digest, name, size, ts, args.expires_at))
        emit({"case_id": args.case, "evidence_no": no, "digest": digest,
              "orig_name": name, "size": size, "ingested_at": ts,
              "expires_at": args.expires_at})
    finally:
        conn.close()


def cmd_list(args):
    conn = connect(args.store)
    try:
        require_case(conn, args.case)
        rows = conn.execute(
            f"SELECT {ENTRY_COLS} FROM entries WHERE case_id=?"
            " ORDER BY evidence_no", (args.case,)).fetchall()
        emit({"case_id": args.case, "entries": [rowdict(r) for r in rows]})
    finally:
        conn.close()


def cmd_cat(args):
    conn = connect(args.store)
    try:
        row = conn.execute(
            "SELECT digest FROM entries WHERE case_id=? AND evidence_no=?",
            (args.case, args.evidence)).fetchone()
        if row is None:
            die(f"案卷 {args.case} 中查不到证据编号 {args.evidence}")
        _, blobs_dir = store_paths(args.store)
        write_blob_to_stdout(blobs_dir, row["digest"])
    finally:
        conn.close()


def cmd_cases(args):
    conn = connect(args.store)
    try:
        rows = conn.execute(
            "SELECT c.case_id, c.created_at, c.next_evidence_no,"
            " (SELECT COUNT(*) FROM entries e WHERE e.case_id=c.case_id) AS entries,"
            " (SELECT COUNT(*) FROM holds   h WHERE h.case_id=c.case_id) AS holds"
            " FROM casefiles c ORDER BY c.case_id").fetchall()
        emit({"cases": [rowdict(r) for r in rows]})
    finally:
        conn.close()


def cmd_hold_add(args):
    conn = connect(args.store)
    try:
        with txn(conn):
            ensure_case(conn, args.case)
            hid = conn.execute(
                "SELECT next_hold_id FROM casefiles WHERE case_id=?",
                (args.case,)).fetchone()["next_hold_id"]
            conn.execute("UPDATE casefiles SET next_hold_id=? WHERE case_id=?",
                         (hid + 1, args.case))
            conn.execute(
                "INSERT INTO holds(case_id, hold_id, note, created_at)"
                " VALUES(?,?,?,?)", (args.case, hid, args.note, now()))
        emit({"case_id": args.case, "hold_id": hid, "note": args.note})
    finally:
        conn.close()


def cmd_hold_release(args):
    conn = connect(args.store)
    try:
        with txn(conn):
            cur = conn.execute("DELETE FROM holds WHERE case_id=? AND hold_id=?",
                               (args.case, args.hold))
            if cur.rowcount == 0:
                die(f"案卷 {args.case} 中不存在留置 {args.hold}")
        emit({"case_id": args.case, "hold_id": args.hold, "released": True})
    finally:
        conn.close()


def cmd_hold_list(args):
    conn = connect(args.store)
    try:
        require_case(conn, args.case)
        rows = conn.execute(
            "SELECT case_id, hold_id, note, created_at FROM holds"
            " WHERE case_id=? ORDER BY hold_id", (args.case,)).fetchall()
        emit({"case_id": args.case, "holds": [rowdict(r) for r in rows]})
    finally:
        conn.close()


def cmd_export(args):
    conn = connect(args.store)
    try:
        with txn(conn):
            require_case(conn, args.case)
            cur = conn.execute(
                "INSERT INTO snapshots(case_id, created_at, released)"
                " VALUES(?,?,0)", (args.case, now()))
            sid = cur.lastrowid
            # 冻结当前清单：复制条目元数据；原件字节靠引用计数钉住
            conn.execute(
                "INSERT INTO snapshot_entries(snapshot_id, evidence_no, digest,"
                "  orig_name, size, ingested_at, expires_at)"
                " SELECT ?, evidence_no, digest, orig_name, size, ingested_at,"
                "        expires_at FROM entries WHERE case_id=?",
                (sid, args.case))
            n = conn.execute(
                "SELECT COUNT(*) AS c FROM snapshot_entries WHERE snapshot_id=?",
                (sid,)).fetchone()["c"]
        emit({"snapshot_id": sid, "case_id": args.case, "entries": n})
    finally:
        conn.close()


def cmd_snapshot_list(args):
    conn = connect(args.store)
    try:
        snap = require_snapshot(conn, args.snapshot)
        rows = conn.execute(
            "SELECT evidence_no, digest, orig_name, size, ingested_at, expires_at"
            " FROM snapshot_entries WHERE snapshot_id=? ORDER BY evidence_no",
            (args.snapshot,)).fetchall()
        emit({"snapshot_id": snap["snapshot_id"], "case_id": snap["case_id"],
              "created_at": snap["created_at"],
              "entries": [rowdict(r) for r in rows]})
    finally:
        conn.close()


def cmd_snapshot_cat(args):
    conn = connect(args.store)
    try:
        require_snapshot(conn, args.snapshot)
        row = conn.execute(
            "SELECT digest FROM snapshot_entries"
            " WHERE snapshot_id=? AND evidence_no=?",
            (args.snapshot, args.evidence)).fetchone()
        if row is None:
            die(f"快照 {args.snapshot} 中不存在证据编号 {args.evidence}")
        _, blobs_dir = store_paths(args.store)
        write_blob_to_stdout(blobs_dir, row["digest"])
    finally:
        conn.close()


def cmd_snapshot_release(args):
    conn = connect(args.store)
    try:
        with txn(conn):
            row = conn.execute(
                "SELECT released FROM snapshots WHERE snapshot_id=?",
                (args.snapshot,)).fetchone()
            if row is None:
                die(f"快照 {args.snapshot} 不存在")
            already = bool(row["released"])
            if not already:
                conn.execute("UPDATE snapshots SET released=1 WHERE snapshot_id=?",
                             (args.snapshot,))
        emit({"snapshot_id": args.snapshot, "released": True,
              "already_released": already})
    finally:
        conn.close()


def cmd_snapshots(args):
    conn = connect(args.store)
    try:
        rows = conn.execute(
            "SELECT s.snapshot_id, s.case_id, s.created_at, s.released,"
            " (SELECT COUNT(*) FROM snapshot_entries se"
            "   WHERE se.snapshot_id=s.snapshot_id) AS entries"
            " FROM snapshots s ORDER BY s.snapshot_id").fetchall()
        out = []
        for r in rows:
            d = rowdict(r)
            d["released"] = bool(d["released"])
            out.append(d)
        emit({"snapshots": out})
    finally:
        conn.close()


def cmd_cleanup(args):
    cutoff = args.cutoff
    conn = connect(args.store)
    _, blobs_dir = store_paths(args.store)
    try:
        # 阶段一：移除“已到期 且 所属案卷无任何有效留置”的条目
        with txn(conn):
            rows = conn.execute(
                f"SELECT {ENTRY_COLS} FROM entries e"
                " WHERE e.expires_at IS NOT NULL AND e.expires_at <= ?"
                "   AND NOT EXISTS (SELECT 1 FROM holds h"
                "                   WHERE h.case_id = e.case_id)"
                " ORDER BY e.case_id, e.evidence_no", (cutoff,)).fetchall()
            removed = [rowdict(r) for r in rows]
            conn.execute(
                "DELETE FROM entries"
                " WHERE expires_at IS NOT NULL AND expires_at <= ?"
                "   AND NOT EXISTS (SELECT 1 FROM holds h"
                "                   WHERE h.case_id = entries.case_id)",
                (cutoff,))

        # 测试钩子：模拟“清理做到一半进程退出”（阶段一已提交，阶段二未开始）
        if os.environ.get("EVSTORE_CRASH_AFTER_ENTRIES"):
            os._exit(3)

        # 阶段二：回收既无案卷条目引用、也无未释放快照引用的原件
        reclaimed = []
        with txn(conn):
            cands = conn.execute(
                "SELECT b.digest, b.size FROM blobs b"
                " WHERE NOT EXISTS (SELECT 1 FROM entries e"
                "                   WHERE e.digest = b.digest)"
                "   AND NOT EXISTS (SELECT 1 FROM snapshot_entries se"
                "                   JOIN snapshots s"
                "                     ON s.snapshot_id = se.snapshot_id"
                "                   WHERE se.digest = b.digest"
                "                     AND s.released = 0)").fetchall()
            for r in cands:
                safe_unlink(os.path.join(blobs_dir, r["digest"]))
                conn.execute("DELETE FROM blobs WHERE digest=?", (r["digest"],))
                reclaimed.append({"digest": r["digest"], "size": r["size"]})
            # 崩溃遗留：索引外的孤儿原件与未完成的临时文件
            for name in sorted(os.listdir(blobs_dir)):
                path = os.path.join(blobs_dir, name)
                if not os.path.isfile(path):
                    continue
                if name.startswith(TMP_PREFIX):
                    safe_unlink(path)
                elif conn.execute("SELECT 1 FROM blobs WHERE digest=?",
                                  (name,)).fetchone() is None:
                    try:
                        size = os.path.getsize(path)
                    except OSError:
                        size = None
                    safe_unlink(path)
                    reclaimed.append({"digest": name, "size": size,
                                      "orphan": True})
            fsync_dir(blobs_dir)

        emit({"cutoff": cutoff,
              "removed_entries": removed,
              "reclaimed_originals": reclaimed,
              "reclaimed_bytes": sum(r["size"] or 0 for r in reclaimed)})
    finally:
        conn.close()


# ---------------------------------------------------------------- 命令行

def build_parser():
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--store", default=argparse.SUPPRESS,
                        help="证据库目录（默认取环境变量 EVSTORE_STORE，"
                             "否则 ./evidence-store-data）")

    p = argparse.ArgumentParser(
        prog="evidence-store",
        description="本机证据库：多进程共享、按 SHA-256 去重、留置 / 快照 / 清理")
    p.add_argument("--store",
                   default=os.environ.get("EVSTORE_STORE",
                                          "evidence-store-data"),
                   help=argparse.SUPPRESS if False else
                        "证据库目录（也可放在子命令之后）")
    sub = p.add_subparsers(dest="cmd", required=True)

    sp = sub.add_parser("init", parents=[common], help="初始化证据库目录")
    sp.set_defaults(func=cmd_init)

    sp = sub.add_parser("ingest", parents=[common],
                        help="把文件入库到指定案卷，分配证据编号")
    sp.add_argument("--case", required=True, help="案卷标识（不存在则自动创建）")
    sp.add_argument("--file", required=True, help="待入库文件路径")
    sp.add_argument("--name", default=None, help="登记的文件名（默认取 basename）")
    sp.add_argument("--expires-at", type=int, default=None,
                    help="到期时刻（UTC Unix 整数秒）；缺省长期保留")
    sp.set_defaults(func=cmd_ingest)

    sp = sub.add_parser("list", parents=[common],
                        help="列出案卷当前可查到的证据条目")
    sp.add_argument("--case", required=True)
    sp.set_defaults(func=cmd_list)

    sp = sub.add_parser("cat", parents=[common],
                        help="把某条目的原件字节写到 stdout")
    sp.add_argument("--case", required=True)
    sp.add_argument("--evidence", type=int, required=True, help="证据编号")
    sp.set_defaults(func=cmd_cat)

    sp = sub.add_parser("cases", parents=[common], help="列出所有案卷")
    sp.set_defaults(func=cmd_cases)

    sp = sub.add_parser("hold-add", parents=[common], help="给案卷加一项留置")
    sp.add_argument("--case", required=True)
    sp.add_argument("--note", default="", help="留置备注")
    sp.set_defaults(func=cmd_hold_add)

    sp = sub.add_parser("hold-release", parents=[common],
                        help="解除案卷的一项留置")
    sp.add_argument("--case", required=True)
    sp.add_argument("--hold", type=int, required=True, help="留置编号")
    sp.set_defaults(func=cmd_hold_release)

    sp = sub.add_parser("hold-list", parents=[common],
                        help="列出案卷的有效留置")
    sp.add_argument("--case", required=True)
    sp.set_defaults(func=cmd_hold_list)

    sp = sub.add_parser("export", parents=[common],
                        help="开始导出：固定案卷当前清单与原件，返回快照编号")
    sp.add_argument("--case", required=True)
    sp.set_defaults(func=cmd_export)

    sp = sub.add_parser("snapshot-list", parents=[common],
                        help="列出快照固定的条目")
    sp.add_argument("--snapshot", type=int, required=True, help="快照编号")
    sp.set_defaults(func=cmd_snapshot_list)

    sp = sub.add_parser("snapshot-cat", parents=[common],
                        help="把快照中某条目的原件字节写到 stdout")
    sp.add_argument("--snapshot", type=int, required=True)
    sp.add_argument("--evidence", type=int, required=True)
    sp.set_defaults(func=cmd_snapshot_cat)

    sp = sub.add_parser("snapshot-release", parents=[common],
                        help="释放快照（重复释放无额外效果）")
    sp.add_argument("--snapshot", type=int, required=True)
    sp.set_defaults(func=cmd_snapshot_release)

    sp = sub.add_parser("snapshots", parents=[common], help="列出所有快照")
    sp.set_defaults(func=cmd_snapshots)

    sp = sub.add_parser("cleanup", parents=[common],
                        help="清理到期且无留置的条目，并回收无引用的原件")
    sp.add_argument("--cutoff", type=int, required=True,
                    help="截止时刻（UTC Unix 整数秒），到期时刻 <= 它才移除")
    sp.set_defaults(func=cmd_cleanup)

    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
