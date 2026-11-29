#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
evidence_store 的端到端测试。

所有用例都把 CLI 当作独立终端进程来调用（subprocess），数据全部生成在
临时目录里，内容是无敏感样例字节。运行：

    python3 -m unittest -v            # 或 python3 test_evidence_store.py -v
"""

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
CLI = os.path.join(HERE, "evidence_store.py")


def sha256(data):
    return hashlib.sha256(data).hexdigest()


class EvidenceStoreCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="evstore-test-")
        self.store = os.path.join(self.tmp.name, "store")
        self.work = os.path.join(self.tmp.name, "work")
        os.makedirs(self.work)
        self.run_cli("init")

    def tearDown(self):
        self.tmp.cleanup()

    # ---------------- 辅助 ----------------

    def run_cli(self, *args, expect=0, env_extra=None):
        env = dict(os.environ)
        if env_extra:
            env.update(env_extra)
        r = subprocess.run([sys.executable, CLI, "--store", self.store, *args],
                           capture_output=True, text=True, env=env)
        if expect is not None:
            self.assertEqual(r.returncode, expect,
                             f"args={args}\nstdout={r.stdout}\nstderr={r.stderr}")
        return r

    def j(self, *args, **kw):
        """运行命令并解析 JSON 输出。"""
        return json.loads(self.run_cli(*args, **kw).stdout)

    def cat(self, *args, expect=0):
        r = subprocess.run([sys.executable, CLI, "--store", self.store, *args],
                           capture_output=True)
        self.assertEqual(r.returncode, expect, r.stderr.decode())
        return r.stdout

    def make_file(self, name, data):
        path = os.path.join(self.work, name)
        with open(path, "wb") as f:
            f.write(data)
        return path

    def blob_names(self):
        d = os.path.join(self.store, "blobs")
        return sorted(n for n in os.listdir(d) if not n.startswith(".tmp-"))

    def blob_path(self, digest):
        return os.path.join(self.store, "blobs", digest)

    def entry_nos(self, case):
        return [e["evidence_no"] for e in self.j("list", "--case", case)["entries"]]

    # ---------------- 用例 ----------------

    def test_shared_original_between_two_cases(self):
        """两份案卷收录同一文件：全库只存一份原件，两案都能读。"""
        data = b"public-sample-v1\n"
        f = self.make_file("report.txt", data)
        a = self.j("ingest", "--case", "caseA", "--file", f)
        b = self.j("ingest", "--case", "caseB", "--file", f)
        self.assertEqual(a["digest"], sha256(data))
        self.assertEqual(a["digest"], b["digest"])
        self.assertEqual(a["evidence_no"], 1)
        self.assertEqual(b["evidence_no"], 1)  # 编号按案卷各自分配
        self.assertEqual(self.blob_names(), [a["digest"]])  # 只有一份原件
        self.assertEqual(self.cat("cat", "--case", "caseA", "--evidence", "1"), data)
        self.assertEqual(self.cat("cat", "--case", "caseB", "--evidence", "1"), data)
        # 一案条目被移除，另一案仍能读（原件引用还在）
        past = int(time.time()) - 100
        self.j("ingest", "--case", "caseA", "--file", f, "--expires-at", str(past))
        receipt = self.j("cleanup", "--cutoff", str(int(time.time())))
        self.assertEqual([e["evidence_no"] for e in receipt["removed_entries"]], [2])
        self.assertEqual(receipt["reclaimed_originals"], [])  # caseB 还在引用
        self.assertEqual(self.cat("cat", "--case", "caseB", "--evidence", "1"), data)

    def test_expiry_hold_cleanup_flow(self):
        """留置保护到期条目；解除后清理移除并回收原件，回执内容正确。"""
        data = b"hold-flow\n"
        f = self.make_file("a.bin", data)
        past = int(time.time()) - 100
        self.j("ingest", "--case", "caseA", "--file", f, "--expires-at", str(past))
        hid = self.j("hold-add", "--case", "caseA", "--note", "等待复核")["hold_id"]

        now_s = str(int(time.time()))
        receipt = self.j("cleanup", "--cutoff", now_s)
        self.assertEqual(receipt["removed_entries"], [])       # 有留置 → 不移除
        self.assertEqual(receipt["reclaimed_originals"], [])
        self.assertEqual(self.entry_nos("caseA"), [1])

        self.j("hold-release", "--case", "caseA", "--hold", str(hid))
        receipt = self.j("cleanup", "--cutoff", now_s)
        self.assertEqual(len(receipt["removed_entries"]), 1)
        ent = receipt["removed_entries"][0]
        self.assertEqual((ent["case_id"], ent["evidence_no"]), ("caseA", 1))
        self.assertEqual(ent["digest"], sha256(data))
        self.assertEqual([r["digest"] for r in receipt["reclaimed_originals"]],
                         [sha256(data)])
        self.assertEqual(receipt["reclaimed_bytes"], len(data))
        self.assertEqual(self.entry_nos("caseA"), [])          # 案卷里查不到
        self.cat("cat", "--case", "caseA", "--evidence", "1", expect=1)
        self.assertEqual(self.blob_names(), [])                # 原件已回收

    def test_no_expiry_and_cutoff_boundary(self):
        """没填到期时刻的长期保留；到期时刻 <= 截止时刻才移除。"""
        t0 = 1_000_000
        f1 = self.make_file("f1", b"one")
        f2 = self.make_file("f2", b"two")
        f3 = self.make_file("f3", b"three")
        self.j("ingest", "--case", "caseA", "--file", f1, "--expires-at", str(t0))
        self.j("ingest", "--case", "caseA", "--file", f2)  # 长期保留
        self.j("ingest", "--case", "caseA", "--file", f3,
               "--expires-at", str(t0 + 1))
        receipt = self.j("cleanup", "--cutoff", str(t0))
        self.assertEqual([e["evidence_no"] for e in receipt["removed_entries"]], [1])
        self.assertEqual(self.entry_nos("caseA"), [2, 3])

    def test_hold_is_per_case(self):
        """留置只保护所属案卷，不影响其他案卷的清理。"""
        past = int(time.time()) - 100
        fa = self.make_file("fa", b"aaa")
        fb = self.make_file("fb", b"bbb")
        self.j("ingest", "--case", "caseA", "--file", fa, "--expires-at", str(past))
        self.j("ingest", "--case", "caseB", "--file", fb, "--expires-at", str(past))
        self.j("hold-add", "--case", "caseA")
        receipt = self.j("cleanup", "--cutoff", str(int(time.time())))
        self.assertEqual([(e["case_id"], e["evidence_no"])
                          for e in receipt["removed_entries"]], [("caseB", 1)])
        self.assertEqual(self.entry_nos("caseA"), [1])
        self.assertEqual(self.entry_nos("caseB"), [])

    def test_snapshot_freeze_survive_release_reclaim(self):
        """快照固定当时内容；条目被清理后快照仍可读；释放后清理回收原件。"""
        data1, data2 = b"frozen-v1\n", b"later-v2\n"
        f1 = self.make_file("v1.txt", data1)
        f2 = self.make_file("v2.txt", data2)
        past = int(time.time()) - 100
        future = int(time.time()) + 100_000
        d1 = sha256(data1)

        self.j("ingest", "--case", "caseA", "--file", f1, "--expires-at", str(past))
        sid = self.j("export", "--case", "caseA")["snapshot_id"]
        # 之后再入库、清理，都不改变快照读出的内容
        self.j("ingest", "--case", "caseA", "--file", f2,
               "--expires-at", str(future))
        receipt = self.j("cleanup", "--cutoff", str(int(time.time())))
        self.assertEqual([e["evidence_no"] for e in receipt["removed_entries"]], [1])
        self.assertEqual(receipt["reclaimed_originals"], [])  # 快照钉住原件
        self.assertTrue(os.path.isfile(self.blob_path(d1)))

        self.assertEqual(self.entry_nos("caseA"), [2])        # 案卷里只剩新条目
        snap = self.j("snapshot-list", "--snapshot", str(sid))
        self.assertEqual([e["evidence_no"] for e in snap["entries"]], [1])
        self.assertEqual(snap["entries"][0]["digest"], d1)
        # 只剩快照引用，仍能读出原件字节（每个 CLI 调用都是新进程 = 重开库）
        self.assertEqual(self.cat("snapshot-cat", "--snapshot", str(sid),
                                  "--evidence", "1"), data1)

        r1 = self.j("snapshot-release", "--snapshot", str(sid))
        self.assertFalse(r1["already_released"])
        r2 = self.j("snapshot-release", "--snapshot", str(sid))  # 重复释放
        self.assertTrue(r2["already_released"])
        self.run_cli("snapshot-list", "--snapshot", str(sid), expect=1)  # 读不到

        receipt = self.j("cleanup", "--cutoff", str(int(time.time())))
        self.assertEqual([r["digest"] for r in receipt["reclaimed_originals"]],
                         [d1])
        self.assertFalse(os.path.exists(self.blob_path(d1)))   # 原件被回收
        self.assertEqual(self.cat("cat", "--case", "caseA", "--evidence", "2"),
                         data2)  # 未到期条目不受影响

    def test_crash_mid_cleanup_without_snapshot(self):
        """清理在删条目后崩溃：条目移除已生效，原件残留，重跑清理回收。"""
        data = b"crash-no-snap\n"
        f = self.make_file("c.bin", data)
        past = int(time.time()) - 100
        self.j("ingest", "--case", "caseA", "--file", f, "--expires-at", str(past))
        d = sha256(data)

        r = self.run_cli("cleanup", "--cutoff", str(int(time.time())),
                         expect=None,
                         env_extra={"EVSTORE_CRASH_AFTER_ENTRIES": "1"})
        self.assertEqual(r.returncode, 3)                     # 模拟进程崩溃

        self.assertEqual(self.entry_nos("caseA"), [])         # 阶段一已提交
        self.assertTrue(os.path.isfile(self.blob_path(d)))    # 阶段二没跑

        receipt = self.j("cleanup", "--cutoff", str(int(time.time())))
        self.assertEqual(receipt["removed_entries"], [])
        self.assertEqual([x["digest"] for x in receipt["reclaimed_originals"]],
                         [d])                                  # 重跑回收
        self.assertEqual(self.blob_names(), [])

    def test_crash_mid_cleanup_with_snapshot(self):
        """崩溃后重开库：未释放快照仍能读到原件；释放+清理后才回收。"""
        data = b"crash-with-snap\n"
        f = self.make_file("c.bin", data)
        past = int(time.time()) - 100
        self.j("ingest", "--case", "caseA", "--file", f, "--expires-at", str(past))
        sid = self.j("export", "--case", "caseA")["snapshot_id"]
        d = sha256(data)

        r = self.run_cli("cleanup", "--cutoff", str(int(time.time())),
                         expect=None,
                         env_extra={"EVSTORE_CRASH_AFTER_ENTRIES": "1"})
        self.assertEqual(r.returncode, 3)

        self.assertEqual(self.entry_nos("caseA"), [])          # 条目已移除
        # 未释放快照仍能读到原件
        self.assertEqual(self.cat("snapshot-cat", "--snapshot", str(sid),
                                  "--evidence", "1"), data)
        receipt = self.j("cleanup", "--cutoff", str(int(time.time())))
        self.assertEqual(receipt["reclaimed_originals"], [])   # 快照仍钉着
        self.j("snapshot-release", "--snapshot", str(sid))
        receipt = self.j("cleanup", "--cutoff", str(int(time.time())))
        self.assertEqual([x["digest"] for x in receipt["reclaimed_originals"]],
                         [d])

    def test_evidence_numbers_never_reused(self):
        """证据编号单调递增，条目被移除后也不复用。"""
        past = int(time.time()) - 100
        f = self.make_file("n.bin", b"n1")
        self.j("ingest", "--case", "caseA", "--file", f, "--expires-at", str(past))
        self.j("cleanup", "--cutoff", str(int(time.time())))
        out = self.j("ingest", "--case", "caseA", "--file", f)
        self.assertEqual(out["evidence_no"], 2)

    def test_concurrent_ingest_unique_numbers(self):
        """多进程并发入库同一案卷：编号恰好是 1..N，无重复无丢失。"""
        files = [self.make_file(f"f{i}", f"content-{i}\n".encode())
                 for i in range(4)]

        def worker(w):
            for k in range(5):
                self.run_cli("ingest", "--case", "caseC",
                             "--file", files[(w + k) % 4])

        with ThreadPoolExecutor(8) as ex:
            list(ex.map(worker, range(10)))  # 10 进程 × 5 次 = 50 条
        self.assertEqual(sorted(self.entry_nos("caseC")), list(range(1, 51)))
        # 4 种内容 → 4 份原件
        self.assertEqual(len(self.blob_names()), 4)

    def test_mixed_concurrent_ops(self):
        """并发入库 / 导出 / 清理全部成功，且结果可串行解释、引用完整。"""
        past = int(time.time()) - 100
        fa = self.make_file("fa", b"expire-me\n")
        fb = self.make_file("fb", b"keep-me\n")
        fc = self.make_file("fc", b"concurrent\n")
        self.j("ingest", "--case", "caseA", "--file", fa, "--expires-at", str(past))
        self.j("ingest", "--case", "caseA", "--file", fb)
        cutoff = str(int(time.time()) + 1)

        def do_ingest(_):
            self.run_cli("ingest", "--case", "caseA", "--file", fc)

        def do_export(_):
            self.run_cli("export", "--case", "caseA")

        def do_cleanup(_):
            self.run_cli("cleanup", "--cutoff", cutoff)

        tasks = ([do_ingest] * 5 + [do_export] * 2 + [do_cleanup] * 2)
        with ThreadPoolExecutor(len(tasks)) as ex:
            list(ex.map(lambda fn: fn(0), tasks))

        # 过期条目必定被某次清理移除（两次清理都在它入库之后提交）
        nos = self.entry_nos("caseA")
        self.assertNotIn(1, nos)
        self.assertIn(2, nos)  # 长期保留条目仍在
        # 不变量：现存条目与未释放快照引用的原件都还在
        live = self.j("list", "--case", "caseA")["entries"]
        for e in live:
            self.assertTrue(os.path.isfile(self.blob_path(e["digest"])), e)
        for s in self.j("snapshots")["snapshots"]:
            if s["released"]:
                continue
            snap = self.j("snapshot-list", "--snapshot", str(s["snapshot_id"]))
            for e in snap["entries"]:
                self.assertTrue(os.path.isfile(self.blob_path(e["digest"])), e)


if __name__ == "__main__":
    unittest.main()
