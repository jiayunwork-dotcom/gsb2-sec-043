# evidence-store — 本机证据库

纯 Python 标准库实现（Python 3.7+，无第三方依赖）的单机证据库。多个终端
进程共享同一个证据库目录：

```
证据库目录/
    store.db          SQLite 元数据：案卷、证据条目、留置、快照、原件索引
    blobs/<sha256>    原件字节；SHA-256 相同的文件全库只存一份
```

- 时间一律用 **UTC Unix 整数秒**；没填到期时刻的条目**长期保留**。
- 证据编号在**每个案卷内**单调递增、永不复用。
- 除 `cat` / `snapshot-cat` 输出原始字节外，所有命令向 stdout 输出 JSON；
  出错时向 stderr 打印信息并以退出码 1 结束。

## 快速开始

```bash
cd evidence-store
python3 evidence_store.py init --store /path/to/store     # 初始化
./demo.sh                                                  # 完整演示
python3 -m unittest -v                                     # 运行测试
```

`--store` 既可以放在子命令前也可以放在子命令后；也可以用环境变量
`EVSTORE_STORE` 指定默认库目录。下文示例统一省略 `--store`。

## 命令用法

### 入库：`ingest`

```bash
python3 evidence_store.py ingest --case 案卷A --file report.txt \
    [--name 登记名] [--expires-at 1795917555]
```

在指定案卷里分配证据编号（案卷不存在则自动创建），记录到期时刻；缺省
`--expires-at` 表示长期保留。SHA-256 相同的文件全库共享一份原件。
输出：`{case_id, evidence_no, digest, orig_name, size, ingested_at, expires_at}`。

### 查询：`list` / `cat` / `cases`

```bash
python3 evidence_store.py list --case 案卷A                 # 当前可查到的条目
python3 evidence_store.py cat  --case 案卷A --evidence 1 > out.bin   # 原件字节
python3 evidence_store.py cases                             # 所有案卷概览
```

### 留置：`hold-add` / `hold-release` / `hold-list`

```bash
python3 evidence_store.py hold-add     --case 案卷A [--note 等待复核]   # → hold_id
python3 evidence_store.py hold-release --case 案卷A --hold 1
python3 evidence_store.py hold-list    --case 案卷A
```

一份案卷可以同时有多项留置，每项用各自的 `hold_id` 单独解除。

### 导出快照：`export` / `snapshot-list` / `snapshot-cat` / `snapshot-release` / `snapshots`

```bash
python3 evidence_store.py export --case 案卷A                 # → snapshot_id
python3 evidence_store.py snapshot-list    --snapshot 1       # 冻结时的清单
python3 evidence_store.py snapshot-cat     --snapshot 1 --evidence 1 > out.bin
python3 evidence_store.py snapshot-release --snapshot 1       # 重复释放无额外效果
python3 evidence_store.py snapshots                           # 所有快照概览
```

`export` 把**当时**案卷里能查到的清单、摘要和原件字节固定下来：之后再
入库、改留置、做清理，都不改变该编号读出的内容。快照持久保存，重开库
仍可按编号读取；显式释放后读不到，重复释放没有额外效果。

### 清理：`cleanup`

```bash
python3 evidence_store.py cleanup --cutoff 1795917615
```

只移除「到期时刻 ≤ 截止时刻 **且** 所属案卷没有任何有效留置」的条目
（长期保留的条目永不移除）；条目移除后在案卷里查不到。随后回收既无案
卷条目引用、也无未释放快照引用的原件。回执（JSON）列出本轮移除的案卷
证据条目和回收的原件摘要：

```json
{
  "cutoff": 1795917615,
  "removed_entries": [{"case_id": "案卷A", "evidence_no": 1, "digest": "…", …}],
  "reclaimed_originals": [{"digest": "…", "size": 17}],
  "reclaimed_bytes": 17
}
```

## 并发与崩溃安全设计

- **可串行化**：所有变更（入库、改留置、导出、清理、释放）都在
  `BEGIN IMMEDIATE` 事务里完成，SQLite 文件锁保证写者互斥，配合
  `busy_timeout` 让并发进程排队而非报错。事务提交顺序即串行顺序，
  因此并发操作的结果总能按实际先后关系排出一个串行顺序。
- **原件写入**：先写 `blobs/.tmp-*` 临时文件、`fsync` 后用 `os.replace`
  原子更名；写临时文件发生在写锁保护内，清理不会误删进行中的写入。
- **清理分两阶段、各自提交**：先提交「删条目」，再提交「回收原件」。
  进程中途退出时——
  - 已成功返回的操作全部有效（已提交）；
  - 重开库后现存条目和未释放快照仍能读到原件（回收以数据库里的引用
    为准，且回收与入库互斥，不会删掉被引用的原件）；
  - 再执行 `cleanup` 会回收无引用的原件，包括崩溃遗留的孤儿原件和
    `.tmp-*` 临时文件（自愈）。
- **测试钩子**：环境变量 `EVSTORE_CRASH_AFTER_ENTRIES=1` 让 `cleanup`
  在「删条目」提交后立刻以退出码 3 退出，用于模拟清理中途崩溃。

## 文件清单

| 文件 | 说明 |
| --- | --- |
| `evidence_store.py` | 证据库 CLI（全部功能） |
| `test_evidence_store.py` | 端到端测试：共用原件、留置、快照、并发、崩溃自愈 |
| `demo.sh` | 演示脚本：两案共用原件 → 留置保护 → 快照独立可读 → 释放后回收 → 崩溃自愈 |
