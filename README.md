# 本地镜像快照仓（imagerepo）

一个纯 Python 标准库实现的本地镜像快照仓库：导入基线镜像后，可以从任一
仍可用的版本按页（字节位置）提交修改生成新版本、按字节级三向规则合版、
按版本恢复完整镜像、直接读取单个 4 KiB 页，并支持删除过期版本后回收与
复用空间。所有数据只落在本地嵌入式文件存储中，无网络、无第三方依赖。

## 目录结构

```
imagerepo/
  blockstore.py  带 CRC32 校验的块存储（store.dat，4128B 物理块）
  pagetree.py    COW 页树：逻辑页号 -> 数据块（读单页只需 O(树高) 次读）
  repository.py  仓库门面：版本/作业租约/保存/合版/恢复/GC/损坏报告
  backup.py      本地增量备份：只读全量容器 + 顺序自校验增量 + 任意时点恢复
  cli.py         命令行入口（也可 python -m imagerepo.cli）
mirrorctl        bash 便捷入口
run_tests.py         端到端测试（含 256 MiB 夹具与 4 MiB 增长上限校验）
run_backup_tests.py  增量备份端到端测试（任意时点恢复/删名重用/延迟提交/
                     末笔残缺/16MiB×16 操作×64 页的 2MiB 增量预算）
```

## 环境要求

- Python 3.10+（仅标准库：os/struct/zlib/fcntl/json/argparse/…）
- Linux/macOS（使用 `fcntl.flock` 做多进程锁）
- 不需要安装任何包，不需要网络

## 一条命令跑完测试（80 秒内输出可读结果）

```bash
python3 -I run_tests.py
```

实测在 8 核机器上约 4 秒完成（含生成并导入 256 MiB 基线、连续 64 个版本、
完整恢复、损坏/崩溃/并发删除等场景）。脚本内部以 80 秒为硬预算，超预算
会判失败；全部通过时退出码为 0，每项检查打印 `[PASS]`/`[FAIL]`，结尾
给出汇总和总耗时。

增量备份另有独立端到端测试（约 4 秒，189 项检查）：

```bash
python3 -I run_backup_tests.py
```

## 快速上手

```bash
# 1. 创建仓库并导入基线镜像
./mirrorctl init ./repo
./mirrorctl import ./repo ./base.img            # 基线发布为 v1

# 2. 列出已发布版本
./mirrorctl list ./repo

# 3. 从 v1 提交页修改（页号=该页新内容的文件），生成新版本
./mirrorctl save ./repo v1 --pages 3=page3.bin 10=page10.bin --note "fix boot"

# 4. 直接读取指定 4 KiB 页（不展开整份镜像，也不从基线逐版重放；
#    对 256 MiB 镜像只需读 2 个树节点 + 1 个数据块）
./mirrorctl get-page ./repo v2 3 page3.out      # 写文件
./mirrorctl get-page ./repo v2 3                # 或输出到 stdout

# 5. 按版本恢复完整镜像（流式写出）
./mirrorctl restore ./repo v2 ./v2.img

# 6. 三向合版：v2 与 v3 自动定位共同基线，按最终字节内容合版
./mirrorctl merge ./repo v2 v3
#    - 同一页内改不同字节、双方把同一字节改成相同值 -> 合入
#    - 双方把同一字节改成不同值 -> 报告"页/偏移/A值/B值"，整次不发布
#      （退出码 3，catalog 中不产生新版本）

# 7. 校验与损坏报告（退出码 2 = 存在受损页）
./mirrorctl verify ./repo v2

# 8. 删除过期版本并立即回收无引用空间；也可单独执行 GC
./mirrorctl delete ./repo v2
./mirrorctl gc ./repo
./mirrorctl size ./repo
```

也可以作为库使用：

```python
from imagerepo.repository import Repository, Conflict, CorruptionError

with Repository.open("./repo") as repo:
    with repo.start_job("v1") as job:          # 作业持有输入版本租约
        new_name = job.save({3: open("page3.bin","rb").read()})
    data = repo.read_page(new_name, 3)          # 直读单页
    damaged = repo.verify(new_name)             # {受损逻辑页: 描述}
    try:
        with repo.start_job("v2") as job:
            job.merge("v3")
    except Conflict as e:
        print(e.conflicts)                      # [(页, 偏移, A, B), ...]
```

## 本地增量备份（只读全量 + 顺序增量 + 任意时点恢复）

备份集是一个独立目录，与原仓可以不在同一处（可拷贝到其他介质/机器）：

```
backup_dir/
  backup.json        备份集元信息（set_id、创建时间、文件名约定）
  full.imrb          只读全量备份容器（chmod 0444）：创建时刻 store.dat
                     逐字节镜像 + catalog 原始字节 + 元信息，带 CRC32
  increments/
    000001.imbi      第 1 笔成功操作的增量（自校验容器）
    000002.imbi      第 2 笔 …… 文件名序号即顺序，记录内也带 seq
```

### 标准工作流

```bash
# 1. 仓库导入基线后，创建一份只读全量备份，并把该备份集登记为仓库的
#    增量目标（在仓库目录写 backup-target.json 指针）。
./mirrorctl backup-full ./repo ./bset --note "16MiB baseline"
#    等价写法：./mirrorctl backup create ./repo ./bset
#    只想要全量、不要自动增量：加 --no-attach

# 2. 此后每一次成功的 save / merge / delete（无论走 CLI 子进程还是
#    库 API 的 Repository.open）都会在全局 LOCK 临界区内自动追加一笔
#    顺序增量；操作失败/冲突/损坏/发布前崩溃都不会产生增量。
./mirrorctl save   ./repo v1 --pages 3=page3.bin
./mirrorctl merge  ./repo v2 v3
./mirrorctl delete ./repo v2

# 3. 查看备份集：每笔增量的序号/类型/大小/块数与完整性，以及增量合计
./mirrorctl backup-list ./bset
./mirrorctl backup-size  ./bset          # 首行打印增量合计字节数

# 4. 原仓丢失（或要回到历史任一点）时，仅凭 full.imrb + increments/
#    恢复出一个全新的、可直接使用的仓库：
./mirrorctl backup-restore ./bset ./repo-recovered
./mirrorctl restore        ./repo-recovered v14 ./v14.img
#    恢复到第 N 笔操作成功结束时的状态：
./mirrorctl backup-restore ./bset ./repo-at-8 --upto 8
```

`backup-restore` 默认应用**最后一笔完整增量**。如果最后一笔增量只收到
一部分（文件被截断、TLV 越界或 CRC32 不符），会自动跳过该笔并恢复到
上一笔完整操作结束的状态，退出码仍为 0，报告中给出被跳过的文件与原因；
随后可在恢复出的仓库上直接 `save` 继续保存（恢复仓是独立普通仓库，不依赖
原仓、也不回写旧备份集）。显式 `--upto N` 而第 N 笔不完整时则以退出码 1
报错，避免静默回到错误时点。

也可以使用等价的分组命令：`./mirrorctl backup full|attach|list|size|restore ...`，
以及把已存在的备份集挂到另一个仓库：`./mirrorctl backup-attach ./repo ./bset`。

### 为什么版本名与镜像字节都能与当时一致

- 全量容器逐字节保存创建时刻的 `store.dat`（物理块号布局不变）与
  `catalog`；每笔增量只记录**该次操作实际写入的块**（数据块、COW 树
  节点、新版本清单；删除操作还包括 GC 覆写的内部块），按源仓物理块号
  `bid` 索引（同一 bid 一次操作内多次写以最后写入为准），并附操作结束时
  `catalog` 的**原始字节**。
- 恢复时把全量 `store.dat` 复制到新仓，按序号在**相同 bid** 上重放增量块，
  最后写入目标检查点的 catalog。树内 u64 指针、清单头部的 `root/depth/
  parent_bid`、清单 JSON 里的版本名/`created`/`note`/`parent`/
  `merged_with` 全部按块原样复现，因此：
  - 删除版本后 `_next_name` 重用的原名（例如删到只剩 v1 后再次保存又得到
    `v2`）会被该检查点的 catalog 快照精确还原，且新老同名版本是不同清单块；
  - 先前选中旧版本、在删除与改名之后才提交的作业，其发布名按提交时刻的
    catalog 分配（可能是 `v3`），清单的 `parent` 名字仍写着旧名、
    `parent_bid` 仍指向旧清单块——恢复后这层"同名旧身份"的父链与字节
    同样完整可验。
- 重放不依赖原仓、不依赖 `store.dat.free`/`pins/` 等运行时态；恢复仓首次
  打开即可列版本、读页、恢复镜像、保存与 GC。

### 增量体积预算

增量只承载变更块负载（每块 ≤4096 B）加很小的帧/元数据开销，不含基线
本体。对 **16 MiB 基线（4096 页）、最多 16 次操作、累计改动 ≤64 个
4 KiB 页**的负载，`run_backup_tests.py` 的实测峰值为约 **0.32 MiB**
（16 笔增量合计 327 508 B），任一操作完成后都远低于 **2 MiB** 上限；
测试在每一步都断言合计 ≤ 2 MiB，并在 16 个检查点逐一比对版本名、
元数据与全部版本的镜像摘要，终态 v14 再做一次 16 MiB 逐字节比对。

库 API 同样可用：

```python
from imagerepo import Repository, BackupSet, create_full_backup, restore_backup

bset = create_full_backup("./repo", "./bset", note="base")
# 方式 A：创建全量时已登记指针，之后 Repository.open("./repo") 的所有
# save/merge/delete 自动写增量（CLI 子进程同样生效）。
# 方式 B：不登记指针，用捕获上下文显式包裹一次操作：
with Repository.open("./repo") as repo:
    with repo.backup_capture("save", note="x") as cap:
        with repo.start_job("v1") as job:
            name = job.save({3: page_bytes})
        cap.info["result"] = name
report = restore_backup("./bset", "./repo-recovered", upto=8)
print(report.applied_seqs, report.partial_path, report.versions)
```

备份制品格式为 `MAGIC + TLV 段（元信息/catalog/块流）+ CRC32`，
每笔增量独立可校验；手工截断或损坏最后一笔不会影响前面任何完整增量的
恢复。

## 设计要点（与需求的对应关系）

### 存储与版本

- 仓库数据为单个嵌入式块文件 `store.dat`：每个物理块 4128 字节
  = 32 字节块头（magic/块号/类型/CRC32/长度）+ 4096 字节负载。
- 版本由一棵 **COW 页树** 描述（`pagetree.py`）。每节点 512 个 u64
  指针恰好填满一个块；256 MiB（65536 页）树高为 2。
- 保存新版本只写"被修改的数据块 + 每层一个新树节点 + 新清单"，其余
  全部与父版本共享。64 个各改一页的版本相对基线只增加约 1 MiB
  （上限要求 4 MiB）。
- 发布协议：先写全部数据/树/清单块并 fsync，再用 `catalog` 的原子
  `rename` 发布版本。因此 catalog 里永远只有完整发布的版本。

### 合版规则

对每个被任一分支触及的页取基线页、A 页、B 页做字节级三向合并：
一方未改取另一方；同页不同偏移的修改合并；同字节改成相同值直接合入；
仅当同一字节被双方改成不同值时记为冲突。出现任何冲突即抛 `Conflict`
并放弃整次发布。合版前先对两个输入做全树校验，所需内容损坏则报告
受损逻辑页并放弃发布。

### 损坏隔离

每个块独立 CRC32。校验/读取时损坏只映射到它所覆盖的逻辑页：
- `verify` 返回 `{受损逻辑页号: 错误描述}`，其他页不受影响、
  仍可通过 `get-page` 单独读取；
- `restore` 流式恢复，遇损坏页以零占位继续输出其余页，最后汇总报告；
- GC 标记阶段遇到损坏会报错而不是回收可能仍被引用的块。

### 删除、回收与并发

- `LOCK` 全局文件锁（可重入 `flock`）串行化所有变更：保存、合版、
  删除、GC、目录发布。块号统一以 `store.dat` 的 EOF 为权威，不做
  跨进程缓存，因此多进程不会分配到重叠块号。
- 作业开始即在 `pins/` 下建立两个 `flock` 租约：`pin_*` 固定输入版本的
  清单块号，`stage_*` 实时登记本次新分配的块号。
- GC 采用标记-清扫，根集合 = 已发布版本清单 + **存活** pin/stage
  （存活与否用非阻塞 `flock` 探测）。因此另一进程可以在原作业结束前
  完成删除并实际回收已无引用的数据；仍被运行中作业引用的块不会被
  回收，删除后新作业也无法再选中该版本，而原作业继续使用其早先
  选定的输入。
- 租约存活性用非阻塞 `flock` 探测：进程被 SIGKILL 后锁由内核自动
  释放，重开仓库时残留租约视为死租约，其数据成为无引用数据，仍可由
  GC 回收。尾部连续空闲块通过 `ftruncate` 真正缩小文件，内部空闲块
  进入空闲表，后续写入优先复用。
- 所有跨进程的原子替换临时文件（catalog、空闲链表头）都带
  `pid+uuid` 唯一后缀，重开仓库只清理本进程的残留，不会误伤其他
  存活进程正在使用的文件。

### 崩溃恢复

进程被强制终止时，catalog 尚未替换则版本从未发布；已写入但不可达的
块成为孤儿。重开仓库只看到完整发布的版本，孤儿块在下次 GC 时回收
（测试用 `--crash-before-publish` 注入 SIGKILL 验证）。

### 本地增量备份

- `imagerepo/backup.py` 定义自校验容器：全量 `full.imrb` 是创建时刻
  `store.dat` + `catalog` 的逐字节快照并置只读；每笔成功操作产出一个
  `increments/NNNNNN.imbi`，内含本次实际写入的块（按源 bid）与操作后
  catalog 原始字节，末尾 CRC32。
- 块写入观察器挂在 `BlockStore.write_raw` 上（未安装时零开销），捕获
  会话在 save/merge/delete 的全局 LOCK 临界区内安装、在操作成功提交后
  落盘增量；冲突、损坏、发布前 SIGKILL 都不会留下增量。
- 恢复采用"全量块镜像 + 同 bid 顺序重放 + 检查点 catalog"，不做块号
  重映射，因此父子清单指针、删名重用、旧作业延迟提交等歧义历史都能
  精确复现；末笔增量截断/CRC 失败时扫描在该笔停止，恢复到最后完整点。

## 退出码约定

| 退出码 | 含义 |
| --- | --- |
| 0 | 成功（含 backup-restore 跳过残缺末笔、回退到上一完整点） |
| 1 | 用法/版本/存储/备份通用错误（如 `--upto N` 的第 N 笔不完整） |
| 2 | verify 发现受损页 |
| 3 | 合版冲突（整次未发布） |
| 4 | 内容损坏（错误信息含受影响逻辑页） |

## 运行与数据边界

测试与运行只使用本地目录下的嵌入式文件存储（`store.dat`、`catalog`、
`LOCK`、`pins/`，以及启用备份后仓库内的 `backup-target.json` 指针）和
独立的本地备份集目录（`full.imrb`、`backup.json`、`increments/`），
不监听端口、不发起任何网络请求；夹具由带种子的确定性 PRNG 在本地生成。
备份与恢复全部在本地完成，备份集可自行拷贝到其他目录或介质。
