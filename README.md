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
  repository.py  仓库门面：版本/作业租约/分批保存/保存/合版/恢复/GC/损坏报告
  compaction.py  后台整理：增量搬移存活块、暂停门禁、SIGKILL 续跑、原子切换还空间
  cli.py         命令行入口（也可 python -m imagerepo.cli）
mirrorctl        bash 便捷入口
run_tests.py     端到端测试（含 256 MiB 夹具、4 MiB 增长上限、32 MiB 八分支整理场景）
test_compaction.py  整理 + 两批保存专项场景（可独立运行）
```

## 环境要求

- Python 3.10+（仅标准库：os/struct/zlib/fcntl/json/argparse/…）
- Linux/macOS（使用 `fcntl.flock` 做多进程锁）
- 不需要安装任何包，不需要网络

## 一条命令跑完测试（80 秒内输出可读结果）

```bash
python3 -I run_tests.py
```

实测在 8 核机器上约 9 秒完成（含生成并导入 256 MiB 基线、连续 64 个版本、
完整恢复、损坏/崩溃/并发删除，以及第 7 段 32 MiB 基线 + 八个 4 MiB 分支的
后台整理/两批保存/SIGKILL 续跑场景）。脚本内部以 80 秒为硬预算，超预算
会判失败；全部通过时退出码为 0，每项检查打印 `[PASS]`/`[FAIL]`，结尾
给出汇总和总耗时。

整理/分批专项场景也可单独运行（约 3 秒）：

```bash
python3 -I test_compaction.py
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

# 9. 后台整理：把存活块紧凑搬到新 store 并原子切换，把空间还给文件系统
./mirrorctl compact ./repo                 # 有搬移中断进度时自动断点续跑
./mirrorctl compact ./repo --status        # 查看 idle/copying/paused/done
./mirrorctl compact ./repo --fresh         # 忽略旧进度，重新整理
# 测试用暂停门禁：搬满 N 块后写 --ready-file 并等待 --gate-file 出现
./mirrorctl compact ./repo --pause-after 128 \
    --ready-file /tmp/ready --gate-file /tmp/gate

# 10. 一次保存分两批交页（两批基于同一原始输入发布成一个完整版本）
sid=$(./mirrorctl batch begin ./repo vX | sed 's/^sid=//')
./mirrorctl batch add   ./repo "$sid" --pages 1000=page1000.bin   # 首批回执
./mirrorctl delete ./repo vX                # 收到首批落盘回执后即可删输入版本
./mirrorctl compact ./repo                  # 等后台整理完成（可暂停/被杀/续跑）
./mirrorctl batch add   ./repo "$sid" --pages 2000=page2000.bin   # 再交余页
./mirrorctl batch commit ./repo "$sid" --note "two-batch"          # 发布唯一新版本
./mirrorctl batch abort  ./repo "$sid"      # 放弃会话
```

库内对应的长生命周期用法（保存方进程持有会话锁跨整理等待）：

```python
from imagerepo.repository import Repository

with Repository.open("./repo") as repo:
    sess = repo.begin_batch_save("vX")          # 固定原始输入
    receipt = sess.submit({1000: open("p1.bin","rb").read()})  # 首批已 fsync
    repo.delete_version("vX")                   # 回执后删除输入版本
    # 另一进程/本进程驱动 repo.compact()（可暂停、可被 SIGKILL、可 resume）
    name = sess.commit()                         # 两批合并发布为一个版本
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

### 后台整理（compaction）与两批保存

删除大分支后，其块常散落在文件中段：GC 只能把内部空闲块记入空闲表
供复用，`store.dat` 的逻辑大小不会明显缩小。`imagerepo/compaction.py`
实现增量整理：

- **影子重建 + 指针改写**：以"已发布 catalog 清单 + 存活 pin/stage/plan
  租约 + `batches/` 中 open 的分批会话"为根做可达性扫描，把每个存活块
  复制到 `compact/shadow.dat` 的紧凑槽位，复制时按旧块号→新槽号映射
  重写页树节点与清单头部的指针；新 store 仍保持"块号 == 物理槽号"。
- **可暂停**：以块为单位推进，每块先写影子槽再追加 `compact/moves.log`
  记录；到达 `--pause-after` 后在门禁处等待，等待期间**不持有全局 LOCK**，
  其他进程仍可 `get-page`、`save`、`delete`、GC。
- **可强杀续跑**：搬移阶段线上 `store.dat`/`catalog` 从未替换，SIGKILL
  后重开只见完整发布版本；再次 `compact` 载入日志与影子文件，保留已完成
  映射并以统一映射全量重拷，保证恢复后指针一致。
- **提交状态机**：提交在全局 LOCK 临界区内重扫最新根（接纳暂停期间的
  并发保存）、写新 catalog，再按 `compact/commit.json` 记录的阶段依次
  rename `store.dat -> store.dat.old.*`、`shadow.dat -> store.dat`、
  新 catalog 原子替换，随后改写租约/分批会话中的块号并删除旧 store——
  空间这才真正归还文件系统。任何一步崩溃，下次 `Repository.open` 的
  恢复逻辑都会幂等走完切换。
- **两批保存**：`BatchSession` 把每批页作为完整数据块落盘并 fsync，
  会话状态持久化在 `batches/<sid>/session.json`（首批回执后保存方即可
  删除输入版本，会话根集合继续保护原输入闭包与首批块）；整理切换会
  改写会话内块号；`commit` 时合并全部批次、**始终以会话固定的原始输入
  清单**做一次 COW，发布成唯一一个完整版本。

验收场景（`test_compaction.py`，已并入 `run_tests.py` 第 7 段）：
32 MiB 基线（8192 页）上创建并删除八个各改写 1024 页（4 MiB）的独立
分支；从"只改一页"的版本 X 发起两批保存（页 1000 / 页 2000），首批
回执后删除 X；整理搬移 128 块后暂停，期间另一进程从基线并发改页 7000
并成功发布、另有临时版本被保存后删除；SIGKILL 整理后重开校验全部
已发布未删除版本并断点续跑；整理完成后保存方交余页并提交 v3。最终
所有进程退出，仓库全部文件逻辑大小合计约 32.4 MiB（≤ 36 MiB）。

## 退出码约定

| 退出码 | 含义 |
| --- | --- |
| 0 | 成功 |
| 1 | 用法/版本/存储通用错误 |
| 2 | verify 发现受损页 |
| 3 | 合版冲突（整次未发布） |
| 4 | 内容损坏（错误信息含受影响逻辑页） |

## 运行与数据边界

测试与运行只使用本地目录下的嵌入式文件存储（`store.dat`、`catalog`、
`LOCK`、`pins/`），不监听端口、不发起任何网络请求；夹具由带种子的
确定性 PRNG 在本地生成。
