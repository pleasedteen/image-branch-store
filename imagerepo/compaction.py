"""后台整理（compaction）：增量搬移存活块并把空间真正还给文件系统。

为什么需要它
------------
普通标记-清扫 GC 只能：
  * 截断文件尾部的连续垃圾；
  * 把内部空闲块放进空闲表供后续分配复用（文件本身不缩小）。

删除八个各改写 4 MiB 的大分支后，这些分支的块大多位于文件中段
（之后又从 EOF 追加了新的小版本），GC 只能把它们记入空闲表，
store.dat 的逻辑大小仍然很大。整理器把当前所有"已发布版本 +
存活作业租约 + 分批保存会话"可达的块，按新的紧凑编号复制到
``compact/shadow.dat``，复制时重写块内指针，最后在全局 LOCK 临界区
内原子切换 catalog / store.dat 并删除旧文件，空间由此归还文件系统。

崩溃 / 暂停语义
----------------
* 搬移以"块"为单位推进；每块先写影子文件目标槽，再向
  ``compact/moves.log`` 追加一条 ``(旧块号, 新块号)`` 记录（无缓冲
  write，SIGKILL 也立即可见），并周期性落盘 ``state.json``。
* 暂停只是在两块之间的门禁处等待，不持有全局 LOCK，因此其他进程
  仍可直读单页、保存、删除版本。
* 搬移途中被 SIGKILL：线上 store.dat / catalog 从未被替换，重开仓库
  只看到完整发布的版本；再次执行 compact 会载入日志与影子文件，
  以"保留已完成映射 + 统一重写 + 全量重拷"的方式继续，保证指针
  映射在恢复后仍然一致。
* 提交阶段用 ``compact/commit.json`` 状态机记录 rename 进度；任何时刻
  崩溃，下次 ``Repository`` 打开时 :func:`recover_pending_compaction`
  都会幂等地把切换走完。

线上 store.dat 在切换前后都保持"块号 == 物理槽号"的既有恒等式；
新块号就是影子文件中的紧凑槽位，catalog / 清单 / 树 / 会话里的
指针在复制时已全部改写。
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import struct
import time
import uuid
import zlib
from typing import Callable

from .blockstore import (
    HEADER_SIZE,
    KIND_DATA,
    KIND_MANIFEST,
    KIND_TREE,
    MAGIC,
    PAYLOAD_SIZE,
    PHYS,
    BlockStore,
    CorruptionError,
    _HEADER,
)

COMPACT_DIR = "compact"
SHADOW_NAME = "shadow.dat"
JOURNAL_NAME = "moves.log"
STATE_NAME = "state.json"
COMMIT_NAME = "commit.json"
LOCK_NAME = "lock"

_JOURNAL_REC = struct.Struct(">QQ")
_U64 = struct.Struct(">Q")
_STATE_TMP = "state.json.tmp"


class CompactionBusy(Exception):
    """另一个整理进程仍在运行（持有 compact/lock）。"""


class CompactionError(Exception):
    """整理过程中的状态/一致性错误。"""


def compact_dir(repo_dir: str) -> str:
    return os.path.join(repo_dir, COMPACT_DIR)


def has_resumable_state(repo_dir: str) -> bool:
    """存在搬移阶段留下的进度（被杀/暂停/中断），可继续整理。"""
    cdir = compact_dir(repo_dir)
    state = os.path.join(cdir, STATE_NAME)
    if not os.path.exists(state):
        return False
    try:
        with open(state, "rb") as fh:
            phase = json.loads(fh.read().decode("utf-8")).get("phase")
    except (OSError, ValueError):
        return False
    return phase in ("copying", "paused", "stopped")


def compaction_status(repo_dir: str) -> dict:
    """读取整理状态（无状态时返回 phase=idle）。"""
    cdir = compact_dir(repo_dir)
    out: dict = {"phase": "idle"}
    sp = os.path.join(cdir, STATE_NAME)
    if os.path.exists(sp):
        try:
            with open(sp, "rb") as fh:
                out.update(json.loads(fh.read().decode("utf-8")))
        except (OSError, ValueError) as exc:
            out = {"phase": "unreadable", "error": str(exc)}
    if os.path.exists(os.path.join(cdir, COMMIT_NAME)):
        out["commit_pending"] = True
    return out


# ---------------------------------------------------------------------
# 可达性扫描（与 BlockStore.gc 的指针跟随规则保持一致，但只枚举不回收）
# ---------------------------------------------------------------------

def reachable_closure(bs: BlockStore, roots: list[int]) -> list[int]:
    """从 roots 出发扫描所有可达块，返回排序后的块号列表。

    扫描规则与 GC 标记完全一致：T 节点全量扫描 512 个 u64；
    M 清单只扫头部 8 个 u64（root/depth/page_count/page_size/
    parent_bid/payload_len/保留），元数据整数值可能被当作指针
    追加，但它们要么落在已标记的基线块范围内，要么被范围检查过滤，
    不会导致漏标真正的引用。
    """
    total = bs.num_blocks()
    marked = bytearray(total)
    if total:
        marked[0] = 1
    stack = [b for b in roots if b is not None and 0 < b < total]
    while stack:
        bid = stack.pop()
        if bid < 0 or bid >= total or marked[bid]:
            continue
        marked[bid] = 1
        hdr, payload = bs.read_raw(bid)
        if hdr.kind == KIND_TREE:
            span = len(payload) - 7
            for off in range(0, span, 8):
                ptr = struct.unpack_from(">Q", payload, off)[0]
                if 0 < ptr < total:
                    stack.append(ptr)
        elif hdr.kind == KIND_MANIFEST:
            for off in range(0, min(64, len(payload) - 7), 8):
                ptr = struct.unpack_from(">Q", payload, off)[0]
                if 0 < ptr < total:
                    stack.append(ptr)
    return sorted(b for b in range(1, total) if marked[b])


def rewrite_payload(kind: int, payload: bytes, remap: dict[int, int]) -> bytes:
    """把块内所有块号指针按 remap 改写；非指针元数据保持不变。"""
    if kind == KIND_TREE:
        arr = bytearray(payload)
        for off in range(0, len(arr) - 7, 8):
            ptr = struct.unpack_from(">Q", arr, off)[0]
            if ptr:
                struct.pack_into(">Q", arr, off, remap.get(ptr, ptr))
        return bytes(arr)
    if kind == KIND_MANIFEST:
        arr = bytearray(payload)
        # 头部 8 个 u64 中只有 offset 0 的 root 与 offset 32 的 parent_bid
        # 是块号；其余是 depth/页数/页大小/镜像字节长度。
        for off in (0, 32):
            ptr = struct.unpack_from(">Q", arr, off)[0]
            if ptr:
                struct.pack_into(">Q", arr, off, remap.get(ptr, ptr))
        return bytes(arr)
    return payload


# ---------------------------------------------------------------------
# 提交切换的崩溃恢复（Repository 打开时调用，必须在 BlockStore.open 前）
# ---------------------------------------------------------------------

def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write_json(path: str, obj: dict) -> None:
    tmp = f"{path}.tmp.{os.getpid()}.{uuid.uuid4().hex[:12]}"
    data = json.dumps(obj, ensure_ascii=False, sort_keys=True).encode("utf-8")
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)
    _fsync_dir(os.path.dirname(path))


def _load_journal(cdir: str) -> dict[int, int]:
    remap: dict[int, int] = {}
    jp = os.path.join(cdir, JOURNAL_NAME)
    if not os.path.exists(jp):
        return remap
    with open(jp, "rb") as fh:
        data = fh.read()
    for off in range(0, len(data) - 15, 16):
        old, new = _JOURNAL_REC.unpack_from(data, off)
        remap[old] = new
    return remap


def _map_binary_lease(path: str, remap: dict[int, int]) -> bool:
    """就地改写 pins 下的二进制租约（pin=1 个 u64，stage/plan=数组）。
    长度不变，flock 仍作用于同一 inode，租约存活性探测不受影响。"""
    try:
        with open(path, "r+b") as fh:
            data = fh.read()
            if len(data) < 8 or len(data) % 8 != 0:
                return False
            out = bytearray(data)
            changed = False
            for off in range(0, len(out), 8):
                v = struct.unpack_from(">Q", out, off)[0]
                nv = remap.get(v)
                if nv is not None and nv != v:
                    struct.pack_into(">Q", out, off, nv)
                    changed = True
            if changed:
                fh.seek(0)
                fh.write(bytes(out))
                fh.flush()
                os.fsync(fh.fileno())
            return changed
    except OSError:
        return False


def _rewrite_session_files(repo_dir: str, remap: dict[int, int],
                           gen: int) -> None:
    bdir = os.path.join(repo_dir, "batches")
    if not os.path.isdir(bdir):
        return
    for sid in os.listdir(bdir):
        sdir = os.path.join(bdir, sid)
        sp = os.path.join(sdir, "session.json")
        if not os.path.isfile(sp):
            continue
        try:
            with open(sp, "rb") as fh:
                sess = json.loads(fh.read().decode("utf-8"))
        except (OSError, ValueError):
            continue
        if sess.get("compact_gen") == gen:
            continue
        changed = False
        inp = sess.get("input") or {}
        imb = inp.get("manifest_bid")
        if isinstance(imb, int) and imb in remap:
            inp["manifest_bid"] = remap[imb]
            changed = True
        for batch in sess.get("batches", []):
            pages = batch.get("pages") or {}
            for page, bid in list(pages.items()):
                if isinstance(bid, int) and bid in remap:
                    pages[page] = remap[bid]
                    changed = True
        if changed or sess.get("status") == "open":
            sess["compact_gen"] = gen
            _atomic_write_json(sp, sess)


def recover_pending_compaction(repo_dir: str, lock_fh=None) -> dict | None:
    """若存在未走完的提交状态机，幂等地完成 store/catalog 切换。

    在 Repository.__init__ 打开 BlockStore 之前调用：崩溃可能发生在
    旧 store 已改名、新 store 尚未就位的窗口，此时 store.dat 可能
    暂时不存在。
    """
    cdir = compact_dir(repo_dir)
    marker_path = os.path.join(cdir, COMMIT_NAME)
    if not os.path.exists(marker_path):
        return None
    own_lock = None
    if lock_fh is None:
        own_lock = open(os.path.join(repo_dir, "LOCK"), "a+b")
        lock_fh = own_lock
    fcntl.flock(lock_fh, fcntl.LOCK_EX)
    try:
        with open(marker_path, "rb") as fh:
            marker = json.loads(fh.read().decode("utf-8"))
        gen = marker.get("gen", 1)
        remap = _load_journal(cdir)
        store_path = os.path.join(repo_dir, "store.dat")
        bak_path = os.path.join(repo_dir, marker.get(
            "old_bak", f"store.dat.old.{marker.get('uuid', 'x')}"))
        shadow_path = os.path.join(cdir, SHADOW_NAME)
        catalog_new = marker.get("catalog_new")
        if catalog_new and not os.path.isabs(catalog_new):
            catalog_new = os.path.join(repo_dir, catalog_new)
        catalog_path = os.path.join(repo_dir, "catalog")

        def persist(stage: str) -> None:
            marker["stage"] = stage
            _atomic_write_json(marker_path, marker)

        # 步骤 1：旧 store.dat -> 备份名（若尚未完成）
        if os.path.exists(store_path) and not os.path.exists(bak_path):
            os.rename(store_path, bak_path)
            _fsync_dir(repo_dir)
            persist("old_renamed")
        elif not os.path.exists(store_path) and not os.path.exists(bak_path):
            raise CompactionError(
                f"整理提交状态异常：store.dat 与备份均不存在（{marker}）")

        # 步骤 2：影子文件 -> store.dat
        if (not os.path.exists(store_path) and os.path.exists(shadow_path)):
            os.rename(shadow_path, store_path)
            _fsync_dir(repo_dir)
            persist("shadow_in")

        # 步骤 3：新 catalog 原子替换
        if catalog_new and os.path.exists(catalog_new):
            os.replace(catalog_new, catalog_path)
            _fsync_dir(repo_dir)
            persist("catalog_in")

        # 新 store 没有旧空闲链表：把 free 链表头重置为 NULL
        try:
            head_path = store_path + ".free"
            tmp = f"{head_path}.tmp.recover.{os.getpid()}.{uuid.uuid4().hex[:8]}"
            with open(tmp, "wb") as fh:
                fh.write(_U64.pack(0))
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, head_path)
            _fsync_dir(repo_dir)
        except OSError:
            pass

        # 步骤 4：改写租约 / 分批会话中的旧块号（幂等）。
        # 若上一次运行已把 marker 推进到 refs_done，说明改写已完成，
        # 恢复时不得对二进制租约二次映射。
        if marker.get("stage") != "refs_done":
            pin_dir = os.path.join(repo_dir, "pins")
            if os.path.isdir(pin_dir):
                for name in os.listdir(pin_dir):
                    if name.startswith(("pin_", "stage_")):
                        _map_binary_lease(os.path.join(pin_dir, name), remap)
            _rewrite_session_files(repo_dir, remap, gen)
            persist("refs_done")

        # 步骤 5：清理旧 store 与整理中间文件
        with contextlib.suppress(OSError):
            os.unlink(bak_path)
        for junk in (JOURNAL_NAME, COMMIT_NAME):
            with contextlib.suppress(OSError):
                os.unlink(os.path.join(cdir, junk))
        _atomic_write_json(os.path.join(cdir, STATE_NAME),
                           {"phase": "done", "gen": gen,
                            "finished": time.time()})
        _fsync_dir(cdir)
        _fsync_dir(repo_dir)
        return marker
    finally:
        fcntl.flock(lock_fh, fcntl.LOCK_UN)
        if own_lock is not None:
            with contextlib.suppress(OSError):
                own_lock.close()


# ---------------------------------------------------------------------
# 整理器
# ---------------------------------------------------------------------

class Compactor:
    """增量搬移 + 影子重建 + 原子切换。一个实例对应一次整理运行。"""

    def __init__(self, repo, resume: bool | None = None):
        self.repo = repo
        self.repo_dir = repo.dir
        self.bs: BlockStore = repo.bs
        self.cdir = compact_dir(self.repo_dir)
        os.makedirs(self.cdir, exist_ok=True)
        self.lock_path = os.path.join(self.cdir, LOCK_NAME)
        self.state_path = os.path.join(self.cdir, STATE_NAME)
        self.journal_path = os.path.join(self.cdir, JOURNAL_NAME)
        self.shadow_path = os.path.join(self.cdir, SHADOW_NAME)
        self._singleton_fh = None
        self._shadow_fd = None
        self._journal_fh = None
        self._plan_path: str | None = None
        self._plan_fh = None
        self.gen = int(compaction_status(self.repo_dir).get("gen", 0)) + 1
        if resume is None:
            resume = has_resumable_state(self.repo_dir)
        self.resume = resume
        # old_bid -> new_target_slot（含断点续跑保留的已完成映射）
        self.remap: dict[int, int] = {}
        self.closure: list[int] = []
        self.copied = 0
        self._result: dict = {}

    # ---------- 单例锁 / 状态 ----------

    def acquire_singleton(self) -> None:
        fh = open(self.lock_path, "a+b")
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            fh.close()
            raise CompactionBusy("已有整理进程在运行（compact/lock 被占用）") from exc
        fh.write(f"{os.getpid()}\n".encode())
        fh.flush()
        self._singleton_fh = fh

    def release_singleton(self) -> None:
        if self._singleton_fh is not None:
            with contextlib.suppress(OSError):
                fcntl.flock(self._singleton_fh, fcntl.LOCK_UN)
                self._singleton_fh.close()
            self._singleton_fh = None
        with contextlib.suppress(OSError):
            os.unlink(self.lock_path)

    def write_state(self, phase: str, **extra) -> None:
        state = {"gen": self.gen, "phase": phase,
                 "pid": os.getpid(), "updated": time.time(),
                 "moved": self.copied, "total": len(self.closure)}
        state.update(extra)
        _atomic_write_json(self.state_path, state)

    # ---------- 准备：根集合、闭包、目标编号、计划租约 ----------

    def _current_roots(self) -> list[int]:
        catalog = self.repo._read_catalog()
        return self.repo._gc_roots(catalog)

    def prepare(self) -> None:
        if self.resume:
            self.remap = _load_journal(self.cdir)
            self.gen = max(self.gen, int(
                compaction_status(self.repo_dir).get("gen", self.gen)))
        # 根快照 + 闭包扫描 + 计划租约在全局 LOCK 内一次完成，避免与
        # 并发删除/GC 交错；复制阶段释放锁，暂停期间其他进程可正常操作。
        with self.repo._locked():
            roots = self._current_roots()
            closure_set = set(reachable_closure(self.bs, roots))
            # 保留断点前已复制块的目标槽；其余块按块号升序紧凑编号，
            # 新编号从已用最大槽 +1 开始，保证目标唯一且布局连续。
            preserved = dict(self.remap)
            next_target = max(preserved.values(), default=0) + 1
            remap = dict(preserved)
            for bid in sorted(closure_set):
                if bid not in remap:
                    remap[bid] = next_target
                    next_target += 1
            self.remap = remap
            self.closure = sorted(closure_set)
            # 计划租约：整理进程存活期间，GC 不得回收计划内任何块
            content = b"".join(_U64.pack(b) for b in self.closure)
            self._plan_path, self._plan_fh = self.repo._make_lease(
                "plan", content)
        # 影子文件：续跑时复用；全新运行时重建
        if self.resume and os.path.exists(self.shadow_path):
            self._shadow_fd = os.open(
                self.shadow_path, os.O_RDWR)
        else:
            with contextlib.suppress(OSError):
                os.unlink(self.shadow_path)
            self._shadow_fd = os.open(
                self.shadow_path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o644)
        self._journal_fh = open(self.journal_path, "ab", buffering=0)
        self.write_state("copying",
                         resumed=self.resume,
                         preserved=len(preserved))

    # ---------- 单块搬移 ----------

    def copy_one(self, bid: int) -> int:
        target = self.remap[bid]
        _hdr, payload = self.bs.read_raw(bid)
        new_payload = rewrite_payload(_hdr.kind, payload, self.remap)
        crc = zlib.crc32(new_payload) & 0xFFFFFFFF
        header = _HEADER.pack(MAGIC, target, _hdr.kind, crc,
                              len(new_payload), b"\x00" * 11)
        block = header + new_payload
        block += b"\x00" * (PHYS - len(block))
        os.pwrite(self._shadow_fd, block, target * PHYS)
        # 日志记录在影子写之后；16 字节单记录 write 对 SIGKILL 可见
        self._journal_fh.write(_JOURNAL_REC.pack(bid, target))
        self.copied += 1
        return target

    def checkpoint(self, force_fsync: bool = False) -> None:
        if self._shadow_fd is not None:
            os.fsync(self._shadow_fd)
        if self._journal_fh is not None:
            self._journal_fh.flush()
        self.write_state("copying")

    # ---------- 完整复制循环（带暂停门禁） ----------

    def copy_all(self, *, pause_after: int | None = None,
                 ready_file: str | None = None,
                 gate_file: str | None = None,
                 checkpoint_every: int = 32) -> None:
        """复制全部闭包块。

        pause_after：新复制达到该块数后进入暂停（状态 paused、写
        ready_file），随后在 gate_file 出现前一直等待且不持全局 LOCK。
        gate_file 缺省为 compact/continue.gate；测试可用 SIGKILL 终止。
        """
        gate = gate_file or os.path.join(self.cdir, "continue.gate")
        new_since_pause = 0
        for bid in self.closure:
            self.copy_one(bid)
            new_since_pause += 1
            if self.copied % checkpoint_every == 0:
                self.checkpoint()
            if pause_after is not None and new_since_pause >= pause_after:
                self.checkpoint(force_fsync=True)
                self.write_state("paused", reason="pause_after",
                                 pause_after=pause_after)
                if ready_file:
                    with open(ready_file, "w") as fh:
                        fh.write(f"{os.getpid()}\n{self.copied}\n")
                # 暂停门禁：不持有任何全局锁，其他进程可正常操作仓库
                while not os.path.exists(gate):
                    time.sleep(0.05)
                with contextlib.suppress(OSError):
                    os.unlink(gate)
                self.write_state("copying", reason="resumed")
                new_since_pause = 0
        self.checkpoint(force_fsync=True)
        self.write_state("copy_done")

    # ---------- 提交：当前根再同步 + 原子切换 ----------

    def _catch_up_locked(self) -> None:
        """提交临界区内重扫当前根，复制暂停/复制期间新增的存活块。"""
        roots = self._current_roots()
        closure_set = set(reachable_closure(self.bs, roots))
        next_target = max(self.remap.values(), default=0) + 1
        added = []
        for bid in sorted(closure_set):
            if bid not in self.remap:
                self.remap[bid] = next_target
                next_target += 1
                added.append(bid)
        self.closure = sorted(set(self.closure) | closure_set)
        for bid in added:
            self.copy_one(bid)
        if added:
            self.checkpoint(force_fsync=True)

    def commit(self) -> dict:
        repo = self.repo
        marker_uuid = uuid.uuid4().hex[:12]
        bak_name = f"store.dat.old.{os.getpid()}.{marker_uuid}"
        catalog_new = os.path.join(
            repo.dir, f"catalog.compact.{os.getpid()}.{marker_uuid}")
        marker_path = os.path.join(self.cdir, COMMIT_NAME)

        with repo._locked():
            # 1) 与最新 catalog/租约/会话再同步
            self._catch_up_locked()

            # 2) 写新 catalog（块号全部换成紧凑目标号）
            catalog = repo._read_catalog()
            new_catalog = {name: self.remap[bid]
                           for name, bid in catalog.items()}
            data = json.dumps({"versions": new_catalog},
                              ensure_ascii=False,
                              sort_keys=True).encode("utf-8")
            with open(catalog_new, "wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())

            # 3) 提交状态机标记（恢复协议依据）
            marker = {"gen": self.gen, "uuid": marker_uuid,
                      "stage": "ready", "old_bak": bak_name,
                      "catalog_new": os.path.basename(catalog_new),
                      "shadow": SHADOW_NAME}
            _atomic_write_json(marker_path, marker)

            # 影子/日志落盘后关闭本进程持有的旧 store fd
            self.checkpoint(force_fsync=True)
            with contextlib.suppress(OSError):
                if self._shadow_fd is not None:
                    os.close(self._shadow_fd)
                    self._shadow_fd = None
            if self._journal_fh is not None:
                self._journal_fh.close()
                self._journal_fh = None
            with contextlib.suppress(OSError):
                repo.bs.close()

            store_path = os.path.join(repo.dir, "store.dat")
            bak_path = os.path.join(repo.dir, bak_name)
            shadow_path = self.shadow_path
            catalog_path = os.path.join(repo.dir, "catalog")

            # 4) 三文件切换（每步更新 marker，崩溃可幂等续跑）
            os.rename(store_path, bak_path)
            _fsync_dir(repo.dir)
            marker["stage"] = "old_renamed"
            _atomic_write_json(marker_path, marker)

            os.rename(shadow_path, store_path)
            _fsync_dir(repo.dir)
            marker["stage"] = "shadow_in"
            _atomic_write_json(marker_path, marker)

            os.replace(catalog_new, catalog_path)
            _fsync_dir(repo.dir)
            marker["stage"] = "catalog_in"
            _atomic_write_json(marker_path, marker)

            # 5) 新 store 空闲链表头重置
            head_path = store_path + ".free"
            tmp = f"{head_path}.tmp.{os.getpid()}.{marker_uuid}"
            with open(tmp, "wb") as fh:
                fh.write(_U64.pack(0))
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, head_path)
            _fsync_dir(repo.dir)

            # 6) 改写存活租约 / 分批会话中的旧块号
            pin_dir = os.path.join(repo.dir, "pins")
            if os.path.isdir(pin_dir):
                for name in os.listdir(pin_dir):
                    if name.startswith(("pin_", "stage_")):
                        _map_binary_lease(
                            os.path.join(pin_dir, name), self.remap)
            _rewrite_session_files(repo.dir, self.remap, self.gen)
            marker["stage"] = "refs_done"
            _atomic_write_json(marker_path, marker)

            # 7) 删除旧 store —— 空间真正归还文件系统
            os.unlink(bak_path)
            _fsync_dir(repo.dir)

            # 8) 清理计划租约与中间日志，写完成状态
            if self._plan_path:
                with contextlib.suppress(OSError):
                    self._plan_fh.close()
                    os.unlink(self._plan_path)
                self._plan_path = None
            for junk in (JOURNAL_NAME, COMMIT_NAME):
                with contextlib.suppress(OSError):
                    os.unlink(os.path.join(self.cdir, junk))
            _atomic_write_json(self.state_path,
                               {"phase": "done", "gen": self.gen,
                                "finished": time.time(),
                                "blocks": len(self.remap)})
            _fsync_dir(self.cdir)
            _fsync_dir(repo.dir)
            self._result = {"phase": "done", "blocks": len(self.remap),
                            "gen": self.gen}
            return dict(self._result)

    def run(self, *, pause_after: int | None = None,
            ready_file: str | None = None,
            gate_file: str | None = None) -> dict:
        self.acquire_singleton()
        try:
            self.prepare()
            self.copy_all(pause_after=pause_after,
                          ready_file=ready_file,
                          gate_file=gate_file)
            return self.commit()
        finally:
            # 提交成功后单例锁文件已随 release 清理；异常路径也要释放
            if self._shadow_fd is not None:
                with contextlib.suppress(OSError):
                    os.close(self._shadow_fd)
            if self._journal_fh is not None:
                with contextlib.suppress(OSError):
                    self._journal_fh.close()
            if self._plan_fh is not None:
                with contextlib.suppress(OSError):
                    self._plan_fh.close()
            self.release_singleton()


def run_compaction(repo, *, resume: bool | None = None, **kw) -> dict:
    """Repository.compact 的入口：自动识别断点续跑。"""
    c = Compactor(repo, resume=resume)
    return c.run(**kw)


def compact_repository(repo_dir: str, *, resume: bool | None = None,
                        **kw) -> dict:
    """便捷入口：打开仓库并运行一次整理（供脚本/测试直接调用）。"""
    from .repository import Repository  # 延迟导入避免循环依赖
    with Repository.open(repo_dir) as repo:
        return repo.compact(resume=resume, **kw)
