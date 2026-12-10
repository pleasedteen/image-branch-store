"""带校验和的块存储层。

磁盘布局（仓库目录/store.dat，全部本地文件，无外部依赖）：

    物理块大小 PHYS = 4128 字节 = 32 字节块头 + 4096 字节负载
    块头 = magic(4) + bid(8) + kind(1) + crc32(4) + payload_len(4)
           + reserved(11)
    - crc32 覆盖 负载前 payload_len 字节
    - bid 为物理块号（0 开始）；bid 0 保留为"空指针"
    - kind: D 数据块 / T 页树节点 / M 版本清单 / F 空闲表 / X 已释放

空闲表 (free list)：普通链表块，kind='F'，负载为 8 字节整数数组；
回收后的块号进空闲表，新写入优先复用，做到"空间回收后供后续写入复用"。

崩溃语义：进程被 kill -9 后，store.dat 里只可能残留已完整写入但
无任何根引用的块（孤儿）。重开仓库时标记-清扫会把它们识别为空闲，
仍然可以回收。
"""

from __future__ import annotations

import contextlib
import os
import struct
import uuid
import zlib
from dataclasses import dataclass

MAGIC = b"IMBL"
HEADER_SIZE = 32
PAYLOAD_SIZE = 4096
PHYS = HEADER_SIZE + PAYLOAD_SIZE

KIND_DATA = ord("D")
KIND_TREE = ord("T")
KIND_MANIFEST = ord("M")
KIND_FREE = ord("F")
KIND_TOMB = ord("X")

# bid 0 作为 NULL 使用；首个可用块从 1 开始
NULL = 0

_HEADER = struct.Struct(">4sQBII11s")


class BlockError(Exception):
    """块存储通用错误。"""


class CorruptionError(BlockError):
    """块头/校验和损坏。参数为受影响的逻辑页号集合（可能为空）。"""

    def __init__(self, message: str, pages: set[int] | None = None,
                 block_id: int | None = None):
        super().__init__(message)
        self.pages: set[int] = set(pages or ())
        self.block_id = block_id


@dataclass
class BlockHeader:
    bid: int
    kind: int
    payload_len: int
    crc: int


def _pack_header(bid: int, kind: int, payload: bytes) -> bytes:
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return _HEADER.pack(MAGIC, bid, kind, crc, len(payload), b"\x00" * 11)


class BlockStore:
    """单文件块存储。同一时刻可有多个进程/线程以读写方式打开，
    通过仓库目录下的 LOCK 协同。"""

    def __init__(self, path: str):
        self.path = path
        self._file = open(path, "r+b", buffering=0)
        # 进程内写串行化（多线程时）。跨进程串行化由仓库 LOCK 保证；
        # 块号不做进程内缓存，统一以文件 EOF 为权威（见 num_blocks）。
        from threading import RLock
        self._lock = RLock()

    # ---------- 生命周期 ----------

    @classmethod
    def create(cls, repo_dir: str) -> "BlockStore":
        path = os.path.join(repo_dir, "store.dat")
        if os.path.exists(path):
            raise BlockError(f"仓库已存在: {repo_dir}")
        os.makedirs(repo_dir, exist_ok=True)
        with open(path, "wb") as fh:
            # 预占 bid 0，使真实块号从 1 开始
            fh.write(b"\x00" * PHYS)
            fh.flush()
            os.fsync(fh.fileno())
        return cls(path)

    @classmethod
    def open(cls, repo_dir: str) -> "BlockStore":
        path = os.path.join(repo_dir, "store.dat")
        if not os.path.exists(path):
            raise BlockError(f"仓库不存在: {repo_dir}")
        return cls(path)

    def close(self) -> None:
        with self._lock:
            if not self._file.closed:
                self._file.flush()
                os.fsync(self._file.fileno())
                self._file.close()

    def _reopen_if_replaced(self) -> None:
        """若 store.dat 已被整理器原子替换（rename 切换），重新打开新 inode。

        长生命周期进程（如跨整理等待余页的分批保存方）持有的旧 fd
        仍指向被改名/删除的旧 inode；下一次操作前检测路径 inode 变化
        并切换到新 store，使旧块号经调用方持久化的重映射继续可用。
        调用方必须已持有 self._lock（RLock 可重入）。
        """
        try:
            st_path = os.stat(self.path)
            st_fd = os.fstat(self._file.fileno())
        except OSError:
            return
        if (st_path.st_ino, st_path.st_dev) != (st_fd.st_ino, st_fd.st_dev):
            with contextlib.suppress(OSError):
                self._file.close()
            self._file = open(self.path, "r+b", buffering=0)

    def __enter__(self) -> "BlockStore":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # ---------- 原始读写 ----------

    def _read_header(self, bid: int) -> BlockHeader:
        self._file.seek(bid * PHYS)
        raw = self._file.read(HEADER_SIZE)
        if len(raw) < HEADER_SIZE:
            raise CorruptionError(f"块 {bid} 头部截断", block_id=bid)
        magic, stored_bid, kind, crc, payload_len, _ = _HEADER.unpack(raw)
        if magic != MAGIC:
            raise CorruptionError(f"块 {bid} magic 不匹配", block_id=bid)
        if stored_bid != bid:
            raise CorruptionError(
                f"块 {bid} 头部记录的块号为 {stored_bid}", block_id=bid)
        return BlockHeader(bid, kind, payload_len, crc)

    def read_raw(self, bid: int) -> tuple[BlockHeader, bytes]:
        """读取一个块，校验 magic / 块号 / CRC32。"""
        with self._lock:
            self._reopen_if_replaced()
            hdr = self._read_header(bid)
            self._file.seek(bid * PHYS + HEADER_SIZE)
            payload = self._file.read(hdr.payload_len)
            if len(payload) != hdr.payload_len:
                raise CorruptionError(
                    f"块 {bid} 负载截断（需要 {hdr.payload_len} 字节）",
                    block_id=bid)
            actual = zlib.crc32(payload) & 0xFFFFFFFF
            if actual != hdr.crc:
                raise CorruptionError(
                    f"块 {bid} 校验和不匹配（存储 {hdr.crc:#x} / "
                    f"计算 {actual:#x}）", block_id=bid)
            return hdr, payload

    def write_raw(self, bid: int, kind: int, payload: bytes) -> None:
        if len(payload) > PAYLOAD_SIZE:
            raise BlockError(f"负载超过 {PAYLOAD_SIZE} 字节")
        with self._lock:
            self._reopen_if_replaced()
            self._file.seek(bid * PHYS)
            block = _pack_header(bid, kind, payload) + payload
            # 零填充到完整物理槽，保证紧密布局且大小可精确核算
            block += b"\x00" * (PHYS - len(block))
            self._file.write(block)
            # 写后读校验交给调用方按需进行；fsync 在发布点统一做

    def alloc(self, kind: int, payload: bytes) -> int:
        """分配并写入一个块，优先复用空闲块。

        新块号取当前文件 EOF，因此即便另一进程刚刚扩展或截断过文件，
        本进程也不会用到失效的缓存块号（调用方通过仓库 LOCK/租约
        保证该操作的跨进程安全）。
        """
        with self._lock:
            self._reopen_if_replaced()
            bid = self._pop_free()
            if bid is None:
                bid = self.num_blocks()
            self.write_raw(bid, kind, payload)
            return bid

    def num_blocks(self) -> int:
        """以文件实际大小为准计算下一块号；其他进程的截断/扩展即时可见。"""
        with self._lock:
            self._reopen_if_replaced()
            self._file.flush()
            return os.path.getsize(self.path) // PHYS

    def file_size(self) -> int:
        return os.path.getsize(self.path)

    # ---------- 空闲表 ----------

    def _free_chain_head(self) -> int:
        head_path = self.path + ".free"
        if not os.path.exists(head_path):
            return NULL
        with open(head_path, "rb") as fh:
            data = fh.read(8)
        if len(data) != 8:
            return NULL
        return struct.unpack(">Q", data)[0]

    def _set_free_chain_head(self, head: int) -> None:
        head_path = self.path + ".free"
        # 临时名带 pid+uuid，避免多进程并发更新链表头时互相重名替换
        tmp = f"{head_path}.tmp.{os.getpid()}.{uuid.uuid4().hex[:12]}"
        with open(tmp, "wb") as fh:
            fh.write(struct.pack(">Q", head))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, head_path)
        # fsync 目录，保证 replace 持久化
        self._fsync_dir(os.path.dirname(head_path))

    @staticmethod
    def _fsync_dir(dir_path: str) -> None:
        fd = os.open(dir_path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _pop_free(self) -> int | None:
        """从空闲链表取一个块号；调用方已持锁并处于全局 LOCK 临界区。
        整块取出，链表的拆分/重建统一交给 GC，避免并发下的链块分配。"""
        head = self._free_chain_head()
        if head == NULL:
            return None
        try:
            hdr, payload = self.read_raw(head)
        except CorruptionError:
            # 空闲表自身损坏不静默丢块；交给 GC 重建
            return None
        if hdr.kind != KIND_FREE or len(payload) % 8 != 0:
            return None
        entries = struct.unpack(f">{len(payload)//8}Q", payload)
        next_head = entries[0]
        self._set_free_chain_head(next_head)
        return head

    # ---------- 标记-清扫 GC ----------

    def gc(self, roots: list[int]) -> tuple[int, list[int]]:
        """从 roots（版本清单块号）出发做可达性分析，回收所有
        不可达块。返回 (回收块数, 被回收块号列表)。

        标记过程中遇到校验和损坏会抛 CorruptionError，绝不回收
        仍被引用的块。
        """
        with self._lock:
            total = self.num_blocks()
            marked = bytearray(total)
            marked[0] = 1
            # 空闲链表块本身不被版本引用，GC 会统一重建，先标记为可达
            # 以免在清扫阶段被当成需要回收的"新垃圾"重复计数。
            # 旧链表若损坏/成环也不影响正确性：它整体会被新链表取代。
            fh = self._free_chain_head()
            seen_chain: set[int] = set()
            while fh != NULL and fh < total and fh not in seen_chain:
                seen_chain.add(fh)
                marked[fh] = 1
                try:
                    hdr, payload = self.read_raw(fh)
                    if hdr.kind != KIND_FREE or len(payload) < 8:
                        break
                    fh = struct.unpack_from(">Q", payload, 0)[0]
                except CorruptionError:
                    break
            stack = [b for b in roots if b != NULL]
            corrupt: list[CorruptionError] = []
            while stack:
                bid = stack.pop()
                if bid < 0 or bid >= total or marked[bid]:
                    continue
                marked[bid] = 1
                try:
                    hdr, payload = self.read_raw(bid)
                except CorruptionError as exc:
                    corrupt.append(exc)
                    continue
                # 跟随块内指针：页树节点是纯 u64 数组，可全量扫描；
                # 版本清单只在固定 64 字节指针头内放块号，尾部 JSON 不扫，
                # 避免把字符串里的巧合字节误当成指针。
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
            if corrupt:
                # 把所有损坏位置汇总抛出
                pages: set[int] = set()
                for exc in corrupt:
                    pages |= exc.pages
                first = corrupt[0]
                raise CorruptionError(
                    f"GC 标记阶段发现 {len(corrupt)} 个损坏块: {first}",
                    pages=pages, block_id=first.block_id)

            garbage = [b for b in range(1, total) if not marked[b]]
            # 注意：garbage 不含旧空闲链表块；它们将被下面重建的新链表取代
            # 尾部连续垃圾直接截断文件，真正把空间还给文件系统；
            # 内部空闲块进空闲表供后续写入复用。
            live_end = total
            while live_end > 1 and not marked[live_end - 1]:
                live_end -= 1
            interior = [b for b in garbage if b < live_end]
            for bid in interior:
                # 覆写成墓碑（覆盖旧内容，避免旧数据被误读）
                self.write_raw(bid, KIND_TOMB, b"")
            if live_end < total:
                self._file.flush()
                os.ftruncate(self._file.fileno(), live_end * PHYS)
            self._persist_free_list(interior)
            return len(garbage), garbage

    def _persist_free_list(self, bids: list[int]) -> None:
        """把 bids 写成新的空闲链表（首项为 next 指针）。"""
        head = NULL
        # 反向处理，使 bids 的顺序大致保持
        cap = PAYLOAD_SIZE // 8
        chunks: list[list[int]] = []
        rest = list(bids)
        while rest:
            chunks.append(rest[: cap - 1])
            rest = rest[cap - 1:]
        for chunk in reversed(chunks):
            entries = [head] + chunk
            new_head = self.num_blocks()       # 截断后从新 EOF 追加
            self.write_raw(new_head, KIND_FREE,
                           struct.pack(f">{len(entries)}Q", *entries))
            head = new_head
        self._set_free_chain_head(head)

    def fsync(self) -> None:
        with self._lock:
            self._reopen_if_replaced()
            self._file.flush()
            os.fsync(self._file.fileno())
