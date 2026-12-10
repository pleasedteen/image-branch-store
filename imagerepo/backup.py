"""本地增量备份：只读全量备份 + 顺序增量 + 任意时点恢复。

备份集目录布局::

    <backup_dir>/
      backup.json        备份集元信息（set_id / 创建时间 / 全量与增量目录名）
      full.imrb          只读全量备份容器（store.dat 原样字节 + catalog 原样字节）
      increments/
        000001.imbi      第 1 笔成功操作（save / merge / delete）的增量
        000002.imbi      第 2 笔 ……

语义保证（对应需求）：

1. 全量备份是创建时刻仓库的完整块镜像与 catalog，文件置为只读；增量只记录
   该次操作实际写入（含复用块号被覆写）的块负载，按源仓物理块号 bid 索引，
   并附操作结束时 catalog 的原始字节。
2. 恢复时把全量 store.dat 复制到新仓，按序号顺序在相同 bid 上重放增量块，
   再写入最后一个已应用增量携带的 catalog。块号布局与源仓一致，因此树内
   指针、清单父链、版本名、备注/时间戳以及全部镜像字节都与当时逐字节一致。
   删除后重用的版本名、旧作业在删除/重用之后才提交产生的新名字，都会被
   catalog 快照与清单块原样复现。
3. 每个备份制品都是 ``MAGIC + TLV 段 + CRC32`` 的自校验容器；最后一笔增量
   只收到一部分（截断、TLV 越界或 CRC 不符）时，恢复自动停在最后一笔完整
   增量，并可在恢复出的仓库上继续正常保存。
4. 增量不含基线本体，只含变更块；16 MiB 基线、16 次操作、累计 ≤64 个
   4 KiB 页改动时，增量总量约为数百 KiB，远低于 2 MiB 上限。
"""

from __future__ import annotations

import contextlib
import json
import os
import struct
import time
import uuid
import zlib
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .blockstore import BlockStore

if TYPE_CHECKING:  # 避免与 repository 形成运行时循环导入
    from .repository import Repository

# ---------------------------------------------------------------------
# 常量与容器格式
# ---------------------------------------------------------------------

SET_FORMAT = "imrb-set/1"
FULL_FILE = "full.imrb"
SET_FILE = "backup.json"
INC_DIR = "increments"
INC_SUFFIX = ".imbi"
TARGET_FILE = "backup-target.json"

FULL_MAGIC = b"IMRBFUL1"   # 8 字节
INC_MAGIC = b"IMRBINC1"    # 8 字节

TAG_META = 1     # JSON 元信息
TAG_STORE = 2    # 全量：store.dat 原样字节
TAG_CATALOG = 3  # catalog 原样字节
TAG_BLOCKS = 4   # 增量：块记录流

_CRC = struct.Struct(">I")
_TLV_HEAD = struct.Struct(">BQ")
_BLOCK_HEAD = struct.Struct(">QBI")  # bid(u64) kind(u8) payload_len(u32)，无对齐填充


class BackupError(Exception):
    """备份/恢复通用错误。"""


class BackupFormatError(BackupError):
    """备份制品格式非法或校验失败。"""


class IncompleteIncrement(BackupFormatError):
    """增量只收到一部分（截断 / CRC 不符 / 长度越界）。"""


# ---------------------------------------------------------------------
# 容器编解码
# ---------------------------------------------------------------------

def _pack_container(magic: bytes, sections: list[tuple[int, bytes]]) -> bytes:
    body = bytearray(magic)
    for tag, data in sections:
        body += _TLV_HEAD.pack(tag, len(data))
        body += data
    body += _CRC.pack(zlib.crc32(bytes(body)) & 0xFFFFFFFF)
    return bytes(body)


def _unpack_container(data: bytes, magic: bytes,
                      *, incomplete_cls: type[BackupFormatError] = BackupFormatError
                      ) -> dict[int, list[bytes]]:
    if len(data) < len(magic) + 4 or data[:len(magic)] != magic:
        raise BackupFormatError("备份制品 magic 不匹配或文件过短")
    body = data[:-4]
    (stored_crc,) = _CRC.unpack(data[-4:])
    if (zlib.crc32(body) & 0xFFFFFFFF) != stored_crc:
        raise incomplete_cls("CRC32 校验失败（文件可能只收到一部分或已损坏）")
    off = len(magic)
    sections: dict[int, list[bytes]] = {}
    while off < len(body):
        if len(body) - off < _TLV_HEAD.size:
            raise incomplete_cls("TLV 头被截断")
        tag, length = _TLV_HEAD.unpack_from(body, off)
        off += _TLV_HEAD.size
        if length > len(body) - off:
            raise incomplete_cls(f"TLV 段 {tag} 声明长度 {length} 超出剩余字节")
        sections.setdefault(tag, []).append(bytes(body[off:off + length]))
        off += length
    return sections


def _encode_blocks(blocks: dict[int, tuple[int, bytes]]) -> bytes:
    out = bytearray()
    for bid in sorted(blocks):
        kind, payload = blocks[bid]
        out += _BLOCK_HEAD.pack(bid, kind, len(payload))
        out += payload
    return bytes(out)


def _decode_blocks(blob: bytes) -> list[tuple[int, int, bytes]]:
    out: list[tuple[int, int, bytes]] = []
    off = 0
    while off < len(blob):
        if len(blob) - off < _BLOCK_HEAD.size:
            raise IncompleteIncrement("块记录头被截断")
        bid, kind, plen = _BLOCK_HEAD.unpack_from(blob, off)
        off += _BLOCK_HEAD.size
        if plen > 4096 or off + plen > len(blob):
            raise IncompleteIncrement(f"块 {bid} 负载截断或长度非法（{plen}）")
        out.append((bid, kind, blob[off:off + plen]))
        off += plen
    return out


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write(path: str, data: bytes, mode: int | None = None) -> None:
    """同目录 pid+uuid 临时文件 -> fsync -> replace -> fsync 目录。"""
    directory = os.path.dirname(path) or "."
    tmp = os.path.join(directory,
                       f".{os.path.basename(path)}.tmp.{os.getpid()}.{uuid.uuid4().hex[:12]}")
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    if mode is not None:
        os.chmod(tmp, mode)
    os.replace(tmp, path)
    _fsync_dir(directory)


# ---------------------------------------------------------------------
# 增量记录
# ---------------------------------------------------------------------

@dataclass
class Increment:
    seq: int
    kind: str
    created_ns: int
    info: dict[str, Any]
    catalog: bytes
    blocks: list[tuple[int, int, bytes]]
    path: str | None = None
    size: int = 0

    @property
    def block_count(self) -> int:
        return len(self.blocks)


def pack_increment(*, seq: int, kind: str, created_ns: int,
                   info: dict[str, Any], catalog: bytes,
                   blocks: dict[int, tuple[int, bytes]]) -> bytes:
    meta = {"format": SET_FORMAT, "seq": seq, "kind": kind,
            "created_ns": created_ns, "info": info}
    meta_b = json.dumps(meta, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return _pack_container(INC_MAGIC, [
        (TAG_META, meta_b),
        (TAG_CATALOG, catalog),
        (TAG_BLOCKS, _encode_blocks(blocks)),
    ])


def parse_increment_bytes(data: bytes, source: str = "<bytes>") -> Increment:
    sec = _unpack_container(data, INC_MAGIC, incomplete_cls=IncompleteIncrement)
    try:
        meta = json.loads(sec[TAG_META][0].decode("utf-8"))
        catalog = sec[TAG_CATALOG][0]
        blocks = _decode_blocks(sec[TAG_BLOCKS][0]) if TAG_BLOCKS in sec else []
    except (KeyError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BackupFormatError(f"增量 {source} 元信息损坏: {exc}") from exc
    if meta.get("seq") is None or meta.get("kind") is None:
        raise BackupFormatError(f"增量 {source} 缺少 seq/kind")
    return Increment(
        seq=int(meta["seq"]), kind=str(meta["kind"]),
        created_ns=int(meta.get("created_ns", 0)),
        info=meta.get("info", {}) or {}, catalog=catalog, blocks=blocks,
        size=len(data))


def parse_increment_file(path: str) -> Increment:
    try:
        with open(path, "rb") as fh:
            data = fh.read()
    except OSError as exc:
        raise BackupError(f"无法读取增量 {path}: {exc}") from exc
    rec = parse_increment_bytes(data, os.path.basename(path))
    rec.path = path
    return rec


# ---------------------------------------------------------------------
# 操作捕获会话：安装为 BlockStore 的写观察器，收集本次操作写入的块
# ---------------------------------------------------------------------

class CaptureSession:
    """一次 save/merge/delete 操作期间的块写入收集器（bid -> 最后写入）。"""

    def __init__(self, kind: str, info: dict[str, Any] | None = None):
        self.kind = kind
        self.info: dict[str, Any] = dict(info or {})
        self.blocks: dict[int, tuple[int, bytes]] = {}
        self.seq: int | None = None

    def observe(self, bid: int, kind: int, payload: bytes) -> None:
        # 同一 bid 在一次操作内可能被写多次（例如先分配后覆写），以最后为准
        self.blocks[int(bid)] = (int(kind), bytes(payload))


# ---------------------------------------------------------------------
# 备份集
# ---------------------------------------------------------------------

class BackupSet:
    """一个备份集目录：一份只读全量 + 有序增量目录。"""

    def __init__(self, backup_dir: str, info: dict[str, Any] | None = None):
        self.dir = os.path.abspath(backup_dir)
        self.info = info or {}

    # ---------- 创建 / 打开 ----------

    @classmethod
    def create_full(cls, repo: "Repository | str", backup_dir: str,
                    *, note: str = "", register: bool = True) -> "BackupSet":
        """从现有仓库创建只读全量备份（一致性快照）。

        接受 ``Repository`` 或仓库目录路径。全量容器写入后 chmod 0444，
        任何后续增量都只写入 ``increments/``，不会修改全量。

        ``register=True``（默认）时把该备份集登记为源仓的增量目标：
        在仓库目录写 ``backup-target.json``，使之后任何进程打开该仓执行
        save/merge/delete 都自动追加增量；若传入的是活的 ``Repository``
        实例，同时在该实例上挂接捕获。传 ``register=False`` 则只做快照。
        """
        from .repository import Repository  # 运行时局部导入，避免循环

        if isinstance(repo, Repository):
            repo_dir = repo.dir
            lock_cm = repo._locked()
        else:
            repo_dir = os.path.abspath(os.fspath(repo))
            lock_cm = contextlib.nullcontext()
        bdir = os.path.abspath(backup_dir)
        os.makedirs(bdir, exist_ok=True)
        inc_dir = os.path.join(bdir, INC_DIR)
        os.makedirs(inc_dir, exist_ok=True)
        full_path = os.path.join(bdir, FULL_FILE)
        if os.path.exists(full_path):
            raise BackupError(f"全量备份已存在且为只读，不能覆盖: {full_path}")

        with lock_cm:
            store_path = os.path.join(repo_dir, "store.dat")
            catalog_path = os.path.join(repo_dir, "catalog")
            if not os.path.exists(store_path):
                raise BackupError(f"不是有效的镜像仓（缺少 store.dat）: {repo_dir}")
            with open(store_path, "rb") as fh:
                store_bytes = fh.read()
            if not os.path.exists(catalog_path):
                raise BackupError(f"仓库缺少 catalog: {catalog_path}")
            with open(catalog_path, "rb") as fh:
                catalog_bytes = fh.read()
            try:
                catalog_json = json.loads(catalog_bytes.decode("utf-8"))
                versions = catalog_json.get("versions", {})
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise BackupError(f"catalog 无法解析: {exc}") from exc
            if not versions:
                raise BackupError(
                    "仓库尚无已发布版本（请先 import 基线），"
                    "不能创建有意义的全量备份")

            meta = {
                "format": SET_FORMAT,
                "created": time.time(),
                "created_ns": time.time_ns(),
                "source_repo": repo_dir,
                "note": note,
                "store_bytes": len(store_bytes),
                "catalog_versions": sorted(versions.keys()),
                "version_count": len(versions),
            }
            container = _pack_container(FULL_MAGIC, [
                (TAG_META, json.dumps(meta, ensure_ascii=False,
                                      sort_keys=True).encode("utf-8")),
                (TAG_STORE, store_bytes),
                (TAG_CATALOG, catalog_bytes),
            ])
            _atomic_write(full_path, container)
        # 全量备份置为只读（所有者仍可在必要时 chmod，但常规操作无法改写）
        with contextlib.suppress(OSError):
            os.chmod(full_path, 0o444)

        info = {
            "format": SET_FORMAT,
            "set_id": uuid.uuid4().hex,
            "created": time.time(),
            "full": FULL_FILE,
            "increment_dir": INC_DIR,
            "source_repo": repo_dir,
            "note": note,
            "full_bytes": len(container),
            "version_count": len(versions),
        }
        _atomic_write(os.path.join(bdir, SET_FILE),
                      json.dumps(info, ensure_ascii=False, sort_keys=True,
                                 indent=2).encode("utf-8"))
        bset = cls(bdir, info)
        if register:
            # 登记指针：后续新开的 CLI/库进程据此自动挂接
            write_target_pointer(repo_dir, bdir, info["set_id"])
            if isinstance(repo, Repository):
                # 当前活实例也立即开始捕获
                repo._backup_set = bset
        return bset

    @classmethod
    def open(cls, backup_dir: str) -> "BackupSet":
        bdir = os.path.abspath(backup_dir)
        if not os.path.isdir(bdir):
            raise BackupError(f"备份集目录不存在: {bdir}")
        info: dict[str, Any] = {}
        set_path = os.path.join(bdir, SET_FILE)
        if os.path.exists(set_path):
            with open(set_path, "rb") as fh:
                info = json.loads(fh.read().decode("utf-8"))
        if not os.path.exists(os.path.join(bdir, FULL_FILE)):
            raise BackupError(f"备份集缺少全量备份 {FULL_FILE}: {bdir}")
        return cls(bdir, info)

    # ---------- 路径与枚举 ----------

    @property
    def full_path(self) -> str:
        return os.path.join(self.dir, FULL_FILE)

    @property
    def increment_dir(self) -> str:
        return os.path.join(self.dir, INC_DIR)

    def increment_paths(self) -> list[str]:
        """增量路径，按序号文件名排序。

        标准布局为 ``increments/NNNNNN.imbi``；同时兼容把增量文件直接
        放在备份集根目录的投递方式（按绝对路径去重）。
        """
        paths: list[str] = []
        inc_dir = self.increment_dir
        if os.path.isdir(inc_dir):
            paths.extend(
                os.path.join(inc_dir, n) for n in os.listdir(inc_dir)
                if n.endswith(INC_SUFFIX)
                and os.path.isfile(os.path.join(inc_dir, n)))
        for n in os.listdir(self.dir):
            p = os.path.join(self.dir, n)
            if n.endswith(INC_SUFFIX) and os.path.isfile(p):
                paths.append(p)
        seen: set[str] = set()
        unique: list[str] = []
        for p in sorted(paths, key=lambda p: os.path.basename(p)):
            ap = os.path.abspath(p)
            if ap in seen:
                continue
            seen.add(ap)
            unique.append(p)
        return unique

    def next_seq(self) -> int:
        """以现有序号文件名为准分配下一个序号（调用方须在仓库 LOCK 临界区）。"""
        max_seq = 0
        for path in self.increment_paths():
            name = os.path.basename(path)
            digits = name[:-len(INC_SUFFIX)]
            if digits.isdigit():
                max_seq = max(max_seq, int(digits))
        return max_seq + 1

    def total_increment_bytes(self) -> int:
        return sum(os.path.getsize(p) for p in self.increment_paths())

    def list_increments(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for path in self.increment_paths():
            row: dict[str, Any] = {"path": path, "file": os.path.basename(path),
                                   "size": os.path.getsize(path)}
            try:
                rec = parse_increment_file(path)
                row.update(seq=rec.seq, kind=rec.kind,
                           created_ns=rec.created_ns, blocks=rec.block_count,
                           info=rec.info, complete=True)
            except BackupFormatError as exc:
                row.update(complete=False, error=str(exc))
            rows.append(row)
        return rows

    # ---------- 写入增量 ----------

    def append_increment(self, repo: "Repository",
                         session: CaptureSession) -> str:
        """把捕获到的操作写成下一笔顺序增量（调用时操作已成功且 catalog 已落盘）。"""
        catalog_path = os.path.join(repo.dir, "catalog")
        with open(catalog_path, "rb") as fh:
            catalog_bytes = fh.read()
        seq = self.next_seq()
        session.seq = seq
        data = pack_increment(
            seq=seq, kind=session.kind, created_ns=time.time_ns(),
            info=session.info, catalog=catalog_bytes, blocks=session.blocks)
        os.makedirs(self.increment_dir, exist_ok=True)
        final = os.path.join(self.increment_dir, f"{seq:06d}{INC_SUFFIX}")
        _atomic_write(final, data)
        # 刷新备份集元信息（非权威；序号以文件名/记录内 seq 为准）
        try:
            info = dict(self.info)
            info.setdefault("format", SET_FORMAT)
            info["last_seq"] = seq
            info["increment_count"] = seq
            self.info = info
            _atomic_write(os.path.join(self.dir, SET_FILE),
                          json.dumps(info, ensure_ascii=False,
                                     sort_keys=True, indent=2).encode("utf-8"))
        except OSError:
            pass
        return final

    # ---------- 恢复 ----------

    @classmethod
    def restore(cls, backup_dir: str, target_dir: str, *,
                upto: int | None = None, force: bool = False
                ) -> "RestoreReport":
        """仅凭全量备份与完整增量把仓库恢复到第 ``upto`` 笔之后（默认最后一笔
        完整增量）。最后一笔增量截断/损坏时自动跳过并回退到上一完整点。"""
        bdir = os.path.abspath(backup_dir)
        full_path = os.path.join(bdir, FULL_FILE)
        if not os.path.exists(full_path):
            raise BackupError(f"全量备份不存在: {full_path}")
        with open(full_path, "rb") as fh:
            full_data = fh.read()
        full_sec = _unpack_container(full_data, FULL_MAGIC)
        try:
            full_meta = json.loads(full_sec[TAG_META][0].decode("utf-8"))
            store_bytes = full_sec[TAG_STORE][0]
            base_catalog = full_sec[TAG_CATALOG][0]
        except (KeyError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BackupError(f"全量备份元信息损坏: {exc}") from exc

        # ---- 顺序扫描增量；遇到第一笔不完整即停（语义：最后一笔只收到部分）----
        records: list[Increment] = []
        partial_path: str | None = None
        partial_reason: str | None = None
        scan_errors: list[str] = []
        for path in cls(bdir).increment_paths():
            try:
                rec = parse_increment_file(path)
            except IncompleteIncrement as exc:
                partial_path = path
                partial_reason = str(exc)
                break
            except BackupFormatError as exc:
                # 非截断类格式错误同样不能越过：已收到的完整前缀仍可恢复
                scan_errors.append(f"{os.path.basename(path)}: {exc}")
                partial_path = path
                partial_reason = str(exc)
                break
            records.append(rec)

        if upto is not None:
            if upto < 0:
                raise BackupError("--upto 不能为负数")
            applied = [r for r in records if r.seq <= upto]
            if upto > 0 and not any(r.seq == upto for r in records):
                raise BackupError(
                    f"请求恢复到第 {upto} 笔操作，但该完整增量不存在"
                    + (f"；扫描在 {os.path.basename(partial_path)} 处中断："
                       f"{partial_reason}" if partial_path else
                       f"；现有完整序号: {[r.seq for r in records]}"))
        else:
            applied = records
        # 重放顺序以记录内 seq 为权威（文件名排序已一致，这里再兜底）
        applied.sort(key=lambda r: r.seq)

        tdir = os.path.abspath(target_dir)
        store_target = os.path.join(tdir, "store.dat")
        catalog_target = os.path.join(tdir, "catalog")
        if os.path.exists(store_target) or os.path.exists(catalog_target):
            if not force:
                raise BackupError(
                    f"目标目录已是仓库: {tdir}（如需覆盖请传 force=True）")
            for p in (store_target, catalog_target):
                with contextlib.suppress(OSError):
                    os.unlink(p)
        os.makedirs(tdir, exist_ok=True)
        os.makedirs(os.path.join(tdir, "pins"), exist_ok=True)
        lock_path = os.path.join(tdir, "LOCK")
        if not os.path.exists(lock_path):
            with open(lock_path, "w") as fh:
                fh.close()

        # ---- 写全量 store.dat（逐字节）----
        tmp_store = os.path.join(tdir,
                                f"store.dat.tmp.{os.getpid()}.{uuid.uuid4().hex[:12]}")
        with open(tmp_store, "wb") as fh:
            fh.write(store_bytes)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_store, store_target)
        _fsync_dir(tdir)

        # ---- 按序号重放增量块（保持源仓 bid）----
        bs = BlockStore.open(tdir)
        try:
            for rec in applied:
                for bid, kind, payload in rec.blocks:
                    bs.write_raw(bid, kind, payload)
            bs.fsync()
        finally:
            bs.close()

        # ---- catalog 取最后一个应用点的原始字节；无增量则用全量 catalog ----
        catalog_bytes = applied[-1].catalog if applied else base_catalog
        _atomic_write(catalog_target, catalog_bytes)

        # ---- 打开自检：所有清单块必须可解析、版本名可列出 ----
        from .repository import Repository
        versions: list[str] = []
        manifest_rows: list[dict[str, Any]] = []
        with Repository.open(tdir) as repo:
            for row in repo.list_versions():
                versions.append(row["name"])
                manifest_rows.append(row)

        return RestoreReport(
            target_dir=tdir,
            backup_dir=bdir,
            full_meta=full_meta,
            applied_seqs=[r.seq for r in applied],
            applied_kinds=[r.kind for r in applied],
            latest_seq=applied[-1].seq if applied else 0,
            partial_path=partial_path,
            partial_reason=partial_reason,
            scan_errors=scan_errors,
            versions=versions,
            version_rows=manifest_rows,
        )


@dataclass
class RestoreReport:
    target_dir: str
    backup_dir: str
    full_meta: dict[str, Any]
    applied_seqs: list[int] = field(default_factory=list)
    applied_kinds: list[str] = field(default_factory=list)
    latest_seq: int = 0
    partial_path: str | None = None
    partial_reason: str | None = None
    scan_errors: list[str] = field(default_factory=list)
    versions: list[str] = field(default_factory=list)
    version_rows: list[dict[str, Any]] = field(default_factory=list)

    @property
    def recovered_to(self) -> int:
        """恢复到的操作序号（0 表示仅全量基线）。"""
        return self.latest_seq

    def summary(self) -> str:
        lines = [
            f"恢复目标: {self.target_dir}",
            f"应用完整增量: {len(self.applied_seqs)} 笔，序号 {self.applied_seqs}",
            f"恢复到第 {self.recovered_to} 笔操作结束",
            f"版本({len(self.versions)}): {self.versions}",
        ]
        if self.partial_path:
            lines.append(f"警告: 最后一笔增量不完整，已跳过: "
                         f"{os.path.basename(self.partial_path)}（{self.partial_reason}）")
        for err in self.scan_errors:
            lines.append(f"警告: {err}")
        return "\n".join(lines)


# ---------------------------------------------------------------------
# 源仓侧的备份目标登记（backup-target.json 指针）
# ---------------------------------------------------------------------

def write_target_pointer(repo_dir: str, backup_dir: str, set_id: str) -> str:
    path = os.path.join(repo_dir, TARGET_FILE)
    data = json.dumps(
        {"format": SET_FORMAT, "backup_dir": os.path.abspath(backup_dir),
         "set_id": set_id, "attached_ns": time.time_ns()},
        ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8")
    _atomic_write(path, data)
    return path


def read_target_pointer(repo_dir: str) -> dict[str, Any] | None:
    path = os.path.join(repo_dir, TARGET_FILE)
    if not os.path.exists(path):
        return None
    try:
        with open(path, "rb") as fh:
            return json.loads(fh.read().decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None


# ---------------------------------------------------------------------
# 模块级便捷入口
# ---------------------------------------------------------------------

def create_full_backup(repo: "Repository | str", backup_dir: str,
                       *, note: str = "") -> BackupSet:
    """创建只读全量备份（``BackupSet.create_full`` 的函数式入口）。"""
    return BackupSet.create_full(repo, backup_dir, note=note)


def restore_backup(backup_dir: str, target_dir: str, *,
                   upto: int | None = None, force: bool = False
                   ) -> RestoreReport:
    """用全量 + 顺序增量恢复仓库（``BackupSet.restore`` 的函数式入口）。"""
    return BackupSet.restore(backup_dir, target_dir, upto=upto, force=force)


def increment_total_bytes(backup_dir: str) -> int:
    """备份集内全部增量资料文件的合计字节数（2 MiB 预算口径）。"""
    return BackupSet.open(backup_dir).total_increment_bytes()
