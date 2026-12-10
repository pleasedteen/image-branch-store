"""仓库门面：版本管理、作业租约、保存、三向合版、恢复、GC 与损坏报告。

并发模型（满足跨进程删除/回收要求）：

  LOCK              全局文件锁，串行化"发布、删除、GC、目录变更"
  pins/pin_*        作业对输入版本的租约：记录版本清单块号，持文件锁；
                    GC 只回收从"已发布版本 + 存活租约 + 存活暂存"
                    都不可达的块
  pins/stage_*      作业的写入暂存：新分配块号实时追加于此，持文件锁；
                    因此作业写数据期间，另一进程执行删除+GC 也不会
                    回收这些尚未发布的块
租约/暂存的存活性用 flock 非阻塞探测判断：进程被 SIGKILL 后锁自动
释放，重开仓库时残留文件被视为死租约，其块成为无引用数据，仍可回收。
发布一律走"写清单块 -> 原子替换 catalog -> fsync"，崩溃只会留下
无引用孤儿块，catalog 中永远只出现完整发布的版本。
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import signal
import struct
import time
import uuid

from . import pagetree, compaction
from .blockstore import (
    KIND_DATA,
    KIND_MANIFEST,
    NULL,
    BlockStore,
    CorruptionError,
)

PAGE_SIZE = 4096
CATALOG = "catalog"
LOCK_NAME = "LOCK"
PIN_DIR = "pins"
BATCH_DIR = "batches"

_MANIFEST_HEAD = struct.Struct(">8Q")


class VersionError(Exception):
    """版本不存在 / 状态非法等。"""


class Conflict(Exception):
    """合版冲突。conflicts 为 (逻辑页, 页内偏移, A字节, B字节) 列表。"""

    def __init__(self, conflicts: list[tuple[int, int, int, int]]):
        self.conflicts = conflicts
        locs = ", ".join(f"页{p}:偏移{o}" for p, o, _, _ in conflicts[:10])
        extra = "" if len(conflicts) <= 10 else f" 等共 {len(conflicts)} 处"
        super().__init__(f"合版冲突 {len(conflicts)} 处：{locs}{extra}（整次合版不发布）")


# ---------------------------------------------------------------------
# 块存储适配器：把作业新分配的块登记到 staging 暂存文件
# ---------------------------------------------------------------------

class _StagedStore:
    def __init__(self, bs: BlockStore, stage_path: str):
        self._bs = bs
        self._stage = open(stage_path, "ab", buffering=0)

    def alloc(self, kind: int, payload: bytes) -> int:
        bid = self._bs.alloc(kind, payload)
        self._stage.write(struct.pack(">Q", bid))
        return bid

    def read_raw(self, bid: int):
        return self._bs.read_raw(bid)

    def write_raw(self, bid: int, kind: int, payload: bytes) -> None:
        self._bs.write_raw(bid, kind, payload)

    def close(self) -> None:
        self._stage.close()


# ---------------------------------------------------------------------
# 仓库
# ---------------------------------------------------------------------

class Repository:
    def __init__(self, repo_dir: str):
        self.dir = os.path.abspath(repo_dir)
        self._lock_fh = open(os.path.join(self.dir, LOCK_NAME), "a+b")
        # 整理提交切换可能在崩溃时留下"旧 store 已改名、新 store
        # 尚未就位"的状态：必须先幂等走完切换，再打开 BlockStore。
        compaction.recover_pending_compaction(self.dir, self._lock_fh)
        self.bs = BlockStore.open(self.dir)
        self._recover_leftovers()

    # ---------- 创建/打开/关闭 ----------

    @classmethod
    def create(cls, repo_dir: str) -> "Repository":
        os.makedirs(repo_dir, exist_ok=True)
        BlockStore.create(repo_dir)
        open(os.path.join(repo_dir, LOCK_NAME), "w").close()
        os.makedirs(os.path.join(repo_dir, PIN_DIR), exist_ok=True)
        repo = cls(repo_dir)
        repo._write_catalog({})
        return repo

    @classmethod
    def open(cls, repo_dir: str) -> "Repository":
        return cls(repo_dir)

    def close(self) -> None:
        self.bs.close()
        with contextlib.suppress(OSError):
            self._lock_fh.close()

    def __enter__(self) -> "Repository":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    @contextlib.contextmanager
    def _locked(self):
        # 可重入：作业在持锁变更时，内部的 _publish / GC 等会再次进入
        fcntl.flock(self._lock_fh, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(self._lock_fh, fcntl.LOCK_UN)

    def _recover_leftovers(self) -> None:
        """重开时清理本进程残留的临时文件与死租约。

        catalog / 空闲表的临时文件名带 pid，只清理属于本进程的残留，
        绝不能删除其他存活进程正在使用的临时文件。崩溃进程留下的
        孤儿临时文件由其 pid 不再存在这一事实兜底（下次同名操作会
        覆盖；它们不影响 catalog 与 store 的一致性）。
        pins 下的死租约用 flock 探测：持锁进程已死则锁自动释放。
        """
        me = os.getpid()
        for name in list(os.listdir(self.dir)):
            if (".tmp." in name or name.endswith(".tmp")) and \
                    f".{me}." in name:
                with contextlib.suppress(OSError):
                    os.unlink(os.path.join(self.dir, name))
        pin_dir = os.path.join(self.dir, PIN_DIR)
        for name in list(os.listdir(pin_dir)):
            path = os.path.join(pin_dir, name)
            if not _lease_live(path):
                with contextlib.suppress(OSError):
                    os.unlink(path)

    # ---------- catalog ----------

    def _read_catalog(self) -> dict[str, int]:
        path = os.path.join(self.dir, CATALOG)
        if not os.path.exists(path):
            return {}
        with open(path, "rb") as fh:
            return json.loads(fh.read().decode("utf-8"))["versions"]

    def _write_catalog(self, versions: dict[str, int]) -> None:
        path = os.path.join(self.dir, CATALOG)
        # 临时名带 pid+uuid，避免多进程并发发布时互相重名替换
        tmp = os.path.join(
            self.dir,
            f"{CATALOG}.tmp.{os.getpid()}.{uuid.uuid4().hex[:12]}")
        data = json.dumps({"versions": versions},
                          ensure_ascii=False, sort_keys=True).encode("utf-8")
        with open(tmp, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        _fsync_dir(self.dir)

    # ---------- 清单 ----------

    @staticmethod
    def _pack_manifest(meta: dict, root: int, depth: int, page_count: int,
                       page_size: int, parent_bid: int, payload_len: int) -> bytes:
        head = _MANIFEST_HEAD.pack(root, depth, page_count, page_size,
                                   parent_bid, payload_len, 0, 0)
        body = json.dumps(meta, ensure_ascii=False, sort_keys=True).encode()
        assert len(head) + len(body) <= 4096
        return head + body

    def _load_manifest(self, bid: int) -> dict:
        hdr, payload = self.bs.read_raw(bid)
        if hdr.kind != KIND_MANIFEST:
            raise CorruptionError(f"块 {bid} 不是版本清单", block_id=bid)
        root, depth, page_count, page_size, parent_bid, payload_len, _, _ = \
            _MANIFEST_HEAD.unpack(payload[:64])
        meta = json.loads(payload[64:].decode("utf-8"))
        meta.update(root=root, depth=depth, page_count=page_count,
                    page_size=page_size, parent_bid=parent_bid,
                    payload_len=payload_len, bid=bid)
        return meta

    def _manifest_of(self, version: str, catalog: dict[str, int] | None = None) -> dict:
        catalog = self._read_catalog() if catalog is None else catalog
        if version not in catalog:
            raise VersionError(f"版本不存在或已删除: {version}")
        return self._load_manifest(catalog[version])

    def _find_base(self, ma: dict, mb: dict) -> dict:
        """沿父链找两个分支的共同祖先（合版基线）。基线版本父为 NULL。"""
        seen: set[int] = set()
        cur = ma
        while True:
            seen.add(cur["bid"])
            if cur["parent_bid"] == NULL:
                break
            cur = self._load_manifest(cur["parent_bid"])
        cur = mb
        while cur["bid"] not in seen:
            if cur["parent_bid"] == NULL:
                break
            cur = self._load_manifest(cur["parent_bid"])
        if cur["bid"] not in seen:
            raise VersionError("两个分支没有共同基线，无法合版")
        return cur

    # ---------- 租约 ----------

    def _make_lease(self, prefix: str, content: bytes) -> tuple[str, object]:
        pin_dir = os.path.join(self.dir, PIN_DIR)
        os.makedirs(pin_dir, exist_ok=True)
        name = f"{prefix}_{os.getpid()}_{uuid.uuid4().hex[:12]}"
        path = os.path.join(pin_dir, name)
        fh = open(path, "wb+")
        fcntl.flock(fh, fcntl.LOCK_EX)
        fh.write(content)
        fh.flush()
        os.fsync(fh.fileno())
        return path, fh

    def _live_lease_roots(self) -> list[int]:
        """GC 根集合：存活 pin 的清单块 + 存活 staging/plan 里的全部块号。"""
        roots: list[int] = []
        pin_dir = os.path.join(self.dir, PIN_DIR)
        for name in os.listdir(pin_dir):
            path = os.path.join(pin_dir, name)
            if not _lease_live(path):
                continue
            with open(path, "rb") as fh:
                data = fh.read()
            if name.startswith("pin_"):
                roots.append(struct.unpack(">Q", data[:8])[0])
            elif name.startswith(("stage_", "plan_")):
                for off in range(0, len(data) - 7, 8):
                    roots.append(struct.unpack_from(">Q", data, off)[0])
        return roots

    def _session_roots(self) -> list[int]:
        """分批保存会话根：原始输入清单块 + 各批已落盘数据块。

        会话是显式创建、跨进程/跨整理阶段的持久事务（保存方可能在
        首批回执后等待整理完成才交余页），因此只要 session.json 中
        status=open 就作为根，不依赖创建进程的 flock 存活——CLI 分批
        命令在两次调用之间并没有长生命周期持锁者。放弃的会话由
        ``BatchSession.abort``（或 CLI ``batch abort``）清理。
        """
        roots: list[int] = []
        batch_dir = os.path.join(self.dir, BATCH_DIR)
        if not os.path.isdir(batch_dir):
            return roots
        for sid in os.listdir(batch_dir):
            sdir = os.path.join(batch_dir, sid)
            sess_path = os.path.join(sdir, "session.json")
            if not os.path.isfile(sess_path):
                continue
            try:
                with open(sess_path, "rb") as fh:
                    sess = json.loads(fh.read().decode("utf-8"))
            except (OSError, ValueError):
                continue
            if sess.get("status") != "open":
                continue
            imb = (sess.get("input") or {}).get("manifest_bid")
            if isinstance(imb, int) and imb:
                roots.append(imb)
            for batch in sess.get("batches", []):
                for bid in (batch.get("pages") or {}).values():
                    if isinstance(bid, int) and bid:
                        roots.append(bid)
        return roots

    def _gc_roots(self, catalog: dict[str, int]) -> list[int]:
        roots = list(catalog.values())
        roots.extend(self._live_lease_roots())
        roots.extend(self._session_roots())
        return [b for b in roots if b and b != NULL]

    # ---------- 导入基线 ----------

    def import_baseline(self, image_path: str, name: str = "v1") -> str:
        size = os.path.getsize(image_path)
        page_count = (size + PAGE_SIZE - 1) // PAGE_SIZE
        with self._locked():
            catalog = self._read_catalog()
            if catalog:
                raise VersionError("基线只能导入空仓库")
            stage_path, stage_fh = self._make_lease(
                "stage", b"")
            store = _StagedStore(self.bs, stage_path)
            try:
                items = []
                with open(image_path, "rb") as src:
                    idx = 0
                    while True:
                        chunk = src.read(PAGE_SIZE)
                        if not chunk:
                            break
                        if chunk.strip(b"\x00"):
                            bid = store.alloc(KIND_DATA, chunk)
                            items.append((idx, bid))
                        idx += 1
                depth = pagetree.tree_depth(page_count)
                root = pagetree.build(store, page_count, iter(items))
                meta = {"name": name, "created": time.time(),
                        "note": "baseline"}
                payload = self._pack_manifest(
                    meta, root, depth, page_count, PAGE_SIZE, NULL, size)
                manifest_bid = self.bs.alloc(KIND_MANIFEST, payload)
                catalog[name] = manifest_bid
                self._write_catalog(catalog)
                self.bs.fsync()
            finally:
                store.close()
                stage_fh.close()
                with contextlib.suppress(OSError):
                    os.unlink(stage_path)
            return name

    # ---------- 列版本 / 读取单页 / 校验 / 恢复 ----------

    def list_versions(self) -> list[dict]:
        with self._locked():
            catalog = self._read_catalog()
            out = []
            for name in sorted(catalog, key=_version_key):
                m = self._load_manifest(catalog[name])
                out.append({"name": name, "created": m["created"],
                            "pages": m["page_count"],
                            "image_bytes": m["payload_len"],
                            "note": m.get("note", "")})
            return out

    def read_page(self, version: str, page: int) -> bytes:
        with self._locked():
            catalog = self._read_catalog()
            m = self._manifest_of(version, catalog)
            pin_path, pin_fh = self._make_lease(
                "pin", struct.pack(">Q", m["bid"]))
        try:
            return self._page_bytes(m, page)
        finally:
            pin_fh.close()
            with contextlib.suppress(OSError):
                os.unlink(pin_path)

    def _page_bytes(self, m: dict, page: int) -> bytes:
        if not 0 <= page < m["page_count"]:
            raise VersionError(
                f"页号 {page} 越界（共 {m['page_count']} 页）")
        length = min(PAGE_SIZE, m["payload_len"] - page * PAGE_SIZE)
        length = max(length, 0)
        try:
            bid = pagetree.get_leaf(self.bs, m["root"], m["depth"], page)
            if bid == NULL:
                return b"\x00" * length
            _hdr, payload = self.bs.read_raw(bid)
            return payload
        except CorruptionError as exc:
            # 统一附带受影响的逻辑页号，便于上层页级隔离报告
            exc.pages.add(page)
            raise

    def verify(self, version: str) -> dict[int, str]:
        """返回 {受损逻辑页号: 描述}；空字典表示完好。"""
        with self._locked():
            catalog = self._read_catalog()
            m = self._manifest_of(version, catalog)
            pin_path, pin_fh = self._make_lease(
                "pin", struct.pack(">Q", m["bid"]))
        try:
            return pagetree.verify(self.bs, m["root"], m["depth"],
                                   m["page_count"])
        finally:
            pin_fh.close()
            with contextlib.suppress(OSError):
                os.unlink(pin_path)

    def restore(self, version: str, out_path: str) -> None:
        """按版本恢复完整镜像（流式写，不需要在内存展开整份镜像）。"""
        with self._locked():
            catalog = self._read_catalog()
            m = self._manifest_of(version, catalog)
            pin_path, pin_fh = self._make_lease(
                "pin", struct.pack(">Q", m["bid"]))
        damaged: dict[int, str] = {}
        try:
            total = m["page_count"]
            with open(out_path, "wb") as out:
                next_page = 0
                for page, bid in pagetree.walk(self.bs, m["root"],
                                               m["depth"]):
                    # 空洞补零
                    if page > next_page:
                        out.write(b"\x00" * (page - next_page) * PAGE_SIZE)
                    try:
                        _hdr, payload = self.bs.read_raw(bid)
                    except CorruptionError as exc:
                        damaged[page] = str(exc)
                        out.write(b"\x00" * min(
                            PAGE_SIZE,
                            m["payload_len"] - page * PAGE_SIZE))
                    else:
                        out.write(payload)
                        if len(payload) < PAGE_SIZE and page == total - 1:
                            pass  # 末页本身较短
                    next_page = page + 1
                # 尾部空洞
                while next_page < total:
                    length = min(PAGE_SIZE,
                                 m["payload_len"] - next_page * PAGE_SIZE)
                    out.write(b"\x00" * max(length, 0))
                    next_page += 1
                out.flush()
                os.fsync(out.fileno())
        finally:
            pin_fh.close()
            with contextlib.suppress(OSError):
                os.unlink(pin_path)
        if damaged:
            raise CorruptionError(
                "恢复遇到损坏页：" + ", ".join(map(str, sorted(damaged))),
                pages=set(damaged))

    # ---------- 删除 / GC ----------

    def delete_version(self, version: str, run_gc: bool = True) -> dict:
        """删除版本并立即回收无引用块。正在运行的作业租约仍受保护。"""
        with self._locked():
            catalog = self._read_catalog()
            if version not in catalog:
                raise VersionError(f"版本不存在或已删除: {version}")
            del catalog[version]
            self._write_catalog(catalog)
            self.bs.fsync()
            result = {"deleted": version}
            if run_gc:
                count, blocks = self.bs.gc(self._gc_roots(catalog))
                result["reclaimed_blocks"] = count
                result["reclaimed_bytes"] = count * 4128
                result["blocks"] = blocks
            return result

    def gc(self) -> dict:
        with self._locked():
            catalog = self._read_catalog()
            count, blocks = self.bs.gc(self._gc_roots(catalog))
            return {"reclaimed_blocks": count,
                    "reclaimed_bytes": count * 4128,
                    "blocks": blocks}

    def store_size(self) -> int:
        return self.bs.file_size()

    # ---------- 后台整理（搬移紧凑 + 归还文件系统空间） ----------

    def compact(self, *, resume: bool | None = None,
                pause_after: int | None = None,
                ready_file: str | None = None,
                gate_file: str | None = None) -> dict:
        """运行后台整理：把存活块紧凑搬到新 store 并原子切换。

        存在搬移中断状态时默认断点续跑（``resume=True``）。
        ``pause_after/ready_file/gate_file`` 供测试注入"搬移途中暂停"
        门禁；常规调用直接跑到完成。
        """
        return compaction.run_compaction(
            self, resume=resume, pause_after=pause_after,
            ready_file=ready_file, gate_file=gate_file)

    def compact_status(self) -> dict:
        return compaction.compaction_status(self.dir)

    # ---------- 分批保存会话 ----------

    def begin_batch_save(self, version: str) -> "BatchSession":
        """开启一个跨批次的保存会话，始终基于选定的原始输入版本。

        会话状态持久化在 ``batches/<sid>/session.json``，并持有
        ``lock`` flock：首批页落盘拿到回执后，调用方即可删除输入版本
        （会话根集合继续保护其清单/树/数据块）；等整理完成后再提交
        余页，最后 ``commit`` 把全部批次按原输入 COW 发布成一个版本。
        """
        with self._locked():
            catalog = self._read_catalog()
            m = self._manifest_of(version, catalog)
        return BatchSession(self, m)

    def list_batch_sessions(self) -> list[dict]:
        out = []
        batch_dir = os.path.join(self.dir, BATCH_DIR)
        if not os.path.isdir(batch_dir):
            return out
        for sid in sorted(os.listdir(batch_dir)):
            sp = os.path.join(batch_dir, sid, "session.json")
            if not os.path.isfile(sp):
                continue
            try:
                with open(sp, "rb") as fh:
                    sess = json.loads(fh.read().decode("utf-8"))
            except (OSError, ValueError):
                continue
            out.append(sess)
        return out

    # 语义别名
    start_batch_save = begin_batch_save
    create_batch_save = begin_batch_save

    # ---------- 作业 ----------

    def start_job(self, version: str) -> "Job":
        with self._locked():
            catalog = self._read_catalog()
            m = self._manifest_of(version, catalog)
            return Job(self, m)

    def _next_name(self, catalog: dict[str, int]) -> str:
        nums = [_version_key(n)[0] for n in catalog if n.startswith("v")]
        return f"v{max(nums, default=0) + 1}"

    def _publish_version(self, new_root: int, note: str, parent: dict,
                         extra: dict | None = None) -> str:
        """分配新版本号、写清单块并原子发布 catalog（调用方须持 LOCK
        或自身位于 `_locked()` 临界区内）。"""
        catalog = self._read_catalog()
        name = self._next_name(catalog)
        meta = {"name": name, "created": time.time(),
                "note": note, "parent": parent["name"]}
        if extra:
            meta.update(extra)
        payload = self._pack_manifest(
            meta, new_root, parent["depth"], parent["page_count"],
            parent["page_size"], parent["bid"], parent["payload_len"])
        manifest_bid = self.bs.alloc(KIND_MANIFEST, payload)
        catalog[name] = manifest_bid
        self._write_catalog(catalog)
        self.bs.fsync()
        return name


class Job:
    """一次保存或合版作业。创建即持有输入租约，释放前任何 GC
    都不会回收其输入块。"""

    def __init__(self, repo: Repository, manifest: dict):
        self.repo = repo
        self.base = manifest
        self._pin_path, self._pin_fh = repo._make_lease(
            "pin", struct.pack(">Q", manifest["bid"]))
        self._stage_path, self._stage_fh = repo._make_lease(
            "stage", b"")
        self.store = _StagedStore(repo.bs, self._stage_path)
        self.closed = False

    def __enter__(self) -> "Job":
        return self

    def __exit__(self, *exc) -> None:
        self.release()

    def release(self) -> None:
        if self.closed:
            return
        self.closed = True
        self.store.close()
        for fh, path in ((self._stage_fh, self._stage_path),
                         (self._pin_fh, self._pin_path)):
            with contextlib.suppress(OSError):
                fh.close()
            with contextlib.suppress(OSError):
                os.unlink(path)

    # ---------- 保存 ----------

    def save(self, changes: dict[int, bytes], note: str = "",
             crash_before_publish: bool = False) -> str:
        """changes: {逻辑页号: 该页新的完整字节内容}。

        整个变更（分配数据块、COW 建树、发布）在全局 LOCK 临界区内完成，
        因此不会与其他进程的 GC 互相误判块的归属；作业的 pin/stage
        租约仍保证本作业选定的输入不被删除回收。
        """
        m = self.base
        for page, data in changes.items():
            if not 0 <= page < m["page_count"]:
                raise VersionError(f"页号 {page} 越界")
            expected = min(PAGE_SIZE, m["payload_len"] - page * PAGE_SIZE)
            if len(data) != expected:
                raise VersionError(
                    f"页 {page} 需要 {expected} 字节，收到 {len(data)}")
        with self.repo._locked():
            page_bids: dict[int, int] = {}
            for page, data in changes.items():
                if not data.strip(b"\x00"):
                    page_bids[page] = NULL      # 全零页 -> 空洞
                else:
                    page_bids[page] = self.store.alloc(KIND_DATA, data)
            new_root = pagetree.update(self.store, m["root"], m["depth"],
                                       page_bids)
            if crash_before_publish:
                os.kill(os.getpid(), signal.SIGKILL)
            return self._publish(new_root, note, parent=m)

    # ---------- 三向合版 ----------

    def merge(self, branch_b: str, note: str = "",
              crash_before_publish: bool = False) -> str:
        """以作业选定版本为分支 A、共同基线即两者的共同祖先版本，
        branch_b 为另一分支。字节级三向合并，冲突则不发布。

        全流程在全局 LOCK 临界区内：读取/校验输入、分配新块、发布
        与 GC 互斥，保证合版所需块在期间不会被回收。
        """
        repo = self.repo
        with repo._locked():
            catalog = repo._read_catalog()
            mb = repo._manifest_of(branch_b, catalog)
            b_pin, b_fh = repo._make_lease(
                "pin", struct.pack(">Q", mb["bid"]))
            try:
                ma = self.base
                base = repo._find_base(ma, mb)
                if (ma["page_count"] != mb["page_count"] or
                        ma["payload_len"] != mb["payload_len"]):
                    raise VersionError("两个分支镜像尺寸不一致，无法合版")
                # 合版所需内容损坏 -> 报告并放弃发布
                damaged: dict[int, str] = {}
                damaged.update(pagetree.verify(repo.bs, ma["root"],
                                               ma["depth"], ma["page_count"]))
                damaged.update(pagetree.verify(repo.bs, mb["root"],
                                               mb["depth"], mb["page_count"]))
                if damaged:
                    raise CorruptionError(
                        "合版输入存在损坏页：" +
                        ", ".join(map(str, sorted(damaged))),
                        pages=set(damaged))

                def bytes_of(man: dict, page: int) -> bytes:
                    return repo._page_bytes(man, page)

                touched = set(p for p, _ in pagetree.walk(
                    repo.bs, ma["root"], ma["depth"]))
                touched.update(p for p, _ in pagetree.walk(
                    repo.bs, mb["root"], mb["depth"]))

                conflicts: list[tuple[int, int, int, int]] = []
                new_pages: dict[int, bytes] = {}
                for page in sorted(touched):
                    a = bytes_of(ma, page)
                    b = bytes_of(mb, page)
                    if a == b:
                        continue
                    base_bytes = bytes_of(base, page)
                    if a == base_bytes:
                        final = b
                    elif b == base_bytes:
                        final = a
                    else:
                        final = bytearray(a)
                        page_conflict = False
                        for off, (ba, bb) in enumerate(zip(a, b)):
                            if ba == bb:
                                final[off] = ba
                            elif ba == base_bytes[off]:
                                final[off] = bb
                            elif bb == base_bytes[off]:
                                final[off] = ba
                            else:
                                conflicts.append((page, off, ba, bb))
                                page_conflict = True
                        if page_conflict:
                            continue
                        final = bytes(final)
                    if final != a:
                        new_pages[page] = final
                if conflicts:
                    raise Conflict(conflicts)

                page_bids = {p: (NULL if not d.strip(b"\x00")
                                 else self.store.alloc(KIND_DATA, d))
                             for p, d in new_pages.items()}
                new_root = pagetree.update(self.store, ma["root"],
                                           ma["depth"], page_bids)
                if crash_before_publish:
                    os.kill(os.getpid(), signal.SIGKILL)
                return self._publish(
                    new_root, note or f"merge({ma['name']},{mb['name']})",
                    parent=ma, extra={"merged_with": mb["name"]})
            finally:
                b_fh.close()
                with contextlib.suppress(OSError):
                    os.unlink(b_pin)

    # ---------- 发布 ----------

    def _publish(self, new_root: int, note: str, parent: dict,
                 extra: dict | None = None) -> str:
        repo = self.repo
        # 数据/树块此前已写完；只有 catalog 的读-改-写需要全局锁
        with repo._locked():
            return repo._publish_version(new_root, note, parent, extra)


# ---------------------------------------------------------------------
# 分批保存会话：一次保存分两批（或多批）交页，最终基于原输入发布一个版本
# ---------------------------------------------------------------------

class BatchSession:
    """跨批次的保存会话。

    典型编排（跨进程）：

        sess = repo.begin_batch_save("v2")          # 固定原始输入
        r1 = sess.submit({1000: page_a})             # 首批落盘回执
        repo.delete_version("v2")                    # 回执后即可删输入版本
        # ... 后台整理搬移/暂停/崩溃恢复 ...
        r2 = sess.submit({2000: page_b})            # 整理完成后交余页
        name = sess.commit()                        # 两批合成一个完整版本

    会话状态持久化在 ``batches/<sid>/session.json``；``lock`` 文件上的
    flock 表示保存方进程存活。整理器切换 store 时会把会话里记录的旧
    块号改写为紧凑新块号，因此提交时始终从磁盘重读状态。
    """

    def __init__(self, repo: Repository, input_manifest: dict):
        self.repo = repo
        self.sid = uuid.uuid4().hex[:16]
        self.dir = os.path.join(repo.dir, BATCH_DIR, self.sid)
        os.makedirs(self.dir, exist_ok=True)
        self.session_path = os.path.join(self.dir, "session.json")
        self.lock_path = os.path.join(self.dir, "lock")
        self._lock_fh = open(self.lock_path, "wb+")
        fcntl.flock(self._lock_fh, fcntl.LOCK_EX)
        self._lock_fh.write(f"{os.getpid()}\n".encode())
        self._lock_fh.flush()
        sess = {
            "sid": self.sid,
            "status": "open",
            "created": time.time(),
            "owner_pid": os.getpid(),
            "input": {
                "name": input_manifest.get("name"),
                "manifest_bid": input_manifest["bid"],
                "root": input_manifest["root"],
                "depth": input_manifest["depth"],
                "page_count": input_manifest["page_count"],
                "page_size": input_manifest["page_size"],
                "payload_len": input_manifest["payload_len"],
            },
            "batches": [],
        }
        compaction._atomic_write_json(self.session_path, sess)

    @classmethod
    def open_existing(cls, repo: Repository, sid: str) -> "BatchSession":
        """重新打开一个已持久化的会话（CLI 分批命令跨进程使用）。"""
        obj = cls.__new__(cls)
        obj.repo = repo
        obj.sid = sid
        obj.dir = os.path.join(repo.dir, BATCH_DIR, sid)
        obj.session_path = os.path.join(obj.dir, "session.json")
        obj.lock_path = os.path.join(obj.dir, "lock")
        if not os.path.isfile(obj.session_path):
            raise VersionError(f"分批会话不存在: {sid}")
        obj._lock_fh = open(obj.lock_path, "a+b")
        fcntl.flock(obj._lock_fh, fcntl.LOCK_EX)
        sess = obj.load()
        if sess.get("status") == "committed":
            raise VersionError(f"分批会话 {sid} 已提交: {sess.get('published')}")
        return obj

    # ---------- 持久化状态 ----------

    def load(self) -> dict:
        with open(self.session_path, "rb") as fh:
            return json.loads(fh.read().decode("utf-8"))

    def _save(self, sess: dict) -> None:
        compaction._atomic_write_json(self.session_path, sess)

    def __enter__(self) -> "BatchSession":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def close(self) -> None:
        with contextlib.suppress(OSError):
            fcntl.flock(self._lock_fh, fcntl.LOCK_UN)
        with contextlib.suppress(OSError):
            self._lock_fh.close()

    def abort(self) -> None:
        """放弃会话：释放锁并删除会话目录（已写数据成为孤儿，待 GC）。"""
        self.close()
        import shutil
        with contextlib.suppress(OSError):
            shutil.rmtree(self.dir, ignore_errors=True)

    # ---------- 交一批页 ----------

    def submit(self, changes: dict[int, bytes],
               note: str = "") -> dict:
        """提交一批页修改；数据块分配并 fsync、会话状态落盘后返回回执。

        回执中的 ``pages`` 为 {逻辑页号: 数据块号}（全零页为 0 空洞）。
        本方法不建树、不发布：所有批次在 commit 时合并，基于会话固定的
        原始输入一次性 COW，保证两批仍发布为同一个完整版本。
        """
        if not changes:
            raise VersionError("批次为空")
        with self.repo._locked():
            sess = self.load()
            if sess.get("status") != "open":
                raise VersionError(f"分批会话 {self.sid} 状态为 {sess.get('status')}")
            inp = sess["input"]
            page_count = inp["page_count"]
            payload_len = inp["payload_len"]
            for page, data in changes.items():
                if not 0 <= page < page_count:
                    raise VersionError(f"页号 {page} 越界")
                expected = min(PAGE_SIZE, payload_len - page * PAGE_SIZE)
                if len(data) != expected:
                    raise VersionError(
                        f"页 {page} 需要 {expected} 字节，收到 {len(data)}")

            pages_bid: dict[int, int] = {}
            allocated: list[int] = []
            for page, data in changes.items():
                if not data.strip(b"\x00"):
                    pages_bid[page] = NULL
                else:
                    bid = self.repo.bs.alloc(KIND_DATA, data)
                    pages_bid[page] = bid
                    allocated.append(bid)
            seq = len(sess["batches"]) + 1
            record = {
                "seq": seq,
                "submitted": time.time(),
                "note": note,
                "pages": {str(p): b for p, b in pages_bid.items()},
                "blocks": allocated,
                "bytes": sum(len(d) for d in changes.values()),
            }
            sess["batches"].append(record)
            self._save(sess)
            # 数据块 + 会话状态均已落盘：这就是"首批落盘回执"的持久保证
            self.repo.bs.fsync()
            return {
                "session": self.sid,
                "batch": seq,
                "durable": True,
                "pages": dict(pages_bid),
                "blocks": allocated,
                "bytes": record["bytes"],
            }

    # 语义别名
    submit_batch = submit
    add_pages = submit
    add_batch = submit

    # ---------- 合并全部批次并发布一个完整版本 ----------

    def commit(self, note: str = "") -> str:
        """把所有批次的页修改合并到原始输入的 COW 树上，发布唯一新版本。"""
        with self.repo._locked():
            sess = self.load()
            if sess.get("status") == "committed":
                return sess.get("published") or ""
            if sess.get("status") != "open":
                raise VersionError(f"分批会话 {self.sid} 状态为 {sess.get('status')}")
            if not sess.get("batches"):
                raise VersionError("会话没有任何批次，无法发布")

            inp = sess["input"]
            # 整理切换后这里的清单块号/根块号可能已被改写：按磁盘状态重读
            parent = self.repo._load_manifest(inp["manifest_bid"])

            merged: dict[int, int] = {}
            total_bytes = 0
            for batch in sess["batches"]:
                total_bytes += int(batch.get("bytes", 0))
                for page_key, bid in batch["pages"].items():
                    merged[int(page_key)] = int(bid)
            for page in merged:
                if not 0 <= page < parent["page_count"]:
                    raise VersionError(f"页号 {page} 越界")

            new_root = pagetree.update(
                self.repo.bs, parent["root"], parent["depth"], merged)
            label = note or f"batch-save({self.sid[:8]}, {len(sess['batches'])}批)"
            name = self.repo._publish_version(
                new_root, label, parent,
                extra={"batch_session": self.sid,
                       "batch_count": len(sess["batches"]),
                       "batch_bytes": total_bytes,
                       "input_version": inp.get("name")})
            sess["status"] = "committed"
            sess["published"] = name
            sess["committed"] = time.time()
            self._save(sess)
            # 发布已完成，会话不再是根；释放锁并清理会话目录
            self.close()
            import shutil
            with contextlib.suppress(OSError):
                shutil.rmtree(self.dir, ignore_errors=True)
            return name

    # 语义别名
    finish = commit
    complete = commit


# 分批保存会话的惯用别名
BatchSave = BatchSession


# ---------------------------------------------------------------------
# 辅助
# ---------------------------------------------------------------------

def _version_key(name: str) -> tuple[int, str]:
    if name.startswith("v") and name[1:].isdigit():
        return int(name[1:]), name
    return 10**12, name


def _lease_live(path: str) -> bool:
    """flock 非阻塞探测：能拿到锁说明持有者已不存在（死租约）。"""
    try:
        fh = open(path, "rb")
    except OSError:
        return False
    try:
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False
    finally:
        fh.close()


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
