"""带校验和的块存储 + COW 页树 + 版本仓库门面 + 后台整理。

模块组成：
  blockstore  —— 带 CRC32 校验的块存储（4128 字节物理块），分配/回收/复用
  pagetree    —— 基于块存储的 COW 两层页树（镜像页 -> 数据块）
  repository  —— 仓库门面：版本、作业租约、保存、分批保存、合版、恢复、GC
  compaction  —— 后台整理：增量搬移存活块、暂停/崩溃续跑、原子切换还空间
"""

from .blockstore import BlockStore, BlockError, CorruptionError
from .repository import Repository, BatchSession, BatchSave, Conflict, VersionError
from .compaction import (
    Compactor,
    CompactionBusy,
    compaction_status,
    compact_repository,
)

__all__ = [
    "Repository",
    "BatchSession",
    "BatchSave",
    "Compactor",
    "CompactionBusy",
    "compaction_status",
    "compact_repository",
    "BlockStore",
    "BlockError",
    "CorruptionError",
    "Conflict",
    "VersionError",
]
