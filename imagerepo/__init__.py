"""本地镜像快照仓。

模块组成：
  blockstore —— 带校验和的块存储（4128 字节物理块），分配/回收/复用
  pagetree   —— 基于块存储的 COW 两层页树（镜像页 -> 数据块）
  repository —— 仓库门面：版本、作业租约、保存、合版、恢复、GC、损坏报告
  backup    —— 本地增量备份：只读全量 + 顺序增量 + 任意时点恢复
"""

from .blockstore import BlockStore, BlockError, CorruptionError
from .repository import Repository, Conflict, VersionError
from .backup import (
    BackupSet,
    BackupError,
    BackupFormatError,
    IncompleteIncrement,
    CaptureSession,
    RestoreReport,
    create_full_backup,
    restore_backup,
    increment_total_bytes,
)

__all__ = [
    "Repository",
    "BlockStore",
    "BlockError",
    "CorruptionError",
    "Conflict",
    "VersionError",
    "BackupSet",
    "BackupError",
    "BackupFormatError",
    "IncompleteIncrement",
    "CaptureSession",
    "RestoreReport",
    "create_full_backup",
    "restore_backup",
    "increment_total_bytes",
]
