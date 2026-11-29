"""本地镜像快照仓。

模块组成：
  blockstore —— 带校验和的块存储（4128 字节物理块），分配/回收/复用
  pagetree   —— 基于块存储的 COW 两层页树（镜像页 -> 数据块）
  repository —— 仓库门面：版本、作业租约、保存、合版、恢复、GC、损坏报告
"""

from .blockstore import BlockStore, BlockError, CorruptionError
from .repository import Repository, Conflict, VersionError

__all__ = [
    "Repository",
    "BlockStore",
    "BlockError",
    "CorruptionError",
    "Conflict",
    "VersionError",
]
