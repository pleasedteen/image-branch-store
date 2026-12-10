#!/usr/bin/env python3
"""本地镜像快照仓操作入口（纯标准库，零外部依赖）。

通用约定：REPO 为仓库目录路径。

  init       REPO                         创建空仓库
  import     REPO  IMAGE [--name v1]      导入基线镜像
  list       REPO                         列出已发布版本
  save       REPO  VERSION --pages P=FILE [P=FILE...] [--note N]
             [--crash-before-publish]     按字节位置（页=文件）提交修改
  merge      REPO  VERSION_A VERSION_B [--note N]
             [--crash-before-publish]     字节级三向合版；冲突则整次不发布并报告位置
  restore    REPO  VERSION OUT            恢复完整镜像
  get-page   REPO  VERSION PAGE [OUT]     直接读 4 KiB 页（不展开镜像）
  verify     REPO  VERSION                报告受损坏的逻辑页
  delete     REPO  VERSION                删除版本并回收无引用空间
  gc         REPO                         显式标记-清扫回收
  size       REPO                         打印 store.dat 字节大小

本地增量备份（全量只读 + 顺序增量，可恢复到任一成功操作点）：

  backup-full     REPO  BACKUP_DIR [--note N] [--no-attach]
                 创建只读全量备份；默认登记为 REPO 的增量目标，此后
                 save/merge/delete 自动向 BACKUP_DIR/increments 追加增量
  backup-attach   REPO  BACKUP_DIR        把已有备份集登记为增量目标
  backup-list     BACKUP_DIR              列出全量与各笔增量（含完整性）
  backup-size     BACKUP_DIR              打印全部增量资料合计字节
  backup-restore  BACKUP_DIR  OUT_REPO [--upto N] [--force]
                 仅凭全量+完整增量恢复仓库；最后一笔增量残缺时自动
                 回退到上一完整操作点

  另有等价的分组写法：mirrorctl backup full|attach|list|size|restore ...
"""

from __future__ import annotations

import argparse
import os
import sys

# 允许直接 `python cli.py ...` 运行（不要求安装）
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from imagerepo.blockstore import BlockError, CorruptionError  # noqa: E402
from imagerepo.backup import (  # noqa: E402
    BackupError,
    BackupSet,
)
from imagerepo.repository import (  # noqa: E402
    Conflict,
    Repository,
    VersionError,
)


def _page_spec(text: str) -> tuple[int, str]:
    page, path = text.split("=", 1)
    return int(page), path


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="mirrorctl", description="本地镜像快照仓")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("init", help="创建空仓库")
    s.add_argument("repo")

    s = sub.add_parser("import", help="导入基线镜像")
    s.add_argument("repo")
    s.add_argument("image")
    s.add_argument("--name", default="v1")

    s = sub.add_parser("list", help="列出已发布版本")
    s.add_argument("repo")

    s = sub.add_parser("save", help="提交页修改生成新版本")
    s.add_argument("repo")
    s.add_argument("version")
    s.add_argument("--pages", nargs="+", type=_page_spec, required=True,
                   help="页号=页内容文件，可多个，如 3=page3.bin 10=p10.bin")
    s.add_argument("--note", default="")
    s.add_argument("--crash-before-publish", action="store_true",
                   help="测试用：写好数据但发布前 SIGKILL 自己")

    s = sub.add_parser("merge", help="三向合版")
    s.add_argument("repo")
    s.add_argument("version_a")
    s.add_argument("version_b")
    s.add_argument("--note", default="")
    s.add_argument("--crash-before-publish", action="store_true")

    s = sub.add_parser("restore", help="恢复完整镜像")
    s.add_argument("repo")
    s.add_argument("version")
    s.add_argument("out")

    s = sub.add_parser("get-page", help="直接读取指定 4KiB 页")
    s.add_argument("repo")
    s.add_argument("version")
    s.add_argument("page", type=int)
    s.add_argument("out", nargs="?", help="输出文件，缺省打印到标准输出")

    s = sub.add_parser("verify", help="校验版本并报告受损逻辑页")
    s.add_argument("repo")
    s.add_argument("version")

    s = sub.add_parser("delete", help="删除版本并回收空间")
    s.add_argument("repo")
    s.add_argument("version")

    s = sub.add_parser("gc", help="显式 GC")
    s.add_argument("repo")

    s = sub.add_parser("size", help="查看存储文件大小")
    s.add_argument("repo")

    # ---- 增量备份：扁平命令 ----
    s = sub.add_parser("backup-full", help="创建只读全量备份并登记增量目标")
    s.add_argument("repo")
    s.add_argument("backup_dir")
    s.add_argument("--note", default="")
    s.add_argument("--no-attach", action="store_true",
                   help="只创建全量备份，不在仓库中登记自动增量")

    s = sub.add_parser("backup-init", help="backup-full 的别名")
    s.add_argument("repo")
    s.add_argument("backup_dir")
    s.add_argument("--note", default="")
    s.add_argument("--no-attach", action="store_true")

    s = sub.add_parser("backup-create", help="backup-full 的别名")
    s.add_argument("repo")
    s.add_argument("backup_dir")
    s.add_argument("--note", default="")
    s.add_argument("--no-attach", action="store_true")

    s = sub.add_parser("backup-attach", help="把已有备份集登记为增量目标")
    s.add_argument("repo")
    s.add_argument("backup_dir")

    s = sub.add_parser("backup-list", help="列出备份集的全量与增量")
    s.add_argument("backup_dir")

    s = sub.add_parser("backup-size", help="统计全部增量资料合计字节")
    s.add_argument("backup_dir")

    s = sub.add_parser("backup-restore",
                       help="用全量+增量把仓库恢复到指定操作点")
    s.add_argument("backup_dir")
    s.add_argument("out_repo")
    s.add_argument("--upto", type=int, default=None,
                   help="恢复到第 N 笔增量之后（默认最后一笔完整增量）")
    s.add_argument("--force", action="store_true",
                   help="允许覆盖已存在的目标仓库文件")

    # ---- 增量备份：backup 子命令分组（等价别名）----
    bp = sub.add_parser("backup", help="本地增量备份子命令")
    bsub = bp.add_subparsers(dest="backup_cmd", required=True)

    s = bsub.add_parser("full", help="创建只读全量备份并登记增量目标")
    s.add_argument("repo")
    s.add_argument("backup_dir")
    s.add_argument("--note", default="")
    s.add_argument("--no-attach", action="store_true")

    for alias in ("init", "create"):
        s = bsub.add_parser(alias, help="backup full 的别名")
        s.add_argument("repo")
        s.add_argument("backup_dir")
        s.add_argument("--note", default="")
        s.add_argument("--no-attach", action="store_true")

    s = bsub.add_parser("attach", help="登记已有备份集为增量目标")
    s.add_argument("repo")
    s.add_argument("backup_dir")

    s = bsub.add_parser("list", help="列出备份集内容")
    s.add_argument("backup_dir")

    s = bsub.add_parser("size", help="统计增量资料字节")
    s.add_argument("backup_dir")

    s = bsub.add_parser("restore", help="恢复仓库到某一操作点")
    s.add_argument("backup_dir")
    s.add_argument("out_repo")
    s.add_argument("--upto", type=int, default=None)
    s.add_argument("--force", action="store_true")
    return p


def _human_bytes(n: int) -> str:
    if n >= 1024 * 1024:
        return f"{n / 1024 / 1024:.3f} MiB ({n} B)"
    if n >= 1024:
        return f"{n / 1024:.1f} KiB ({n} B)"
    return f"{n} B"


def _run_backup(args: argparse.Namespace) -> int:
    """处理 backup-* 扁平命令与 `backup <子命令>` 分组命令。"""
    cmd = args.cmd
    if cmd == "backup":
        sub = args.backup_cmd
        cmd = "backup-full" if sub in ("full", "init", "create") \
            else "backup-" + sub
    if cmd in ("backup-init", "backup-create"):
        cmd = "backup-full"

    if cmd == "backup-full":
        with Repository.open(args.repo) as repo:
            bset = repo.backup_full(
                args.backup_dir, note=args.note, attach=not args.no_attach)
            info = repo.backup_info()
        print(f"已创建只读全量备份: {bset.full_path}")
        print(f"备份集目录: {bset.dir}（全量 {_human_bytes(bset.info.get('full_bytes', 0))}）")
        if not args.no_attach:
            print(f"已登记增量目标；此后 save/merge/delete 自动追加到 "
                  f"{os.path.join(bset.dir, 'increments')}")
        return 0

    if cmd == "backup-attach":
        with Repository.open(args.repo) as repo:
            bset = repo.attach_backup(args.backup_dir)
            info = repo.backup_info()
        print(f"已挂接备份集: {bset.dir}")
        print(f"现有增量 {info['increments']} 笔，"
              f"合计 {_human_bytes(info['increment_bytes'])}，"
              f"下一笔序号 {info['next_seq']}")
        return 0

    if cmd == "backup-list":
        bset = BackupSet.open(args.backup_dir)
        meta = bset.info
        print(f"备份集: {bset.dir}")
        print(f"  全量: {bset.full_path} "
              f"({_human_bytes(os.path.getsize(bset.full_path))})"
              + (f"  备注: {meta.get('note')}" if meta.get("note") else ""))
        rows = bset.list_increments()
        if not rows:
            print("  增量: （暂无）")
        for row in rows:
            if row.get("complete"):
                print(f"  #{row['seq']:>3} {row['kind']:<6} "
                      f"{row['file']}  {_human_bytes(row['size'])}  "
                      f"块 {row['blocks']}")
            else:
                print(f"  ??? {row['file']}  {_human_bytes(row['size'])}  "
                      f"不完整/损坏: {row.get('error')}")
        total = bset.total_increment_bytes()
        print(f"  全部增量资料合计: {_human_bytes(total)}（上限 2 MiB）")
        return 0

    if cmd == "backup-size":
        bset = BackupSet.open(args.backup_dir)
        total = bset.total_increment_bytes()
        print(total)
        print(f"（{_human_bytes(total)}；2 MiB = {2 * 1024 * 1024} B）",
              file=sys.stderr)
        return 0 if total <= 2 * 1024 * 1024 else 1

    if cmd == "backup-restore":
        report = BackupSet.restore(
            args.backup_dir, args.out_repo, upto=args.upto,
            force=args.force)
        print(report.summary())
        if report.partial_path:
            print("恢复成功：已回到上一笔完整操作结束状态，"
                  "可直接对新仓库执行 save 等操作继续。", file=sys.stderr)
        return 0

    raise BackupError(f"未知备份命令: {cmd}")


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.cmd == "init":
            Repository.create(args.repo).close()
            print(f"已创建仓库: {args.repo}")
            return 0

        if args.cmd == "import":
            with Repository.open(args.repo) as repo:
                name = repo.import_baseline(args.image, args.name)
            print(f"已导入基线版本: {name}")
            return 0

        if args.cmd.startswith("backup-") or args.cmd == "backup":
            return _run_backup(args)

        with Repository.open(args.repo) as repo:
            if args.cmd == "list":
                rows = repo.list_versions()
                if not rows:
                    print("（无已发布版本）")
                else:
                    print(f"{'版本':<8}{'页数':>8}{'镜像字节':>14}  备注")
                    for r in rows:
                        print(f"{r['name']:<8}{r['pages']:>8}"
                              f"{r['image_bytes']:>14}  {r['note']}")
                return 0

            if args.cmd == "size":
                print(repo.store_size())
                return 0

            if args.cmd == "save":
                changes = {}
                for page, path in args.pages:
                    with open(path, "rb") as fh:
                        changes[page] = fh.read()
                with repo.start_job(args.version) as job:
                    name = job.save(changes, note=args.note,
                                    crash_before_publish=
                                    args.crash_before_publish)
                print(f"已发布新版本: {name}")
                return 0

            if args.cmd == "merge":
                with repo.start_job(args.version_a) as job:
                    name = job.merge(
                        args.version_b, note=args.note,
                        crash_before_publish=args.crash_before_publish)
                print(f"合版成功，已发布新版本: {name}")
                return 0

            if args.cmd == "restore":
                repo.restore(args.version, args.out)
                print(f"已恢复 {args.version} -> {args.out}")
                return 0

            if args.cmd == "get-page":
                data = repo.read_page(args.version, args.page)
                if args.out:
                    with open(args.out, "wb") as fh:
                        fh.write(data)
                    print(f"页 {args.page}（{len(data)} 字节）-> {args.out}")
                else:
                    sys.stdout.buffer.write(data)
                return 0

            if args.cmd == "verify":
                damaged = repo.verify(args.version)
                if not damaged:
                    print(f"版本 {args.version} 完好")
                else:
                    pages = ", ".join(str(p) for p in sorted(damaged))
                    print(f"版本 {args.version} 受损逻辑页: {pages}")
                    for p in sorted(damaged):
                        print(f"  页 {p}: {damaged[p]}")
                return 0 if not damaged else 2

            if args.cmd == "delete":
                result = repo.delete_version(args.version)
                print(f"已删除版本 {result['deleted']}，"
                      f"回收块 {result['reclaimed_blocks']} 个"
                      f"（{result['reclaimed_bytes']} 字节）")
                return 0

            if args.cmd == "gc":
                result = repo.gc()
                print(f"GC 完成：回收块 {result['reclaimed_blocks']} 个"
                      f"（{result['reclaimed_bytes']} 字节）")
                return 0

    except Conflict as exc:
        print(str(exc), file=sys.stderr)
        for page, off, ba, bb in exc.conflicts:
            print(f"  冲突: 页{page} 偏移{off} "
                  f"A=0x{ba:02x} B=0x{bb:02x}", file=sys.stderr)
        return 3
    except CorruptionError as exc:
        pages = ", ".join(str(p) for p in sorted(exc.pages)) or "未知"
        print(f"内容损坏（逻辑页 {pages}）: {exc}", file=sys.stderr)
        return 4
    except (VersionError, BlockError, BackupError, FileNotFoundError) as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
