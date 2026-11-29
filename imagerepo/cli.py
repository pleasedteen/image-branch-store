#!/usr/bin/env python3
"""本地镜像快照仓操作入口（纯标准库，零外部依赖）。

通用约定：REPO 为仓库目录路径。

  init       REPO                         创建空仓库
  import     REPO  IMAGE [--name v1]      导入基线镜像
  list       REPO                         列出已发布版本
  save       REPO  VERSION --pages P=FILE [P=FILE...] [--note N]
             [--crash-before-publish]     按字节位置（页=文件）提交修改
  merge      REPO  VERSION_A VERSION_B [--crash-before-publish]
             字节级三向合版；冲突则整次不发布并报告位置
  restore    REPO  VERSION OUT            恢复完整镜像
  get-page   REPO  VERSION PAGE [OUT]     直接读 4 KiB 页（不展开镜像）
  verify     REPO  VERSION                报告受损坏的逻辑页
  delete     REPO  VERSION                删除版本并回收无引用空间
  gc         REPO                         显式标记-清扫回收
  size       REPO                         打印 store.dat 字节大小
"""

from __future__ import annotations

import argparse
import os
import sys

# 允许直接 `python cli.py ...` 运行（不要求安装）
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from imagerepo.blockstore import BlockError, CorruptionError  # noqa: E402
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
    return p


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
                        args.version_b,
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
    except (VersionError, BlockError, FileNotFoundError) as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
