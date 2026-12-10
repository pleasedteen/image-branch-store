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
  compact    REPO [--status] [--fresh]    后台整理：搬移存活块并收缩 store.dat
             [--pause-after N --ready-file F --gate-file G]
  batch      begin|add|commit|abort ...   分批保存会话（两批交页，发布一个版本）
  size       REPO                         打印 store.dat 字节大小
"""

from __future__ import annotations

import argparse
import os
import sys

# 允许直接 `python cli.py ...` 运行（不要求安装）
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from imagerepo.blockstore import BlockError, CorruptionError  # noqa: E402
from imagerepo.compaction import CompactionBusy  # noqa: E402
from imagerepo.repository import (  # noqa: E402
    BatchSession,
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

    s = sub.add_parser("compact", help="后台整理：搬移存活块、紧凑 store 并归还空间")
    s.add_argument("repo")
    s.add_argument("--status", action="store_true", help="只打印整理状态")
    s.add_argument("--fresh", action="store_true",
                   help="忽略已有搬移进度，重新整理（默认断点续跑）")
    s.add_argument("--pause-after", type=int, default=None,
                   help="测试用：搬移 N 块后进入暂停门禁")
    s.add_argument("--ready-file", default=None,
                   help="测试用：暂停后写入该文件作为就绪通知")
    s.add_argument("--gate-file", default=None,
                   help="测试用：等待该文件出现后继续（默认 compact/continue.gate）")

    b = sub.add_parser("batch", help="分批保存会话（两批交页，最终发布一个版本）")
    bs = b.add_subparsers(dest="batch_cmd", required=True)
    bb = bs.add_parser("begin", help="在指定输入版本上开启分批会话")
    bb.add_argument("repo")
    bb.add_argument("version")
    ba = bs.add_parser("add", help="提交一批页（返回落盘回执）")
    ba.add_argument("repo")
    ba.add_argument("sid")
    ba.add_argument("--pages", nargs="+", type=_page_spec, required=True,
                    help="页号=页内容文件，可多个")
    ba.add_argument("--note", default="")
    bc = bs.add_parser("commit", help="合并全部批次并发布完整新版本")
    bc.add_argument("repo")
    bc.add_argument("sid")
    bc.add_argument("--note", default="")
    bx = bs.add_parser("abort", help="放弃分批会话")
    bx.add_argument("repo")
    bx.add_argument("sid")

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

            if args.cmd == "compact":
                if args.status:
                    import json
                    print(json.dumps(repo.compact_status(),
                                     ensure_ascii=False, sort_keys=True))
                    return 0
                result = repo.compact(
                    resume=False if args.fresh else None,
                    pause_after=args.pause_after,
                    ready_file=args.ready_file,
                    gate_file=args.gate_file)
                print(f"整理完成：紧凑搬移存活块 {result.get('blocks')} 个，"
                      f"store.dat 逻辑大小 {repo.store_size()} 字节")
                return 0

            if args.cmd == "batch":
                if args.batch_cmd == "begin":
                    sess = repo.begin_batch_save(args.version)
                    print(f"sid={sess.sid}")
                    print(f"session={sess.session_path}")
                    return 0
                if args.batch_cmd == "add":
                    sess = BatchSession.open_existing(repo, args.sid)
                    changes = {}
                    for page, path in args.pages:
                        with open(path, "rb") as fh:
                            changes[page] = fh.read()
                    receipt = sess.submit(changes, note=args.note)
                    import json
                    print(json.dumps(
                        {"session": receipt["session"],
                         "batch": receipt["batch"],
                         "durable": receipt["durable"],
                         "pages": {str(p): b for p, b in receipt["pages"].items()},
                         "blocks": receipt["blocks"],
                         "bytes": receipt["bytes"]},
                        ensure_ascii=False, sort_keys=True))
                    return 0
                if args.batch_cmd == "commit":
                    sess = BatchSession.open_existing(repo, args.sid)
                    name = sess.commit(note=args.note)
                    print(f"分批保存已发布完整新版本: {name}")
                    return 0
                if args.batch_cmd == "abort":
                    sess = BatchSession.open_existing(repo, args.sid)
                    sess.abort()
                    print(f"已放弃分批会话: {args.sid}")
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
    except (VersionError, BlockError, CompactionBusy, FileNotFoundError) as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
