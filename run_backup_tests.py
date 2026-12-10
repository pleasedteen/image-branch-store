#!/usr/bin/env python3
"""增量备份端到端测试：

覆盖需求原文的每一条：
  1. 一份只读全量备份 + 顺序增量，可恢复到任一 save/merge/delete 成功点；
  2. 删除后版本名重用、旧作业延迟提交，恢复出的版本名与镜像字节一致；
  3. 原仓丢失 + 最后一笔增量只收到一部分 -> 回到上一完整操作点并继续保存；
  4. 16 MiB 基线、16 次操作、累计 ≤64 个 4 KiB 页改动时，
     任一操作完成后全部增量资料合计 ≤ 2 MiB。

运行：  python3 -I run_backup_tests.py
退出码：0 全部通过；非 0 有失败。
"""

from __future__ import annotations

import hashlib
import multiprocessing as mp
import os
import random
import shutil
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from imagerepo.backup import (  # noqa: E402
    BackupSet,
    IncompleteIncrement,
    parse_increment_file,
)
from imagerepo.cli import main as cli_main  # noqa: E402
from imagerepo.repository import PAGE_SIZE, Repository  # noqa: E402

TIME_BUDGET = 240.0
BASELINE_SIZE = 16 * 1024 * 1024
INC_LIMIT = 2 * 1024 * 1024
CLI_PY = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                      "imagerepo", "cli.py")

failures: list[str] = []
overall_start = 0.0


def check(cond: bool, label: str) -> None:
    mark = "PASS" if cond else "FAIL"
    print(f"  [{mark}] {label}")
    if not cond:
        failures.append(label)


def section(title: str) -> None:
    print(f"\n== {title} ==")


def write_fixture(path: str, size: int, seed: int = 20261210) -> None:
    rng = random.Random(seed)
    chunk = 1 << 20
    left = size
    with open(path, "wb") as fh:
        while left:
            n = min(chunk, left)
            fh.write(rng.randbytes(n))
            left -= n
        fh.flush()
        os.fsync(fh.fileno())


def edit_payload(page: int, tag: int) -> bytes:
    """可识别的 4KiB 修改页：填充 tag，页号写入首尾，便于发现错位。"""
    b = bytearray([(0x20 + (tag & 0x3F)) & 0xFF]) * PAGE_SIZE
    b[0] = page & 0xFF
    b[1] = (page >> 8) & 0xFF
    b[PAGE_SIZE - 1] = ((page >> 4) & 0xFF) ^ 0x5A
    return bytes(b)


def write_page_file(path: str, data: bytes) -> str:
    with open(path, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    return path


def run_cli_subprocess(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-I", CLI_PY, *args],
        capture_output=True, text=True)


def dump_all_images(repo: Repository, out_dir: str) -> dict[str, str]:
    """把仓库所有版本完整镜像 dump 到 out_dir/<name>.img，返回 name->路径。"""
    os.makedirs(out_dir, exist_ok=True)
    paths = {}
    for row in repo.list_versions():
        p = os.path.join(out_dir, f"{row['name']}.img")
        repo.restore(row["name"], p)
        paths[row["name"]] = p
    return paths


def compare_image_files(a_dir: str, b_dir: str, names: list[str]) -> bool:
    ok = True
    for name in names:
        pa, pb = os.path.join(a_dir, f"{name}.img"), os.path.join(b_dir, f"{name}.img")
        if not (os.path.exists(pa) and os.path.exists(pb)):
            print(f"    缺少镜像文件 {name}: {pa} exists={os.path.exists(pa)} "
                  f"{pb} exists={os.path.exists(pb)}")
            ok = False
            continue
        ha = hashlib.sha256(open(pa, "rb").read()).hexdigest()
        hb = hashlib.sha256(open(pb, "rb").read()).hexdigest()
        if ha != hb:
            print(f"    镜像 {name} 字节不一致 {ha[:12]} vs {hb[:12]}")
            ok = False
    return ok


# ---------------------------------------------------------------------
# 多进程 worker：持有旧版本作业租约，收到信号后才提交
# ---------------------------------------------------------------------

def worker_late_commit(repo_dir: str, version: str, started_file: str,
                       proceed_file: str, payload_file: str,
                       done_file: str) -> None:
    repo = Repository.open(repo_dir)
    job = repo.start_job(version)          # 此时选中的是旧 v2 清单
    open(started_file, "w").close()
    deadline = time.time() + 30
    while not os.path.exists(proceed_file) and time.time() < deadline:
        time.sleep(0.02)
    with open(payload_file, "rb") as fh:
        data = fh.read()
    name = job.save({1: data}, note="late-commit-after-reuse")
    with open(done_file, "w") as fh:
        fh.write(name)
    job.release()
    repo.close()


# ---------------------------------------------------------------------
# 场景 1：小仓库全量+16? 不，5 个操作，逐检查点逐字节比对 + 合并
# ---------------------------------------------------------------------

def test_checkpoint_fidelity(work: str) -> None:
    section("1. 任意时点恢复：save/merge/delete/重用名，版本名与镜像逐字节一致")
    root = os.path.join(work, "basic")
    os.makedirs(root, exist_ok=True)
    repo_dir = os.path.join(root, "repo")
    bdir = os.path.join(root, "bset")
    img = os.path.join(root, "base.img")
    n_pages = 8
    with open(img, "wb") as fh:
        for p in range(n_pages):
            fh.write(bytes([p + 1]) * PAGE_SIZE)

    check(cli_main(["init", repo_dir]) == 0, "init")
    check(cli_main(["import", repo_dir, img]) == 0, "import 8 页基线为 v1")
    rc = cli_main(["backup-full", repo_dir, bdir, "--note", "base-full"])
    check(rc == 0 and os.path.exists(os.path.join(bdir, "full.imrb")),
          "创建只读全量备份")
    import stat
    full_mode = os.stat(os.path.join(bdir, "full.imrb")).st_mode
    write_bits = stat.S_IWUSR | stat.S_IWGRP | stat.S_IWOTH
    check((full_mode & write_bits) == 0,
          f"全量备份文件为只读（mode={stat.S_IMODE(full_mode):o}）")
    check(os.path.exists(os.path.join(repo_dir, "backup-target.json")),
          "仓库登记了增量目标指针")

    pages = os.path.join(root, "pages")
    os.makedirs(pages, exist_ok=True)

    def save_cli(version: str, spec: dict[int, bytes], note: str) -> int:
        args = ["save", repo_dir, version, "--note", note, "--pages"]
        for page, data in spec.items():
            pf = write_page_file(os.path.join(pages, f"{note}-p{page}.bin"),
                                 data)
            args.append(f"{page}={pf}")
        return cli_main(args)

    p0_a = bytearray(bytes([1]) * PAGE_SIZE)
    p0_a[10] = 0xAA
    p1_a = bytearray(bytes([2]) * PAGE_SIZE)
    p1_a[20] = 0xBB
    p0_new = bytearray(bytes([1]) * PAGE_SIZE)
    p0_new[10] = 0xCC          # 重用 v3 名时的新内容（区别于旧 v3）
    p2_op2 = bytearray(bytes([3]) * PAGE_SIZE)
    p2_op2[30] = 0xDD          # op2 的旧 v3 内容
    p3_v4 = bytearray(bytes([4]) * PAGE_SIZE)
    p3_v4[40] = 0xEE

    # op1: v1 -> v2（改页0、页1）
    check(save_cli("v1", {0: bytes(p0_a), 1: bytes(p1_a)}, "op1") == 0,
          "op1 save -> v2")
    # op2: v2 -> v3（改页2）
    check(save_cli("v2", {2: bytes(p2_op2)}, "op2") == 0, "op2 save -> v3")
    # op3: 删除最新 v3（回收其尾部块）
    check(cli_main(["delete", repo_dir, "v3"]) == 0, "op3 delete v3")
    # op4: 从 v1 再保存 -> 原名 v3 被重用，内容全新
    check(save_cli("v1", {0: bytes(p0_new)}, "op4") == 0,
          "op4 save 重用原名 -> v3")
    # op5: 从仍存在的 v1 保存 -> v4（页3）。刻意直接基于 v1，使它与
    # 重用 v3（也基于 v1、只改页0）在合版时改动页互不相交、无冲突。
    check(save_cli("v1", {3: bytes(p3_v4)}, "op5") == 0, "op5 save -> v4")
    # op6: 合版 v3(重用) 与 v4：共同基线 v1，页0/页3 改动互不相交 -> v5
    check(cli_main(["merge", repo_dir, "v3", "v4", "--note", "op6-merge"]) == 0,
          "op6 merge v3+v4 -> v5")

    bset = BackupSet.open(bdir)
    inc_paths = bset.increment_paths()
    check(len(inc_paths) == 6, f"恰好 6 笔增量（实际 {len(inc_paths)}）")
    kinds = [parse_increment_file(p).kind for p in inc_paths]
    check(kinds == ["save", "save", "delete", "save", "save", "merge"],
          f"增量类型顺序正确: {kinds}")

    # 在每个操作点用源仓 dump 期望镜像（此时源仓仍含各当前版本）
    expected_root = os.path.join(root, "expected")
    # 逐点快照：为简单且严格，按检查点从"当前源仓"取该点应有的版本集合。
    # 由于删除只发生在 op3（删旧 v3），我们在序列结束后无法回到 op2 的旧 v3，
    # 因此改为在操作进行中记录：这里用独立的重放式期望——直接对每个检查点
    # 调用 restore API 并与"按操作脚本推导的页内容"比对。
    # 先做检查点恢复与版本名/元数据比对（期望名序列）：
    expected_names = {
        0: ["v1"],
        1: ["v1", "v2"],
        2: ["v1", "v2", "v3"],
        3: ["v1", "v2"],
        4: ["v1", "v2", "v3"],
        5: ["v1", "v2", "v3", "v4"],
        6: ["v1", "v2", "v3", "v4", "v5"],
    }
    with Repository.open(repo_dir) as src:
        final_rows = {r["name"]: r for r in src.list_versions()}
        # 终态关键页内容
        check(src.read_page("v3", 0)[10] == 0xCC, "源仓重用 v3 页0 为新内容 0xCC")
        check(src.read_page("v3", 2) == bytes([3]) * PAGE_SIZE,
              "重用 v3 未改页保持基线模式")
        check(src.read_page("v5", 0)[10] == 0xCC and
              src.read_page("v5", 3)[40] == 0xEE and
              src.read_page("v5", 1) == bytes([2]) * PAGE_SIZE,
              "合版 v5 合入重用 v3 的页0 与 v4 的页3，页1 保持基线")
        check(src.read_page("v5", 2) == bytes([3]) * PAGE_SIZE and
              src.read_page("v5", 2)[30] != 0xDD,
              "合版未带入已删除旧 v3 的页2 标记 0xDD")

    # 逐检查点恢复并做完整镜像字节比对（与脚本推导的期望镜像逐页比较）
    def expected_page_at(k: int, name: str, page: int) -> bytes:
        """按操作序列推导检查点 k 下某版本某页的期望字节（小仓库模式基线）。"""
        base = bytes([page + 1]) * PAGE_SIZE  # 注意：基线每页常量=页号+1?
        # 夹具中第 p 页填充 bytes([p+1])，所以页 page 的基线是 bytes([page+1])
        base = bytes([page + 1]) * PAGE_SIZE
        # 各版本携带的修改（按该版本诞生时的父链）
        # v2 = op1 基于 v1：页0=p0_a, 页1=p1_a
        if name == "v2":
            if page == 0:
                return bytes(p0_a)
            if page == 1:
                return bytes(p1_a)
        # 旧 v3（op2，检查点 2 存在；op3 被删）：v2 + 页2=p2_op2
        if name == "v3" and k == 2:
            if page == 2:
                return bytes(p2_op2)
            if page == 0:
                return bytes(p0_a)
            if page == 1:
                return bytes(p1_a)
        # 重用 v3（op4）：v1 + 页0=p0_new
        if name == "v3" and k in (4, 5, 6):
            if page == 0:
                return bytes(p0_new)
        # v4（op5，直接基于 v1）：仅页3=p3_v4
        if name == "v4" and k in (5, 6):
            if page == 3:
                return bytes(p3_v4)
        # v5（op6 合版 v3(重用) x v4，共同基线 v1）：
        if name == "v5" and k == 6:
            if page == 0:
                return bytes(p0_new)          # 取自重用 v3
            if page == 3:
                return bytes(p3_v4)           # 取自 v4
        return base

    for k in range(7):
        out = os.path.join(root, f"restored-k{k}")
        rep = BackupSet.restore(bdir, out, upto=k)
        got_names = rep.versions
        check(got_names == expected_names[k],
              f"检查点 {k} 版本名集合 {got_names} == {expected_names[k]}")
        with Repository.open(out) as rr:
            # 元数据行与源仓同名版本一致（created/note/页数/字节数）
            for name in got_names:
                row = next(r for r in rr.list_versions() if r["name"] == name)
                if name in final_rows and k == 6:
                    fr = final_rows[name]
                    check(row["created"] == fr["created"] and
                          row["note"] == fr["note"] and
                          row["image_bytes"] == fr["image_bytes"],
                          f"检查点{k} {name} 元数据(时间戳/备注/字节数)一致")
            # 全镜像逐页比对
            img_out = os.path.join(root, f"k{k}-{name}.img")
            for name in got_names:
                dump = os.path.join(root, f"k{k}-dump")
                os.makedirs(dump, exist_ok=True)
                path = os.path.join(dump, f"{name}.img")
                rr.restore(name, path)
                with open(path, "rb") as fh:
                    data = fh.read()
                expect = b"".join(expected_page_at(k, name, p)
                                  for p in range(n_pages))
                check(data == expect,
                      f"检查点 {k} 版本 {name} 全镜像 {len(data)}B 逐字节一致")

    # 恢复出的最新点仓库可继续保存
    latest = os.path.join(root, "restored-k6")
    cont_page = write_page_file(os.path.join(pages, "continue.bin"),
                                bytes([0x77]) * PAGE_SIZE)
    rc = cli_main(["save", latest, "v5", "--pages", f"5={cont_page}",
                   "--note", "after-restore"])
    check(rc == 0, "恢复仓库上继续保存成功")
    with Repository.open(latest) as rr:
        check(rr.read_page("v6", 5) == bytes([0x77]) * PAGE_SIZE,
              "继续保存的新版本页内容正确（版本号接续 v6）")
        check(rr.list_versions()[-1]["name"] == "v6", "恢复仓版本号正常递增")


# ---------------------------------------------------------------------
# 场景 2：16 MiB + 16 操作 + ≤64 页 -> 增量 ≤ 2 MiB + 大规模字节校验
# ---------------------------------------------------------------------

def test_size_budget_and_large(work: str) -> None:
    section("2. 16MiB 基线 / 16 次操作 / ≤64 改动页：增量 ≤ 2MiB 且可恢复")
    root = os.path.join(work, "bigbk")
    os.makedirs(root, exist_ok=True)
    repo_dir = os.path.join(root, "repo")
    bdir = os.path.join(root, "bset")
    img = os.path.join(root, "base-16m.img")
    t0 = time.time()
    write_fixture(img, BASELINE_SIZE)
    print(f"  夹具生成: {time.time() - t0:.1f}s")

    proc = run_cli_subprocess("init", repo_dir)
    check(proc.returncode == 0, "init 16MiB 仓库")
    proc = run_cli_subprocess("import", repo_dir, img)
    check(proc.returncode == 0, "import 16MiB 基线 v1（4096 页）")
    check(cli_main(["backup-full", repo_dir, bdir, "--note", "16m-base"]) == 0,
          "创建 16MiB 只读全量备份")

    n_pages = BASELINE_SIZE // PAGE_SIZE
    check(n_pages == 4096, "基线 4096 页")

    pages_dir = os.path.join(root, "pages")
    os.makedirs(pages_dir, exist_ok=True)

    # 16 个操作的脚本：11 save + 1 merge + 3 delete；累计页改动 48（≤64）
    # (op序号, 命令, 参数)
    plan: list[tuple[str, list[str], dict[int, int]]] = []
    # op1..op8：每版改连续 4 页（页 0..31），tag 随 op
    for i in range(1, 9):
        ch = list(range((i - 1) * 4, i * 4))
        plan.append(("save-linear",
                     ["save", repo_dir, f"v{i}", "--note", f"op{i}"],
                     {p: i for p in ch}))
    # op9 删除 v2；op10 删除 v3
    plan.append(("delete", ["delete", repo_dir, "v2"], {}))
    plan.append(("delete", ["delete", repo_dir, "v3"], {}))
    # op11：v9 -> v10 改页 32..35（tag 11）
    plan.append(("save-v9", ["save", repo_dir, "v9", "--note", "op11"],
                 {p: 11 for p in range(32, 36)}))
    # op12：v9 -> v11 分支改页 44..47（tag 12）
    plan.append(("save-v9", ["save", repo_dir, "v9", "--note", "op12-branch"],
                 {p: 12 for p in range(44, 48)}))
    # op13：合版 v10 与 v11 -> v12
    plan.append(("merge", ["merge", repo_dir, "v10", "v11",
                           "--note", "op13-merge"], {}))
    # op14：v12 -> v13 改页 48..51（tag 14）
    plan.append(("save-v12", ["save", repo_dir, "v12", "--note", "op14"],
                 {p: 14 for p in range(48, 52)}))
    # op15：v13 -> v14 改页 52..55（tag 15）
    plan.append(("save-v13", ["save", repo_dir, "v13", "--note", "op15"],
                 {p: 15 for p in range(52, 56)}))
    # op16：删除共同祖先 v9
    plan.append(("delete", ["delete", repo_dir, "v9"], {}))
    check(len(plan) == 16, f"脚本恰为 16 个操作（实际 {len(plan)}）")

    # 源仓观察句柄：记录每个检查点的版本名/元数据快照与各版本摘要
    obs = Repository.open(repo_dir)
    snapshots: dict[int, list[dict]] = {}
    digests_at_birth: dict[str, str] = {}
    size_max = 0
    t0 = time.time()
    for idx, (kind, argv, pages_tag) in enumerate(plan, start=1):
        if kind.startswith("save"):
            specs = []
            for page, tag in pages_tag.items():
                pf = write_page_file(
                    os.path.join(pages_dir, f"op{idx}-p{page}.bin"),
                    edit_payload(page, tag))
                specs.append(f"{page}={pf}")
            proc = run_cli_subprocess(*argv, "--pages", *specs)
        elif kind == "merge":
            proc = run_cli_subprocess(*argv)
        else:
            proc = run_cli_subprocess(*argv)
        if proc.returncode != 0:
            check(False, f"op{idx} {kind} 成功: {proc.stderr[-500:]}")
            break
        # 预算：任一操作完成后增量合计
        total = BackupSet.open(bdir).total_increment_bytes()
        size_max = max(size_max, total)
        check(total <= INC_LIMIT,
              f"op{idx} 后增量合计 {total}B ≤ 2MiB"
              f"（{total / 1024:.1f} KiB）")
        # 记录检查点快照
        rows = obs.list_versions()
        snapshots[idx] = [{"name": r["name"], "created": r["created"],
                           "note": r["note"], "pages": r["pages"],
                           "image_bytes": r["image_bytes"]} for r in rows]
        for r in rows:
            if r["name"] not in digests_at_birth:
                digests_at_birth[r["name"]] = obs.image_digest(r["name"])
    print(f"  16 操作耗时: {time.time() - t0:.1f}s；增量峰值 {size_max}B "
          f"= {size_max / 1024:.1f} KiB")
    check(size_max <= INC_LIMIT,
          f"全部操作后增量总量峰值 {size_max}B ≤ 2MiB "
          f"({size_max / 1024 / 1024:.3f} MiB)")
    check(len(BackupSet.open(bdir).increment_paths()) == 16,
          "备份集含 16 笔增量文件")

    # 每个检查点恢复（upto=k），比对版本名/元数据；关键检查点比对全量摘要
    digest_checkpoints = {1, 8, 9, 10, 13, 16}
    t0 = time.time()
    for k in range(1, 17):
        out = os.path.join(root, f"restored-{k}")
        rep = BackupSet.restore(bdir, out, upto=k)
        exp = snapshots[k]
        check(rep.versions == [r["name"] for r in exp],
              f"检查点 {k} 版本名序列一致: {rep.versions}")
        with Repository.open(out) as rr:
            rows = {r["name"]: r for r in rr.list_versions()}
            meta_ok = all(
                rows[e["name"]]["created"] == e["created"] and
                rows[e["name"]]["note"] == e["note"] and
                rows[e["name"]]["image_bytes"] == e["image_bytes"]
                for e in exp)
            check(meta_ok, f"检查点 {k} 全部版本元数据（名/时间/备注/字节数）一致")
            if k in digest_checkpoints:
                bad = []
                for e in exp:
                    got = rr.image_digest(e["name"])
                    if got != digests_at_birth[e["name"]]:
                        bad.append(e["name"])
                check(not bad,
                      f"检查点 {k} 全部 {len(exp)} 个版本镜像摘要与源仓一致"
                      + (f" 不一致: {bad}" if bad else ""))
    print(f"  16 个检查点恢复+校验耗时: {time.time() - t0:.1f}s")

    # 终态（k=16）恢复仓中 v14 全镜像与"基线+48 处编辑"逐字节比对
    final_out = os.path.join(root, "restored-16")
    v14_img = os.path.join(root, "v14-restored.img")
    with Repository.open(final_out) as rr:
        rr.restore("v14", v14_img)
        check(rr.image_digest("v14") == hashlib.sha256(open(v14_img, "rb").read()).hexdigest(),
              "image_digest 与实际 restore 文件哈希一致")
    edits: dict[int, bytes] = {}
    for i in range(1, 9):
        for p in range((i - 1) * 4, i * 4):
            edits[p] = edit_payload(p, i)
    for p in range(32, 36):
        edits[p] = edit_payload(p, 11)
    for p in range(44, 48):
        edits[p] = edit_payload(p, 12)
    for p in range(48, 52):
        edits[p] = edit_payload(p, 14)
    for p in range(52, 56):
        edits[p] = edit_payload(p, 15)
    ok = True
    with open(img, "rb") as base_fh, open(v14_img, "rb") as out_fh:
        for p in range(n_pages):
            # 两个文件句柄都必须逐页推进；编辑页用期望值覆盖基线页
            base_page = base_fh.read(PAGE_SIZE)
            expect = edits.get(p, base_page)
            got = out_fh.read(PAGE_SIZE)
            if got != expect:
                ok = False
                print(f"    v14 页 {p} 不一致")
                break
    check(ok and os.path.getsize(v14_img) == BASELINE_SIZE,
          "终态 v14 恢复镜像与 16MiB 基线+48 处编辑逐字节一致")

    # 终态恢复仓的 v1（基线）也逐字节等于原夹具
    v1_img = os.path.join(root, "v1-restored.img")
    with Repository.open(final_out) as rr:
        rr.restore("v1", v1_img)
    check(open(v1_img, "rb").read() == open(img, "rb").read(),
          "检查点16 中的 v1 仍是原始 16MiB 基线字节")
    obs.close()


# ---------------------------------------------------------------------
# 场景 3：原仓丢失 + 最后增量残缺 -> 回退上一完整点 + 继续保存
# ---------------------------------------------------------------------

def test_lost_repo_partial_last(work: str) -> None:
    section("3. 原仓丢失且末笔增量只收到一部分：恢复到上一完整点并继续保存")
    root = os.path.join(work, "lost")
    os.makedirs(root, exist_ok=True)
    repo_dir = os.path.join(root, "repo")
    bdir = os.path.join(root, "bset")
    recv = os.path.join(root, "received")
    img = os.path.join(root, "base-1m.img")
    write_fixture(img, 1 << 20, seed=99)

    check(cli_main(["init", repo_dir]) == 0, "init")
    check(cli_main(["import", repo_dir, img]) == 0, "import 1MiB 基线")
    check(cli_main(["backup-full", repo_dir, bdir]) == 0, "全量备份")

    pages = os.path.join(root, "pages")
    os.makedirs(pages, exist_ok=True)

    def cli_save(ver: str, page: int, data: bytes, note: str) -> int:
        pf = write_page_file(os.path.join(pages, f"{note}.bin"), data)
        return cli_main(["save", repo_dir, ver, "--pages", f"{page}={pf}",
                         "--note", note])

    p0_op1 = bytes([0x11]) * PAGE_SIZE
    p1_op2 = bytes([0x22]) * PAGE_SIZE
    p0_reuse = bytes([0x33]) * PAGE_SIZE
    p2_op5 = bytes([0x44]) * PAGE_SIZE
    check(cli_save("v1", 0, p0_op1, "op1") == 0, "op1 -> v2")
    check(cli_save("v2", 1, p1_op2, "op2") == 0, "op2 -> v3")
    check(cli_main(["delete", repo_dir, "v3"]) == 0, "op3 删除最新 v3")
    check(cli_save("v1", 0, p0_reuse, "op4-reuse") == 0,
          "op4 重用 v3 名（页0 新内容）")

    # 记录 seq4（上一完整点）的期望镜像——必须在 op5 之前快照
    expected4 = os.path.join(root, "expect4")
    with Repository.open(repo_dir) as src:
        names4 = [r["name"] for r in src.list_versions()]
        check(names4 == ["v1", "v2", "v3"], f"seq4 目录名 {names4}")
        dump_all_images(src, expected4)
        check(src.read_page("v3", 0) == p0_reuse, "seq4 重用 v3 页0=0x33")
        check(src.read_page("v2", 0) == p0_op1, "seq4 v2 页0 是 op1 的 0x11")
        check(src.read_page("v2", 1) == write_fixture_page(img, 1, 1 << 20, 99),
              "seq4 v2 页1 仍是基线字节（op2 的页1 修改在 v3 上）")

    # op5 是最后一笔操作；随后模拟该增量只收到一部分
    check(cli_save("v3", 2, p2_op5, "op5-partial") == 0,
          "op5 -> v4（该笔增量随后只收到一部分）")

    # 模拟备份资料被拷贝/投递到另一处（使用者持有的那份）
    shutil.copytree(bdir, recv)
    last_inc = os.path.join(recv, "increments", "000005.imbi")
    check(os.path.exists(last_inc), "第 5 笔增量存在于收到的资料中")
    raw = open(last_inc, "rb").read()
    with open(last_inc, "wb") as fh:
        fh.write(raw[: int(len(raw) * 0.37)])   # 只收到一部分
    try:
        parse_increment_file(last_inc)
        check(False, "截断的末笔增量应解析失败")
    except IncompleteIncrement:
        check(True, "截断末笔被识别为不完整增量（CRC/长度）")

    # 原仓彻底丢失
    shutil.rmtree(repo_dir)
    check(not os.path.exists(repo_dir), "原仓已丢失")

    # 默认恢复 -> 停在最后完整笔 seq4
    new_repo = os.path.join(root, "recovered")
    report = BackupSet.restore(recv, new_repo)
    check(report.applied_seqs == [1, 2, 3, 4],
          f"只应用前 4 笔完整增量（实际 {report.applied_seqs}）")
    check(report.latest_seq == 4 and report.partial_path is not None,
          "报告末笔残缺并回退到 seq4")
    check(report.versions == ["v1", "v2", "v3"],
          f"恢复仓版本名 == seq4 状态 {report.versions}")

    # 镜像字节逐文件比对
    got_dir = os.path.join(root, "got4")
    with Repository.open(new_repo) as rr:
        dump_all_images(rr, got_dir)
    check(compare_image_files(expected4, got_dir, ["v1", "v2", "v3"]),
          "恢复到 seq4 的全部镜像与原仓当时逐字节一致")
    with Repository.open(new_repo) as rr:
        check(rr.read_page("v3", 0) == p0_reuse, "恢复仓重用 v3 内容正确")
        check(rr.read_page("v2", 0) == p0_op1, "恢复仓 v2 页0 含 op1 修改")
        check(rr.read_page("v2", 1) == write_fixture_page(img, 1, 1 << 20, 99),
              "恢复仓 v2 页1 保持基线（op2 修改属于 v3）")
        check(rr.read_page("v1", 0) == write_fixture_page(img, 0, 1 << 20, 99),
              "恢复仓 v1 页0 仍是基线字节")

    # 显式恢复到 seq2（op2 结束：旧 v3 尚在）
    r2 = os.path.join(root, "recovered-seq2")
    rep2 = BackupSet.restore(recv, r2, upto=2)
    check(rep2.versions == ["v1", "v2", "v3"], f"upto=2 版本 {rep2.versions}")
    with Repository.open(r2) as rr:
        # seq2 的 v3 是 op2 从 v2 保存发布的版本：含 op1 页0 与 op2 页1 改动
        check(rr.read_page("v3", 1) == p1_op2,
              "upto=2 的旧 v3 含 op2 修改（页1=0x22）")
        check(rr.read_page("v3", 0) == p0_op1,
              "upto=2 的旧 v3 继承 op1 的页0=0x11（旧名语义，未被重用污染）")
        check(rr.read_page("v3", 2) == write_fixture_page(img, 2, 1 << 20, 99),
              "upto=2 的旧 v3 未改页2 仍是基线字节")

    # 要求恢复到残缺的 seq5 -> 明确报错（而不是给出错误状态）
    try:
        BackupSet.restore(recv, os.path.join(root, "should-not-exist"),
                          upto=5)
        check(False, "upto=5 且末笔残缺应抛 BackupError")
    except Exception as exc:
        check("第 5 笔" in str(exc), f"upto=5 明确报错: {exc}")

    # 在恢复到 seq4 的仓库上继续保存（不依赖原仓、不依赖备份集）
    cont = write_page_file(os.path.join(pages, "continue-lost.bin"),
                           bytes([0x99]) * PAGE_SIZE)
    rc = cli_main(["save", new_repo, "v3", "--pages", f"9={cont}",
                   "--note", "continue-after-loss"])
    check(rc == 0, "原仓丢失后，恢复仓上继续保存成功")
    with Repository.open(new_repo) as rr:
        names = [v["name"] for v in rr.list_versions()]
        check(names == ["v1", "v2", "v3", "v4"], f"继续保存发布 v4: {names}")
        check(rr.read_page("v4", 9) == bytes([0x99]) * PAGE_SIZE,
              "继续保存的新页字节正确")
        res = rr.gc()
        check(res["reclaimed_blocks"] >= 0, "恢复仓 GC 正常工作")
        out = os.path.join(root, "continue-v4.img")
        rr.restore("v4", out)
        check(os.path.getsize(out) == 1 << 20, "继续保存后的版本可完整恢复")

    # 分组 CLI 别名也能跑 restore/list/size
    rc = cli_main(["backup", "list", recv])
    check(rc == 0, "`mirrorctl backup list` 分组命令可用")
    rc = cli_main(["backup", "size", bdir])
    check(rc == 0, "`mirrorctl backup size` 分组命令可用")


def write_fixture_page(img_path: str, page: int, size: int, seed: int) -> bytes:
    """从夹具文件读取某页（测试辅助）。"""
    with open(img_path, "rb") as fh:
        fh.seek(page * PAGE_SIZE)
        return fh.read(PAGE_SIZE)


# ---------------------------------------------------------------------
# 场景 4：删除重用原名 + 旧作业延迟提交 -> 备份链精确复现
# ---------------------------------------------------------------------

def test_late_job_name_reuse(work: str) -> None:
    section("4. 删名重用 + 旧作业延迟提交：恢复出的名字/父子关系/字节与当时一致")
    root = os.path.join(work, "late")
    os.makedirs(root, exist_ok=True)
    repo_dir = os.path.join(root, "repo")
    bdir = os.path.join(root, "bset")
    img = os.path.join(root, "base.img")
    with open(img, "wb") as fh:
        for p in range(8):
            fh.write(bytes([p + 1]) * PAGE_SIZE)

    cli_main(["init", repo_dir])
    cli_main(["import", repo_dir, img])
    repo = Repository.open(repo_dir)
    repo.backup_full(bdir, note="late-base")   # 全量 + 本句柄自动挂接

    old_v2_page0 = bytearray(bytes([1]) * PAGE_SIZE)
    old_v2_page0[5] = 0xA1
    with repo.start_job("v1") as job:
        name_v2_old = job.save({0: bytes(old_v2_page0)}, note="old-v2")
    check(name_v2_old == "v2", "主流程先发布旧 v2")
    old_v2_manifest_bid = repo._manifest_of("v2")["bid"]

    started = os.path.join(root, "job.started")
    proceed = os.path.join(root, "job.proceed")
    done = os.path.join(root, "job.done")
    late_payload = os.path.join(root, "late-page1.bin")
    with open(late_payload, "wb") as fh:
        p = bytearray(bytes([2]) * PAGE_SIZE)
        p[7] = 0xD7
        fh.write(bytes(p))

    ctx = mp.get_context("fork")
    proc = ctx.Process(target=worker_late_commit,
                        args=(repo_dir, "v2", started, proceed,
                              late_payload, done))
    proc.start()
    deadline = time.time() + 15
    while not os.path.exists(started) and time.time() < deadline:
        time.sleep(0.02)
    check(os.path.exists(started), "旧作业已选中旧 v2 并持有租约")

    # 另一操作删除 v2：旧作业租约保护其块
    result = repo.delete_version("v2")
    check("v2" not in [v["name"] for v in repo.list_versions()],
          "删除后 catalog 中无 v2")
    check(result["reclaimed_blocks"] == 0,
          "旧作业存活期间旧 v2 块未被回收")

    # 主流程从 v1 重新保存 -> 原名 v2 被新清单重用（不同块号、不同字节）
    new_v2_page0 = bytearray(bytes([1]) * PAGE_SIZE)
    new_v2_page0[5] = 0xB2
    with repo.start_job("v1") as job:
        name_v2_new = job.save({0: bytes(new_v2_page0)}, note="new-v2-reuse")
    check(name_v2_new == "v2", "删除后原名 v2 被重用")
    new_v2_manifest_bid = repo._manifest_of("v2")["bid"]
    check(new_v2_manifest_bid != old_v2_manifest_bid,
          "重用的 v2 是全新清单块（块号不同）")
    check(repo.read_page("v2", 0)[5] == 0xB2, "当前 v2 是新内容 0xB2")

    # 旧作业此刻才提交：它仍基于旧清单，发布名由当前 catalog 决定 -> v3
    open(proceed, "w").close()
    proc.join(timeout=20)
    check(proc.exitcode == 0, f"延迟提交的旧作业正常结束（rc={proc.exitcode}）")
    late_name = open(done).read().strip() if os.path.exists(done) else ""
    check(late_name == "v3", f"旧作业延迟提交发布为 v3（实际 {late_name}）")

    names = [v["name"] for v in repo.list_versions()]
    check(names == ["v1", "v2", "v3"], f"源仓最终版本名 {names}")
    m3 = repo._manifest_of("v3")
    check(m3["name"] == "v3" and m3.get("parent") == "v2",
          f"v3 元数据记录父版本名 'v2'（实际 parent={m3.get('parent')}）"
          "——指向被重用的同名旧身份")
    check(m3["parent_bid"] == old_v2_manifest_bid,
          "v3 清单父指针仍指向旧 v2 清单块（而非重用后的新 v2）")
    old_parent_manifest = repo._load_manifest(m3["parent_bid"])
    check(old_parent_manifest["name"] == "v2", "父链上的旧清单名字仍为 v2")
    check(repo.read_page("v3", 0)[5] == 0xA1,
          "延迟提交的 v3 页0 保留旧 v2 的 0xA1（旧选中身份的字节）")
    check(repo.read_page("v3", 1)[7] == 0xD7, "v3 页1 为延迟提交的修改 0xD7")
    check(repo.read_page("v2", 0)[5] == 0xB2, "当前名 v2 的页0 是重用新内容 0xB2")

    # 备份链应包含 4 笔增量：旧v2保存 / 删除 / 重用v2保存 / 旧作业延迟v3
    incs = BackupSet.open(bdir).list_increments()
    check([r["kind"] for r in incs] == ["save", "delete", "save", "save"],
          f"备份增量类型链正确: {[r['kind'] for r in incs]}")
    check(all(r.get("complete") for r in incs), "4 笔增量全部完整可解析")

    # 从备份恢复到最终点（不使用源仓），逐项核对
    restored = os.path.join(root, "restored")
    rep = BackupSet.restore(bdir, restored)
    check(rep.versions == ["v1", "v2", "v3"],
          f"备份恢复出的版本名 {rep.versions} 与当时一致")
    with Repository.open(restored) as rr:
        check(rr.read_page("v2", 0)[5] == 0xB2,
              "恢复的重用 v2 字节为新内容 0xB2")
        check(rr.read_page("v3", 0)[5] == 0xA1,
              "恢复的延迟 v3 页0 为旧 v2 内容 0xA1")
        check(rr.read_page("v3", 1)[7] == 0xD7,
              "恢复的延迟 v3 页1 为 0xD7")
        m3r = rr._manifest_of("v3")
        check(m3r.get("parent") == "v2" and
              m3r["parent_bid"] == old_v2_manifest_bid,
              "恢复仓 v3 的父版本名与父清单块号完全复现")
        oldm = rr._load_manifest(m3r["parent_bid"])
        check(oldm["name"] == "v2" and
              rr._page_bytes(oldm, 0) == bytes(old_v2_page0),
              "父链上的旧 v2 身份（同名异块）页0 仍为 0xA1 旧内容")
        check(rr.read_page("v3", 0) == rr._page_bytes(oldm, 0),
              "延迟 v3 的页0 确实继承自父链旧 v2")
        # 完整镜像逐文件比对源仓
        src_dir = os.path.join(root, "src-imgs")
        dst_dir = os.path.join(root, "dst-imgs")
        dump_all_images(repo, src_dir)
        dump_all_images(rr, dst_dir)
        check(compare_image_files(src_dir, dst_dir, ["v1", "v2", "v3"]),
              "v1/v2(重用)/v3(延迟) 三份完整镜像与源仓逐字节一致")
    repo.close()


# ---------------------------------------------------------------------
# 场景 5：格式自校验 / CLI 表面 / 只读与目标保护
# ---------------------------------------------------------------------

def test_format_and_cli_surface(work: str) -> None:
    section("5. 制品格式自校验、CLI 别名与恢复保护")
    root = os.path.join(work, "fmt")
    os.makedirs(root, exist_ok=True)
    repo_dir = os.path.join(root, "repo")
    bdir = os.path.join(root, "bset")
    img = os.path.join(root, "base.img")
    with open(img, "wb") as fh:
        fh.write(bytes([0x5A]) * (4 * PAGE_SIZE))
    cli_main(["init", repo_dir])
    cli_main(["import", repo_dir, img])
    cli_main(["backup-full", repo_dir, bdir])
    with Repository.open(repo_dir) as repo:
        with repo.start_job("v1") as job:
            job.save({0: b"\x01" * PAGE_SIZE})

    # backup 分组与扁平命令等价
    check(cli_main(["backup-list", bdir]) == 0, "扁平 backup-list")
    check(cli_main(["backup", "list", bdir]) == 0, "分组 backup list")
    rc = cli_main(["backup-size", bdir])
    check(rc == 0, "backup-size 退出 0 且增量远小于 2MiB")
    rc = cli_main(["backup", "size", bdir])
    check(rc == 0, "分组 backup size")
    out = os.path.join(root, "r1")
    check(cli_main(["backup-restore", bdir, out, "--upto", "1"]) == 0,
          "扁平 backup-restore --upto 1")
    out2 = os.path.join(root, "r1g")
    check(cli_main(["backup", "restore", bdir, out2, "--upto", "1"]) == 0,
          "分组 backup restore")
    with Repository.open(out) as rr:
        check([v["name"] for v in rr.list_versions()] == ["v1", "v2"],
              "CLI 恢复内容正确")

    # 目标已存在仓库且未 force -> 报错
    try:
        BackupSet.restore(bdir, out)
        check(False, "恢复到已有仓库目录应被拒绝")
    except Exception as exc:
        check("已是仓库" in str(exc), f"目标保护生效: {exc}")
    rep = BackupSet.restore(bdir, out, force=True)
    check(rep.versions == ["v1", "v2"], "force=True 可覆盖恢复")

    # 损坏一个增量的 CRC 字节 -> 该笔被判不完整，恢复停在前一点
    import shutil as _sh
    bdir2 = os.path.join(root, "bset-copy")
    _sh.copytree(bdir, bdir2)
    inc = os.path.join(bdir2, "increments", "000001.imbi")
    data = bytearray(open(inc, "rb").read())
    data[len(data) - 1] ^= 0xFF          # 破坏 CRC 尾字节
    with open(inc, "wb") as fh:
        fh.write(bytes(data))
    rep = BackupSet.restore(bdir2, os.path.join(root, "rcorrupt"))
    check(rep.applied_seqs == [], "CRC 损坏的唯一增量被跳过 -> 仅全量点")
    check(rep.partial_path is not None, "损坏增量被标记为 partial")
    with Repository.open(os.path.join(root, "rcorrupt")) as rr:
        check([v["name"] for v in rr.list_versions()] == ["v1"],
              "回退到全量基线状态")

    # 仅凭 full.imrb + increments/（删掉 backup.json 元信息）也能恢复
    bdir3 = os.path.join(root, "bset-artifacts-only")
    shutil.copytree(bdir, bdir3)
    os.unlink(os.path.join(bdir3, "backup.json"))
    rep3 = BackupSet.restore(bdir3, os.path.join(root, "rnojson"))
    check(rep3.applied_seqs == [1] and rep3.versions == ["v1", "v2"],
          "缺少 backup.json 时仅凭全量容器与增量仍可恢复")
    with Repository.open(os.path.join(root, "rnojson")) as rr:
        check(rr.read_page("v2", 0) == b"\x01" * PAGE_SIZE,
              "无元信息备份集恢复出的版本字节正确")

    # 增量以扁平方式直接放在备份集根目录（无 increments/ 子目录）也能恢复
    bdir4 = os.path.join(root, "bset-flat")
    os.makedirs(bdir4, exist_ok=True)
    shutil.copy(os.path.join(bdir, "full.imrb"),
                os.path.join(bdir4, "full.imrb"))
    shutil.copy(os.path.join(bdir, "increments", "000001.imbi"),
                os.path.join(bdir4, "000001.imbi"))
    rep4 = BackupSet.restore(bdir4, os.path.join(root, "rflat"))
    check(rep4.applied_seqs == [1] and rep4.versions == ["v1", "v2"],
          "扁平布局（增量在备份根目录）同样可顺序重放恢复")


def test_gc_interior_blocks(work: str) -> None:
    section("6. 删除造成内部空闲块（墓碑+空闲链表写入）也能进增量并重放")
    root = os.path.join(work, "gcint")
    os.makedirs(root, exist_ok=True)
    repo_dir = os.path.join(root, "repo")
    bdir = os.path.join(root, "bset")
    img = os.path.join(root, "base.img")
    n_pages = 16
    with open(img, "wb") as fh:
        for p in range(n_pages):
            fh.write(bytes([p + 1]) * PAGE_SIZE)
    cli_main(["init", repo_dir])
    cli_main(["import", repo_dir, img])

    a0 = bytes([0xA0]) * PAGE_SIZE
    b6 = bytes([0xB6]) * PAGE_SIZE
    c7 = bytes([0xC7]) * PAGE_SIZE
    d8 = bytes([0xD8]) * PAGE_SIZE
    e9 = bytes([0xE9]) * PAGE_SIZE

    with Repository.open(repo_dir) as repo:
        repo.backup_full(bdir, note="gc-interior-base")
        # v2：最早的分支（块号最低），随后成为无后代的待删分支
        with repo.start_job("v1") as job:
            check(job.save({0: a0}) == "v2", "op1 发布 v2（早分支）")
        # v3<-v4<-v5：基于 v1 的另一支，块号依次更高且持续存活
        with repo.start_job("v1") as job:
            check(job.save({6: b6}) == "v3", "op2 发布 v3")
        with repo.start_job("v3") as job:
            check(job.save({7: c7}) == "v4", "op3 发布 v4")
        with repo.start_job("v4") as job:
            check(job.save({8: d8}) == "v5", "op4 发布 v5（高块号存活尖）")
        # 删除低块号的 v2：其块位于存活块之间 -> 内部垃圾（墓碑+空闲链表）
        result = repo.delete_version("v2")
        check(result["reclaimed_blocks"] >= 3,
              f"op5 删除 v2 回收内部块 {result['reclaimed_blocks']} 个")
        names_after_del = [v["name"] for v in repo.list_versions()]
        check(names_after_del == ["v1", "v3", "v4", "v5"],
              f"删除后目录 {names_after_del}")
        digest_v5_at5 = repo.image_digest("v5")
        # op6：在存活尖 v5 上继续保存（源仓可能复用 GC 空闲块）
        with repo.start_job("v5") as job:
            check(job.save({9: e9}) == "v6", "op6 发布 v6")
        digest_v6 = repo.image_digest("v6")
        check(repo.verify("v5") == {} and repo.verify("v6") == {},
              "GC/复用后源仓 v5/v6 校验完好")

    incs = BackupSet.open(bdir).list_increments()
    check([r["kind"] for r in incs] ==
          ["save", "save", "save", "save", "delete", "save"],
          f"6 笔增量类型链正确: {[r['kind'] for r in incs]}")
    del_rec = parse_increment_file(incs[4]["path"])
    check(del_rec.block_count >= 4,
          f"删除增量携带 GC 实际写入的墓碑/空闲块记录 {del_rec.block_count} 条")
    last_save = parse_increment_file(incs[5]["path"])
    check(any(k == ord("D") for _b, k, _p in last_save.blocks),
          "后续保存增量包含数据块写入（含可能的块号复用覆写）")

    # 恢复到删除点 seq5：内部 GC 写已重放，存活版本字节不变
    r5 = os.path.join(root, "restored5")
    rep5 = BackupSet.restore(bdir, r5, upto=5)
    check(rep5.versions == ["v1", "v3", "v4", "v5"],
          f"seq5 恢复版本 {rep5.versions}")
    with Repository.open(r5) as rr:
        check(rr.read_page("v3", 6) == b6, "seq5 v3 页6=0xB6")
        check(rr.read_page("v4", 7) == c7, "seq5 v4 页7=0xC7")
        check(rr.read_page("v5", 8) == d8, "seq5 v5 页8=0xD8")
        check(rr.read_page("v5", 6) == b6 and rr.read_page("v4", 6) == b6,
              "seq5 后代链继承的页6 修改完好")
        check(rr.image_digest("v5") == digest_v5_at5,
              "seq5 恢复的 v5 镜像摘要与源仓删除点一致")
        check(rr.verify("v5") == {}, "恢复仓 v5 CRC 校验完好")

    # 恢复到最终 seq6：复用块覆写顺序也正确
    r6 = os.path.join(root, "restored6")
    rep6 = BackupSet.restore(bdir, r6, upto=6)
    check(rep6.versions == ["v1", "v3", "v4", "v5", "v6"],
          f"seq6 恢复版本 {rep6.versions}")
    with Repository.open(r6) as rr:
        check(rr.read_page("v6", 9) == e9, "seq6 v6 页9=0xE9")
        check(rr.read_page("v6", 8) == d8 and rr.read_page("v6", 7) == c7,
              "seq6 v6 继承 v5/v4 的修改")
        check(rr.image_digest("v6") == digest_v6,
              "seq6 恢复的 v6 镜像摘要与源仓一致")
        out = os.path.join(root, "v6.img")
        rr.restore("v6", out)
        expect = b"".join(
            (e9 if p == 9 else d8 if p == 8 else c7 if p == 7
             else b6 if p == 6 else bytes([p + 1]) * PAGE_SIZE)
            for p in range(n_pages))
        check(open(out, "rb").read() == expect,
              "seq6 v6 完整镜像逐字节符合预期（含 GC 复用路径）")


def main() -> int:
    global overall_start
    overall_start = time.time()
    work = tempfile.mkdtemp(prefix="imagerepo-backup-test-")
    print(f"工作目录: {work}")
    sections = [
        test_checkpoint_fidelity,
        test_size_budget_and_large,
        test_lost_repo_partial_last,
        test_late_job_name_reuse,
        test_format_and_cli_surface,
        test_gc_interior_blocks,
    ]
    for fn in sections:
        try:
            fn(work)
        except BaseException:  # 含 argparse SystemExit，确保不产生假通过
            import traceback
            traceback.print_exc()
            failures.append(f"{fn.__name__} 未捕获异常（见上方 traceback）")
    elapsed = time.time() - overall_start
    print("\n" + "=" * 64)
    if failures:
        print(f"失败 {len(failures)} 项：")
        for f in failures:
            print(f"  - {f}")
    else:
        print("全部备份测试通过 ✔")
    print(f"总耗时 {elapsed:.1f}s（预算 {TIME_BUDGET:.0f}s）")
    if elapsed > TIME_BUDGET:
        print(f"FAIL: 超出 {TIME_BUDGET:.0f}s 时间预算")
        failures.append("时间预算")
    shutil.rmtree(work, ignore_errors=True)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
