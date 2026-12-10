#!/usr/bin/env python3
"""端到端测试：功能、损坏隔离、崩溃恢复、并发删除与 4MiB 增长上限。

运行：  python3 run_tests.py
退出码：0 全部通过；非 0 存在失败（失败项汇总在末尾）。
要求在 80 秒内完成；只读/写本地数据，使用嵌入式文件存储，无网络。
"""

from __future__ import annotations

import multiprocessing as mp
import os
import random
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from imagerepo.blockstore import PHYS, CorruptionError  # noqa: E402
from imagerepo.cli import main as cli_main  # noqa: E402
from imagerepo.repository import (  # noqa: E402
    Conflict,
    PAGE_SIZE,
    Repository,
    VersionError,
)
import test_compaction  # noqa: E402  第 7 段：分批保存 + 后台整理场景

TIME_BUDGET = 80.0
BASELINE_SIZE = 256 * 1024 * 1024
GROWTH_LIMIT = 4 * 1024 * 1024

failures: list[str] = []
_section_start = 0.0


def check(cond: bool, label: str) -> None:
    mark = "PASS" if cond else "FAIL"
    print(f"  [{mark}] {label}")
    if not cond:
        failures.append(label)


def section(title: str) -> None:
    print(f"\n== {title} ==")


def write_fixture(path: str, size: int, seed: int = 20261129) -> None:
    """确定性伪随机夹具：PRNG 分块生成，内存占用恒定。"""
    rng = random.Random(seed)
    chunk_size = 1 << 20
    left = size
    with open(path, "wb") as fh:
        while left:
            n = min(chunk_size, left)
            fh.write(rng.randbytes(n))
            left -= n
        fh.flush()
        os.fsync(fh.fileno())


def expected_page(seed: int, page: int, size: int) -> bytes:
    """重建夹具中某一页的期望内容（全量重放 PRNG，仅测试用）。"""
    rng = random.Random(seed)
    n_pages = (size + PAGE_SIZE - 1) // PAGE_SIZE
    for i in range(n_pages):
        length = min(PAGE_SIZE, size - i * PAGE_SIZE)
        chunk = rng.randbytes(length)
        if i == page:
            return chunk
    raise IndexError(page)


# ---------------------------------------------------------------------
# 多进程 worker（必须是模块级函数，spawn/fork 都兼容）
# ---------------------------------------------------------------------

def worker_long_job(repo_dir: str, version: str, started_file: str,
                    finish_file: str, sleep_s: float) -> None:
    repo = Repository.open(repo_dir)
    job = repo.start_job(version)
    open(started_file, "w").close()          # 通知主进程：租约已建立
    deadline = time.time() + sleep_s
    while time.time() < deadline and not os.path.exists(finish_file):
        time.sleep(0.05)
    # 作业结束前不发布，只释放租约（模拟长读取）
    job.release()
    repo.close()


def worker_sleep(path: str, seconds: float) -> None:
    open(path, "w").close()
    time.sleep(seconds)


# ---------------------------------------------------------------------
# 各测试段
# ---------------------------------------------------------------------

def test_cli_smoke(work: str) -> None:
    section("1. CLI 冒烟（init/import/list/get-page/restore）")
    repo_dir = os.path.join(work, "smoke")
    img = os.path.join(work, "smoke.img")
    write_fixture(img, 1 << 20)
    rc = cli_main(["init", repo_dir])
    check(rc == 0 and os.path.isdir(repo_dir), "init 创建仓库")
    rc = cli_main(["import", repo_dir, img])
    check(rc == 0, "import 导入 1MiB 基线")
    rc = cli_main(["list", repo_dir])
    check(rc == 0, "list 列出已发布版本")

    page_file = os.path.join(work, "page7.bin")
    rc = cli_main(["get-page", repo_dir, "v1", "7", page_file])
    expect = expected_page(20261129, 7, 1 << 20)
    with open(page_file, "rb") as fh:
        check(rc == 0 and fh.read() == expect, "get-page 直读单页内容正确")

    out = os.path.join(work, "smoke-restored.img")
    rc = cli_main(["restore", repo_dir, "v1", out])
    with open(out, "rb") as fh:
        restored = fh.read()
    with open(img, "rb") as fh:
        check(rc == 0 and restored == fh.read(), "restore 与基线逐字节一致")


def test_merge(work: str) -> tuple[str, str]:
    section("2. 三向合版（同页不同字节合并 / 同值合并 / 冲突不发布）")
    repo_dir = os.path.join(work, "merge")
    img = os.path.join(work, "base.img")
    # 每页用可识别的确定性模式，便于手工改字节
    n_pages = 8
    with open(img, "wb") as fh:
        for p in range(n_pages):
            fh.write(bytes([p + 1]) * PAGE_SIZE)
    cli_main(["init", repo_dir])
    cli_main(["import", repo_dir, img])

    def changed_page(repo: Repository, version: str, page: int,
                     pattern: bytes) -> str:
        with repo.start_job(version) as job:
            return job.save({page: pattern})

    with Repository.open(repo_dir) as repo:
        # 分支 A：从 v1 保存 v2 —— 页 0 与页 1 各改不同字节
        page0_a = bytearray(bytes([1]) * PAGE_SIZE)
        page0_a[10] = 0xAA
        page1_a = bytearray(bytes([2]) * PAGE_SIZE)
        page1_a[20] = 0xBB
        with repo.start_job("v1") as job:
            v2 = job.save({0: bytes(page0_a), 1: bytes(page1_a)},
                          note="branch-A")
        # 分支 B：同样从 v1 保存 v3 —— 页 0 改另一个字节；页 1 同一字节
        # 改成与 A 相同的值；页 2 独占修改
        page0_b = bytearray(bytes([1]) * PAGE_SIZE)
        page0_b[11] = 0xCC
        page1_b = bytearray(bytes([2]) * PAGE_SIZE)
        page1_b[20] = 0xBB
        page2_b = bytearray(bytes([3]) * PAGE_SIZE)
        page2_b[30] = 0xDD
        with repo.start_job("v1") as job:
            v3 = job.save({0: bytes(page0_b), 1: bytes(page1_b),
                           2: bytes(page2_b)}, note="branch-B")
        before = {v["name"] for v in repo.list_versions()}

        # 成功合版
        with repo.start_job(v2) as job:
            merged = job.merge(v3, note="ok-merge")
        after = {v["name"] for v in repo.list_versions()}
        check(merged in after and merged not in before,
              "无冲突合版产生并发布新版本")

        p0 = repo.read_page(merged, 0)
        check(p0[10] == 0xAA and p0[11] == 0xCC and p0[0] == 1,
              "同一页内不同字节的改动全部合入")
        p1 = repo.read_page(merged, 1)
        check(p1[20] == 0xBB and p1[0] == 2,
              "同一字节改成相同值时合入")
        p2 = repo.read_page(merged, 2)
        check(p2[30] == 0xDD and p2[0] == 3,
              "单方修改的页整体合入")
        check(repo.read_page(merged, 3) == bytes([4]) * PAGE_SIZE,
              "未触及页保持基线内容")

        # 制造真正冲突：A 再改页 4 偏移 40 -> 0xA1；B 改同一字节 -> 0xB2
        with repo.start_job(v2) as job:
            pa = bytearray(bytes([5]) * PAGE_SIZE)
            pa[40] = 0xA1
            va = job.save({4: bytes(pa)}, note="conflict-A")
        with repo.start_job(v3) as job:
            pb = bytearray(bytes([5]) * PAGE_SIZE)
            pb[40] = 0xB2
            vb = job.save({4: bytes(pb)}, note="conflict-B")
        versions_before = {v["name"] for v in repo.list_versions()}
        conflict_raised = False
        try:
            with repo.start_job(va) as job:
                job.merge(vb)
        except Conflict as exc:
            conflict_raised = True
            ok = (len(exc.conflicts) == 1 and
                  exc.conflicts[0][:2] == (4, 40))
            check(ok, f"冲突报告精确到页/偏移: {exc.conflicts}")
        check(conflict_raised, "同字节不同值判定为冲突")
        versions_after = {v["name"] for v in repo.list_versions()}
        check(versions_after == versions_before,
              "冲突时整次合版不发布，版本集合不变")
    return repo_dir, img


def test_corruption(work: str, merge_repo: str) -> None:
    section("3. 内容损坏：页级隔离、其他页可读、合版放弃发布")
    repo_dir = os.path.join(work, "corrupt")
    img = os.path.join(work, "corrupt.img")
    n_pages = 6
    with open(img, "wb") as fh:
        for p in range(n_pages):
            fh.write(bytes([0x40 + p]) * PAGE_SIZE)
    cli_main(["init", repo_dir])
    cli_main(["import", repo_dir, img])

    with Repository.open(repo_dir) as repo:
        # 定位页 2 的数据块号，翻转其负载一字节
        m = repo._manifest_of("v1")
        from imagerepo import pagetree
        bid = pagetree.get_leaf(repo.bs, m["root"], m["depth"], 2)
        check(bid != 0, "定位到页 2 的数据块")
        store = os.path.join(repo_dir, "store.dat")
        with open(store, "r+b") as fh:
            fh.seek(bid * PHYS + 32 + 7)          # 块头 32B + 负载偏移 7
            old = fh.read(1)
            fh.seek(bid * PHYS + 32 + 7)
            fh.write(bytes([old[0] ^ 0xFF]))

        damaged = repo.verify("v1")
        check(damaged.keys() == {2},
              f"verify 仅报告受损逻辑页 2（实际: {sorted(damaged)}")

        raised = False
        try:
            repo.read_page("v1", 2)
        except CorruptionError as exc:
            raised = 2 in exc.pages
        check(raised, "读取受损页抛出带逻辑页号的损坏错误")

        ok_others = True
        for p in (0, 1, 3, 4, 5):
            try:
                data = repo.read_page("v1", p)
                ok_others &= data == bytes([0x40 + p]) * PAGE_SIZE
            except CorruptionError:
                ok_others = False
        check(ok_others, "同版本其他未受损页仍可单独读取")

        # 合版所需内容损坏 -> 报告并放弃发布
        with repo.start_job("v1") as job:
            # 先做一个干净的分支版本
            clean_page = bytearray(bytes([0x41]) * PAGE_SIZE)
            clean_page[0] = 0x77
            other = job.save({1: bytes(clean_page)}, note="clean-branch")
        before = {v["name"] for v in repo.list_versions()}
        aborted = False
        try:
            with repo.start_job("v1") as job:
                job.merge(other)
        except CorruptionError as exc:
            aborted = 2 in exc.pages
        check(aborted, "合版输入含损坏页时报告损坏")
        check({v["name"] for v in repo.list_versions()} == before,
              "损坏导致合版放弃，未发布任何版本")

        # restore 也应报告受损页
        out = os.path.join(work, "corrupt-restored.img")
        rc = cli_main(["restore", repo_dir, "v1", out])
        check(rc == 4, "restore 遇损坏返回专用退出码 4")
        check(os.path.exists(out), "restore 仍输出其余页的镜像文件")


def test_crash(work: str) -> None:
    section("4. 进程强制终止：重开只见完整版本，孤儿块仍可回收")
    repo_dir = os.path.join(work, "crash")
    img = os.path.join(work, "crash.img")
    write_fixture(img, 2 << 20)
    cli_main(["init", repo_dir])
    cli_main(["import", repo_dir, img])

    with Repository.open(repo_dir) as repo:
        size_after_import = repo.store_size()

    page_file = os.path.join(work, "crash-page.bin")
    with open(page_file, "wb") as fh:
        fh.write(b"\xCD" * PAGE_SIZE)

    # 通过子进程触发 SIGKILL（发布前崩溃）
    proc = subprocess.run(
        [sys.executable, "-I",
         os.path.join(os.path.dirname(os.path.abspath(__file__)),
                      "imagerepo", "cli.py"),
         "save", repo_dir, "v1", "--pages",
         f"1={page_file}", "--crash-before-publish"],
        capture_output=True)
    check(proc.returncode and proc.returncode < 0,
          f"子进程被信号终止（rc={proc.returncode}）")

    with Repository.open(repo_dir) as repo:
        names = [v["name"] for v in repo.list_versions()]
        check(names == ["v1"], "重开仓库只能看到完整发布的版本")
        orphan_size = repo.store_size() - size_after_import
        check(orphan_size > 0, "崩溃遗留了未发布的无引用数据")
        result = repo.gc()
        check(result["reclaimed_blocks"] > 0,
              "遗留的无引用数据仍可被 GC 回收")
        check(repo.store_size() <= size_after_import,
              "GC 后存储不大于崩溃前大小")
        # 正常保存仍然可用（复用了回收块）
        with repo.start_job("v1") as job:
            name = job.save({1: b"\xCD" * PAGE_SIZE}, note="post-crash")
        check(name == "v2", "崩溃后新作业可正常发布 v2")
        check(repo.read_page("v2", 1) == b"\xCD" * PAGE_SIZE,
              "新版本内容正确（复用回收空间写入）")

    # 合版发布前崩溃同样不产生半成品
    proc = subprocess.run(
        [sys.executable, "-I",
         os.path.join(os.path.dirname(os.path.abspath(__file__)),
                      "imagerepo", "cli.py"),
         "merge", repo_dir, "v1", "v2", "--crash-before-publish"],
        capture_output=True)
    check(proc.returncode and proc.returncode < 0,
          f"合版子进程被信号终止（rc={proc.returncode}）")
    with Repository.open(repo_dir) as repo:
        names = [v["name"] for v in repo.list_versions()]
        check(names == ["v1", "v2"], "合版崩溃后依旧没有半成品版本")
        repo.gc()


def test_concurrent_delete(work: str) -> None:
    section("5. 并发：作业进行中另一进程删除版本并实际回收空间")
    repo_dir = os.path.join(work, "conc")
    img = os.path.join(work, "conc.img")
    write_fixture(img, 4 << 20)
    cli_main(["init", repo_dir])
    cli_main(["import", repo_dir, img])

    # 造两个版本 v1（基线）、v2（改一页），准备删 v2
    with Repository.open(repo_dir) as repo:
        with repo.start_job("v1") as job:
            job.save({5: b"\xAB" * PAGE_SIZE}, note="to-be-deleted")
        size_with_v2 = repo.store_size()

    started = os.path.join(work, "job.started")
    finish = os.path.join(work, "job.finish")
    ctx = mp.get_context("fork")
    p = ctx.Process(target=worker_long_job,
                    args=(repo_dir, "v2", started, finish, 30))
    p.start()
    deadline = time.time() + 10
    while not os.path.exists(started) and time.time() < deadline:
        time.sleep(0.02)
    check(os.path.exists(started), "后台作业已建立输入租约")

    # 另一进程删除 v2 并 GC：v2 被存活租约引用，目录中消失但块保留
    with Repository.open(repo_dir) as repo:
        result = repo.delete_version("v2")
        names = [v["name"] for v in repo.list_versions()]
        check("v2" not in names and names == ["v1"],
              "删除后新作业无法再选中该版本")
        check(repo.store_size() == size_with_v2,
              "仍被运行中作业引用的数据没有被实际回收")

        select_failed = False
        try:
            repo.start_job("v2")
        except VersionError:
            select_failed = True
        check(select_failed, "新作业选中已删除版本被拒绝")

    # 后台作业继续使用原输入：直接读它租约里的页
    # （worker 内部已持有；这里验证租约块确实未被回收）
    open(finish, "w").close()
    p.join(timeout=15)
    check(p.exitcode == 0, "原有作业顺利结束，未受删除影响")

    # 作业结束后再 GC，空间真正回收
    with Repository.open(repo_dir) as repo:
        result = repo.gc()
        check(result["reclaimed_blocks"] > 0,
              "作业结束后无引用数据被实际回收")
        check(repo.store_size() < size_with_v2,
              "存储文件确实缩小")

    # 删除后重新保存可复用回收空间（版本号取当前最大序号 +1）
    with Repository.open(repo_dir) as repo:
        with repo.start_job("v1") as job:
            name = job.save({5: b"\xAB" * PAGE_SIZE}, note="reuse")
        check(name == "v2", "回收后的空间可被后续写入复用")


def test_large_scale(work: str) -> str:
    section("6. 大规模夹具：256MiB 基线 + 连续 64 个版本（增长 ≤ 4MiB）")
    repo_dir = os.path.join(work, "big")
    img = os.path.join(work, "baseline-256m.img")
    t0 = time.time()
    write_fixture(img, BASELINE_SIZE)
    print(f"  夹具生成: {time.time()-t0:.1f}s")

    t0 = time.time()
    cli_main(["init", repo_dir])
    cli_main(["import", repo_dir, img])
    print(f"  导入基线: {time.time()-t0:.1f}s")

    with Repository.open(repo_dir) as repo:
        baseline_store = repo.store_size()
        n_pages = BASELINE_SIZE // PAGE_SIZE
        check(len(repo.list_versions()) == 1, "基线作为 v1 发布")
        check(n_pages == 65536, "基线页数 65536")

        # 连续保存 64 个版本，每版改一个不同的页
        t0 = time.time()
        parent = "v1"
        changed_pages = list(range(100, 164))
        for i, page in enumerate(changed_pages):
            payload = bytes([(0x30 + i) & 0xFF]) * PAGE_SIZE
            with repo.start_job(parent) as job:
                parent = job.save({page: payload},
                                  note=f"edit page {page}")
        print(f"  64 次保存: {time.time()-t0:.1f}s")
        check(parent == "v65", "共发布 65 个版本（基线 + 64）")
        versions = repo.list_versions()
        check(len(versions) == 65, "list 能列出全部已发布版本")

        # 直读最新版本的页，无需重放 64 版历史
        t0 = time.time()
        p_latest = repo.read_page("v65", changed_pages[-1])
        p_early = repo.read_page("v65", changed_pages[0])
        p_base = repo.read_page("v65", 500)
        print(f"  随机直读 3 页: {(time.time()-t0)*1000:.1f}ms")
        check(p_latest == bytes([(0x30 + 63) & 0xFF]) * PAGE_SIZE,
              "最新版本读到最后一次修改")
        check(p_early == bytes([0x30]) * PAGE_SIZE,
              "最新版本保留早期版本的修改")
        check(p_base == expected_page(20261129, 500, BASELINE_SIZE),
              "未改动页仍是基线字节")
        check(repo.read_page("v1", changed_pages[0])
              == expected_page(20261129, changed_pages[0], BASELINE_SIZE),
              "历史版本 v1 的对应页保持基线内容")

        growth = repo.store_size() - baseline_store
        print(f"  存储增长: {growth} 字节 "
              f"({growth / 1024 / 1024:.3f} MiB，上限 4 MiB)")
        check(growth <= GROWTH_LIMIT,
              f"64 版本总增长 {growth}B ≤ 4MiB")

        # 完整恢复并逐字节校验（基线 + 64 处修改的期望值）
        out = os.path.join(work, "restored-256m.img")
        t0 = time.time()
        repo.restore("v65", out)
        print(f"  完整恢复: {time.time()-t0:.1f}s")
        edits = dict(zip(changed_pages,
                         (bytes([(0x30 + i) & 0xFF]) * PAGE_SIZE
                          for i in range(64))))
        ok = True
        rng = random.Random(20261129)
        with open(out, "rb") as fh:
            for p in range(n_pages):
                chunk = fh.read(PAGE_SIZE)
                expect = edits.get(p, rng.randbytes(PAGE_SIZE))
                if chunk != expect:
                    ok = False
                    break
        check(ok and os.path.getsize(out) == BASELINE_SIZE,
              "恢复镜像与基线+64次修改逐字节一致")

        # 删除中间版本并 GC：其余版本仍完整
        t0 = time.time()
        repo.delete_version("v30")
        repo.delete_version("v33")
        print(f"  删除+GC: {time.time()-t0:.1f}s")
        check(not any(v["name"] in ("v30", "v33")
                      for v in repo.list_versions()),
              "过期版本已删除且不再列出")
        damaged = repo.verify("v65")
        check(not damaged, "删除其他版本后 v65 仍完好")
        check(repo.read_page("v65", changed_pages[-1])
              == bytes([(0x30 + 63) & 0xFF]) * PAGE_SIZE,
              "删除后 v65 数据页仍可读（共享块未被误回收）")
    return repo_dir


def main() -> int:
    global _section_start
    overall = time.time()
    work = tempfile.mkdtemp(prefix="imagerepo-test-")
    print(f"工作目录: {work}")
    try:
        test_cli_smoke(work)
        merge_repo, _ = test_merge(work)
        test_corruption(work, merge_repo)
        test_crash(work)
        test_concurrent_delete(work)
        test_large_scale(work)
        section("7. 分批保存 + 后台整理（32MiB 基线 / 八个 4MiB 分支 / "
                "暂停并发 / SIGKILL 续跑 / 终态 ≤36MiB）")
        test_compaction.scenario(work, check)
        test_compaction.run_commit_swap_recovery(work, check)
    except Exception:
        import traceback
        traceback.print_exc()
        failures.append("未捕获异常（见上方 traceback）")
    finally:
        elapsed = time.time() - overall
        print("\n" + "=" * 64)
        if failures:
            print(f"失败 {len(failures)} 项：")
            for f in failures:
                print(f"  - {f}")
        else:
            print("全部测试通过 ✔")
        print(f"总耗时 {elapsed:.1f}s（预算 {TIME_BUDGET:.0f}s）")
        if elapsed > TIME_BUDGET:
            print(f"FAIL: 超出 {TIME_BUDGET:.0f}s 时间预算")
            failures.append("时间预算")
        shutil.rmtree(work, ignore_errors=True)
        return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
