#!/usr/bin/env python3
"""端到端场景：删除八个 4MiB 分支后，后台整理搬移还空间；
一次保存分两批交页（首批回执后删输入版本，整理完成再交余页，
两批基于原输入发布成一个完整版本）；整理暂停时其他进程可直读/
保存/删除；搬移途中 SIGKILL 后重开可恢复全部已发布版本并续跑；
最终仓库文件逻辑大小合计 ≤ 36 MiB。

可独立运行：  python3 -I test_compaction.py
也被 run_tests.py 作为第 7 段调用：scenario(work, check)。
"""

from __future__ import annotations

import contextlib
import json
import multiprocessing as mp
import os
import shutil
import struct
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from imagerepo.repository import Repository  # noqa: E402
from imagerepo.compaction import Compactor  # noqa: E402
from imagerepo.cli import main as cli_main  # noqa: E402

PAGE_SIZE = 4096
BASELINE_MIB = 32
BASELINE_SIZE = BASELINE_MIB * 1024 * 1024
BRANCH_COUNT = 8
PAGES_PER_BRANCH = 1024          # 1024 * 4 KiB = 4 MiB
SIZE_LIMIT = 36 * 1024 * 1024

PAGE_Q = 500                    # “只改了一页”的版本 X 改的页
PAGE_A = 1000                   # 分批保存首批
PAGE_B = 2000                   # 分批保存余批
PAGE_T = 7000                   # 并发保存（从基线改一页）
PAGE_V = 3000                   # 暂停期间用于删除检查的临时版本

CLI_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                        "imagerepo", "cli.py")


# ---------------------------------------------------------------------
# 夹具与期望内容
# ---------------------------------------------------------------------

def base_page(page: int) -> bytes:
    """基线夹具每页是页号的确定性重复（全非零，除页 0 外）。"""
    return struct.pack(">I", page) * (PAGE_SIZE // 4)


def write_baseline_image(path: str) -> None:
    n_pages = BASELINE_SIZE // PAGE_SIZE
    with open(path, "wb") as fh:
        for p in range(n_pages):
            fh.write(base_page(p))
        fh.flush()
        os.fsync(fh.fileno())


def write_page_file(path: str, data: bytes) -> None:
    with open(path, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())


def wait_for(path: str, timeout: float = 60.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if os.path.exists(path):
            return True
        time.sleep(0.02)
    return os.path.exists(path)


def run_cli(repo_dir: str, args: list[str], timeout: float = 180.0):
    return subprocess.run(
        [sys.executable, "-I", CLI_PATH, *args],
        capture_output=True, text=True, timeout=timeout, cwd=os.path.dirname(CLI_PATH))


def repo_logical_size(repo_dir: str) -> tuple[int, list[tuple[int, str]]]:
    files: list[tuple[int, str]] = []
    total = 0
    for dp, _dn, fns in os.walk(repo_dir):
        for name in fns:
            p = os.path.join(dp, name)
            try:
                size = os.path.getsize(p)
            except OSError:
                continue
            total += size
            files.append((size, os.path.relpath(p, repo_dir)))
    return total, sorted(files, reverse=True)


# ---------------------------------------------------------------------
# 多进程 worker（模块级，fork 兼容）
# ---------------------------------------------------------------------

def worker_batch_saver(repo_dir: str, input_version: str,
                       page_a_path: str, page_b_path: str,
                       receipt_path: str, deleted_path: str,
                       gate_path: str, result_path: str) -> None:
    """保存方：首批落盘回执 -> 删除输入版本 -> 等整理完成 -> 交余页 -> 提交。"""
    repo = Repository.open(repo_dir)
    try:
        with open(page_a_path, "rb") as fh:
            page_a = fh.read()
        sess = repo.begin_batch_save(input_version)
        r1 = sess.submit({PAGE_A: page_a})
        with open(receipt_path, "w") as fh:
            json.dump({
                "sid": sess.sid,
                "batch": r1["batch"],
                "durable": r1["durable"],
                "pages": {str(k): v for k, v in r1["pages"].items()},
                "blocks": r1["blocks"],
            }, fh)
        # 收到首批落盘回执后，保存方即可删除输入版本
        repo.delete_version(input_version)
        with open(deleted_path, "w") as fh:
            fh.write(input_version)

        if not wait_for(gate_path, timeout=180):
            with open(result_path, "w") as fh:
                json.dump({"error": "等待整理完成门禁超时"}, fh)
            return

        with open(page_b_path, "rb") as fh:
            page_b = fh.read()
        r2 = sess.submit({PAGE_B: page_b})
        name = sess.commit(note="two-batch-scenario")

        self_checks = {
            "input_one_page_q":
                repo.read_page(name, PAGE_Q) == b"\x51" * PAGE_SIZE,
            "batch1_a":
                repo.read_page(name, PAGE_A) == b"\xA1" * PAGE_SIZE,
            "batch2_b":
                repo.read_page(name, PAGE_B) == b"\xA2" * PAGE_SIZE,
            "untouched_t_is_baseline":
                repo.read_page(name, PAGE_T) == base_page(PAGE_T),
            "page100_baseline":
                repo.read_page(name, 100) == base_page(100),
        }
        with open(result_path, "w") as fh:
            json.dump({"name": name, "sid": sess.sid,
                       "batch2": {"batch": r2["batch"],
                                  "durable": r2["durable"]},
                       "self_checks": self_checks}, fh)
    except Exception as exc:  # noqa: BLE001
        import traceback
        with open(result_path, "w") as fh:
            json.dump({"error": repr(exc),
                       "trace": traceback.format_exc()}, fh)
    finally:
        repo.close()


def worker_compactor_pause(repo_dir: str, ready_path: str,
                           pause_after: int) -> None:
    """后台整理：搬移 pause_after 块后进入暂停门禁，直到被 SIGKILL。"""
    repo = Repository.open(repo_dir)
    c = Compactor(repo)
    c.acquire_singleton()
    c.prepare()
    done = 0
    for bid in c.closure:
        c.copy_one(bid)
        done += 1
        if done % 32 == 0:
            c.checkpoint()
        if done >= pause_after:
            c.checkpoint(force_fsync=True)
            c.write_state("paused", reason="mid-move-pause",
                          pause_after=pause_after)
            with open(ready_path, "w") as fh:
                fh.write(f"pid={os.getpid()}\n"
                         f"moved={c.copied}\n"
                         f"total={len(c.closure)}\n")
            # 暂停期间不持有全局 LOCK；主测试进程将 SIGKILL 本进程
            while True:
                time.sleep(0.1)


# ---------------------------------------------------------------------
# 主场景（供 run_tests.py 与独立 main 复用）
# ---------------------------------------------------------------------

def scenario(work: str, check) -> None:
    repo_dir = os.path.join(work, "compact-batch")
    img = os.path.join(work, "base-32m.img")
    os.makedirs(work, exist_ok=True)

    print("  生成 32 MiB 确定性基线夹具 ...", flush=True)
    t0 = time.time()
    write_baseline_image(img)
    print(f"  夹具 {BASELINE_SIZE // (1 << 20)} MiB 生成耗时 {time.time()-t0:.1f}s")

    check(cli_main(["init", repo_dir]) == 0, "init 创建场景仓库")
    rc = cli_main(["import", repo_dir, img])
    check(rc == 0, "导入 32 MiB 基线为 v1")

    page_a_file = os.path.join(work, "page-a.bin")
    page_b_file = os.path.join(work, "page-b.bin")
    page_t_file = os.path.join(work, "page-t.bin")
    page_v_file = os.path.join(work, "page-v.bin")
    write_page_file(page_a_file, b"\xA1" * PAGE_SIZE)
    write_page_file(page_b_file, b"\xA2" * PAGE_SIZE)
    write_page_file(page_t_file, b"\xC7" * PAGE_SIZE)
    write_page_file(page_v_file, b"\xD3" * PAGE_SIZE)

    receipt_path = os.path.join(work, "cb-receipt.json")
    deleted_path = os.path.join(work, "cb-x.deleted")
    gate_path = os.path.join(work, "cb-done.gate")
    result_path = os.path.join(work, "cb-result.json")
    ready_path = os.path.join(work, "cb-compact.ready")
    for p in (receipt_path, deleted_path, gate_path, result_path, ready_path):
        with contextlib.suppress(OSError):
            os.unlink(p)

    with Repository.open(repo_dir) as repo:
        names = [v["name"] for v in repo.list_versions()]
        check(names == ["v1"], f"基线发布为唯一版本 v1（实际 {names}）")
        m1 = repo._manifest_of("v1")
        check(m1["page_count"] == BASELINE_SIZE // PAGE_SIZE == 8192,
              "基线页数 8192（32 MiB / 4 KiB）")
        check(repo.read_page("v1", 100) == base_page(100),
              "基线单页直读内容正确")
        baseline_store = repo.store_size()
        print(f"  基线 store.dat 逻辑大小 {baseline_store/1024/1024:.3f} MiB")

        # ---- 八个独立分支，每个从 v1 改写连续 1024 页（4 MiB）----
        branch_names = []
        t0 = time.time()
        for k in range(BRANCH_COUNT):
            pages = {p: bytes([0x20 + k]) * PAGE_SIZE
                     for p in range(k * PAGES_PER_BRANCH,
                                    (k + 1) * PAGES_PER_BRANCH)}
            with repo.start_job("v1") as job:
                name = job.save(pages, note=f"big-branch-{k}")
            branch_names.append(name)
        print(f"  八个 4 MiB 分支保存耗时 {time.time()-t0:.1f}s，"
              f"版本 {branch_names}")
        check(branch_names == [f"v{i}" for i in range(2, 10)],
              "八个分支发布为 v2..v9")
        big_store = repo.store_size()
        check(big_store > 60 * 1024 * 1024,
              f"八分支后 store.dat 膨胀到 {big_store/1024/1024:.1f} MiB "
              f"（删除前约 68 MiB）")

        # ---- 删除八个大分支（只摘 catalog，空间留给后台整理归还）----
        for name in branch_names:
            repo.delete_version(name, run_gc=False)
        names_after_del = [v["name"] for v in repo.list_versions()]
        check(names_after_del == ["v1"],
              "八个大分支已删除，catalog 只剩基线 v1")
        check(repo.store_size() == big_store,
              "仅删 catalog 时文件不缩小（等待整理还空间）")

        # ---- 另一个版本 X：从基线只改一页（PAGE_Q）----
        with repo.start_job("v1") as job:
            x_name = job.save({PAGE_Q: b"\x51" * PAGE_SIZE},
                              note="one-page-version-X")
        check(x_name == "v2", f"删除后版本号复用，单页版本为 {x_name}")
        check(repo.read_page(x_name, PAGE_Q) == b"\x51" * PAGE_SIZE,
              "X 的唯一修改页内容正确")

    # ---- 启动分批保存方（长生命周期进程，持有会话锁跨整理）----
    ctx = mp.get_context("fork")
    p_batch = ctx.Process(
        target=worker_batch_saver,
        args=(repo_dir, x_name, page_a_file, page_b_file,
              receipt_path, deleted_path, gate_path, result_path))
    p_batch.start()

    check(wait_for(receipt_path, 60), "保存方提交首批并写出落盘回执")
    receipt = {}
    if os.path.exists(receipt_path):
        with open(receipt_path) as fh:
            receipt = json.load(fh)
    check(receipt.get("durable") is True and receipt.get("batch") == 1
          and str(PAGE_A) in receipt.get("pages", {}),
          f"首批回执声明持久化且含页 {PAGE_A} 的数据块号: {receipt.get('pages')}")
    sid = receipt.get("sid", "")
    check(bool(sid), "回执携带分批会话 id")

    check(wait_for(deleted_path, 30), "保存方收到回执后删除了输入版本 X")
    with Repository.open(repo_dir) as repo:
        names_now = [v["name"] for v in repo.list_versions()]
        check(x_name not in names_now and names_now == ["v1"],
              f"输入版本 {x_name} 已从 catalog 删除（实际 {names_now}）")
        sessions = repo.list_batch_sessions()
        check(len(sessions) == 1 and sessions[0]["sid"] == sid
              and sessions[0]["status"] == "open"
              and len(sessions[0]["batches"]) == 1,
              "分批会话仍在磁盘上且只含首批")

    # ---- 启动后台整理，搬移 128 块后暂停 ----
    p_comp = ctx.Process(
        target=worker_compactor_pause,
        args=(repo_dir, ready_path, 128))
    p_comp.start()
    check(wait_for(ready_path, 90), "整理已开始搬移并在途中进入暂停")
    with Repository.open(repo_dir) as repo:
        st = repo.compact_status()
        check(st.get("phase") == "paused" and st.get("moved", 0) >= 128,
              f"整理状态为 paused 且已搬移 {st.get('moved')} 块: {st}")
        shadow = os.path.join(repo_dir, "compact", "shadow.dat")
        check(os.path.exists(shadow)
              and os.path.getsize(shadow) >= 129 * 4128,
              "部分搬移已生效：影子文件包含已搬块")

    # ---- 暂停期间：其他进程直读单页 / 保存 / 删除 ----
    out_page = os.path.join(work, "pause-page100.out")
    proc = run_cli(repo_dir, ["get-page", repo_dir, "v1", "100", out_page])
    page_ok = False
    if proc.returncode == 0 and os.path.exists(out_page):
        with open(out_page, "rb") as fh:
            page_ok = fh.read() == base_page(100)
    check(proc.returncode == 0 and page_ok,
          "整理暂停时其他进程可直接读取单页（CLI get-page）")

    # 并发保存：从基线改一页（独立子进程）
    proc = run_cli(repo_dir, ["save", repo_dir, "v1",
                              "--pages", f"{PAGE_T}={page_t_file}",
                              "--note", "concurrent-from-baseline"])
    c_name = None
    if proc.returncode == 0:
        for token in proc.stdout.split():
            if token.startswith("v") and token[1:].isdigit():
                c_name = token
                break
    check(proc.returncode == 0 and c_name is not None,
          f"并发保存（基线改页 {PAGE_T}）成功: rc={proc.returncode} "
          f"out={proc.stdout.strip()!r} err={proc.stderr.strip()[:200]}")

    with Repository.open(repo_dir) as repo:
        if c_name:
            check(repo.read_page(c_name, PAGE_T) == b"\xC7" * PAGE_SIZE,
                  f"并发版本 {c_name} 的修改页内容正确")
            check(repo.read_page(c_name, PAGE_Q) == base_page(PAGE_Q),
                  "并发版本基于基线，未带入已删除 X 的页 Q 修改")

    # 暂停期间再做一次“保存 + 删除版本”（全部走独立 CLI 进程）
    proc = run_cli(repo_dir, ["save", repo_dir, "v1",
                              "--pages", f"{PAGE_V}={page_v_file}",
                              "--note", "pause-delete-victim"])
    v_name = None
    if proc.returncode == 0:
        for token in proc.stdout.split():
            if token.startswith("v") and token[1:].isdigit():
                v_name = token
                break
    check(proc.returncode == 0 and v_name is not None,
          f"暂停期间可保存临时版本 {v_name}")
    if v_name:
        proc = run_cli(repo_dir, ["delete", repo_dir, v_name])
        check(proc.returncode == 0,
              f"暂停期间其他进程可删除版本 {v_name}")
        with Repository.open(repo_dir) as repo:
            names = [v["name"] for v in repo.list_versions()]
            check(v_name not in names and c_name in names and "v1" in names,
                  f"删除生效，已发布版本仍可列（{names}）")

    # ---- 部分搬移生效后强制终止整理 ----
    p_comp.kill()          # SIGKILL
    p_comp.join(timeout=20)
    check(p_comp.exitcode is not None and p_comp.exitcode < 0,
          f"整理进程被 SIGKILL 终止（exitcode={p_comp.exitcode}）")

    # ---- 重开：所有已发布且未删除的版本都在，且能读 ----
    proc = run_cli(repo_dir, ["list", repo_dir])
    check(proc.returncode == 0 and c_name in proc.stdout and "v1" in proc.stdout,
          f"强杀后 CLI 重开仍列出全部已发布版本（{proc.stdout.strip()!r}）")

    with Repository.open(repo_dir) as repo:
        names = {v["name"] for v in repo.list_versions()}
        check(names == {"v1", c_name},
              f"重开只见完整发布且未删除的版本（实际 {sorted(names)}；"
              f"期望 v1 与并发版本 {c_name}）")
        check(repo.read_page("v1", 100) == base_page(100)
              and repo.read_page("v1", 8191) == base_page(8191),
              "重开后基线首尾页仍可直读")
        check(repo.read_page(c_name, PAGE_T) == b"\xC7" * PAGE_SIZE,
              "强杀前并发保存的版本重开后内容完整")
        sessions = repo.list_batch_sessions()
        check(len(sessions) == 1 and sessions[0]["sid"] == sid
              and sessions[0]["status"] == "open"
              and len(sessions[0]["batches"]) == 1,
              "分批会话在强杀整理后完整保留，首批数据仍登记在册")
        st = repo.compact_status()
        check(st.get("phase") == "paused" and st.get("moved", 0) >= 128,
              "整理进度（部分搬移）持久化，可续跑")
        pre_resume_size = repo.store_size()
        check(pre_resume_size > 55 * 1024 * 1024,
              f"切换尚未发生，旧 store 仍含八分支垃圾 "
              f"({pre_resume_size/1024/1024:.1f} MiB)")

    # ---- 重开后继续整理（全新 CLI 进程，自动断点续跑并提交切换）----
    t0 = time.time()
    proc = run_cli(repo_dir, ["compact", repo_dir], timeout=180)
    print(f"  断点续跑整理耗时 {time.time()-t0:.1f}s: "
          f"rc={proc.returncode} {proc.stdout.strip()!r} "
          f"{proc.stderr.strip()[:300]}")
    check(proc.returncode == 0, "续跑整理成功完成（含原子切换与空间归还）")

    with Repository.open(repo_dir) as repo:
        st = repo.compact_status()
        check(st.get("phase") == "done", f"整理状态 done（实际 {st}）")
        new_size = repo.store_size()
        check(new_size < 36 * 1024 * 1024,
              f"整理后 store.dat 收缩到 {new_size/1024/1024:.3f} MiB < 36 MiB")
        check(repo.read_page("v1", 100) == base_page(100)
              and repo.read_page(c_name, PAGE_T) == b"\xC7" * PAGE_SIZE,
              "切换后基线与并发版本页面仍正确")

    # 中间文件必须清理干净，旧 store 已删除
    leftover = []
    for dp, _dn, fns in os.walk(repo_dir):
        for name in fns:
            rel = os.path.relpath(os.path.join(dp, name), repo_dir)
            if name.startswith("store.dat.old.") or \
               name.startswith("catalog.compact.") or \
               rel in (os.path.join("compact", "shadow.dat"),
                       os.path.join("compact", "moves.log"),
                       os.path.join("compact", "commit.json")):
                leftover.append(rel)
    check(not leftover, f"无切换/影子/日志残留文件（{leftover[:5]}）")

    # ---- 整理完成后才放行保存方交余页并提交 ----
    with open(gate_path, "w") as fh:
        fh.write("compact-done\n")
    p_batch.join(timeout=120)
    check(p_batch.exitcode == 0,
          f"分批保存进程正常退出（exitcode={p_batch.exitcode}）")
    result = {}
    if os.path.exists(result_path):
        with open(result_path) as fh:
            result = json.load(fh)
    check("error" not in result and "trace" not in result,
          f"分批保存提交成功: {result.get('name')} / {result.get('error')}")
    b_name = result.get("name")
    checks_self = result.get("self_checks", {})
    check(all(checks_self.values()) if checks_self else False,
          f"保存方进程内自检全部通过（{checks_self}）")

    with Repository.open(repo_dir) as repo:
        names = {v["name"] for v in repo.list_versions()}
        check({"v1", c_name, b_name} <= names,
              f"最终版本集合包含基线/并发/分批三版本（{sorted(names)}）")
        if b_name:
            check(repo.read_page(b_name, PAGE_Q) == b"\x51" * PAGE_SIZE,
                  "分批完整版本保留原输入 X 的一页修改（基于原输入发布）")
            check(repo.read_page(b_name, PAGE_A) == b"\xA1" * PAGE_SIZE,
                  "分批完整版本含首批页 A（首批数据经整理映射后仍正确）")
            check(repo.read_page(b_name, PAGE_B) == b"\xA2" * PAGE_SIZE,
                  "分批完整版本含余页 B")
            check(repo.read_page(b_name, PAGE_T) == base_page(PAGE_T),
                  "分批版本未混入并发分支的页 T（两批只基于原输入）")
            damaged = repo.verify(b_name)
            check(not damaged, f"分批完整版本校验无受损页（{sorted(damaged)}）")
        check(repo.read_page(c_name, PAGE_T) == b"\xC7" * PAGE_SIZE,
              "并发保存版本在整理与分批提交后依旧完好")
        # 收尾 GC：模拟所有进程退出后的常规回收
        gc_result = repo.gc()
        print(f"  收尾 GC 回收块 {gc_result['reclaimed_blocks']}")

    # 所有进程已退出：统计仓库文件逻辑大小合计
    time.sleep(0.2)
    total, top = repo_logical_size(repo_dir)
    print("  仓库文件逻辑大小 Top:")
    for size, rel in top[:8]:
        print(f"    {size/1024/1024:8.3f} MiB  {rel}")
    print(f"  仓库文件逻辑大小合计: {total} B = {total/1024/1024:.3f} MiB "
          f"（上限 {SIZE_LIMIT/1024/1024:.0f} MiB）")
    check(total <= SIZE_LIMIT,
          f"整理完成且所有进程退出后仓库逻辑大小合计 "
          f"{total/1024/1024:.3f} MiB ≤ 36 MiB")

    # 最终重开一次，确认稳定可用
    proc = run_cli(repo_dir, ["verify", repo_dir, b_name]) if b_name else None
    check(proc is None or proc.returncode == 0,
          f"最终 CLI verify 分批版本退出码 0（rc="
          f"{proc.returncode if proc else '-'} "
          f"{proc.stderr.strip()[:200] if proc else ''}）")


# ---------------------------------------------------------------------
# 额外：提交切换状态机在 rename 窗口崩溃后的自动恢复
# ---------------------------------------------------------------------

def run_commit_swap_recovery(work: str, check) -> None:
    repo_dir = os.path.join(work, "commit-recovery")
    img = os.path.join(work, "rec-1m.img")
    # 1 MiB 夹具（256 页），用同一页模式生成
    with open(img, "wb") as fh:
        for p in range(256):
            fh.write(base_page(p))
        fh.flush()
        os.fsync(fh.fileno())
    check(cli_main(["init", repo_dir]) == 0, "[commit-recovery] init")
    check(cli_main(["import", repo_dir, img]) == 0, "[commit-recovery] import")

    c = None
    with Repository.open(repo_dir) as repo:
        with repo.start_job("v1") as job:
            v2 = job.save({3: b"\x7E" * PAGE_SIZE}, note="rec-a")
        with repo.start_job("v1") as job:
            v3 = job.save({4: b"\x7F" * PAGE_SIZE}, note="rec-b")
        repo.delete_version(v3, run_gc=False)
        size_before = repo.store_size()

        c = Compactor(repo)
        c.acquire_singleton()
        c.prepare()
        c.copy_all(checkpoint_every=64)

        # 手工构造"提交已开始、旧 store 已改名、新 store 尚未就位"的崩溃点
        marker_uuid = "recovertest"
        bak_name = f"store.dat.old.{os.getpid()}.{marker_uuid}"
        catalog_new_name = f"catalog.compact.{os.getpid()}.{marker_uuid}"
        catalog_new = os.path.join(repo_dir, catalog_new_name)
        catalog = repo._read_catalog()
        with open(catalog_new, "wb") as fh:
            fh.write(json.dumps(
                {"versions": {n: c.remap[b] for n, b in catalog.items()}},
                sort_keys=True).encode())
            fh.flush()
            os.fsync(fh.fileno())
        cdir = os.path.join(repo_dir, "compact")
        marker = {"gen": c.gen, "uuid": marker_uuid, "stage": "ready",
                  "old_bak": bak_name, "catalog_new": catalog_new_name,
                  "shadow": "shadow.dat"}
        with open(os.path.join(cdir, "commit.json"), "w") as fh:
            json.dump(marker, fh)
        c.checkpoint(force_fsync=True)
        if c._shadow_fd is not None:
            os.close(c._shadow_fd)
            c._shadow_fd = None
        if c._journal_fh is not None:
            c._journal_fh.close()
            c._journal_fh = None
        repo.bs.close()
        os.rename(os.path.join(repo_dir, "store.dat"),
                  os.path.join(repo_dir, bak_name))
        marker["stage"] = "old_renamed"
        with open(os.path.join(cdir, "commit.json"), "w") as fh:
            json.dump(marker, fh)

    # 模拟崩溃后重开：Repository.__init__ 必须自动走完切换
    with Repository.open(repo_dir) as repo2:
        names = [v["name"] for v in repo2.list_versions()]
        check(names == ["v1", v2],
              f"[commit-recovery] 恢复后版本集合 {names}")
        check(repo2.read_page(v2, 3) == b"\x7E" * PAGE_SIZE,
              "[commit-recovery] 恢复后 v2 修改页正确")
        check(repo2.read_page("v1", 3) == base_page(3),
              "[commit-recovery] 恢复后 v1 基线页正确")
        check(repo2.read_page("v1", 100) == base_page(100),
              "[commit-recovery] 恢复后其他基线页正确")
        check(repo2.store_size() < size_before,
              f"[commit-recovery] 恢复后文件收缩 "
              f"{repo2.store_size()} < {size_before}")
        gr = repo2.gc()
        check(gr["reclaimed_blocks"] >= 0, "[commit-recovery] 恢复后 GC 可用")
        st = repo2.compact_status()
        check(st.get("phase") == "done", "[commit-recovery] 提交状态机走到 done")

    check(not os.path.exists(os.path.join(repo_dir, bak_name)),
          "[commit-recovery] 旧 store 备份已清理")
    check(not os.path.exists(os.path.join(repo_dir, "compact", "commit.json")),
          "[commit-recovery] 提交标记已清理")
    if c is not None:
        with contextlib.suppress(OSError):
            if c._plan_fh is not None:
                c._plan_fh.close()
            if c._plan_path:
                os.unlink(c._plan_path)
        c.release_singleton()

    total, _ = repo_logical_size(repo_dir)
    check(total < SIZE_LIMIT, "[commit-recovery] 小仓大小正常")


# ---------------------------------------------------------------------
# 独立入口
# ---------------------------------------------------------------------

def main() -> int:
    failures: list[str] = []
    work = tempfile.mkdtemp(prefix="imagerepo-compact-")
    print(f"工作目录: {work}")

    def check(cond: bool, label: str) -> None:
        print(f"  [{'PASS' if cond else 'FAIL'}] {label}")
        if not cond:
            failures.append(label)

    overall = time.time()
    try:
        print("\n== 分批保存 + 后台整理 + 崩溃续跑场景（32MiB / 8×4MiB） ==")
        scenario(work, check)
        print("\n== 提交切换崩溃恢复（状态机） ==")
        run_commit_swap_recovery(work, check)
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
            print("整理/分批场景全部通过 ✔")
        print(f"总耗时 {elapsed:.1f}s")
        shutil.rmtree(work, ignore_errors=True)
        return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
