"""复制写（COW）页树：逻辑页号 -> 数据块号。

每个树节点恰好占一个块负载（512 个大端 u64 指针 = 4096 字节）。
叶子节点的指针指向数据块（0 表示全零页/空洞），内部节点指针指向
子树节点。对 256 MiB 镜像（65536 页）而言树高为 2，因此：

  - 读取指定页：最多读 2 个树节点 + 1 个数据块，与历史版本数无关，
    既不用展开整份镜像，也不必从基线逐版重放；
  - 保存一个改了 N 页的新版本：新增 N 个数据块 + 每树层 1 个新节点，
    其余全部与父版本共享。
"""

from __future__ import annotations

import struct

from .blockstore import KIND_TREE, CorruptionError

FAN = 512                       # 每节点 512 个指针
ENTRY = 8
NODE_PAYLOAD = FAN * ENTRY     # 4096
_NODE = struct.Struct(f">{FAN}Q")
# POW[level] = 该层一个"槽位"覆盖的页数
POW = [1]
for _ in range(12):
    POW.append(POW[-1] * FAN)


def tree_depth(page_count: int) -> int:
    """页树内部层数（0 表示根即叶子）。"""
    depth = 0
    cap = FAN
    while cap < page_count:
        cap *= FAN
        depth += 1
    return depth


def build(bs, page_count: int, items) -> int:
    """自底向上批量建树。items 为 (page_idx, data_bid) 升序可迭代对象，
    data_bid=0 的项可省略。返回根块号（空树返回 0）。"""
    depth = tree_depth(page_count)

    # ---- 叶子层 ----
    nodes: list[tuple[int, int]] = []   # (起始页号, 节点块号)
    cur = [0] * FAN
    cur_base = -1
    saw_any = False
    for idx, bid in items:
        if bid == 0:
            continue
        saw_any = True
        base = (idx // FAN) * FAN
        if base != cur_base:
            if cur_base >= 0:
                nodes.append((cur_base, bs.alloc(KIND_TREE,
                                                 _NODE.pack(*cur))))
            cur = [0] * FAN
            cur_base = base
        cur[idx - base] = bid
    if cur_base >= 0:
        nodes.append((cur_base, bs.alloc(KIND_TREE, _NODE.pack(*cur))))
    if not saw_any:
        return 0

    # ---- 内部层 ----
    level_span = FAN           # 当前层一个节点覆盖的页数
    for _ in range(depth):
        parents: list[tuple[int, int]] = []
        pcur = [0] * FAN
        pbase = -1
        for base, bid in nodes:
            parent_span = FAN * level_span
            parent_base = (base // parent_span) * parent_span
            slot = (base // level_span) % FAN
            if parent_base != pbase:
                if pbase >= 0:
                    parents.append((pbase, bs.alloc(KIND_TREE,
                                                    _NODE.pack(*pcur))))
                pcur = [0] * FAN
                pbase = parent_base
            pcur[slot] = bid
        if pbase >= 0:
            parents.append((pbase, bs.alloc(KIND_TREE, _NODE.pack(*pcur))))
        nodes = parents
        level_span *= FAN

    if not nodes:
        return 0
    return nodes[0][1]


def _read_node(bs, bid: int) -> list[int]:
    _hdr, payload = bs.read_raw(bid)
    if len(payload) != NODE_PAYLOAD:
        raise CorruptionError(
            f"页树节点 {bid} 负载长度非法（{len(payload)}）",
            block_id=bid)
    return list(_NODE.unpack(payload))


def get_leaf(bs, root: int, depth: int, page_idx: int) -> int:
    """返回页 page_idx 的数据块号；0 表示全零空洞。"""
    if root == 0:
        return 0
    node = root
    for level in range(depth, 0, -1):
        entries = _read_node(bs, node)
        slot = (page_idx // POW[level]) % FAN
        child = entries[slot]
        if child == 0:
            return 0
        node = child
    entries = _read_node(bs, node)
    return entries[page_idx % FAN]


def update(bs, root: int, depth: int, changes: dict[int, int]) -> int:
    """COW 更新：changes 为 {页号: 新数据块号（0 表示置空洞）}，
    返回新根块号。沿途复制节点，未触及的子树保持共享。"""
    if not changes:
        return root

    def rec(node_bid: int, level: int, base_idx: int) -> int:
        if node_bid:
            entries = bytearray(bs.read_raw(node_bid)[1])
        else:
            entries = bytearray(NODE_PAYLOAD)
        if level == 0:
            touched = False
            for idx, bid in changes.items():
                if base_idx <= idx < base_idx + FAN:
                    struct.pack_into(">Q", entries,
                                     (idx - base_idx) * ENTRY, bid)
                    touched = touched or bid != 0
            # 全部置空洞则不再产生节点（返回 NULL，上层槽位保持 0）
            return bs.alloc(KIND_TREE, bytes(entries)) if touched else 0
        span = POW[level]
        groups: dict[int, dict[int, int]] = {}
        for idx, bid in changes.items():
            if base_idx <= idx < base_idx + FAN * span:
                slot = (idx - base_idx) // span
                groups.setdefault(slot, {})[idx] = bid
        any_child = False
        for slot, sub in groups.items():
            old_child = struct.unpack_from(">Q", entries, slot * ENTRY)[0]
            new_child = rec(old_child, level - 1,
                            base_idx + slot * span)
            struct.pack_into(">Q", entries, slot * ENTRY, new_child)
            any_child = any_child or new_child != 0
        return bs.alloc(KIND_TREE, bytes(entries)) if any_child else 0

    new_root = rec(root, depth, 0)
    return new_root


def walk(bs, root: int, depth: int):
    """流式遍历 (page_idx, data_bid)，跳过空洞。"""
    if root == 0:
        return

    def rec(bid: int, level: int, base: int):
        entries = _read_node(bs, bid)
        if level == 0:
            for slot, data_bid in enumerate(entries):
                if data_bid:
                    yield base + slot, data_bid
            return
        span = POW[level]
        for slot, child in enumerate(entries):
            if child:
                yield from rec(child, level - 1, base + slot * span)

    yield from rec(root, depth, 0)


def verify(bs, root: int, depth: int, page_count: int) -> dict[int, str]:
    """检查整棵树及其数据块的校验和。

    返回 {受损逻辑页号: 错误描述}；同一页树节点损坏会映射为它
    覆盖的整段逻辑页，其他页不受影响、仍可单独读取。
    """
    damaged: dict[int, str] = {}
    if root == 0:
        return damaged

    def rec(bid: int, level: int, base: int, cover: int) -> None:
        try:
            entries = _read_node(bs, bid)
        except CorruptionError as exc:
            for page in range(base, min(base + cover, page_count)):
                damaged[page] = str(exc)
            return
        if level == 0:
            limit = min(FAN, page_count - base)
            for slot in range(limit):
                data_bid = entries[slot]
                if not data_bid:
                    continue
                try:
                    bs.read_raw(data_bid)
                except CorruptionError as exc:
                    damaged[base + slot] = str(exc)
            return
        child_cover = cover // FAN
        for slot, child in enumerate(entries):
            if child:
                rec(child, level - 1, base + slot * child_cover,
                    child_cover)

    # 根节点覆盖范围向上取整到 FAN 的树高层数
    cover = FAN
    for _ in range(depth):
        cover *= FAN
    rec(root, depth, 0, cover)
    return damaged
