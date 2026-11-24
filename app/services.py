"""业务服务层。

关键不变量
==========
1. 票号永不逐张展开：号段只存首尾；重叠判定走带索引的区间 SQL（按批索引定位，
   不把该批历史退单读进内存逐条遍历）；号段金额走 ``allocation`` 的 O(1) 公式。
2. 号段状态与账目明细在同一 ``BEGIN IMMEDIATE`` 事务内提交，任何一步失败整体
   回滚，原账保留。
3. 重送幂等：同批号 + 同退单号 + 同号段直接回放原单，不产生新账目行。
4. 撤销按建单时固化的原金额冲回，释放原号段（status -> revoked）。
"""

from __future__ import annotations

import json
import sqlite3

from fastapi import HTTPException, status

from . import allocation
from .database import get_conn, write_tx
from .schemas import (
    BatchCreate,
    BatchLedgerOut,
    BatchOut,
    BatchRefundsOut,
    LedgerEntryOut,
    RefundCreate,
    RefundOut,
    ReversalCreate,
    ReversalOut,
    SegmentOut,
    TransferCreate,
)


# ---------------------------------------------------------------- 批登记

def register_batch(payload: BatchCreate) -> BatchOut:
    if payload.first_ticket > payload.last_ticket:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            "first_ticket 不能大于 last_ticket",
        )
    count = allocation.ticket_count(payload.first_ticket, payload.last_ticket)
    base, extra = allocation.split_amount(payload.amount_received, count)

    with get_conn() as conn:
        try:
            with write_tx(conn):
                conn.execute(
                    """INSERT INTO batches
                       (batch_no, first_ticket, last_ticket, ticket_count,
                        amount_received, base_share, extra_shares)
                       VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (
                        payload.batch_no,
                        payload.first_ticket,
                        payload.last_ticket,
                        count,
                        payload.amount_received,
                        base,
                        extra,
                    ),
                )
                _append_ledger(
                    conn,
                    batch_no=payload.batch_no,
                    entry_type="batch_posting",
                    ref_no=payload.batch_no,
                    signed_amount=payload.amount_received,
                    detail={
                        "first_ticket": payload.first_ticket,
                        "last_ticket": payload.last_ticket,
                        "ticket_count": count,
                        "base_share": base,
                        "extra_shares": extra,
                    },
                )
        except sqlite3.IntegrityError as exc:
            raise HTTPException(
                status.HTTP_409_CONFLICT, f"批号已存在: {payload.batch_no}"
            ) from exc
        row = conn.execute(
            "SELECT * FROM batches WHERE batch_no = ?", (payload.batch_no,)
        ).fetchone()
    return _batch_out(row)


# ---------------------------------------------------------------- 退票

def create_refund(payload: RefundCreate) -> RefundOut:
    raw = [(s.first_ticket, s.last_ticket) for s in payload.segments]
    normalized = sorted(raw)

    # 纯输入校验（不触库）：首尾顺序、单内号段重叠
    prev_last: int | None = None
    for first_no, last_no in normalized:
        if first_no > last_no:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                f"号段首号大于尾号: [{first_no}, {last_no}]，整单退回",
            )
        if prev_last is not None and first_no <= prev_last:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                f"号段在单内重叠: [{first_no}, {last_no}]，整单退回",
            )
        prev_last = last_no

    with get_conn() as conn:
        # 查批次、幂等判定、重叠校验、号段写入、记账全部在同一立即型
        # 写事务内完成：并发写者在 BEGIN IMMEDIATE 处串行，杜绝
        # “先查后写”的检查时序窗口（TOCTOU）。
        with write_tx(conn):
            batch = _get_batch(conn, payload.batch_no)

            # 1) 批内越界校验
            for first_no, last_no in normalized:
                if (
                    first_no < batch["first_ticket"]
                    or last_no > batch["last_ticket"]
                ):
                    raise HTTPException(
                        status.HTTP_400_BAD_REQUEST,
                        f"号段 [{first_no}, {last_no}] 越出批范围 "
                        f"[{batch['first_ticket']}, {batch['last_ticket']}]，整单退回",
                    )

            # 2) 幂等 / 退单号冲突
            existing = conn.execute(
                "SELECT * FROM refund_orders WHERE batch_no = ? AND refund_no = ?",
                (payload.batch_no, payload.refund_no),
            ).fetchone()
            if existing is not None:
                existing_segs = _order_segments(conn, existing["id"])
                if existing["status"] == "revoked":
                    raise HTTPException(
                        status.HTTP_409_CONFLICT,
                        f"退单号 {payload.refund_no} 已用于已撤销退单，请更换退单号",
                    )
                if [
                    (s["first_ticket"], s["last_ticket"]) for s in existing_segs
                ] != normalized:
                    raise HTTPException(
                        status.HTTP_409_CONFLICT,
                        f"退单号 {payload.refund_no} 已存在且号段不同",
                    )
                # 完全重送：回放原单，不重复记账（含原代理拆分分录）
                out = _refund_out(conn, existing, idempotent=True)
                out.agent_splits = _agent_splits_for_refund_no(
                    conn, payload.batch_no, payload.refund_no
                )
                return out

            # 3) 与未撤销退单的重叠：索引区间查询，不遍历历史退单
            for first_no, last_no in normalized:
                overlap = _find_active_overlap(
                    conn, payload.batch_no, first_no, last_no
                )
                if overlap is not None:
                    raise HTTPException(
                        status.HTTP_409_CONFLICT,
                        f"号段 [{first_no}, {last_no}] 与未撤销退单 "
                        f"{overlap['refund_no']} 的号段 "
                        f"[{overlap['first_ticket']}, {overlap['last_ticket']}] 重叠，整单退回",
                    )

            # 4) 金额按固定分摊规则逐号段闭式计算（与拆单/顺序无关）
            segment_amounts = [
                allocation.segment_sum(
                    first_no,
                    last_no,
                    batch["first_ticket"],
                    batch["base_share"],
                    batch["extra_shares"],
                )
                for first_no, last_no in normalized
            ]
            total_amount = sum(segment_amounts)

            # 5) 号段状态与账目明细同事务原子生效
            cur = conn.execute(
                """INSERT INTO refund_orders (batch_no, refund_no, status, amount)
                   VALUES (?, ?, 'active', ?)""",
                (payload.batch_no, payload.refund_no, total_amount),
            )
            order_id = cur.lastrowid
            conn.executemany(
                """INSERT INTO refund_segments
                   (batch_no, order_id, first_ticket, last_ticket)
                   VALUES (?, ?, ?, ?)""",
                [
                    (payload.batch_no, order_id, first_no, last_no)
                    for first_no, last_no in normalized
                ],
            )
            ledger_id = _append_ledger(
                conn,
                batch_no=payload.batch_no,
                entry_type="refund",
                ref_no=payload.refund_no,
                signed_amount=-total_amount,
                detail={
                    "segments": [list(pair) for pair in normalized],
                    "segment_amounts": segment_amounts,
                    "amount": total_amount,
                },
            )
            # 已启用分账：退票按“退票入账时”的当前归属拆分代理分录。
            # 拆分合计与该笔批次账目金额严格相等（同一分摊公式 + 归属分区）。
            if _split_enabled(conn, payload.batch_no):
                _book_refund_agent_splits(
                    conn,
                    batch=batch,
                    refund_no=payload.refund_no,
                    segments=normalized,
                    ledger_entry_id=ledger_id,
                )
            order = conn.execute(
                "SELECT * FROM refund_orders WHERE id = ?", (order_id,)
            ).fetchone()
        out = _refund_out(conn, order, idempotent=False)
        out.agent_splits = _agent_splits_for_refund_no(
            conn, payload.batch_no, payload.refund_no
        )
        return out


# ---------------------------------------------------------------- 撤销

def reverse_refund(payload: ReversalCreate) -> ReversalOut:
    with get_conn() as conn:
        # 状态判定与状态翻转、冲回记账在同一写事务内，并发撤销在
        # BEGIN IMMEDIATE 处串行，第二个撤销只能看到 revoked 并走幂等回放。
        with write_tx(conn):
            order = conn.execute(
                "SELECT * FROM refund_orders WHERE batch_no = ? AND refund_no = ?",
                (payload.batch_no, payload.refund_no),
            ).fetchone()
            if order is None:
                raise HTTPException(
                    status.HTTP_404_NOT_FOUND,
                    f"退单不存在: {payload.batch_no}/{payload.refund_no}",
                )

            if order["status"] == "revoked":
                # 撤销重送：回放结果，不再写账（含首次撤销时的代理拆分）
                replay = ReversalOut(
                    batch_no=payload.batch_no,
                    refund_no=payload.refund_no,
                    status="revoked",
                    released_amount=order["amount"],
                    idempotent=True,
                    revoked_at=order["revoked_at"],
                )
                replay.agent_splits = _agent_splits_for_refund_no(
                    conn, payload.batch_no, payload.refund_no, entry_type="reversal"
                )
                return replay

            segs = _order_segments(conn, order["id"])
            seg_pairs = [(s["first_ticket"], s["last_ticket"]) for s in segs]
            conn.execute(
                """UPDATE refund_orders
                   SET status = 'revoked',
                       revoked_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')
                   WHERE id = ?""",
                (order["id"],),
            )
            # 原退票账目 ID（代理分录与响应追溯用）
            refund_ledger = conn.execute(
                """SELECT id FROM ledger_entries
                   WHERE batch_no = ? AND entry_type = 'refund' AND ref_no = ?
                   ORDER BY id LIMIT 1""",
                (payload.batch_no, payload.refund_no),
            ).fetchone()
            refund_ledger_id = refund_ledger["id"] if refund_ledger else None
            # 按原金额冲回；原号段随状态释放（重叠查询只认 active）
            reversal_ledger_id = _append_ledger(
                conn,
                batch_no=payload.batch_no,
                entry_type="reversal",
                ref_no=payload.refund_no,
                signed_amount=order["amount"],
                detail={
                    "released_amount": order["amount"],
                    "segments": [[a, b] for a, b in seg_pairs],
                    "original_refund_ledger_entry_id": refund_ledger_id,
                },
            )
            # 已启用分账：撤销按“撤销入账时”的当前归属拆分冲回。
            # 注意不回改原退票代理分录——已入账分录保留原归属与金额。
            if _split_enabled(conn, payload.batch_no):
                batch = _get_batch(conn, payload.batch_no)
                _book_reversal_agent_splits(
                    conn,
                    batch=batch,
                    refund_no=payload.refund_no,
                    segments=seg_pairs,
                    reversal_ledger_entry_id=reversal_ledger_id,
                    original_refund_ledger_entry_id=refund_ledger_id,
                )
            refreshed = conn.execute(
                "SELECT * FROM refund_orders WHERE id = ?", (order["id"],)
            ).fetchone()
        result = ReversalOut(
            batch_no=payload.batch_no,
            refund_no=payload.refund_no,
            status="revoked",
            released_amount=refreshed["amount"],
            idempotent=False,
            revoked_at=refreshed["revoked_at"],
        )
        result.agent_splits = _agent_splits_for_refund_no(
            conn, payload.batch_no, payload.refund_no, entry_type="reversal"
        )
        return result


# ---------------------------------------------------------------- 查询

def get_batch(batch_no: str) -> BatchOut:
    with get_conn() as conn:
        row = _get_batch(conn, batch_no)
        enabled = _split_enabled(conn, batch_no)
        out = _batch_out(row, split_enabled=enabled)
    # 批次详情内嵌代理分账视图（未启用时为 enabled=false 的示意载荷）。
    out.agent_ledger = agent_ledger(batch_no)
    return out


def list_batches() -> list[BatchOut]:
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM batches ORDER BY rowid"
        ).fetchall()
        enabled_rows = conn.execute(
            "SELECT batch_no FROM split_batches"
        ).fetchall()
        enabled_set = {r["batch_no"] for r in enabled_rows}
    return [
        _batch_out(r, split_enabled=r["batch_no"] in enabled_set) for r in rows
    ]


def list_refunds(batch_no: str) -> BatchRefundsOut:
    with get_conn() as conn:
        _get_batch(conn, batch_no)
        orders = conn.execute(
            "SELECT * FROM refund_orders WHERE batch_no = ? ORDER BY id",
            (batch_no,),
        ).fetchall()
        refunds = [_refund_out(conn, o, idempotent=False) for o in orders]
    return BatchRefundsOut(batch_no=batch_no, refunds=refunds)


def batch_ledger(batch_no: str) -> BatchLedgerOut:
    with get_conn() as conn:
        batch = _get_batch(conn, batch_no)
        rows = conn.execute(
            "SELECT * FROM ledger_entries WHERE batch_no = ? ORDER BY id",
            (batch_no,),
        ).fetchall()
        entries = [
            LedgerEntryOut(
                id=r["id"],
                entry_type=r["entry_type"],
                ref_no=r["ref_no"],
                signed_amount=r["signed_amount"],
                balance_after=r["balance_after"],
                detail=json.loads(r["detail_json"]),
                created_at=r["created_at"],
            )
            for r in rows
        ]
    total_refund = -sum(
        e.signed_amount for e in entries if e.entry_type == "refund"
    )
    total_reversal = sum(
        e.signed_amount for e in entries if e.entry_type == "reversal"
    )
    with get_conn() as conn:
        transfers = _list_transfer_dicts(conn, batch_no)
        split_enabled = _split_enabled(conn, batch_no)
    agent_ledger_payload = agent_ledger(batch_no)
    return BatchLedgerOut(
        batch_no=batch_no,
        posted_amount=batch["amount_received"],
        total_refund=total_refund,
        total_reversal=total_reversal,
        balance=batch["amount_received"] - total_refund + total_reversal,
        entries=entries,
        transfers=transfers,
        split_enabled=split_enabled,
        agent_ledger=agent_ledger_payload,
        split_ledger=agent_ledger_payload,
    )


# ---------------------------------------------------------------- 内部工具

def _get_batch(conn: sqlite3.Connection, batch_no: str) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM batches WHERE batch_no = ?", (batch_no,)
    ).fetchone()
    if row is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND, f"批号不存在: {batch_no}"
        )
    return row


def _order_segments(conn: sqlite3.Connection, order_id: int) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT first_ticket, last_ticket FROM refund_segments "
        "WHERE order_id = ? ORDER BY first_ticket",
        (order_id,),
    ).fetchall()


def _find_active_overlap(
    conn: sqlite3.Connection, batch_no: str, first_no: int, last_no: int
) -> sqlite3.Row | None:
    """区间重叠的索引查询。

    两闭区间 [a,b] 与 [c,d] 重叠当且仅当 ``a <= d AND c <= b``。
    走 (batch_no, first_ticket, last_ticket) 复合索引按批定位候选，
    不读取/遍历该批全部历史退单。JOIN 仅保留未撤销（active）退单的号段。
    """
    return conn.execute(
        """
        SELECT ro.refund_no, rs.first_ticket, rs.last_ticket
        FROM refund_segments AS rs
        JOIN refund_orders AS ro ON ro.id = rs.order_id
        WHERE rs.batch_no = ?
          AND ro.status = 'active'
          AND rs.first_ticket <= ?
          AND rs.last_ticket  >= ?
        LIMIT 1
        """,
        (batch_no, last_no, first_no),
    ).fetchone()


def _append_ledger(
    conn: sqlite3.Connection,
    *,
    batch_no: str,
    entry_type: str,
    ref_no: str,
    signed_amount: int,
    detail: dict,
) -> int:
    row = conn.execute(
        "SELECT balance_after FROM ledger_entries WHERE batch_no = ? "
        "ORDER BY id DESC LIMIT 1",
        (batch_no,),
    ).fetchone()
    prev_balance = row["balance_after"] if row is not None else 0
    cur = conn.execute(
        """INSERT INTO ledger_entries
           (batch_no, entry_type, ref_no, signed_amount, balance_after, detail_json)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (
            batch_no,
            entry_type,
            ref_no,
            signed_amount,
            prev_balance + signed_amount,
            json.dumps(detail, ensure_ascii=False, separators=(",", ":")),
        ),
    )
    return int(cur.lastrowid)


def _batch_out(row: sqlite3.Row, *, split_enabled: bool = False) -> BatchOut:
    return BatchOut(
        batch_no=row["batch_no"],
        first_ticket=row["first_ticket"],
        last_ticket=row["last_ticket"],
        ticket_count=row["ticket_count"],
        amount_received=row["amount_received"],
        base_share=row["base_share"],
        extra_shares=row["extra_shares"],
        created_at=row["created_at"],
        split_enabled=split_enabled,
        agent_split_enabled=split_enabled,
    )


def _refund_out(
    conn: sqlite3.Connection, order: sqlite3.Row, *, idempotent: bool
) -> RefundOut:
    batch = _get_batch(conn, order["batch_no"])
    seg_rows = _order_segments(conn, order["id"])
    segments = [
        SegmentOut(
            first_ticket=r["first_ticket"],
            last_ticket=r["last_ticket"],
            amount=allocation.segment_sum(
                r["first_ticket"],
                r["last_ticket"],
                batch["first_ticket"],
                batch["base_share"],
                batch["extra_shares"],
            ),
        )
        for r in seg_rows
    ]
    return RefundOut(
        batch_no=order["batch_no"],
        refund_no=order["refund_no"],
        status=order["status"],
        amount=order["amount"],
        segments=segments,
        idempotent=idempotent,
        created_at=order["created_at"],
        revoked_at=order["revoked_at"],
    )


# ====================================================================
# 代理净票款分账 / 转交
# ====================================================================

# 未归属代理在 JSON 里的备选哨兵值（数据库内一律 NULL）。
UNASSIGNED_SENTINELS = {
    "",
    "unassigned",
    "UNASSIGNED",
    "__unassigned__",
    "none",
    "null",
    "未归属",
}


def _split_enabled(conn: sqlite3.Connection, batch_no: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM split_batches WHERE batch_no = ?", (batch_no,)
        ).fetchone()
        is not None
    )


def _current_batch_balance(conn: sqlite3.Connection, batch_no: str) -> int:
    row = conn.execute(
        "SELECT balance_after FROM ledger_entries WHERE batch_no = ? "
        "ORDER BY id DESC LIMIT 1",
        (batch_no,),
    ).fetchone()
    return int(row["balance_after"]) if row is not None else 0


def _append_agent_entry(
    conn: sqlite3.Connection,
    *,
    batch_no: str,
    agent: str | None,
    entry_type: str,
    signed_amount: int,
    detail: dict,
    ref_no: str | None = None,
    transfer_id: int | None = None,
    ledger_entry_id: int | None = None,
) -> int:
    """写一条代理分录，并维护该代理自己的逐笔余额链。"""
    if agent is None:
        prev = conn.execute(
            "SELECT balance_after FROM agent_entries "
            "WHERE batch_no = ? AND agent IS NULL ORDER BY id DESC LIMIT 1",
            (batch_no,),
        ).fetchone()
    else:
        prev = conn.execute(
            "SELECT balance_after FROM agent_entries "
            "WHERE batch_no = ? AND agent = ? ORDER BY id DESC LIMIT 1",
            (batch_no, agent),
        ).fetchone()
    prev_balance = int(prev["balance_after"]) if prev is not None else 0
    cur = conn.execute(
        """INSERT INTO agent_entries
           (batch_no, agent, entry_type, ref_no, transfer_id, ledger_entry_id,
            signed_amount, balance_after, detail_json)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            batch_no,
            agent,
            entry_type,
            ref_no,
            transfer_id,
            ledger_entry_id,
            signed_amount,
            prev_balance + signed_amount,
            json.dumps(detail, ensure_ascii=False, separators=(",", ":")),
        ),
    )
    return int(cur.lastrowid)


def _ensure_split_started(conn: sqlite3.Connection, batch: sqlite3.Row) -> int:
    """首笔转交（或显式启用）时冻结未归属期初并初始化整批归属分区。

    必须已处于 ``BEGIN IMMEDIATE`` 写事务内。幂等：已启用则只返回期初余额。
    首笔转交之前的所有批账目历史被期初数吸收——不重放历史流水。
    """
    batch_no = batch["batch_no"]
    existing = conn.execute(
        "SELECT opening_balance FROM split_batches WHERE batch_no = ?",
        (batch_no,),
    ).fetchone()
    if existing is not None:
        return int(existing["opening_balance"])

    opening = _current_batch_balance(conn, batch_no)
    # first_transfer_no 列 NOT NULL：显式启用时用占位标记，首笔转交后回填。
    conn.execute(
        "INSERT INTO split_batches (batch_no, opening_balance, first_transfer_no) "
        "VALUES (?, ?, ?)",
        (batch_no, opening, ""),
    )
    conn.execute(
        """INSERT INTO ownership_segments (batch_no, agent, first_ticket, last_ticket)
           VALUES (?, NULL, ?, ?)""",
        (batch_no, batch["first_ticket"], batch["last_ticket"]),
    )
    _append_agent_entry(
        conn,
        batch_no=batch_no,
        agent=None,
        entry_type="opening",
        signed_amount=opening,
        detail={
            "opening_balance": opening,
            "reason": "pre_first_transfer_balance",
            "first_ticket": batch["first_ticket"],
            "last_ticket": batch["last_ticket"],
        },
    )
    return opening


def _ownership_overlaps(
    conn: sqlite3.Connection, batch_no: str, lo: int, hi: int
) -> list[sqlite3.Row]:
    """当前归属分区中与 [lo, hi] 相交的号段（索引区间查询，按首号排序）。"""
    return conn.execute(
        """SELECT id, agent, first_ticket, last_ticket
           FROM ownership_segments
           WHERE batch_no = ? AND first_ticket <= ? AND last_ticket >= ?
           ORDER BY first_ticket, id""",
        (batch_no, hi, lo),
    ).fetchall()


def _occupied_refund_amount(
    conn: sqlite3.Connection, batch: sqlite3.Row, lo: int, hi: int
) -> int:
    """[lo, hi] 内当前被 *有效*（active，未撤销）退单占用的原分摊金额。

    有效退单号段两两不重叠，故各相交区间金额可直接相加；全程号段公式。
    """
    if lo > hi:
        return 0
    rows = conn.execute(
        """
        SELECT rs.first_ticket AS rf, rs.last_ticket AS rl
        FROM refund_segments AS rs
        JOIN refund_orders AS ro ON ro.id = rs.order_id
        WHERE rs.batch_no = ?
          AND ro.status = 'active'
          AND rs.first_ticket <= ?
          AND rs.last_ticket  >= ?
        """,
        (batch["batch_no"], hi, lo),
    ).fetchall()
    total = 0
    for r in rows:
        a = max(lo, r["rf"])
        b = min(hi, r["rl"])
        total += allocation.segment_sum(
            a,
            b,
            batch["first_ticket"],
            batch["base_share"],
            batch["extra_shares"],
        )
    return total


def _book_refund_agent_splits(
    conn: sqlite3.Connection,
    *,
    batch: sqlite3.Row,
    refund_no: str,
    segments: list[tuple[int, int]],
    ledger_entry_id: int,
) -> None:
    """退票按退票入账时的当前归属拆分，金额合计等于退票账目金额。"""
    batch_no = batch["batch_no"]
    for seg_first, seg_last in segments:
        for o in _ownership_overlaps(conn, batch_no, seg_first, seg_last):
            lo = max(o["first_ticket"], seg_first)
            hi = min(o["last_ticket"], seg_last)
            amount = allocation.segment_sum(
                lo, hi, batch["first_ticket"],
                batch["base_share"], batch["extra_shares"],
            )
            _append_agent_entry(
                conn,
                batch_no=batch_no,
                agent=o["agent"],
                entry_type="refund",
                signed_amount=-amount,
                ref_no=refund_no,
                ledger_entry_id=ledger_entry_id,
                detail={
                    "refund_no": refund_no,
                    "refund_segment": [seg_first, seg_last],
                    "first_ticket": lo,
                    "last_ticket": hi,
                    "amount": amount,
                    "signed_amount": -amount,
                    "ledger_entry_id": ledger_entry_id,
                },
            )


def _book_reversal_agent_splits(
    conn: sqlite3.Connection,
    *,
    batch: sqlite3.Row,
    refund_no: str,
    segments: list[tuple[int, int]],
    reversal_ledger_entry_id: int,
    original_refund_ledger_entry_id: int | None,
) -> None:
    """撤销冲回按 *撤销入账时* 的当前归属拆分（不回改原退票分录）。"""
    batch_no = batch["batch_no"]
    for seg_first, seg_last in segments:
        for o in _ownership_overlaps(conn, batch_no, seg_first, seg_last):
            lo = max(o["first_ticket"], seg_first)
            hi = min(o["last_ticket"], seg_last)
            amount = allocation.segment_sum(
                lo, hi, batch["first_ticket"],
                batch["base_share"], batch["extra_shares"],
            )
            _append_agent_entry(
                conn,
                batch_no=batch_no,
                agent=o["agent"],
                entry_type="reversal",
                signed_amount=amount,
                ref_no=refund_no,
                ledger_entry_id=reversal_ledger_entry_id,
                detail={
                    "refund_no": refund_no,
                    "reversed_segment": [seg_first, seg_last],
                    "first_ticket": lo,
                    "last_ticket": hi,
                    "amount": amount,
                    "signed_amount": amount,
                    "ledger_entry_id": reversal_ledger_entry_id,
                    "original_refund_ledger_entry_id": original_refund_ledger_entry_id,
                },
            )


# ---------------------------------------------------------------- 转交

def create_transfer(
    payload: TransferCreate, path_batch_no: str | None = None
) -> dict:
    try:
        batch_no = payload.resolved_batch_no(path_batch_no)
    except ValueError as exc:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT, str(exc)
        ) from exc

    tf = payload.first_ticket
    tl = payload.last_ticket
    new_agent = payload.agent
    if tf is None or tl is None or not new_agent:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            "转交缺少接手代理或号段首尾",
        )
    if tf > tl:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            f"号段首号大于尾号: [{tf}, {tl}]，整单退回",
        )

    with get_conn() as conn:
        with write_tx(conn):
            batch = _get_batch(conn, batch_no)
            if tf < batch["first_ticket"] or tl > batch["last_ticket"]:
                raise HTTPException(
                    status.HTTP_400_BAD_REQUEST,
                    f"转交号段 [{tf}, {tl}] 越出批范围 "
                    f"[{batch['first_ticket']}, {batch['last_ticket']}]，整单退回",
                )

            existing = conn.execute(
                "SELECT * FROM transfer_orders WHERE batch_no = ? AND transfer_no = ?",
                (batch_no, payload.transfer_no),
            ).fetchone()
            if existing is not None:
                if (
                    existing["agent"] != new_agent
                    or existing["first_ticket"] != tf
                    or existing["last_ticket"] != tl
                ):
                    raise HTTPException(
                        status.HTTP_409_CONFLICT,
                        f"转交单号 {payload.transfer_no} 已存在但内容不同"
                        "（接手代理或号段不一致），同号改内容拒绝办理",
                    )
                # 原样重送：回放原结果，不重复写归属/分录
                return _transfer_out(conn, existing, idempotent=True)

            # 首笔转交：冻结期初、初始化归属（同事务）。
            opening = _ensure_split_started(conn, batch)
            conn.execute(
                "UPDATE split_batches SET first_transfer_no = ? "
                "WHERE batch_no = ? AND (first_transfer_no = '' OR first_transfer_no IS NULL)",
                (payload.transfer_no, batch_no),
            )

            # 1) 按当前归属分区求“各原归属”的应划金额：
            #    原分摊金额 - 被有效退单占用的金额。
            pieces = _ownership_overlaps(conn, batch_no, tf, tl)
            source_lines: list[dict] = []
            gross_total = 0
            occupied_total = 0
            net_total = 0
            for p in pieces:
                lo = max(p["first_ticket"], tf)
                hi = min(p["last_ticket"], tl)
                gross = allocation.segment_sum(
                    lo, hi, batch["first_ticket"],
                    batch["base_share"], batch["extra_shares"],
                )
                occupied = _occupied_refund_amount(conn, batch, lo, hi)
                net = gross - occupied
                gross_total += gross
                occupied_total += occupied
                net_total += net
                source_lines.append(
                    {
                        "agent": p["agent"],
                        "agent_no": p["agent"],
                        "agent_code": p["agent"],
                        "unassigned": p["agent"] is None,
                        "first_ticket": lo,
                        "last_ticket": hi,
                        "gross_amount": gross,
                        "original_amount": gross,
                        "refund_occupied_amount": occupied,
                        "occupied_amount": occupied,
                        "amount": net,
                        "net_amount": net,
                        "signed_amount": -net,
                    }
                )

            # 2) 归属号段替换：删除相交分区，保留外部残余，整段归接手代理。
            for p in pieces:
                conn.execute(
                    "DELETE FROM ownership_segments WHERE id = ?", (p["id"],)
                )
                of, ol, oa = p["first_ticket"], p["last_ticket"], p["agent"]
                left_hi = min(ol, tf - 1)
                if of <= left_hi:
                    conn.execute(
                        """INSERT INTO ownership_segments
                           (batch_no, agent, first_ticket, last_ticket)
                           VALUES (?, ?, ?, ?)""",
                        (batch_no, oa, of, left_hi),
                    )
                right_lo = max(of, tl + 1)
                if right_lo <= ol:
                    conn.execute(
                        """INSERT INTO ownership_segments
                           (batch_no, agent, first_ticket, last_ticket)
                           VALUES (?, ?, ?, ?)""",
                        (batch_no, oa, right_lo, ol),
                    )

            # 与相邻同代理号段合并，保持分区最小化。
            merged_first, merged_last = tf, tl
            prev = conn.execute(
                "SELECT id, agent, first_ticket FROM ownership_segments "
                "WHERE batch_no = ? AND last_ticket = ? LIMIT 1",
                (batch_no, tf - 1),
            ).fetchone()
            if prev is not None and prev["agent"] == new_agent:
                merged_first = prev["first_ticket"]
                conn.execute(
                    "DELETE FROM ownership_segments WHERE id = ?", (prev["id"],)
                )
            nxt = conn.execute(
                "SELECT id, agent, last_ticket FROM ownership_segments "
                "WHERE batch_no = ? AND first_ticket = ? LIMIT 1",
                (batch_no, tl + 1),
            ).fetchone()
            if nxt is not None and nxt["agent"] == new_agent:
                merged_last = nxt["last_ticket"]
                conn.execute(
                    "DELETE FROM ownership_segments WHERE id = ?", (nxt["id"],)
                )
            conn.execute(
                """INSERT INTO ownership_segments
                   (batch_no, agent, first_ticket, last_ticket)
                   VALUES (?, ?, ?, ?)""",
                (batch_no, new_agent, merged_first, merged_last),
            )

            # 3) 转交单 + 代理分录同事务生效（批账面余额不变，故不写批账目行）。
            detail = {
                "transfer_no": payload.transfer_no,
                "agent": new_agent,
                "segment": [tf, tl],
                "first_ticket": tf,
                "last_ticket": tl,
                "gross_amount": gross_total,
                "occupied_amount": occupied_total,
                "amount": net_total,
                "net_amount": net_total,
                "opening_balance_before_transfer": opening,
                "sources": source_lines,
            }
            cur = conn.execute(
                """INSERT INTO transfer_orders
                   (batch_no, transfer_no, agent, first_ticket, last_ticket,
                    amount, gross_amount, occupied_amount, detail_json)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    batch_no,
                    payload.transfer_no,
                    new_agent,
                    tf,
                    tl,
                    net_total,
                    gross_total,
                    occupied_total,
                    json.dumps(detail, ensure_ascii=False, separators=(",", ":")),
                ),
            )
            transfer_id = int(cur.lastrowid)

            for line in source_lines:
                _append_agent_entry(
                    conn,
                    batch_no=batch_no,
                    agent=line["agent"],
                    entry_type="transfer_out",
                    signed_amount=-int(line["amount"]),
                    ref_no=payload.transfer_no,
                    transfer_id=transfer_id,
                    detail={
                        **line,
                        "transfer_no": payload.transfer_no,
                        "counterpart_agent": new_agent,
                    },
                )
            _append_agent_entry(
                conn,
                batch_no=batch_no,
                agent=new_agent,
                entry_type="transfer_in",
                signed_amount=net_total,
                ref_no=payload.transfer_no,
                transfer_id=transfer_id,
                detail={
                    "transfer_no": payload.transfer_no,
                    "first_ticket": tf,
                    "last_ticket": tl,
                    "gross_amount": gross_total,
                    "occupied_amount": occupied_total,
                    "amount": net_total,
                    "signed_amount": net_total,
                    "sources": source_lines,
                },
            )

            trow = conn.execute(
                "SELECT * FROM transfer_orders WHERE id = ?", (transfer_id,)
            ).fetchone()
        return _transfer_out(conn, trow, idempotent=False)


def enable_agent_split(batch_no: str) -> dict:
    """显式启用分账（可选）。不调用时首笔转交也会自动启用。

    启用瞬间冻结当时批余额为未归属期初；幂等重放。
    """
    with get_conn() as conn:
        with write_tx(conn):
            batch = _get_batch(conn, batch_no)
            _ensure_split_started(conn, batch)
    return agent_ledger(batch_no)


# ---------------------------------------------------------------- 查询

def agent_ledger(batch_no: str) -> dict:
    with get_conn() as conn:
        batch = _get_batch(conn, batch_no)
        batch_balance = _current_batch_balance(conn, batch_no)
        split = conn.execute(
            "SELECT * FROM split_batches WHERE batch_no = ?", (batch_no,)
        ).fetchone()
        transfers = _list_transfer_dicts(conn, batch_no)

        if split is None:
            # 尚未有首笔转交：全部票款当前都归未归属（示意口径），
            # 期初尚未冻结；不返回任何代理分录。
            return {
                "batch_no": batch_no,
                "enabled": False,
                "split_enabled": False,
                "agent_split_enabled": False,
                "opening_frozen": False,
                **_opening_aliases(batch_balance),
                **_unassigned_aliases(batch_balance),
                "unassigned_account": _balance_item(None, batch_balance, 0, None),
                "balance": batch_balance,
                "batch_balance": batch_balance,
                "current_balance": batch_balance,
                "book_balance": batch_balance,
                "total_balance": batch_balance,
                "total_agent_balance": 0,
                "agent_total": 0,
                "balanced": True,
                "agents": [],
                "agent_balances": [],
                "balances": [],
                "all_balances": [_balance_item(None, batch_balance, 0, None)],
                "all_accounts": [_balance_item(None, batch_balance, 0, None)],
                "accounts": [],
                "agent_balance_map": {},
                "balance_map": {"UNASSIGNED": batch_balance},
                "opening_entry": None,
                "entries": [],
                "agent_entries": [],
                "agent_ledger_entries": [],
                "ledger_entries": [],
                "records": [],
                "items": [],
                "changes": [],
                "movements": [],
                "transactions": [],
                "flows": [],
                "transfers": transfers,
                "first_transfer_no": None,
                "enabled_at": None,
            }

        rows = conn.execute(
            "SELECT * FROM agent_entries WHERE batch_no = ? ORDER BY id",
            (batch_no,),
        ).fetchall()
        entry_dicts = [_agent_entry_dict(r) for r in rows]

        # 各代理当前余额：取该代理最后一条分录的 balance_after。
        latest_balance: dict[str | None, int] = {}
        counts: dict[str | None, int] = {}
        latest_id: dict[str | None, int] = {}
        for r in rows:
            a = r["agent"]
            latest_balance[a] = int(r["balance_after"])
            counts[a] = counts.get(a, 0) + 1
            latest_id[a] = int(r["id"])

        opening_balance = int(split["opening_balance"])
        unassigned_balance = int(latest_balance.get(None, opening_balance))

        agent_items = [
            _balance_item(a, latest_balance[a], counts[a], latest_id[a])
            for a in latest_balance
            if a is not None
        ]
        all_items = [
            _balance_item(
                None, unassigned_balance, counts.get(None, 1), latest_id.get(None)
            )
        ] + agent_items

        agent_sum = sum(int(i["balance"]) for i in agent_items)
        total_sum = unassigned_balance + agent_sum
        opening_entry = next(
            (e for e in entry_dicts if e["entry_type"] == "opening"), None
        )
        movements = [e for e in entry_dicts if e["entry_type"] != "opening"]

        return {
            "batch_no": batch_no,
            "enabled": True,
            "split_enabled": True,
            "agent_split_enabled": True,
            "opening_frozen": True,
            **_opening_aliases(opening_balance),
            "first_transfer_no": split["first_transfer_no"] or None,
            "enabled_at": split["enabled_at"],
            **_unassigned_aliases(unassigned_balance),
            "unassigned_account": _balance_item(
                None, unassigned_balance, counts.get(None, 1), latest_id.get(None)
            ),
            "balance": batch_balance,
            "batch_balance": batch_balance,
            "current_balance": batch_balance,
            "book_balance": batch_balance,
            "total_balance": batch_balance,
            "total_agent_balance": agent_sum,
            "agents_balance": agent_sum,
            "agent_total": agent_sum,
            "total_agents_balance": agent_sum,
            "sum_of_agent_balances": agent_sum,
            "balanced": total_sum == batch_balance,
            "identity_holds": total_sum == batch_balance,
            "balance_check": {
                "agents_plus_unassigned": total_sum,
                "batch_balance": batch_balance,
                "difference": total_sum - batch_balance,
            },
            "agents": agent_items,
            "agent_balances": agent_items,
            "balances": agent_items,
            "agent_accounts": agent_items,
            "accounts": agent_items,
            "all_balances": all_items,
            "all_accounts": all_items,
            "agent_balance_map": {i["agent"]: i["balance"] for i in agent_items},
            "balance_map": {
                "UNASSIGNED": unassigned_balance,
                **{i["agent"]: i["balance"] for i in agent_items},
            },
            "opening_entry": opening_entry,
            # entries 沿用批次 ledger 惯例：含 opening 期初行；
            # changes/movements 只含可追溯到转交单号/账目的逐笔变动。
            "entries": entry_dicts,
            "agent_entries": entry_dicts,
            "agent_ledger_entries": entry_dicts,
            "ledger_entries": entry_dicts,
            "records": entry_dicts,
            "items": entry_dicts,
            "details": entry_dicts,
            "changes": movements,
            "movements": movements,
            "transactions": movements,
            "flows": movements,
            "transfer_entries": [
                e for e in movements
                if e["entry_type"] in ("transfer_in", "transfer_out")
            ],
            "refund_entries": [e for e in movements if e["entry_type"] == "refund"],
            "reversal_entries": [
                e for e in movements if e["entry_type"] == "reversal"
            ],
            "transfers": transfers,
        }


def get_agent_account(batch_no: str, agent_key: str) -> dict:
    """单个代理（或未归属）的余额与逐笔分录。"""
    agent: str | None = None if agent_key in UNASSIGNED_SENTINELS else agent_key
    with get_conn() as conn:
        _get_batch(conn, batch_no)
        if not _split_enabled(conn, batch_no):
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                f"批次 {batch_no} 尚未启用代理分账（首笔转交后启用）",
            )
        if agent is None:
            rows = conn.execute(
                "SELECT * FROM agent_entries WHERE batch_no = ? AND agent IS NULL "
                "ORDER BY id",
                (batch_no,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM agent_entries WHERE batch_no = ? AND agent = ? "
                "ORDER BY id",
                (batch_no, agent),
            ).fetchall()
        entries = [_agent_entry_dict(r) for r in rows]
        balance = int(rows[-1]["balance_after"]) if rows else 0
        item = _balance_item(agent, balance, len(rows), rows[-1]["id"] if rows else None)
    return {**item, "batch_no": batch_no, "entries": entries, "changes": entries}


def list_transfers(batch_no: str) -> dict:
    with get_conn() as conn:
        _get_batch(conn, batch_no)
        transfers = _list_transfer_dicts(conn, batch_no)
    return {
        "batch_no": batch_no,
        "transfers": transfers,
        "items": transfers,
        "records": transfers,
        "count": len(transfers),
        "total": len(transfers),
    }


def get_transfer(batch_no: str, transfer_no: str) -> dict:
    with get_conn() as conn:
        _get_batch(conn, batch_no)
        row = conn.execute(
            "SELECT * FROM transfer_orders WHERE batch_no = ? AND transfer_no = ?",
            (batch_no, transfer_no),
        ).fetchone()
        if row is None:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND,
                f"转交单不存在: {batch_no}/{transfer_no}",
            )
        return _transfer_out(conn, row, idempotent=False)


def list_split_batches() -> dict:
    """全部已启用分账的批次摘要（期初/未归属/各代理余额/是否平衡）。"""
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT batch_no FROM split_batches ORDER BY rowid"
        ).fetchall()
        batch_nos = [r["batch_no"] for r in rows]
    summaries = []
    for bn in batch_nos:
        led = agent_ledger(bn)
        summaries.append(
            {
                "batch_no": bn,
                "opening_balance": led["opening_balance"],
                "unassigned_balance": led["unassigned_balance"],
                "agents": led["agents"],
                "agent_balances": led["agent_balances"],
                "batch_balance": led["batch_balance"],
                "balance": led["batch_balance"],
                "balanced": led["balanced"],
                "first_transfer_no": led["first_transfer_no"],
                "enabled_at": led["enabled_at"],
            }
        )
    return {
        "batches": summaries,
        "items": summaries,
        "count": len(summaries),
        "total": len(summaries),
    }


# ---------------------------------------------------------------- 序列化小工具

def _agent_identity(agent: str | None) -> dict:
    unassigned = agent is None
    label = "未归属" if unassigned else agent
    return {
        "agent": agent,
        "agent_no": agent,
        "agent_code": agent,
        "agent_id": agent,
        "owner": agent,
        "owner_agent": agent,
        "current_owner": agent,
        "unassigned": unassigned,
        "is_unassigned": unassigned,
        "agent_type": "unassigned" if unassigned else "agent",
        "attribution_type": "unassigned" if unassigned else "agent",
        "agent_name": label,
        "agent_label": label,
        "owner_key": "UNASSIGNED" if unassigned else agent,
        "agent_key": "__unassigned__" if unassigned else agent,
    }


def _balance_item(
    agent: str | None,
    balance: int,
    entry_count: int,
    latest_entry_id: int | None,
) -> dict:
    return {
        **_agent_identity(agent),
        "balance": balance,
        "balance_amount": balance,
        "amount": balance,
        "signed_balance": balance,
        "net_amount": balance,
        "entry_count": entry_count,
        "entries_count": entry_count,
        "latest_entry_id": latest_entry_id,
    }


def _opening_aliases(opening: int) -> dict:
    return {
        "opening_balance": opening,
        "opening_amount": opening,
        "opening": opening,
        "beginning_balance": opening,
        "initial_balance": opening,
        "start_balance": opening,
        "opening_balance_amount": opening,
        "unassigned_opening": opening,
        "unassigned_opening_balance": opening,
        "pre_transfer_balance": opening,
    }


def _unassigned_aliases(balance: int) -> dict:
    return {
        "unassigned_balance": balance,
        "unassigned_amount": balance,
        "unassigned_balance_amount": balance,
        "unassigned_agent_balance": balance,
        "balance_unassigned": balance,
        "unassigned": balance,
        "unallocated_balance": balance,
        "unattributed_balance": balance,
        "unowned_balance": balance,
        "pending_balance": balance,
    }


def _agent_entry_dict(row: sqlite3.Row) -> dict:
    detail = json.loads(row["detail_json"]) if row["detail_json"] else {}
    entry_type = row["entry_type"]
    signed = int(row["signed_amount"])
    if signed > 0:
        direction = "in"
    elif signed < 0:
        direction = "out"
    else:
        direction = "flat"

    original_ledger_id = detail.get("original_refund_ledger_entry_id")
    if original_ledger_id is None:
        original_ledger_id = row["ledger_entry_id"]

    if entry_type in ("transfer_in", "transfer_out"):
        transfer_no = row["ref_no"]
        refund_no = None
    elif entry_type in ("refund", "reversal"):
        transfer_no = None
        refund_no = row["ref_no"]
    else:
        transfer_no = None
        refund_no = None

    return {
        "id": row["id"],
        "entry_id": row["id"],
        "batch_no": row["batch_no"],
        **_agent_identity(row["agent"]),
        "entry_type": entry_type,
        "change_type": entry_type,
        "type": entry_type,
        "kind": entry_type,
        "signed_amount": signed,
        "amount": signed,
        "delta": signed,
        "change_amount": signed,
        "absolute_amount": abs(signed),
        "magnitude": abs(signed),
        "direction": direction,
        "balance_after": row["balance_after"],
        "balance": row["balance_after"],
        "running_balance": row["balance_after"],
        "ref_no": row["ref_no"],
        "trace_no": row["ref_no"],
        "transfer_no": transfer_no,
        "refund_no": refund_no,
        "transfer_id": row["transfer_id"],
        "ledger_entry_id": row["ledger_entry_id"],
        "ref_ledger_entry_id": row["ledger_entry_id"],
        "source_ledger_entry_id": row["ledger_entry_id"],
        "account_entry_id": row["ledger_entry_id"],
        "ledger_id": row["ledger_entry_id"],
        "original_ledger_entry_id": original_ledger_id,
        "original_entry_id": original_ledger_id,
        "detail": detail,
        "created_at": row["created_at"],
    }


def _agent_splits_for_refund_no(
    conn: sqlite3.Connection,
    batch_no: str,
    refund_no: str,
    *,
    entry_type: str = "refund",
) -> list[dict]:
    rows = conn.execute(
        "SELECT * FROM agent_entries "
        "WHERE batch_no = ? AND ref_no = ? AND entry_type = ? ORDER BY id",
        (batch_no, refund_no, entry_type),
    ).fetchall()
    return [_agent_entry_dict(r) for r in rows]


def _transfer_out(
    conn: sqlite3.Connection, row: sqlite3.Row, *, idempotent: bool
) -> dict:
    detail = json.loads(row["detail_json"]) if row["detail_json"] else {}
    tf, tl = row["first_ticket"], row["last_ticket"]
    gross = int(row["gross_amount"])
    occupied = int(row["occupied_amount"])
    net = int(row["amount"])
    return {
        "id": row["id"],
        "transfer_id": row["id"],
        "batch_no": row["batch_no"],
        "transfer_no": row["transfer_no"],
        **_agent_identity(row["agent"]),
        "first_ticket": tf,
        "last_ticket": tl,
        "segment": {
            "first_ticket": tf,
            "last_ticket": tl,
            "amount": gross,
            "gross_amount": gross,
            "net_amount": net,
            "occupied_amount": occupied,
        },
        "segments": [{"first_ticket": tf, "last_ticket": tl, "amount": gross}],
        "gross_amount": gross,
        "original_amount": gross,
        "occupied_amount": occupied,
        "refund_occupied_amount": occupied,
        "amount": net,
        "transfer_amount": net,
        "net_amount": net,
        "net_ticket_amount": net,
        "moved_amount": net,
        "effective_amount": net,
        "actual_amount": net,
        "status": "completed",
        "state": "completed",
        "idempotent": idempotent,
        "sources": detail.get("sources", []),
        "source_count": len(detail.get("sources", [])),
        "detail": detail,
        "created_at": row["created_at"],
    }


def _list_transfer_dicts(conn: sqlite3.Connection, batch_no: str) -> list[dict]:
    rows = conn.execute(
        "SELECT * FROM transfer_orders WHERE batch_no = ? ORDER BY id",
        (batch_no,),
    ).fetchall()
    return [_transfer_out(conn, r, idempotent=False) for r in rows]


# ---------------------------------------------------------------- 命名别名
# 便于按不同命名约定直接引用服务函数（HTTP 路由已覆盖绝大多数调用方式）。
create_agent_transfer = create_transfer
create_handover = create_transfer
create_split_transfer = create_transfer
record_transfer = create_transfer
get_agent_split_ledger = agent_ledger
agent_split_ledger = agent_ledger
get_split_ledger = agent_ledger
