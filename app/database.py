"""SQLite 账存：连接管理与建表。

账表
----
batches          批登记（入账后固定，不提供修改/删除）
refund_orders    退单主表（active / revoked 两态）
refund_segments  退单号段（只存首尾，不逐张展开；撤销后行保留，active 标记随单）
ledger_entries   账目明细：入账(+实收)、退票冲减(-)、撤销冲回(+)，带逐单余额

并发
----
写事务一律 ``BEGIN IMMEDIATE``：同一时刻只允许一个写者，重叠校验与账目写入在
同一事务内原子提交，失败整体回滚保留原账。配合 WAL 与 busy_timeout 支持并发读。
"""

from __future__ import annotations

import os
import tempfile
from contextlib import contextmanager
from collections.abc import Iterator

import sqlite3


def _resolve_db_path() -> str:
    """数据库路径：``REFUND_DB_PATH`` 优先；否则容器卷 ``/data/refunds.db``；
    当 ``/data`` 不可创建/不可写（如本地裸跑）时回退到工作目录 ``data/refunds.db``。
    """
    env = os.environ.get("REFUND_DB_PATH")
    if env:
        return env
    data_dir = "/data"
    try:
        os.makedirs(data_dir, exist_ok=True)
        test_file = os.path.join(data_dir, ".write-test")
        with open(test_file, "wb"):
            pass
        os.remove(test_file)
        return "/data/refunds.db"
    except OSError:
        local_dir = os.path.join(os.getcwd(), "data")
        # 极端情况下工作目录也不可写时，用系统临时目录兜底。
        try:
            os.makedirs(local_dir, exist_ok=True)
            return os.path.join(local_dir, "refunds.db")
        except OSError:
            return os.path.join(tempfile.gettempdir(), "refunds.db")


# 测试可通过环境变量指定临时库；默认挂载到 compose 的 data 卷。
DB_PATH = _resolve_db_path()

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS batches (
    batch_no        TEXT PRIMARY KEY,
    first_ticket    INTEGER NOT NULL,
    last_ticket     INTEGER NOT NULL,
    ticket_count    INTEGER NOT NULL,
    amount_received INTEGER NOT NULL,           -- 实收金额，整数分
    base_share      INTEGER NOT NULL,           -- 单票基础金额
    extra_shares    INTEGER NOT NULL,           -- 多分 1 分的票数
    created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE TABLE IF NOT EXISTS refund_orders (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_no    TEXT NOT NULL REFERENCES batches(batch_no),
    refund_no   TEXT NOT NULL,
    status      TEXT NOT NULL CHECK (status IN ('active', 'revoked')),
    amount      INTEGER NOT NULL,               -- 按原分摊金额计算的冲减额（分）
    created_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    revoked_at  TEXT,
    UNIQUE(batch_no, refund_no)
);

CREATE TABLE IF NOT EXISTS refund_segments (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_no    TEXT NOT NULL,                   -- 冗余批次号，重叠校验免 JOIN
    order_id    INTEGER NOT NULL REFERENCES refund_orders(id),
    first_ticket INTEGER NOT NULL,              -- 只存首尾，绝不逐张展开
    last_ticket  INTEGER NOT NULL
);

-- 区间重叠校验的两个索引方向（见 services._find_active_overlap）
CREATE INDEX IF NOT EXISTS idx_seg_batch_start
    ON refund_segments(batch_no, first_ticket, last_ticket);
CREATE INDEX IF NOT EXISTS idx_seg_batch_end
    ON refund_segments(batch_no, last_ticket);

CREATE INDEX IF NOT EXISTS idx_orders_batch ON refund_orders(batch_no);

CREATE TABLE IF NOT EXISTS ledger_entries (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_no     TEXT NOT NULL REFERENCES batches(batch_no),
    entry_type   TEXT NOT NULL CHECK (entry_type IN ('batch_posting', 'refund', 'reversal')),
    ref_no       TEXT NOT NULL,                 -- 批号 / 退单号
    signed_amount INTEGER NOT NULL,             -- 入账为正，冲减为负，冲回为正
    balance_after INTEGER NOT NULL,             -- 该批逐单余额（分）
    detail_json  TEXT NOT NULL,                 -- 号段等明细，供下游逐单核对
    created_at   TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE INDEX IF NOT EXISTS idx_ledger_batch
    ON ledger_entries(batch_no, id);

-- ============================================================
-- 代理净票款分账（转交）
-- ============================================================

-- 分账启用状态：首笔转交时建行，同时冻结“首笔转交前”的批余额为期初。
CREATE TABLE IF NOT EXISTS split_batches (
    batch_no          TEXT PRIMARY KEY REFERENCES batches(batch_no),
    opening_balance   INTEGER NOT NULL,           -- 未归属期初（分）
    first_transfer_no TEXT NOT NULL,
    enabled_at        TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

-- 当前归属分区：整批票号的一个连续区间划分（只存首尾，绝不逐张展开）。
-- agent 为 NULL 表示未归属；相邻且同代理的区间保持合并。
CREATE TABLE IF NOT EXISTS ownership_segments (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_no     TEXT NOT NULL REFERENCES batches(batch_no),
    agent        TEXT,                            -- NULL = 未归属
    first_ticket INTEGER NOT NULL,
    last_ticket  INTEGER NOT NULL,
    updated_at   TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE INDEX IF NOT EXISTS idx_ownership_batch_start
    ON ownership_segments(batch_no, first_ticket, last_ticket);

-- 转交单（批号 + 转交单号唯一）。转交不改批账面余额，只改归属与代理分录。
CREATE TABLE IF NOT EXISTS transfer_orders (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_no     TEXT NOT NULL REFERENCES batches(batch_no),
    transfer_no  TEXT NOT NULL,
    agent        TEXT NOT NULL,                   -- 接手代理
    first_ticket INTEGER NOT NULL,                -- 转交号段（含首尾，仅一个）
    last_ticket  INTEGER NOT NULL,
    amount       INTEGER NOT NULL,                -- 实际划转净票款（扣除有效退单占用）
    gross_amount INTEGER NOT NULL DEFAULT 0,      -- 号段原分摊金额
    occupied_amount INTEGER NOT NULL DEFAULT 0,   -- 其中被有效退单占用的金额
    detail_json  TEXT NOT NULL,
    created_at   TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    UNIQUE(batch_no, transfer_no)
);

-- 代理分录：每个代理（含未归属 NULL）一条逐笔余额链。
-- entry_type:
--   opening       未归属期初（仅首笔转交时一条）
--   transfer_out  转交划出（负）
--   transfer_in   接手划入（正）
--   refund        退票拆分（负）
--   reversal      撤销冲回拆分（正，按撤销入账时归属）
CREATE TABLE IF NOT EXISTS agent_entries (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_no         TEXT NOT NULL REFERENCES batches(batch_no),
    agent            TEXT,                        -- NULL = 未归属
    entry_type       TEXT NOT NULL CHECK (
                         entry_type IN ('opening','transfer_out','transfer_in',
                                        'refund','reversal')),
    ref_no           TEXT,                        -- 转交单号 / 退单号
    transfer_id      INTEGER REFERENCES transfer_orders(id),
    ledger_entry_id  INTEGER REFERENCES ledger_entries(id),  -- 对应批次账目 ID
    signed_amount    INTEGER NOT NULL,
    balance_after    INTEGER NOT NULL,            -- 该代理逐笔余额（分）
    detail_json      TEXT NOT NULL,
    created_at       TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE INDEX IF NOT EXISTS idx_agent_entries_batch
    ON agent_entries(batch_no, id);
CREATE INDEX IF NOT EXISTS idx_agent_entries_agent
    ON agent_entries(batch_no, agent, id);
CREATE INDEX IF NOT EXISTS idx_transfer_orders_batch
    ON transfer_orders(batch_no, id);
"""


def _connect(db_path: str | None = None) -> sqlite3.Connection:
    conn = sqlite3.connect(
        db_path or DB_PATH,
        timeout=30.0,
        isolation_level=None,  # 手工事务
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout={30_000}")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def init_db(db_path: str | None = None) -> None:
    """幂等建库建表（可重复调用）。"""
    path = db_path or DB_PATH
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    conn = _connect(path)
    try:
        conn.executescript(SCHEMA)
    finally:
        conn.close()


@contextmanager
def get_conn() -> Iterator[sqlite3.Connection]:
    """请求级连接（短连接），退出即关闭。"""
    conn = _connect()
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def write_tx(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """立即型写事务：提交或整体回滚，失败保留原账。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
