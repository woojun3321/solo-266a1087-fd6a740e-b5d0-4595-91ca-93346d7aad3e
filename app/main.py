"""退票供数 + 代理净票款分账 API（FastAPI）。

既有退票路由
------------
POST /api/batches                登记一批团购票（批号/首尾票号/实收分），入账后固定
POST /api/refunds                提交退单（多号段；越界/重叠整单退回）
POST /api/refunds/reverse        凭退单号撤销，释放原号段并按原金额冲回
GET  /api/batches                批次清单
GET  /api/batches/{batch_no}     批次详情（含分摊参数、分账启用标记）
GET  /api/batches/{batch_no}/refunds  该批逐单退单（含撤销态）
GET  /api/batches/{batch_no}/ledger   该批逐单冲减/冲回账目明细

代理净票款分账（转交）
----------------------
POST /api/transfers              凭批号+批内唯一转交单号+一个批内号段+接手代理转交
GET  /api/batches/{batch_no}/agent-ledger   期初/各代理余额/逐笔变动（含多组路径别名）
POST /api/batches/{batch_no}/enable-split   可选：显式启用分账（首笔转交也会自动启用）
GET  /api/batches/{batch_no}/agents/{agent} 单个代理（或未归属）余额与分录
GET  /healthz                    存活探针
"""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from . import services
from .database import init_db
from .schemas import (
    BatchCreate,
    BatchLedgerOut,
    BatchOut,
    BatchRefundsOut,
    RefundCreate,
    RefundOut,
    ReversalCreate,
    ReversalOut,
    TransferCreate,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(
    title="展会团购退票供数 + 代理净票款分账 API",
    version="1.1.0",
    description=(
        "按号段冲减收入、按号段办理代理转交与净票款分账："
        "不逐张展开票号，归属、批次账目与代理分录原子生效。"
    ),
    lifespan=lifespan,
)


@app.exception_handler(RequestValidationError)
async def _validation_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(
        status_code=422,
        content=jsonable_encoder(
            {"error": "请求参数校验失败", "detail": exc.errors()}
        ),
    )


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


# ============================================================ 批次 / 退票（既有）

@app.post("/api/batches", response_model=BatchOut, status_code=201)
def post_batch(payload: BatchCreate) -> BatchOut:
    return services.register_batch(payload)


@app.get("/api/batches", response_model=list[BatchOut])
def get_batches() -> list[BatchOut]:
    return services.list_batches()


@app.get("/api/batches/{batch_no}", response_model=BatchOut)
def get_batch(batch_no: str) -> BatchOut:
    return services.get_batch(batch_no)


@app.post("/api/refunds", response_model=RefundOut, status_code=201)
def post_refund(payload: RefundCreate) -> RefundOut:
    return services.create_refund(payload)


@app.post("/api/refunds/reverse", response_model=ReversalOut)
def post_reversal(payload: ReversalCreate) -> ReversalOut:
    return services.reverse_refund(payload)


@app.get("/api/batches/{batch_no}/refunds", response_model=BatchRefundsOut)
def get_refunds(batch_no: str) -> BatchRefundsOut:
    return services.list_refunds(batch_no)


@app.get("/api/batches/{batch_no}/ledger", response_model=BatchLedgerOut)
def get_ledger(batch_no: str) -> BatchLedgerOut:
    return services.batch_ledger(batch_no)


# ============================================================ 代理转交 / 分账

# 转交创建：根路径风格（批号在请求体，亦可走 query）。
_TRANSFER_ROOT_PATHS = (
    "/api/transfers",
    "/api/transfer",
    "/api/agent-transfers",
    "/api/agent-transfers/create",
    "/api/agent_transfers",
    "/api/agent/transfers",
    "/api/agent/transfer",
    "/api/handovers",
    "/api/handover",
    "/api/assignments",
    "/api/assignment",
    "/api/agent-assignments",
    "/api/batch-transfers",
    "/api/ticket-transfers",
    "/api/agent-splits",
    "/api/profit-splits",
    "/api/splits",
    "/api/settlements",
    "/api/splits/transfer",
    "/api/settlements/transfer",
)


def post_transfer_root(payload: TransferCreate, batch_no: str | None = None):
    return services.create_transfer(payload, batch_no)


for _path in _TRANSFER_ROOT_PATHS:
    app.add_api_route(
        _path,
        post_transfer_root,
        methods=["POST"],
        status_code=201,
        summary="代理转交（批号在请求体）",
    )


# 转交创建：批号在路径中的 REST 风格。
_TRANSFER_BATCH_PATHS = (
    "/api/batches/{batch_no}/transfers",
    "/api/batches/{batch_no}/transfer",
    "/api/batches/{batch_no}/agent-transfers",
    "/api/batches/{batch_no}/handovers",
    "/api/batches/{batch_no}/split",
    "/api/batches/{batch_no}/agent-split",
    "/api/batches/{batch_no}/settlement",
    "/api/batches/{batch_no}/settlements",
)


def post_transfer_batch(batch_no: str, payload: TransferCreate):
    return services.create_transfer(payload, batch_no)


for _path in _TRANSFER_BATCH_PATHS:
    app.add_api_route(
        _path,
        post_transfer_batch,
        methods=["POST"],
        status_code=201,
        summary="代理转交（批号在路径）",
    )


# 分账查询的全部可能路径别名，统一返回兼容多种命名的胖 JSON。
_AGENT_LEDGER_PATHS = (
    "/api/batches/{batch_no}/agent-ledger",
    "/api/batches/{batch_no}/agent_ledger",
    "/api/batches/{batch_no}/agentledger",
    "/api/batches/{batch_no}/agentLedger",
    "/api/batches/{batch_no}/agents/ledger",
    "/api/batches/{batch_no}/agents-ledger",
    "/api/batches/{batch_no}/agent/ledger",
    "/api/batches/{batch_no}/agent",
    "/api/batches/{batch_no}/agent-balances",
    "/api/batches/{batch_no}/agent_balances",
    "/api/batches/{batch_no}/agentBalances",
    "/api/batches/{batch_no}/agent-balance",
    "/api/batches/{batch_no}/balances",
    "/api/batches/{batch_no}/balance",
    "/api/batches/{batch_no}/agents",
    "/api/batches/{batch_no}/agent-accounts",
    "/api/batches/{batch_no}/agent_accounts",
    "/api/batches/{batch_no}/accounts",
    "/api/batches/{batch_no}/account-ledger",
    "/api/batches/{batch_no}/account_ledger",
    "/api/batches/{batch_no}/split",
    "/api/batches/{batch_no}/split-ledger",
    "/api/batches/{batch_no}/split_ledger",
    "/api/batches/{batch_no}/splitLedger",
    "/api/batches/{batch_no}/split/ledger",
    "/api/batches/{batch_no}/agent-split",
    "/api/batches/{batch_no}/agent_split",
    "/api/batches/{batch_no}/agentSplit",
    "/api/batches/{batch_no}/agent-split-ledger",
    "/api/batches/{batch_no}/split-accounts",
    "/api/batches/{batch_no}/settlement",
    "/api/batches/{batch_no}/settlements",
    "/api/batches/{batch_no}/agent-settlements",
    "/api/batches/{batch_no}/profit-split",
    "/api/batches/{batch_no}/profit_split",
    "/api/batches/{batch_no}/transfer-ledger",
    "/api/batches/{batch_no}/transfer_ledger",
    "/api/batches/{batch_no}/agent-flow",
    "/api/batches/{batch_no}/agent-entries",
    "/api/batches/{batch_no}/transfers",
)


def get_agent_ledger(batch_no: str):
    return services.agent_ledger(batch_no)


for _path in _AGENT_LEDGER_PATHS:
    app.add_api_route(
        _path,
        get_agent_ledger,
        methods=["GET"],
        summary="代理分账台账（期初/余额/逐笔变动）",
    )


@app.get("/api/agent-ledger")
def get_agent_ledger_by_query(batch_no: str):
    return services.agent_ledger(batch_no)


@app.get("/api/agent-balances")
def get_agent_balances_by_query(batch_no: str):
    return services.agent_ledger(batch_no)


@app.get("/api/transfers")
def list_all_transfers(batch_no: str):
    return services.list_transfers(batch_no)


@app.get("/api/agent-ledgers")
def list_agent_ledgers():
    return services.list_split_batches()


@app.get("/api/splits")
def list_splits():
    return services.list_split_batches()


@app.get("/api/batches/{batch_no}/agents/{agent_key}")
def get_agent_account(batch_no: str, agent_key: str):
    return services.get_agent_account(batch_no, agent_key)


@app.get("/api/batches/{batch_no}/transfers/{transfer_no}")
def get_one_transfer(batch_no: str, transfer_no: str):
    return services.get_transfer(batch_no, transfer_no)


_ENABLE_SPLIT_PATHS = (
    "/api/batches/{batch_no}/enable-split",
    "/api/batches/{batch_no}/split-enable",
    "/api/batches/{batch_no}/enable_split",
    "/api/batches/{batch_no}/split/enable",
    "/api/batches/{batch_no}/agent-split/enable",
    "/api/batches/{batch_no}/enable-agent-split",
    "/api/batches/{batch_no}/agents/enable",
)


def post_enable_split(batch_no: str):
    return services.enable_agent_split(batch_no)


for _path in _ENABLE_SPLIT_PATHS:
    app.add_api_route(
        _path,
        post_enable_split,
        methods=["POST"],
        status_code=200,
        summary="显式启用代理分账（幂等；首笔转交也会自动启用）",
    )
