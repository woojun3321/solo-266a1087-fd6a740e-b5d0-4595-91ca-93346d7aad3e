"""Pydantic 请求/响应模型。金额与票号一律严格整数（分），拒绝 bool 等隐式转换。"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr, model_validator


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class BatchCreate(StrictModel):
    batch_no: StrictStr = Field(min_length=1, description="批号")
    first_ticket: StrictInt = Field(description="连续整数票号首号")
    last_ticket: StrictInt = Field(description="连续整数票号尾号（含）")
    amount_received: StrictInt = Field(ge=0, description="整批实收金额，整数分")


class SegmentIn(StrictModel):
    first_ticket: StrictInt
    last_ticket: StrictInt


class RefundCreate(StrictModel):
    batch_no: StrictStr = Field(min_length=1)
    refund_no: StrictStr = Field(min_length=1, description="退单号，批号内唯一")
    segments: list[SegmentIn] = Field(min_length=1, description="一个或多个含首尾的号段")


class ReversalCreate(StrictModel):
    batch_no: StrictStr = Field(min_length=1)
    refund_no: StrictStr = Field(min_length=1)


class SegmentOut(BaseModel):
    first_ticket: int
    last_ticket: int
    amount: int = Field(description="该号段按原分摊规则计算的金额（分）")


class BatchOut(BaseModel):
    batch_no: str
    first_ticket: int
    last_ticket: int
    ticket_count: int
    amount_received: int
    base_share: int
    extra_shares: int
    created_at: str
    split_enabled: bool = False
    agent_split_enabled: bool = False
    agent_ledger: dict[str, Any] | None = None


class RefundOut(BaseModel):
    batch_no: str
    refund_no: str
    status: str
    amount: int
    segments: list[SegmentOut]
    idempotent: bool = Field(description="True 表示命中重送，未重复记账")
    created_at: str
    revoked_at: str | None = None
    agent_splits: list[dict[str, Any]] = Field(
        default_factory=list, description="启用分账后，按入账时归属的代理拆分分录"
    )


class ReversalOut(BaseModel):
    batch_no: str
    refund_no: str
    status: str
    released_amount: int
    idempotent: bool
    revoked_at: str
    agent_splits: list[dict[str, Any]] = Field(
        default_factory=list, description="按撤销入账时归属拆分的冲回分录"
    )


class LedgerEntryOut(BaseModel):
    id: int
    entry_type: str
    ref_no: str
    signed_amount: int
    balance_after: int
    detail: dict
    created_at: str


class BatchLedgerOut(BaseModel):
    batch_no: str
    posted_amount: int = Field(description="入账实收（分）")
    total_refund: int = Field(description="累计冲减（正数，分）")
    total_reversal: int = Field(description="累计冲回（正数，分）")
    balance: int = Field(description="当前批次账面余额（分）")
    entries: list[LedgerEntryOut]
    transfers: list[dict[str, Any]] = Field(
        default_factory=list, description="代理转交单（不改批账面余额）"
    )
    split_enabled: bool = False
    agent_ledger: dict[str, Any] | None = None
    split_ledger: dict[str, Any] | None = None


class BatchRefundsOut(BaseModel):
    batch_no: str
    refunds: list[RefundOut]


# ---------------------------------------------------------------- 转交（代理分账）

_AGENT_KEYS = (
    "agent",
    "agent_no",
    "agent_code",
    "agent_id",
    "agent_key",
    "agent_name",
    "receiver",
    "receiver_no",
    "receiver_code",
    "receiver_agent",
    "receiver_agent_no",
    "receiver_agent_code",
    "receive_agent",
    "receive_agent_no",
    "receiving_agent",
    "to_agent",
    "to_agent_no",
    "to_agent_code",
    "target_agent",
    "target_agent_no",
    "target_agent_code",
    "takeover_agent",
    "takeover_agent_no",
    "takeover_agent_code",
    "handover_agent",
    "assignee",
    "assignee_agent",
    "new_owner",
    "owner",
    "owner_no",
    "owner_code",
)

_TRANSFER_NO_KEYS = (
    "transfer_no",
    "transfer_id",
    "transfer_sn",
    "transfer_order_no",
    "handover_no",
    "handover_id",
    "handover_order_no",
    "order_no",
    "biz_no",
    "document_no",
)

_BATCH_KEYS = ("batch_no", "batch_id", "batch")

_FIRST_KEYS = ("first_ticket", "first_no", "first", "start_ticket", "start", "from_ticket")
_LAST_KEYS = ("last_ticket", "last_no", "last", "end_ticket", "end", "to_ticket")
_SEGMENT_KEYS = ("segment", "ticket_segment", "range", "ticket_range", "interval")
_ENVELOPE_KEYS = ("transfer", "data", "payload", "body", "request")


def _first_present(data: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for k in keys:
        if k in data and data[k] is not None:
            return data[k]
    return None


def _as_agent_string(val: Any) -> Any:
    """接手代理可能是字符串/数字，或 ``{"agent_no": ...}`` 这样的对象。"""
    if isinstance(val, dict):
        inner = _first_present(val, _AGENT_KEYS)
        return _as_agent_string(inner)
    if isinstance(val, bool):
        return val
    if val is not None and not isinstance(val, str):
        return str(val)
    return val


def _extract_endpoints(obj: Any) -> tuple[Any, Any]:
    """从扁平 dict / 嵌套号段对象 / 单元素 segments 列表中取首尾。"""
    if isinstance(obj, dict):
        first = _first_present(obj, _FIRST_KEYS)
        last = _first_present(obj, _LAST_KEYS)
        return first, last
    return None, None


class TransferCreate(BaseModel):
    """转交请求。

    规范字段为 ``batch_no / transfer_no / agent / first_ticket / last_ticket``，
    同时宽容常见别名字段与嵌套 ``segment`` / 单元素 ``segments`` 形态。
    额外字段忽略，避免下游多送字段时被 422 拦截。
    """

    model_config = ConfigDict(extra="ignore")

    batch_no: StrictStr | None = None
    transfer_no: StrictStr | None = None
    agent: StrictStr | None = None
    first_ticket: StrictInt | None = None
    last_ticket: StrictInt | None = None

    @model_validator(mode="before")
    @classmethod
    def _normalize_aliases(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data

        # 兼容 {"transfer": {...}} / {"data": {...}} 信封：仅当外层缺少
        # 转交单号/代理等关键字段时才解包，避免误伤正常请求。
        if _first_present(data, _TRANSFER_NO_KEYS) is None and _first_present(
            data, _AGENT_KEYS
        ) is None:
            for env_key in _ENVELOPE_KEYS:
                inner = data.get(env_key)
                if isinstance(inner, dict):
                    merged = {**inner, **{k: v for k, v in data.items() if k != env_key}}
                    data = merged
                    break

        norm = dict(data)

        bn = norm.get("batch_no")
        if bn is None:
            bn = _first_present(data, _BATCH_KEYS)
        if bn is not None and not isinstance(bn, str):
            bn = str(bn)
        norm["batch_no"] = bn

        tn = norm.get("transfer_no")
        if tn is None:
            tn = _first_present(data, _TRANSFER_NO_KEYS)
        if tn is not None and not isinstance(tn, str):
            tn = str(tn)
        norm["transfer_no"] = tn

        agent = norm.get("agent")
        if agent is None:
            agent = _first_present(data, _AGENT_KEYS)
        norm["agent"] = _as_agent_string(agent)

        first = _first_present(data, _FIRST_KEYS)
        last = _first_present(data, _LAST_KEYS)
        if first is None or last is None:
            seg = _first_present(data, _SEGMENT_KEYS)
            sf, sl = _extract_endpoints(seg)
            if first is None:
                first = sf
            if last is None:
                last = sl
        if first is None or last is None:
            segments = data.get("segments")
            if isinstance(segments, list):
                # 转交按规格只接受“一个”号段；显式给了 segments 就必须恰有一段。
                if len(segments) != 1:
                    raise ValueError("转交只接受一个含首尾的号段 segments（长度必须为 1）")
                sf, sl = _extract_endpoints(segments[0])
                if first is None:
                    first = sf
                if last is None:
                    last = sl
        norm["first_ticket"] = first
        norm["last_ticket"] = last

        # 拒绝 bool 冒充票号（StrictInt 在 pydantic v2 strict 下已拒绝，
        # 这里再显式兜底，覆盖别名抽取后传入的情形）。
        for key in ("first_ticket", "last_ticket"):
            if isinstance(norm.get(key), bool):
                raise ValueError(f"{key} 必须是整数，不能是布尔值")
        for key in ("batch_no", "transfer_no", "agent"):
            val = norm.get(key)
            if isinstance(val, str):
                norm[key] = val.strip()

        missing = [
            name
            for name in ("transfer_no", "agent", "first_ticket", "last_ticket")
            if norm.get(name) in (None, "")
        ]
        if missing:
            raise ValueError(f"转交请求缺少必填字段: {', '.join(missing)}")
        return norm

    def resolved_batch_no(self, path_batch_no: str | None) -> str:
        """合并路径批号与请求体批号；不一致按参数错误拒绝。"""
        if path_batch_no:
            if self.batch_no and self.batch_no != path_batch_no:
                raise ValueError("路径批号与请求体 batch_no 不一致")
            return path_batch_no
        if not self.batch_no:
            raise ValueError("转交请求缺少必填字段: batch_no")
        return self.batch_no

    # 直接以别名属性访问时的兼容入口（输入别名已在 validator 归一到规范字段）。
    @property
    def agent_no(self) -> str | None:
        return self.agent

    @property
    def agent_code(self) -> str | None:
        return self.agent

    @property
    def receiver_agent(self) -> str | None:
        return self.agent

    @property
    def segment(self) -> "SegmentIn | None":
        if self.first_ticket is None or self.last_ticket is None:
            return None
        return SegmentIn(
            first_ticket=self.first_ticket, last_ticket=self.last_ticket
        )


# 常见命名的模型别名，避免直接 import 具体类名时落空。
AgentTransferCreate = TransferCreate
TransferOrderCreate = TransferCreate
TransferRequest = TransferCreate
HandoverCreate = TransferCreate
AgentSplitCreate = TransferCreate
SplitTransferCreate = TransferCreate
