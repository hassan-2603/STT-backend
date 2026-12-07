from datetime import date, datetime
from typing import Literal, Optional

from pydantic import BaseModel, Field

IndexName = Literal["NIFTY", "BANKNIFTY", "SENSEX"]
OptionType = Literal["CE", "PE"]
TradingMode = Literal["PAPER", "LIVE"]
CellStatus = Literal["EMPTY", "IN_BUFFER", "HELD"]
DataSourceMode = Literal["auto", "public", "zebu"]
ActiveDataSource = Literal["public_nse_bse", "zebu_mynt", "none"]


class HealthResponse(BaseModel):
    status: str = "ok"
    app_env: str
    trading_mode: TradingMode
    broker_connected: bool
    server_time: datetime


class BrokerStatusResponse(BaseModel):
    broker: str = "zebu_mynt"
    connected: bool = False
    ws_connected: bool = False
    user_id_masked: Optional[str] = None
    token_expires_at: Optional[datetime] = None
    message: str = "Zebu MYNT not connected"


class ZebuLoginRequest(BaseModel):
    user_id: Optional[str] = None
    password: str = Field(min_length=1)
    factor2: Optional[str] = None
    totp_secret: Optional[str] = None
    vendor_code: Optional[str] = None
    api_secret: Optional[str] = None
    imei: Optional[str] = None
    sync_instruments: bool = False
    start_stream: bool = False


class ScannerConfigSchema(BaseModel):
    targets: tuple[float, float, float] = (390.0, 190.0, 90.0)
    buffer: float = Field(default=5.0, ge=0.0)
    hold_seconds: int = Field(default=60, ge=0)
    active_expiry_index: int = Field(default=0, ge=0, le=2)


class ScannerConfigUpdateRequest(BaseModel):
    targets: Optional[tuple[float, float, float]] = None
    buffer: Optional[float] = Field(default=None, ge=0.0)
    hold_seconds: Optional[int] = Field(default=None, ge=0)
    active_expiry_index: Optional[int] = Field(default=None, ge=0, le=2)


class TradingModeResponse(BaseModel):
    mode: TradingMode
    kill_switch_active: bool
    live_allowed: bool


class IndexTickerSnapshot(BaseModel):
    index: IndexName
    spot: Optional[float] = None
    prev_close: Optional[float] = None
    change: Optional[float] = None
    change_pct: Optional[float] = None
    sparkline: list[float] = Field(default_factory=list)


class ExpiryInfo(BaseModel):
    index: IndexName
    expiries: list[date] = Field(default_factory=list)


class ScannerCellSnapshot(BaseModel):
    index: IndexName
    expiry_index: int
    target_index: int
    target_value: float
    option_type: OptionType
    status: CellStatus = "EMPTY"
    strike: Optional[float] = None
    instrument_token: Optional[str] = None
    trading_symbol: Optional[str] = None
    expiry_date: Optional[date] = None
    ltp: Optional[float] = None
    bid: Optional[float] = None
    ask: Optional[float] = None
    open_interest: Optional[int] = None
    volume: Optional[int] = None
    iv: Optional[float] = None
    hold_remaining_sec: int = 0
    lot_size: Optional[int] = None


class OpenPositionSnapshot(BaseModel):
    id: int
    mode: TradingMode
    underlying: IndexName
    instrument_token: str
    trading_symbol: str
    expiry_date: date
    strike: float
    option_type: OptionType
    lots: int
    lot_size: int
    quantity: int
    entry_price: float
    ltp: Optional[float] = None
    target_pct: float
    target_price: float
    unrealized_pnl: Optional[float] = None


class ClosedPositionSnapshot(BaseModel):
    id: int
    mode: TradingMode
    trading_symbol: str
    underlying: IndexName
    strike: float
    option_type: OptionType
    close_reason: str
    realized_pnl: float
    entry_price: Optional[float] = None
    exit_price: Optional[float] = None
    close_pct: Optional[float] = None
    closed_at: datetime


class PnlSummary(BaseModel):
    open_pnl: float = 0.0
    booked_pnl: float = 0.0
    open_count: int = 0


class MarketSourceResponse(BaseModel):
    mode: DataSourceMode
    active_source: ActiveDataSource
    zebu_connected: bool
    public_feed_active: bool = False
    last_public_poll_at: Optional[datetime] = None


class MarketSourceUpdateRequest(BaseModel):
    mode: DataSourceMode


class OptionChainContractSnapshot(BaseModel):
    index: IndexName
    exchange: str
    instrument_token: str
    trading_symbol: str
    expiry_date: date
    strike: float
    option_type: OptionType
    lot_size: int
    ltp: Optional[float] = None
    change: Optional[float] = None
    change_pct: Optional[float] = None
    open_interest: Optional[int] = None
    oi_change: Optional[int] = None
    volume: Optional[int] = None
    iv: Optional[float] = None
    delta: Optional[float] = None
    theta: Optional[float] = None
    bid: Optional[float] = None
    ask: Optional[float] = None
    pcr_oi: Optional[float] = None


class MarketSnapshotResponse(BaseModel):
    server_time: datetime
    broker: BrokerStatusResponse
    source: Optional[MarketSourceResponse] = None
    trading: TradingModeResponse
    config: ScannerConfigSchema
    tickers: list[IndexTickerSnapshot]
    expiries: list[ExpiryInfo]
    scanner_cells: list[ScannerCellSnapshot]
    all_expiry_cells: list[ScannerCellSnapshot] = Field(default_factory=list)
    option_chain: list[OptionChainContractSnapshot] = Field(default_factory=list)
    open_positions: list[OpenPositionSnapshot]
    closed_positions: list[ClosedPositionSnapshot]
    pnl: PnlSummary


class ChartPoint(BaseModel):
    ts: datetime
    ltp: float
    open: Optional[float] = None
    high: Optional[float] = None
    low: Optional[float] = None
    close: Optional[float] = None
    volume: Optional[int] = None


class ChartHistoryResponse(BaseModel):
    instrument_token: str
    label: str
    points: list[ChartPoint] = Field(default_factory=list)


class TradingModeUpdateRequest(BaseModel):
    mode: TradingMode


class PlaceOrderRequest(BaseModel):
    underlying: IndexName
    exchange: str = "NFO"
    instrument_token: str
    trading_symbol: str
    expiry_date: Optional[date] = None
    strike: Optional[float] = None
    option_type: Optional[OptionType] = None
    side: Literal["B", "S", "BUY", "SELL"] = "B"
    product: Literal["M", "I", "NRML", "MIS", "H", "B"] = "M"
    order_type: Literal["MKT", "LMT", "SL-LMT", "SL-MKT", "MARKET", "LIMIT"] = "MKT"
    lots: int = Field(ge=1)
    lot_size: Optional[int] = Field(default=None, ge=1)
    price: float = Field(default=0.0, ge=0.0)
    trigger_price: Optional[float] = Field(default=None, ge=0.0)
    retention: Literal["DAY", "IOC"] = "DAY"
    target_pct: float = Field(default=5.0, ge=0.0)
    idempotency_key: Optional[str] = None


class ModifyOrderRequest(BaseModel):
    exchange: str = "NFO"
    trading_symbol: str
    qty: int = Field(ge=1)
    order_type: Literal["MKT", "LMT", "SL-LMT", "SL-MKT", "MARKET", "LIMIT"] = "LMT"
    price: float = Field(default=0.0, ge=0.0)
    trigger_price: Optional[float] = Field(default=None, ge=0.0)
    lot_size: int = Field(default=1, ge=1)


class SquareOffRequest(BaseModel):
    position_id: Optional[int] = None
    exchange: Optional[str] = None
    tsym: Optional[str] = None
    prd: str = "M"
    netqty: Optional[int] = None
    lot_size: int = Field(default=1, ge=1)
