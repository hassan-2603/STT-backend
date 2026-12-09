"""
Isolated REST API routes for the NIFTY 390 -> 800 Fixed-Target Averaging Strategy.
Completely separate from manual trading and from the 40%-target auto module.
"""

from typing import Literal, Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import BrokerAuthError
from app.database.session import get_db
from app.strategies.nifty_390_800.engine import nifty_390_800_engine

router = APIRouter(prefix="/api/v1/nifty-390-800", tags=["nifty-390-800"])


class N390800ConfigPatch(BaseModel):
    base_quantity: Optional[int] = Field(default=None, ge=1)
    execution_mode: Optional[Literal["PAPER", "LIVE"]] = None
    product: Optional[Literal["NRML", "MIS"]] = None
    freeze_qty_units: Optional[int] = Field(default=None, ge=65, le=10000)
    max_capital_exposure: Optional[float] = Field(default=None, ge=1000.0)
    stale_quote_seconds: Optional[int] = Field(default=None, ge=3, le=120)


class KillSwitchRequest(BaseModel):
    active: bool


class EmergencyFlattenRequest(BaseModel):
    confirm: bool = False


@router.get("/state")
async def get_n390800_state(db: AsyncSession = Depends(get_db)) -> dict:
    return await nifty_390_800_engine.get_dashboard_state(db)


@router.put("/config")
async def put_n390800_config(
    payload: N390800ConfigPatch,
    db: AsyncSession = Depends(get_db),
) -> dict:
    try:
        await nifty_390_800_engine.update_config(
            db,
            base_quantity=payload.base_quantity,
            execution_mode=payload.execution_mode,
            product=payload.product,
            freeze_qty_units=payload.freeze_qty_units,
            max_capital_exposure=payload.max_capital_exposure,
            stale_quote_seconds=payload.stale_quote_seconds,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return await nifty_390_800_engine.get_dashboard_state(db)


@router.post("/start")
async def post_n390800_start(db: AsyncSession = Depends(get_db)) -> dict:
    try:
        await nifty_390_800_engine.set_enabled(db, True)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return await nifty_390_800_engine.get_dashboard_state(db)


@router.post("/stop")
async def post_n390800_stop(db: AsyncSession = Depends(get_db)) -> dict:
    await nifty_390_800_engine.set_enabled(db, False)
    return await nifty_390_800_engine.get_dashboard_state(db)


@router.post("/kill-switch")
async def post_n390800_kill_switch(
    payload: KillSwitchRequest,
    db: AsyncSession = Depends(get_db),
) -> dict:
    if payload.active:
        result = await nifty_390_800_engine.activate_kill_switch(db)
        return {"result": result, "state": await nifty_390_800_engine.get_dashboard_state(db)}
    await nifty_390_800_engine.deactivate_kill_switch(db)
    return {"result": {"kill_switch_active": False}, "state": await nifty_390_800_engine.get_dashboard_state(db)}


@router.post("/emergency-flatten")
async def post_n390800_emergency_flatten(
    payload: EmergencyFlattenRequest,
    db: AsyncSession = Depends(get_db),
) -> dict:
    if not payload.confirm:
        raise HTTPException(status_code=400, detail="Explicit confirmation (confirm=true) is required for emergency flatten.")
    result = await nifty_390_800_engine.emergency_flatten(db)
    return {"result": result, "state": await nifty_390_800_engine.get_dashboard_state(db)}


class StrategyAccountConnectRequest(BaseModel):
    user_id: str = Field(min_length=2)
    password: str = Field(min_length=1)
    factor2: Optional[str] = None
    totp_secret: Optional[str] = None
    vendor_code: str = Field(min_length=2)
    api_secret: str = Field(min_length=2)
    imei: Optional[str] = None


@router.post("/connect-account")
async def post_n390800_connect_account(
    payload: StrategyAccountConnectRequest,
    db: AsyncSession = Depends(get_db),
) -> dict:
    try:
        info = await nifty_390_800_engine.connect_account(
            db,
            user_id=payload.user_id,
            password=payload.password,
            factor2=payload.factor2,
            totp_secret=payload.totp_secret,
            vendor_code=payload.vendor_code,
            api_secret=payload.api_secret,
            imei=payload.imei,
        )
    except BrokerAuthError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"account": info, "state": await nifty_390_800_engine.get_dashboard_state(db)}


@router.post("/use-main-account")
async def post_n390800_use_main_account(db: AsyncSession = Depends(get_db)) -> dict:
    try:
        info = await nifty_390_800_engine.use_main_account(db)
    except BrokerAuthError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"account": info, "state": await nifty_390_800_engine.get_dashboard_state(db)}


@router.post("/disconnect-account")
async def post_n390800_disconnect_account(db: AsyncSession = Depends(get_db)) -> dict:
    await nifty_390_800_engine.disconnect_account(db)
    return {"state": await nifty_390_800_engine.get_dashboard_state(db)}


@router.post("/reconcile")
async def post_n390800_reconcile(db: AsyncSession = Depends(get_db)) -> dict:
    report = await nifty_390_800_engine.reconcile_with_broker(db)
    return {"reconciliation": report, "state": await nifty_390_800_engine.get_dashboard_state(db)}
