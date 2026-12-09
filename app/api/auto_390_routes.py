"""
Isolated REST API endpoints for the Automated NIFTY 390 Averaging Strategy.
Completely separate from existing manual trading routes.
"""

from typing import Literal, Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import BrokerAuthError
from app.database.session import get_db
from app.strategies.nifty_390_auto.engine import nifty_390_auto_engine

router = APIRouter(prefix="/api/v1/auto-390", tags=["nifty-390-auto"])


class Auto390ConfigPatch(BaseModel):
    base_lots: Optional[int] = Field(default=None, ge=1, le=5000)
    execution_mode: Optional[Literal["PAPER", "LIVE"]] = None
    product: Optional[Literal["NRML", "MIS"]] = None
    freeze_qty_units: Optional[int] = Field(default=None, ge=65, le=10000)
    target_exit_cushion: Optional[float] = Field(default=None, ge=0.0, le=10.0)
    averaging_buffer: Optional[float] = Field(default=None, ge=0.0, le=25.0)


@router.get("/state")
async def get_auto390_state(db: AsyncSession = Depends(get_db)) -> dict:
    return await nifty_390_auto_engine.get_state_snapshot(db)


@router.put("/config")
async def put_auto390_config(
    payload: Auto390ConfigPatch,
    db: AsyncSession = Depends(get_db),
) -> dict:
    await nifty_390_auto_engine.update_config(
        db,
        base_lots=payload.base_lots,
        execution_mode=payload.execution_mode,
        product=payload.product,
        freeze_qty_units=payload.freeze_qty_units,
        target_exit_cushion=payload.target_exit_cushion,
        averaging_buffer=payload.averaging_buffer,
    )
    return await nifty_390_auto_engine.get_state_snapshot(db)


@router.post("/start")
async def post_auto390_start(db: AsyncSession = Depends(get_db)) -> dict:
    try:
        await nifty_390_auto_engine.set_enabled(db, True)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return await nifty_390_auto_engine.get_state_snapshot(db)


@router.post("/stop")
async def post_auto390_stop(db: AsyncSession = Depends(get_db)) -> dict:
    await nifty_390_auto_engine.set_enabled(db, False)
    return await nifty_390_auto_engine.get_state_snapshot(db)


class StrategyAccountConnectRequest(BaseModel):
    user_id: str = Field(min_length=2)
    password: str = Field(min_length=1)
    factor2: Optional[str] = None
    totp_secret: Optional[str] = None
    vendor_code: str = Field(min_length=2)
    api_secret: str = Field(min_length=2)
    imei: Optional[str] = None


@router.post("/connect-account")
async def post_auto390_connect_account(
    payload: StrategyAccountConnectRequest,
    db: AsyncSession = Depends(get_db),
) -> dict:
    try:
        info = await nifty_390_auto_engine.connect_account(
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
    return {"account": info, "state": await nifty_390_auto_engine.get_state_snapshot(db)}


@router.post("/use-main-account")
async def post_auto390_use_main_account(db: AsyncSession = Depends(get_db)) -> dict:
    try:
        info = await nifty_390_auto_engine.use_main_account(db)
    except BrokerAuthError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"account": info, "state": await nifty_390_auto_engine.get_state_snapshot(db)}


@router.post("/disconnect-account")
async def post_auto390_disconnect_account(db: AsyncSession = Depends(get_db)) -> dict:
    await nifty_390_auto_engine.disconnect_account(db)
    return {"state": await nifty_390_auto_engine.get_state_snapshot(db)}


@router.post("/reconcile")
async def post_auto390_reconcile(db: AsyncSession = Depends(get_db)) -> dict:
    report = await nifty_390_auto_engine.reconcile_with_broker(db)
    snapshot = await nifty_390_auto_engine.get_state_snapshot(db)
    return {"reconciliation": report, "state": snapshot}
