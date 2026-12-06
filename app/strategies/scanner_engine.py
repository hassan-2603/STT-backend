from dataclasses import dataclass
from datetime import date
import time
from typing import Iterable, Optional

from app.brokers.zebu_ws import QuoteStateCache
from app.models.db_models import InstrumentRecord
from app.models.schemas import (
    IndexName,
    OptionType,
    ScannerCellSnapshot,
    ScannerConfigSchema,
)

SCANNER_INDICES: tuple[IndexName, ...] = ("NIFTY", "BANKNIFTY", "SENSEX")
OPTION_TYPES: tuple[OptionType, ...] = ("CE", "PE")


@dataclass
class _SlotState:
    strike: float
    instrument_token: str
    trading_symbol: str
    expiry_date: date
    lot_size: int
    last_in_band_ts: float
    in_band: bool


class ScannerEngine:
    """
    Backend state machine implementing the 390 / 190 / 90 premium scanner
    with configurable buffer and hold-duration semantics driven strictly by
    live broker LTPs from QuoteStateCache.
    """

    def __init__(self, quote_cache: QuoteStateCache) -> None:
        self.quote_cache = quote_cache
        self._slots: dict[str, _SlotState] = {}

    def reset_slots(self) -> None:
        self._slots.clear()

    def evaluate(
        self,
        *,
        config: ScannerConfigSchema,
        expiries_by_index: dict[IndexName, list[date]],
        contracts: Iterable[InstrumentRecord],
        now_ts: Optional[float] = None,
        expiry_index_override: Optional[int] = None,
    ) -> list[ScannerCellSnapshot]:
        now = now_ts if now_ts is not None else time.monotonic()

        # Group option contracts by (underlying, expiry_date, option_type)
        grouped: dict[tuple[str, date, str], list[InstrumentRecord]] = {}
        for contract in contracts:
            if (
                contract.expiry_date is None
                or contract.strike is None
                or contract.option_type not in ("CE", "PE")
            ):
                continue
            key = (contract.underlying.upper(), contract.expiry_date, contract.option_type)
            grouped.setdefault(key, []).append(contract)

        cells: list[ScannerCellSnapshot] = []
        active_exp_idx = (
            config.active_expiry_index
            if expiry_index_override is None
            else expiry_index_override
        )

        for index in SCANNER_INDICES:
            exp_list = expiries_by_index.get(index, [])
            active_expiry = exp_list[active_exp_idx] if active_exp_idx < len(exp_list) else None

            for target_idx, target_val in enumerate(config.targets):
                for side in OPTION_TYPES:
                    slot_key = f"{index}|{active_exp_idx}|{target_idx}|{side}"
                    if active_expiry is None:
                        self._slots.pop(slot_key, None)
                        cells.append(
                            ScannerCellSnapshot(
                                index=index,
                                expiry_index=active_exp_idx,
                                target_index=target_idx,
                                target_value=target_val,
                                option_type=side,
                                status="EMPTY",
                            )
                        )
                        continue

                    candidates = grouped.get((index, active_expiry, side), [])
                    best_contract: Optional[InstrumentRecord] = None
                    best_ltp: Optional[float] = None
                    best_diff = float("inf")

                    for contract in candidates:
                        quote = self.quote_cache.get(contract.exchange, contract.token)
                        if quote is None or quote.ltp is None:
                            continue
                        diff = abs(quote.ltp - target_val)
                        if diff < best_diff:
                            best_diff = diff
                            best_contract = contract
                            best_ltp = quote.ltp

                    slot = self._slots.get(slot_key)
                    held_diff = float("inf")
                    if slot is not None:
                        held_quote = self.quote_cache.get_by_token(slot.instrument_token)
                        held_ltp = held_quote.ltp if held_quote else None
                        if held_ltp is not None and abs(held_ltp - target_val) <= config.buffer:
                            slot.in_band = True
                            slot.last_in_band_ts = now
                            held_diff = abs(held_ltp - target_val)
                        else:
                            slot.in_band = False

                    best_token = (
                        f"{best_contract.exchange}|{best_contract.token}"
                        if best_contract is not None
                        else None
                    )
                    should_switch = (
                        best_contract is not None
                        and best_ltp is not None
                        and best_diff <= config.buffer
                        and (
                            slot is None
                            or not slot.in_band
                            or (best_token != slot.instrument_token and best_diff + 0.05 < held_diff)
                        )
                    )
                    if should_switch and best_contract is not None:
                        slot = _SlotState(
                            strike=float(best_contract.strike or 0.0),
                            instrument_token=f"{best_contract.exchange}|{best_contract.token}",
                            trading_symbol=best_contract.trading_symbol,
                            expiry_date=active_expiry,
                            lot_size=best_contract.lot_size,
                            last_in_band_ts=now,
                            in_band=True,
                        )
                        self._slots[slot_key] = slot

                    if slot is not None and not slot.in_band and (now - slot.last_in_band_ts) > config.hold_seconds:
                        self._slots.pop(slot_key, None)
                        slot = None

                    if slot is None:
                        cells.append(
                            ScannerCellSnapshot(
                                index=index,
                                expiry_index=active_exp_idx,
                                target_index=target_idx,
                                target_value=target_val,
                                option_type=side,
                                status="EMPTY",
                            )
                        )
                    else:
                        live_quote = self.quote_cache.get_by_token(slot.instrument_token)
                        remaining = max(0, int(round(config.hold_seconds - (now - slot.last_in_band_ts))))
                        cells.append(
                            ScannerCellSnapshot(
                                index=index,
                                expiry_index=active_exp_idx,
                                target_index=target_idx,
                                target_value=target_val,
                                option_type=side,
                                status="IN_BUFFER" if slot.in_band else "HELD",
                                strike=slot.strike,
                                instrument_token=slot.instrument_token,
                                trading_symbol=slot.trading_symbol,
                                expiry_date=slot.expiry_date,
                                ltp=live_quote.ltp if live_quote else None,
                                bid=live_quote.bid if live_quote else None,
                                ask=live_quote.ask if live_quote else None,
                                open_interest=live_quote.open_interest if live_quote else None,
                                volume=live_quote.volume if live_quote else None,
                                iv=live_quote.iv if live_quote else None,
                                hold_remaining_sec=0 if slot.in_band else remaining,
                                lot_size=slot.lot_size,
                            )
                        )

        return cells
