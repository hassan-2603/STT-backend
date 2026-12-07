from dataclasses import dataclass
import json
import logging
from typing import Any, Optional

import httpx

from app.brokers.zebu_auth import ZebuSession
from app.core.config import Settings, get_settings
from app.core.exceptions import AppError

logger = logging.getLogger(__name__)


def round_to_tick(price: float, tick_size: float = 0.05) -> float:
    ti = tick_size if tick_size > 0 else 0.05
    return round(round(price / ti) * ti, 2)


def _to_float(val: Any, default: float = 0.0) -> float:
    if val is None or val == "":
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def _to_int(val: Any, default: int = 0) -> int:
    if val is None or val == "":
        return default
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return default


@dataclass(frozen=True)
class ZebuOrderResult:
    ok: bool
    norenordno: Optional[str]
    status: str
    rejreason: Optional[str]
    emsg: Optional[str]
    avgprc: Optional[float]
    fillshares: int
    raw: dict[str, Any]


class ZebuOrderClient:
    """
    Dedicated Zebu MYNT (NorenOMS) REST order & portfolio client.
    Reuses the authenticated ZebuSession (`uid`, `actid`, `susertoken`) and
    supports optional static-IP HTTP/HTTPS proxy configuration.
    """

    def __init__(
        self,
        *,
        settings: Optional[Settings] = None,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self.settings = settings or get_settings()
        self._http_client = http_client

    def _proxy_url(self) -> Optional[str]:
        return (self.settings.https_proxy or self.settings.http_proxy or "").strip() or None

    async def _post_noren(
        self,
        endpoint: str,
        payload: dict[str, Any],
        session: ZebuSession,
    ) -> Any:
        url = f"{self.settings.zebu_base_url.rstrip('/')}/{endpoint.lstrip('/')}"
        body = (
            f"jData={json.dumps(payload, separators=(',', ':'))}"
            f"&jKey={session.susertoken}"
        )
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        try:
            if self._http_client is not None:
                res = await self._http_client.post(url, content=body, headers=headers, timeout=15.0)
            else:
                proxy = self._proxy_url()
                async with httpx.AsyncClient(timeout=15.0, proxy=proxy) as client:
                    res = await client.post(url, content=body, headers=headers)
            if res.status_code >= 400:
                # NorenOMS returns HTTP 400 with JSON {"stat": "Not_Ok", "emsg": "..."}
                # for business/validation rejections — return that JSON so the real reason is surfaced.
                try:
                    err_json = res.json()
                    if isinstance(err_json, (dict, list)):
                        logger.warning("Zebu %s returned HTTP %s: %s", endpoint, res.status_code, err_json)
                        return err_json
                except ValueError:
                    pass
                detail = res.text.strip()[:300]
                logger.error("Zebu %s HTTP %s: %s", endpoint, res.status_code, detail)
                raise AppError(
                    f"Zebu {endpoint} rejected (HTTP {res.status_code}): {detail or res.reason_phrase}",
                    status_code=502,
                    code="zebu_order_http_error",
                )
            return res.json()
        except httpx.HTTPError as exc:
            logger.error("Zebu %s HTTP error: %s", endpoint, exc)
            raise AppError(
                f"Zebu {endpoint} request failed: {exc}",
                status_code=502,
                code="zebu_order_http_error",
            ) from exc

    async def place_order(
        self,
        *,
        session: ZebuSession,
        exchange: str,
        tsym: str,
        trantype: str,
        prd: str,
        prctyp: str,
        qty: int,
        lot_size: int = 1,
        prc: float = 0.0,
        trgprc: Optional[float] = None,
        tick_size: float = 0.05,
        ret: str = "DAY",
        remarks: str = "OptionScanner",
        bpprc: Optional[float] = None,
        blprc: Optional[float] = None,
        trailprc: Optional[float] = None,
    ) -> ZebuOrderResult:
        if qty <= 0:
            raise AppError("Order quantity must be positive.", status_code=422, code="invalid_quantity")
        if lot_size > 1 and qty % lot_size != 0:
            raise AppError(
                f"Quantity {qty} must be an exact multiple of lot size {lot_size}.",
                status_code=422,
                code="invalid_lot_multiple",
            )

        norm_prctyp = prctyp.upper()
        formatted_prc = "0" if norm_prctyp in ("MKT", "SL-MKT") else f"{round_to_tick(prc, tick_size):.2f}"
        payload: dict[str, Any] = {
            "uid": session.user_id,
            "actid": session.account_id,
            "exch": exchange.upper(),
            "tsym": tsym,
            "qty": str(qty),
            "prc": formatted_prc,
            "dscqty": "0",
            "prd": prd.upper(),
            "trantype": trantype.upper(),
            "prctyp": norm_prctyp,
            "ret": ret.upper(),
            "ordersource": "API",
            "remarks": remarks,
        }
        if trgprc is not None and norm_prctyp in ("SL-LMT", "SL-MKT"):
            payload["trgprc"] = f"{round_to_tick(trgprc, tick_size):.2f}"
        if bpprc is not None:
            payload["bpprc"] = f"{round_to_tick(bpprc, tick_size):.2f}"
        if blprc is not None:
            payload["blprc"] = f"{round_to_tick(blprc, tick_size):.2f}"
        if trailprc is not None:
            payload["trailprc"] = f"{round_to_tick(trailprc, tick_size):.2f}"

        raw = await self._post_noren("PlaceOrder", payload, session)
        if not isinstance(raw, dict):
            raw = {"stat": "Not_Ok", "emsg": "Unexpected Zebu PlaceOrder response"}

        if raw.get("stat") != "Ok" or not raw.get("norenordno"):
            emsg = str(raw.get("emsg") or "Order rejected by Zebu MYNT")
            return ZebuOrderResult(
                ok=False,
                norenordno=None,
                status="REJECTED",
                rejreason=emsg,
                emsg=emsg,
                avgprc=None,
                fillshares=0,
                raw=raw,
            )

        norenordno = str(raw["norenordno"])
        # Poll SingleOrdHist once to immediately surface exchange rejections (Static IP, freeze qty, margin)
        status = "SUBMITTED"
        rejreason: Optional[str] = None
        avgprc: Optional[float] = None
        fillshares = 0
        try:
            hist = await self.get_single_order_history(session=session, norenordno=norenordno)
            if hist:
                latest = hist[0]
                status = str(latest.get("status") or status).upper()
                rejreason = latest.get("rejreason") or None
                avg_val = _to_float(latest.get("avgprc"), 0.0)
                avgprc = avg_val if avg_val > 0 else None
                fillshares = _to_int(latest.get("fillshares"), 0)
        except Exception as exc:
            logger.debug("SingleOrdHist check skipped for %s: %s", norenordno, exc)

        ok = status not in ("REJECTED", "CANCELED", "CANCELLED")
        return ZebuOrderResult(
            ok=ok,
            norenordno=norenordno,
            status=status,
            rejreason=rejreason,
            emsg=rejreason,
            avgprc=avgprc,
            fillshares=fillshares,
            raw=raw,
        )

    async def get_single_order_history(
        self,
        *,
        session: ZebuSession,
        norenordno: str,
    ) -> list[dict[str, Any]]:
        payload = {"uid": session.user_id, "norenordno": norenordno}
        raw = await self._post_noren("SingleOrdHist", payload, session)
        return [r for r in raw if isinstance(r, dict)] if isinstance(raw, list) else []

    async def modify_order(
        self,
        *,
        session: ZebuSession,
        norenordno: str,
        exchange: str,
        tsym: str,
        qty: int,
        prctyp: str,
        prc: float = 0.0,
        trgprc: Optional[float] = None,
        lot_size: int = 1,
        tick_size: float = 0.05,
        ret: str = "DAY",
    ) -> ZebuOrderResult:
        if qty <= 0 or (lot_size > 1 and qty % lot_size != 0):
            raise AppError(
                f"Quantity {qty} must be a positive multiple of lot size {lot_size}.",
                status_code=422,
                code="invalid_lot_multiple",
            )
        norm_prctyp = prctyp.upper()
        payload: dict[str, Any] = {
            "uid": session.user_id,
            "norenordno": norenordno,
            "exch": exchange.upper(),
            "tsym": tsym,
            "qty": str(qty),
            "prctyp": norm_prctyp,
            "prc": "0" if norm_prctyp in ("MKT", "SL-MKT") else f"{round_to_tick(prc, tick_size):.2f}",
            "ret": ret.upper(),
        }
        if trgprc is not None and norm_prctyp in ("SL-LMT", "SL-MKT"):
            payload["trgprc"] = f"{round_to_tick(trgprc, tick_size):.2f}"

        raw = await self._post_noren("ModifyOrder", payload, session)
        if not isinstance(raw, dict):
            raw = {"stat": "Not_Ok", "emsg": "Unexpected Zebu ModifyOrder response"}

        ok = raw.get("stat") == "Ok"
        emsg = None if ok else str(raw.get("emsg") or "ModifyOrder rejected by Zebu MYNT")
        return ZebuOrderResult(
            ok=ok,
            norenordno=str(raw.get("result") or norenordno),
            status="MODIFIED" if ok else "REJECTED",
            rejreason=emsg,
            emsg=emsg,
            avgprc=None,
            fillshares=0,
            raw=raw,
        )

    async def cancel_order(
        self,
        *,
        session: ZebuSession,
        norenordno: str,
    ) -> ZebuOrderResult:
        payload = {"uid": session.user_id, "norenordno": norenordno}
        raw = await self._post_noren("CancelOrder", payload, session)
        if not isinstance(raw, dict):
            raw = {"stat": "Not_Ok", "emsg": "Unexpected Zebu CancelOrder response"}

        ok = raw.get("stat") == "Ok"
        emsg = None if ok else str(raw.get("emsg") or "CancelOrder rejected by Zebu MYNT")
        return ZebuOrderResult(
            ok=ok,
            norenordno=str(raw.get("result") or norenordno),
            status="CANCELLED" if ok else "REJECTED",
            rejreason=emsg,
            emsg=emsg,
            avgprc=None,
            fillshares=0,
            raw=raw,
        )

    async def get_order_book(self, *, session: ZebuSession) -> list[dict[str, Any]]:
        payload = {"uid": session.user_id}
        raw = await self._post_noren("OrderBook", payload, session)
        if not isinstance(raw, list):
            return []
        normalized: list[dict[str, Any]] = []
        for item in raw:
            if not isinstance(item, dict) or item.get("stat") == "Not_Ok":
                continue
            normalized.append(
                {
                    "norenordno": str(item.get("norenordno") or ""),
                    "tsym": str(item.get("tsym") or ""),
                    "exch": str(item.get("exch") or ""),
                    "trantype": str(item.get("trantype") or ""),
                    "prd": str(item.get("prd") or ""),
                    "prctyp": str(item.get("prctyp") or ""),
                    "qty": _to_int(item.get("qty")),
                    "fillshares": _to_int(item.get("fillshares")),
                    "prc": _to_float(item.get("prc")),
                    "avgprc": _to_float(item.get("avgprc")),
                    "status": str(item.get("status") or "").upper(),
                    "rejreason": str(item.get("rejreason") or "") or None,
                    "norentm": str(item.get("norentm") or ""),
                }
            )
        return normalized

    async def get_trade_book(self, *, session: ZebuSession) -> list[dict[str, Any]]:
        payload = {"uid": session.user_id, "actid": session.account_id}
        raw = await self._post_noren("TradeBook", payload, session)
        if not isinstance(raw, list):
            return []
        normalized: list[dict[str, Any]] = []
        for item in raw:
            if not isinstance(item, dict) or item.get("stat") == "Not_Ok":
                continue
            normalized.append(
                {
                    "norenordno": str(item.get("norenordno") or ""),
                    "flid": str(item.get("flid") or ""),
                    "tsym": str(item.get("tsym") or ""),
                    "exch": str(item.get("exch") or ""),
                    "trantype": str(item.get("trantype") or ""),
                    "prd": str(item.get("prd") or ""),
                    "qty": _to_int(item.get("flqty") or item.get("qty")),
                    "fillprc": _to_float(item.get("flprc") or item.get("avgprc")),
                    "norentm": str(item.get("fltm") or item.get("norentm") or ""),
                }
            )
        return normalized

    async def get_positions(self, *, session: ZebuSession) -> list[dict[str, Any]]:
        payload = {"uid": session.user_id, "actid": session.account_id}
        raw = await self._post_noren("PositionBook", payload, session)
        if not isinstance(raw, list):
            return []
        normalized: list[dict[str, Any]] = []
        for item in raw:
            if not isinstance(item, dict) or item.get("stat") == "Not_Ok":
                continue
            normalized.append(
                {
                    "tsym": str(item.get("tsym") or ""),
                    "exch": str(item.get("exch") or ""),
                    "prd": str(item.get("prd") or ""),
                    "token": str(item.get("token") or ""),
                    "netqty": _to_int(item.get("netqty")),
                    "lot_size": max(1, _to_int(item.get("ls"), 1)),
                    "netavgprc": _to_float(item.get("netavgprc")),
                    "daybuyqty": _to_int(item.get("daybuyqty")),
                    "daysellqty": _to_int(item.get("daysellqty")),
                    "daybuyavgprc": _to_float(item.get("daybuyavgprc") or item.get("totbuyavgprc")),
                    "daysellavgprc": _to_float(item.get("daysellavgprc") or item.get("totsellavgprc")),
                    "lp": _to_float(item.get("lp")),
                    "urmtom": _to_float(item.get("urmtom")),
                    "rpnl": _to_float(item.get("rpnl")),
                }
            )
        return normalized

    async def square_off_position(
        self,
        *,
        session: ZebuSession,
        exchange: str,
        tsym: str,
        prd: str,
        netqty: int,
        lot_size: int = 1,
    ) -> ZebuOrderResult:
        if netqty == 0:
            raise AppError("Position already flat (netqty = 0).", status_code=400, code="position_flat")
        exit_side = "S" if netqty > 0 else "B"
        return await self.place_order(
            session=session,
            exchange=exchange,
            tsym=tsym,
            trantype=exit_side,
            prd=prd,
            prctyp="MKT",
            qty=abs(netqty),
            lot_size=lot_size,
            prc=0.0,
            remarks="SquareOff",
        )

    async def square_off_all(self, *, session: ZebuSession) -> list[ZebuOrderResult]:
        positions = await self.get_positions(session=session)
        results: list[ZebuOrderResult] = []
        for pos in positions:
            netqty = int(pos.get("netqty") or 0)
            if netqty == 0:
                continue
            res = await self.square_off_position(
                session=session,
                exchange=str(pos["exch"]),
                tsym=str(pos["tsym"]),
                prd=str(pos["prd"] or "M"),
                netqty=netqty,
                lot_size=int(pos.get("lot_size") or 1),
            )
            results.append(res)
        return results

    async def get_limits(self, *, session: ZebuSession) -> dict[str, float]:
        payload = {"uid": session.user_id, "actid": session.account_id}
        raw = await self._post_noren("Limits", payload, session)
        if not isinstance(raw, dict) or raw.get("stat") == "Not_Ok":
            return {
                "cash": 0.0,
                "marginused": 0.0,
                "payin": 0.0,
                "payout": 0.0,
                "available_margin": 0.0,
            }
        cash = _to_float(raw.get("cash"))
        payin = _to_float(raw.get("payin"))
        payout = _to_float(raw.get("payout"))
        marginused = _to_float(raw.get("marginused"))
        available = max(0.0, round(cash + payin - payout - marginused, 2))
        return {
            "cash": round(cash, 2),
            "marginused": round(marginused, 2),
            "payin": round(payin, 2),
            "payout": round(payout, 2),
            "available_margin": available,
        }
