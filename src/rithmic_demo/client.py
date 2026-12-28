"""Async WebSocket client/probe for Rithmic market data (Ticker Plant)."""

from __future__ import annotations

import asyncio
import ssl
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from . import protocol as p

DEFAULT_URI = "wss://rituz00100.rithmic.com:443"
LogFn = Callable[[str], None]


class RithmicError(RuntimeError):
    """Raised when the server rejects a request or the protocol fails."""


def default_cafile() -> Path | None:
    """Rithmic's own CA bundle shipped with the R|Protocol API package."""
    root = Path(__file__).resolve().parents[2]
    candidate = root / "RProtocolAPI" / "etc" / "rithmic_ssl_cert_auth_params"
    return candidate if candidate.is_file() else None


def build_ssl_context(uri: str, cafile: Path | None, insecure: bool) -> ssl.SSLContext | None:
    if not uri.lower().startswith("wss://"):
        return None
    if insecure:
        return ssl._create_unverified_context()
    if cafile is None:
        cafile = default_cafile()
    ctx = ssl.create_default_context()
    if cafile is not None:
        ctx.load_verify_locations(cafile=str(cafile))
    return ctx


async def _recv_until(ws: ClientConnection, expected_tid: int, timeout: float) -> bytes:
    """Read frames until a message with ``expected_tid`` arrives."""
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"timed out waiting for template_id={expected_tid}")
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
        except TimeoutError:
            raise TimeoutError(
                f"timed out waiting for template_id={expected_tid}"
            ) from None
        if isinstance(raw, str):
            raw = raw.encode()
        try:
            tid = p.decode_template_id(raw)
        except Exception:  # noqa: BLE001 - garbage frame, keep reading
            continue
        if tid == expected_tid:
            return raw


async def list_systems(
    uri: str = DEFAULT_URI,
    *,
    cafile: Path | None = None,
    insecure: bool = False,
    timeout: float = 15.0,
    log: LogFn = print,
):
    """Step 1: ask the gateway for available Rithmic system names (no login).

    Note: the server typically closes the connection after answering this
    request, so it is done on a dedicated connection.
    """
    ctx = build_ssl_context(uri, cafile, insecure)
    log(f"connecting to {uri} ...")
    try:
        async with connect(
            uri,
            ssl=ctx,
            open_timeout=timeout,
            ping_interval=20,
            ping_timeout=20,
            max_size=None,
        ) as ws:
            log("connected (TLS handshake + WebSocket upgrade OK)")
            await ws.send(p.build_request_system_info())
            log(f"sent RequestRithmicSystemInfo (template_id={p.T_SYSTEM_INFO_REQUEST})")
            raw = await _recv_until(ws, p.T_SYSTEM_INFO_RESPONSE, timeout)
    except (OSError, ssl.SSLError) as exc:
        raise RithmicError(f"connection/TLS failed: {exc}") from exc

    rp = p.parse_response_system_info(raw)
    codes = list(rp.rp_code)
    ok = len(codes) == 1 and codes[0] == "0"
    if ok:
        log(f"rp_code=0 OK, {len(rp.system_name)} systems available")
    else:
        log(f"rp_code={codes} (request failed)")
    return rp


@dataclass
class MarketProbeResult:
    connected: bool = False
    login_ok: bool = False
    heartbeat_interval: float = 5.0
    subscribe_ack_received: bool = False
    subscribe_ok: bool = False
    subscribe_rp_code: list[str] = field(default_factory=list)
    last_trade_messages: int = 0
    bbo_messages: int = 0
    other_messages: int = 0
    printed: int = 0
    duration: float = 0.0
    cleanup_ok: bool = False
    close_reason: str | None = None

    @property
    def market_data_received(self) -> bool:
        return (self.last_trade_messages + self.bbo_messages) > 0


def _utc_time(ssboe: int | None, usecs: int | None) -> str:
    if not ssboe:
        return "-"
    ts = datetime.fromtimestamp(ssboe + (usecs or 0) / 1_000_000, tz=timezone.utc)
    return ts.strftime("%H:%M:%S.%f")[:-3]


def _print_last_trade(msg, log: LogFn) -> None:
    has_trade = bool(msg.presence_bits & 1) or msg.HasField("trade_price")
    price = f"{msg.trade_price:.4f}".rstrip("0").rstrip(".") if has_trade else "-"
    aggressor = {
        1: "BUY",
        2: "SELL",
    }.get(msg.aggressor, "-")
    snapshot = " snapshot" if msg.is_snapshot else ""
    size = msg.trade_size_64 if msg.trade_size_64 else msg.trade_size
    log(
        f"[LastTrade]{snapshot} {msg.symbol}@{msg.exchange} "
        f"price={price} size={size} volume={msg.volume} aggressor={aggressor} "
        f"ts={_utc_time(msg.ssboe, msg.usecs)}"
    )


def _fmt_price(value: float, present: bool) -> str:
    if not present:
        return "-"
    return f"{value:.4f}".rstrip("0").rstrip(".")


def _print_bbo(msg, log: LogFn) -> None:
    has_bid = bool(msg.presence_bits & 1) or msg.HasField("bid_price")
    has_ask = bool(msg.presence_bits & 2) or msg.HasField("ask_price")
    bid_size = msg.bid_size_64 or msg.bid_size
    ask_size = msg.ask_size_64 or msg.ask_size
    snapshot = " snapshot" if msg.is_snapshot else ""
    log(
        f"[BestBidOffer]{snapshot} {msg.symbol}@{msg.exchange} "
        f"bid={_fmt_price(msg.bid_price, has_bid)}x{bid_size} "
        f"ask={_fmt_price(msg.ask_price, has_ask)}x{ask_size} "
        f"ts={_utc_time(msg.ssboe, msg.usecs)}"
    )


async def _send_heartbeat(ws: ClientConnection, log: LogFn) -> None:
    await ws.send(p.build_request_heartbeat())
    log(f"sent RequestHeartbeat (template_id={p.T_HEARTBEAT_REQUEST})")


async def probe_market_data(
    *,
    uri: str,
    system_name: str,
    user: str,
    password: str,
    exchange: str,
    symbol: str,
    duration: float,
    cafile: Path | None = None,
    insecure: bool = False,
    print_limit: int = 20,
    verbose: bool = False,
    log: LogFn = print,
) -> MarketProbeResult:
    """Login (Ticker Plant), subscribe LAST_TRADE+BBO, collect for ``duration``."""
    result = MarketProbeResult()
    ctx = build_ssl_context(uri, cafile, insecure)
    log(f"connecting to {uri} ...")

    async with connect(
        uri,
        ssl=ctx,
        open_timeout=15,
        ping_interval=20,
        ping_timeout=20,
        max_size=None,
    ) as ws:
        result.connected = True
        log("connected (TLS handshake + WebSocket upgrade OK)")

        heartbeat_interval: float = 5.0
        try:
            # --- Login ---------------------------------------------------
            await ws.send(
                p.build_request_login(
                    system_name=system_name, user=user, password=password
                )
            )
            log(
                f"sent RequestLogin (template_id={p.T_LOGIN_REQUEST}, "
                f"system={system_name}, infra_type=TICKER_PLANT, user={user})"
            )
            raw = await _recv_until(ws, p.T_LOGIN_RESPONSE, 15.0)
            rp = p.parse_response_login(raw)
            codes = list(rp.rp_code)
            if not (len(codes) == 1 and codes[0] == "0"):
                raise RithmicError(
                    f"login rejected: rp_code={codes} user_msg={list(rp.user_msg)}"
                )
            result.login_ok = True
            if rp.HasField("heartbeat_interval") and rp.heartbeat_interval > 0:
                heartbeat_interval = float(rp.heartbeat_interval)
            result.heartbeat_interval = heartbeat_interval
            log(
                "login OK: "
                f"fcm_id={rp.fcm_id} ib_id={rp.ib_id} "
                f"unique_user_id={rp.unique_user_id} "
                f"heartbeat_interval={heartbeat_interval}s"
            )

            # --- Subscribe ----------------------------------------------
            await ws.send(
                p.build_request_market_data_update(
                    exchange=exchange, symbol=symbol, subscribe=True
                )
            )
            log(
                f"sent RequestMarketDataUpdate SUBSCRIBE "
                f"(template_id={p.T_MARKET_DATA_UPDATE_REQUEST}, "
                f"symbol={symbol}, exchange={exchange}, "
                "update_bits=LAST_TRADE|BBO)"
            )

            # --- Consume ------------------------------------------------
            loop = asyncio.get_running_loop()
            started = loop.time()
            deadline = started + duration
            next_heartbeat = loop.time() + heartbeat_interval
            await _send_heartbeat(ws, log)

            while True:
                now = loop.time()
                if now >= deadline:
                    break
                wait_timeout = max(0.0, min(next_heartbeat, deadline) - now)
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=wait_timeout)
                except TimeoutError:
                    if loop.time() >= deadline:
                        break
                    if loop.time() >= next_heartbeat:
                        await _send_heartbeat(ws, log)
                        next_heartbeat = loop.time() + heartbeat_interval
                    continue
                except ConnectionClosed as exc:
                    result.close_reason = str(exc)
                    log(f"connection closed by server: {exc}")
                    break

                if isinstance(raw, str):
                    raw = raw.encode()
                try:
                    tid = p.decode_template_id(raw)
                except Exception as exc:  # noqa: BLE001
                    result.other_messages += 1
                    log(f"undecodable frame ({len(raw)} bytes): {exc}")
                    continue

                next_heartbeat = loop.time() + heartbeat_interval

                if tid == p.T_LAST_TRADE:
                    msg = p.parse_last_trade(raw)
                    result.last_trade_messages += 1
                    if result.printed < print_limit:
                        _print_last_trade(msg, log)
                        result.printed += 1
                elif tid == p.T_BEST_BID_OFFER:
                    msg = p.parse_best_bid_offer(raw)
                    result.bbo_messages += 1
                    if result.printed < print_limit:
                        _print_bbo(msg, log)
                        result.printed += 1
                elif tid == p.T_MARKET_DATA_UPDATE_RESPONSE:
                    ack = p.parse_response_market_data_update(raw)
                    result.subscribe_ack_received = True
                    result.subscribe_rp_code = list(ack.rp_code)
                    result.subscribe_ok = (
                        len(result.subscribe_rp_code) == 1
                        and result.subscribe_rp_code[0] == "0"
                    )
                    log(
                        f"[MarketDataUpdateResponse] rp_code={result.subscribe_rp_code} "
                        f"user_msg={list(ack.user_msg)}"
                    )
                elif tid == p.T_HEARTBEAT_RESPONSE:
                    if verbose:
                        log("[ResponseHeartbeat]")
                elif tid == p.T_LOGOUT_RESPONSE:
                    log("[ResponseLogout]")
                elif tid == p.T_FORCED_LOGOUT:
                    log("server sent ForcedLogout (template_id=77)")
                    result.close_reason = "forced logout"
                    break
                elif tid == p.T_REJECT:
                    log(f"server sent Reject (template_id=75), {len(raw)} bytes")
                    result.other_messages += 1
                else:
                    result.other_messages += 1
                    log(
                        f"unhandled template_id={tid} "
                        f"({p.TEMPLATE_NAMES.get(tid, 'unknown')}), {len(raw)} bytes"
                    )

            result.duration = loop.time() - started

        finally:
            # --- Graceful cleanup --------------------------------------
            try:
                if ws.state.name == "OPEN":
                    await ws.send(
                        p.build_request_market_data_update(
                            exchange=exchange, symbol=symbol, subscribe=False
                        )
                    )
                    await ws.send(p.build_request_logout())
                    log("sent UNSUBSCRIBE + RequestLogout")
                    try:
                        await _recv_until(ws, p.T_LOGOUT_RESPONSE, 2.0)
                    except Exception:  # noqa: BLE001 - best effort
                        pass
                    await ws.close(1000, "probe finished")
                result.cleanup_ok = True
            except Exception as exc:  # noqa: BLE001 - don't mask the main result
                log(f"cleanup warning: {exc}")

    return result
