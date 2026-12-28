"""Command line entry point for the Rithmic WebSocket probe demo."""

from __future__ import annotations

import argparse
import asyncio
import getpass
import os
import sys
from pathlib import Path

from websockets.exceptions import WebSocketException

from .client import (
    DEFAULT_URI,
    MarketProbeResult,
    RithmicError,
    default_cafile,
    list_systems,
    probe_market_data,
)
from . import protocol as p


def _load_dotenv() -> None:
    """Minimal .env loader (does not override existing environment vars)."""
    candidates = [Path.cwd() / ".env", Path(__file__).resolve().parents[2] / ".env"]
    seen: set[Path] = set()
    for path in candidates:
        path = path.resolve()
        if path in seen or not path.is_file():
            continue
        seen.add(path)
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if key:
                os.environ.setdefault(key, value)


def _cafile_arg(value: str | None) -> Path | None:
    if not value:
        return default_cafile()
    return Path(value).expanduser()


def _cmd_systems(args: argparse.Namespace) -> int:
    try:
        rp = asyncio.run(
            list_systems(
                args.uri,
                cafile=_cafile_arg(args.cafile),
                insecure=args.insecure,
                timeout=args.timeout,
            )
        )
    except (RithmicError, TimeoutError, OSError, WebSocketException) as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1

    codes = list(rp.rp_code)
    if not (len(codes) == 1 and codes[0] == "0"):
        print(f"FAILED: rp_code={codes} user_msg={list(rp.user_msg)}", file=sys.stderr)
        return 1

    print()
    print("Available Rithmic systems")
    print("=========================")
    has_aq = list(rp.has_aggregated_quotes)
    for i, name in enumerate(rp.system_name):
        flag = has_aq[i] if i < len(has_aq) else None
        suffix = "" if flag is None else f"  aggregated_quotes={flag}"
        print(f"  {name}{suffix}")
    return 0


def _summary(result: MarketProbeResult) -> str:
    lines = [
        "",
        "Probe summary",
        "=============",
        f"  connection                     : {'OK' if result.connected else 'FAILED'}",
        f"  login                          : {'OK' if result.login_ok else 'FAILED'}",
        f"  heartbeat interval             : {result.heartbeat_interval}s",
        f"  subscribe ack                  : {'OK' if result.subscribe_ok else 'FAILED'}"
        + (f" rp_code={result.subscribe_rp_code}" if result.subscribe_rp_code else ""),
        f"  LastTrade messages             : {result.last_trade_messages}",
        f"  BestBidOffer messages          : {result.bbo_messages}",
        f"  other messages                 : {result.other_messages}",
        f"  observed duration              : {result.duration:.1f}s",
        f"  graceful cleanup               : {'OK' if result.cleanup_ok else 'WARN'}",
    ]
    if result.close_reason:
        lines.append(f"  connection closed              : {result.close_reason}")
    if result.market_data_received:
        lines.append("  verdict                        : PASS - market data received")
    else:
        lines.append(
            "  verdict                        : FAIL - connected, but no LastTrade/BBO "
            "messages received in the window"
        )
    return "\n".join(lines)


def _cmd_market(args: argparse.Namespace) -> int:
    system_name = args.system or ""
    user = args.user or ""
    password = args.password or ""
    exchange = args.exchange or ""
    symbol = args.symbol or ""

    missing = [
        name
        for name, value in [
            ("--system (RITHMIC_SYSTEM)", system_name),
            ("--user (RITHMIC_USER)", user),
            ("--exchange (RITHMIC_EXCHANGE)", exchange),
            ("--symbol (RITHMIC_SYMBOL)", symbol),
        ]
        if not value
    ]
    if not password:
        if sys.stdin.isatty() and not missing:
            password = getpass.getpass("Rithmic password: ")
        else:
            missing.append("--password (RITHMIC_PASSWORD)")
    if missing:
        print("Missing required arguments:", ", ".join(missing), file=sys.stderr)
        return 2

    try:
        result = asyncio.run(
            probe_market_data(
                uri=args.uri,
                system_name=system_name,
                user=user,
                password=password,
                exchange=exchange,
                symbol=symbol,
                duration=args.duration,
                cafile=_cafile_arg(args.cafile),
                insecure=args.insecure,
                print_limit=args.print_limit,
                verbose=args.verbose,
            )
        )
    except (RithmicError, TimeoutError, OSError, WebSocketException) as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1

    print(_summary(result))
    return 0 if result.market_data_received else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="rithmic-demo",
        description="Probe Rithmic R|Protocol API over WebSocket (protobuf binary frames).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def add_common(sp: argparse.ArgumentParser) -> None:
        sp.add_argument(
            "--uri",
            default=os.getenv("RITHMIC_URI", DEFAULT_URI),
            help=f"WebSocket endpoint (default: {DEFAULT_URI})",
        )
        sp.add_argument(
            "--cafile",
            default=os.getenv("RITHMIC_CAFILE"),
            help="CA bundle (default: RProtocolAPI/etc/rithmic_ssl_cert_auth_params)",
        )
        sp.add_argument(
            "--insecure",
            action="store_true",
            help="skip TLS certificate verification (debug only)",
        )

    sp_sys = sub.add_parser(
        "systems",
        help="Step 1 only: list Rithmic system names (no credentials needed)",
    )
    add_common(sp_sys)
    sp_sys.add_argument("--timeout", type=float, default=15.0)
    sp_sys.set_defaults(func=_cmd_systems)

    sp_market = sub.add_parser(
        "market",
        help="Login (Ticker Plant), subscribe LAST_TRADE+BBO, print and summarize",
    )
    add_common(sp_market)
    sp_market.add_argument("--system", default=os.getenv("RITHMIC_SYSTEM"))
    sp_market.add_argument("--user", default=os.getenv("RITHMIC_USER"))
    sp_market.add_argument("--password", default=os.getenv("RITHMIC_PASSWORD"))
    sp_market.add_argument("--exchange", default=os.getenv("RITHMIC_EXCHANGE"))
    sp_market.add_argument("--symbol", default=os.getenv("RITHMIC_SYMBOL"))
    sp_market.add_argument(
        "--duration", type=float, default=15.0, help="seconds to collect data"
    )
    sp_market.add_argument(
        "--print-limit", type=int, default=20, help="max data messages to print"
    )
    sp_market.add_argument("--verbose", action="store_true")
    sp_market.set_defaults(func=_cmd_market)
    return parser


def main(argv: list[str] | None = None) -> int:
    _load_dotenv()
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except KeyboardInterrupt:
        print("\ninterrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
