"""
Telegram alert sender for wallet_intelligence.

Usage (standalone test):
    python3 services/telegram_alerts.py --test
"""

import asyncio
import argparse
from datetime import datetime, timezone

import aiohttp

from utils.config import TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
from utils.logger import get_logger
from pathlib import Path

log = get_logger("telegram_alerts", Path("/var/log/wallet_intelligence"))

TELEGRAM_API = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}"


def _short_addr(address: str) -> str:
    return f"{address[:4]}...{address[-4:]}"


def _pnl_emoji(pnl: float | None) -> str:
    if pnl is None:
        return ""
    return "🟢" if pnl >= 0 else "🔴"


async def send_smart_wallet_alert(
    session: aiohttp.ClientSession,
    *,
    wallet_address: str,
    wallet_score: float,
    token_mint: str,
    token_symbol: str | None,
    sol_amount: float,
    pnl_sol_30d: float | None = None,
    pnl_usd_30d: float | None = None,
    win_rate: float | None = None,
) -> int | None:
    """
    Send a Pump.fun buy alert to Telegram.
    Returns the Telegram message_id or None on failure.
    """
    sym = token_symbol or "UNKNOWN"
    short_wallet = _short_addr(wallet_address)
    dexscreener_link = f"https://dexscreener.com/solana/{token_mint}"

    pnl_line = ""
    if pnl_sol_30d is not None:
        emoji = _pnl_emoji(pnl_sol_30d)
        pnl_usd_str = f" (${pnl_usd_30d:+,.0f})" if pnl_usd_30d is not None else ""
        pnl_line = f"\n💰 PnL 30d: {emoji} {pnl_sol_30d:+.2f} SOL{pnl_usd_str}"

    wr_line = ""
    if win_rate is not None:
        wr_line = f"\n🎯 Win rate: {win_rate*100:.1f}%"

    msg = (
        f"🚨 <b>SMART WALLET ALERT</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"👛 Wallet: <code>{short_wallet}</code>\n"
        f"⭐ Score: <b>{wallet_score:.0f}/100</b>"
        f"{wr_line}"
        f"{pnl_line}\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"🪙 Token: <b>${sym}</b>\n"
        f"📋 CA: <code>{token_mint}</code>\n"
        f"💸 Compró: <b>{sol_amount:.3f} SOL</b>\n"
        f"🔗 <a href='{dexscreener_link}'>Ver en DexScreener</a>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"🕐 {datetime.now(timezone.utc).strftime('%H:%M:%S UTC')}"
    )

    try:
        async with session.post(
            f"{TELEGRAM_API}/sendMessage",
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": msg,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            data = await resp.json()
            if data.get("ok"):
                msg_id = data["result"]["message_id"]
                log.info("Alert sent for %s | token %s | msg_id=%s", short_wallet, sym, msg_id)
                return msg_id
            else:
                log.error("Telegram error: %s", data)
                return None
    except Exception as exc:
        log.error("Failed to send Telegram alert: %s", exc)
        return None


async def _test_alert() -> None:
    async with aiohttp.ClientSession() as session:
        msg_id = await send_smart_wallet_alert(
            session,
            wallet_address="AbCdEfGhIjKlMnOpQrStUvWxYz123456789ABCDEF",
            wallet_score=87.5,
            token_mint="So11111111111111111111111111111111111111112",
            token_symbol="TEST",
            sol_amount=2.5,
            pnl_sol_30d=14.32,
            pnl_usd_30d=2100.0,
            win_rate=0.72,
        )
        if msg_id:
            print(f"Test alert sent successfully. Message ID: {msg_id}")
        else:
            print("Failed to send test alert — check TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Telegram alerts module")
    parser.add_argument("--test", action="store_true", help="Send a test alert")
    args = parser.parse_args()
    if args.test:
        asyncio.run(_test_alert())
    else:
        parser.print_help()
