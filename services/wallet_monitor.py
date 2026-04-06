"""
wallet_monitor.py — Real-time WebSocket monitor for smart wallets.

Connects to Helius WebSocket, subscribes to all smart wallet addresses,
and fires Telegram alerts when a Pump.fun buy is detected.

Run:
    python3 services/wallet_monitor.py
"""

import asyncio
import json
import signal
import sys
from datetime import datetime, timezone
from pathlib import Path

import aiohttp
import asyncpg
import websockets
from websockets.exceptions import ConnectionClosed

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from utils.config import (
    HELIUS_WS_URL,
    HELIUS_API_KEY,
    HELIUS_ENHANCED_URL,
    SMART_WALLET_SCORE_THRESHOLD,
    DB_DSN,
)
from utils.db import get_pool, close_pool, get_smart_wallets, upsert_wallet, save_trade
from utils.logger import get_logger
from services.telegram_alerts import send_smart_wallet_alert

LOG_DIR = Path("/var/log/wallet_intelligence")
log = get_logger("wallet_monitor", LOG_DIR)

PUMP_FUN_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
RECONNECT_DELAY = 5       # seconds before reconnect
SUBSCRIPTION_BATCH = 100  # wallets per WS subscription message
WALLET_REFRESH_INTERVAL = 300  # seconds between smart-wallet list refresh


# ── Subscription management ───────────────────────────────────────────────────

class SubscriptionManager:
    """Tracks subscription IDs ↔ wallet addresses."""

    def __init__(self) -> None:
        self._sub_to_wallet: dict[int, str] = {}
        self._wallet_to_sub: dict[str, int] = {}
        self._pending: dict[int, str] = {}   # req_id → wallet
        self._req_counter = 1

    def next_req_id(self) -> int:
        rid = self._req_counter
        self._req_counter += 1
        return rid

    def register_pending(self, req_id: int, wallet: str) -> None:
        self._pending[req_id] = wallet

    def confirm_subscription(self, req_id: int, sub_id: int) -> None:
        wallet = self._pending.pop(req_id, None)
        if wallet:
            self._sub_to_wallet[sub_id] = wallet
            self._wallet_to_sub[wallet] = sub_id

    def get_wallet(self, sub_id: int) -> str | None:
        return self._sub_to_wallet.get(sub_id)

    def clear(self) -> None:
        self._sub_to_wallet.clear()
        self._wallet_to_sub.clear()
        self._pending.clear()


# ── Transaction parser ────────────────────────────────────────────────────────

def is_pump_fun_buy(tx_notification: dict, wallet: str) -> tuple[bool, dict]:
    """
    Inspect a logsNotification payload.
    Returns (is_buy, info_dict).
    """
    value = tx_notification.get("params", {}).get("result", {}).get("value", {})
    logs: list[str] = value.get("logs", [])
    signature = value.get("signature", "")

    is_pump = any(PUMP_FUN_PROGRAM in log for log in logs)
    is_buy_log = any("buy" in log.lower() for log in logs)

    return (is_pump and is_buy_log), {
        "signature": signature,
        "logs": logs,
    }


async def fetch_parsed_tx(
    session: aiohttp.ClientSession,
    signature: str,
) -> dict | None:
    """Fetch full parsed transaction from Helius Enhanced API."""
    url = f"{HELIUS_ENHANCED_URL}/transactions"
    params = {"api-key": HELIUS_API_KEY}
    try:
        async with session.post(
            url,
            params=params,
            json={"transactions": [signature]},
            timeout=aiohttp.ClientTimeout(total=15),
        ) as resp:
            if resp.status != 200:
                return None
            data = await resp.json(content_type=None)
            return data[0] if data else None
    except Exception as exc:
        log.debug("fetch_parsed_tx(%s): %s", signature[:12], exc)
        return None


def extract_buy_info(parsed_tx: dict, wallet: str) -> dict | None:
    """
    Extract buy details from a Helius parsed transaction.
    Returns dict with token_mint, token_symbol, sol_amount, token_amount.
    """
    token_transfers = parsed_tx.get("tokenTransfers") or []
    native_transfers = parsed_tx.get("nativeTransfers") or []

    sol_out = sum(
        t["amount"] / 1e9
        for t in native_transfers
        if t.get("fromUserAccount") == wallet
    )

    for tt in token_transfers:
        mint = tt.get("mint", "")
        if mint in ("So11111111111111111111111111111111111111112", ""):
            continue
        if tt.get("toUserAccount") == wallet:
            return {
                "token_mint": mint,
                "token_symbol": None,
                "sol_amount": sol_out,
                "token_amount": float(tt.get("tokenAmount") or 0),
            }
    return None


# ── WebSocket monitor core ────────────────────────────────────────────────────

async def run_monitor() -> None:
    """Main monitoring loop. Reconnects automatically on failure."""
    log.info("━━━ Wallet Monitor starting ━━━")
    pool = await get_pool()
    smart_wallets: list[dict] = []
    sub_mgr = SubscriptionManager()
    last_wallet_refresh = 0.0

    connector = aiohttp.TCPConnector(limit=10)

    async def refresh_smart_wallets() -> list[dict]:
        nonlocal last_wallet_refresh
        wallets = await get_smart_wallets(pool, SMART_WALLET_SCORE_THRESHOLD)
        log.info("Loaded %d smart wallets to monitor", len(wallets))
        last_wallet_refresh = asyncio.get_event_loop().time()
        return wallets

    async with aiohttp.ClientSession(connector=connector) as http_session:
        while True:
            try:
                smart_wallets = await refresh_smart_wallets()

                if not smart_wallets:
                    log.warning(
                        "No smart wallets found (score >= %.0f). "
                        "Run wallet_scorer.py first. Retrying in 60s…",
                        SMART_WALLET_SCORE_THRESHOLD,
                    )
                    await asyncio.sleep(60)
                    continue

                async with websockets.connect(
                    HELIUS_WS_URL,
                    ping_interval=20,
                    ping_timeout=10,
                    close_timeout=5,
                ) as ws:
                    log.info("WebSocket connected → Helius")
                    sub_mgr.clear()

                    # Subscribe to all smart wallets
                    for wallet_info in smart_wallets:
                        addr = wallet_info["address"]
                        req_id = sub_mgr.next_req_id()
                        sub_mgr.register_pending(req_id, addr)
                        await ws.send(json.dumps({
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "method": "logsSubscribe",
                            "params": [
                                {"mentions": [addr]},
                                {"commitment": "confirmed"},
                            ],
                        }))

                    log.info("Subscribed to %d wallet addresses", len(smart_wallets))

                    async for raw_msg in ws:
                        msg = json.loads(raw_msg)

                        # Handle subscription confirmations
                        if "result" in msg and "id" in msg:
                            sub_mgr.confirm_subscription(msg["id"], msg["result"])
                            continue

                        # Handle notifications
                        method = msg.get("method", "")
                        if method != "logsNotification":
                            continue

                        sub_id = msg.get("params", {}).get("subscription")
                        wallet_addr = sub_mgr.get_wallet(sub_id)
                        if not wallet_addr:
                            continue

                        is_buy, info = is_pump_fun_buy(msg, wallet_addr)
                        if not is_buy:
                            continue

                        sig = info["signature"]
                        log.info(
                            "Potential buy detected: wallet=%s sig=%s",
                            wallet_addr[:8],
                            sig[:12],
                        )

                        # Fetch full parsed tx for details
                        parsed = await fetch_parsed_tx(http_session, sig)
                        if not parsed:
                            continue

                        buy_info = extract_buy_info(parsed, wallet_addr)
                        if not buy_info:
                            continue

                        # Save trade to DB
                        wallet_meta = next(
                            (w for w in smart_wallets if w["address"] == wallet_addr),
                            {},
                        )
                        trade_record = {
                            "wallet_address": wallet_addr,
                            "signature": sig,
                            "block_time": datetime.now(timezone.utc),
                            "token_mint": buy_info["token_mint"],
                            "token_symbol": buy_info.get("token_symbol"),
                            "side": "buy",
                            "sol_amount": buy_info["sol_amount"],
                            "token_amount": buy_info["token_amount"],
                            "is_pump_fun": True,
                        }
                        await upsert_wallet(pool, wallet_addr)
                        await save_trade(pool, trade_record)

                        # Fire Telegram alert
                        msg_id = await send_smart_wallet_alert(
                            http_session,
                            wallet_address=wallet_addr,
                            wallet_score=wallet_meta.get("score", 0),
                            token_mint=buy_info["token_mint"],
                            token_symbol=buy_info.get("token_symbol"),
                            sol_amount=buy_info["sol_amount"],
                            pnl_sol_30d=wallet_meta.get("pnl_sol_30d"),
                            pnl_usd_30d=wallet_meta.get("pnl_usd_30d"),
                            win_rate=wallet_meta.get("win_rate"),
                        )

                        # Log alert
                        await pool.execute(
                            """
                            INSERT INTO alerts_sent
                                (wallet_address, token_mint, token_symbol, sol_amount, wallet_score, telegram_msg_id)
                            VALUES ($1, $2, $3, $4, $5, $6)
                            """,
                            wallet_addr,
                            buy_info["token_mint"],
                            buy_info.get("token_symbol"),
                            buy_info["sol_amount"],
                            wallet_meta.get("score"),
                            msg_id,
                        )

                        # Periodic wallet refresh
                        loop = asyncio.get_event_loop()
                        if loop.time() - last_wallet_refresh > WALLET_REFRESH_INTERVAL:
                            smart_wallets = await refresh_smart_wallets()

            except ConnectionClosed as exc:
                log.warning("WebSocket closed (%s). Reconnecting in %ds…", exc, RECONNECT_DELAY)
                await asyncio.sleep(RECONNECT_DELAY)
            except Exception as exc:
                log.error("Monitor error: %s — reconnecting in %ds…", exc, RECONNECT_DELAY)
                await asyncio.sleep(RECONNECT_DELAY)


def main() -> None:
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def _shutdown(sig_name: str) -> None:
        log.info("Received %s, shutting down…", sig_name)
        for task in asyncio.all_tasks(loop):
            task.cancel()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda s=sig.name: _shutdown(s))

    try:
        loop.run_until_complete(run_monitor())
    except asyncio.CancelledError:
        log.info("Monitor stopped cleanly.")
    finally:
        loop.run_until_complete(close_pool())
        loop.close()


if __name__ == "__main__":
    main()
