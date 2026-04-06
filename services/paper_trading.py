"""
paper_trading.py — Smart wallet intelligence: signal-filter strategy.

Las smart wallets se usan como SEÑAL DE INTELIGENCIA, no como espejo exacto.
Al detectar una compra → verificar token con DexScreener → aplicar filtros →
si pasa TODO → abrir posición simulada con salidas fijas (no esperar a que
la wallet venda).

Run:
    python3 services/paper_trading.py
"""

import asyncio
import json
import signal
import sys
import time
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Optional

import aiohttp
import asyncpg
import websockets
from websockets.exceptions import ConnectionClosed

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from utils.config import (
    HELIUS_WS_URL,
    HELIUS_API_KEY,
    HELIUS_ENHANCED_URL,
    DB_DSN,
)
from utils.db import get_pool, close_pool, upsert_wallet
from utils.logger import get_logger

LOG_DIR = Path("/var/log/wallet_intelligence")
log = get_logger("paper_trading", LOG_DIR)

# ── Constants ──────────────────────────────────────────────────────────────────
PUMP_FUN_PROGRAM        = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
RECONNECT_DELAY         = 5
WALLET_REFRESH_INTERVAL = 300
PRICE_CHECK_INTERVAL    = 60        # segundos entre checks de precio por posición

# Señal
MAX_SIGNAL_DELAY_SEC    = 45        # ignorar señales viejas

# Filtros de entrada (todos deben cumplirse)
FILTER_MIN_LIQUIDITY_USD = 10_000   # liquidez mínima del pool en USD
FILTER_MAX_MCAP_USD      = 100_000  # market cap máximo (entramos temprano)
FILTER_MAX_TOKEN_AGE_MIN = 60       # token tiene menos de 60 minutos de vida
FILTER_MIN_VOLUME_5M_USD = 1_000    # volumen mínimo últimos 5 minutos en USD
FILTER_MAX_WALLETS_IN    = 1        # máximo wallets de nuestra lista ya en el token

# Reglas de salida fija
TAKE_PROFIT_1_PCT = 0.50    # +50% → vender 50% de la posición
TAKE_PROFIT_2_PCT = 1.00    # +100% → vender el resto
STOP_LOSS_PCT     = 0.25    # -25% → vender todo
TIMEOUT_HOURS     = 4       # 4 horas sin llegar a TP ni SL → vender todo

# Capital simulado
INITIAL_CAPITAL_SOL = 100.0
DAILY_STOP_LOSS_SOL = 7.0   # 7% de 100 SOL
MAX_OPEN_POSITIONS  = 5

DEXSCREENER_API = "https://api.dexscreener.com/latest/dex/tokens"

# ── Tier config ────────────────────────────────────────────────────────────────
# Tier 1 — prioridad máxima
TIER1_WALLETS = frozenset({
    "pwZpq97vcUqG5r79PMYJ2rPdJeVfuqdTaxmNvj5KYMR",
    "6EDaVsS6enYgJ81tmhEkiKFcb4HuzPUVFZeom6PHUqN3",
    "FAicXNV5FVqtfbpn4Zccs71XcfGeyxBSGbqLDyDJZjke",
    "78N177fzNJpp8pG49xDv1efYcTMSzo9tPTKEA9mAVkh2",  # Sheep
})
# Tier 2
TIER2_WALLETS = frozenset({
    "4vw54BmAogeRV3vPKWyFet5yf8DTLcREzdSzx4rw9Ud9",  # decu
    "8KQriAKQrWJY2CPMLGmxwMz2sEhKjq6hEd3Rwx1B5Zu6",
})
ALL_TRACKED_WALLETS = TIER1_WALLETS | TIER2_WALLETS

TIER_AMOUNT_SOL = {1: 2.0, 2: 0.5}


def get_tier(wallet: str) -> Optional[int]:
    if wallet in TIER1_WALLETS:
        return 1
    if wallet in TIER2_WALLETS:
        return 2
    return None


# ── Execution Simulator ────────────────────────────────────────────────────────
# Modela el coste real de replicar en cadena: slippage, MEV y fees de red.
SLIPPAGE_ENTRY = 0.12   # pagamos 12% más al entrar
SLIPPAGE_EXIT  = 0.12   # recibimos 12% menos al salir
FEE_USD        = 0.50   # fee por transacción en USD (priority fee + rent)


def sim_entry_price(raw: float) -> float:
    """Precio de entrada simulado: raw + 12% slippage."""
    return raw * (1.0 + SLIPPAGE_ENTRY)


def sim_exit_price(raw: float) -> float:
    """Precio de salida simulado: raw - 12% slippage."""
    return raw * (1.0 - SLIPPAGE_EXIT)


def fee_in_sol(sol_price_usd: float) -> float:
    """Convierte la fee fija de $0.50 a SOL."""
    return FEE_USD / sol_price_usd if sol_price_usd and sol_price_usd > 0 else 0.0


# ── Filter stats (en memoria, se resetea al reiniciar) ─────────────────────────
FILTER_KEYS = (
    "stale_signal",
    "daily_stop_loss",
    "max_positions",
    "dexscreener_error",
    "liquidity",
    "market_cap",
    "token_age",
    "volume_5m",
    "wallets_overlap",
    "already_open",
)


@dataclass
class FilterStats:
    signals_received: int = 0
    positions_opened: int = 0
    filtered: dict = field(default_factory=lambda: {k: 0 for k in FILTER_KEYS})

    def total_filtered(self) -> int:
        return sum(self.filtered.values())


# ── Subscription manager ───────────────────────────────────────────────────────
class SubscriptionManager:
    """Mapea subscription IDs ↔ wallet addresses."""

    def __init__(self) -> None:
        self._sub_to_wallet: dict[int, str] = {}
        self._wallet_to_sub: dict[str, int] = {}
        self._pending: dict[int, str] = {}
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

    def get_wallet(self, sub_id: int) -> Optional[str]:
        return self._sub_to_wallet.get(sub_id)

    def clear(self) -> None:
        self._sub_to_wallet.clear()
        self._wallet_to_sub.clear()
        self._pending.clear()


# ── Transaction parsing ────────────────────────────────────────────────────────

def classify_pump_tx(msg: dict) -> tuple[str, str]:
    """
    Inspecciona un payload logsNotification.
    Retorna (action, signature) donde action es 'buy', 'sell' o 'none'.
    """
    value = msg.get("params", {}).get("result", {}).get("value", {})
    logs: list[str] = value.get("logs", [])
    sig = value.get("signature", "")

    is_pump = any(PUMP_FUN_PROGRAM in lg for lg in logs)
    if not is_pump:
        return "none", sig

    logs_lower = " ".join(logs).lower()
    if "buy" in logs_lower:
        return "buy", sig
    if "sell" in logs_lower:
        return "sell", sig
    return "none", sig


async def fetch_parsed_tx(
    session: aiohttp.ClientSession,
    signature: str,
) -> Optional[dict]:
    """Obtiene la transacción parseada desde Helius Enhanced API."""
    url = f"{HELIUS_ENHANCED_URL}/transactions"
    try:
        async with session.post(
            url,
            params={"api-key": HELIUS_API_KEY},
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


def extract_buy_info(parsed_tx: dict, wallet: str) -> Optional[dict]:
    """Extrae detalles de compra. Retorna dict o None si no es una compra válida."""
    token_transfers  = parsed_tx.get("tokenTransfers") or []
    native_transfers = parsed_tx.get("nativeTransfers") or []
    ts = parsed_tx.get("timestamp")
    timestamp_wallet = datetime.fromtimestamp(ts, tz=timezone.utc) if ts else None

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
            token_amount = float(tt.get("tokenAmount") or 0)
            entry_price = sol_out / token_amount if token_amount > 0 else None
            return {
                "token_mint":       mint,
                "actual_sol_amount": sol_out,
                "actual_token_amount": token_amount,
                "entry_price_sol":  entry_price,
                "timestamp_wallet": timestamp_wallet,
            }
    return None


# ── DexScreener ────────────────────────────────────────────────────────────────

async def get_token_data(
    session: aiohttp.ClientSession,
    token_mint: str,
) -> Optional[dict]:
    """
    Obtiene datos de mercado del token desde DexScreener.
    Retorna dict con todos los campos necesarios para filtros y monitoreo.
    """
    try:
        async with session.get(
            f"{DEXSCREENER_API}/{token_mint}",
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            if resp.status != 200:
                return None
            data = await resp.json(content_type=None)
            pairs = data.get("pairs") or []
            pump   = [p for p in pairs if "pump" in (p.get("dexId") or "").lower()]
            target = pump[0] if pump else (pairs[0] if pairs else None)
            if not target:
                return None

            price_native  = target.get("priceNative")
            price_usd_raw = target.get("priceUsd")
            liq_raw       = (target.get("liquidity") or {}).get("usd")
            mcap_raw      = target.get("marketCap") or target.get("fdv")
            vol5m_raw     = (target.get("volume") or {}).get("m5")
            created_at_ms = target.get("pairCreatedAt")

            if not price_native:
                return None

            price_sol     = float(price_native)
            price_usd     = float(price_usd_raw) if price_usd_raw else None
            sol_price_usd = price_usd / price_sol if price_usd and price_sol > 0 else None
            liquidity_usd = float(liq_raw)        if liq_raw    else None
            market_cap    = float(mcap_raw)        if mcap_raw   else None
            volume_5m     = float(vol5m_raw)       if vol5m_raw  else None

            token_age_min: Optional[float] = None
            if created_at_ms:
                age_ms = time.time() * 1000 - float(created_at_ms)
                token_age_min = age_ms / 60_000

            return {
                "price_sol":     price_sol,
                "price_usd":     price_usd,
                "sol_price_usd": sol_price_usd,
                "liquidity_usd": liquidity_usd,
                "market_cap":    market_cap,
                "volume_5m":     volume_5m,
                "token_age_min": token_age_min,
            }
    except Exception as exc:
        log.debug("get_token_data(%s): %s", token_mint[:8], exc)
        return None


# ── Entry filters ──────────────────────────────────────────────────────────────

async def check_entry_filters(
    pool: asyncpg.Pool,
    token_data: dict,
    token_mint: str,
) -> tuple[bool, str, str]:
    """
    Ejecuta todos los filtros de entrada.
    Retorna (passed, filter_key, reason_msg).
    filter_key es '' si passed=True, o una clave de FilterStats.filtered si falla.
    """
    liq   = token_data.get("liquidity_usd")
    mcap  = token_data.get("market_cap")
    age   = token_data.get("token_age_min")
    vol5m = token_data.get("volume_5m")

    # 1. Liquidez > $10,000
    if liq is None or liq <= FILTER_MIN_LIQUIDITY_USD:
        return False, "liquidity", (
            f"liquidez insuficiente (${liq or 0:,.0f} <= ${FILTER_MIN_LIQUIDITY_USD:,})"
        )

    # 2. Market cap < $100,000
    if mcap is not None and mcap >= FILTER_MAX_MCAP_USD:
        return False, "market_cap", (
            f"market cap demasiado alto (${mcap:,.0f} >= ${FILTER_MAX_MCAP_USD:,})"
        )

    # 3. Edad del token < 60 minutos
    if age is None or age >= FILTER_MAX_TOKEN_AGE_MIN:
        age_str = f"{age:.0f}min" if age is not None else "desconocida"
        return False, "token_age", (
            f"token demasiado viejo ({age_str} >= {FILTER_MAX_TOKEN_AGE_MIN}min)"
        )

    # 4. Volumen 5 minutos > $1,000
    if vol5m is None or vol5m <= FILTER_MIN_VOLUME_5M_USD:
        return False, "volume_5m", (
            f"volumen 5min insuficiente (${vol5m or 0:,.0f} <= ${FILTER_MIN_VOLUME_5M_USD:,})"
        )

    # 5. No más de 1 wallet de nuestra lista ya compró este token
    overlap = await pool.fetchval(
        "SELECT COUNT(DISTINCT wallet_address) FROM paper_positions WHERE token_mint = $1",
        token_mint,
    ) or 0
    if overlap >= FILTER_MAX_WALLETS_IN:
        return False, "wallets_overlap", (
            f"overlap de wallets ({overlap} >= {FILTER_MAX_WALLETS_IN} wallet ya compró)"
        )

    return True, "", ""


# ── DB helpers ─────────────────────────────────────────────────────────────────

async def get_all_wallets(pool: asyncpg.Pool) -> set[str]:
    rows = await pool.fetch("SELECT address FROM wallets")
    return {r["address"] for r in rows} | ALL_TRACKED_WALLETS


async def count_open_positions(pool: asyncpg.Pool) -> int:
    return await pool.fetchval("SELECT COUNT(*) FROM paper_positions") or 0


async def is_daily_stop_loss_hit(pool: asyncpg.Pool) -> bool:
    daily_pnl = await pool.fetchval(
        """
        SELECT COALESCE(SUM(pnl_sol), 0)
        FROM paper_trades
        WHERE closed_at >= date_trunc('day', NOW() AT TIME ZONE 'UTC')
          AND pnl_sol IS NOT NULL
        """
    ) or 0
    return float(daily_pnl) <= -DAILY_STOP_LOSS_SOL


# ── Position management ────────────────────────────────────────────────────────

async def open_position(
    pool: asyncpg.Pool,
    wallet: str,
    tier: int,
    token_mint: str,
    entry_price_raw: Optional[float],
    amount_sol: float,
    timestamp_wallet: Optional[datetime],
    timestamp_bot: datetime,
    delay_seconds: float,
) -> bool:
    """
    Abre una posición de paper trading.
    entry_price_raw — precio real de mercado de la wallet copiada.
    entry_price_sol — precio simulado que pagaríamos (+12% slippage).
    Retorna True si se insertó, False si ya existía o hubo error.
    """
    entry_price_sim = sim_entry_price(entry_price_raw) if entry_price_raw else None
    token_amount = (
        amount_sol / entry_price_sim
        if entry_price_sim and entry_price_sim > 0 else None
    )
    try:
        result = await pool.execute(
            """
            INSERT INTO paper_positions (
                wallet_address, token_mint, tier,
                entry_price_raw, entry_price_sol, amount_sol, token_amount,
                timestamp_wallet, timestamp_bot, delay_seconds, opened_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,NOW())
            ON CONFLICT (wallet_address, token_mint) DO NOTHING
            """,
            wallet, token_mint, tier,
            entry_price_raw, entry_price_sim, amount_sol, token_amount,
            timestamp_wallet, timestamp_bot, delay_seconds,
        )
        return result != "INSERT 0 0"
    except Exception as exc:
        log.error("open_position error: %s", exc)
        return False


def _calc_pnl(
    entry_raw: float,
    entry_sim: float,
    exit_price_raw: float,
    amount_sol: float,
    token_amount: Optional[float],
    sol_price_usd: Optional[float],
) -> dict:
    """
    Calcula PnL bruto, neto, fees y pnl_pct para un cierre dado.
    PnL bruto — ejecución perfecta sin costes.
    PnL neto  — con slippage de entrada + salida + fees.
    """
    exit_sim = sim_exit_price(exit_price_raw)
    fee_each = fee_in_sol(sol_price_usd) if sol_price_usd else 0.0
    fees_sol = fee_each * 2  # entrada + salida

    gross_tokens = amount_sol / entry_raw
    pnl_gross    = gross_tokens * (exit_price_raw - entry_raw)

    sim_tokens   = token_amount if token_amount else (
        amount_sol / entry_sim if entry_sim > 0 else 0.0
    )
    sol_received = sim_tokens * exit_sim
    pnl_net      = sol_received - amount_sol - fees_sol
    pnl_pct      = exit_sim / entry_sim - 1.0 if entry_sim > 0 else None

    return {
        "exit_price_sim": exit_sim,
        "pnl_gross":      pnl_gross,
        "pnl_net":        pnl_net,
        "fees_sol":       fees_sol,
        "pnl_pct":        pnl_pct,
    }


async def partial_close_tp1(
    pool: asyncpg.Pool,
    session: aiohttp.ClientSession,
    wallet: str,
    token_mint: str,
    exit_price_raw: float,
    sol_price_usd: Optional[float],
) -> None:
    """
    Cierra el 50% de la posición al llegar a take profit 1 (+50%).
    Actualiza paper_positions reduciendo el tamaño a la mitad y marcando tp1_taken=TRUE.
    Registra el trade parcial en paper_trades con close_reason='take_profit_50'.
    """
    row = await pool.fetchrow(
        """
        SELECT tier, entry_price_raw, entry_price_sol, amount_sol, token_amount,
               timestamp_wallet, timestamp_bot, delay_seconds, opened_at
        FROM paper_positions
        WHERE wallet_address = $1 AND token_mint = $2 AND tp1_taken = FALSE
        """,
        wallet, token_mint,
    )
    if not row:
        return

    entry_raw = float(row["entry_price_raw"]) if row["entry_price_raw"] else None
    entry_sim = float(row["entry_price_sol"]) if row["entry_price_sol"] else None
    full_sol  = float(row["amount_sol"])
    full_tok  = float(row["token_amount"]) if row["token_amount"] else None

    half_sol = full_sol / 2.0
    half_tok = full_tok / 2.0 if full_tok is not None else None

    pnl = (
        _calc_pnl(entry_raw, entry_sim, exit_price_raw, half_sol, half_tok, sol_price_usd)
        if entry_raw and entry_sim else {}
    )

    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                """
                INSERT INTO paper_trades (
                    wallet_address, token_mint, tier,
                    entry_price_raw, entry_price_sol,
                    exit_price_raw,  exit_price_sol,
                    amount_sol, token_amount,
                    timestamp_wallet, timestamp_bot, delay_seconds,
                    opened_at, closed_at,
                    pnl_sol_gross, pnl_sol, fees_sol, pnl_pct, close_reason
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,NOW(),$14,$15,$16,$17,$18)
                """,
                wallet, token_mint, int(row["tier"]),
                entry_raw, entry_sim,
                exit_price_raw, pnl.get("exit_price_sim"),
                half_sol, half_tok,
                row["timestamp_wallet"], row["timestamp_bot"], row["delay_seconds"],
                row["opened_at"],
                pnl.get("pnl_gross"), pnl.get("pnl_net"),
                pnl.get("fees_sol"),  pnl.get("pnl_pct"),
                "take_profit_50",
            )
            # Reducir posición a la mitad y marcar TP1 tomado
            await conn.execute(
                """
                UPDATE paper_positions
                SET amount_sol   = $1,
                    token_amount = $2,
                    tp1_taken    = TRUE
                WHERE wallet_address = $3 AND token_mint = $4
                """,
                half_sol, half_tok, wallet, token_mint,
            )

    net = pnl.get("pnl_net")
    pct = pnl.get("pnl_pct")
    log.info(
        "PAPER SELL [%s] — motivo: take_profit_50 | PnL: %s SOL (%s%%)",
        token_mint[:8],
        f"{net:+.4f}" if net is not None else "N/A",
        f"{pct * 100:+.1f}" if pct is not None else "N/A",
    )


async def close_position(
    pool: asyncpg.Pool,
    session: aiohttp.ClientSession,
    wallet: str,
    token_mint: str,
    exit_price_raw: Optional[float],
    close_reason: str,
    sol_price_usd: Optional[float] = None,
) -> None:
    """
    Cierre completo de una posición. Registra el trade en paper_trades
    y elimina la fila de paper_positions.
    """
    row = await pool.fetchrow(
        """
        SELECT tier, entry_price_raw, entry_price_sol, amount_sol, token_amount,
               timestamp_wallet, timestamp_bot, delay_seconds, opened_at
        FROM paper_positions
        WHERE wallet_address = $1 AND token_mint = $2
        """,
        wallet, token_mint,
    )
    if not row:
        return

    # Obtener precio de salida si no viene dado (timeout, stop loss sin precio)
    if exit_price_raw is None:
        td = await get_token_data(session, token_mint)
        if td:
            exit_price_raw = td["price_sol"]
            if sol_price_usd is None:
                sol_price_usd = td.get("sol_price_usd")

    entry_raw    = float(row["entry_price_raw"]) if row["entry_price_raw"] else None
    entry_sim    = float(row["entry_price_sol"]) if row["entry_price_sol"] else None
    amount_sol   = float(row["amount_sol"])
    token_amount = float(row["token_amount"]) if row["token_amount"] else None

    pnl = {}
    if entry_raw and entry_sim and exit_price_raw:
        pnl = _calc_pnl(
            entry_raw, entry_sim, exit_price_raw,
            amount_sol, token_amount, sol_price_usd,
        )

    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                """
                INSERT INTO paper_trades (
                    wallet_address, token_mint, tier,
                    entry_price_raw, entry_price_sol,
                    exit_price_raw,  exit_price_sol,
                    amount_sol, token_amount,
                    timestamp_wallet, timestamp_bot, delay_seconds,
                    opened_at, closed_at,
                    pnl_sol_gross, pnl_sol, fees_sol, pnl_pct, close_reason
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,NOW(),$14,$15,$16,$17,$18)
                """,
                wallet, token_mint, int(row["tier"]),
                entry_raw, entry_sim,
                exit_price_raw, pnl.get("exit_price_sim"),
                amount_sol, row["token_amount"],
                row["timestamp_wallet"], row["timestamp_bot"], row["delay_seconds"],
                row["opened_at"],
                pnl.get("pnl_gross"), pnl.get("pnl_net"),
                pnl.get("fees_sol"),  pnl.get("pnl_pct"),
                close_reason,
            )
            await conn.execute(
                "DELETE FROM paper_positions WHERE wallet_address=$1 AND token_mint=$2",
                wallet, token_mint,
            )

    net = pnl.get("pnl_net")
    pct = pnl.get("pnl_pct")
    log.info(
        "PAPER SELL [%s] — motivo: %s | PnL: %s SOL (%s%%)",
        token_mint[:8],
        close_reason,
        f"{net:+.4f}" if net is not None else "N/A",
        f"{pct * 100:+.1f}" if pct is not None else "N/A",
    )


# ── Background: position monitor ──────────────────────────────────────────────

async def position_monitor(pool: asyncpg.Pool, session: aiohttp.ClientSession) -> None:
    """
    Revisa posiciones abiertas cada PRICE_CHECK_INTERVAL segundos.
    Aplica take profit escalonado, stop loss y timeout.
    """
    log.info(
        "Position monitor iniciado — TP1=+%.0f%% TP2=+%.0f%% SL=-%.0f%% Timeout=%dh",
        TAKE_PROFIT_1_PCT * 100, TAKE_PROFIT_2_PCT * 100,
        STOP_LOSS_PCT * 100, TIMEOUT_HOURS,
    )
    while True:
        await asyncio.sleep(PRICE_CHECK_INTERVAL)
        try:
            positions = await pool.fetch(
                """
                SELECT wallet_address, token_mint, tier,
                       entry_price_raw, entry_price_sol, amount_sol, token_amount,
                       tp1_taken, opened_at
                FROM paper_positions
                WHERE entry_price_sol IS NOT NULL AND entry_price_sol > 0
                """
            )
            for pos in positions:
                wallet     = pos["wallet_address"]
                token_mint = pos["token_mint"]
                entry_sim  = float(pos["entry_price_sol"])
                opened_at  = pos["opened_at"]
                tp1_taken  = pos["tp1_taken"]

                # ── Timeout check ──────────────────────────────────────────
                age_h = (datetime.now(timezone.utc) - opened_at).total_seconds() / 3600
                if age_h >= TIMEOUT_HOURS:
                    log.info(
                        "PAPER SELL [%s] — motivo: timeout | posición abierta %.1fh",
                        token_mint[:8], age_h,
                    )
                    await close_position(
                        pool, session, wallet, token_mint, None, "timeout",
                    )
                    continue

                # ── Precio actual ──────────────────────────────────────────
                td = await get_token_data(session, token_mint)
                if td is None:
                    continue

                current_raw   = td["price_sol"]
                sol_price_usd = td.get("sol_price_usd")

                await pool.execute(
                    """
                    UPDATE paper_positions
                    SET current_price_sol = $1, last_price_check = NOW()
                    WHERE wallet_address = $2 AND token_mint = $3
                    """,
                    current_raw, wallet, token_mint,
                )

                current_exit_sim = sim_exit_price(current_raw)
                pnl_pct = current_exit_sim / entry_sim - 1.0

                # ── Stop loss -25% ─────────────────────────────────────────
                if pnl_pct <= -STOP_LOSS_PCT:
                    log.warning(
                        "PAPER SELL [%s] — motivo: stop_loss | PnL: %.1f%%",
                        token_mint[:8], pnl_pct * 100,
                    )
                    await close_position(
                        pool, session, wallet, token_mint,
                        current_raw, "stop_loss", sol_price_usd,
                    )
                    continue

                # ── Take profit 2: +100% (resto de la posición) ────────────
                if tp1_taken and pnl_pct >= TAKE_PROFIT_2_PCT:
                    log.info(
                        "PAPER SELL [%s] — motivo: take_profit_100 | PnL: +%.1f%%",
                        token_mint[:8], pnl_pct * 100,
                    )
                    await close_position(
                        pool, session, wallet, token_mint,
                        current_raw, "take_profit_100", sol_price_usd,
                    )
                    continue

                # ── Take profit 1: +50% (vender mitad) ────────────────────
                if not tp1_taken and pnl_pct >= TAKE_PROFIT_1_PCT:
                    log.info(
                        "PAPER SELL [%s] — motivo: take_profit_50 | PnL: +%.1f%% — vendiendo 50%%",
                        token_mint[:8], pnl_pct * 100,
                    )
                    await partial_close_tp1(
                        pool, session, wallet, token_mint,
                        current_raw, sol_price_usd,
                    )

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.error("position_monitor error: %s", exc)


# ── Background: daily report 8AM UTC ──────────────────────────────────────────

async def daily_report(pool: asyncpg.Pool, stats: FilterStats) -> None:
    """Emite un reporte estructurado de P&L a las 08:00 UTC cada día."""
    log.info("Daily report task iniciado (se ejecuta a las 08:00 UTC)")
    while True:
        now = datetime.now(timezone.utc)
        next_run = now.replace(hour=8, minute=0, second=0, microsecond=0)
        if now >= next_run:
            next_run += timedelta(days=1)
        await asyncio.sleep((next_run - now).total_seconds())

        try:
            today_start = datetime.now(timezone.utc).replace(
                hour=0, minute=0, second=0, microsecond=0,
            )
            rows = await pool.fetch(
                """
                SELECT pnl_sol, pnl_sol_gross, fees_sol, pnl_pct, close_reason, tier
                FROM paper_trades
                WHERE closed_at >= $1
                ORDER BY closed_at
                """,
                today_start,
            )
            n         = len(rows)
            pnl_net   = sum(float(r["pnl_sol"]       or 0) for r in rows)
            pnl_gross = sum(float(r["pnl_sol_gross"] or 0) for r in rows)
            wins      = sum(1 for r in rows if float(r["pnl_sol"] or 0) > 0)
            wr        = (wins / n * 100) if n > 0 else 0.0

            best  = max((float(r["pnl_pct"] or 0) for r in rows), default=0.0)
            worst = min((float(r["pnl_pct"] or 0) for r in rows), default=0.0)

            exits: dict[str, int] = {}
            for r in rows:
                k = r["close_reason"] or "unknown"
                exits[k] = exits.get(k, 0) + 1

            cum_pnl  = await pool.fetchval(
                "SELECT COALESCE(SUM(pnl_sol), 0) FROM paper_trades"
            ) or 0.0
            open_cnt = await count_open_positions(pool)
            deployed = await pool.fetchval(
                "SELECT COALESCE(SUM(amount_sol), 0) FROM paper_positions"
            ) or 0.0
            capital  = INITIAL_CAPITAL_SOL + float(cum_pnl) - float(deployed)

            filter_breakdown = " | ".join(
                f"{k}={v}" for k, v in stats.filtered.items() if v > 0
            ) or "ninguno"

            log.info(
                "━━━ DAILY REPORT ━━━ "
                "señales=%d | abiertos=%d | filtrados=%d "
                "(breakdown: %s) | "
                "trades_cerrados=%d | wins=%d | wr=%.1f%% | "
                "pnl_neto=%+.4f SOL | pnl_bruto=%+.4f SOL | "
                "mejor=+%.1f%% | peor=%.1f%% | "
                "salidas=[%s] | "
                "pnl_acum=%+.4f SOL | capital=%.2f SOL | open=%d",
                stats.signals_received,
                stats.positions_opened,
                stats.total_filtered(),
                filter_breakdown,
                n, wins, wr,
                pnl_net, pnl_gross,
                best * 100, worst * 100,
                " ".join(f"{k}={v}" for k, v in exits.items()),
                float(cum_pnl), capital, open_cnt,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.error("daily_report error: %s", exc)


# ── Main monitor loop ──────────────────────────────────────────────────────────

async def run_paper_trading() -> None:
    log.info(
        "━━━ Paper Trading v2 iniciando "
        "(capital=%.0f SOL | estrategia=SIGNAL_FILTER) ━━━",
        INITIAL_CAPITAL_SOL,
    )
    pool = await get_pool()
    sub_mgr = SubscriptionManager()
    stats   = FilterStats()
    last_wallet_refresh = 0.0
    monitored_wallets: set[str] = set()

    for addr in ALL_TRACKED_WALLETS:
        await upsert_wallet(pool, addr)

    connector = aiohttp.TCPConnector(limit=20)
    async with aiohttp.ClientSession(connector=connector) as http_session:
        mon_task = asyncio.create_task(
            position_monitor(pool, http_session), name="position_monitor"
        )
        dr_task = asyncio.create_task(
            daily_report(pool, stats), name="daily_report"
        )

        try:
            while True:
                try:
                    monitored_wallets = await get_all_wallets(pool)
                    last_wallet_refresh = asyncio.get_event_loop().time()
                    log.info(
                        "Monitoreando %d wallets (%d tier-1, %d tier-2, %d otros)",
                        len(monitored_wallets),
                        len(TIER1_WALLETS),
                        len(TIER2_WALLETS),
                        len(monitored_wallets) - len(ALL_TRACKED_WALLETS),
                    )

                    async with websockets.connect(
                        HELIUS_WS_URL,
                        ping_interval=20,
                        ping_timeout=10,
                        close_timeout=5,
                    ) as ws:
                        log.info("WebSocket conectado → Helius")
                        sub_mgr.clear()

                        for addr in monitored_wallets:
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

                        log.info("Suscritos a %d wallets", len(monitored_wallets))

                        async for raw_msg in ws:
                            msg = json.loads(raw_msg)

                            # Confirmaciones de suscripción
                            if "result" in msg and "id" in msg:
                                sub_mgr.confirm_subscription(msg["id"], msg["result"])
                                continue

                            if msg.get("method") != "logsNotification":
                                continue

                            sub_id      = msg.get("params", {}).get("subscription")
                            wallet_addr = sub_mgr.get_wallet(sub_id)
                            if not wallet_addr:
                                continue

                            tier = get_tier(wallet_addr)
                            if tier is None:
                                continue

                            # Solo procesar compras en Pump.fun
                            action, sig = classify_pump_tx(msg)
                            if action != "buy" or not sig:
                                continue

                            # ── Señal de compra detectada ───────────────────
                            stats.signals_received += 1

                            parsed = await fetch_parsed_tx(http_session, sig)
                            if not parsed:
                                continue

                            info = extract_buy_info(parsed, wallet_addr)
                            if not info:
                                continue

                            token_mint       = info["token_mint"]
                            timestamp_wallet = info.get("timestamp_wallet")
                            now_utc          = datetime.now(timezone.utc)

                            delay = (
                                (now_utc - timestamp_wallet).total_seconds()
                                if timestamp_wallet else float("inf")
                            )

                            # ── Pre-filtro: señal antigua ───────────────────
                            if delay > MAX_SIGNAL_DELAY_SEC:
                                stats.filtered["stale_signal"] += 1
                                log.debug(
                                    "FILTERED OUT [%s] — razón: señal antigua (%.1fs > %ds)",
                                    token_mint[:8], delay, MAX_SIGNAL_DELAY_SEC,
                                )
                                continue

                            # ── Pre-filtro: daily stop loss activo ──────────
                            if await is_daily_stop_loss_hit(pool):
                                stats.filtered["daily_stop_loss"] += 1
                                log.info(
                                    "FILTERED OUT [%s] — razón: daily stop loss activo "
                                    "(límite -%.0f SOL alcanzado)",
                                    token_mint[:8], DAILY_STOP_LOSS_SOL,
                                )
                                continue

                            # ── Pre-filtro: máximo de posiciones abiertas ───
                            if await count_open_positions(pool) >= MAX_OPEN_POSITIONS:
                                stats.filtered["max_positions"] += 1
                                log.info(
                                    "FILTERED OUT [%s] — razón: máximo %d posiciones abiertas",
                                    token_mint[:8], MAX_OPEN_POSITIONS,
                                )
                                continue

                            # ── Verificación DexScreener (<10s) ─────────────
                            token_data = await get_token_data(http_session, token_mint)
                            if token_data is None:
                                stats.filtered["dexscreener_error"] += 1
                                log.info(
                                    "FILTERED OUT [%s] — razón: sin datos en DexScreener",
                                    token_mint[:8],
                                )
                                continue

                            # ── Filtros de entrada ──────────────────────────
                            passed, filter_key, reason = await check_entry_filters(
                                pool, token_data, token_mint,
                            )

                            if not passed:
                                stats.filtered[filter_key] += 1
                                log.info(
                                    "FILTERED OUT [%s] — razón: %s",
                                    token_mint[:8], reason,
                                )
                                continue

                            # ── Abrir posición ──────────────────────────────
                            amount_sol      = TIER_AMOUNT_SOL[tier]
                            entry_price_raw = info.get("entry_price_sol")

                            ok = await open_position(
                                pool            = pool,
                                wallet          = wallet_addr,
                                tier            = tier,
                                token_mint      = token_mint,
                                entry_price_raw = entry_price_raw,
                                amount_sol      = amount_sol,
                                timestamp_wallet= timestamp_wallet,
                                timestamp_bot   = now_utc,
                                delay_seconds   = round(delay, 2),
                            )

                            if ok:
                                stats.positions_opened += 1
                                liq   = token_data.get("liquidity_usd") or 0
                                mcap  = token_data.get("market_cap")    or 0
                                age   = token_data.get("token_age_min") or 0
                                entry_sim = (
                                    sim_entry_price(entry_price_raw)
                                    if entry_price_raw else 0.0
                                )
                                log.info(
                                    "PAPER BUY [%s] — wallet: %s | liquidity: $%,.0f"
                                    " | mcap: $%,.0f | age: %.0fmin | %.1f SOL"
                                    " | entry_raw=%.8f entry_sim=%.8f delay=%.1fs",
                                    token_mint[:8], wallet_addr[:8],
                                    liq, mcap, age, amount_sol,
                                    entry_price_raw or 0, entry_sim, delay,
                                )
                            else:
                                stats.filtered["already_open"] += 1
                                log.debug(
                                    "FILTERED OUT [%s] — razón: posición ya existente"
                                    " para wallet=%s",
                                    token_mint[:8], wallet_addr[:8],
                                )

                            # Refresh periódico de wallets
                            loop = asyncio.get_event_loop()
                            if loop.time() - last_wallet_refresh > WALLET_REFRESH_INTERVAL:
                                monitored_wallets = await get_all_wallets(pool)
                                last_wallet_refresh = loop.time()
                                log.info(
                                    "Wallet list refrescada: %d wallets",
                                    len(monitored_wallets),
                                )

                except ConnectionClosed as exc:
                    log.warning(
                        "WebSocket cerrado (%s). Reconectando en %ds…",
                        exc, RECONNECT_DELAY,
                    )
                    await asyncio.sleep(RECONNECT_DELAY)
                except Exception as exc:
                    log.error(
                        "Monitor error: %s — reconectando en %ds…",
                        exc, RECONNECT_DELAY,
                    )
                    await asyncio.sleep(RECONNECT_DELAY)
        finally:
            mon_task.cancel()
            dr_task.cancel()
            with suppress(asyncio.CancelledError):
                await mon_task
            with suppress(asyncio.CancelledError):
                await dr_task


# ── Entry point ────────────────────────────────────────────────────────────────

def main() -> None:
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def _shutdown(sig_name: str) -> None:
        log.info("Recibido %s, cerrando…", sig_name)
        for task in asyncio.all_tasks(loop):
            task.cancel()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda s=sig.name: _shutdown(s))

    try:
        loop.run_until_complete(run_paper_trading())
    except asyncio.CancelledError:
        log.info("Paper trading detenido limpiamente.")
    finally:
        loop.run_until_complete(close_pool())
        loop.close()


if __name__ == "__main__":
    main()
