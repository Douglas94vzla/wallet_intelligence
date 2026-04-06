"""asyncpg connection pool manager for wallet_intelligence."""

import asyncpg
from utils.config import DB_DSN
from utils.logger import get_logger
from pathlib import Path

log = get_logger("db", Path("/var/log/wallet_intelligence"))

_pool: asyncpg.Pool | None = None


async def get_pool() -> asyncpg.Pool:
    """Return (or create) the shared connection pool."""
    global _pool
    if _pool is None:
        log.info("Creating asyncpg pool → %s", DB_DSN.split("@")[-1])
        _pool = await asyncpg.create_pool(
            dsn=DB_DSN,
            min_size=2,
            max_size=10,
            command_timeout=60,
            statement_cache_size=0,     # avoid prepared-statement conflicts
        )
        log.info("Pool ready.")
    return _pool


async def close_pool() -> None:
    global _pool
    if _pool:
        await _pool.close()
        _pool = None
        log.info("Pool closed.")


async def upsert_wallet(pool: asyncpg.Pool, address: str) -> None:
    """Insert wallet if not exists (no-op on conflict)."""
    await pool.execute(
        """
        INSERT INTO wallets (address) VALUES ($1)
        ON CONFLICT (address) DO NOTHING
        """,
        address,
    )


async def save_trade(pool: asyncpg.Pool, trade: dict) -> None:
    """Upsert a trade record (idempotent by signature)."""
    await pool.execute(
        """
        INSERT INTO trades (
            wallet_address, signature, block_time, token_mint, token_symbol,
            side, sol_amount, token_amount, price_usd, pnl_sol, pnl_usd,
            is_pump_fun, raw_tx
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
        ON CONFLICT DO NOTHING
        """,
        trade["wallet_address"],
        trade["signature"],
        trade["block_time"],
        trade["token_mint"],
        trade.get("token_symbol"),
        trade["side"],
        trade["sol_amount"],
        trade.get("token_amount"),
        trade.get("price_usd"),
        trade.get("pnl_sol"),
        trade.get("pnl_usd"),
        trade.get("is_pump_fun", True),
        trade.get("raw_tx"),
    )


async def update_wallet_score(pool: asyncpg.Pool, address: str, metrics: dict) -> None:
    """Write scoring results back to the wallets table."""
    await pool.execute(
        """
        UPDATE wallets SET
            last_scored                 = NOW(),
            score                       = $2,
            win_rate                    = $3,
            total_trades                = $4,
            pnl_sol_30d                 = $5,
            pnl_usd_30d                 = $6,
            pnl_sol_7d                  = $7,
            pnl_usd_7d                  = $8,
            pnl_sol_1d                  = $9,
            pnl_usd_1d                  = $10,
            avg_win_sol                 = $11,
            avg_loss_sol                = $12,
            profit_factor               = $13,
            max_drawdown                = $14,
            consecutive_days_positive   = $15,
            consecutive_weeks_positive  = $16
        WHERE address = $1
        """,
        address,
        metrics["score"],
        metrics["win_rate"],
        metrics["total_trades"],
        metrics["pnl_sol_30d"],
        metrics["pnl_usd_30d"],
        metrics["pnl_sol_7d"],
        metrics["pnl_usd_7d"],
        metrics["pnl_sol_1d"],
        metrics["pnl_usd_1d"],
        metrics["avg_win_sol"],
        metrics["avg_loss_sol"],
        metrics["profit_factor"],
        metrics["max_drawdown"],
        metrics["consecutive_days_positive"],
        metrics["consecutive_weeks_positive"],
    )


async def get_smart_wallets(pool: asyncpg.Pool, threshold: float = 70.0) -> list[dict]:
    """Return all wallets with score >= threshold."""
    rows = await pool.fetch(
        """
        SELECT address, score, win_rate, total_trades,
               pnl_sol_30d, pnl_usd_30d
        FROM wallets
        WHERE score >= $1
        ORDER BY score DESC
        """,
        threshold,
    )
    return [dict(r) for r in rows]
