"""
wallet_scorer.py — Smart wallet scorer powered by GMGN API.

Fetches top smart money wallets from GMGN (Solana), retrieves their 30-day
trading stats, filters by win_rate > 50% and pnl_30d > $10,000, ranks by
realized PnL, and saves the top 20 to PostgreSQL.

Usage:
    python3 services/wallet_scorer.py
    python3 services/wallet_scorer.py --top 20 --min-pnl 10000 --min-winrate 0.50
"""

import argparse
import asyncio
import json
import subprocess
import sys
import time
from pathlib import Path

import requests

import asyncpg

# Allow running from project root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from utils.config import GMGN_API_KEY, SMART_WALLET_SCORE_THRESHOLD, DB_DSN
from utils.db import get_pool, close_pool, upsert_wallet, update_wallet_score
from utils.logger import get_logger

LOG_DIR = Path("/var/log/wallet_intelligence")
log = get_logger("wallet_scorer", LOG_DIR)

# ── GMGN CLI wrapper ──────────────────────────────────────────────────────────

_GMGN_ENV = {
    **__import__("os").environ,
    "GMGN_API_KEY": GMGN_API_KEY,
}


def _run_gmgn(*args: str, timeout: int = 60) -> dict | list:
    """Run a gmgn-cli command and return parsed JSON output."""
    cmd = ["gmgn-cli", *args, "--raw"]
    log.debug("gmgn-cli %s", " ".join(args))
    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=timeout,
        env=_GMGN_ENV,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"gmgn-cli exited {result.returncode}: {result.stderr.strip()[:300]}"
        )
    return json.loads(result.stdout)


# ── Step 1: Collect smart money wallet addresses ──────────────────────────────

def fetch_smartmoney_wallets(limit: int = 200) -> list[str]:
    """
    Pull recent Smart Money trades from GMGN and return unique wallet addresses.
    Uses track smartmoney (platform-tagged smart_degen wallets, no seed needed).
    """
    log.info("Fetching Smart Money trades from GMGN (limit=%d)…", limit)
    data = _run_gmgn("track", "smartmoney", "--chain", "sol", "--limit", str(limit))

    if isinstance(data, dict):
        trades = data.get("list") or []
    elif isinstance(data, list):
        trades = data
    else:
        trades = []
    wallets: list[str] = []
    seen: set[str] = set()

    for trade in trades:
        addr = trade.get("maker") or ""
        if addr and addr not in seen:
            seen.add(addr)
            wallets.append(addr)

    log.info("Found %d unique smart money wallets in recent trades", len(wallets))
    return wallets


# ── Step 2: Fetch 30D portfolio stats via GMGN REST API ──────────────────────

_GMGN_REST_ENDPOINTS = [
    "https://gmgn.ai/api/v1/smartmoney/sol/wallets?period=30d&orderby=pnl&direction=desc&limit={limit}",
    "https://gmgn.ai/defi/quotation/v1/rank/sol/wallets/30d?orderby=pnl&direction=desc&limit={limit}",
]


def fetch_smartmoney_wallets_rest(limit: int = 20) -> dict[str, dict]:
    """
    Fetch top smart money wallets from GMGN REST API ranked by 30D PnL.
    Replaces gmgn-cli portfolio stats (which returned only 3/25 wallets).

    Tries primary endpoint first, falls back to secondary. Logs the full raw
    response so the caller can inspect the actual field names returned.

    Returns wallet_address → stats dict compatible with filter_and_rank().
    """
    headers = {
        "Authorization": f"Bearer {GMGN_API_KEY}",
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0",
    }

    raw_data = None
    for url_template in _GMGN_REST_ENDPOINTS:
        url = url_template.format(limit=limit)
        log.info("Calling GMGN REST API: %s", url)
        try:
            resp = requests.get(url, headers=headers, timeout=30)
            log.info("Response status: %d", resp.status_code)
            try:
                payload = resp.json()
                log.info("GMGN API raw response:\n%s", json.dumps(payload, indent=2))
            except ValueError:
                log.warning("Non-JSON response body: %s", resp.text[:500])
                continue

            if resp.status_code == 200:
                raw_data = payload
                break
            else:
                log.warning("Endpoint returned HTTP %d, trying next…", resp.status_code)
        except requests.RequestException as exc:
            log.warning("Request failed (%s): %s", url, exc)

    if raw_data is None:
        log.error("All GMGN REST endpoints failed — no wallet stats retrieved.")
        return {}

    # Extract wallet list; field names vary by endpoint version
    wallets_raw: list[dict] = []
    if isinstance(raw_data, list):
        wallets_raw = raw_data
    elif isinstance(raw_data, dict):
        # Walk one level of nesting looking for a list
        for key in ("data", "list", "wallets", "result", "items", "rank"):
            val = raw_data.get(key)
            if isinstance(val, list):
                wallets_raw = val
                break
            if isinstance(val, dict):
                for subkey in ("data", "list", "wallets", "result", "items", "rank"):
                    subval = val.get(subkey)
                    if isinstance(subval, list):
                        wallets_raw = subval
                        break
                if wallets_raw:
                    break

    log.info("Extracted %d wallet entries from REST response", len(wallets_raw))

    stats_by_wallet: dict[str, dict] = {}
    for item in wallets_raw:
        addr = item.get("wallet_address") or item.get("address") or item.get("wallet")
        if addr:
            stats_by_wallet[addr] = item

    return stats_by_wallet


# ── Step 3: Filter and rank ───────────────────────────────────────────────────

def filter_and_rank(
    stats_by_wallet: dict[str, dict],
    min_winrate: float,
    min_pnl_usd: float,
    top: int,
) -> list[dict]:
    """
    Filter wallets by win_rate and realized_profit, sort by realized_profit desc.
    Returns top N enriched dicts ready for DB insertion.

    Maps actual GMGN response fields:
      pnl_stat.winrate → win_rate
      realized_profit  → pnl_usd_30d
      buy + sell       → total_trades
      realized_profit_pnl → pnl_ratio (profit/cost multiplier)
    """
    ranked = []

    for address, stats in stats_by_wallet.items():
        pnl_stat = stats.get("pnl_stat") or {}

        winrate = float(pnl_stat.get("winrate") or stats.get("winrate") or 0)
        realized_profit = float(stats.get("realized_profit") or 0)
        buy_count = int(stats.get("buy") or stats.get("buy_count") or 0)
        sell_count = int(stats.get("sell") or stats.get("sell_count") or 0)
        total_trades = buy_count + sell_count
        # realized_profit_pnl is profit/cost ratio (e.g. 0.015 = 1.5% return)
        pnl_ratio = float(stats.get("realized_profit_pnl") or stats.get("pnl") or 0)

        if winrate < min_winrate:
            log.debug(
                "Skipping %s… | winrate=%.0f%% < %.0f%%",
                address[:8], winrate * 100, min_winrate * 100,
            )
            continue

        if realized_profit < min_pnl_usd:
            log.debug(
                "Skipping %s… | pnl=$%.0f < $%.0f",
                address[:8], realized_profit, min_pnl_usd,
            )
            continue

        ranked.append({
            "address": address,
            "win_rate": winrate,
            "pnl_usd_30d": realized_profit,
            "total_trades": total_trades,
            "buy_count": buy_count,
            "sell_count": sell_count,
            "pnl_ratio": pnl_ratio,
        })

    ranked.sort(key=lambda x: x["pnl_usd_30d"], reverse=True)
    return ranked[:top]


# ── Step 4: Compute score and persist ─────────────────────────────────────────

def compute_score(entry: dict) -> float:
    """
    Score 0-100 from GMGN 30D stats.

    Weights:
      win_rate          40  (good = 80%+)
      realized_pnl      40  (good = $50,000+)
      trade_volume      20  (good = 100+ trades)
    """
    score = 0.0

    # Win rate (0-40)
    score += min(entry["win_rate"] / 0.80, 1.0) * 40

    # Realized PnL in USD (0-40): $50k = max
    score += min(entry["pnl_usd_30d"] / 50_000, 1.0) * 40

    # Trade volume (0-20): 100 trades = max
    score += min(entry["total_trades"] / 100.0, 1.0) * 20

    return round(score, 2)


async def persist_wallets(pool: asyncpg.Pool, ranked: list[dict]) -> None:
    """Upsert wallet rows and write scoring results to the wallets table."""
    for entry in ranked:
        address = entry["address"]
        score = compute_score(entry)

        await upsert_wallet(pool, address)

        metrics = {
            "score": score,
            "win_rate": entry["win_rate"],
            "total_trades": entry["total_trades"],
            "pnl_sol_30d": None,          # not available from GMGN stats
            "pnl_usd_30d": entry["pnl_usd_30d"],
            "pnl_sol_7d": None,
            "pnl_usd_7d": None,
            "pnl_sol_1d": None,
            "pnl_usd_1d": None,
            "avg_win_sol": None,
            "avg_loss_sol": None,
            "profit_factor": entry["pnl_ratio"],  # pnl = realized/cost ratio
            "max_drawdown": 0.0,
            "consecutive_days_positive": 0,
            "consecutive_weeks_positive": 0,
        }
        await update_wallet_score(pool, address, metrics)

        label = "SMART" if score >= SMART_WALLET_SCORE_THRESHOLD else "     "
        log.info(
            "[%s] %s… | score=%.1f | wr=%.0f%% | pnl_30d=$%.0f | trades=%d",
            label,
            address[:8],
            score,
            entry["win_rate"] * 100,
            entry["pnl_usd_30d"],
            entry["total_trades"],
        )


# ── Main ──────────────────────────────────────────────────────────────────────

async def run(top: int, min_pnl_usd: float, min_winrate: float) -> None:
    t_start = time.monotonic()
    log.info("━━━ Wallet Scorer (GMGN) starting ━━━")
    log.info("top=%d  min_pnl=$%.0f  min_winrate=%.0f%%", top, min_pnl_usd, min_winrate * 100)

    # 1+2. Fetch smart money wallets with 30D stats via REST API
    stats_by_wallet = fetch_smartmoney_wallets_rest(limit=max(top * 2, 40))
    wallets = list(stats_by_wallet.keys())
    log.info("Received stats for %d wallets from REST API", len(stats_by_wallet))

    if not stats_by_wallet:
        log.error("No stats returned — check GMGN_API_KEY and connectivity.")
        return

    # 3. Filter and rank
    ranked = filter_and_rank(stats_by_wallet, min_winrate, min_pnl_usd, top)
    log.info("%d wallets passed filters (winrate>%.0f%%, pnl>$%.0f)", len(ranked), min_winrate * 100, min_pnl_usd)

    if not ranked:
        log.warning("No wallets passed the filters. Try lowering --min-pnl or --min-winrate.")
        return

    # 4. Persist to PostgreSQL
    pool = await get_pool()
    await persist_wallets(pool, ranked)

    smart_count = sum(1 for e in ranked if compute_score(e) >= SMART_WALLET_SCORE_THRESHOLD)

    # Save run summary
    await pool.execute(
        """
        INSERT INTO scoring_runs (wallets_scanned, smart_wallets, days_analyzed, min_trades, duration_secs)
        VALUES ($1, $2, $3, $4, $5)
        """,
        len(wallets),
        smart_count,
        30,
        0,
        round(time.monotonic() - t_start, 2),
    )

    await close_pool()

    duration = time.monotonic() - t_start
    log.info("━━━ Done in %.1fs ━━━", duration)
    log.info("")
    log.info("── Summary ──────────────────────────────────────────────")
    log.info("  Wallets scanned  : %d", len(wallets))
    log.info("  Stats retrieved  : %d", len(stats_by_wallet))
    log.info("  Passed filters   : %d", len(ranked))
    log.info("  Smart wallets    : %d  (score >= %.0f)", smart_count, SMART_WALLET_SCORE_THRESHOLD)
    log.info("  Top wallet       : %s… | pnl=$%.0f | wr=%.0f%%",
             ranked[0]["address"][:8],
             ranked[0]["pnl_usd_30d"],
             ranked[0]["win_rate"] * 100)
    log.info("─────────────────────────────────────────────────────────")


# ── CLI entrypoint ────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Score Solana smart wallets using GMGN API (30D ranking)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python3 services/wallet_scorer.py
  python3 services/wallet_scorer.py --top 20 --min-pnl 10000 --min-winrate 0.50
  python3 services/wallet_scorer.py --top 50 --min-pnl 5000 --min-winrate 0.40
        """,
    )
    parser.add_argument(
        "--top", type=int, default=20,
        help="Number of top wallets to save (default: 20)",
    )
    parser.add_argument(
        "--min-pnl", type=float, default=10_000,
        help="Minimum 30D realized PnL in USD (default: 10000)",
    )
    parser.add_argument(
        "--min-winrate", type=float, default=0.50,
        help="Minimum win rate 0.0-1.0 (default: 0.50)",
    )
    args = parser.parse_args()

    asyncio.run(run(
        top=args.top,
        min_pnl_usd=args.min_pnl,
        min_winrate=args.min_winrate,
    ))


if __name__ == "__main__":
    main()
