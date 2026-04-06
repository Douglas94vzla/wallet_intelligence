"""
wallet_analyzer.py — Advanced wallet analysis for copy-trading suitability.

Fetches up to 500 SWAP transactions per wallet from Helius Enhanced API,
pairs buy→sell events, and computes PnL, win rate, trade-duration
distribution, and a Copyability Score that reflects how easy it would be
to mirror a wallet in real time.

Run:
    python3 services/wallet_analyzer.py
    python3 services/wallet_analyzer.py --limit 5
"""

import argparse
import asyncio
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import aiohttp
import asyncpg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from utils.config import HELIUS_API_KEY, HELIUS_ENHANCED_URL, DB_DSN
from utils.db import get_pool, close_pool
from utils.logger import get_logger

LOG_DIR = Path("/var/log/wallet_intelligence")
log = get_logger("wallet_analyzer", LOG_DIR)

# ── Config ────────────────────────────────────────────────────────────────────
MAX_TXS_PER_WALLET      = 1000      # 10 pages of 100
PAGE_SIZE               = 100
HELIUS_RPS              = 2.0       # Helius free tier: ≤ 2 req/s
WALLET_TIMEOUT_SECS     = 120
MIN_TRADES_FOR_ANALYSIS = 5         # below this → INSUFFICIENT_DATA
LIMITED_DATA_THRESHOLD  = 20        # below this → LIMITED_DATA (metrics computed but flagged)
MIN_SOL_FILTER          = 0.001     # ignore dust transfers

# Recommendation thresholds
TIER1_COPYABLE  = 0.60;  TIER1_WINRATE  = 0.55;  TIER1_PNL_SOL  = 50.0
TIER2_COPYABLE  = 0.40;  TIER2_WINRATE  = 0.45;  TIER2_PNL_SOL  = 20.0

WSOL = "So11111111111111111111111111111111111111112"
DOW  = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


# ── Rate limiter ──────────────────────────────────────────────────────────────

class RateLimiter:
    """Token-bucket rate limiter (sequential requests only)."""

    def __init__(self, rps: float) -> None:
        self._interval = 1.0 / rps
        self._last     = 0.0
        self._lock     = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            now  = asyncio.get_event_loop().time()
            wait = self._interval - (now - self._last)
            if wait > 0:
                await asyncio.sleep(wait)
            self._last = asyncio.get_event_loop().time()


# ── Helius data fetching ──────────────────────────────────────────────────────

async def fetch_wallet_swaps(
    session: aiohttp.ClientSession,
    rl: RateLimiter,
    address: str,
    max_txs: int = MAX_TXS_PER_WALLET,
) -> tuple[list[dict], int]:
    """
    Paginate Helius Enhanced API (type=SWAP) until max_txs collected or
    no further pages exist. Returns (raw_txs, pages_fetched).
    """
    all_txs: list[dict] = []
    before:  Optional[str] = None
    url = f"{HELIUS_ENHANCED_URL}/addresses/{address}/transactions"
    pages = 0

    while len(all_txs) < max_txs:
        remaining = min(PAGE_SIZE, max_txs - len(all_txs))
        params: dict = {"api-key": HELIUS_API_KEY, "type": "SWAP", "limit": remaining}
        if before:
            params["before"] = before

        await rl.acquire()
        try:
            async with session.get(
                url, params=params, timeout=aiohttp.ClientTimeout(total=20)
            ) as resp:
                if resp.status == 429:
                    log.warning("Rate-limited by Helius — sleeping 10 s…")
                    await asyncio.sleep(10)
                    continue
                if resp.status != 200:
                    log.warning("Helius returned HTTP %d for %s", resp.status, address[:8])
                    break
                batch: list[dict] = await resp.json(content_type=None)
        except Exception as exc:
            log.warning("fetch_wallet_swaps(%s…): %s", address[:8], exc)
            break

        if not batch:
            break
        pages += 1
        all_txs.extend(batch)
        if len(batch) < PAGE_SIZE:
            break                           # last page
        before = batch[-1].get("signature")
        if not before:
            break

    return all_txs, pages


# ── Transaction parsing ───────────────────────────────────────────────────────

def classify_swap(tx: dict, wallet: str) -> Optional[dict]:
    """
    Classify a raw Helius transaction as a 'buy' or 'sell' for *wallet*.

    Buy:  SOL leaves wallet, non-WSOL token arrives at wallet.
    Sell: non-WSOL token leaves wallet, SOL arrives at wallet.

    Returns None for unclassifiable or dust transactions.
    """
    token_transfers  = tx.get("tokenTransfers")  or []
    native_transfers = tx.get("nativeTransfers") or []
    ts = tx.get("timestamp")
    if not ts:
        return None

    sol_out = sum(
        t["amount"] / 1e9
        for t in native_transfers
        if t.get("fromUserAccount") == wallet
    )
    sol_in = sum(
        t["amount"] / 1e9
        for t in native_transfers
        if t.get("toUserAccount") == wallet
    )

    for tt in token_transfers:
        mint = tt.get("mint", "")
        if not mint or mint == WSOL:
            continue
        token_amount = float(tt.get("tokenAmount") or 0)

        if tt.get("toUserAccount") == wallet and sol_out >= MIN_SOL_FILTER:
            return {
                "side": "buy", "token_mint": mint,
                "sol_amount": sol_out, "token_amount": token_amount,
                "timestamp": ts, "signature": tx.get("signature", ""),
            }
        if tt.get("fromUserAccount") == wallet and sol_in >= MIN_SOL_FILTER:
            return {
                "side": "sell", "token_mint": mint,
                "sol_amount": sol_in, "token_amount": token_amount,
                "timestamp": ts, "signature": tx.get("signature", ""),
            }
    return None


# ── Trade pairing ─────────────────────────────────────────────────────────────

def pair_trades(swaps: list[dict]) -> list[dict]:
    """
    Match buy→sell pairs per token_mint using FIFO.
    Duration = sell.timestamp - buy.timestamp (seconds).
    """
    swaps.sort(key=lambda s: s["timestamp"])
    open_pos: defaultdict[str, list[dict]] = defaultdict(list)
    trades: list[dict] = []

    for s in swaps:
        mint = s["token_mint"]
        if s["side"] == "buy":
            open_pos[mint].append(s)
        elif s["side"] == "sell" and open_pos[mint]:
            buy = open_pos[mint].pop(0)
            duration = max(0, s["timestamp"] - buy["timestamp"])
            buy_sol  = buy["sol_amount"]
            sell_sol = s["sol_amount"]
            trades.append({
                "token_mint":       mint,
                "buy_ts":           buy["timestamp"],
                "sell_ts":          s["timestamp"],
                "duration_seconds": duration,
                "buy_sol":          buy_sol,
                "sell_sol":         sell_sol,
                "pnl_sol":          sell_sol - buy_sol,
                "is_win":           sell_sol > buy_sol,
                "multiplier":       sell_sol / buy_sol if buy_sol > 0 else 0.0,
            })
    return trades


# ── Metrics computation ───────────────────────────────────────────────────────

def compute_metrics(address: str, raw_txs: list[dict]) -> dict:
    """
    Derive all analysis metrics from raw Helius transactions.
    Returns a flat dict suitable for DB insertion plus extra '_'-prefixed
    debug keys used only for logging.
    """
    swaps  = [s for tx in raw_txs if (s := classify_swap(tx, address))]
    trades = pair_trades(swaps)
    buys   = [s for s in swaps if s["side"] == "buy"]
    n      = len(trades)

    _base = {
        "address":                    address,
        "pnl_total_sol":              None,
        "win_rate":                   None,
        "copyable_rate":              None,
        "avg_trade_duration_seconds": None,
        "avg_entry_sol":              None,
        "best_month_pnl":             None,
        "worst_month_pnl":            None,
        "consistency_score":          None,
        "recommendation":             "INSUFFICIENT_DATA",
        "_trades":                    trades,
        "_swaps":                     swaps,
        "_n":                         n,
    }

    if n < MIN_TRADES_FOR_ANALYSIS:
        return _base

    limited = n < LIMITED_DATA_THRESHOLD

    # ── Core ─────────────────────────────────────────────────────────────────
    pnl_total    = sum(t["pnl_sol"]          for t in trades)
    win_rate     = sum(t["is_win"]            for t in trades) / n
    avg_duration = sum(t["duration_seconds"] for t in trades) / n
    avg_entry    = (sum(b["sol_amount"] for b in buys) / len(buys)) if buys else 0.0
    avg_mult     = sum(t["multiplier"]       for t in trades) / n

    # ── Copyability buckets ───────────────────────────────────────────────────
    n_under_5 = sum(1 for t in trades if t["duration_seconds"] <  5)
    n_5_45    = sum(1 for t in trades if 5 <= t["duration_seconds"] < 45)
    n_over_45 = sum(1 for t in trades if t["duration_seconds"] >= 45)
    copyable_rate = n_over_45 / n

    # ── Monthly PnL (last 6 active months) ───────────────────────────────────
    monthly: defaultdict[str, float] = defaultdict(float)
    for t in trades:
        key = datetime.fromtimestamp(t["buy_ts"], tz=timezone.utc).strftime("%Y-%m")
        monthly[key] += t["pnl_sol"]

    monthly_vals  = list(monthly.values())
    best_month    = max(monthly_vals)
    worst_month   = min(monthly_vals)
    positive_mos  = sum(1 for v in monthly_vals if v > 0)
    consistency   = (positive_mos / len(monthly_vals) * 100) if monthly_vals else 0.0

    # ── Activity patterns (for logging only) ─────────────────────────────────
    hour_cnt: defaultdict[int, int] = defaultdict(int)
    dow_cnt:  defaultdict[int, int] = defaultdict(int)
    for s in swaps:
        dt = datetime.fromtimestamp(s["timestamp"], tz=timezone.utc)
        hour_cnt[dt.hour]    += 1
        dow_cnt[dt.weekday()] += 1

    top_hours = sorted(hour_cnt, key=hour_cnt.__getitem__, reverse=True)[:3]
    top_dow   = sorted(dow_cnt,  key=dow_cnt.__getitem__,  reverse=True)[:2]

    # ── Recommendation ────────────────────────────────────────────────────────
    if limited:
        rec = "LIMITED_DATA"
    elif (copyable_rate >= TIER1_COPYABLE
            and win_rate   >= TIER1_WINRATE
            and pnl_total  >= TIER1_PNL_SOL):
        rec = "TIER_1"
    elif (copyable_rate >= TIER2_COPYABLE
            and win_rate   >= TIER2_WINRATE
            and pnl_total  >= TIER2_PNL_SOL):
        rec = "TIER_2"
    else:
        rec = "IGNORE"

    return {
        **_base,
        "pnl_total_sol":              pnl_total,
        "win_rate":                   win_rate,
        "copyable_rate":              copyable_rate,
        "avg_trade_duration_seconds": int(avg_duration),
        "avg_entry_sol":              avg_entry,
        "best_month_pnl":             best_month,
        "worst_month_pnl":            worst_month,
        "consistency_score":          consistency,
        "recommendation":             rec,
        # debug keys
        "_n_under_5":                 n_under_5,
        "_n_5_45":                    n_5_45,
        "_n_over_45":                 n_over_45,
        "_avg_mult":                  avg_mult,
        "_monthly":                   dict(monthly),
        "_top_hours":                 top_hours,
        "_top_dow":                   [DOW[d] for d in top_dow],
    }


# ── DB persistence ────────────────────────────────────────────────────────────

async def save_analysis(pool: asyncpg.Pool, m: dict) -> None:
    """Upsert analysis result to wallet_analysis (idempotent)."""
    await pool.execute(
        """
        INSERT INTO wallet_analysis (
            address, pnl_total_sol, win_rate, copyable_rate,
            avg_trade_duration_seconds, avg_entry_sol,
            best_month_pnl, worst_month_pnl, consistency_score,
            recommendation, analyzed_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,NOW())
        ON CONFLICT (address) DO UPDATE SET
            pnl_total_sol              = EXCLUDED.pnl_total_sol,
            win_rate                   = EXCLUDED.win_rate,
            copyable_rate              = EXCLUDED.copyable_rate,
            avg_trade_duration_seconds = EXCLUDED.avg_trade_duration_seconds,
            avg_entry_sol              = EXCLUDED.avg_entry_sol,
            best_month_pnl             = EXCLUDED.best_month_pnl,
            worst_month_pnl            = EXCLUDED.worst_month_pnl,
            consistency_score          = EXCLUDED.consistency_score,
            recommendation             = EXCLUDED.recommendation,
            analyzed_at                = NOW()
        """,
        m["address"],
        m.get("pnl_total_sol"),
        m.get("win_rate"),
        m.get("copyable_rate"),
        m.get("avg_trade_duration_seconds"),
        m.get("avg_entry_sol"),
        m.get("best_month_pnl"),
        m.get("worst_month_pnl"),
        m.get("consistency_score"),
        m.get("recommendation"),
    )


# ── Logging helpers ───────────────────────────────────────────────────────────

def log_wallet_detail(m: dict) -> None:
    """Emit a structured per-wallet analysis block to the log."""
    addr = m["address"]
    rec  = m["recommendation"]
    n    = m["_n"]

    if rec == "INSUFFICIENT_DATA":
        log.info(
            "[INSUFFICIENT_DATA] %s — only %d completed trades (need %d)",
            addr[:8], n, MIN_TRADES_FOR_ANALYSIS,
        )
        return

    if rec == "LIMITED_DATA":
        log.info(
            "[LIMITED_DATA] %s — only %d completed trades (full analysis needs %d)",
            addr[:8], n, LIMITED_DATA_THRESHOLD,
        )

    monthly   = m.get("_monthly", {})
    max_abs   = max((abs(v) for v in monthly.values()), default=0.001)
    last6     = sorted(monthly.items())[-6:]

    log.info("┌─ %s  (%s) ─────────────────────────────────────────", addr[:8], rec)
    log.info(
        "│  PnL total: %+.3f SOL  |  Win rate: %.1f%%  |  Completed trades: %d",
        m["pnl_total_sol"], m["win_rate"] * 100, n,
    )
    log.info(
        "│  Copyable rate: %.1f%%  "
        "(>45s: %d  |  5–45s: %d  |  <5s: %d)",
        m["copyable_rate"] * 100,
        m["_n_over_45"], m["_n_5_45"], m["_n_under_5"],
    )
    log.info(
        "│  Avg hold: %ds  |  Avg entry: %.3f SOL  |  Avg multiplier: %.2f×",
        m["avg_trade_duration_seconds"],
        m["avg_entry_sol"],
        m.get("_avg_mult", 0),
    )
    log.info(
        "│  Consistency: %.0f%%  |  Best month: %+.3f SOL  |  Worst month: %+.3f SOL",
        m["consistency_score"], m["best_month_pnl"], m["worst_month_pnl"],
    )
    log.info(
        "│  Peak hours (UTC): %s  |  Peak days: %s",
        "  ".join(f"{h:02d}h" for h in m.get("_top_hours", [])),
        "  ".join(m.get("_top_dow", [])),
    )
    for ym, pnl in last6:
        bars  = int(abs(pnl) / max_abs * 18) if max_abs > 0 else 0
        sign  = "+" if pnl >= 0 else "-"
        block = "▓" * bars
        log.info("│  %s  %s%-18s  %s%.3f SOL", ym, sign, block, sign, abs(pnl))
    log.info("└──────────────────────────────────────────────────────────────")


# ── Summary table ─────────────────────────────────────────────────────────────

def print_summary_table(results: list[dict]) -> None:
    """Print a ranked ASCII table to stdout."""
    scored = [
        r for r in results
        if r["recommendation"] not in ("INSUFFICIENT_DATA", "LIMITED_DATA")
        and r.get("copyable_rate") is not None
    ]
    # Primary sort: copyable_rate × win_rate (combined signal)
    scored.sort(
        key=lambda r: (r["copyable_rate"] or 0) * (r["win_rate"] or 0),
        reverse=True,
    )
    limited = [r for r in results if r["recommendation"] == "LIMITED_DATA"]
    insuf   = [r for r in results if r["recommendation"] == "INSUFFICIENT_DATA"]
    all_rows = scored + limited + insuf

    W = 105
    def _fmt(val, fmt, fallback="N/A"):
        try:
            return format(val, fmt)
        except (TypeError, ValueError):
            return fallback

    print()
    print("═" * W)
    print("  WALLET ANALYSIS  —  ranked by Copyable Rate × Win Rate")
    print("═" * W)
    print(
        f"  {'#':>3}  {'Address':>12}  {'PnL SOL':>10}  "
        f"{'WR%':>6}  {'Copy%':>6}  {'<5s%':>5}  "
        f"{'Hold(s)':>7}  {'Entry':>7}  {'Consist':>7}  Recommendation"
    )
    print("─" * W)

    for i, r in enumerate(all_rows, 1):
        addr  = r["address"]
        n     = r["_n"]
        pnl   = _fmt(r.get("pnl_total_sol"),              "+.2f")
        wr    = _fmt((r.get("win_rate") or 0) * 100,      ".1f")
        copy  = _fmt((r.get("copyable_rate") or 0) * 100, ".1f")
        fast  = _fmt(
            (r.get("_n_under_5") or 0) / n * 100 if n > 0 else None,
            ".1f",
        )
        dur   = _fmt(r.get("avg_trade_duration_seconds"), "d")
        entry = _fmt(r.get("avg_entry_sol"),               ".3f")
        cons  = _fmt(r.get("consistency_score"),           ".0f")
        rec   = r["recommendation"]

        print(
            f"  {i:>3}  {addr[:4]}…{addr[-4:]:>8}  {pnl:>10}  "
            f"{wr:>6}  {copy:>6}  {fast:>5}  "
            f"{dur:>7}  {entry:>7}  {cons:>6}%  {rec}"
        )

    print("─" * W)
    by_rec = defaultdict(int)
    for r in results:
        by_rec[r["recommendation"]] += 1
    summary_parts = "  ".join(f"{k}={v}" for k, v in sorted(by_rec.items()))
    print(f"  {summary_parts}  TOTAL={len(results)}")
    print("═" * W)
    print()


# ── Project tree ──────────────────────────────────────────────────────────────

_SKIP_DIRS = {".git", "__pycache__", ".venv", "venv", "node_modules", ".mypy_cache"}


def _print_tree(root: Path, prefix: str = "", depth: int = 0, max_depth: int = 3) -> None:
    if depth > max_depth:
        return
    entries = sorted(root.iterdir(), key=lambda p: (p.is_file(), p.name))
    entries = [e for e in entries if e.name not in _SKIP_DIRS and not e.name.startswith(".")]
    for i, entry in enumerate(entries):
        is_last  = i == len(entries) - 1
        branch   = "└── " if is_last else "├── "
        print(f"{prefix}{branch}{entry.name}")
        if entry.is_dir():
            extension = "    " if is_last else "│   "
            _print_tree(entry, prefix + extension, depth + 1, max_depth)


# ── Per-wallet orchestrator ───────────────────────────────────────────────────

async def analyze_wallet(
    session:  aiohttp.ClientSession,
    rl:       RateLimiter,
    pool:     asyncpg.Pool,
    address:  str,
    idx:      int,
    total:    int,
) -> dict:
    """Fetch → parse → compute → save → log for one wallet."""
    log.info("[%d/%d] %-44s fetching transactions…", idx, total, address)
    try:
        raw_txs, pages = await asyncio.wait_for(
            fetch_wallet_swaps(session, rl, address),
            timeout=WALLET_TIMEOUT_SECS,
        )
    except asyncio.TimeoutError:
        log.warning(
            "[%d/%d] %s — timed out after %ds, skipping",
            idx, total, address[:8], WALLET_TIMEOUT_SECS,
        )
        raw_txs, pages = [], 0

    swaps  = [s for tx in raw_txs if (s := classify_swap(tx, address))]
    trades = pair_trades(swaps)
    log.info(
        "[%d/%d] %s — pages=%d  raw_txs=%d  swaps=%d  paired_trades=%d",
        idx, total, address[:8], pages, len(raw_txs), len(swaps), len(trades),
    )

    metrics = compute_metrics(address, raw_txs)
    log_wallet_detail(metrics)
    await save_analysis(pool, metrics)
    return metrics


# ── Main ──────────────────────────────────────────────────────────────────────

async def run_analysis(limit: Optional[int]) -> None:
    log.info("━━━ Wallet Analyzer starting ━━━")
    pool = await get_pool()

    rows      = await pool.fetch("SELECT address FROM wallets ORDER BY address")
    addresses = [r["address"] for r in rows]
    if not addresses:
        log.warning("No wallets found in DB. Run wallet_scorer.py first.")
        await close_pool()
        return

    if limit is not None:
        addresses = addresses[:limit]

    total = len(addresses)
    log.info("Analyzing %d wallet(s) at ≤%.0f req/s (timeout %ds/wallet)",
             total, HELIUS_RPS, WALLET_TIMEOUT_SECS)

    rl        = RateLimiter(HELIUS_RPS)
    connector = aiohttp.TCPConnector(limit=4)
    results   = []

    async with aiohttp.ClientSession(connector=connector) as session:
        for i, addr in enumerate(addresses, 1):
            m = await analyze_wallet(session, rl, pool, addr, i, total)
            results.append(m)

    await close_pool()

    print_summary_table(results)

    project_root = Path(__file__).resolve().parent.parent
    print(f"\nProject: {project_root}")
    print("─" * 50)
    _print_tree(project_root)
    print()

    log.info("━━━ Wallet Analyzer done — %d wallet(s) processed ━━━", total)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Analyze wallet copy-trading suitability via Helius Enhanced API",
    )
    parser.add_argument(
        "--limit", type=int, default=None, metavar="N",
        help="Analyze only the first N wallets from the DB",
    )
    args = parser.parse_args()
    asyncio.run(run_analysis(limit=args.limit))


if __name__ == "__main__":
    main()
