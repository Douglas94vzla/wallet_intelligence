"""
dashboard.py — Smart Wallet Intelligence Dashboard

Streamlit dashboard showing scored wallets from the DB, with live transaction
history pulled from Helius Enhanced API.

Run:
    streamlit run dashboard.py --server.port 8501
"""

import sys
import time
from pathlib import Path

import pandas as pd
import psycopg2
import psycopg2.extras
import requests
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))

from utils.config import (
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD,
    HELIUS_API_KEY, HELIUS_ENHANCED_URL,
)

# ── Page config ───────────────────────────────────────────────────────────────

st.set_page_config(
    page_title="Smart Wallet Intelligence",
    page_icon="🧠",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Auto-refresh every 60 s ───────────────────────────────────────────────────

REFRESH_INTERVAL = 60  # seconds

if "last_refresh" not in st.session_state:
    st.session_state.last_refresh = time.time()

elapsed = time.time() - st.session_state.last_refresh
if elapsed >= REFRESH_INTERVAL:
    st.session_state.last_refresh = time.time()
    st.rerun()

# ── DB helpers ────────────────────────────────────────────────────────────────

@st.cache_resource
def get_conn():
    """Persistent psycopg2 connection (cached across reruns)."""
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
    )


def fetch_wallets() -> pd.DataFrame:
    conn = get_conn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    address,
                    score,
                    win_rate,
                    total_trades,
                    pnl_sol_30d,
                    pnl_usd_30d,
                    last_scored
                FROM wallets
                WHERE score IS NOT NULL
                ORDER BY score DESC
                """
            )
            rows = cur.fetchall()
    except Exception:
        conn.rollback()
        raise
    return pd.DataFrame(rows) if rows else pd.DataFrame(
        columns=["address", "score", "win_rate", "total_trades",
                 "pnl_sol_30d", "pnl_usd_30d", "last_scored"]
    )


# ── Helius helpers ────────────────────────────────────────────────────────────

@st.cache_data(ttl=60, show_spinner=False)
def fetch_transactions(address: str, limit: int = 10) -> list[dict]:
    """Fetch last N transactions for a wallet via Helius Enhanced Transactions API."""
    if not HELIUS_API_KEY:
        return []
    url = f"{HELIUS_ENHANCED_URL}/addresses/{address}/transactions"
    try:
        resp = requests.get(
            url,
            params={"api-key": HELIUS_API_KEY, "limit": limit},
            timeout=10,
        )
        resp.raise_for_status()
        return resp.json()
    except Exception as exc:
        return [{"error": str(exc)}]


# ── Formatting helpers ────────────────────────────────────────────────────────

def short_addr(addr: str) -> str:
    return f"{addr[:4]}…{addr[-4:]}" if len(addr) >= 8 else addr


def fmt_pct(val) -> str:
    if val is None:
        return "—"
    return f"{float(val) * 100:.1f}%"


def fmt_sol(val) -> str:
    if val is None:
        return "—"
    sign = "+" if float(val) >= 0 else ""
    return f"{sign}{float(val):.2f} SOL"


def fmt_usd(val) -> str:
    if val is None:
        return "—"
    sign = "+" if float(val) >= 0 else ""
    return f"{sign}${float(val):,.0f}"


def score_color(score) -> str:
    if score is None:
        return "gray"
    s = float(score)
    if s >= 80:
        return "green"
    if s >= 60:
        return "orange"
    return "red"


def tx_type_icon(tx: dict) -> str:
    ttype = tx.get("type", "")
    desc = tx.get("description", "").lower()
    if "swap" in ttype.lower() or "swap" in desc:
        return "🔄"
    if "transfer" in ttype.lower():
        return "➡️"
    if "mint" in ttype.lower():
        return "🪙"
    return "📄"


# ── Sidebar filters ───────────────────────────────────────────────────────────

with st.sidebar:
    st.title("🧠 Smart Wallets")
    st.caption("Pump.fun / bonding curve tracker")
    st.divider()

    st.subheader("Filters")
    min_score = st.slider("Min Score", 0, 100, 0, step=5)
    min_win_rate = st.slider("Min Win Rate (%)", 0, 100, 0, step=5)
    min_pnl_usd = st.number_input("Min PnL 30d (USD)", value=0, step=1000)

    st.divider()
    next_refresh = int(REFRESH_INTERVAL - (time.time() - st.session_state.last_refresh))
    st.caption(f"Auto-refresh in {max(next_refresh, 0)}s")
    if st.button("Refresh now"):
        st.session_state.last_refresh = time.time()
        st.cache_data.clear()
        st.rerun()

# ── Main content ──────────────────────────────────────────────────────────────

st.title("Smart Wallet Intelligence")

# Load wallets
try:
    df = fetch_wallets()
except Exception as exc:
    st.error(f"DB connection failed: {exc}")
    st.stop()

if df.empty:
    st.info("No scored wallets in the database yet. Run `wallet_scorer.py` first.")
    st.stop()

# Apply filters
mask = (
    (df["score"].fillna(0) >= min_score) &
    (df["win_rate"].fillna(0) * 100 >= min_win_rate) &
    (df["pnl_usd_30d"].fillna(0) >= min_pnl_usd)
)
filtered = df[mask].copy()

st.caption(f"Showing **{len(filtered)}** of **{len(df)}** wallets")

if filtered.empty:
    st.warning("No wallets match the current filters.")
    st.stop()

# ── Summary metrics ───────────────────────────────────────────────────────────

col1, col2, col3, col4 = st.columns(4)
col1.metric("Total Wallets", len(filtered))
col2.metric("Avg Score", f"{filtered['score'].mean():.1f}" if not filtered['score'].isna().all() else "—")
col3.metric("Avg Win Rate", fmt_pct(filtered['win_rate'].mean()) if not filtered['win_rate'].isna().all() else "—")
col4.metric(
    "Total PnL 30d",
    fmt_usd(filtered['pnl_usd_30d'].sum()) if not filtered['pnl_usd_30d'].isna().all() else "—",
)

st.divider()

# ── Wallet table ──────────────────────────────────────────────────────────────

st.subheader("Wallet Rankings")

# Build display dataframe
display_rows = []
for _, row in filtered.iterrows():
    addr = row["address"]
    display_rows.append({
        "Address": short_addr(addr),
        "Score": f"{float(row['score']):.0f}" if row['score'] is not None else "—",
        "Win Rate": fmt_pct(row["win_rate"]),
        "PnL 30d (SOL)": fmt_sol(row["pnl_sol_30d"]),
        "PnL 30d (USD)": fmt_usd(row["pnl_usd_30d"]),
        "Trades": int(row["total_trades"]) if row["total_trades"] is not None else "—",
        "GMGN": f"https://gmgn.ai/sol/address/{addr}",
        "_address": addr,  # hidden — used for expander key
    })

display_df = pd.DataFrame(display_rows)

# Render table with clickable GMGN links via column_config
st.dataframe(
    display_df.drop(columns=["_address"]),
    use_container_width=True,
    hide_index=True,
    column_config={
        "Score": st.column_config.NumberColumn(format="%s"),
        "GMGN": st.column_config.LinkColumn("GMGN", display_text="View ↗"),
    },
)

# ── Per-wallet transaction expanders ─────────────────────────────────────────

st.divider()
st.subheader("Transaction History (last 10 per wallet)")

if not HELIUS_API_KEY:
    st.warning("HELIUS_API_KEY not set — transaction history unavailable.")
else:
    for row in display_rows:
        addr = row["_address"]
        label = (
            f"{row['Address']}  |  Score {row['Score']}  |  "
            f"{row['Win Rate']} WR  |  {row['PnL 30d (USD)']} 30d"
        )
        with st.expander(label):
            with st.spinner("Loading transactions…"):
                txs = fetch_transactions(addr)

            if not txs:
                st.caption("No transactions found.")
                continue

            if len(txs) == 1 and "error" in txs[0]:
                st.error(f"Helius error: {txs[0]['error']}")
                continue

            tx_rows = []
            for tx in txs:
                ts = tx.get("timestamp")
                dt_str = (
                    pd.Timestamp(ts, unit="s").strftime("%Y-%m-%d %H:%M")
                    if ts else "—"
                )
                fee_sol = tx.get("fee", 0) / 1e9 if tx.get("fee") else None
                native_transfers = tx.get("nativeTransfers") or []
                sol_moved = (
                    sum(abs(t.get("amount", 0)) for t in native_transfers) / 1e9
                    if native_transfers else None
                )
                token_transfers = tx.get("tokenTransfers") or []
                tokens = ", ".join(
                    t.get("mint", "")[:8] + "…"
                    for t in token_transfers[:3]
                ) or "—"

                tx_rows.append({
                    "": tx_type_icon(tx),
                    "Time": dt_str,
                    "Type": tx.get("type", "UNKNOWN"),
                    "Description": (tx.get("description") or "")[:80],
                    "SOL moved": f"{sol_moved:.4f}" if sol_moved is not None else "—",
                    "Fee (SOL)": f"{fee_sol:.6f}" if fee_sol is not None else "—",
                    "Tokens": tokens,
                    "Signature": tx.get("signature", "")[:16] + "…",
                })

            st.dataframe(
                pd.DataFrame(tx_rows),
                use_container_width=True,
                hide_index=True,
            )

            gmgn_url = f"https://gmgn.ai/sol/address/{addr}"
            st.markdown(f"[View full history on GMGN ↗]({gmgn_url})")

# ── Paper Trading section ─────────────────────────────────────────────────────

st.divider()
st.header("Paper Trading")
st.caption("Simulated portfolio following Tier-1 / Tier-2 smart wallets on Pump.fun")

INITIAL_CAPITAL_SOL = 100.0
DAILY_STOP_LOSS_SOL = 7.0


@st.cache_data(ttl=30, show_spinner=False)
def fetch_paper_summary() -> dict:
    """Return capital, PnL and position counts for the summary row."""
    conn = get_conn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    COALESCE(SUM(pnl_sol), 0)          AS pnl_cum,
                    COALESCE(SUM(CASE
                        WHEN closed_at >= date_trunc('day', NOW() AT TIME ZONE 'UTC')
                        THEN pnl_sol ELSE 0 END), 0)   AS pnl_day,
                    COUNT(*)                            AS total_closed,
                    COUNT(*) FILTER (WHERE pnl_sol > 0) AS wins
                FROM paper_trades
                """
            )
            closed = dict(cur.fetchone())

            cur.execute(
                """
                SELECT
                    COUNT(*)                        AS open_count,
                    COALESCE(SUM(amount_sol), 0)    AS deployed_sol
                FROM paper_positions
                """
            )
            open_pos = dict(cur.fetchone())
    except Exception:
        conn.rollback()
        raise

    pnl_cum    = float(closed["pnl_cum"])
    pnl_day    = float(closed["pnl_day"])
    deployed   = float(open_pos["deployed_sol"])
    capital    = INITIAL_CAPITAL_SOL + pnl_cum - deployed
    win_rate   = (
        float(closed["wins"]) / float(closed["total_closed"])
        if closed["total_closed"] else 0.0
    )

    return {
        "capital":       capital,
        "pnl_cum":       pnl_cum,
        "pnl_day":       pnl_day,
        "open_count":    int(open_pos["open_count"]),
        "deployed_sol":  deployed,
        "total_closed":  int(closed["total_closed"]),
        "wins":          int(closed["wins"]),
        "win_rate":      win_rate,
        "daily_sl_hit":  pnl_day <= -DAILY_STOP_LOSS_SOL,
    }


@st.cache_data(ttl=30, show_spinner=False)
def fetch_open_positions() -> pd.DataFrame:
    conn = get_conn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    wallet_address,
                    token_mint,
                    tier,
                    entry_price_sol,
                    current_price_sol,
                    amount_sol,
                    delay_seconds,
                    opened_at,
                    CASE
                        WHEN entry_price_sol > 0 AND current_price_sol IS NOT NULL
                        THEN (current_price_sol / entry_price_sol - 1) * amount_sol
                        ELSE NULL
                    END AS unrealized_pnl_sol,
                    CASE
                        WHEN entry_price_sol > 0 AND current_price_sol IS NOT NULL
                        THEN (current_price_sol / entry_price_sol - 1) * 100
                        ELSE NULL
                    END AS unrealized_pnl_pct
                FROM paper_positions
                ORDER BY opened_at DESC
                """
            )
            rows = cur.fetchall()
    except Exception:
        conn.rollback()
        raise
    return pd.DataFrame(rows) if rows else pd.DataFrame()


@st.cache_data(ttl=30, show_spinner=False)
def fetch_closed_trades(limit: int = 100) -> pd.DataFrame:
    conn = get_conn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    closed_at,
                    wallet_address,
                    token_mint,
                    tier,
                    amount_sol,
                    entry_price_sol,
                    exit_price_sol,
                    pnl_sol,
                    pnl_pct,
                    close_reason,
                    delay_seconds
                FROM paper_trades
                ORDER BY closed_at DESC
                LIMIT %s
                """,
                (limit,),
            )
            rows = cur.fetchall()
    except Exception:
        conn.rollback()
        raise
    return pd.DataFrame(rows) if rows else pd.DataFrame()


try:
    summary = fetch_paper_summary()
except Exception as exc:
    st.error(f"Paper trading DB error: {exc}")
    summary = None

if summary is not None:
    # ── Capital & PnL metrics ─────────────────────────────────────────────────
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric(
        "Simulated Capital",
        f"{summary['capital']:.3f} SOL",
        delta=f"{summary['pnl_cum']:+.3f} SOL (all time)",
    )
    c2.metric(
        "PnL Today",
        f"{summary['pnl_day']:+.4f} SOL",
        delta_color="inverse" if summary["pnl_day"] < 0 else "normal",
    )
    c3.metric(
        "PnL Cumulative",
        f"{summary['pnl_cum']:+.4f} SOL",
        delta_color="inverse" if summary["pnl_cum"] < 0 else "normal",
    )
    c4.metric(
        "Win Rate",
        f"{summary['win_rate']*100:.1f}%",
        f"{summary['wins']}/{summary['total_closed']} trades",
    )
    c5.metric(
        "Open Positions",
        summary["open_count"],
        f"{summary['deployed_sol']:.2f} SOL deployed",
    )

    if summary["daily_sl_hit"]:
        st.warning(
            f"DAILY STOP LOSS HIT — today PnL {summary['pnl_day']:+.4f} SOL "
            f"exceeded -{DAILY_STOP_LOSS_SOL:.0f} SOL limit. No new positions until tomorrow."
        )

    st.divider()

    # ── Open positions ────────────────────────────────────────────────────────
    st.subheader(f"Open Positions ({summary['open_count']})")

    df_open = fetch_open_positions()
    if df_open.empty:
        st.caption("No open positions.")
    else:
        display_open = []
        for _, row in df_open.iterrows():
            upnl = row.get("unrealized_pnl_sol")
            upct = row.get("unrealized_pnl_pct")
            display_open.append({
                "Wallet": short_addr(str(row["wallet_address"])),
                "Token": str(row["token_mint"])[:8] + "…",
                "Tier": int(row["tier"]),
                "Stake (SOL)": f"{float(row['amount_sol']):.2f}",
                "Entry": f"{float(row['entry_price_sol']):.8f}" if row["entry_price_sol"] else "—",
                "Current": f"{float(row['current_price_sol']):.8f}" if row["current_price_sol"] else "—",
                "Unreal. PnL": (
                    f"{float(upnl):+.4f} SOL ({float(upct):+.1f}%)"
                    if upnl is not None else "—"
                ),
                "Delay (s)": f"{float(row['delay_seconds']):.1f}" if row["delay_seconds"] else "—",
                "Opened": (
                    pd.Timestamp(row["opened_at"]).strftime("%m-%d %H:%M")
                    if row["opened_at"] is not None else "—"
                ),
                "GMGN": f"https://gmgn.ai/sol/address/{row['wallet_address']}",
            })

        st.dataframe(
            pd.DataFrame(display_open),
            use_container_width=True,
            hide_index=True,
            column_config={
                "GMGN": st.column_config.LinkColumn("GMGN", display_text="View ↗"),
            },
        )

    st.divider()

    # ── Trade history ─────────────────────────────────────────────────────────
    st.subheader("Closed Trades (last 100)")

    df_trades = fetch_closed_trades()
    if df_trades.empty:
        st.caption("No closed trades yet.")
    else:
        reason_icon = {
            "sell_detected":   "✅",
            "stop_loss":       "🛑",
            "daily_stop_loss": "⛔",
        }
        display_trades = []
        for _, row in df_trades.iterrows():
            pnl = row.get("pnl_sol")
            pct = row.get("pnl_pct")
            reason = str(row.get("close_reason") or "")
            display_trades.append({
                "":         reason_icon.get(reason, "❓"),
                "Closed":   (
                    pd.Timestamp(row["closed_at"]).strftime("%m-%d %H:%M")
                    if row["closed_at"] is not None else "—"
                ),
                "Wallet":   short_addr(str(row["wallet_address"])),
                "Token":    str(row["token_mint"])[:8] + "…",
                "Tier":     int(row["tier"]),
                "Stake":    f"{float(row['amount_sol']):.2f} SOL",
                "Entry":    f"{float(row['entry_price_sol']):.8f}" if row["entry_price_sol"] else "—",
                "Exit":     f"{float(row['exit_price_sol']):.8f}" if row["exit_price_sol"] else "—",
                "PnL (SOL)": f"{float(pnl):+.4f}" if pnl is not None else "—",
                "PnL (%)":   f"{float(pct)*100:+.1f}%" if pct is not None else "—",
                "Reason":   reason.replace("_", " "),
                "Delay (s)": f"{float(row['delay_seconds']):.1f}" if row["delay_seconds"] else "—",
            })

        st.dataframe(
            pd.DataFrame(display_trades),
            use_container_width=True,
            hide_index=True,
        )
