"""Centralised configuration loaded from .env / environment variables."""

import os
from pathlib import Path
from dotenv import load_dotenv

# Load .env from project root (two levels up from this file)
_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(_ROOT / ".env", override=False)


def _req(key: str) -> str:
    """Return env var or raise a clear error."""
    val = os.getenv(key)
    if not val:
        raise RuntimeError(f"Required env var '{key}' is not set. Check your .env file.")
    return val


def _opt(key: str, default: str) -> str:
    return os.getenv(key, default)


# ── GMGN ──────────────────────────────────────────────────────────────────────
GMGN_API_KEY: str = _req("GMGN_API_KEY")

# ── Helius ────────────────────────────────────────────────────────────────────
HELIUS_API_KEY: str = _opt("HELIUS_API_KEY", "")
HELIUS_RPC_URL: str = _opt(
    "HELIUS_RPC_URL",
    f"https://mainnet.helius-rpc.com/?api-key={os.getenv('HELIUS_API_KEY', '')}",
)
HELIUS_WS_URL: str = _opt(
    "HELIUS_WS_URL",
    f"wss://mainnet.helius-rpc.com/?api-key={os.getenv('HELIUS_API_KEY', '')}",
)
HELIUS_ENHANCED_URL: str = "https://api.helius.xyz/v0"

# ── Telegram ──────────────────────────────────────────────────────────────────
TELEGRAM_BOT_TOKEN: str = _opt("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID: str = _opt("TELEGRAM_CHAT_ID", "")

# ── Database ──────────────────────────────────────────────────────────────────
DB_HOST: str = _opt("DB_HOST", "localhost")
DB_PORT: int = int(_opt("DB_PORT", "5433"))
DB_NAME: str = _opt("DB_NAME", "wallet_intelligence")
DB_USER: str = _opt("DB_USER", "dex_user")
DB_PASSWORD: str = _opt("DB_PASSWORD", "changeme")

DB_DSN: str = (
    f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

# ── Scoring ───────────────────────────────────────────────────────────────────
SMART_WALLET_SCORE_THRESHOLD: float = float(
    _opt("SMART_WALLET_SCORE_THRESHOLD", "70")
)
MIN_TRADES_REQUIRED: int = int(_opt("MIN_TRADES_REQUIRED", "10"))
SCORING_DAYS_DEFAULT: int = int(_opt("SCORING_DAYS_DEFAULT", "30"))

# ── Rate limiting ─────────────────────────────────────────────────────────────
HELIUS_RPS: float = float(_opt("HELIUS_REQUESTS_PER_SECOND", "8"))
DEXSCREENER_RPM: float = float(_opt("DEXSCREENER_REQUESTS_PER_MINUTE", "280"))

# ── Pump.fun ──────────────────────────────────────────────────────────────────
PUMPFUN_API_URL: str = _opt("PUMPFUN_API_URL", "https://frontend-api.pump.fun")
PUMPFUN_TOP_COINS_LIMIT: int = int(_opt("PUMPFUN_TOP_COINS_LIMIT", "50"))

# ── Misc ──────────────────────────────────────────────────────────────────────
LOG_DIR: Path = Path("/var/log/wallet_intelligence")
