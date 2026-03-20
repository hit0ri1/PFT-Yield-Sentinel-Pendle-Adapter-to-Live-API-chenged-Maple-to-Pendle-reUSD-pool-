#!/usr/bin/env python3
"""
pf_pendle_live_adapter.py
─────────────────────────
Post Fiat Yield Sentinel — Multi-Pool Pendle Live Adapter
Monitors two Pendle-wrapped positions in a single run:
  1. USD AI  sUSDai Oct-2026   (Arbitrum, chain 42161) — long-dated
  2. re.xyz  reUSD Jun-2026    (Ethereum, chain 1)     — mid-duration USDC credit

POSITION HISTORY:
  Maple syrupUSDC Mar-2026 was removed on March 19, 2026.
  Exit triggered by simultaneous CRITICAL floor breach (LP APY 4.43% < Fixed 4.79%)
  and 7-day maturity WARNING. Position exited early (before Mar 26 maturity) and
  redeployed to re.xyz reUSD Jun-2026 — USDC-denominated, 11.48% LP APY at entry.
  Pool URL: https://app.pendle.finance/trade/pools/0xf5929a1c332ceab7918a4593a43db2b9ac20095f/zap/in?chain=ethereum

════════════════════════════════════════════════════════════════════════
API DISCOVERY — HOW THE ENDPOINT WAS FOUND
════════════════════════════════════════════════════════════════════════
Method: Browser DevTools Network tab inspection on app.pendle.finance

Steps:
  1. Opened app.pendle.finance/trade/pools in Chrome
  2. DevTools (F12) → Network tab → filtered by "api-v2"
  3. Identified market data endpoint from XHR waterfall:
       GET https://api-v2.pendle.finance/core/v1/{chainId}/markets/{addr}
  4. Confirmed same endpoint structure works for BOTH pools by passing
     chain=1 (Ethereum) or chain=42161 (Arbitrum) in the path.

AUTHENTICATION: None. Fully public API — no key or token required.

RATE LIMITS: ~30 requests/minute per IP (empirically observed).
  The sentinel polls every 300s by default — well within safe limits.

PATHS THAT FAILED (documented):
  /core/v1/sdk/{chainId}/markets/{addr} → HTTP 404
  /core/v2/{chainId}/markets/{addr}     → HTTP 404
  /core/v1/{chainId}/markets/{addr}     → HTTP 200 OK ✓

CONFIRMED WORKING ENDPOINT:
  GET https://api-v2.pendle.finance/core/v1/{chainId}/markets/{addr}

  The schema is IDENTICAL for all Pendle pools regardless of chain,
  underlying protocol (USD.AI, Maple, etc.), or maturity date.
  Only the pool config (chain ID, address, baselines) differs per pool.
  Adding a new Pendle-wrapped position requires only a new PendlePoolConfig.

════════════════════════════════════════════════════════════════════════
TERMINOLOGY REFERENCE  (API field → Pendle dashboard label)
════════════════════════════════════════════════════════════════════════
  aggregatedApy          "My APY"        Total LP return (primary metric)
  impliedApy             "Fixed APY"     Rate PT buyers lock in today.
                                         EXIT THRESHOLD: if LP APY drops
                                         below this, PT is better than LP.
  underlyingInterestApy  "Underlying"    Native yield from the wrapped
                                         protocol (USD.AI loans / re.xyz USDC loans)
  pendleApy              "PENDLE"        PENDLE token emissions to pool
  swapFeeApy             "Swap Fee"      Trading fees earned by LP
  maxBoostedApy           —              APY with max vePENDLE (informational)
  liquidity.usd           —              AMM pool depth (NOT TVL)

TVL NOTE — TWO SEPARATE METRICS:
  liquidity.usd          = AMM depth for swap slippage estimation
  tvl_estimated          = (floatingSy×sy_price)+(floatingPt×pt_price)
                           from extendedInfo — approximates dashboard TVL
                           (~8% overcount; apply 0.92 discount for conservative
                           position sizing limits per treasury policy)

LP PRICE ANOMALY (USDC-based pools with 18-decimal LP tokens):
  Some pools show lp.price.usd in the trillions due to an 18-vs-6 decimal
  mismatch between the LP token and the underlying USDC asset.
  The reUSD pool does NOT exhibit this anomaly — LP price and totalLp are
  normal. Always use floating supply method for TVL regardless.

════════════════════════════════════════════════════════════════════════
ALERT SAMPLE — both pools, entry baselines March 19 2026:
  USD AI  sUSDai Oct-2026:  LP 10.52% > Fixed 7.01% → HOLD (no alerts)
  re.xyz  reUSD Jun-2026:   LP 11.48% > Fixed 8.26% → HOLD (no alerts)
                             Floor threshold: LP APY < 8.26% → CRITICAL
                             TVL threshold:   TVL < $40M    → WARNING
                             Maturity window: DTM < 30d     → WARNING
════════════════════════════════════════════════════════════════════════
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
import os
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

log = logging.getLogger("pf.sentinel.pendle")

# ─────────────────────────────────────────────────────────────────────────────
# POOL CONFIG — one instance per Pendle-wrapped position
# Adding a new position = add a new PendlePoolConfig to POOL_CONFIGS
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class PendlePoolConfig:
    """
    All pool-specific configuration in one place.
    The adapter and parser are shared across all pools — only this changes.
    """
    # Identity
    name:           str
    pool_id:        str          # market contract address
    chain_id:       int          # 1=Ethereum, 42161=Arbitrum, 137=Polygon, etc.
    protocol:       str          # "USD.AI", "Maple", etc.
    maturity:       datetime

    # Position sizing
    position_usd:   float        # your deployed capital in this pool

    # Baselines — from dashboard snapshot used as ThresholdEngine reference
    apy_baseline:           float   # aggregatedApy at entry/last review
    tvl_baseline:           float   # dashboard TVL at entry/last review
    underlying_baseline:    float   # underlyingInterestApy at entry
    pendle_emission_baseline: float # pendleApy at entry

    # Per-pool threshold overrides
    # Maple credit pools have different risk profiles than yield pools
    pendle_drift_warn_pct:     float = -40.0  # WARNING if below this
    pendle_drift_critical_pct: float = -70.0  # CRITICAL if below this
    maturity_warn_days:        float = 14.0   # WARNING if DTM < this
    maturity_critical_days:    float = 7.0    # CRITICAL if DTM < this
    liquidity_warn_usd:        float = 500_000.0
    liquidity_critical_usd:    float = 100_000.0
    tvl_conservative_factor:   float = 0.92   # 8% overcount discount


# ── Pool 1: USD AI sUSDai Oct-2026 (Arbitrum) ─────────────────────────────────
POOL_USDAI = PendlePoolConfig(
    name         = "USD AI sUSDai Oct-2026",
    pool_id      = "0xcbf629c8d396b1261f81f55175afa010e94787d8",
    chain_id     = 42161,
    protocol     = "USD.AI",
    maturity     = datetime(2026, 10, 15, tzinfo=timezone.utc),
    position_usd = float(os.getenv("USDAI_POSITION_USD", "13900")),
    # Baselines from Mar-15-2026 dashboard
    apy_baseline             = 10.93,
    tvl_baseline             = 40_430_000,
    underlying_baseline      = 5.66,
    pendle_emission_baseline = 3.83,
    # Long-dated pool — standard thresholds
    maturity_warn_days     = 30.0,
    maturity_critical_days = 14.0,
    liquidity_warn_usd     = 5_000_000,
    liquidity_critical_usd = 1_000_000,
)

# ── Pool 2: re.xyz reUSD Jun-2026 (Ethereum mainnet) ─────────────────────────
# Replaced Maple syrupUSDC Mar-2026 on March 19, 2026.
# Exit rationale: simultaneous CRITICAL floor breach + 7-day maturity alert.
# Entry rationale: 11.48% LP APY (2.6x improvement), USDC-denominated,
#   +3.22pp LP premium over Fixed APY, $80M TVL, $7.7M AMM liquidity.
#
# THRESHOLD DESIGN:
#   APY floor  — primary exit signal: LP APY < impliedApy (8.26% at entry).
#                This is the same FIXED_APY_FLOOR_BREACH logic used for Maple,
#                calibrated to the reUSD entry Fixed APY of 8.26%.
#   TVL floor  — secondary signal: re.xyz credit pool health indicator.
#                Warn at 50% of $80M baseline ($40M); critical at 25% ($20M).
#                A sustained TVL drop signals capital flight from the credit pool.
#   Liquidity  — AMM depth for exit planning. $7.7M at entry.
#                Warn at $3M (slippage becomes meaningful for larger exits);
#                critical at $1M (exit may require multiple transactions).
#   PENDLE     — standard drift thresholds. 4.58pp at entry is moderate;
#                -40% warn = 2.75pp; -70% critical = 1.37pp.
#                If emissions drop to critical, structural yield (6.26%) still
#                holds but LP premium vs Fixed APY narrows — monitor closely.
#   Maturity   — 30-day warning matches quarterly review cadence.
#                Gives time to scan for a reUSD Jul/Oct pool before June 25.
POOL_REUSD = PendlePoolConfig(
    name         = "re.xyz reUSD Jun-2026",
    pool_id      = "0xf5929a1c332ceab7918a4593a43db2b9ac20095f",
    chain_id     = 1,       # Ethereum mainnet
    protocol     = "re.xyz",
    maturity     = datetime(2026, 6, 25, tzinfo=timezone.utc),
    position_usd = float(os.getenv("REUSD_POSITION_USD", "2005")),
    # Baselines from entry snapshot — March 19, 2026
    apy_baseline             = 11.48,   # aggregatedApy at entry
    tvl_baseline             = 80_100_000,  # floating supply TVL at entry
    underlying_baseline      = 6.26,    # re.xyz USDC credit yield at entry
    pendle_emission_baseline = 4.58,    # pendleApy at entry
    # Threshold overrides — calibrated for mid-duration USDC credit pool
    pendle_drift_warn_pct     = -40.0,  # standard: warn if PENDLE drops >40%
    pendle_drift_critical_pct = -70.0,  # standard: critical if drops >70%
    maturity_warn_days        = 30.0,   # warn June 1 — time to find next pool
    maturity_critical_days    = 14.0,   # critical June 11
    liquidity_warn_usd        = 3_000_000,   # $3M — slippage starts to matter
    liquidity_critical_usd    = 1_000_000,   # $1M — exit planning required
    tvl_conservative_factor   = 0.92,   # standard 8% overcount discount
)

# Registry — add future pools here
POOL_CONFIGS: list[PendlePoolConfig] = [POOL_USDAI, POOL_REUSD]


# ─────────────────────────────────────────────────────────────────────────────
# FIXTURES — confirmed field values from live API, March 18 2026
# ─────────────────────────────────────────────────────────────────────────────

_FIXTURE_USDAI: dict[str, Any] = {
    "aggregatedApy":              0.105210216167184,
    "impliedApy":                 0.0701249294816686,
    "underlyingInterestApy":      0.0647547487338742,
    "underlyingApy":              0.0647547487338742,
    "swapFeeApy":                 0.00169996924191596,
    "pendleApy":                  0.0380154831887502,
    "maxBoostedApy":              0.162233440950309,
    "liquidity":                  {"usd": 15886455.3605416},
    "tradingVolume":              {"usd": 1006913.85667621},
    "pt":                         {"price": {"usd": 0.961293045141552}},
    "sy":                         {"price": {"usd": 1.07417544239422}},
    "expiry":                     "2026-10-15T00:00:00.000Z",
    "totalPt":  2277360.30580278,
    "totalSy":  12751707.4541415,
    "totalLp":  6635929.8361886,
    "extendedInfo": {
        "floatingPt": 25533265.2567603,
        "floatingSy": 17897723.6848974,
    },
    "liquidityChange24h":              0.0117664275432143,
    "pendleApyChange24h":             -0.0359656047252882,
    "aggregatedApyChange24h":         -0.02167910581194,
    "underlyingInterestApyChange24h": -0.0107328870361027,
    "dataUpdatedAt": "2026-03-18T07:31:00.000Z",
    "_fixture": True,
}

_FIXTURE_REUSD: dict[str, Any] = {
    # Snapshot: March 19, 2026 — entry date for reUSD Jun-2026 position.
    # Source: Pendle API v1, chain 1, market 0xf5929a1c332ceab7918a4593a43db2b9ac20095f
    # These are the baseline values against which all threshold alerts are measured.
    #
    # KEY THRESHOLDS derived from this fixture:
    #   Floor breach trigger  : aggregatedApy < impliedApy → 11.48% < 8.26% (not breached at entry)
    #   TVL warn trigger      : tvl_conservative < 40_000_000 (50% of $80M baseline)
    #   PENDLE warn trigger   : pendleApy drift < -40% of 4.58% baseline → below 2.75%
    "aggregatedApy":              0.1148,     # 11.48% LP APY at entry
    "impliedApy":                 0.0826,     # 8.26%  Fixed APY — primary floor threshold
    "underlyingInterestApy":      0.0626,     # 6.26%  re.xyz USDC credit yield
    "underlyingApy":              0.0626,
    "swapFeeApy":                 0.0031,     # 0.31%  swap fees
    "pendleApy":                  0.0458,     # 4.58%  PENDLE emissions at entry
    "maxBoostedApy":              0.1624,     # 16.24% with max vePENDLE (informational)
    "liquidity":                  {"usd": 7_677_532.0},     # $7.68M AMM depth at entry
    "tradingVolume":              {"usd": 812_722.0},
    "pt":                         {"price": {"usd": 0.9789}},  # PT-reUSD-25JUN2026
    "sy":                         {"price": {"usd": 1.0672}},  # SY-reUSD
    "expiry":                     "2026-06-25T00:00:00.000Z",
    "totalPt":  1_645_091.0,
    "totalSy":  7_310_917.0,
    "totalLp":  4.627,             # normal LP token count — no decimal anomaly
    "extendedInfo": {
        "floatingPt": 81_733_097.0,    # used for TVL estimate
        "floatingSy": 13_426.0,        # floatingSy × sy_price ≈ $14.3K
        # TVL estimate = (81_733_097 × 0.9789) + (13_426 × 1.0672) ≈ $80.1M
        # tvl_conservative = $80.1M × 0.92 ≈ $73.7M
    },
    "liquidityChange24h":              0.003,
    "pendleApyChange24h":              0.046,
    "aggregatedApyChange24h":          0.031,
    "underlyingInterestApyChange24h":  0.003,
    "dataUpdatedAt": "2026-03-19T08:36:00.000Z",
    "_fixture": True,
}

FIXTURES = {
    POOL_USDAI.pool_id: _FIXTURE_USDAI,
    POOL_REUSD.pool_id: _FIXTURE_REUSD,
}


# ─────────────────────────────────────────────────────────────────────────────
# HTTP HELPER
# ─────────────────────────────────────────────────────────────────────────────

_API_BASE = "https://api-v2.pendle.finance/core/v1"

def _get_json(url: str, timeout: int = 10) -> dict[str, Any]:
    """GET url → parsed JSON. No auth required (public Pendle API)."""
    req = urllib.request.Request(
        url,
        headers={"Accept": "application/json", "User-Agent": "pf-yield-sentinel/1.0"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


# ─────────────────────────────────────────────────────────────────────────────
# PARSER — shared across all pools (API schema is identical)
# ─────────────────────────────────────────────────────────────────────────────

def _parse_market(raw: dict[str, Any], cfg: PendlePoolConfig) -> dict[str, Any]:
    """
    Maps Pendle API response fields → normalised internal dict.
    All APY values returned as percentages (× 100).

    This function is pool-agnostic — same field names work for USD AI,
    Maple, and any other Pendle-wrapped position. The only pool-specific
    inputs are the config (for maturity date) and the raw API dict.

    API differences between pools (all handled transparently):
    - Chain ID: changes the URL path, not the response schema
    - USDC-based pools: lp.price anomaly ($2.46T) — skip totalLp*price for TVL
    - Near-maturity pools: pendleApy, swapFeeApy approach zero naturally
    - extendedInfo may be absent in older pool versions — fallback to liquidity.usd
    """

    def _pct(key: str, fallback: float = 0.0) -> float:
        val = raw.get(key)
        try:
            return float(val) * 100.0 if val is not None else fallback
        except (TypeError, ValueError):
            return fallback

    def _nested(fallback: float, *path: str) -> float:
        obj = raw
        for k in path:
            if not isinstance(obj, dict):
                return fallback
            obj = obj.get(k, {})
        try:
            return float(obj)
        except (TypeError, ValueError):
            return fallback

    # ── APY fields ────────────────────────────────────────────────────────────
    lp_apy           = _pct("aggregatedApy")      # LP "My APY"
    pendle_fixed_apy = _pct("impliedApy")          # dashboard "Fixed APY"
    underlying_apy   = _pct("underlyingInterestApy") or _pct("underlyingApy")
    swap_fee_apy     = _pct("swapFeeApy")
    pendle_apy       = _pct("pendleApy")
    max_boosted_apy  = _pct("maxBoostedApy")

    # ── Asset prices ──────────────────────────────────────────────────────────
    pt_price = _nested(0.0, "pt", "price", "usd")
    sy_price = _nested(0.0, "sy", "price", "usd")

    # ── TVL via floating supply ───────────────────────────────────────────────
    # Use extendedInfo.floatingSy/floatingPt for TVL estimate.
    # This matches the dashboard TVL better than liquidity.usd (AMM depth only).
    # For USDC-based pools (Maple): totalLp * lp.price is anomalous (~$2.46T per
    # token) due to 18-vs-6 decimal mismatch. Always use floating supply instead.
    floating_sy = _nested(0.0, "extendedInfo", "floatingSy")
    floating_pt = _nested(0.0, "extendedInfo", "floatingPt")
    if floating_sy > 0 and sy_price > 0:
        tvl_estimated = (floating_sy * sy_price) + (floating_pt * pt_price)
    else:
        tvl_estimated = _nested(0.0, "liquidity", "usd")  # fallback
    tvl_conservative = tvl_estimated * cfg.tvl_conservative_factor

    amm_liquidity = _nested(0.0, "liquidity", "usd")

    # ── Maturity ─────────────────────────────────────────────────────────────
    try:
        maturity = datetime.fromisoformat(
            raw.get("expiry", "").replace("Z", "+00:00")
        )
    except (ValueError, AttributeError):
        maturity = cfg.maturity

    # ── Pool composition ─────────────────────────────────────────────────────
    total_pt = float(raw.get("totalPt", 0))
    total_sy = float(raw.get("totalSy", 0))
    total_lp = float(raw.get("totalLp", 0))
    volume   = _nested(0.0, "tradingVolume", "usd")

    # ── 24h changes ───────────────────────────────────────────────────────────
    return {
        "lp_apy":           lp_apy,
        "pendle_fixed_apy": pendle_fixed_apy,
        "underlying_apy":   underlying_apy,
        "swap_fee_apy":     swap_fee_apy,
        "pendle_apy":       pendle_apy,
        "max_boosted_apy":  max_boosted_apy,
        "amm_liquidity":    amm_liquidity,
        "tvl_estimated":    tvl_estimated,
        "tvl_conservative": tvl_conservative,
        "volume":           volume,
        "maturity":         maturity,
        "total_pt":         total_pt,
        "total_sy":         total_sy,
        "total_lp":         total_lp,
        "lp_apy_change_24h":     _pct("aggregatedApyChange24h"),
        "pendle_change_24h":     _pct("pendleApyChange24h"),
        "underlying_change_24h": _pct("underlyingInterestApyChange24h"),
        "tvl_change_24h":        float(raw.get("liquidityChange24h", 0.0)),
        "data_updated":     raw.get("dataUpdatedAt", ""),
        "is_fixture":       bool(raw.get("_fixture")),
    }


# ─────────────────────────────────────────────────────────────────────────────
# POSITION HEALTH DATACLASS (inline — mirrors pf_yield_sentinel.PositionHealth)
# ─────────────────────────────────────────────────────────────────────────────

try:
    from pf_yield_sentinel import PositionHealth, AlertPayload
except ImportError:
    @dataclass
    class PositionHealth:  # type: ignore[no-redef]
        protocol: str = ""; pool_id: str = ""; pool_name: str = ""
        apy_current: float = 0.0; apy_baseline: float = 0.0
        tvl_usd: float = 0.0; tvl_baseline_usd: float = 0.0
        utilization_ratio: float = 0.0; position_value_usd: float = 0.0
        position_baseline_usd: float = 0.0; liquidity_usd: float = 0.0
        maturity_dt: Optional[datetime] = None
        fetched_at: str = ""; is_stale: bool = False
        extra: dict = field(default_factory=dict)

        @property
        def days_to_maturity(self) -> Optional[float]:
            if not self.maturity_dt:
                return None
            return (self.maturity_dt - datetime.now(timezone.utc)).total_seconds() / 86400

    @dataclass
    class AlertPayload:    # type: ignore[no-redef]
        signal_id: str = ""; schema_version: str = ""; signal_type: str = ""
        severity: str = ""; protocol: str = ""; pool_id: str = ""; pool_name: str = ""
        metric_name: str = ""; current_value: float = 0.0; threshold_value: float = 0.0
        baseline_value: float = 0.0; drift_pct: float = 0.0; position_usd: float = 0.0
        maturity_iso: Optional[str] = None; days_to_maturity: Optional[float] = None
        timestamp: str = ""; recommended_action: str = ""; is_stale_data: bool = False
        metadata: dict = field(default_factory=dict)

        def to_json(self, indent: int = 2) -> str:
            return json.dumps(dataclasses.asdict(self), indent=indent, default=str)


# ─────────────────────────────────────────────────────────────────────────────
# POOL ADAPTER — one instance per pool, shared parsing logic
# ─────────────────────────────────────────────────────────────────────────────

class PendlePoolAdapter:
    """
    Generic adapter for any Pendle-wrapped pool.
    Instantiate with a PendlePoolConfig; the API call, parser, and health
    builder are identical for all pools — only the config differs.

    To add a new pool (e.g. a future Ethena sUSDe position):
      1. Define a new PendlePoolConfig with the market address and baselines
      2. Add it to POOL_CONFIGS
      3. Optionally add a fixture to FIXTURES for --fixture mode
    """

    def __init__(self, cfg: PendlePoolConfig) -> None:
        self.cfg = cfg

    @property
    def _url(self) -> str:
        # Same endpoint structure for all chains — only chain_id changes in path
        return f"{_API_BASE}/{self.cfg.chain_id}/markets/{self.cfg.pool_id}"

    async def fetch(self) -> PositionHealth:
        parsed, is_stale = await self._fetch_with_fallback()
        health = self._build_health(parsed, is_stale)
        self._log_summary(health)
        return health

    async def _fetch_with_fallback(self) -> tuple[dict, bool]:
        try:
            raw    = _get_json(self._url)
            parsed = _parse_market(raw, self.cfg)
            if parsed["lp_apy"] > 0:
                log.info(
                    "[Pendle:%s] Live OK — lp=%.2f%% fixed=%.2f%% "
                    "underlying=%.2f%% pendle=%.2f%% amm_liq=$%.0fK tvl_est=$%.0fK",
                    self.cfg.protocol,
                    parsed["lp_apy"], parsed["pendle_fixed_apy"],
                    parsed["underlying_apy"], parsed["pendle_apy"],
                    parsed["amm_liquidity"] / 1000,
                    parsed["tvl_estimated"] / 1000,
                )
                return parsed, False
            log.warning("[Pendle:%s] Zero LP APY returned — using fixture", self.cfg.protocol)
        except urllib.error.HTTPError as exc:
            log.error("[Pendle:%s] HTTP %s — %s", self.cfg.protocol, exc.code, self._url)
        except urllib.error.URLError as exc:
            log.error("[Pendle:%s] Network: %s", self.cfg.protocol, exc)
        except (json.JSONDecodeError, KeyError, TypeError) as exc:
            log.error("[Pendle:%s] Parse error: %s", self.cfg.protocol, exc)

        fixture = FIXTURES.get(self.cfg.pool_id, {})
        if not fixture:
            log.error("[Pendle:%s] No fixture available — returning empty", self.cfg.protocol)
        else:
            log.error("[Pendle:%s] Using STALE fixture.", self.cfg.protocol)
        return _parse_market(fixture, self.cfg), True

    def _build_health(self, p: dict, is_stale: bool) -> PositionHealth:
        cfg = self.cfg
        lp_apy       = p["lp_apy"]
        fixed_apy    = p["pendle_fixed_apy"]
        tvl          = p["tvl_estimated"] if p["tvl_estimated"] > 0 else cfg.tvl_baseline
        amm_liq      = p["amm_liquidity"]

        pt, sy = p["total_pt"], p["total_sy"]
        util   = pt / max(pt + sy, 1.0) if (pt + sy) > 0 else 0.0

        floor_breached = (lp_apy > 0) and (lp_apy < fixed_apy)

        pendle_drift = (
            (p["pendle_apy"] - cfg.pendle_emission_baseline)
            / max(cfg.pendle_emission_baseline, 0.001) * 100.0
        ) if p["pendle_apy"] > 0 else -100.0

        underlying_drift = (
            (p["underlying_apy"] - cfg.underlying_baseline)
            / max(cfg.underlying_baseline, 0.001) * 100.0
        ) if p["underlying_apy"] > 0 else -100.0

        return PositionHealth(
            protocol              = "Pendle",
            pool_id               = cfg.pool_id,
            pool_name             = cfg.name,
            apy_current           = lp_apy,
            apy_baseline          = cfg.apy_baseline,
            tvl_usd               = tvl,
            tvl_baseline_usd      = cfg.tvl_baseline,
            utilization_ratio     = round(util, 4),
            position_value_usd    = cfg.position_usd,
            position_baseline_usd = cfg.position_usd,
            liquidity_usd         = amm_liq,
            maturity_dt           = p["maturity"],
            is_stale              = is_stale,
            extra={
                # APY breakdown (dashboard-matched labels)
                "lp_apy":               round(lp_apy,               4),  # My APY
                "pendle_fixed_apy":     round(fixed_apy,            4),  # Fixed APY
                "underlying_apy":       round(p["underlying_apy"],  4),  # Underlying
                "swap_fee_apy":         round(p["swap_fee_apy"],    4),  # Swap Fee
                "pendle_emission_apy":  round(p["pendle_apy"],      4),  # PENDLE
                "max_boosted_apy":      round(p["max_boosted_apy"], 4),  # vePENDLE boost
                # TVL
                "tvl_usd_estimated":    round(tvl, 0),
                "tvl_usd_conservative": round(p["tvl_conservative"], 0),  # ×0.92 discount
                "amm_liquidity_usd":    round(amm_liq, 0),
                # Threshold signals
                "fixed_apy_floor_breached": floor_breached,
                "lp_over_fixed_premium":    round(lp_apy - fixed_apy, 4),
                # Drift vs baselines
                "pendle_emission_drift_pct":  round(pendle_drift,     2),
                "underlying_apy_drift_pct":   round(underlying_drift, 2),
                # 24h changes
                "lp_apy_change_24h":          round(p["lp_apy_change_24h"],    4),
                "pendle_change_24h":          round(p["pendle_change_24h"],    4),
                "underlying_change_24h":      round(p["underlying_change_24h"],4),
                "tvl_change_24h_pct":         round(p["tvl_change_24h"] * 100, 4),
                # Pool composition
                "total_pt":    p["total_pt"],
                "total_sy":    p["total_sy"],
                "total_lp":    p["total_lp"],
                # Metadata
                "protocol":         cfg.protocol,
                "chain_id":         cfg.chain_id,
                "market_address":   cfg.pool_id,
                "api_endpoint":     self._url,
                "data_updated":     p["data_updated"],
                "is_fixture":       p["is_fixture"],
            },
        )

    def _log_summary(self, h: PositionHealth) -> None:
        stale  = " [STALE]"         if h.is_stale else ""
        breach = " !! FLOOR BREACH" if h.extra.get("fixed_apy_floor_breached") else ""
        dtm    = f"{h.days_to_maturity:.1f}d" if h.days_to_maturity else "n/a"
        log.info(
            "[Pendle%s:%s] lp=%.2f%% fixed=%.2f%% prem=%+.2f%% "
            "pendle=%.2f%% underlying=%.2f%% amm_liq=$%.0fK dtm=%s%s",
            stale, self.cfg.protocol,
            h.apy_current,
            h.extra.get("pendle_fixed_apy", 0),
            h.extra.get("lp_over_fixed_premium", 0),
            h.extra.get("pendle_emission_apy", 0),
            h.extra.get("underlying_apy", 0),
            h.liquidity_usd / 1000,
            dtm, breach,
        )


# ─────────────────────────────────────────────────────────────────────────────
# THRESHOLD ENGINE — evaluates all alerts for one PositionHealth
# ─────────────────────────────────────────────────────────────────────────────

def evaluate_thresholds(
    health: PositionHealth,
    cfg:    PendlePoolConfig,
) -> list[AlertPayload]:
    """
    Runs all threshold checks for a single pool and returns all fired alerts.
    Per-pool thresholds are read from the PendlePoolConfig — no hardcoded values.
    """
    alerts: list[AlertPayload] = []

    a = _check_floor_breach(health, cfg)
    if a:
        alerts.append(a)

    a = _check_pendle_drift(health, cfg)
    if a:
        alerts.append(a)

    a = _check_maturity(health, cfg)
    if a:
        alerts.append(a)

    a = _check_liquidity(health, cfg)
    if a:
        alerts.append(a)

    a = _check_tvl_floor(health, cfg)
    if a:
        alerts.append(a)

    return alerts


def _make_alert(
    health:   PositionHealth,
    cfg:      PendlePoolConfig,
    sig_type: str,
    severity: str,
    metric:   str,
    current:  float,
    threshold:float,
    baseline: float,
    action:   str,
    metadata: dict,
) -> AlertPayload:
    import uuid
    return AlertPayload(
        signal_id          = str(uuid.uuid4()),
        schema_version     = "pf-signal-v1",
        signal_type        = sig_type,
        severity           = severity,
        protocol           = "Pendle",
        pool_id            = health.pool_id,
        pool_name          = health.pool_name,
        metric_name        = metric,
        current_value      = round(current,   4),
        threshold_value    = round(threshold, 4),
        baseline_value     = round(baseline,  4),
        drift_pct          = round(
            (current - threshold) / max(abs(threshold), 0.001) * 100, 2
        ),
        position_usd       = health.position_value_usd,
        maturity_iso       = health.maturity_dt.isoformat() if health.maturity_dt else None,
        days_to_maturity   = health.days_to_maturity,
        timestamp          = datetime.now(timezone.utc).isoformat(),
        recommended_action = action,
        is_stale_data      = health.is_stale,
        metadata           = metadata,
    )


def _check_floor_breach(h: PositionHealth, cfg: PendlePoolConfig) -> Optional[AlertPayload]:
    """LP APY < Fixed APY — primary exit signal for both pools."""
    if not h.extra.get("fixed_apy_floor_breached"):
        return None
    fixed = h.extra.get("pendle_fixed_apy", 0)
    return _make_alert(
        h, cfg,
        sig_type  = "FIXED_APY_FLOOR_BREACH",
        severity  = "CRITICAL",
        metric    = "lp_apy_vs_pendle_fixed_apy",
        current   = h.apy_current,
        threshold = fixed,
        baseline  = cfg.apy_baseline,
        action    = (
            f"LP APY ({h.apy_current:.2f}%) fell below Fixed APY ({fixed:.2f}%). "
            "LP is now worse than holding PT. "
            "Action: convert LP → PT to lock fixed rate, or exit to alternatives."
        ),
        metadata={
            "lp_apy":           h.apy_current,
            "pendle_fixed_apy": fixed,
            "lp_over_fixed":    h.extra.get("lp_over_fixed_premium"),
            "protocol":         cfg.protocol,
            "chain_id":         cfg.chain_id,
        },
    )


def _check_pendle_drift(h: PositionHealth, cfg: PendlePoolConfig) -> Optional[AlertPayload]:
    """PENDLE emissions significantly below baseline — leading indicator."""
    drift = h.extra.get("pendle_emission_drift_pct", 0.0)
    if drift > cfg.pendle_drift_warn_pct:
        return None
    severity = "CRITICAL" if drift < cfg.pendle_drift_critical_pct else "WARNING"
    current  = h.extra.get("pendle_emission_apy", 0)
    return _make_alert(
        h, cfg,
        sig_type  = "PENDLE_EMISSION_DRIFT",
        severity  = severity,
        metric    = "pendle_emission_apy_drift_pct",
        current   = current,
        threshold = cfg.pendle_emission_baseline,
        baseline  = cfg.pendle_emission_baseline,
        action    = (
            f"PENDLE emissions {abs(drift):.1f}% below baseline "
            f"({cfg.pendle_emission_baseline}%). "
            f"Current: {current:.4f}%. "
            "Monitor LP APY vs Fixed APY — if LP < Fixed, initiate exit."
        ),
        metadata={
            "pendle_emission_apy": current,
            "baseline":            cfg.pendle_emission_baseline,
            "drift_pct":           drift,
            "protocol":            cfg.protocol,
        },
    )


def _check_maturity(h: PositionHealth, cfg: PendlePoolConfig) -> Optional[AlertPayload]:
    """Maturity countdown — near-maturity requires exit planning."""
    dtm = h.days_to_maturity
    if dtm is None or dtm > cfg.maturity_warn_days:
        return None
    severity = "CRITICAL" if dtm <= cfg.maturity_critical_days else "WARNING"
    return _make_alert(
        h, cfg,
        sig_type  = "MATURITY_COUNTDOWN",
        severity  = severity,
        metric    = "days_to_maturity",
        current   = dtm,
        threshold = cfg.maturity_critical_days if severity == "CRITICAL" else cfg.maturity_warn_days,
        baseline  = 365.0,
        action    = (
            f"Pool matures in {dtm:.1f} days ({h.maturity_dt.date() if h.maturity_dt else 'n/a'}). "
            "Begin exit planning: PT redeems 1:1 at maturity. "
            "LP holders must unwind position — check AMM liquidity before exit."
        ),
        metadata={
            "days_to_maturity": dtm,
            "maturity_date":    h.maturity_dt.isoformat() if h.maturity_dt else None,
            "protocol":         cfg.protocol,
            "amm_liquidity":    h.liquidity_usd,
        },
    )


def _check_liquidity(h: PositionHealth, cfg: PendlePoolConfig) -> Optional[AlertPayload]:
    """Low AMM liquidity — exit may be impaired."""
    liq = h.liquidity_usd
    if liq >= cfg.liquidity_warn_usd:
        return None
    severity = "CRITICAL" if liq < cfg.liquidity_critical_usd else "WARNING"
    return _make_alert(
        h, cfg,
        sig_type  = "LOW_LIQUIDITY",
        severity  = severity,
        metric    = "amm_liquidity_usd",
        current   = liq,
        threshold = cfg.liquidity_critical_usd if severity == "CRITICAL" else cfg.liquidity_warn_usd,
        baseline  = cfg.tvl_baseline,
        action    = (
            f"AMM pool depth ${liq:,.0f} is below warning threshold "
            f"${cfg.liquidity_warn_usd:,.0f}. Exit may face material slippage. "
            "Size any redemption against available depth. "
            "Note: PT redeems at par at maturity with no slippage."
        ),
        metadata={
            "amm_liquidity_usd": liq,
            "position_usd":      h.position_value_usd,
            "position_pct_pool": round(h.position_value_usd / max(liq, 1) * 100, 2),
            "protocol":          cfg.protocol,
        },
    )


def _check_tvl_floor(h: PositionHealth, cfg: PendlePoolConfig) -> Optional[AlertPayload]:
    """
    TVL floor check — signals capital flight from the underlying credit pool.

    For credit pools (re.xyz reUSD), a sustained TVL drop is a leading indicator
    of deteriorating credit confidence — lenders exiting the underlying protocol.
    This is distinct from AMM liquidity (which measures swap depth) and can fire
    independently.

    Thresholds are derived from tvl_baseline in PendlePoolConfig:
      WARNING  : tvl_conservative < 50% of baseline
      CRITICAL : tvl_conservative < 25% of baseline

    Uses tvl_conservative (baseline × 0.92 discount factor) throughout to
    ensure alerts fire at least as early as they would against true TVL.

    Pools with no meaningful TVL signal (e.g. very small pools where TVL
    floats with a single LP) are expected to have low baselines set accordingly.
    """
    tvl = h.extra.get("tvl_usd_conservative", 0.0)
    if tvl <= 0 or cfg.tvl_baseline <= 0:
        return None  # insufficient data — skip check

    tvl_warn_threshold     = cfg.tvl_baseline * 0.50   # 50% of baseline
    tvl_critical_threshold = cfg.tvl_baseline * 0.25   # 25% of baseline

    if tvl >= tvl_warn_threshold:
        return None

    severity = "CRITICAL" if tvl < tvl_critical_threshold else "WARNING"
    drift_pct = (tvl - cfg.tvl_baseline) / cfg.tvl_baseline * 100

    return _make_alert(
        h, cfg,
        sig_type  = "TVL_FLOOR_BREACH",
        severity  = severity,
        metric    = "tvl_usd_conservative",
        current   = tvl,
        threshold = tvl_critical_threshold if severity == "CRITICAL" else tvl_warn_threshold,
        baseline  = cfg.tvl_baseline,
        action    = (
            f"Pool TVL (conservative) ${tvl:,.0f} has dropped {abs(drift_pct):.1f}% "
            f"below baseline ${cfg.tvl_baseline:,.0f}. "
            "This may indicate capital flight from the underlying credit protocol. "
            "Action: verify underlying protocol health, check if LP APY is still above "
            "Fixed APY floor, and evaluate whether to begin orderly exit."
        ),
        metadata={
            "tvl_conservative":      tvl,
            "tvl_baseline":          cfg.tvl_baseline,
            "tvl_drift_pct":         round(drift_pct, 2),
            "tvl_warn_threshold":    tvl_warn_threshold,
            "tvl_critical_threshold":tvl_critical_threshold,
            "protocol":              cfg.protocol,
        },
    )


# ─────────────────────────────────────────────────────────────────────────────
# MULTI-POOL SENTINEL — orchestrates all pools in one run
# ─────────────────────────────────────────────────────────────────────────────

class MultiPoolSentinel:
    """
    Runs all configured Pendle pool adapters concurrently and produces
    a unified alert payload covering every pool.

    Adding a new pool: add a PendlePoolConfig to POOL_CONFIGS above.
    No changes to this class needed.
    """

    def __init__(self, configs: list[PendlePoolConfig] = POOL_CONFIGS) -> None:
        self.adapters = [PendlePoolAdapter(cfg) for cfg in configs]
        self.configs  = {cfg.pool_id: cfg for cfg in configs}

    async def run(self) -> dict[str, Any]:
        # Fetch all pools concurrently
        healths = await asyncio.gather(
            *[adapter.fetch() for adapter in self.adapters],
            return_exceptions=False,
        )

        results     = []
        all_alerts  = []
        total_value = 0.0

        for health in healths:
            cfg    = self.configs[health.pool_id]
            alerts = evaluate_thresholds(health, cfg)
            all_alerts.extend(alerts)
            total_value += health.position_value_usd

            results.append({
                "pool_name":      health.pool_name,
                "protocol":       cfg.protocol,
                "chain_id":       cfg.chain_id,
                "is_stale":       health.is_stale,
                "position_usd":   health.position_value_usd,
                "apy": {
                    "lp_apy":           health.apy_current,
                    "pendle_fixed_apy": health.extra.get("pendle_fixed_apy"),
                    "lp_over_fixed":    health.extra.get("lp_over_fixed_premium"),
                    "underlying_apy":   health.extra.get("underlying_apy"),
                    "swap_fee_apy":     health.extra.get("swap_fee_apy"),
                    "pendle_emission":  health.extra.get("pendle_emission_apy"),
                    "max_boosted":      health.extra.get("max_boosted_apy"),
                },
                "tvl": {
                    "estimated":    health.extra.get("tvl_usd_estimated"),
                    "conservative": health.extra.get("tvl_usd_conservative"),
                    "amm_liquidity":health.extra.get("amm_liquidity_usd"),
                },
                "maturity": {
                    "date":             health.maturity_dt.date().isoformat() if health.maturity_dt else None,
                    "days_to_maturity": round(health.days_to_maturity, 1) if health.days_to_maturity else None,
                },
                "threshold_signals": {
                    "floor_breached":       health.extra.get("fixed_apy_floor_breached"),
                    "pendle_drift_pct":     health.extra.get("pendle_emission_drift_pct"),
                    "underlying_drift_pct": health.extra.get("underlying_apy_drift_pct"),
                },
                "changes_24h": {
                    "lp_apy":     health.extra.get("lp_apy_change_24h"),
                    "pendle":     health.extra.get("pendle_change_24h"),
                    "underlying": health.extra.get("underlying_change_24h"),
                    "amm_liq":    health.extra.get("tvl_change_24h_pct"),
                },
                "alerts_fired": [a.signal_type for a in alerts],
                "alert_payloads": [
                    json.loads(a.to_json()) for a in alerts
                ],
                "api_endpoint": health.extra.get("api_endpoint"),
                "data_updated": health.extra.get("data_updated"),
            })

        severity_rank = {"CRITICAL": 3, "WARNING": 2, "INFO": 1}
        overall = "OK"
        if all_alerts:
            top = max(all_alerts, key=lambda a: severity_rank.get(a.severity, 0))
            overall = top.severity

        return {
            "schema":          "pf-sentinel-run-v1",
            "produced_at":     datetime.now(timezone.utc).isoformat(),
            "overall_severity":overall,
            "pools_monitored": len(results),
            "alerts_total":    len(all_alerts),
            "total_position_usd": total_value,
            "pools": results,
        }


# ─────────────────────────────────────────────────────────────────────────────
# STANDALONE ENTRY POINT
# ─────────────────────────────────────────────────────────────────────────────

def _standalone_main() -> None:
    import sys

    force_fixture = "--fixture" in sys.argv

    if force_fixture:
        # Patch all adapters to skip live API calls
        async def _patched(self):
            log.info("[Pendle:%s] --fixture: skipping live API call", self.cfg.protocol)
            fixture = FIXTURES.get(self.cfg.pool_id, {})
            return _parse_market(fixture, self.cfg), True
        PendlePoolAdapter._fetch_with_fallback = _patched

    sentinel = MultiPoolSentinel()
    report   = asyncio.run(sentinel.run())

    W = 72
    print(f"\n{'=' * W}")
    print(f"  POST FIAT YIELD SENTINEL — MULTI-POOL REPORT")
    print(f"  {'FIXTURE DATA' if force_fixture else 'LIVE DATA FROM API'}")
    print(f"{'=' * W}")
    print(f"  Produced    : {report['produced_at']}")
    print(f"  Overall     : {report['overall_severity']}")
    print(f"  Pools       : {report['pools_monitored']}")
    print(f"  Alerts fired: {report['alerts_total']}")
    print(f"  Total pos.  : ${report['total_position_usd']:,.0f}")

    for pool in report["pools"]:
        stale = " [STALE]" if pool["is_stale"] else ""
        print(f"\n  {'─' * 68}")
        print(f"  POOL: {pool['pool_name']}{stale}")
        print(f"  Protocol  : {pool['protocol']}  |  Chain: {pool['chain_id']}"
              f"  |  Position: ${pool['position_usd']:,.0f}")
        print(f"  API       : {pool['api_endpoint']}")
        print(f"  Updated   : {pool['data_updated']}")
        apy = pool["apy"]
        print(f"\n  APY Breakdown:")
        print(f"    My APY (LP)        : {apy['lp_apy']:>8.4f}%")
        print(f"    Fixed APY          : {apy['pendle_fixed_apy']:>8.4f}%  ← exit threshold")
        print(f"    LP premium/deficit : {apy['lp_over_fixed']:>+8.4f}%")
        print(f"    → Underlying       : {apy['underlying_apy']:>8.4f}%")
        print(f"    → Swap Fee         : {apy['swap_fee_apy']:>8.4f}%")
        print(f"    → PENDLE           : {apy['pendle_emission']:>8.4f}%")
        print(f"    Max Boosted        : {apy['max_boosted']:>8.4f}%")
        tvl = pool["tvl"]
        print(f"\n  TVL:")
        print(f"    Estimated (float.) : ${tvl['estimated']:>14,.0f}")
        print(f"    Conservative (×.92): ${tvl['conservative']:>14,.0f}")
        print(f"    AMM Liquidity      : ${tvl['amm_liquidity']:>14,.0f}")
        mat = pool["maturity"]
        print(f"\n  Maturity  : {mat['date']}  ({mat['days_to_maturity']} days)")
        sig = pool["threshold_signals"]
        print(f"\n  Threshold Signals:")
        print(f"    Floor breached?    : {sig['floor_breached']}")
        print(f"    PENDLE drift       : {sig['pendle_drift_pct']:>+.1f}%")
        print(f"    Underlying drift   : {sig['underlying_drift_pct']:>+.1f}%")
        if pool["alerts_fired"]:
            print(f"\n  !! ALERTS FIRED: {', '.join(pool['alerts_fired'])}")
            for ap in pool["alert_payloads"]:
                print(f"\n     [{ap['severity']}] {ap['signal_type']}")
                print(f"     {ap['recommended_action']}")
        else:
            print(f"\n  ✓  No alerts — HOLD")

    print(f"\n{'─' * W}")
    print("  FULL JSON PAYLOAD (API → parser → threshold engine → unified output)")
    print(f"{'─' * W}")
    print(json.dumps(report, indent=2, default=str))
    print(f"{'=' * W}\n")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)-8s] %(name)s - %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )
    _standalone_main()
