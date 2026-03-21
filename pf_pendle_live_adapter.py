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

    # Trailing PENDLE APY estimate — Pendle dashboard uses an internal trailing
    # average, not spot. This field lets you store the last observed dashboard
    # PENDLE component so the Sentinel can estimate "My APY" accurately.
    # Update this whenever you check your dashboard (e.g. 1.76% = observed Mar 21).
    # Set to 0.0 to disable and show only spot.
    pendle_trailing_est:       float = 0.0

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
    apy_baseline             = 11.48,   # aggregatedApy at entry (spot PENDLE, March 19)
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
    # Observed from dashboard Mar 21, 2026 — update whenever you check My APY
    pendle_trailing_est       = 1.76,   # trailing PENDLE avg seen on dashboard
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
    # Snapshot: March 20, 2026 — updated from Pendle dashboard observation.
    # Source: Pendle dashboard screenshot + API v1, chain 1.
    # Entry snapshot (Mar 19): aggregatedApy was 11.48% — drop to 8.70% confirmed
    # as primarily driven by PENDLE emission compression (4.58% → 1.79%).
    #
    # KEY THRESHOLDS derived from this fixture:
    #   Floor breach trigger  : aggregatedApy < impliedApy → 8.70% vs 8.29% fixed
    #                           LP premium is now +0.41pp — close to trigger
    #   PENDLE warn trigger   : pendleApy drift < -40% of 4.58% baseline → below 2.75%
    #                           CURRENTLY BREACHED: 1.79% < 2.75% → WARNING fires
    #   TVL warn trigger      : tvl_conservative < 40_000_000 (50% of $80M baseline)
    # ptRoi: period return on PT from current price to par — NOT annualised
    # Annualised: 2.15% × (365/97d) = 8.09% | PT fraction ~17.1% | contribution ~1.38%
    "ptRoi":                      0.021502,   # 2.15%  PT period ROI
    "aggregatedApy":              0.0870,     # 8.70%  pool-level theoretical (secondary)
    "impliedApy":                 0.0829,     # 8.29%  Fixed APY — LP premium only +0.41pp
    "underlyingInterestApy":      0.0519,     # 5.19%  re.xyz USDC credit yield (compressed)
    "underlyingApy":              0.0519,
    "swapFeeApy":                 0.0030,     # 0.30%  swap fees (PT Yield component)
    "pendleApy":                  0.0179,     # 1.79%  PENDLE emissions — WARNING threshold breached
    "maxBoostedApy":              0.1624,     # 16.24% with max vePENDLE (informational, unchanged)
    "liquidity":                  {"usd": 7_677_532.0},     # AMM depth — assume unchanged
    "tradingVolume":              {"usd": 812_722.0},
    "pt":                         {"price": {"usd": 0.9789}},
    "sy":                         {"price": {"usd": 1.0672}},
    "expiry":                     "2026-06-25T00:00:00.000Z",
    "totalPt":  1_645_091.0,
    "totalSy":  7_310_917.0,
    "totalLp":  4.627,
    "extendedInfo": {
        "floatingPt": 81_733_097.0,
        "floatingSy": 13_426.0,
    },
    "liquidityChange24h":              0.000,
    "pendleApyChange24h":             -0.061,  # PENDLE dropped sharply
    "aggregatedApyChange24h":         -0.028,
    "underlyingInterestApyChange24h": -0.011,
    "dataUpdatedAt": "2026-03-20T13:00:00.000Z",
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
    #
    # PENDLE SMOOTHING — WHY WE USE aggregatedApy AS PRIMARY METRIC
    # ─────────────────────────────────────────────────────────────
    # The Pendle dashboard "My APY" uses this formula:
    #   underlying × sy_fraction + impliedApy × pt_fraction + pendle_trailing + swapFee
    #
    # The API's aggregatedApy is identical EXCEPT it uses the SPOT pendleApy
    # while the dashboard uses a TRAILING AVERAGE pendleApy.
    # The trailing average is not exposed as a separate API field.
    #
    # Evidence: across two measurements today (pendleApy spot 1.79% → 4.39%),
    # the dashboard PENDLE component stayed locked at ~1.76%. The spot field
    # jumped 2.63pp but the dashboard didn't move — confirming a trailing avg.
    #
    # Practical consequence: when PENDLE spot > trailing avg, aggregatedApy
    # overstates dashboard "My APY". When spot < trailing avg, it understates.
    # The gap can be 2-3pp in either direction during AIM rebalancing weeks.
    #
    # SENTINEL APPROACH:
    #   aggregatedApy  → primary metric, displayed as "Pool APY (spot PENDLE)"
    #   Decomposition  → underlying×sy + impliedApy×pt + swap shown separately
    #   pendleApy      → shown as spot with explicit "spot" label
    #   Floor trigger  → aggregatedApy < impliedApy (unchanged — conservative)
    #
    aggregated_apy   = _pct("aggregatedApy")       # primary metric
    pendle_fixed_apy = _pct("impliedApy")           # exit threshold (Fixed APY)
    underlying_apy   = _pct("underlyingInterestApy") or _pct("underlyingApy")
    swap_fee_apy     = _pct("swapFeeApy")
    pendle_apy       = _pct("pendleApy")            # SPOT — may differ from dashboard
    max_boosted_apy  = _pct("maxBoostedApy")
    pt_roi_period    = _pct("ptRoi")                # PT period ROI (not annualised)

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

    # Pool value fractions — used for APY component decomposition display
    pt_value   = total_pt * pt_price
    sy_value   = total_sy * sy_price
    pool_value = pt_value + sy_value
    pt_frac    = pt_value / pool_value if pool_value > 0 else 0.0
    sy_frac    = 1.0 - pt_frac

    # Component APY breakdown matching dashboard display labels:
    #   underlying_display = underlyingInterestApy × sy_fraction
    #   pt_display         = impliedApy × pt_fraction
    #   pendle_display     = pendleApy (spot — see note above)
    #   swap_display       = swapFeeApy
    underlying_display = underlying_apy * sy_frac
    pt_display         = pendle_fixed_apy * pt_frac

    # ── 24h changes ───────────────────────────────────────────────────────────
    my_apy_structural = underlying_display + pt_display + swap_fee_apy
    return {
        "lp_apy":             aggregated_apy,
        "my_apy_structural":  my_apy_structural,
        "aggregated_apy":     aggregated_apy,
        "pendle_fixed_apy":    pendle_fixed_apy,
        "underlying_apy":      underlying_apy,
        "swap_fee_apy":        swap_fee_apy,
        "pendle_apy":          pendle_apy,      # spot pendleApy
        "max_boosted_apy":     max_boosted_apy,
        "pt_roi_period":       pt_roi_period,
        "pt_frac":             pt_frac,
        "sy_frac":             sy_frac,
        "underlying_display":  underlying_display,  # underlying × sy_frac
        "pt_display":          pt_display,           # impliedApy × pt_frac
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
        lp_apy    = p["lp_apy"]          # aggregatedApy — primary metric
        fixed_apy = p["pendle_fixed_apy"]
        tvl       = p["tvl_estimated"] if p["tvl_estimated"] > 0 else cfg.tvl_baseline
        amm_liq   = p["amm_liquidity"]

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
                # APY breakdown — matches Pendle dashboard "My APY" breakdown
                "lp_apy":              round(lp_apy, 4),
                "my_apy_structural":   round(p.get("my_apy_structural", 0), 4),
                "pendle_fixed_apy":    round(fixed_apy, 4),
                # Dashboard component breakdown
                "underlying_apy":      round(p["underlying_apy"], 4),
                "underlying_display":  round(p.get("underlying_display", 0), 4),  # ×sy_frac
                "pt_display":          round(p.get("pt_display", 0), 4),           # impliedApy×pt_frac
                "pendle_emission_apy": round(p["pendle_apy"], 4),  # SPOT pendleApy
                "swap_fee_apy":        round(p["swap_fee_apy"], 4),
                "max_boosted_apy":     round(p["max_boosted_apy"], 4),
                "pt_roi_period":       round(p.get("pt_roi_period", 0), 4),
                "pt_frac":             round(p.get("pt_frac", 0), 4),
                "sy_frac":             round(p.get("sy_frac", 0), 4),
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
                "data_updated":          p["data_updated"],
                "is_fixture":            p["is_fixture"],
                "pendle_trailing_est":   getattr(cfg, "pendle_trailing_est", 0.0),
            },
        )

    def _log_summary(self, h: PositionHealth) -> None:
        stale  = " [STALE]"         if h.is_stale else ""
        breach = " !! FLOOR BREACH" if h.extra.get("fixed_apy_floor_breached") else ""
        dtm    = f"{h.days_to_maturity:.1f}d" if h.days_to_maturity else "n/a"
        # data_updated is Pendle's dataUpdatedAt — proves data is fresh from API
        updated = (h.extra.get("data_updated") or "?")[:16]
        log.info(
            "[Pendle%s:%s] myApy=%.2f%% fixed=%.2f%% prem=%+.2f%% "
            "pendle=%.2f%% underlying=%.2f%% amm_liq=$%.0fK dtm=%s  "
            "api_updated=%s%s",
            stale, self.cfg.protocol,
            h.apy_current,
            h.extra.get("pendle_fixed_apy", 0),
            h.extra.get("lp_over_fixed_premium", 0),
            h.extra.get("pendle_emission_apy", 0),
            h.extra.get("underlying_apy", 0),
            h.liquidity_usd / 1000,
            dtm, updated, breach,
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


# ═════════════════════════════════════════════════════════════════════════════
# MORPHO VAULT ADAPTER
# ═════════════════════════════════════════════════════════════════════════════
#
# Monitors ERC-4626 vaults deployed on Morpho Blue (curator model).
# Distinct from Pendle: no maturity, no LP vs PT decision, open-ended yield.
#
# API DISCOVERY
# ─────────────
# Source: app.morpho.org GraphQL endpoint, discovered via DevTools Network tab
#   (Fetch/XHR filter on the vault dashboard page).
#
# ENDPOINT : https://app.morpho.org/api/graphql
# METHOD   : POST
# AUTH     : None — public GraphQL API
# HEADERS  : Content-Type: application/json          (required — CSRF protection)
#            x-apollo-operation-name: <operationName> (required — Apollo CSRF guard)
#
# CSRF NOTE: A bare GET request returns:
#   "This operation has been blocked as a potential Cross-Site Request Forgery"
#   Both headers must be present on every POST. No API key or token needed.
#
# OPERATION: GetVaultPerformanceApy
# VARIABLES: { "address": "<vault_address>", "chainId": <int> }
#
# CONFIRMED WORKING — March 19, 2026 — Steakhouse Reservoir USDC vault:
#   vault address : 0xbeEF346d7099865208Ff331e4f648f4154DDAa05
#   chain ID      : 1 (Ethereum)
#
# KEY FIELD MAPPING  (API → Sentinel concept)
# ───────────────────────────────────────────
#   state.netApy                        Total yield including all rewards (primary metric)
#   state.apy                           Base lending yield only (structural floor)
#   state.totalAssets                   Raw vault TVL in asset's native decimals
#                                       → divide by 10^asset.decimals for USD value
#                                       → USDC: divide by 1e6
#   state.rewards[].supplyApr           Per-reward-token APR (DAM, MORPHO, etc.)
#   state.avgNetApyExcludingRewards   7-day rolling average (excl. rewards)
#   state.avgNetApyExcludingRewards  30-day rolling average (excl. rewards)
#   state.avgNetApyExcludingRewards 90-day rolling average (excl. rewards)
#   state.fee                           Vault performance fee (0 = no fee)
#   state.allocation[].supplyAssetsUsd  USD deployed to each underlying market
#
# NO MATURITY: Morpho vaults are open-ended. No MATURITY_COUNTDOWN alert.
# NO LP FLOOR: No PT comparison. Replaced by APY_FLOOR_BREACH on netApy.
#
# VAULT: Steakhouse Reservoir USDC — March 19, 2026 snapshot
#   netApy         : 5.66%   (base 3.28% + DAM 2.18% + MORPHO 0.20%)
#   TVL            : $128.5M
#   fee            : 0%
#   collateral     : wsrUSD (Wrapped Savings rUSD) — 99.99% of vault
#   7d avg (excl.) : 3.43%   ← used as APY warn threshold baseline
#   30d avg (excl.): 3.24%
#   90d avg (excl.): 4.17%
# ═════════════════════════════════════════════════════════════════════════════

_MORPHO_GRAPHQL_URL = "https://app.morpho.org/api/graphql"
_MORPHO_OPERATION   = "GetVaultPerformanceApy"

# Persisted query hash from DevTools. Apollo APQ: server has this cached by hash.
# We send hash + variables only — no query body, avoids complexity limits.
_MORPHO_APQ_HASH = "c8001837d665e2a06d5956475d6933d882e84e5692d5c12f1db88c35b8845fd1"

# Trimmed POST fallback — used only if APQ returns PersistedQueryNotFound.
_MORPHO_QUERY = """
query GetVaultPerformanceApy($address: String!, $chainId: Int!) {
  vaultByAddress(address: $address, chainId: $chainId) {
    address
    asset { symbol decimals priceUsd }
    state {
      apy
      netApy
      fee
      totalAssets
      avgNetApyExcludingRewards
      avgNetApyExcludingRewards
      avgNetApyExcludingRewards
      rewards { asset { symbol } supplyApr }
      allocation {
        supplyAssetsUsd
        market {
          collateralAsset { symbol }
          state { rewards { asset { symbol } supplyApr } }
        }
      }
    }
  }
}
""".strip()


@dataclass
class MorphoVaultConfig:
    """
    Configuration for one Morpho curator vault position.

    Unlike PendlePoolConfig, there is no maturity date — Morpho vaults
    are open-ended. Threshold logic uses absolute APY levels rather than
    LP-vs-PT comparisons.

    All APY values stored as percentages (e.g. 5.66, not 0.0566).
    """
    # Identity
    name:           str
    vault_address:  str          # ERC-4626 vault contract
    chain_id:       int          # 1 = Ethereum mainnet
    protocol:       str          # curator name, e.g. "Steakhouse Financial"
    asset_decimals: int          # underlying asset decimals (USDC = 6)

    # Position
    position_usd:   float

    # Baselines — from entry snapshot
    net_apy_baseline:  float     # state.netApy at entry/last review (%)
    base_apy_baseline: float     # state.apy at entry (structural floor, %)
    tvl_baseline:      float     # totalAssets / 10^decimals at entry ($)

    # APY thresholds — absolute levels, not drift %
    # Warn/critical based on rolling average context at entry:
    #   warn  ≈ 30-day avg net APY excl. rewards (structural base)
    #   crit  ≈ 30-day avg × 0.75 (significant deterioration)
    apy_warn_pct:   float = 3.5   # WARNING  if netApy drops below this
    apy_crit_pct:   float = 2.5   # CRITICAL if netApy drops below this

    # TVL thresholds — capital flight signal
    tvl_warn_frac:  float = 0.50  # WARNING  if TVL < 50% of baseline
    tvl_crit_frac:  float = 0.25  # CRITICAL if TVL < 25% of baseline

    # Base APY thresholds — structural yield (excl. rewards) floor
    base_apy_warn_pct:  float = 2.0   # WARNING  if base lending yield collapses
    base_apy_crit_pct:  float = 1.0   # CRITICAL


# ── Vault: Steakhouse Reservoir USDC ─────────────────────────────────────────
VAULT_STEAKHOUSE_RESERVOIR = MorphoVaultConfig(
    name           = "Steakhouse Reservoir USDC",
    vault_address  = "0xbeEF346d7099865208Ff331e4f648f4154DDAa05",
    chain_id       = 1,
    protocol       = "Steakhouse Financial",
    asset_decimals = 6,          # USDC
    position_usd   = float(os.getenv("MORPHO_STEAKHOUSE_USD", "0")),
    # Baselines — March 19, 2026 snapshot
    net_apy_baseline  = 5.66,    # netApy including DAM + MORPHO rewards
    base_apy_baseline = 3.28,    # base lending yield (wsrUSD/USDC market)
    tvl_baseline      = 128_481_212,
    # Thresholds calibrated to 30-day rolling average (3.24% excl. rewards)
    apy_warn_pct      = 3.5,     # below 30d avg → rewards may have been cut
    apy_crit_pct      = 2.5,     # severe deterioration
    base_apy_warn_pct = 2.0,     # structural lending yield floor warning
    base_apy_crit_pct = 1.0,     # structural lending yield critical
    tvl_warn_frac     = 0.50,    # warn at $64M (50% of $128M)
    tvl_crit_frac     = 0.25,    # critical at $32M (25%)
)

# Registry — add future Morpho vaults here
MORPHO_VAULT_CONFIGS: list[MorphoVaultConfig] = [VAULT_STEAKHOUSE_RESERVOIR]


# ── Fixture — confirmed live values March 19, 2026 ───────────────────────────
_FIXTURE_MORPHO_STEAKHOUSE: dict[str, Any] = {
    # Source: GetVaultPerformanceApy response, March 19, 2026
    # Vault: Steakhouse Reservoir USDC (0xbeEF346...DDAa05)
    "vaultByAddress": {
        "address": "0xbeEF346d7099865208Ff331e4f648f4154DDAa05",
        "asset": {"symbol": "USDC", "decimals": 6, "priceUsd": 0.9999},
        "state": {
            "apy":     0.032770961418038695,  # 3.28% base lending yield
            "netApy":  0.05660934616626452,   # 5.66% total incl. rewards
            "fee":     0,
            "totalAssets": 128_481_212_032_100,  # raw USDC units ÷ 1e6 = $128.5M
            "avgNetApyExcludingRewards":    0.034325587439248295,  # 3.43%
            "avgNetApyExcludingRewards":   0.03242249696473798,   # 3.24%
            "avgNetApyExcludingRewards": 0.04168803744297911,   # 4.17%
            "rewards": [
                # DAM = Reservoir governance token incentive
                {"asset": {"symbol": "DAM",    "priceUsd": 0.02859}, "supplyApr": 0.0218416856581708},
            ],
            "allocation": [
                # Primary market: wsrUSD/USDC — 99.99% of vault
                {
                    "supplyAssetsUsd": 128_469_105.77,
                    "market": {
                        "uniqueKey": "0x1590cb22d797e226df92ebc6e0153427e207299916e7e4e53461389ad68272fb",
                        "collateralAsset": {"symbol": "wsrUSD"},
                        "loanAsset":       {"symbol": "USDC"},
                        "state": {"rewards": [
                            {"asset": {"symbol": "MORPHO"}, "supplyApr": 0.00200004810351351},
                        ]},
                    },
                },
            ],
        },
        "_fixture": True,
    }
}

MORPHO_FIXTURES: dict[str, Any] = {
    VAULT_STEAKHOUSE_RESERVOIR.vault_address.lower(): _FIXTURE_MORPHO_STEAKHOUSE,
}


# ─────────────────────────────────────────────────────────────────────────────
# MORPHO VAULT ADAPTER
# ─────────────────────────────────────────────────────────────────────────────

class MorphoVaultAdapter:
    """
    Adapter for a single Morpho curator vault.

    Fetches vault state via GraphQL POST, parses APY + TVL + rewards,
    builds a PositionHealth, and evaluates all alert thresholds.

    INTEGRATION STUB: _fetch_with_fallback contains the live GraphQL call.
    Falls back to fixture data on any network or parse error.
    """

    def __init__(self, cfg: MorphoVaultConfig) -> None:
        self.cfg = cfg

    async def fetch(self) -> PositionHealth:
        parsed, is_stale = await self._fetch_with_fallback()
        health = self._build_health(parsed, is_stale)
        self._log_summary(health)
        return health

    async def _fetch_with_fallback(self) -> tuple[dict, bool]:
        """
        POST-only fetch for Morpho GraphQL.

        APQ GET is not used — Apollo's CSRF check blocks GET requests from
        non-browser Python clients even with correct headers. POST with
        Content-Type: application/json + apollo-require-preflight satisfies
        the CSRF requirement reliably.

        On any failure, raises ConnectionError with the full Apollo error body
        so the sentinel aborts with a meaningful message.
        """
        _HEADERS = {
            "Content-Type":             "application/json",
            "x-apollo-operation-name":  _MORPHO_OPERATION,
            "apollo-require-preflight": "true",
            "Accept":                   "application/json",
            "Origin":                   "https://app.morpho.org",
            "Referer":                  "https://app.morpho.org/",
            "User-Agent":               "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
        }

        def _read_body(exc) -> str:
            try:
                return exc.read().decode("utf-8", errors="replace")[:600]
            except Exception:
                return "(unreadable)"

        try:
            payload = json.dumps({
                "operationName": _MORPHO_OPERATION,
                "variables": {
                    "address": self.cfg.vault_address,
                    "chainId": self.cfg.chain_id,
                },
                "query": _MORPHO_QUERY,
            }).encode("utf-8")

            req = urllib.request.Request(
                _MORPHO_GRAPHQL_URL, data=payload,
                headers=_HEADERS, method="POST",
            )
            with urllib.request.urlopen(req, timeout=15) as resp:
                raw = json.loads(resp.read().decode("utf-8"))

            # Apollo can return HTTP 200 with errors inside the JSON body
            errors = raw.get("errors")
            if errors:
                raise ConnectionError(
                    f"[Morpho:{self.cfg.protocol}] GraphQL errors: "
                    + "; ".join((e.get("message","?"))[:120] for e in errors)
                )

            vault  = (raw.get("data") or {}).get("vaultByAddress") or {}
            parsed = self._parse_vault(vault)

            if parsed["net_apy"] > 0:
                log.info(
                    "[Morpho:%s] Live OK — netApy=%.2f%% baseApy=%.2f%% "
                    "TVL=$%.0fM rewards=%s",
                    self.cfg.protocol, parsed["net_apy"], parsed["base_apy"],
                    parsed["tvl_usd"] / 1_000_000,
                    ", ".join(f"{r['symbol']} {r['apr_pct']:.2f}%" for r in parsed["rewards"]),
                )
                return parsed, False

            raise ConnectionError(
                f"[Morpho:{self.cfg.protocol}] API returned zero netApy — "
                "possible empty vault state or schema change."
            )

        except urllib.error.HTTPError as exc:
            body = _read_body(exc)
            raise ConnectionError(
                f"[Morpho:{self.cfg.protocol}] HTTP {exc.code} — Apollo: {body}"
            ) from exc
        except urllib.error.URLError as exc:
            raise ConnectionError(
                f"[Morpho:{self.cfg.protocol}] Network failure: {exc} — "
                "cannot reach app.morpho.org."
            ) from exc
    def _parse_vault(self, vault: dict) -> dict:
        """
        Maps GraphQL vaultByAddress response → normalised internal dict.

        totalAssets is in raw asset units (e.g. USDC with 6 decimals).
        Divide by 10^asset.decimals to get USD value.
        asset.priceUsd is used for any minor peg deviations (USDC ~$1.00).
        """
        state = vault.get("state") or {}
        asset = vault.get("asset") or {}

        decimals  = asset.get("decimals", self.cfg.asset_decimals)
        price_usd = asset.get("priceUsd", 1.0) or 1.0

        net_apy  = (state.get("netApy")  or 0) * 100
        base_apy = (state.get("apy")     or 0) * 100
        fee      = (state.get("fee")     or 0) * 100

        raw_assets = state.get("totalAssets") or 0
        tvl_usd = (raw_assets / (10 ** decimals)) * price_usd

        # avgNetApyExcludingRewards — rolling avg net APY excluding token rewards
        avg_net_apy = (state.get("avgNetApyExcludingRewards") or 0) * 100
        weekly_avg  = avg_net_apy  # single field — same value for all rolling windows
        monthly_avg = avg_net_apy
        qtly_avg    = avg_net_apy

        # Rewards: each entry has asset.symbol + supplyApr
        rewards = []
        for r in (state.get("rewards") or []):
            sym = (r.get("asset") or {}).get("symbol", "?")
            apr = (r.get("supplyApr") or 0) * 100
            rewards.append({"symbol": sym, "apr_pct": apr})

        # Market-level MORPHO rewards (from allocation[].market.state.rewards)
        morpho_market_apr = 0.0
        for alloc in (state.get("allocation") or []):
            mkt_state = (alloc.get("market") or {}).get("state") or {}
            for mr in (mkt_state.get("rewards") or []):
                sym = (mr.get("asset") or {}).get("symbol", "")
                if sym == "MORPHO":
                    morpho_market_apr += (mr.get("supplyApr") or 0) * 100
        if morpho_market_apr > 0:
            # Add MORPHO as a reward if not already present
            if not any(r["symbol"] == "MORPHO" for r in rewards):
                rewards.append({"symbol": "MORPHO", "apr_pct": morpho_market_apr})

        # Primary market allocation
        allocations = []
        for a in (state.get("allocation") or []):
            usd = a.get("supplyAssetsUsd") or 0
            col = ((a.get("market") or {}).get("collateralAsset") or {}).get("symbol", "idle")
            allocations.append({"collateral": col, "supply_usd": usd})

        return {
            "net_apy":    net_apy,
            "base_apy":   base_apy,
            "fee":        fee,
            "tvl_usd":    tvl_usd,
            "weekly_avg": weekly_avg,
            "monthly_avg":monthly_avg,
            "qtly_avg":   qtly_avg,
            "rewards":    rewards,
            "allocations":allocations,
            "is_fixture": bool(vault.get("_fixture")),
        }

    def _build_health(self, p: dict, is_stale: bool) -> PositionHealth:
        cfg = self.cfg
        # Summarise reward APYs for extra dict
        reward_summary = {r["symbol"]: round(r["apr_pct"], 4) for r in p["rewards"]}
        reward_total   = sum(r["apr_pct"] for r in p["rewards"])

        # APY drift vs baseline
        net_apy_drift_pct = (
            (p["net_apy"] - cfg.net_apy_baseline) / max(cfg.net_apy_baseline, 0.001) * 100
        )
        base_apy_drift_pct = (
            (p["base_apy"] - cfg.base_apy_baseline) / max(cfg.base_apy_baseline, 0.001) * 100
        )

        # TVL conservative (same 0.92 factor as Pendle for consistency)
        tvl_conservative = p["tvl_usd"] * 0.92

        return PositionHealth(
            protocol              = "Morpho",
            pool_id               = cfg.vault_address,
            pool_name             = cfg.name,
            apy_current           = p["net_apy"],
            apy_baseline          = cfg.net_apy_baseline,
            tvl_usd               = p["tvl_usd"],
            tvl_baseline_usd      = cfg.tvl_baseline,
            utilization_ratio     = 0.0,   # not applicable for vaults
            position_value_usd    = cfg.position_usd,
            position_baseline_usd = cfg.position_usd,
            liquidity_usd         = p["tvl_usd"],   # vault TVL = effective liquidity
            maturity_dt           = None,            # open-ended — no maturity
            is_stale              = is_stale,
            extra={
                # APY breakdown
                "net_apy":           round(p["net_apy"],  4),
                "base_apy":          round(p["base_apy"], 4),
                "reward_apy_total":  round(reward_total,  4),
                "rewards":           reward_summary,
                "fee_pct":           round(p["fee"],      4),
                # Rolling averages
                "weekly_avg_apy":    round(p["weekly_avg"],  4),
                "monthly_avg_apy":   round(p["monthly_avg"], 4),
                "qtly_avg_apy":      round(p["qtly_avg"],    4),
                # TVL
                "tvl_usd":           round(p["tvl_usd"], 0),
                "tvl_conservative":  round(tvl_conservative, 0),
                # APY drift vs baselines
                "net_apy_drift_pct":  round(net_apy_drift_pct,  2),
                "base_apy_drift_pct": round(base_apy_drift_pct, 2),
                # Allocation summary
                "allocations":        p["allocations"],
                # Metadata
                "vault_address":      cfg.vault_address,
                "chain_id":           cfg.chain_id,
                "pendle_trailing_est":  getattr(cfg, "pendle_trailing_est", 0.0),
                "protocol":           cfg.protocol,
                "graphql_endpoint":   _MORPHO_GRAPHQL_URL,
                "is_fixture":         p["is_fixture"],
            },
        )

    def _log_summary(self, h: PositionHealth) -> None:
        stale = " [STALE]" if h.is_stale else ""
        rewards_str = ", ".join(
            f"{sym} {pct:.2f}%"
            for sym, pct in (h.extra.get("rewards") or {}).items()
        )
        log.info(
            "[Morpho%s:%s] netApy=%.2f%% baseApy=%.2f%% rewards=[%s] TVL=$%.0fM",
            stale, self.cfg.protocol,
            h.apy_current,
            h.extra.get("base_apy", 0),
            rewards_str,
            h.tvl_usd / 1_000_000,
        )


# ─────────────────────────────────────────────────────────────────────────────
# MORPHO THRESHOLD ENGINE
# ─────────────────────────────────────────────────────────────────────────────

def evaluate_morpho_thresholds(
    health: PositionHealth,
    cfg:    MorphoVaultConfig,
) -> list[AlertPayload]:
    """
    Runs all Morpho vault alert checks. No LP floor or maturity checks —
    those are Pendle-specific. Morpho checks:
      1. NET_APY_FLOOR     — total yield (incl. rewards) below warn/crit level
      2. BASE_APY_FLOOR    — structural lending yield (excl. rewards) collapsed
      3. TVL_FLOOR_BREACH  — capital flight from vault
    """
    alerts: list[AlertPayload] = []
    for check in (_morpho_check_net_apy, _morpho_check_base_apy, _morpho_check_tvl):
        a = check(health, cfg)
        if a:
            alerts.append(a)
    return alerts


def _morpho_make_alert(
    health:   PositionHealth,
    cfg:      MorphoVaultConfig,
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
        protocol           = "Morpho",
        pool_id            = health.pool_id,
        pool_name          = health.pool_name,
        metric_name        = metric,
        current_value      = round(current,    4),
        threshold_value    = round(threshold,  4),
        baseline_value     = round(baseline,   4),
        drift_pct          = round(
            (current - threshold) / max(abs(threshold), 0.001) * 100, 2
        ),
        position_usd       = health.position_value_usd,
        maturity_iso       = None,   # no maturity for Morpho vaults
        days_to_maturity   = None,
        timestamp          = datetime.now(timezone.utc).isoformat(),
        recommended_action = action,
        is_stale_data      = health.is_stale,
        metadata           = metadata,
    )


def _morpho_check_net_apy(h: PositionHealth, cfg: MorphoVaultConfig) -> Optional[AlertPayload]:
    """Total netApy (incl. all rewards) below threshold — rewards may have been cut."""
    net = h.apy_current
    if net >= cfg.apy_warn_pct:
        return None
    severity = "CRITICAL" if net < cfg.apy_crit_pct else "WARNING"
    rewards  = h.extra.get("rewards", {})
    return _morpho_make_alert(
        h, cfg,
        sig_type  = "MORPHO_NET_APY_FLOOR",
        severity  = severity,
        metric    = "net_apy_pct",
        current   = net,
        threshold = cfg.apy_crit_pct if severity == "CRITICAL" else cfg.apy_warn_pct,
        baseline  = cfg.net_apy_baseline,
        action    = (
            f"Vault net APY {net:.2f}% has fallen below the {severity.lower()} "
            f"threshold of {cfg.apy_warn_pct:.1f}%. "
            f"Current reward breakdown: {rewards}. "
            "Check whether DAM or MORPHO reward programs have been reduced or ended. "
            "Compare against base APY to determine if structural yield is intact."
        ),
        metadata={
            "net_apy":         net,
            "base_apy":        h.extra.get("base_apy"),
            "rewards":         rewards,
            "monthly_avg_apy": h.extra.get("monthly_avg_apy"),
            "protocol":        cfg.protocol,
        },
    )


def _morpho_check_base_apy(h: PositionHealth, cfg: MorphoVaultConfig) -> Optional[AlertPayload]:
    """Base lending APY (excl. rewards) collapsed — indicates borrower demand drop."""
    base = h.extra.get("base_apy", 0.0)
    if base >= cfg.base_apy_warn_pct:
        return None
    severity = "CRITICAL" if base < cfg.base_apy_crit_pct else "WARNING"
    return _morpho_make_alert(
        h, cfg,
        sig_type  = "MORPHO_BASE_APY_FLOOR",
        severity  = severity,
        metric    = "base_apy_pct",
        current   = base,
        threshold = cfg.base_apy_crit_pct if severity == "CRITICAL" else cfg.base_apy_warn_pct,
        baseline  = cfg.base_apy_baseline,
        action    = (
            f"Vault base lending APY {base:.2f}% (excluding rewards) has fallen below "
            f"{cfg.base_apy_warn_pct:.1f}%. This reflects reduced borrowing demand "
            "against wsrUSD collateral, not a reward program change. "
            "Evaluate whether total yield (base + rewards) still justifies the position."
        ),
        metadata={
            "base_apy":       base,
            "net_apy":        h.apy_current,
            "baseline":       cfg.base_apy_baseline,
            "protocol":       cfg.protocol,
        },
    )


def _morpho_check_tvl(h: PositionHealth, cfg: MorphoVaultConfig) -> Optional[AlertPayload]:
    """TVL capital flight — sustained outflows signal depositor confidence loss."""
    tvl = h.extra.get("tvl_conservative", h.tvl_usd * 0.92)
    warn_threshold = cfg.tvl_baseline * cfg.tvl_warn_frac
    crit_threshold = cfg.tvl_baseline * cfg.tvl_crit_frac
    if tvl >= warn_threshold:
        return None
    severity  = "CRITICAL" if tvl < crit_threshold else "WARNING"
    drift_pct = (tvl - cfg.tvl_baseline) / cfg.tvl_baseline * 100
    return _morpho_make_alert(
        h, cfg,
        sig_type  = "MORPHO_TVL_FLOOR",
        severity  = severity,
        metric    = "tvl_usd_conservative",
        current   = tvl,
        threshold = crit_threshold if severity == "CRITICAL" else warn_threshold,
        baseline  = cfg.tvl_baseline,
        action    = (
            f"Vault TVL (conservative) ${tvl:,.0f} has dropped {abs(drift_pct):.1f}% "
            f"below the ${cfg.tvl_baseline:,.0f} baseline. "
            "Sustained outflows may indicate yield degradation or curator risk events. "
            "Check Morpho dashboard for redemption queue pressure and curator activity."
        ),
        metadata={
            "tvl_conservative":  tvl,
            "tvl_baseline":      cfg.tvl_baseline,
            "drift_pct":         round(drift_pct, 2),
            "warn_threshold":    warn_threshold,
            "crit_threshold":    crit_threshold,
            "protocol":          cfg.protocol,
        },
    )


# ─────────────────────────────────────────────────────────────────────────────
# UNIFIED SENTINEL — wraps both Pendle and Morpho in one run
# ─────────────────────────────────────────────────────────────────────────────

class UnifiedSentinel:
    """
    Runs all Pendle pool adapters AND all Morpho vault adapters concurrently.
    Produces a single unified report covering all positions.

    Usage:
        sentinel = UnifiedSentinel()
        report   = asyncio.run(sentinel.run())

    Adding a new Pendle pool  → add PendlePoolConfig  to POOL_CONFIGS
    Adding a new Morpho vault → add MorphoVaultConfig to MORPHO_VAULT_CONFIGS
    """

    def __init__(
        self,
        pendle_configs: list[PendlePoolConfig]    = POOL_CONFIGS,
        morpho_configs: list[MorphoVaultConfig]   = MORPHO_VAULT_CONFIGS,
    ) -> None:
        self.pendle_adapters = [PendlePoolAdapter(cfg)  for cfg in pendle_configs]
        self.morpho_adapters = [MorphoVaultAdapter(cfg) for cfg in morpho_configs]
        self.pendle_cfgs = {cfg.pool_id:       cfg for cfg in pendle_configs}
        self.morpho_cfgs = {cfg.vault_address.lower(): cfg for cfg in morpho_configs}

    async def run(self) -> dict[str, Any]:
        # Fetch all adapters concurrently
        all_tasks = (
            [a.fetch() for a in self.pendle_adapters] +
            [a.fetch() for a in self.morpho_adapters]
        )
        healths = await asyncio.gather(*all_tasks, return_exceptions=False)

        results     = []
        all_alerts  = []
        total_value = 0.0

        n_pendle = len(self.pendle_adapters)
        for i, health in enumerate(healths):
            is_pendle = i < n_pendle
            if is_pendle:
                cfg    = self.pendle_cfgs[health.pool_id]
                alerts = evaluate_thresholds(health, cfg)
                source = "Pendle"
            else:
                cfg    = self.morpho_cfgs[health.pool_id.lower()]
                alerts = evaluate_morpho_thresholds(health, cfg)
                source = "Morpho"

            all_alerts.extend(alerts)
            total_value += health.position_value_usd

            results.append({
                "source":       source,
                "pool_name":    health.pool_name,
                "protocol":     health.extra.get("protocol", ""),
                "chain_id":     health.extra.get("chain_id"),
                "is_stale":     health.is_stale,
                "position_usd": health.position_value_usd,
                "apy_current":  health.apy_current,
                "tvl_usd":      health.tvl_usd,
                "extra":        health.extra,
                "alerts_fired": [a.signal_type for a in alerts],
                "alert_payloads": [json.loads(a.to_json()) for a in alerts],
                "maturity": {
                    "date":             health.maturity_dt.date().isoformat() if health.maturity_dt else None,
                    "days_to_maturity": round(health.days_to_maturity, 1) if health.days_to_maturity else None,
                },
            })

        severity_rank = {"CRITICAL": 3, "WARNING": 2, "INFO": 1}
        overall = "OK"
        if all_alerts:
            top     = max(all_alerts, key=lambda a: severity_rank.get(a.severity, 0))
            overall = top.severity

        return {
            "schema":             "pf-sentinel-run-v2",
            "produced_at":        datetime.now(timezone.utc).isoformat(),
            "overall_severity":   overall,
            "positions_monitored":len(results),
            "alerts_total":       len(all_alerts),
            "total_position_usd": total_value,
            "positions":          results,
        }


# ─────────────────────────────────────────────────────────────────────────────
# UPDATE STANDALONE ENTRY POINT to use UnifiedSentinel
# ─────────────────────────────────────────────────────────────────────────────

# ─────────────────────────────────────────────────────────────────────────────
# PREFLIGHT CONNECTIVITY CHECK
# ─────────────────────────────────────────────────────────────────────────────

def _preflight_check() -> None:
    """
    Tests connectivity to all external APIs before the sentinel runs.

    Pendle: lightweight GET to each market endpoint.
    Morpho: minimal POST with a 1-field query (avoids complexity limits).
            If POST returns 400, the body is read to distinguish:
              - "PersistedQueryNotFound" or complexity error → server is UP,
                log a warning but don't abort (live fetch has fallbacks).
              - Any other 400 / network error → abort.

    This means the sentinel only aborts if a protocol is genuinely unreachable,
    not if a cached query hash has gone stale.
    """
    import sys

    # Minimal 1-field Morpho query — confirmed low complexity, used for preflight only
    _MORPHO_PREFLIGHT_QUERY = (
        "query GetVaultPerformanceApy($address: String!, $chainId: Int!) "
        "{ vaultByAddress(address: $address, chainId: $chainId) { address } }"
    )
    _MORPHO_PREFLIGHT_HEADERS = {
        "Content-Type":             "application/json",
        "x-apollo-operation-name":  _MORPHO_OPERATION,
        "apollo-require-preflight": "true",
        "Accept":                   "application/json",
        "Origin":                   "https://app.morpho.org",
        "Referer":                  "https://app.morpho.org/",
        "User-Agent":               "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    }

    checks = [
        {
            "name":   "Pendle API — USD AI sUSDai (Arbitrum)",
            "method": "GET",
            "url":    f"{_API_BASE}/{POOL_USDAI.chain_id}/markets/{POOL_USDAI.pool_id}",
            "headers":{"Accept": "application/json", "User-Agent": "pf-yield-sentinel/1.0"},
            "data":   None,
        },
        {
            "name":   "Pendle API — reUSD Jun-2026 (Ethereum)",
            "method": "GET",
            "url":    f"{_API_BASE}/{POOL_REUSD.chain_id}/markets/{POOL_REUSD.pool_id}",
            "headers":{"Accept": "application/json", "User-Agent": "pf-yield-sentinel/1.0"},
            "data":   None,
        },
        {
            "name":   "Morpho API — Steakhouse Reservoir USDC",
            "method": "POST",
            "url":    _MORPHO_GRAPHQL_URL,
            "headers": _MORPHO_PREFLIGHT_HEADERS,
            "data":   json.dumps({
                "operationName": _MORPHO_OPERATION,
                "variables": {
                    "address": VAULT_STEAKHOUSE_RESERVOIR.vault_address,
                    "chainId": VAULT_STEAKHOUSE_RESERVOIR.chain_id,
                },
                "query": _MORPHO_PREFLIGHT_QUERY,
            }).encode("utf-8"),
        },
    ]

    W = 76
    print(f"\n{'─' * W}")
    print("  PREFLIGHT CONNECTIVITY CHECK")
    print(f"{'─' * W}")

    all_ok = True
    for chk in checks:
        is_morpho = "Morpho" in chk["name"]
        try:
            req = urllib.request.Request(
                chk["url"],
                data=chk["data"],
                headers=chk["headers"],
                method=chk["method"],
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                status = resp.status
                body   = resp.read(256).decode("utf-8", errors="replace").strip()

            if not body.startswith("{"):
                raise ValueError(f"Unexpected response: {body[:80]}")

            print(f"  ✓  {chk['name']:<52}  HTTP {status}  OK")

        except urllib.error.HTTPError as exc:
            # For Morpho: read the body to check if server is alive but rejecting query
            if is_morpho:
                try:
                    body = exc.read().decode("utf-8", errors="replace")
                except Exception:
                    body = ""
                # Known non-fatal Apollo responses — server is up
                non_fatal = (
                    "PersistedQueryNotFound" in body
                    or "complexity" in body.lower()
                    or "too complex" in body.lower()
                )
                if non_fatal:
                    print(f"  ⚠  {chk['name']:<52}  HTTP {exc.code}  SERVER UP (query rejected — live fetch will retry)")
                    continue   # not fatal — don't set all_ok=False
            print(f"  ✗  {chk['name']:<52}  HTTP {exc.code}  FAILED")
            all_ok = False

        except urllib.error.URLError as exc:
            print(f"  ✗  {chk['name']:<52}  NETWORK ERROR: {exc.reason}")
            all_ok = False
        except Exception as exc:
            print(f"  ✗  {chk['name']:<52}  ERROR: {exc}")
            all_ok = False

    print(f"{'─' * W}")

    if not all_ok:
        print(
            "\n  SENTINEL ABORTED — one or more endpoints are genuinely unreachable.\n"
            "  Fix connectivity issues before running live data collection.\n"
            "  Use --fixture to run with cached data and bypass this check.\n"
        )
        sys.exit(1)

    print("  All endpoints reachable — starting sentinel.\n")

def _unified_main() -> None:
    import sys
    force_fixture = "--fixture" in sys.argv

    if not force_fixture:
        _preflight_check()

    if force_fixture:
        async def _pendle_patched(self):
            log.info("[Pendle:%s] --fixture mode", self.cfg.protocol)
            fixture = FIXTURES.get(self.cfg.pool_id, {})
            return _parse_market(fixture, self.cfg), True
        PendlePoolAdapter._fetch_with_fallback = _pendle_patched

        async def _morpho_patched(self):
            log.info("[Morpho:%s] --fixture mode", self.cfg.protocol)
            key     = self.cfg.vault_address.lower()
            fixture = MORPHO_FIXTURES.get(key, {})
            vault   = fixture.get("vaultByAddress", {})
            return self._parse_vault(vault), True
        MorphoVaultAdapter._fetch_with_fallback = _morpho_patched

    sentinel = UnifiedSentinel()
    report   = asyncio.run(sentinel.run())

    W = 76
    print(f"\n{'=' * W}")
    print(f"  POST FIAT YIELD SENTINEL — UNIFIED REPORT (Pendle + Morpho)")
    print(f"  {'FIXTURE DATA' if force_fixture else 'LIVE DATA FROM API'}")
    print(f"{'=' * W}")
    print(f"  Produced    : {report['produced_at']}")
    print(f"  Overall     : {report['overall_severity']}")
    print(f"  Positions   : {report['positions_monitored']}")
    print(f"  Alerts fired: {report['alerts_total']}")
    print(f"  Total pos.  : ${report['total_position_usd']:,.0f}")

    for pos in report["positions"]:
        stale = " [STALE]" if pos["is_stale"] else ""
        print(f"\n  {'─' * 72}")
        print(f"  [{pos['source'].upper()}]{stale} {pos['pool_name']}")
        print(f"  Protocol: {pos['protocol']}  |  Chain: {pos['chain_id']}  |  Pos: ${pos['position_usd']:,.0f}")
        extra = pos["extra"]
        if pos["source"] == "Pendle":
            pool_apy      = pos["apy_current"]        # aggregatedApy (spot PENDLE)
            fixed         = extra.get("pendle_fixed_apy", 0)
            under_d       = extra.get("underlying_display", 0)
            pt_d          = extra.get("pt_display", 0)
            pendle_s      = extra.get("pendle_emission_apy", 0)
            swap          = extra.get("swap_fee_apy", 0)
            sy_f          = extra.get("sy_frac", 0)
            pt_f          = extra.get("pt_frac", 0)
            trailing_est  = extra.get("pendle_trailing_est", 0)
            structural    = extra.get("my_apy_structural", under_d + pt_d + swap)
            # If we have a trailing PENDLE estimate, compute dashboard-accurate My APY
            if trailing_est > 0:
                my_apy = structural + trailing_est
                prem   = my_apy - fixed
                print(f"\n  My APY (est.):  {my_apy:.2f}%  |  Fixed APY: {fixed:.2f}%  |  Premium: {prem:+.2f}pp")
            else:
                prem = pool_apy - fixed
                print(f"\n  Pool APY:  {pool_apy:.2f}%  |  Fixed APY: {fixed:.2f}%  |  Premium: {prem:+.2f}pp")
            print(f"  ├─ Underlying (×{sy_f:.2f} SY):  {under_d:.2f}%")
            print(f"  ├─ PT yield   (×{pt_f:.2f} PT):  {pt_d:.2f}%")
            print(f"  ├─ PENDLE (spot):         {pendle_s:.2f}%")
            print(f"  └─ Swap fee:              {swap:.2f}%")
            if trailing_est > 0 and abs(pool_apy - (structural + trailing_est)) > 0.05:
                print(f"  LP APY: {pool_apy:.2f}%  (spot PENDLE {pendle_s:.2f}% vs trailing est {trailing_est:.2f}%)")
            print(f"  TVL est. ${extra.get('tvl_usd_estimated',0):,.0f}  AMM liq ${extra.get('amm_liquidity_usd',0):,.0f}")
            mat = pos["maturity"]
            if mat["date"]:
                print(f"  Maturity: {mat['date']}  ({mat['days_to_maturity']}d)")
        else:  # Morpho
            rewards_str = "  ".join(
                f"{sym} {pct:.2f}%" for sym, pct in (extra.get("rewards") or {}).items()
            )
            print(f"\n  netApy {pos['apy_current']:.2f}%  baseApy {extra.get('base_apy',0):.2f}%  "
                  f"Rewards [{rewards_str}]")
            print(f"  TVL ${pos['tvl_usd']:,.0f}  "
                  f"7d-avg {extra.get('weekly_avg_apy',0):.2f}%  "
                  f"30d-avg {extra.get('monthly_avg_apy',0):.2f}%")
            print(f"  No maturity (open-ended vault)")

        if pos["alerts_fired"]:
            print(f"\n  !! ALERTS: {', '.join(pos['alerts_fired'])}")
            for ap in pos["alert_payloads"]:
                print(f"     [{ap['severity']}] {ap['signal_type']}")
                print(f"     {ap['recommended_action'][:120]}...")
        else:
            print(f"\n  ✓  No alerts — HOLD")

    print(f"\n{'─' * W}")
    print(json.dumps(report, indent=2, default=str))
    print(f"{'=' * W}\n")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)-8s] %(name)s - %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )
    _unified_main()
