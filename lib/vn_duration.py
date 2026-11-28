"""Reading-window estimation for the Group VN Read cycle (``vn-window-2``).

The window a group gets to read a chosen visual novel fuses up to four
independent evidence sources in log-space, weighted by sample reliability
and protected against edition/episode mismatches by automatic outlier damping:

1. **Jiten script evidence** (``characterCount`` & ``difficultyRaw``) converted
   directly to server reading hours via the configured/measured VN reading pace
   and difficulty multiplier (``m_D``).
2. **VNDB Japanese-language playtime votes** (``vn_length_votes`` filtered to
   ``'ja' = ANY(lang)``) — direct L2 Japanese learner completion times.
3. **EroGamescape native Japanese playtime** (``egs.userreview`` median & IQR)
   scaled from native reading pace (26,000 moji/h) to learner pace, with a
   moderate difficulty adjustment.
4. **VNDB global playtime** (median of ``vn_length_votes`` or ``length_minutes``)
   scaled using the empirical VNDB-global-to-native calibration (19,300 moji/h)
   so learner slowdown is never double-counted.

When multiple sources are available, divergent outliers (e.g., an episodic
EGS mapping vs full-VN VNDB/Jiten figures) are automatically down-weighted.
Playtime spread (IQR) and VNDB stall/drop rates provide group-pacing warnings.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple

_log = logging.getLogger(__name__)

PARAMS_VERSION = "vn-window-2"

# Fallback when no session-length history is available.
DEFAULT_SESSION_HOURS = 1.5
# Fallback calendar window when a VN has zero playtime / character data anywhere.
FALLBACK_DURATION_DAYS = 30


def clamp(value: float, low: float, high: float) -> float:
    """Constrain ``value`` to the inclusive ``[low, high]`` range."""
    return max(low, min(high, value))


def weighted_median(pairs: Sequence[Tuple[float, float]]) -> Optional[float]:
    """Weighted median of ``(value, weight)`` pairs; None when there is no weight."""
    usable = [(float(v), float(w)) for v, w in pairs if w is not None and w > 0]
    if not usable:
        return None
    usable.sort(key=lambda item: item[0])
    total = sum(weight for _, weight in usable)
    if total <= 0:
        return None
    half = total / 2.0
    cumulative = 0.0
    for index, (value, weight) in enumerate(usable):
        cumulative += weight
        if cumulative == half and index + 1 < len(usable):
            return (value + usable[index + 1][0]) / 2.0
        if cumulative >= half:
            return value
    return usable[-1][0]


@dataclass(frozen=True)
class DurationParams:
    """Tunables for :func:`estimate_window` (calibrated against multi-DB data)."""

    #: Native Japanese reading rate for EGS playtime scaling (moji/hour).
    native_chars_per_hour: float = 26_000.0
    #: Empirical VNDB-global reference pace (26,000 / 1.345 empirical ratio).
    vndb_global_chars_per_hour: float = 19_300.0
    #: Typical L2 Japanese VNDB voter reading pace (moji/hour).
    vndb_ja_reference_chars_per_hour: float = 16_500.0
    #: Default learner pace when server immersion history is unavailable.
    default_learner_chars_per_hour: float = 15_000.0

    #: Empirical median of jiten.vn_difficulty.difficulty_raw across 2,963 VNs.
    difficulty_pivot: float = 2.15
    difficulty_gamma: float = 0.30
    difficulty_min: float = 0.85
    difficulty_max: float = 1.40

    #: Legacy blend attributes preserved for caller compatibility.
    blend_beta_confident: float = 0.35
    blend_beta_thin: float = 0.60
    confident_votes: int = 20

    #: Pace ratio bounds per source.
    speed_ratio_min: float = 0.75
    speed_ratio_max: float = 2.25
    vndb_global_ratio_min: float = 0.75
    vndb_global_ratio_max: float = 1.85
    vndb_ja_ratio_min: float = 0.80
    vndb_ja_ratio_max: float = 1.25

    #: Outlier damping thresholds (multiplicative divergence from weighted median).
    outlier_ratio_threshold: float = 2.0
    outlier_note_threshold: float = 2.5

    #: Calendar pacing parameters.
    participation_factor: float = 0.6
    daily_hours_min: float = 0.5
    daily_hours_max: float = 4.0
    slack: float = 0.25
    min_days: int = 14
    max_days: int = 84
    #: Windows are rounded up to a multiple of this many days (whole weeks).
    week_alignment: int = 7


@dataclass
class SourceEstimate:
    """One normalized evidence source contributing to the fused reading time."""

    key: str
    label: str
    raw_display: str
    server_hours: float
    base_weight: float
    effective_weight: float
    weight_share: float = 0.0
    damped: bool = False
    divergence_ratio: float = 1.0


@dataclass
class WindowEstimate:
    """Result of :func:`estimate_window`, including per-source fusion and diagnostics."""

    vndb_id: Optional[str] = None
    moji: Optional[int] = None
    difficulty: Optional[float] = None
    length_minutes: Optional[float] = None
    length_votes: Optional[int] = None
    egs_playtime_hours: Optional[float] = None
    egs_play_votes: Optional[int] = None
    egs_fun_hours: Optional[float] = None
    vndb_ja_minutes: Optional[float] = None
    vndb_ja_votes: Optional[int] = None

    text_hours: Optional[float] = None          # T_M at native speed
    difficulty_multiplier: float = 1.0          # m_D
    blend_beta: float = 0.0                     # legacy compatibility indicator
    native_hours: float = 0.0                   # implied native hours (server_hours / speed_ratio)

    server_chars_per_hour: Optional[float] = None
    speed_ratio: float = 1.0                    # r (native -> server ratio)
    server_hours: float = 0.0                   # fused expected server reading hours

    sources: List[SourceEstimate] = field(default_factory=list)
    confidence: str = "Low"

    spread_p25_hours: Optional[float] = None
    spread_p75_hours: Optional[float] = None
    spread_source: Optional[str] = None
    spread_ratio: Optional[float] = None
    stall_drop_rate: Optional[float] = None
    completion_sample: Optional[int] = None

    session_hours: float = DEFAULT_SESSION_HOURS
    daily_hours: float = DEFAULT_SESSION_HOURS  # d
    total_hours: float = 0.0                    # incl. slack
    raw_days: float = 0.0
    days: int = 0
    clamped_low: bool = False
    exceeded_max: bool = False
    max_days: int = 84
    min_days: int = 14

    params_version: str = PARAMS_VERSION
    notes: List[str] = field(default_factory=list)

    @property
    def fits(self) -> bool:
        """True when the computed window fits inside the configured maximum."""
        return not self.exceeded_max

    @property
    def hours_per_week(self) -> float:
        """Reading load implied by the window, for the announcement."""
        if self.days <= 0:
            return 0.0
        return self.total_hours / (self.days / 7.0)


def format_hours(value: Any) -> str:
    """Render hours as ``12h 30m`` (minutes precision, no seconds)."""
    try:
        total_minutes = int(round(float(value) * 60))
    except (TypeError, ValueError):
        return "—"
    hours, minutes = divmod(max(total_minutes, 0), 60)
    if hours and minutes:
        return f"{hours}h {minutes}m"
    if hours:
        return f"{hours}h"
    return f"{minutes}m"


def format_chars(value: Any) -> str:
    """Format a character count cleanly (e.g. ``1.25M`` or ``420k``)."""
    try:
        n = int(value)
    except (TypeError, ValueError):
        return "—"
    if n >= 1_000_000:
        return f"{n / 1_000_000:.2f}M"
    if n >= 1_000:
        return f"{round(n / 1_000):,}k"
    return f"{n:,}"


def hours_from_moji(moji: Optional[float], params: DurationParams) -> Optional[float]:
    """Hours a native reader needs for ``moji`` characters."""
    if not moji or moji <= 0 or params.native_chars_per_hour <= 0:
        return None
    return float(moji) / params.native_chars_per_hour


def difficulty_multiplier(difficulty: Optional[float], params: DurationParams) -> float:
    """Scale a text-based estimate by the VN's measured difficulty."""
    if not difficulty or difficulty <= 0 or params.difficulty_pivot <= 0:
        return 1.0
    raw = (float(difficulty) / params.difficulty_pivot) ** params.difficulty_gamma
    return clamp(raw, params.difficulty_min, params.difficulty_max)


def blend_beta(length_votes: Optional[int], has_moji: bool, params: DurationParams) -> float:
    """Legacy blend exponent retained for compatibility."""
    if not has_moji:
        return 0.0
    try:
        votes = int(length_votes or 0)
    except (TypeError, ValueError):
        votes = 0
    return (
        params.blend_beta_confident
        if votes >= params.confident_votes
        else params.blend_beta_thin
    )


def estimate_window(
    *,
    moji: Optional[int] = None,
    difficulty: Optional[float] = None,
    length_minutes: Optional[float] = None,
    length_votes: Optional[int] = None,
    egs_playtime_hours: Optional[float] = None,
    server_chars_per_hour: Optional[float] = None,
    session_hours: Optional[float] = None,
    params: DurationParams = DurationParams(),
    vndb_id: Optional[str] = None,
    vndb_all_median_minutes: Optional[float] = None,
    vndb_all_p25_minutes: Optional[float] = None,
    vndb_all_p75_minutes: Optional[float] = None,
    vndb_all_votes: Optional[int] = None,
    vndb_ja_minutes: Optional[float] = None,
    vndb_ja_p25_minutes: Optional[float] = None,
    vndb_ja_p75_minutes: Optional[float] = None,
    vndb_ja_votes: Optional[int] = None,
    egs_play_votes: Optional[int] = None,
    egs_p25_hours: Optional[float] = None,
    egs_p75_hours: Optional[float] = None,
    egs_fun_hours: Optional[float] = None,
    stall_drop_rate: Optional[float] = None,
    completion_sample: Optional[int] = None,
    vndb_global_is_bucket: bool = False,
) -> WindowEstimate:
    """Compute how many days a group needs to read one visual novel.

    Fuses Jiten script stats, VNDB Japanese-only votes, EGS native playtime,
    and VNDB global playtime in log-space with automatic outlier damping.
    """
    global_mins = vndb_all_median_minutes if vndb_all_median_minutes else length_minutes
    global_votes = vndb_all_votes if vndb_all_votes is not None and vndb_all_votes > 0 else length_votes

    estimate = WindowEstimate(
        vndb_id=vndb_id,
        moji=int(moji) if moji else None,
        difficulty=float(difficulty) if difficulty else None,
        length_minutes=float(global_mins) if global_mins else None,
        length_votes=int(global_votes) if global_votes is not None else None,
        egs_playtime_hours=float(egs_playtime_hours) if egs_playtime_hours else None,
        egs_play_votes=int(egs_play_votes) if egs_play_votes is not None else None,
        egs_fun_hours=float(egs_fun_hours) if egs_fun_hours else None,
        vndb_ja_minutes=float(vndb_ja_minutes) if vndb_ja_minutes else None,
        vndb_ja_votes=int(vndb_ja_votes) if vndb_ja_votes is not None else None,
        stall_drop_rate=float(stall_drop_rate) if stall_drop_rate is not None else None,
        completion_sample=int(completion_sample) if completion_sample is not None else None,
        max_days=params.max_days,
        min_days=params.min_days,
    )
    notes = estimate.notes

    has_global = bool(estimate.length_minutes and estimate.length_minutes > 0)
    has_ja = bool(estimate.vndb_ja_minutes and estimate.vndb_ja_minutes > 0 and (estimate.vndb_ja_votes or 0) >= 1)
    has_egs = bool(estimate.egs_playtime_hours and estimate.egs_playtime_hours > 0)
    has_moji = bool(estimate.moji and estimate.moji > 0)

    if not (has_moji or has_ja or has_egs or has_global):
        raise ValueError("estimate_window needs moji, VNDB playtime, or EGS playtime")

    # --- 1. Server reading pace & calibration ratios ----------------------
    has_server_cph = bool(server_chars_per_hour and server_chars_per_hour > 0)
    if has_server_cph:
        estimate.server_chars_per_hour = float(server_chars_per_hour)
        effective_cph = estimate.server_chars_per_hour
    else:
        effective_cph = params.default_learner_chars_per_hour
        notes.append(
            f"No server reading pace available: assuming {params.default_learner_chars_per_hour:,.0f} "
            "moji/h learner default."
        )

    estimate.speed_ratio = clamp(
        params.native_chars_per_hour / effective_cph,
        params.speed_ratio_min,
        params.speed_ratio_max,
    )
    r_native = estimate.speed_ratio
    r_global = clamp(
        params.vndb_global_chars_per_hour / effective_cph,
        params.vndb_global_ratio_min,
        params.vndb_global_ratio_max,
    )
    r_ja = (
        clamp(
            (params.vndb_ja_reference_chars_per_hour / effective_cph) ** 0.5,
            params.vndb_ja_ratio_min,
            params.vndb_ja_ratio_max,
        )
        if has_server_cph
        else 1.0
    )

    # --- 2. Difficulty correction & native text estimate ------------------
    estimate.text_hours = hours_from_moji(estimate.moji, params)
    estimate.difficulty_multiplier = difficulty_multiplier(estimate.difficulty, params)
    m_D = estimate.difficulty_multiplier
    if not has_moji:
        notes.append("No jiten character count: relying on playtime reports.")

    # --- 3. Build independent evidence sources (in server reading hours) --
    sources: List[SourceEstimate] = []

    if has_moji:
        t_jiten = (float(estimate.moji) / effective_cph) * m_D
        w_jiten = 1.0 if has_server_cph else 0.70
        diff_label = f" · diff {estimate.difficulty:.2f}" if estimate.difficulty else ""
        sources.append(SourceEstimate(
            key="jiten",
            label="Jiten script",
            raw_display=f"{estimate.moji:,} moji{diff_label}",
            server_hours=max(t_jiten, 0.05),
            base_weight=w_jiten,
            effective_weight=w_jiten,
        ))

    if has_ja:
        ja_n = int(estimate.vndb_ja_votes or 0)
        t_ja = (float(estimate.vndb_ja_minutes) / 60.0) * r_ja
        w_ja = 1.20 * (ja_n / (ja_n + 10.0))
        sources.append(SourceEstimate(
            key="vndb_ja",
            label="VNDB JP votes",
            raw_display=f"{format_hours(float(estimate.vndb_ja_minutes) / 60.0)} ({ja_n}v)",
            server_hours=max(t_ja, 0.05),
            base_weight=w_ja,
            effective_weight=w_ja,
        ))

    if has_egs:
        e_votes = estimate.egs_play_votes if estimate.egs_play_votes and estimate.egs_play_votes > 0 else 10
        t_egs = float(estimate.egs_playtime_hours) * r_native * (m_D ** 0.5)
        w_egs = 1.0 * (e_votes / (e_votes + 25.0))
        v_text = f" ({estimate.egs_play_votes}v)" if estimate.egs_play_votes else ""
        sources.append(SourceEstimate(
            key="egs",
            label="EGS native",
            raw_display=f"{format_hours(estimate.egs_playtime_hours)}{v_text}",
            server_hours=max(t_egs, 0.05),
            base_weight=w_egs,
            effective_weight=w_egs,
        ))

    if has_global:
        g_hours = float(estimate.length_minutes) / 60.0
        t_global = g_hours * r_global
        if vndb_global_is_bucket:
            w_global = 0.25
            raw_disp = f"~{format_hours(g_hours)} (bucket)"
        else:
            g_votes = max(int(estimate.length_votes or 0), 1)
            w_global = 0.80 * (g_votes / (g_votes + 20.0))
            raw_disp = f"{format_hours(g_hours)} ({estimate.length_votes or 0}v)"
        sources.append(SourceEstimate(
            key="vndb_global",
            label="VNDB global",
            raw_display=raw_disp,
            server_hours=max(t_global, 0.05),
            base_weight=w_global,
            effective_weight=w_global,
        ))

    # --- 4. Outlier damping & log-space fusion ----------------------------
    if len(sources) >= 2:
        t_ref = weighted_median([(s.server_hours, s.base_weight) for s in sources]) or sources[0].server_hours
        for s in sources:
            div = max(s.server_hours / t_ref, t_ref / s.server_hours)
            s.divergence_ratio = div
            if div > params.outlier_ratio_threshold:
                s.effective_weight = s.base_weight * ((params.outlier_ratio_threshold / div) ** 2)
                s.damped = True
                if div >= params.outlier_note_threshold:
                    extra = (
                        " (possible edition/episode mismatch)"
                        if s.key == "egs" else ""
                    )
                    notes.append(
                        f"{s.label} diverges strongly ({div:.1f}×) from other sources{extra}; down-weighted."
                    )

    total_w = sum(s.effective_weight for s in sources)
    if total_w <= 0:  # pragma: no cover - defensive
        total_w = float(len(sources))
        for s in sources:
            s.effective_weight = 1.0

    for s in sources:
        s.weight_share = s.effective_weight / total_w

    fused_log = sum(s.effective_weight * math.log(s.server_hours) for s in sources) / total_w
    estimate.server_hours = math.exp(fused_log)
    estimate.native_hours = estimate.server_hours / r_native if r_native > 0 else estimate.server_hours
    estimate.sources = sources
    estimate.blend_beta = blend_beta(estimate.length_votes, has_moji, params)

    undamped_count = sum(1 for s in sources if not s.damped)
    if total_w >= 1.6 and undamped_count >= 2 and (has_server_cph or (estimate.vndb_ja_votes or 0) >= 10):
        estimate.confidence = "High"
    elif total_w >= 0.7:
        estimate.confidence = "Medium"
    else:
        estimate.confidence = "Low"

    # --- 5. Playtime spread (IQR) & group risk diagnostics ----------------
    egs_src = next((s for s in sources if s.key == "egs"), None)
    if (
        has_ja
        and (estimate.vndb_ja_votes or 0) >= 5
        and vndb_ja_p25_minutes and vndb_ja_p75_minutes
        and vndb_ja_p25_minutes > 0 and vndb_ja_p75_minutes >= vndb_ja_p25_minutes
    ):
        estimate.spread_p25_hours = (float(vndb_ja_p25_minutes) / 60.0) * r_ja
        estimate.spread_p75_hours = (float(vndb_ja_p75_minutes) / 60.0) * r_ja
        estimate.spread_source = f"VNDB JP (n={estimate.vndb_ja_votes})"
        p50_scaled = (float(estimate.vndb_ja_minutes) / 60.0) * r_ja
        if p50_scaled > 0:
            estimate.spread_ratio = estimate.spread_p75_hours / p50_scaled
    elif (
        has_egs
        and (estimate.egs_play_votes or 0) >= 10
        and (egs_src is None or not egs_src.damped)
        and egs_p25_hours and egs_p75_hours
        and egs_p25_hours > 0 and egs_p75_hours >= egs_p25_hours
    ):
        scale = r_native * (m_D ** 0.5)
        estimate.spread_p25_hours = float(egs_p25_hours) * scale
        estimate.spread_p75_hours = float(egs_p75_hours) * scale
        estimate.spread_source = f"EGS (n={estimate.egs_play_votes})"
        p50_scaled = float(estimate.egs_playtime_hours) * scale
        if p50_scaled > 0:
            estimate.spread_ratio = estimate.spread_p75_hours / p50_scaled
    elif (
        has_global
        and (estimate.length_votes or 0) >= 10
        and vndb_all_p25_minutes and vndb_all_p75_minutes
        and vndb_all_p25_minutes > 0 and vndb_all_p75_minutes >= vndb_all_p25_minutes
    ):
        estimate.spread_p25_hours = (float(vndb_all_p25_minutes) / 60.0) * r_global
        estimate.spread_p75_hours = (float(vndb_all_p75_minutes) / 60.0) * r_global
        estimate.spread_source = f"VNDB global (n={estimate.length_votes})"
        p50_scaled = (float(estimate.length_minutes) / 60.0) * r_global
        if p50_scaled > 0:
            estimate.spread_ratio = estimate.spread_p75_hours / p50_scaled

    if estimate.spread_ratio is not None and estimate.spread_ratio >= 1.45:
        notes.append(
            f"Wide playtime variance ({estimate.spread_source} P75 is "
            f"{estimate.spread_ratio:.2f}× median); slower readers may need extra buffer."
        )

    if estimate.stall_drop_rate is not None and estimate.stall_drop_rate >= 0.25:
        notes.append(
            f"Elevated VNDB stall/drop rate ({estimate.stall_drop_rate * 100:.0f}% across "
            f"{estimate.completion_sample:,} tracked lists)."
        )

    if estimate.egs_fun_hours and estimate.egs_fun_hours >= 4:
        notes.append(
            f"EGS median 'time until fun' is ~{estimate.egs_fun_hours:.0f}h — useful benchmark for Checkpoint 1."
        )

    # --- 6. Calendar conversion -------------------------------------------
    if session_hours and session_hours > 0:
        estimate.session_hours = float(session_hours)
    else:
        estimate.session_hours = DEFAULT_SESSION_HOURS
        notes.append(
            f"No session-length history: assuming {DEFAULT_SESSION_HOURS:.1f} h "
            "of reading per active day."
        )
    estimate.daily_hours = clamp(
        estimate.session_hours * params.participation_factor,
        params.daily_hours_min,
        params.daily_hours_max,
    )

    estimate.total_hours = estimate.server_hours * (1.0 + params.slack)
    estimate.raw_days = estimate.total_hours / estimate.daily_hours

    # --- 7. Rounding and bounds -------------------------------------------
    aligned = math.ceil(estimate.raw_days / params.week_alignment) * params.week_alignment
    if aligned < params.min_days:
        aligned = params.min_days
        estimate.clamped_low = True
    if estimate.raw_days > params.max_days:
        estimate.exceeded_max = True
        notes.append(
            f"Needs ≈{estimate.raw_days:.0f} days, above the {params.max_days}-day "
            "maximum: pick a shorter VN, or confirm a capped cycle with checkpoints."
        )
    estimate.days = int(min(aligned, params.max_days))
    return estimate


def _ext_attr(ext: Any, key: str) -> Any:
    if ext is None:
        return None
    if isinstance(ext, dict):
        return ext.get(key)
    return getattr(ext, key, None)


def estimate_from_sources(
    *,
    vndb_data: Optional[Dict[str, Any]],
    jiten_info: Optional[Any],
    speed_stats: Optional[Dict[str, Any]] = None,
    params: DurationParams = DurationParams(),
    vndb_id: Optional[str] = None,
    assume_chars_per_hour: Optional[float] = None,
    assume_session_hours: Optional[float] = None,
    duration_signals: Optional[Dict[str, Any]] = None,
) -> WindowEstimate:
    """Adapt VNDB + jiten + EGS + repository payloads into :func:`estimate_window`."""
    vndb = vndb_data or {}
    sig = duration_signals or {}

    moji = getattr(jiten_info, "character_count", None) if jiten_info else None
    difficulty = getattr(jiten_info, "difficulty_raw", None) if jiten_info else None
    if not moji and isinstance(vndb.get("jiten"), dict):
        moji = vndb["jiten"].get("character_count")
        difficulty = difficulty or vndb["jiten"].get("difficulty_raw")

    ext = vndb.get("external_ratings")
    egs_playtime_hours = sig.get("egs_median_hours") or _ext_attr(ext, "egs_playtime_median")
    egs_play_votes = sig.get("egs_play_votes")
    egs_p25_hours = sig.get("egs_p25_hours")
    egs_p75_hours = sig.get("egs_p75_hours")
    egs_fun_hours = sig.get("egs_fun_hours") or _ext_attr(ext, "egs_fun_time_median")

    vndb_all_median_minutes = sig.get("vndb_all_median_minutes")
    vndb_all_p25_minutes = sig.get("vndb_all_p25_minutes")
    vndb_all_p75_minutes = sig.get("vndb_all_p75_minutes")
    vndb_all_votes = sig.get("vndb_all_votes")

    vndb_ja_minutes = sig.get("vndb_ja_median_minutes")
    vndb_ja_p25_minutes = sig.get("vndb_ja_p25_minutes")
    vndb_ja_p75_minutes = sig.get("vndb_ja_p75_minutes")
    vndb_ja_votes = sig.get("vndb_ja_votes")

    length_minutes = vndb.get("length_minutes") or sig.get("length_minutes")
    length_votes = vndb.get("length_votes") or vndb_all_votes

    vndb_global_is_bucket = False
    if not length_minutes and not vndb_all_median_minutes and not egs_playtime_hours and not vndb_ja_minutes:
        # Fall back to coarse VNDB length bucket (1-5) only when no granular playtime exists.
        bucket_hours = {1: 1.5, 2: 6.0, 3: 20.0, 4: 40.0, 5: 80.0}
        raw_bucket = vndb.get("length") or sig.get("length")
        try:
            bucket = int(raw_bucket) if raw_bucket is not None else None
        except (TypeError, ValueError):
            bucket = None
        if bucket in bucket_hours:
            length_minutes = bucket_hours[bucket] * 60.0
            length_votes = length_votes or 0
            vndb_global_is_bucket = True

    stats = speed_stats or {}
    server_cph = assume_chars_per_hour or stats.get("chars_per_hour")
    session = assume_session_hours or stats.get("session_hours")

    return estimate_window(
        moji=moji,
        difficulty=difficulty,
        length_minutes=length_minutes,
        length_votes=length_votes,
        egs_playtime_hours=egs_playtime_hours,
        server_chars_per_hour=server_cph,
        session_hours=session,
        params=params,
        vndb_id=vndb_id,
        vndb_all_median_minutes=vndb_all_median_minutes,
        vndb_all_p25_minutes=vndb_all_p25_minutes,
        vndb_all_p75_minutes=vndb_all_p75_minutes,
        vndb_all_votes=vndb_all_votes,
        vndb_ja_minutes=vndb_ja_minutes,
        vndb_ja_p25_minutes=vndb_ja_p25_minutes,
        vndb_ja_p75_minutes=vndb_ja_p75_minutes,
        vndb_ja_votes=vndb_ja_votes,
        egs_play_votes=egs_play_votes,
        egs_p25_hours=egs_p25_hours,
        egs_p75_hours=egs_p75_hours,
        egs_fun_hours=egs_fun_hours,
        stall_drop_rate=sig.get("stall_drop_rate"),
        completion_sample=sig.get("completion_sample"),
        vndb_global_is_bucket=vndb_global_is_bucket,
    )


def _configured_pace_cph() -> Optional[float]:
    raw = os.getenv("VN_GROUP_READ_CPH", "").strip()
    if not raw:
        return None
    try:
        val = float(raw)
        return val if val > 0 else None
    except ValueError:
        return None


async def estimate_vn_duration(
    bot: Any,
    vndb_id: str,
) -> Tuple[WindowEstimate, Optional[Dict[str, Any]]]:
    """Gather multi-DB, VNDB, and Jiten signals for ``vndb_id`` and estimate reading duration.

    Never raises for missing data — falls back cleanly to a 30-day WindowEstimate
    when neither character count nor playtime evidence is available.
    """
    from lib.jiten_client import JitenClient
    from lib.vncr_db import get_vn_details, get_vn_duration_signals
    from lib.vndb_api import from_vndb_id

    async def _fetch_jiten():
        try:
            async with JitenClient() as jiten:
                return await jiten.get_by_vndb_id(vndb_id)
        except Exception as exc:  # noqa: BLE001
            _log.debug("vn_duration: jiten lookup failed for %s: %s", vndb_id, exc)
            return None

    async def _fetch_details():
        try:
            return await get_vn_details(vndb_id, include_rich_external=False)
        except Exception as exc:  # noqa: BLE001
            _log.debug("vn_duration: get_vn_details failed for %s: %s", vndb_id, exc)
            return None

    async def _fetch_signals():
        try:
            return await get_vn_duration_signals(vndb_id)
        except Exception as exc:  # noqa: BLE001
            _log.debug("vn_duration: get_vn_duration_signals failed for %s: %s", vndb_id, exc)
            return None

    details, jiten_info, signals = await asyncio.gather(
        _fetch_details(),
        _fetch_jiten(),
        _fetch_signals(),
    )

    vndb_data: Dict[str, Any] = dict(details) if isinstance(details, dict) else {}
    if not vndb_data:
        try:
            entry = await from_vndb_id(bot, vndb_id)
        except Exception as exc:  # noqa: BLE001
            _log.debug("vn_duration: from_vndb_id fallback failed for %s: %s", vndb_id, exc)
            entry = None
        if entry is not None:
            vndb_data = {
                "vndb_id": vndb_id,
                "length_minutes": getattr(entry, "length_minutes", None),
                "length": getattr(entry, "length_rating", None),
            }

    try:
        estimate = estimate_from_sources(
            vndb_data=vndb_data,
            jiten_info=jiten_info,
            vndb_id=vndb_id,
            assume_chars_per_hour=_configured_pace_cph(),
            duration_signals=signals,
        )
    except ValueError:
        estimate = WindowEstimate(
            vndb_id=vndb_id,
            days=FALLBACK_DURATION_DAYS,
            notes=[f"No playtime or character data available; using {FALLBACK_DURATION_DAYS}-day default."],
        )

    return estimate, signals
