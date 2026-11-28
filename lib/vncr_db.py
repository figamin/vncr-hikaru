"""Read-only PostgreSQL multi-database client for VNCR (VNDB, EGS, Bangumi, Jiten, vndb_stats).

Hikaru's own mutable state (reading_logs, vn_titles, vn_cycles, vn_votes,
guild_settings, theme_*, vndb_links, vndb_ulist, vndb_cache, users) remains in
SQLite. This module queries the shared VNCR PostgreSQL cluster using
parameterized asyncpg queries and returns None on outage or missing rows so
existing HTTP callers fall back cleanly.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any, Optional
from urllib.parse import quote

try:
    import asyncpg
except ImportError:  # pragma: no cover - optional at import time before install
    asyncpg = None  # type: ignore[assignment]

from lib.themes import (
    _EXCLUDE_MAX_SPOILER,
    _EXCLUDE_MIN_LEVEL,
    _parse_release_date,
    exclude_probe,
    include_probe,
)

_log = logging.getLogger(__name__)

DB_KEYS = ("vndb", "egs", "bangumi", "jiten", "vndb_stats")

_DEFAULT_HOST = "11.11.11.4"
_DEFAULT_PORT = 5432
_DEFAULT_USER = "vnuser"
_DEFAULT_DB_NAMES = {
    "vndb": "vndb",
    "egs": "egs",
    "bangumi": "bangumi",
    "jiten": "jiten",
    "vndb_stats": "vndb_stats",
}

_COVER_BLUR_THRESHOLD = 0.7
_NOTE_LIMIT = 2000
_ULIST_MAX_ROWS = 5000
_READ_LABELS = [1, 2, 3, 4, 7]
_LABEL_FINISHED = 2

_POOL_FAILURE_BACKOFF_SECONDS = 60.0
_EXTERNAL_TTL_SECONDS = 3600
_EXTERNAL_CACHE_CAP = 512

_pools: dict[str, Any] = {}
_pool_locks: dict[str, asyncio.Lock] = {}
_retry_after: dict[str, float] = {}

# (vndb_id, include_rich) -> (monotonic_ts, Optional[ExternalRatings])
_external_cache: dict[tuple[str, bool], tuple[float, Optional["ExternalRatings"]]] = {}
_external_locks: dict[tuple[str, bool], asyncio.Lock] = {}

_VN_ID_RE = re.compile(r"^v?(\d+)$", re.IGNORECASE)
_UID_RE = re.compile(r"^u(\d+)$", re.IGNORECASE)


def _canonical_vn_id(vndb_id: str) -> Optional[str]:
    m = _VN_ID_RE.fullmatch((vndb_id or "").strip())
    return f"v{m.group(1)}" if m else None


def _env_flag(name: str, default: bool = True) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() not in ("0", "false", "no", "off", "")


def _db_name_for(db_key: str) -> str:
    env_key = f"VNCR_PG_DB_{db_key.upper()}"
    return os.getenv(env_key, "").strip() or _DEFAULT_DB_NAMES[db_key]


def is_configured() -> bool:
    """True when asyncpg is available, PG is enabled, and VNCR_PG_PASSWORD is set."""
    if asyncpg is None:
        return False
    if not _env_flag("VNCR_PG_ENABLED", True):
        return False
    return bool(os.getenv("VNCR_PG_PASSWORD", "").strip())


def _lock_for_pool(db_key: str) -> asyncio.Lock:
    lock = _pool_locks.get(db_key)
    if lock is None:
        lock = asyncio.Lock()
        _pool_locks[db_key] = lock
    return lock


def _lock_for_external(key: tuple[str, bool]) -> asyncio.Lock:
    lock = _external_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _external_locks[key] = lock
    return lock


async def get_pool(db_key: str):
    """Return a lazily initialized asyncpg Pool for ``db_key``, or None."""
    if db_key not in _DEFAULT_DB_NAMES:
        raise ValueError(f"unknown database key: {db_key!r}")
    if not is_configured():
        return None

    existing = _pools.get(db_key)
    if existing is not None:
        return existing

    now = time.monotonic()
    if now < _retry_after.get(db_key, 0.0):
        return None

    async with _lock_for_pool(db_key):
        existing = _pools.get(db_key)
        if existing is not None:
            return existing
        now = time.monotonic()
        if now < _retry_after.get(db_key, 0.0):
            return None

        host = os.getenv("VNCR_PG_HOST", _DEFAULT_HOST).strip() or _DEFAULT_HOST
        port_raw = os.getenv("VNCR_PG_PORT", str(_DEFAULT_PORT)).strip()
        try:
            port = int(port_raw) if port_raw else _DEFAULT_PORT
        except ValueError:
            port = _DEFAULT_PORT
        user = os.getenv("VNCR_PG_USER", _DEFAULT_USER).strip() or _DEFAULT_USER
        password = os.getenv("VNCR_PG_PASSWORD", "")
        database = _db_name_for(db_key)

        try:
            pool = await asyncpg.create_pool(
                host=host,
                port=port,
                user=user,
                password=password,
                database=database,
                min_size=0,
                max_size=4,
                timeout=5.0,
                command_timeout=8.0,
            )
        except Exception as exc:  # noqa: BLE001
            _retry_after[db_key] = time.monotonic() + _POOL_FAILURE_BACKOFF_SECONDS
            _log.warning(
                "VNCR PG connect failed for db=%s (%s:%s): %s",
                database, host, port, exc,
            )
            return None

        _pools[db_key] = pool
        _retry_after.pop(db_key, None)
        return pool


async def health_check() -> dict[str, bool]:
    """Probe all 5 VNCR PostgreSQL databases with ``SELECT 1``."""
    results: dict[str, bool] = {k: False for k in DB_KEYS}
    if not is_configured():
        return results

    async def _probe(key: str) -> tuple[str, bool]:
        pool = await get_pool(key)
        if pool is None:
            return key, False
        try:
            val = await pool.fetchval("SELECT 1")
            return key, (val == 1)
        except Exception as exc:  # noqa: BLE001
            _log.warning("VNCR PG health check failed for %s: %s", key, exc)
            return key, False

    pairs = await asyncio.gather(*(_probe(k) for k in DB_KEYS))
    for k, ok in pairs:
        results[k] = ok
    return results


async def close_pools() -> None:
    """Close all open asyncpg pools and reset module state."""
    pools = list(_pools.values())
    _pools.clear()
    _pool_locks.clear()
    _retry_after.clear()
    _external_cache.clear()
    _external_locks.clear()
    for pool in pools:
        try:
            await pool.close()
        except Exception as exc:  # noqa: BLE001
            _log.debug("error closing VNCR PG pool: %s", exc)


def _decode_jsonb(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return None
    return value


@dataclass
class ExternalRatings:
    vn_id: str
    egs_id: Optional[int] = None
    egs_ids: list[int] = field(default_factory=list)
    egs_gamename: Optional[str] = None
    egs_brand: Optional[str] = None
    egs_median: Optional[int] = None
    egs_average: Optional[int] = None
    egs_stdev: Optional[int] = None
    egs_count: Optional[int] = None
    egs_playtime_median: Optional[int] = None
    egs_fun_time_median: Optional[int] = None
    egs_genre: Optional[str] = None
    egs_has_trial: Optional[bool] = None
    egs_sellday: Optional[str] = None
    egs_top_povs: list[tuple[str, int]] = field(default_factory=list)
    bangumi_id: Optional[int] = None
    bangumi_ids: list[int] = field(default_factory=list)
    bangumi_name: Optional[str] = None
    bangumi_name_cn: Optional[str] = None
    bangumi_score: Optional[float] = None
    bangumi_rank: Optional[int] = None
    bangumi_votes: Optional[int] = None
    bangumi_favorite: Optional[dict[str, int]] = None
    bangumi_top_tags: list[tuple[str, int]] = field(default_factory=list)
    consensus_score: Optional[float] = None
    is_rich: bool = False

    @property
    def egs_url(self) -> Optional[str]:
        if not self.egs_id:
            return None
        return f"https://erogamescape.dyndns.org/~ap2/ero/toukei_kaiseki/game.php?game={self.egs_id}"

    @property
    def bangumi_url(self) -> Optional[str]:
        if not self.bangumi_id:
            return None
        return f"https://bgm.tv/subject/{self.bangumi_id}"

    @property
    def has_any_rating(self) -> bool:
        return bool(
            (self.egs_median is not None and self.egs_median > 0)
            or (self.bangumi_score is not None and self.bangumi_score > 0)
        )

    @property
    def has_any_link(self) -> bool:
        return bool(self.egs_id or self.bangumi_id)


def _evict_external_cache() -> None:
    if len(_external_cache) <= _EXTERNAL_CACHE_CAP:
        return
    oldest = min(_external_cache, key=lambda k: _external_cache[k][0])
    _external_cache.pop(oldest, None)
    _external_locks.pop(oldest, None)


async def get_external_ratings(
    vndb_id: str,
    *,
    include_rich: bool = False,
) -> Optional[ExternalRatings]:
    """Fetch EroGamescape, Bangumi, and consensus ratings/metadata for a VN."""
    vid = _canonical_vn_id(vndb_id)
    if not vid or not is_configured():
        return None

    now = time.monotonic()
    # A fresh rich entry satisfies non-rich callers too.
    if not include_rich:
        rich_cached = _external_cache.get((vid, True))
        if rich_cached is not None and (now - rich_cached[0]) < _EXTERNAL_TTL_SECONDS:
            return rich_cached[1]

    cache_key = (vid, include_rich)
    cached = _external_cache.get(cache_key)
    if cached is not None and (now - cached[0]) < _EXTERNAL_TTL_SECONDS:
        return cached[1]

    async with _lock_for_external(cache_key):
        now = time.monotonic()
        if not include_rich:
            rich_cached = _external_cache.get((vid, True))
            if rich_cached is not None and (now - rich_cached[0]) < _EXTERNAL_TTL_SECONDS:
                return rich_cached[1]
        cached = _external_cache.get(cache_key)
        if cached is not None and (now - cached[0]) < _EXTERNAL_TTL_SECONDS:
            return cached[1]

        ext: Optional[ExternalRatings] = None
        stats_pool = await get_pool("vndb_stats")
        if stats_pool is not None:
            try:
                row = await stats_pool.fetchrow(
                    """
                    SELECT vn_id, primary_egs_id, egs_median, egs_average, egs_stdev,
                           egs_count, egs_playtime_median, egs_fun_time_median,
                           egs_genre, egs_has_trial, primary_bangumi_id,
                           bangumi_score, bangumi_rank, bangumi_votes,
                           bangumi_name_cn, consensus_score
                    FROM vn_external_ratings
                    WHERE vn_id = $1
                    """,
                    vid,
                )
                if row is not None:
                    b_rank = row["bangumi_rank"]
                    ext = ExternalRatings(
                        vn_id=vid,
                        egs_id=row["primary_egs_id"],
                        egs_median=row["egs_median"],
                        egs_average=row["egs_average"],
                        egs_stdev=row["egs_stdev"],
                        egs_count=row["egs_count"],
                        egs_playtime_median=row["egs_playtime_median"],
                        egs_fun_time_median=row["egs_fun_time_median"],
                        egs_genre=row["egs_genre"] or None,
                        egs_has_trial=row["egs_has_trial"],
                        bangumi_id=row["primary_bangumi_id"],
                        bangumi_score=float(row["bangumi_score"]) if row["bangumi_score"] is not None else None,
                        bangumi_rank=b_rank if (b_rank is not None and b_rank > 0) else None,
                        bangumi_votes=row["bangumi_votes"],
                        bangumi_name_cn=(row["bangumi_name_cn"] or "").strip() or None,
                        consensus_score=float(row["consensus_score"]) if row["consensus_score"] is not None else None,
                    )
            except Exception as exc:  # noqa: BLE001
                _log.warning("vn_external_ratings query failed for %s: %s", vid, exc)

        if ext is None:
            vndb_pool = await get_pool("vndb")
            if vndb_pool is not None:
                try:
                    ov = await vndb_pool.fetchrow(
                        """
                        SELECT vn_id, primary_egs_id, egs_ids, egs_gamename, egs_sellday,
                               egs_median, egs_count2, primary_bangumi_id, bangumi_ids,
                               bangumi_name, bangumi_name_cn, bangumi_score, bangumi_rank
                        FROM xref.vn_overview
                        WHERE vn_id = $1
                        """,
                        vid,
                    )
                    if ov is not None and (ov["primary_egs_id"] or ov["primary_bangumi_id"]):
                        b_rank = ov["bangumi_rank"]
                        ext = ExternalRatings(
                            vn_id=vid,
                            egs_id=ov["primary_egs_id"],
                            egs_ids=list(ov["egs_ids"] or []),
                            egs_gamename=(ov["egs_gamename"] or "").strip() or None,
                            egs_sellday=ov["egs_sellday"].isoformat() if ov["egs_sellday"] else None,
                            egs_median=ov["egs_median"],
                            egs_count=ov["egs_count2"],
                            bangumi_id=ov["primary_bangumi_id"],
                            bangumi_ids=list(ov["bangumi_ids"] or []),
                            bangumi_name=(ov["bangumi_name"] or "").strip() or None,
                            bangumi_name_cn=(ov["bangumi_name_cn"] or "").strip() or None,
                            bangumi_score=float(ov["bangumi_score"]) if ov["bangumi_score"] is not None else None,
                            bangumi_rank=b_rank if (b_rank is not None and b_rank > 0) else None,
                        )
                except Exception as exc:  # noqa: BLE001
                    _log.warning("xref.vn_overview query failed for %s: %s", vid, exc)

        if ext is not None and include_rich:
            await _enrich_external_ratings(vid, ext)
            ext.is_rich = True

        if ext is not None and not ext.has_any_link and not ext.has_any_rating:
            ext = None

        _external_cache[cache_key] = (time.monotonic(), ext)
        _evict_external_cache()
        return ext


async def _enrich_external_ratings(vid: str, ext: ExternalRatings) -> None:
    """Populate rich EGS (brand, POVs, playtime) and Bangumi (tags, favorite) fields."""
    vndb_pool, egs_pool, bgm_pool = await asyncio.gather(
        get_pool("vndb"),
        get_pool("egs"),
        get_pool("bangumi"),
    )

    async def _fetch_xref():
        if vndb_pool is None:
            return
        try:
            row = await vndb_pool.fetchrow(
                "SELECT primary_egs_id, egs_ids, primary_bangumi_id, bangumi_ids FROM xref.vn_summary WHERE vn_id = $1",
                vid,
            )
            if row is not None:
                if not ext.egs_id and row["primary_egs_id"]:
                    ext.egs_id = row["primary_egs_id"]
                if not ext.egs_ids and row["egs_ids"]:
                    ext.egs_ids = list(row["egs_ids"])
                if not ext.bangumi_id and row["primary_bangumi_id"]:
                    ext.bangumi_id = row["primary_bangumi_id"]
                if not ext.bangumi_ids and row["bangumi_ids"]:
                    ext.bangumi_ids = list(row["bangumi_ids"])
        except Exception as exc:  # noqa: BLE001
            _log.warning("xref.vn_summary lookup failed for %s: %s", vid, exc)

    await _fetch_xref()

    async def _fetch_egs():
        if egs_pool is None or not ext.egs_id:
            return
        try:
            g_row, pov_rows = await asyncio.gather(
                egs_pool.fetchrow(
                    """
                    SELECT g.gamename, g.sellday, b.brandname, g.median, g.average2,
                           g.stdev, g.count2, g.genre, g.total_play_time_median,
                           g.time_before_understanding_fun_median, g.trial_url
                    FROM gamelist g
                    LEFT JOIN brandlist b ON b.id = g.brandname
                    WHERE g.id = $1
                    """,
                    ext.egs_id,
                ),
                egs_pool.fetch(
                    """
                    SELECT p.title, COUNT(*) AS cnt
                    FROM povgroups pg
                    JOIN povlist p ON p.id = pg.pov
                    WHERE pg.game = $1 AND COALESCE(p.netabare, false) = false
                    GROUP BY p.id, p.title
                    ORDER BY cnt DESC, p.id ASC
                    LIMIT 6
                    """,
                    ext.egs_id,
                ),
            )
            if g_row is not None:
                ext.egs_gamename = (g_row["gamename"] or "").strip() or ext.egs_gamename
                if g_row["sellday"] is not None:
                    ext.egs_sellday = g_row["sellday"].isoformat()
                ext.egs_brand = (g_row["brandname"] or "").strip() or ext.egs_brand
                if ext.egs_median is None:
                    ext.egs_median = g_row["median"]
                if ext.egs_average is None:
                    ext.egs_average = g_row["average2"]
                if ext.egs_stdev is None:
                    ext.egs_stdev = g_row["stdev"]
                if ext.egs_count is None:
                    ext.egs_count = g_row["count2"]
                ext.egs_genre = (g_row["genre"] or "").strip() or ext.egs_genre
                if ext.egs_playtime_median is None:
                    ext.egs_playtime_median = g_row["total_play_time_median"]
                if ext.egs_fun_time_median is None:
                    ext.egs_fun_time_median = g_row["time_before_understanding_fun_median"]
                if ext.egs_has_trial is None and g_row["trial_url"]:
                    ext.egs_has_trial = True
            ext.egs_top_povs = [
                (r["title"], int(r["cnt"])) for r in pov_rows if r["title"]
            ]
        except Exception as exc:  # noqa: BLE001
            _log.warning("EGS detail lookup failed for %s (egs_id=%s): %s", vid, ext.egs_id, exc)

    async def _fetch_bangumi():
        if bgm_pool is None or not ext.bangumi_id:
            return
        try:
            b_row = await bgm_pool.fetchrow(
                """
                SELECT name, name_cn, score, rank, favorite, score_details, tags
                FROM subject
                WHERE id = $1
                """,
                ext.bangumi_id,
            )
            if b_row is None:
                return
            ext.bangumi_name = (b_row["name"] or "").strip() or ext.bangumi_name
            ext.bangumi_name_cn = (b_row["name_cn"] or "").strip() or ext.bangumi_name_cn
            if ext.bangumi_score is None and b_row["score"] is not None:
                ext.bangumi_score = float(b_row["score"])
            if ext.bangumi_rank is None and b_row["rank"] is not None and b_row["rank"] > 0:
                ext.bangumi_rank = int(b_row["rank"])

            fav = _decode_jsonb(b_row["favorite"])
            if isinstance(fav, dict):
                ext.bangumi_favorite = {
                    k: int(v) for k, v in fav.items()
                    if isinstance(k, str) and isinstance(v, (int, float))
                }

            score_details = _decode_jsonb(b_row["score_details"])
            if ext.bangumi_votes is None and isinstance(score_details, dict):
                try:
                    ext.bangumi_votes = sum(int(v) for v in score_details.values())
                except (TypeError, ValueError):
                    pass

            tags_raw = _decode_jsonb(b_row["tags"])
            if isinstance(tags_raw, list):
                parsed_tags: list[tuple[str, int]] = []
                for item in tags_raw:
                    if not isinstance(item, dict):
                        continue
                    tname = (item.get("name") or "").strip()
                    try:
                        tcnt = int(item.get("count") or 0)
                    except (TypeError, ValueError):
                        tcnt = 0
                    if tname and tcnt > 0:
                        parsed_tags.append((tname, tcnt))
                parsed_tags.sort(key=lambda pair: pair[1], reverse=True)
                ext.bangumi_top_tags = parsed_tags[:8]
        except Exception as exc:  # noqa: BLE001
            _log.warning("Bangumi detail lookup failed for %s (bgm_id=%s): %s", vid, ext.bangumi_id, exc)

    await asyncio.gather(_fetch_egs(), _fetch_bangumi())


async def get_vn_entry_data(
    vndb_id: str,
) -> Optional[tuple[str, str, str, str, bool, Optional[int], Optional[str], str]]:
    """Fetch the 8-tuple for ``VN_Entry`` from ``vndb_stats.visual_novels``."""
    vid = _canonical_vn_id(vndb_id)
    if not vid:
        return None
    pool = await get_pool("vndb_stats")
    if pool is None:
        return None
    try:
        row = await pool.fetchrow(
            """
            SELECT vn.id, vn.title, vn.title_romaji, vn.title_jp,
                   vn.image_url, vn.image_sexual, vn.length_minutes,
                   vn.length, vn.description,
                   (cb.vn_id IS NOT NULL) AS blacklisted
            FROM visual_novels vn
            LEFT JOIN cover_blacklist cb ON cb.vn_id = vn.id
            WHERE vn.id = $1
            """,
            vid,
        )
    except Exception as exc:  # noqa: BLE001
        _log.warning("get_vn_entry_data failed for %s: %s", vid, exc)
        return None

    if row is None:
        return None

    en_title = (row["title"] or row["title_romaji"] or "").strip()
    ja_title = (row["title_jp"] or "").strip()
    thumbnail_url = (row["image_url"] or "").strip()
    sexual = float(row["image_sexual"]) if row["image_sexual"] is not None else 0.0
    thumbnail_is_nsfw = bool(row["blacklisted"]) or sexual >= _COVER_BLUR_THRESHOLD
    length_minutes = row["length_minutes"]
    length_rating = str(row["length"]) if row["length"] is not None else None
    description = row["description"] or ""

    return (
        row["id"],
        en_title,
        ja_title,
        thumbnail_url,
        thumbnail_is_nsfw,
        length_minutes,
        length_rating,
        description,
    )


async def get_vn_extras(vndb_id: str) -> Optional[dict]:
    """Fetch VNDB extras + EroGamescape/Bangumi ratings for banner rendering."""
    vid = _canonical_vn_id(vndb_id)
    if not vid:
        return None
    pool = await get_pool("vndb_stats")
    if pool is None:
        return None

    try:
        vn_row, tag_rows, ext = await asyncio.gather(
            pool.fetchrow(
                """
                SELECT rating, votecount, released, platforms, developers
                FROM visual_novels
                WHERE id = $1
                """,
                vid,
            ),
            pool.fetch(
                """
                SELECT t.name, t.category, vt.spoiler_level, vt.score
                FROM vn_tags vt
                JOIN tags t ON t.id = vt.tag_id
                WHERE vt.vn_id = $1 AND NOT vt.lie AND vt.score > 0
                ORDER BY vt.score DESC
                """,
                vid,
            ),
            get_external_ratings(vid, include_rich=False),
        )
    except Exception as exc:  # noqa: BLE001
        _log.warning("get_vn_extras failed for %s: %s", vid, exc)
        return None

    if vn_row is None:
        return None

    dev_ids = list(vn_row["developers"] or [])
    developer: Optional[str] = None
    if dev_ids:
        try:
            dev_row = await pool.fetchrow(
                "SELECT name, original FROM producers WHERE id = $1",
                dev_ids[0],
            )
            if dev_row is not None:
                developer = (dev_row["original"] or "").strip() or (dev_row["name"] or "").strip() or None
        except Exception as exc:  # noqa: BLE001
            _log.warning("producer lookup failed for %s: %s", dev_ids[0], exc)

    def _by_cat(cat: str) -> list[str]:
        picked = [
            r["name"] for r in tag_rows
            if r["category"] == cat and (r["spoiler_level"] or 0) == 0 and r["name"]
        ]
        return picked[:5]

    top_tags = _by_cat("cont") or _by_cat("tech")
    released = vn_row["released"]
    release_year = str(released.year) if released is not None else None

    from lib.vndb_api import _format_platforms  # local import avoids import cycle

    rating = float(vn_row["rating"]) * 10.0 if vn_row["rating"] is not None else None

    result = {
        "rating": rating,
        "votecount": vn_row["votecount"],
        "release_year": release_year,
        "top_tags": top_tags,
        "platforms": _format_platforms(list(vn_row["platforms"] or [])),
        "developer": developer,
        "tag_count": len(tag_rows) if tag_rows else None,
    }
    if ext is not None:
        result.update({
            "egs_id": ext.egs_id,
            "egs_median": ext.egs_median,
            "egs_average": ext.egs_average,
            "egs_count": ext.egs_count,
            "egs_playtime_median": ext.egs_playtime_median,
            "bangumi_id": ext.bangumi_id,
            "bangumi_score": ext.bangumi_score,
            "bangumi_rank": ext.bangumi_rank,
            "bangumi_votes": ext.bangumi_votes,
            "consensus_score": ext.consensus_score,
        })
    return result


def _format_extlink(site: str, value: str) -> Optional[dict[str, str]]:
    if not site or not value:
        return None
    if site == "wp":
        return {"label": "Wikipedia", "url": f"https://en.wikipedia.org/wiki/{quote(value, safe=':/_()-')}"}
    if site == "wikidata":
        qid = value if value.startswith("Q") else f"Q{value}"
        return {"label": "Wikidata", "url": f"https://www.wikidata.org/wiki/{qid}"}
    if site == "renai":
        return {"label": "Renai.us", "url": f"https://renai.us/game/{quote(value, safe='')}"}
    if site == "encubed":
        return {"label": "Encubed", "url": f"https://www.encubed.org/v/{quote(value, safe='')}"}
    return None


async def get_vn_details(
    vndb_id: str,
    *,
    include_rich_external: bool = False,
) -> Optional[dict[str, Any]]:
    """Fetch complete VN details payload for ``lib.vn_details.VNDetails``."""
    vid = _canonical_vn_id(vndb_id)
    if not vid:
        return None
    stats_pool = await get_pool("vndb_stats")
    if stats_pool is None:
        return None
    vndb_pool = await get_pool("vndb")

    async def _fetch_length_votes() -> int:
        if vndb_pool is None:
            return 0
        try:
            val = await vndb_pool.fetchval("SELECT c_lengthnum FROM vn WHERE id = $1", vid)
            return int(val or 0)
        except Exception as exc:  # noqa: BLE001
            _log.debug("c_lengthnum lookup failed for %s: %s", vid, exc)
            return 0

    try:
        vn_row, tag_rows, rel_rows, extlink_rows, length_votes, ext_ratings = await asyncio.gather(
            stats_pool.fetchrow(
                """
                SELECT vn.id, vn.title, vn.title_romaji, vn.title_jp, vn.devstatus,
                       vn.released, vn.platforms, vn.length, vn.length_minutes,
                       vn.rating, vn.votecount, vn.average_rating, vn.description,
                       vn.image_url, vn.image_sexual, vn.developers,
                       (cb.vn_id IS NOT NULL) AS blacklisted
                FROM visual_novels vn
                LEFT JOIN cover_blacklist cb ON cb.vn_id = vn.id
                WHERE vn.id = $1
                """,
                vid,
            ),
            stats_pool.fetch(
                """
                SELECT t.name, t.category, vt.spoiler_level, vt.score
                FROM vn_tags vt
                JOIN tags t ON t.id = vt.tag_id
                WHERE vt.vn_id = $1 AND NOT vt.lie AND vt.score > 0
                ORDER BY vt.score DESC
                """,
                vid,
            ),
            stats_pool.fetch(
                """
                SELECT vr.related_vn_id, vr.relation, vr.official,
                       rel.title, rel.title_jp
                FROM vn_relations vr
                LEFT JOIN visual_novels rel ON rel.id = vr.related_vn_id
                WHERE vr.vn_id = $1
                ORDER BY vr.official DESC NULLS LAST, vr.related_vn_id ASC
                """,
                vid,
            ),
            stats_pool.fetch(
                """
                SELECT em.site, em.value
                FROM vn_extlinks ve
                JOIN extlinks_master em ON em.id = ve.link_id
                WHERE ve.vn_id = $1
                ORDER BY em.site, em.id
                """,
                vid,
            ),
            _fetch_length_votes(),
            get_external_ratings(vid, include_rich=include_rich_external),
        )
    except Exception as exc:  # noqa: BLE001
        _log.warning("get_vn_details failed for %s: %s", vid, exc)
        return None

    if vn_row is None:
        return None

    dev_ids = list(vn_row["developers"] or [])
    developers: list[str] = []
    if dev_ids:
        try:
            prod_rows = await stats_pool.fetch(
                "SELECT id, name, original FROM producers WHERE id = ANY($1::varchar[])",
                dev_ids,
            )
            by_id = {r["id"]: r for r in prod_rows}
            for pid in dev_ids:
                r = by_id.get(pid)
                if r is None:
                    continue
                name = (r["original"] or "").strip() or (r["name"] or "").strip()
                if name and name not in developers:
                    developers.append(name)
        except Exception as exc:  # noqa: BLE001
            _log.warning("producers lookup failed for %s: %s", vid, exc)

    extlinks: list[dict[str, str]] = []
    for er in extlink_rows:
        mapped = _format_extlink(er["site"], er["value"])
        if mapped:
            extlinks.append(mapped)

    sexual = float(vn_row["image_sexual"]) if vn_row["image_sexual"] is not None else 0.0
    image_is_nsfw = bool(vn_row["blacklisted"]) or sexual >= _COVER_BLUR_THRESHOLD

    return {
        "vndb_id": vn_row["id"],
        "title": (vn_row["title_romaji"] or vn_row["title"] or vn_row["id"]).strip(),
        "alttitle": (vn_row["title_jp"] or "").strip() or None,
        "devstatus": vn_row["devstatus"],
        "released": vn_row["released"].isoformat() if vn_row["released"] else None,
        "platforms": list(vn_row["platforms"] or []),
        "length": vn_row["length"],
        "length_minutes": vn_row["length_minutes"],
        "length_votes": length_votes,
        "rating": float(vn_row["rating"]) * 10.0 if vn_row["rating"] is not None else None,
        "votecount": int(vn_row["votecount"] or 0),
        "average": float(vn_row["average_rating"]) * 10.0 if vn_row["average_rating"] is not None else None,
        "description": vn_row["description"] or "",
        "image_url": (vn_row["image_url"] or "").strip() or None,
        "image_is_nsfw": image_is_nsfw,
        "developers": developers,
        "tags": [
            {
                "name": r["name"],
                "category": r["category"],
                "spoiler": r["spoiler_level"] or 0,
                "rating": float(r["score"] or 0.0),
            }
            for r in tag_rows if r["name"]
        ],
        "relations": [
            {
                "id": r["related_vn_id"],
                "relation": r["relation"],
                "relation_official": r["official"],
                "title": r["title"],
                "alttitle": r["title_jp"],
            }
            for r in rel_rows if r["related_vn_id"]
        ],
        "extlinks": extlinks,
        "external_ratings": ext_ratings,
    }


async def get_jiten_info_pg(vndb_id: str) -> tuple[bool, Optional[dict[str, Any]]]:
    """Look up jiten deck/difficulty data in PostgreSQL.

    Returns ``(pg_available, row_dict_or_none)`` so callers know whether an
    absent row means "not on jiten" vs "PG unavailable; fall back to HTTP".
    """
    vid = _canonical_vn_id(vndb_id)
    if not vid:
        return False, None

    jiten_pool = await get_pool("jiten")
    if jiten_pool is not None:
        try:
            row = await jiten_pool.fetchrow(
                """
                SELECT vd.jiten_deck_id, vd.character_count, vd.difficulty_raw,
                       vd.unique_kanji_count, vd.dialogue_percentage,
                       vd.word_count, vd.unique_word_count,
                       dc.detail_json->'mainDeck'->>'coverName' AS cover_url
                FROM vn_difficulty vd
                LEFT JOIN jiten_deck_cache dc ON dc.vn_id = vd.vn_id
                WHERE vd.vn_id = $1
                """,
                vid,
            )
            if row is None:
                return True, None
            return True, {
                "deck_id": int(row["jiten_deck_id"]),
                "character_count": int(row["character_count"] or 0),
                "difficulty_raw": float(row["difficulty_raw"] or 0.0),
                "cover_url": row["cover_url"] or None,
                "unique_kanji_count": int(row["unique_kanji_count"] or 0),
                "dialogue_percentage": float(row["dialogue_percentage"] or 0.0),
                "word_count": int(row["word_count"] or 0),
                "unique_word_count": int(row["unique_word_count"] or 0),
            }
        except Exception as exc:  # noqa: BLE001
            _log.warning("jiten PG lookup failed for %s: %s", vid, exc)

    stats_pool = await get_pool("vndb_stats")
    if stats_pool is not None:
        try:
            row = await stats_pool.fetchrow(
                """
                SELECT jiten_deck_id, character_count, difficulty_raw,
                       unique_kanji_count, dialogue_percentage,
                       word_count, unique_word_count
                FROM vn_difficulty
                WHERE vn_id = $1
                """,
                vid,
            )
            if row is None:
                return True, None
            return True, {
                "deck_id": int(row["jiten_deck_id"]),
                "character_count": int(row["character_count"] or 0),
                "difficulty_raw": float(row["difficulty_raw"] or 0.0),
                "cover_url": None,
                "unique_kanji_count": int(row["unique_kanji_count"] or 0),
                "dialogue_percentage": float(row["dialogue_percentage"] or 0.0),
                "word_count": int(row["word_count"] or 0),
                "unique_word_count": int(row["unique_word_count"] or 0),
            }
        except Exception as exc:  # noqa: BLE001
            _log.warning("vndb_stats.vn_difficulty lookup failed for %s: %s", vid, exc)

    return False, None


async def search_vns_pg(query: str, limit: int = 25) -> Optional[list[dict[str, Any]]]:
    """Search VNs across English, Japanese, Romaji, VNDB aliases, and Bangumi CN titles."""
    q = (query or "").strip()
    if not q:
        return []
    pool = await get_pool("vndb_stats")
    if pool is None:
        return None
    limit = max(1, min(limit, 25))

    id_match = _VN_ID_RE.fullmatch(q)
    rows = []
    try:
        if id_match:
            exact_id = f"v{id_match.group(1)}"
            row = await pool.fetchrow(
                """
                SELECT id, title, title_romaji, title_jp, image_url, rating, released
                FROM visual_novels
                WHERE id = $1
                """,
                exact_id,
            )
            if row is not None:
                rows = [row]
        if not rows:
            pattern = f"%{q}%"
            prefix = f"{q}%"
            rows = await pool.fetch(
                """
                SELECT vn.id, vn.title, vn.title_romaji, vn.title_jp,
                       vn.image_url, vn.rating, vn.released
                FROM visual_novels vn
                LEFT JOIN vn_external_ratings ext ON ext.vn_id = vn.id
                WHERE vn.title ILIKE $1
                   OR vn.title_jp ILIKE $1
                   OR vn.title_romaji ILIKE $1
                   OR array_to_string(vn.aliases, ' ') ILIKE $1
                   OR ext.bangumi_name_cn ILIKE $1
                ORDER BY
                    CASE
                        WHEN LOWER(vn.title) = LOWER($2)
                          OR LOWER(vn.title_jp) = LOWER($2)
                          OR LOWER(vn.title_romaji) = LOWER($2)
                          OR LOWER(COALESCE(ext.bangumi_name_cn, '')) = LOWER($2) THEN 0
                        WHEN vn.title ILIKE $3
                          OR vn.title_jp ILIKE $3
                          OR vn.title_romaji ILIKE $3 THEN 1
                        ELSE 2
                    END,
                    vn.votecount DESC NULLS LAST,
                    vn.rating DESC NULLS LAST
                LIMIT $4
                """,
                pattern,
                q,
                prefix,
                limit,
            )
    except Exception as exc:  # noqa: BLE001
        _log.warning("search_vns_pg failed for %r: %s", q, exc)
        return None

    out: list[dict[str, Any]] = []
    for r in rows:
        title_data = {
            "primary": r["title"],
            "en": r["title"],
            "ja": r["title_jp"],
            "romaji": r["title_romaji"],
        }
        display_title = r["title_jp"] or r["title"] or r["title_romaji"] or r["id"]
        out.append({
            "id": r["id"],
            "titles": title_data,
            "display": display_title,
            "image": r["image_url"],
            "rating": float(r["rating"]) * 10.0 if r["rating"] is not None else None,
            "released": r["released"].isoformat() if r["released"] else None,
        })
    return out


async def search_tags_pg(query: str, limit: int = 10) -> Optional[list[dict[str, Any]]]:
    """Search searchable VNDB tags in PostgreSQL."""
    q = (query or "").strip()
    if not q:
        return []
    pool = await get_pool("vndb_stats")
    if pool is None:
        return None
    limit = max(1, min(limit, 25))
    try:
        rows = await pool.fetch(
            """
            SELECT id, name, category, searchable
            FROM tags
            WHERE searchable = TRUE
              AND (name ILIKE $1 OR array_to_string(aliases, ' ') ILIKE $1)
            ORDER BY
                CASE
                    WHEN LOWER(name) = LOWER($2) THEN 0
                    WHEN name ILIKE $3 THEN 1
                    ELSE 2
                END,
                vn_count DESC NULLS LAST,
                id ASC
            LIMIT $4
            """,
            f"%{q}%",
            q,
            f"{q}%",
            limit,
        )
    except Exception as exc:  # noqa: BLE001
        _log.warning("search_tags_pg failed for %r: %s", q, exc)
        return None

    return [
        {
            "id": f"g{r['id']}",
            "name": r["name"],
            "category": r["category"],
            "searchable": bool(r["searchable"]),
        }
        for r in rows
    ]


async def search_producers_pg(query: str, limit: int = 10) -> Optional[list[dict[str, Any]]]:
    """Search VNDB producers/developers in PostgreSQL."""
    q = (query or "").strip()
    if not q:
        return []
    pool = await get_pool("vndb_stats")
    if pool is None:
        return None
    limit = max(1, min(limit, 25))
    try:
        rows = await pool.fetch(
            """
            SELECT id, name, original
            FROM producers
            WHERE name ILIKE $1 OR original ILIKE $1
            ORDER BY
                CASE
                    WHEN LOWER(name) = LOWER($2) OR LOWER(COALESCE(original, '')) = LOWER($2) THEN 0
                    WHEN name ILIKE $3 OR original ILIKE $3 THEN 1
                    ELSE 2
                END,
                vn_count DESC NULLS LAST,
                id ASC
            LIMIT $4
            """,
            f"%{q}%",
            q,
            f"{q}%",
            limit,
        )
    except Exception as exc:  # noqa: BLE001
        _log.warning("search_producers_pg failed for %r: %s", q, exc)
        return None

    return [
        {"id": r["id"], "name": r["name"], "original": r["original"]}
        for r in rows
    ]


async def vn_matches_tag_pg(
    vndb_id: str,
    tag_id: str,
    max_spoiler: int,
    min_level: float,
    include_children: bool = True,
) -> Optional[bool]:
    """Check whether ``vndb_id`` carries ``tag_id`` (optionally via child tags)."""
    vid = _canonical_vn_id(vndb_id)
    if not vid:
        return None
    raw_tag = (tag_id or "").strip().lstrip("g")
    if not raw_tag.isdigit():
        return None
    tag_int = int(raw_tag)
    max_spoiler = max(0, min(2, int(max_spoiler)))
    min_level = max(0.0, min(3.0, float(min_level)))

    pool = await get_pool("vndb_stats")
    if pool is None:
        return None

    try:
        exists_vn = await pool.fetchval(
            "SELECT 1 FROM visual_novels WHERE id = $1",
            vid,
        )
        if not exists_vn:
            return None

        if include_children:
            matched = await pool.fetchval(
                """
                WITH RECURSIVE dt AS (
                    SELECT $2::int AS id
                    UNION
                    SELECT tp.tag_id
                    FROM tag_parents tp
                    JOIN dt ON tp.parent_id = dt.id
                )
                SELECT EXISTS (
                    SELECT 1
                    FROM vn_tags vt
                    JOIN dt ON dt.id = vt.tag_id
                    WHERE vt.vn_id = $1
                      AND NOT vt.lie
                      AND vt.score > 0
                      AND vt.spoiler_level <= $3
                      AND vt.score >= $4
                )
                """,
                vid,
                tag_int,
                max_spoiler,
                min_level,
            )
        else:
            matched = await pool.fetchval(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM vn_tags vt
                    WHERE vt.vn_id = $1
                      AND vt.tag_id = $2
                      AND NOT vt.lie
                      AND vt.score > 0
                      AND vt.spoiler_level <= $3
                      AND vt.score >= $4
                )
                """,
                vid,
                tag_int,
                max_spoiler,
                min_level,
            )
        return bool(matched)
    except Exception as exc:  # noqa: BLE001
        _log.warning("vn_matches_tag_pg failed for %s/%s: %s", vid, tag_id, exc)
        return None


async def get_theme_attributes_pg(vndb_id: str) -> Optional[dict[str, Any]]:
    """Fetch developer IDs, release date, and cover sexual score for theme gating."""
    vid = _canonical_vn_id(vndb_id)
    if not vid:
        return None
    pool = await get_pool("vndb_stats")
    if pool is None:
        return None
    try:
        row = await pool.fetchrow(
            """
            SELECT vn.developers, vn.released, vn.image_sexual,
                   (cb.vn_id IS NOT NULL) AS blacklisted
            FROM visual_novels vn
            LEFT JOIN cover_blacklist cb ON cb.vn_id = vn.id
            WHERE vn.id = $1
            """,
            vid,
        )
    except Exception as exc:  # noqa: BLE001
        _log.warning("get_theme_attributes_pg failed for %s: %s", vid, exc)
        return None

    if row is None:
        return None

    cover_sexual: Optional[float]
    if row["blacklisted"]:
        cover_sexual = 2.0
    elif row["image_sexual"] is not None:
        cover_sexual = float(row["image_sexual"])
    else:
        cover_sexual = None

    return {
        "developer_ids": list(row["developers"] or []),
        "released": row["released"].isoformat() if row["released"] else None,
        "cover_sexual": cover_sexual,
    }


def _tag_match_sql(
    tag_int: int,
    max_spoiler: int,
    min_level: float,
    include_children: bool,
    params: list[Any],
) -> str:
    """Build a parameterized EXISTS clause for a single tag probe."""
    params.append(tag_int)
    p_tag = len(params)
    params.append(max_spoiler)
    p_spoil = len(params)
    params.append(min_level)
    p_level = len(params)

    if include_children:
        return (
            "EXISTS ("
            f"WITH RECURSIVE dt AS (SELECT ${p_tag}::int AS id "
            "UNION SELECT tp.tag_id FROM tag_parents tp JOIN dt ON tp.parent_id = dt.id) "
            "SELECT 1 FROM vn_tags vt JOIN dt ON dt.id = vt.tag_id "
            f"WHERE vt.vn_id = vn.id AND NOT vt.lie AND vt.score > 0 "
            f"AND vt.spoiler_level <= ${p_spoil} AND vt.score >= ${p_level})"
        )
    return (
        "EXISTS ("
        "SELECT 1 FROM vn_tags vt "
        f"WHERE vt.vn_id = vn.id AND vt.tag_id = ${p_tag} "
        f"AND NOT vt.lie AND vt.score > 0 "
        f"AND vt.spoiler_level <= ${p_spoil} AND vt.score >= ${p_level})"
    )


async def search_theme_examples_pg(
    rules: dict,
    *,
    limit: int = 6,
    exclude_nsfw_covers: bool = True,
    original_language: Optional[str] = "ja",
) -> Optional[list[dict[str, Any]]]:
    """Query ``vndb_stats`` for example VNs satisfying ALL rules (including character_count)."""
    pool = await get_pool("vndb_stats")
    if pool is None:
        return None

    joins = ["LEFT JOIN cover_blacklist cb ON cb.vn_id = vn.id"]
    where: list[str] = []
    params: list[Any] = []

    if original_language:
        params.append(original_language)
        where.append(f"vn.olang = ${len(params)}")

    if exclude_nsfw_covers:
        params.append(_COVER_BLUR_THRESHOLD)
        where.append(f"cb.vn_id IS NULL AND COALESCE(vn.image_sexual, 0) < ${len(params)}")

    cc = rules.get("character_count")
    if cc and (cc.get("min") is not None or cc.get("max") is not None):
        joins.append("JOIN vn_difficulty vd ON vd.vn_id = vn.id")
        if cc.get("min") is not None:
            params.append(int(cc["min"]))
            where.append(f"vd.character_count >= ${len(params)}")
        if cc.get("max") is not None:
            params.append(int(cc["max"]))
            where.append(f"vd.character_count <= ${len(params)}")

    lr = rules.get("length_rating")
    if lr and (lr.get("min") is not None or lr.get("max") is not None):
        eff_len = (
            "COALESCE(vn.length, CASE "
            "WHEN vn.length_minutes IS NULL OR vn.length_minutes <= 0 THEN NULL "
            "WHEN vn.length_minutes < 120 THEN 1 "
            "WHEN vn.length_minutes < 600 THEN 2 "
            "WHEN vn.length_minutes < 1800 THEN 3 "
            "WHEN vn.length_minutes < 3000 THEN 4 "
            "ELSE 5 END)"
        )
        if lr.get("min") is not None:
            params.append(int(lr["min"]))
            where.append(f"{eff_len} >= ${len(params)}")
        if lr.get("max") is not None:
            params.append(int(lr["max"]))
            where.append(f"{eff_len} <= ${len(params)}")

    dev = rules.get("developers")
    if dev and dev.get("any_of"):
        dev_ids = [d["id"] for d in dev["any_of"] if d.get("id")]
        if dev_ids:
            params.append(dev_ids)
            where.append(f"vn.developers && ${len(params)}::varchar[]")

    rel = rules.get("released")
    if rel:
        after_d = _parse_release_date(rel.get("after"))
        before_d = _parse_release_date(rel.get("before"), end_of_period=True)
        if after_d is not None:
            params.append(after_d)
            where.append(f"vn.released >= ${len(params)}")
        if before_d is not None:
            params.append(before_d)
            where.append(f"vn.released <= ${len(params)}")

    tags = rules.get("tags")
    if tags:
        for entry in tags.get("all_of") or []:
            tag_id, _spoil, level, children = include_probe(tags, entry)
            raw_id = tag_id.lstrip("g")
            if raw_id.isdigit():
                # Spoiler-free examples: spoiler_level = 0 for inclusions.
                where.append(_tag_match_sql(int(raw_id), 0, level, children, params))

        any_entries = tags.get("any_of") or []
        if any_entries:
            any_clauses = []
            for entry in any_entries:
                tag_id, _spoil, level, children = include_probe(tags, entry)
                raw_id = tag_id.lstrip("g")
                if raw_id.isdigit():
                    any_clauses.append(_tag_match_sql(int(raw_id), 0, level, children, params))
            if any_clauses:
                where.append("(" + " OR ".join(any_clauses) + ")")

        for entry in tags.get("none_of") or []:
            tag_id, _spoil, _level, _children = exclude_probe(entry)
            raw_id = tag_id.lstrip("g")
            if raw_id.isdigit():
                lvl = entry.get("min_rating")
                eff_level = _EXCLUDE_MIN_LEVEL if lvl is None else float(lvl)
                where.append(
                    "NOT " + _tag_match_sql(int(raw_id), _EXCLUDE_MAX_SPOILER, eff_level, True, params)
                )

    # Require at least one actual theme constraint beyond olang/nsfw.
    has_rule_constraint = bool(
        (cc and (cc.get("min") is not None or cc.get("max") is not None))
        or (lr and (lr.get("min") is not None or lr.get("max") is not None))
        or (dev and dev.get("any_of"))
        or (rel and (rel.get("after") or rel.get("before")))
        or (tags and any(tags.get(b) for b in ("all_of", "any_of", "none_of")))
    )
    if not has_rule_constraint:
        return []

    params.append(max(1, min(limit, 25)))
    where_sql = " WHERE " + " AND ".join(where) if where else ""
    sql = (
        "SELECT vn.id, vn.title, vn.title_jp, vn.rating, vn.votecount, "
        "vn.released, vn.image_url, vn.image_sexual "
        f"FROM visual_novels vn {' '.join(joins)}"
        f"{where_sql} "
        "ORDER BY vn.rating DESC NULLS LAST, vn.votecount DESC NULLS LAST "
        f"LIMIT ${len(params)}"
    )

    try:
        rows = await pool.fetch(sql, *params)
    except Exception as exc:  # noqa: BLE001
        _log.warning("search_theme_examples_pg failed: %s", exc)
        return None

    return [
        {
            "id": r["id"],
            "title": r["title"],
            "alttitle": r["title_jp"],
            "rating": float(r["rating"]) * 10.0 if r["rating"] is not None else None,
            "votecount": r["votecount"],
            "released": r["released"].isoformat() if r["released"] else None,
            "image": {
                "url": r["image_url"],
                "sexual": float(r["image_sexual"]) if r["image_sexual"] is not None else 0.0,
            },
        }
        for r in rows
    ]


async def lookup_vndb_user_pg(query: str) -> Optional[tuple[str, str]]:
    """Look up a VNDB user by uid (``u123``) or username in ``vndb.public.users``."""
    q = (query or "").strip()
    if not q:
        return None
    pool = await get_pool("vndb")
    if pool is None:
        return None
    try:
        m = _UID_RE.fullmatch(q)
        if m:
            row = await pool.fetchrow(
                "SELECT id, username FROM users WHERE id = $1",
                f"u{m.group(1)}",
            )
        else:
            row = await pool.fetchrow(
                "SELECT id, username FROM users WHERE LOWER(username) = LOWER($1) LIMIT 1",
                q,
            )
    except Exception as exc:  # noqa: BLE001
        _log.warning("lookup_vndb_user_pg failed for %r: %s", q, exc)
        return None

    if row is None or not row["id"]:
        return None
    uid = str(row["id"]).lower()
    username = str(row["username"] or uid)[:64]
    return uid, username


def _date_to_unix(d: Optional[date]) -> Optional[int]:
    if d is None:
        return None
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())


async def fetch_vndb_ulist_pg(vndb_uid: str) -> Optional[list[dict[str, Any]]]:
    """Fetch public read-related ulist entries for ``vndb_uid`` from ``vndb`` PG."""
    uid = (vndb_uid or "").strip().lower()
    if not _UID_RE.fullmatch(uid):
        return None
    pool = await get_pool("vndb")
    if pool is None:
        return None

    try:
        user_exists = await pool.fetchval("SELECT 1 FROM users WHERE id = $1", uid)
        if not user_exists:
            return None

        rows = await pool.fetch(
            """
            SELECT ul.vid,
                   ul.vote,
                   ul.vote_date,
                   ul.finished,
                   ul.lastmod,
                   ul.notes,
                   ul.labels,
                   COALESCE(
                       (SELECT t.title FROM vn_titles t
                        WHERE t.id = ul.vid AND t.lang = 'en'
                        ORDER BY t.official DESC LIMIT 1),
                       (SELECT t.latin FROM vn_titles t
                        WHERE t.id = ul.vid AND t.lang = 'ja'
                          AND t.latin IS NOT NULL AND t.latin <> ''
                        ORDER BY t.official DESC LIMIT 1),
                       (SELECT t.title FROM vn_titles t
                        WHERE t.id = ul.vid
                        ORDER BY t.official DESC LIMIT 1)
                   ) AS title,
                   (SELECT t.title FROM vn_titles t
                    WHERE t.id = ul.vid AND t.lang = 'ja'
                    ORDER BY t.official DESC LIMIT 1) AS alttitle
            FROM ulist_vns ul
            WHERE ul.uid = $1
              AND ul.labels && $2::smallint[]
            ORDER BY ul.lastmod DESC NULLS LAST, ul.vid ASC
            LIMIT $3
            """,
            uid,
            _READ_LABELS,
            _ULIST_MAX_ROWS,
        )
    except Exception as exc:  # noqa: BLE001
        _log.warning("fetch_vndb_ulist_pg failed for %s: %s", uid, exc)
        return None

    out: list[dict[str, Any]] = []
    for r in rows:
        vid = r["vid"]
        if not isinstance(vid, str) or not _VN_ID_RE.fullmatch(vid):
            continue
        vote = r["vote"]
        if not isinstance(vote, int) or not (10 <= vote <= 100):
            vote = None
        labels = set(r["labels"] or [])
        notes = (r["notes"] or "").strip() or None
        if notes and len(notes) > _NOTE_LIMIT:
            notes = notes[:_NOTE_LIMIT]
        voted = r["vote_date"].isoformat() if r["vote_date"] else None
        finished = r["finished"].isoformat() if r["finished"] else None
        out.append({
            "vndb_id": vid,
            "vote": vote,
            "voted": voted,
            "finished": finished,
            "is_finished": 1 if _LABEL_FINISHED in labels else 0,
            "notes": notes,
            "lastmod": _date_to_unix(r["lastmod"]),
            "title": r["title"],
            "alttitle": r["alttitle"],
        })
    return out


async def get_vn_duration_signals(vndb_id: str) -> Optional[dict[str, Any]]:
    """Fetch playtime distributions and completion risk across ``vndb_stats``, ``vndb``, and ``egs``."""
    vid = _canonical_vn_id(vndb_id)
    if not vid or not is_configured():
        return None

    stats_pool, vndb_pool = await asyncio.gather(
        get_pool("vndb_stats"),
        get_pool("vndb"),
    )

    async def _fetch_stats():
        if stats_pool is None:
            return None
        try:
            return await stats_pool.fetchrow(
                """
                SELECT
                    vn.length, vn.length_minutes,
                    vn.list_playing, vn.list_finished, vn.list_stalled, vn.list_dropped,
                    ext.primary_egs_id, ext.egs_playtime_median, ext.egs_fun_time_median,
                    ext.primary_bangumi_id
                FROM visual_novels vn
                LEFT JOIN vn_external_ratings ext ON ext.vn_id = vn.id
                WHERE vn.id = $1
                """,
                vid,
            )
        except Exception as exc:  # noqa: BLE001
            _log.warning("get_vn_duration_signals stats failed for %s: %s", vid, exc)
            return None

    async def _fetch_votes():
        if vndb_pool is None:
            return None
        try:
            return await vndb_pool.fetchrow(
                """
                SELECT
                    count(*) AS all_n,
                    percentile_cont(0.25) WITHIN GROUP (ORDER BY length) AS all_p25,
                    percentile_cont(0.50) WITHIN GROUP (ORDER BY length) AS all_med,
                    percentile_cont(0.75) WITHIN GROUP (ORDER BY length) AS all_p75,
                    count(*) FILTER (WHERE 'ja' = ANY(lang)) AS ja_n,
                    percentile_cont(0.25) WITHIN GROUP (ORDER BY length) FILTER (WHERE 'ja' = ANY(lang)) AS ja_p25,
                    percentile_cont(0.50) WITHIN GROUP (ORDER BY length) FILTER (WHERE 'ja' = ANY(lang)) AS ja_med,
                    percentile_cont(0.75) WITHIN GROUP (ORDER BY length) FILTER (WHERE 'ja' = ANY(lang)) AS ja_p75,
                    count(*) FILTER (WHERE 'en' = ANY(lang)) AS en_n,
                    percentile_cont(0.50) WITHIN GROUP (ORDER BY length) FILTER (WHERE 'en' = ANY(lang)) AS en_med
                FROM vn_length_votes
                WHERE vid = $1 AND length > 0
                """,
                vid,
            )
        except Exception as exc:  # noqa: BLE001
            _log.warning("get_vn_duration_signals vndb votes failed for %s: %s", vid, exc)
            return None

    stats_row, votes_row = await asyncio.gather(_fetch_stats(), _fetch_votes())
    if stats_row is None and votes_row is None:
        return None

    sd = dict(stats_row) if stats_row else {}
    vd = dict(votes_row) if votes_row else {}

    egs_id = sd.get("primary_egs_id")
    egs_row = None
    if egs_id is not None:
        egs_pool = await get_pool("egs")
        if egs_pool is not None:
            try:
                egs_row = await egs_pool.fetchrow(
                    """
                    SELECT
                        count(*) AS egs_play_votes,
                        percentile_cont(0.25) WITHIN GROUP (ORDER BY total_play_time) AS egs_p25,
                        percentile_cont(0.50) WITHIN GROUP (ORDER BY total_play_time) AS egs_med,
                        percentile_cont(0.75) WITHIN GROUP (ORDER BY total_play_time) AS egs_p75
                    FROM userreview
                    WHERE game = $1
                      AND total_play_time IS NOT NULL
                      AND total_play_time > 0
                    """,
                    int(egs_id),
                )
            except Exception as exc:  # noqa: BLE001
                _log.warning("get_vn_duration_signals egs failed for %s: %s", vid, exc)
    ed = dict(egs_row) if egs_row else {}

    def _num(val: Any) -> Optional[float]:
        return float(val) if val is not None else None

    finished = int(sd.get("list_finished") or 0)
    stalled = int(sd.get("list_stalled") or 0)
    dropped = int(sd.get("list_dropped") or 0)
    completion_sample = finished + stalled + dropped
    stall_drop_rate = (
        round((stalled + dropped) / completion_sample, 4)
        if completion_sample >= 20
        else None
    )

    egs_votes = int(ed.get("egs_play_votes") or 0)
    egs_med = _num(ed.get("egs_med"))
    if egs_med is None and sd.get("egs_playtime_median") is not None:
        egs_med = float(sd["egs_playtime_median"])

    return {
        "vndb_id": vid,
        "length": sd.get("length"),
        "length_minutes": _num(sd.get("length_minutes")),
        "vndb_all_votes": int(vd.get("all_n") or 0),
        "vndb_all_p25_minutes": _num(vd.get("all_p25")),
        "vndb_all_median_minutes": _num(vd.get("all_med")),
        "vndb_all_p75_minutes": _num(vd.get("all_p75")),
        "vndb_ja_votes": int(vd.get("ja_n") or 0),
        "vndb_ja_p25_minutes": _num(vd.get("ja_p25")),
        "vndb_ja_median_minutes": _num(vd.get("ja_med")),
        "vndb_ja_p75_minutes": _num(vd.get("ja_p75")),
        "vndb_en_votes": int(vd.get("en_n") or 0),
        "vndb_en_median_minutes": _num(vd.get("en_med")),
        "egs_id": int(egs_id) if egs_id is not None else None,
        "egs_play_votes": egs_votes,
        "egs_p25_hours": _num(ed.get("egs_p25")),
        "egs_median_hours": egs_med,
        "egs_p75_hours": _num(ed.get("egs_p75")),
        "egs_fun_hours": _num(sd.get("egs_fun_time_median")),
        "completion_sample": completion_sample if completion_sample > 0 else None,
        "stall_drop_rate": stall_drop_rate,
    }
