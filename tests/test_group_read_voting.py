"""Tests for duration-based group-read voting, Discord Scheduled Events, and migration."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import io
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import discord
from PIL import Image
import pytest

import cogs.vn_cycle as vn_cycle
from cogs.vn_cycle import (
    GROUP_READ_KIND,
    GROUP_READ_PERIOD_SENTINEL,
    VNCycleCog,
    VotingAdminPanelView,
    _build_panel_text,
    _create_group_read_event,
    _fetch_panel_state,
    _render_group_read_event_image,
)
from lib.migrations import _add_group_read_fields, run_migrations
from lib.monthly_banner import MonthlyBannerGenerator
from lib.utils import DatabaseQueries
from lib.vn_duration import WindowEstimate, estimate_from_sources
from lib.vndb_api import CREATE_VNDB_CACHE_TABLE
from tests.conftest import FakeBot


GUILD_ID = 555_001


class _FollowupRecorder:
    def __init__(self) -> None:
        self.messages: list[dict] = []

    async def send(self, content=None, **kwargs):
        self.messages.append({"content": content, **kwargs})
        msg = MagicMock()
        msg.id = 900_000 + len(self.messages)
        return msg


class _FakeChannel:
    def __init__(self, channel_id: int = 777_001) -> None:
        self.id = channel_id

    async def fetch_message(self, message_id: int):
        msg = MagicMock()
        msg.id = message_id
        msg.edit = AsyncMock()
        return msg


def _make_interaction(guild) -> SimpleNamespace:
    return SimpleNamespace(
        guild=guild,
        guild_id=guild.id,
        channel=_FakeChannel(),
        channel_id=777_001,
        user=SimpleNamespace(id=1, name="admin", display_name="Admin"),
        followup=_FollowupRecorder(),
    )


def _make_cog(bot: FakeBot, guild) -> VNCycleCog:
    cog = object.__new__(VNCycleCog)
    cog.bot = bot
    cog._close_tasks = {}
    cog._close_locks = {}
    bot.get_guild = lambda gid: guild if gid == guild.id else None
    bot.get_channel = lambda cid: _FakeChannel(cid)
    bot.get_user = lambda uid: None
    bot.get_cog = lambda name: None
    bot.add_view = lambda view: None
    return cog


async def _seed_nomination(
    bot: FakeBot,
    *,
    vndb_id: str,
    user_id: int,
    title: str,
    guild_id: int = GUILD_ID,
) -> int:
    return await bot.RUN_RETURNING_ID(
        DatabaseQueries.INSERT_NOMINATION_AS_PICK,
        (
            vndb_id,
            guild_id,
            GROUP_READ_PERIOD_SENTINEL,
            GROUP_READ_PERIOD_SENTINEL,
            10,
            None,
            user_id,
            title,
        ),
    )


@pytest.fixture
async def schema_bot(fake_bot: FakeBot) -> FakeBot:
    await run_migrations(fake_bot)
    await fake_bot.RUN(DatabaseQueries.CREATE_VN_TITLES_TABLE)
    await fake_bot.RUN(DatabaseQueries.CREATE_READING_LOGS_TABLE)
    await fake_bot.RUN(CREATE_VNDB_CACHE_TABLE)
    return fake_bot


# ---------------------------------------------------------------------------
# 1. Pure estimator tests
# ---------------------------------------------------------------------------


def test_estimate_from_sources_fuses_signals_and_damps_outliers():
    jiten = SimpleNamespace(character_count=800_000, difficulty_raw=2.4)
    signals = {
        "vndb_ja_votes": 18,
        "vndb_ja_median_minutes": 3000.0,  # 50h
        "vndb_ja_p25_minutes": 2400.0,
        "vndb_ja_p75_minutes": 3900.0,
        "vndb_all_votes": 60,
        "vndb_all_median_minutes": 2400.0,
        "egs_play_votes": 40,
        "egs_median_hours": 11.0,  # extreme episodic mismatch (~3x lower)
    }
    est = estimate_from_sources(
        vndb_data={"length_minutes": 2400},
        jiten_info=jiten,
        duration_signals=signals,
        vndb_id="v24",
    )
    assert est.days >= 14
    assert est.days <= 84
    assert est.days % 7 == 0
    egs_src = next(s for s in est.sources if s.key == "egs")
    assert egs_src.damped is True


# ---------------------------------------------------------------------------
# 2. Migration idempotency tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_group_read_migration_is_idempotent_on_legacy_schema(fake_bot: FakeBot):
    # Simulate an older vn_titles + vn_cycles DB lacking the new columns.
    await fake_bot.RUN(
        """
        CREATE TABLE vn_titles (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            vndb_id TEXT NOT NULL,
            guild_id INTEGER,
            start_month TEXT NOT NULL,
            end_month TEXT NOT NULL,
            is_monthly_points INTEGER NOT NULL,
            status TEXT NOT NULL DEFAULT 'monthly'
        );
        """
    )
    await run_migrations(fake_bot)
    # Re-run to verify idempotency.
    await _add_group_read_fields(fake_bot)

    title_cols = {r[1] for r in await fake_bot.GET("PRAGMA table_info(vn_titles)")}
    cycle_cols = {r[1] for r in await fake_bot.GET("PRAGMA table_info(vn_cycles)")}
    assert {"start_date", "end_date", "duration_days", "estimated_hours", "discord_event_id"}.issubset(title_cols)
    assert {"duration_days_override", "discord_event_id"}.issubset(cycle_cols)


# ---------------------------------------------------------------------------
# 3. Dashboard panel & voting lifecycle tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_manage_voting_panel_uses_group_read_instead_of_monthly_seasonal(
    schema_bot: FakeBot,
):
    guild = MagicMock()
    guild.id = GUILD_ID
    cog = _make_cog(schema_bot, guild)

    state = await _fetch_panel_state(schema_bot, GUILD_ID)
    text = await _build_panel_text(schema_bot, state)
    assert "Group vote #1" in text
    assert "Monthly" not in text
    assert "Seasonal" not in text

    view = VotingAdminPanelView(cog, state)
    labels = [getattr(c, "label", "") for c in view.children]
    assert "Open group vote #1" in labels
    assert "Open monthly voting" not in labels
    assert "Open seasonal voting" not in labels


@pytest.mark.asyncio
async def test_session_numbers_increment_per_guild_and_titles_use_them(
    schema_bot: FakeBot, monkeypatch
):
    from lib.utils import get_group_vote_session_number

    async def _fake_estimate(_bot, vndb_id: str):
        return WindowEstimate(vndb_id=vndb_id, server_hours=10.0, days=14), None

    monkeypatch.setattr(vn_cycle, "estimate_vn_duration", _fake_estimate)
    guild = MagicMock()
    guild.id = GUILD_ID
    guild.create_scheduled_event = AsyncMock(return_value=None)
    cog = _make_cog(schema_bot, guild)
    interaction = _make_interaction(guild)

    nom = await _seed_nomination(schema_bot, vndb_id="v1", user_id=1, title="A")
    await cog._open_voting(interaction, kind=GROUP_READ_KIND)
    c1 = await schema_bot.GET_ONE(DatabaseQueries.GET_ACTIVE_CYCLE, (GUILD_ID, GROUP_READ_KIND))
    assert await get_group_vote_session_number(schema_bot, GUILD_ID, c1[0]) == 1
    nominees = await schema_bot.GET(DatabaseQueries.GET_CYCLE_NOMINEES, (c1[0],))
    tally = await schema_bot.GET(DatabaseQueries.TALLY_VOTES, (c1[0],))
    embed = await vn_cycle._render_vote_prompt(schema_bot, c1, nominees, tally)
    assert embed.title == "🗳️ Group vote #1"

    await schema_bot.RUN(DatabaseQueries.INSERT_VOTE, (c1[0], 100, GUILD_ID, nom))
    await cog._close_voting(interaction, kind=GROUP_READ_KIND)
    assert "Group vote #1" in interaction.followup.messages[-1]["content"]

    # Next session is #2 for this guild, but #1 for another guild.
    assert await get_group_vote_session_number(schema_bot, GUILD_ID) == 2
    assert await get_group_vote_session_number(schema_bot, GUILD_ID + 1) == 1


@pytest.mark.asyncio
async def test_group_read_nominations_show_in_pool(schema_bot: FakeBot):
    from cogs.vn_title_management import VNTitleManagement

    schema_bot.get_guild = lambda gid: None
    await _seed_nomination(schema_bot, vndb_id="v9", user_id=5, title="Pool Nominee")
    pool_cog = object.__new__(VNTitleManagement)
    pool_cog.bot = schema_bot
    for filt in ("all", "nominations"):
        pages = await pool_cog._build_pool_pages(
            schema_bot, guild_id=GUILD_ID, month=8, year=2026,
            filter_value=filt, all_servers=False,
        )
        body = pages[0].description
        assert "Pool Nominee" in body
        assert "Group vote #1 nominations" in body
        assert "group_read" not in body


@pytest.mark.asyncio
async def test_group_read_close_promotes_winner_and_creates_scheduled_event(
    schema_bot: FakeBot, monkeypatch
):
    created_events = []

    async def _fake_create_event(**kwargs):
        created_events.append(kwargs)
        ev = MagicMock()
        ev.id = 888_777_666
        ev.url = "https://discord.com/events/555001/888777666"
        return ev

    guild = MagicMock()
    guild.id = GUILD_ID
    guild.create_scheduled_event = AsyncMock(side_effect=_fake_create_event)

    async def _fake_estimate(_bot, vndb_id: str):
        return WindowEstimate(vndb_id=vndb_id, server_hours=42.5, days=35), None

    monkeypatch.setattr(vn_cycle, "estimate_vn_duration", _fake_estimate)
    fake_vn = SimpleNamespace(
        vndb_id="v2002",
        title_en="STEINS;GATE",
        title_ja="STEINS;GATE",
        description="A sci-fi visual novel about time travel.",
        get_normalized_description=AsyncMock(
            return_value="A sci-fi visual novel about time travel."
        ),
    )
    monkeypatch.setattr(vn_cycle, "from_vndb_id", AsyncMock(return_value=fake_vn))
    fake_png = b"\x89PNG\r\n\x1a\nfake"
    monkeypatch.setattr(
        vn_cycle,
        "_render_group_read_event_image",
        AsyncMock(return_value=fake_png),
    )

    nom1 = await _seed_nomination(schema_bot, vndb_id="v2002", user_id=10, title="STEINS;GATE")
    nom2 = await _seed_nomination(schema_bot, vndb_id="v2016", user_id=11, title="悪魔城ドラキュラ")

    cog = _make_cog(schema_bot, guild)
    interaction = _make_interaction(guild)

    await cog._open_voting(
        interaction,
        kind=GROUP_READ_KIND,
        choice_mode="single",
        winner_count=1,
    )

    cycle = await schema_bot.GET_ONE(DatabaseQueries.GET_ACTIVE_CYCLE, (GUILD_ID, GROUP_READ_KIND))
    assert cycle is not None
    cycle_id = cycle[0]

    # Cast votes: 2 votes for nom1, 1 for nom2.
    await schema_bot.RUN(DatabaseQueries.INSERT_VOTE, (cycle_id, 100, GUILD_ID, nom1))
    await schema_bot.RUN(DatabaseQueries.INSERT_VOTE, (cycle_id, 101, GUILD_ID, nom1))
    await schema_bot.RUN(DatabaseQueries.INSERT_VOTE, (cycle_id, 102, GUILD_ID, nom2))

    await cog._close_voting(interaction, kind=GROUP_READ_KIND)

    # Verify DB promotion.
    row = await schema_bot.GET_ONE(
        "SELECT status, start_month, end_month, start_date, end_date, duration_days, estimated_hours, discord_event_id "
        "FROM vn_titles WHERE id = ?",
        (nom1,),
    )
    assert row[0] == "group_read"
    assert row[3] is not None and row[4] is not None
    assert row[5] == 35
    assert pytest.approx(row[6], rel=1e-3) == 42.5
    assert row[7] == "888777666"

    # Loser stays nominated for future cycles.
    loser = await schema_bot.GET_ONE("SELECT status FROM vn_titles WHERE id = ?", (nom2,))
    assert loser[0] == "nominated"

    # Verify Discord Scheduled Event call.
    assert len(created_events) == 1
    ev_call = created_events[0]
    assert ev_call["name"] == "STEINS;GATE"
    assert ev_call["location"] == "STEINS;GATE · ~42h 30m"
    assert ev_call["description"].startswith("A sci-fi visual novel about time travel.\n\n")
    assert "https://vnclub.figamin.net/vn/v2002/" in ev_call["description"]
    assert "vndb.org" not in ev_call["description"]
    assert "Window:" not in ev_call["description"]
    assert "/log_group_read" not in ev_call["description"]
    assert "VNCR Group Read" not in ev_call["description"]
    assert ev_call["entity_type"] == discord.EntityType.external
    assert ev_call["privacy_level"] == discord.PrivacyLevel.guild_only
    assert ev_call["image"] == fake_png
    delta_days = (ev_call["end_time"] - ev_call["start_time"]).total_seconds() / 86400.0
    assert 34.9 <= delta_days <= 35.1

    # Verify admin summary mentions duration & event.
    last_msg = interaction.followup.messages[-1]["content"]
    assert "35 days" in last_msg
    assert "Scheduled event created" in last_msg


@pytest.mark.asyncio
async def test_group_read_duration_override_and_forbidden_event_handled_gracefully(
    schema_bot: FakeBot, monkeypatch
):
    fake_resp = MagicMock()
    fake_resp.status = 403
    fake_resp.reason = "Forbidden"
    guild = MagicMock()
    guild.id = GUILD_ID
    guild.create_scheduled_event = AsyncMock(
        side_effect=discord.Forbidden(fake_resp, "Missing Permissions")
    )

    async def _fake_estimate(_bot, vndb_id: str):
        return WindowEstimate(vndb_id=vndb_id, server_hours=18.0, days=21), None

    monkeypatch.setattr(vn_cycle, "estimate_vn_duration", _fake_estimate)
    monkeypatch.setattr(vn_cycle, "from_vndb_id", AsyncMock(return_value=None))
    monkeypatch.setattr(
        vn_cycle,
        "_render_group_read_event_image",
        AsyncMock(return_value=None),
    )

    nom1 = await _seed_nomination(schema_bot, vndb_id="v97", user_id=20, title="Narcissu")
    cog = _make_cog(schema_bot, guild)
    interaction = _make_interaction(guild)

    await cog._open_voting(
        interaction,
        kind=GROUP_READ_KIND,
        choice_mode="single",
        winner_count=1,
        read_duration_days=28,
    )
    cycle = await schema_bot.GET_ONE(DatabaseQueries.GET_ACTIVE_CYCLE, (GUILD_ID, GROUP_READ_KIND))
    await schema_bot.RUN(DatabaseQueries.INSERT_VOTE, (cycle[0], 200, GUILD_ID, nom1))

    await cog._close_voting(interaction, kind=GROUP_READ_KIND)

    row = await schema_bot.GET_ONE(
        "SELECT status, duration_days, estimated_hours, discord_event_id FROM vn_titles WHERE id = ?",
        (nom1,),
    )
    assert row[0] == "group_read"
    assert row[1] == 28  # admin override won over 21-day estimate
    assert pytest.approx(row[2], rel=1e-3) == 18.0
    assert row[3] is None

    summary = interaction.followup.messages[-1]["content"]
    assert "28 days" in summary
    assert "Manage Events" in summary


@pytest.mark.asyncio
async def test_reopen_group_read_cycle_deletes_event_and_demotes_winner(
    schema_bot: FakeBot, monkeypatch
):
    fake_event = MagicMock()
    fake_event.id = 444_555
    fake_event.url = "https://discord.com/events/555001/444555"
    fake_event.delete = AsyncMock()

    guild = MagicMock()
    guild.id = GUILD_ID
    guild.create_scheduled_event = AsyncMock(return_value=fake_event)
    guild.get_scheduled_event = MagicMock(return_value=fake_event)

    async def _fake_estimate(_bot, vndb_id: str):
        return WindowEstimate(vndb_id=vndb_id, server_hours=20.0, days=21), None

    monkeypatch.setattr(vn_cycle, "estimate_vn_duration", _fake_estimate)
    monkeypatch.setattr(vn_cycle, "from_vndb_id", AsyncMock(return_value=None))
    monkeypatch.setattr(
        vn_cycle,
        "_render_group_read_event_image",
        AsyncMock(return_value=None),
    )

    nom1 = await _seed_nomination(schema_bot, vndb_id="v123", user_id=30, title="Test VN")
    cog = _make_cog(schema_bot, guild)
    interaction = _make_interaction(guild)

    await cog._open_voting(interaction, kind=GROUP_READ_KIND, choice_mode="single", winner_count=1)
    cycle = await schema_bot.GET_ONE(DatabaseQueries.GET_ACTIVE_CYCLE, (GUILD_ID, GROUP_READ_KIND))
    cycle_id = cycle[0]
    await schema_bot.RUN(DatabaseQueries.INSERT_VOTE, (cycle_id, 300, GUILD_ID, nom1))
    await cog._close_voting(interaction, kind=GROUP_READ_KIND)

    await cog._reopen_voting(interaction, cycle_id)

    fake_event.delete.assert_awaited_once()
    row = await schema_bot.GET_ONE(
        "SELECT status, start_month, end_month, start_date, end_date, duration_days, discord_event_id "
        "FROM vn_titles WHERE id = ?",
        (nom1,),
    )
    assert row == ("nominated", "group_read", "group_read", None, None, None, None)
    reopened = await schema_bot.GET_ONE(DatabaseQueries.GET_CYCLE_BY_ID, (cycle_id,))
    assert reopened[2] == "voting"


@pytest.mark.asyncio
async def test_create_group_read_event_omits_image_when_none():
    recorded: list[dict] = []

    async def _fake_create_event(**kwargs):
        recorded.append(kwargs)
        ev = MagicMock()
        ev.id = 12345
        ev.url = "https://discord.com/events/1/12345"
        return ev

    guild = MagicMock()
    guild.create_scheduled_event = AsyncMock(side_effect=_fake_create_event)
    start_dt = datetime(2026, 12, 7, tzinfo=timezone.utc)
    end_dt = start_dt + timedelta(days=49)

    await _create_group_read_event(
        guild, "Test VN", "v539", start_dt, end_dt, 49, 31.05, image=None,
    )
    assert "image" not in recorded[0]

    await _create_group_read_event(
        guild, "Test VN", "v539", start_dt, end_dt, 49, 31.05, image=b"pngbytes",
    )
    assert recorded[1]["image"] == b"pngbytes"


@pytest.mark.asyncio
async def test_render_group_read_event_image_produces_banner_png(monkeypatch):
    fake_vn = SimpleNamespace(
        vndb_id="v539",
        title_ja="めぐり、ひとひら。",
        title_en="Meguri, Hitohira.",
        thumbnail_url=None,
        thumbnail_is_nsfw=False,
        length_rating=3,
        length_minutes=1860,
        description=None,
    )
    fake_jiten = SimpleNamespace(
        character_count=600000,
        difficulty_raw=2.8,
        unique_kanji_count=1800,
        dialogue_percentage=55.0,
        cover_url=None,
    )

    class _FakeJitenClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc_val, exc_tb):
            return None

        async def get_by_vndb_id(self, vndb_id: str, need_cover: bool = False):
            return fake_jiten

    monkeypatch.setattr(vn_cycle, "from_vndb_id", AsyncMock(return_value=fake_vn))
    monkeypatch.setattr(vn_cycle, "JitenClient", _FakeJitenClient)
    monkeypatch.setattr(vn_cycle, "fetch_vndb_extras", AsyncMock(return_value={}))

    start_dt = datetime(2026, 12, 7, tzinfo=timezone.utc)
    end_dt = start_dt + timedelta(days=49)
    data = await _render_group_read_event_image(
        MagicMock(), "v539", start_dt, end_dt, 49,
    )

    assert data is not None
    assert data.startswith(b"\x89PNG")
    with Image.open(io.BytesIO(data)) as img:
        assert img.size == (
            MonthlyBannerGenerator.BANNER_WIDTH,
            MonthlyBannerGenerator.BANNER_HEIGHT,
        )


@pytest.mark.asyncio
async def test_render_group_read_event_image_returns_none_on_missing_vn_or_error(monkeypatch):
    start_dt = datetime(2026, 12, 7, tzinfo=timezone.utc)
    end_dt = start_dt + timedelta(days=49)

    monkeypatch.setattr(vn_cycle, "from_vndb_id", AsyncMock(return_value=None))
    assert await _render_group_read_event_image(MagicMock(), "v539", start_dt, end_dt, 49) is None

    monkeypatch.setattr(vn_cycle, "from_vndb_id", AsyncMock(side_effect=RuntimeError("boom")))
    assert await _render_group_read_event_image(MagicMock(), "v539", start_dt, end_dt, 49) is None


@pytest.mark.asyncio
async def test_create_group_read_event_formatting_and_truncation():
    recorded: list[dict] = []

    async def _fake_create_event(**kwargs):
        recorded.append(kwargs)
        ev = MagicMock()
        ev.id = 12345
        ev.url = "https://discord.com/events/1/12345"
        return ev

    guild = MagicMock()
    guild.create_scheduled_event = AsyncMock(side_effect=_fake_create_event)
    start_dt = datetime(2026, 12, 7, tzinfo=timezone.utc)
    end_dt = start_dt + timedelta(days=49)

    # 1. Romaji + estimated reading time + VNDB description.
    await _create_group_read_event(
        guild,
        "めぐり、ひとひら。",
        "v539",
        start_dt,
        end_dt,
        49,
        31.05,
        romaji_title="Meguri, Hitohira.",
        vn_description="A short story about autumn leaves.",
    )
    ev1 = recorded[-1]
    assert ev1["name"] == "めぐり、ひとひら。"
    assert ev1["location"] == "Meguri, Hitohira. · ~31h 3m"
    assert ev1["description"] == (
        "A short story about autumn leaves.\n\n"
        "December 7, 2026 – January 25, 2027\n"
        "https://vnclub.figamin.net/vn/v539/"
    )

    # 2. No romaji -> only estimated reading time in location.
    await _create_group_read_event(
        guild,
        "めぐり、ひとひら。",
        "v539",
        start_dt,
        end_dt,
        49,
        31.05,
        romaji_title=None,
        vn_description=None,
    )
    ev2 = recorded[-1]
    assert ev2["location"] == "~31h 3m"
    assert ev2["description"] == (
        "December 7, 2026 – January 25, 2027\n"
        "https://vnclub.figamin.net/vn/v539/"
    )

    # 3. Long romaji preserves estimated reading time within 100 chars;
    #    long VNDB description truncates while preserving the footer.
    long_romaji = "A" * 120
    long_desc = "Word " * 300
    await _create_group_read_event(
        guild,
        "Long Title",
        "v539",
        start_dt,
        end_dt,
        49,
        31.05,
        romaji_title=long_romaji,
        vn_description=long_desc,
    )
    ev3 = recorded[-1]
    assert len(ev3["location"]) <= 100
    assert ev3["location"].endswith(" · ~31h 3m")
    assert len(ev3["description"]) <= 1000
    assert ev3["description"].endswith(
        "\n\nDecember 7, 2026 – January 25, 2027\n"
        "https://vnclub.figamin.net/vn/v539/"
    )

    # 4. Neither romaji nor estimated hours -> falls back to vndb_id.
    await _create_group_read_event(
        guild,
        "Fallback VN",
        "v539",
        start_dt,
        end_dt,
        49,
        None,
        romaji_title="",
        vn_description="No description available.",
    )
    ev4 = recorded[-1]
    assert ev4["location"] == "v539"
    assert ev4["description"] == (
        "December 7, 2026 – January 25, 2027\n"
        "https://vnclub.figamin.net/vn/v539/"
    )
