"""/play codes, who gets them, and the operator command behind them."""
from __future__ import annotations

import re
import time
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

import cogs.game_access as cog_mod
from lib import game_access as ga
from lib.migrations import run_migrations
from lib.utils import ValidationError
from tests.test_rating_scale_commands import FakeInteraction, FakeUser

GUILD, OTHER, OPERATOR, ROLE = 4242, 777, 900, 55
SECRET = "s" * 40


@pytest.fixture
async def cog(fake_bot, monkeypatch):
    monkeypatch.setenv("GAME_ACCESS_SECRET", SECRET)
    monkeypatch.setattr(cog_mod, "AUTHORIZED_USER_IDS", [OPERATOR])
    await run_migrations(fake_bot)
    return cog_mod.GameAccess(fake_bot)


def _inter(cog, uid=1, guild=GUILD, roles=()):
    user = FakeUser(uid, "member")
    user.roles = [SimpleNamespace(id=r) for r in roles]
    inter = FakeInteraction(cog.bot, user, guild)
    inter.deferred = {}

    async def defer(**kwargs):
        inter.deferred.update(kwargs)
        inter.response._done = True

    inter.response.defer = defer
    return inter


async def _manage(cog, action, uid=OPERATOR, guild=GUILD, **kwargs):
    inter = _inter(cog, uid, guild)
    await cog_mod.GameAccess.manage_games.callback(cog, inter, SimpleNamespace(value=action), **kwargs)
    return inter


async def _play(cog, game=None, **kwargs):
    inter = _inter(cog, **kwargs)
    await cog_mod.GameAccess.play.callback(cog, inter, game)
    return inter


async def _add(cog, **kwargs):
    return await _manage(cog, "add", **{"game": "megami", "name": "戦女神", "url": "https://x.example/megami/", **kwargs})


def test_code_matches_the_published_vector():
    """docs/game-access.md and the games' own tests use this vector; a change
    here locks everyone out of every game."""
    key = "9c30a43eb48a15b0b6b9cfb7e04b8d9a6f1fc6f6f1f2f9d5d9d2ad1c0f7ab3e1"
    assert ga.make_code(key, 2000000000) == "2000000000.082d4a8c5bc456ed63df75b1f234ea0e5674c311892ef65d16f6030a3c3a33aa"


def test_each_game_has_its_own_stable_key(monkeypatch):
    monkeypatch.setenv("GAME_ACCESS_SECRET", SECRET)
    assert ga.site_key("a") == ga.site_key("a") != ga.site_key("b")
    assert SECRET not in ga.site_key("a")


@pytest.mark.parametrize("secret", ["", "short"])
def test_weak_secret_is_refused(monkeypatch, secret):
    monkeypatch.setenv("GAME_ACCESS_SECRET", secret)
    with pytest.raises(ValidationError):
        ga.site_key("a")


def test_link_keeps_the_rest_of_the_url():
    assert ga.access_link("https://x.example/g/?lang=ja&access=old#top", "1.ab") == "https://x.example/g/?lang=ja&access=1.ab#top"


@pytest.mark.parametrize("url", ["x.example/g/", "javascript:alert(1)", "https://", "https://x.example/a b", "https://[bad/", "https://x.example/" + "a" * 400])
def test_bad_urls_are_refused(url):
    with pytest.raises(ValidationError):
        ga.clean_url(url)


async def test_play_gives_a_private_working_link(cog):
    added = await _add(cog, hours=48)
    key = re.search(r"GAME_ACCESS_KEY=(\w+)", added.text()).group(1)
    inter = await _play(cog)
    assert inter.deferred == {"ephemeral": True}
    msg = inter.sent[0]
    assert msg["ephemeral"] is True
    url = msg["view"].children[0].url
    code = parse_qs(urlsplit(url).query)["access"][0]
    expires = int(code.split(".")[0])
    assert url.startswith("https://x.example/megami/?access=")
    assert abs(expires - time.time() - 48 * 3600) < 5
    assert code == ga.make_code(key, expires)
    # Alone in its own message, so copying it on a phone copies only the code.
    assert inter.sent[1] == {"content": code, "ephemeral": True}
    assert key not in inter.text() and key not in url


async def test_game_is_offered_only_where_it_was_added(cog):
    await _add(cog)
    inter = await _play(cog, "megami", guild=OTHER)
    assert "view" not in inter.sent[0] and "no browser games" in inter.text()


async def test_role_limit_and_lifting_it(cog):
    await _add(cog, role=SimpleNamespace(id=ROLE))
    assert "view" not in (await _play(cog)).sent[0]
    assert "view" in (await _play(cog, roles=(ROLE,))).sent[0]
    # An update that doesn't mention the role keeps it; @everyone lifts it.
    await _manage(cog, "add", game="megami", hours=5)
    assert "view" not in (await _play(cog)).sent[0]
    await _manage(cog, "add", game="megami", role=SimpleNamespace(id=GUILD))
    assert "view" in (await _play(cog)).sent[0]
    [game] = await ga.server_games(cog.bot, GUILD)
    assert game == ga.Game("megami", "戦女神", "https://x.example/megami/", 5, None)


async def test_several_games_need_a_choice(cog):
    await _add(cog)
    await _add(cog, game="kanon", name="Kanon", url="https://x.example/kanon/")
    asked = await _play(cog)
    assert "view" not in asked.sent[0] and "Kanon" in asked.text()
    for wanted in ("kanon", "KANON "):
        url = (await _play(cog, wanted)).sent[0]["view"].children[0].url
        assert url.startswith("https://x.example/kanon/")
    assert "view" not in (await _play(cog, "nope")).sent[0]


async def test_autocomplete_hides_games_the_member_cannot_play(cog):
    await _add(cog, role=SimpleNamespace(id=ROLE))
    assert await cog_mod.play_autocomplete(_inter(cog), "") == []
    assert [c.value for c in await cog_mod.play_autocomplete(_inter(cog, roles=(ROLE,)), "戦")] == ["megami"]
    assert await cog_mod.manage_autocomplete(_inter(cog), "") == []


@pytest.mark.parametrize("action", ["add", "remove", "list", "key"])
async def test_only_operators_manage_games(cog, action):
    await _add(cog)
    inter = await _manage(cog, action, uid=1, game="megami", hours=1)
    assert "Only bot operators" in inter.text() and "GAME_ACCESS_KEY" not in inter.text()
    assert (await ga.get_game(cog.bot, "megami")).hours == ga.DEFAULT_HOURS


async def test_remove_keeps_other_servers(cog):
    await _add(cog)
    await _manage(cog, "add", guild=OTHER, game="megami")
    await _manage(cog, "remove", game="megami")
    assert await ga.server_games(cog.bot, GUILD) == []
    assert "not offered here" in (await _manage(cog, "list")).text()
    assert len(await ga.server_games(cog.bot, OTHER)) == 1
    await _manage(cog, "remove", guild=OTHER, game="megami")
    assert await ga.all_games(cog.bot) == []


async def test_missing_secret_saves_nothing(cog, monkeypatch):
    monkeypatch.delenv("GAME_ACCESS_SECRET")
    assert "isn't set up" in (await _add(cog)).text()
    assert await ga.all_games(cog.bot) == []


async def test_site_keys_are_not_in_the_database(cog):
    """The database file is posted to the backup channel."""
    await _add(cog)
    with open(cog.bot.path_to_db, "rb") as f:
        data = f.read()
    assert b"megami" in data
    assert ga.site_key("megami").encode() not in data and SECRET.encode() not in data
