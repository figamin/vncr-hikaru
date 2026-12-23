"""Access codes for browser games locked behind ``/play``.

A code is ``<expiry>.<signature>``: the expiry in unix seconds, and the hex
HMAC-SHA256 of ``hikaru-access:v1:<expiry>`` under the game's site key. The
game's server holds the same key, so it checks a code without contacting the
bot. ``docs/game-access.md`` is the contract the games implement.

Site keys are derived from ``GAME_ACCESS_SECRET`` and never stored: the
database is posted to the backup channel.
"""
from __future__ import annotations

import hmac
import os
import re
import time
from typing import NamedTuple, Optional
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from lib.utils import ValidationError

MIN_SECRET_LENGTH = 32
DEFAULT_HOURS = 168
MAX_HOURS = 8760
# Discord caps a link button's URL at 512; the code takes about 85.
MAX_URL_LENGTH = 400
_GAME_ID_RE = re.compile(r"[a-z0-9][a-z0-9-]{0,31}")

UPSERT_GAME = """
INSERT INTO access_games (game_id, name, url, hours) VALUES (?, ?, ?, ?)
ON CONFLICT(game_id) DO UPDATE SET name = excluded.name, url = excluded.url, hours = excluded.hours;
"""
UPSERT_SERVER = """
INSERT INTO access_game_servers (game_id, guild_id, role_id) VALUES (?, ?, ?)
ON CONFLICT(game_id, guild_id) DO UPDATE SET role_id = excluded.role_id;
"""
GET_GAME = "SELECT game_id, name, url, hours FROM access_games WHERE game_id = ?;"
GET_ALL_GAMES = "SELECT game_id, name, url, hours FROM access_games ORDER BY name;"
GET_SERVER_GAMES = """
SELECT g.game_id, g.name, g.url, g.hours, s.role_id
FROM access_games g JOIN access_game_servers s ON s.game_id = g.game_id
WHERE s.guild_id = ? ORDER BY g.name;
"""
DELETE_SERVER = "DELETE FROM access_game_servers WHERE game_id = ? AND guild_id = ?;"
DELETE_UNUSED_GAME = """
DELETE FROM access_games WHERE game_id = ?
AND NOT EXISTS (SELECT 1 FROM access_game_servers s WHERE s.game_id = access_games.game_id);
"""


class Game(NamedTuple):
    game_id: str
    name: str
    url: str
    hours: int
    role_id: Optional[int] = None  # None: everyone in the server


def site_key(game_id: str) -> str:
    """The key shared with one game's server. Knowing it does not reveal the
    secret or any other game's key."""
    secret = os.getenv("GAME_ACCESS_SECRET", "").strip()
    if len(secret) < MIN_SECRET_LENGTH:
        raise ValidationError(
            f"GAME_ACCESS_SECRET unset or shorter than {MIN_SECRET_LENGTH}",
            "Game access isn't set up on this bot yet. Its operator needs to set `GAME_ACCESS_SECRET`.",
        )
    return hmac.new(secret.encode(), f"hikaru-game:{game_id}".encode(), "sha256").hexdigest()


def make_code(key: str, expires: int) -> str:
    return f"{expires}.{hmac.new(key.encode(), f'hikaru-access:v1:{expires}'.encode(), 'sha256').hexdigest()}"


def issue(game: Game, now: Optional[float] = None) -> tuple[str, int]:
    """A new code for ``game`` and the unix time it expires."""
    expires = int(time.time() if now is None else now) + game.hours * 3600
    return make_code(site_key(game.game_id), expires), expires


def access_link(url: str, code: str) -> str:
    """``url`` with ``access=<code>`` added to its query."""
    parts = urlsplit(url)
    query = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if k != "access"]
    return urlunsplit(parts._replace(query=urlencode([*query, ("access", code)])))


def clean_game_id(raw: Optional[str]) -> str:
    game_id = (raw or "").strip().lower()
    if not _GAME_ID_RE.fullmatch(game_id):
        raise ValidationError(
            f"bad game id {raw!r}",
            "`game` must be a short id: up to 32 lowercase letters, digits and hyphens, such as `megami`.",
        )
    return game_id


def clean_url(raw: str) -> str:
    url = raw.strip()
    try:
        parts = urlsplit(url)
        valid = parts.scheme in ("https", "http") and bool(parts.hostname)
    except ValueError:
        valid = False
    if not valid or len(url) > MAX_URL_LENGTH or re.search(r"\s", url):
        raise ValidationError(
            f"bad game url {raw!r}",
            f"`url` must be the full address of the game's start page, such as "
            f"`https://example.com/megami/`, up to {MAX_URL_LENGTH} characters.",
        )
    return url


async def server_games(bot, guild_id: int) -> list[Game]:
    return [Game(*row) for row in await bot.GET(GET_SERVER_GAMES, (guild_id,))]


async def get_game(bot, game_id: str) -> Optional[Game]:
    row = await bot.GET_ONE(GET_GAME, (game_id,))
    return Game(*row) if row else None


async def all_games(bot) -> list[Game]:
    return [Game(*row) for row in await bot.GET(GET_ALL_GAMES)]


async def save_game(bot, game: Game, guild_id: int) -> None:
    """Create or update the game and offer it in one server."""
    await bot.RUN_TRANSACTION([
        (UPSERT_GAME, (game.game_id, game.name, game.url, game.hours)),
        (UPSERT_SERVER, (game.game_id, guild_id, game.role_id)),
    ])


async def remove_game(bot, game_id: str, guild_id: int) -> None:
    """Stop offering the game in one server; forget it once no server has it."""
    await bot.RUN_TRANSACTION([
        (DELETE_SERVER, (game_id, guild_id)),
        (DELETE_UNUSED_GAME, (game_id,)),
    ])
