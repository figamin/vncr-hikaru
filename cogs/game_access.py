"""``/play`` gives a member a timed link to a locked browser game;
``/manage_games`` is where bot operators add the games.

See lib/game_access.py for the codes and docs/game-access.md for the game side.
"""
from __future__ import annotations

import logging
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from lib import game_access as ga
from lib import style
from lib.bot import VNClubBot
from lib.utils import (
    AUTHORIZED_USER_IDS,
    ValidationError,
    create_base_embed,
    handle_command_error,
    inert_text,
)

_log = logging.getLogger(__name__)

_ACTION_CHOICES = [
    app_commands.Choice(name="Add or update", value="add"),
    app_commands.Choice(name="Remove from this server", value="remove"),
    app_commands.Choice(name="List", value="list"),
    app_commands.Choice(name="Show site key", value="key"),
]


def may_play(user, game: ga.Game) -> bool:
    return game.role_id is None or any(r.id == game.role_id for r in getattr(user, "roles", []))


def duration_text(hours: int) -> str:
    return style.plural(hours // 24, "day") if hours % 24 == 0 else style.plural(hours, "hour")


def _choices(games: list[ga.Game], current: str) -> list[app_commands.Choice[str]]:
    needle = (current or "").strip().lower()
    return [
        app_commands.Choice(name=g.name[:100], value=g.game_id)
        for g in games
        if needle in g.name.lower() or needle in g.game_id
    ][:25]


async def play_autocomplete(interaction: discord.Interaction, current: str):
    if interaction.guild_id is None:
        return []
    games = await ga.server_games(interaction.client, interaction.guild_id)
    return _choices([g for g in games if may_play(interaction.user, g)], current)


async def manage_autocomplete(interaction: discord.Interaction, current: str):
    if interaction.user.id not in AUTHORIZED_USER_IDS:
        return []
    return _choices(await ga.all_games(interaction.client), current)


class GameAccess(commands.Cog):
    def __init__(self, bot: VNClubBot):
        self.bot = bot

    @app_commands.command(name="play", description="Get a private link to play one of this server's browser games.")
    @app_commands.describe(game="The game to play (optional if there is only one).")
    @app_commands.autocomplete(game=play_autocomplete)
    @app_commands.guild_only()
    async def play(self, interaction: discord.Interaction, game: Optional[str] = None):
        # Always private, whatever the channel's reply visibility: the link is the key.
        await interaction.response.defer(ephemeral=True)
        try:
            chosen = self._pick(await ga.server_games(self.bot, interaction.guild_id), game)
            if not may_play(interaction.user, chosen):
                raise ValidationError(
                    f"missing role {chosen.role_id} for game {chosen.game_id}",
                    f"You need the <@&{chosen.role_id}> role to play **{inert_text(chosen.name)}**.",
                )
            code, expires = ga.issue(chosen)
            _log.info(
                "game access: user=%s guild=%s game=%s expires=%s",
                interaction.user.id, interaction.guild_id, chosen.game_id, expires,
            )
            embed = create_base_embed(
                title=style.title("🎮", chosen.name),
                description=(
                    f"Your access lasts until <t:{expires}:f> (<t:{expires}:R>). "
                    "Run `/play` again whenever you need a new link.\n\n"
                    "Keep the link to yourself: anyone who has it can play until then."
                ),
            )
            embed.add_field(
                name="Playing in a different browser?",
                value=f"Open {chosen.url} there and paste the code from the next message.",
                inline=False,
            )
            view = discord.ui.View()
            view.add_item(discord.ui.Button(label="Play", url=ga.access_link(chosen.url, code)))
            await interaction.followup.send(embed=embed, view=view, ephemeral=True)
            # Discord's mobile apps copy a whole message at once, formatting
            # marks included, so the code is alone in its own plain message.
            await interaction.followup.send(code, ephemeral=True)
        except Exception as e:  # noqa: BLE001
            await handle_command_error(interaction, e)

    @staticmethod
    def _pick(games: list[ga.Game], wanted: Optional[str]) -> ga.Game:
        if not games:
            raise ValidationError("no games in guild", "This server has no browser games.")
        if wanted is None:
            if len(games) == 1:
                return games[0]
            names = ", ".join(f"**{inert_text(g.name)}**" for g in games[:25])
            raise ValidationError("game not chosen", f"Pick a `game`: {names}.")
        needle = wanted.strip().lower()
        for g in games:
            if needle in (g.game_id, g.name.lower()):
                return g
        raise ValidationError(f"unknown game {wanted!r}", "That game isn't available in this server.")

    @app_commands.command(name="manage_games", description="[ADMIN] Add or remove browser games offered through /play.")
    @app_commands.choices(action=_ACTION_CHOICES)
    @app_commands.describe(
        action="What to do. Add, update and remove apply to this server.",
        game="Short id for the game, such as megami. It can't be changed later.",
        name="Name shown to players.",
        url="Address of the start page, with its trailing slash.",
        hours=f"How long a link works, in hours (default {ga.DEFAULT_HOURS}).",
        role="Only this role may play in this server. Pick @everyone to lift the limit.",
    )
    @app_commands.autocomplete(game=manage_autocomplete)
    @app_commands.default_permissions(administrator=True)
    @app_commands.guild_only()
    async def manage_games(
        self,
        interaction: discord.Interaction,
        action: app_commands.Choice[str],
        game: Optional[str] = None,
        name: Optional[app_commands.Range[str, 1, 80]] = None,
        url: Optional[str] = None,
        hours: Optional[app_commands.Range[int, 1, ga.MAX_HOURS]] = None,
        role: Optional[discord.Role] = None,
    ):
        await interaction.response.defer(ephemeral=True)
        try:
            # default_permissions only hides the command; this is the gate.
            if interaction.user.id not in AUTHORIZED_USER_IDS:
                raise ValidationError(
                    f"User {interaction.user.id} not in AUTHORIZED_USERS",
                    "Only bot operators can manage games.",
                )
            if action.value == "list":
                await self._list(interaction)
                return
            game_id = ga.clean_game_id(game)
            if action.value == "add":
                await self._add(interaction, game_id, name, url, hours, role)
            elif action.value == "remove":
                await self._remove(interaction, game_id)
            else:
                await self._show_key(interaction, await self._require(game_id), "Site key")
        except Exception as e:  # noqa: BLE001
            await handle_command_error(interaction, e)

    async def _require(self, game_id: str) -> ga.Game:
        found = await ga.get_game(self.bot, game_id)
        if found is None:
            raise ValidationError(f"unknown game {game_id}", f"There is no game `{game_id}`. Add it first.")
        return found

    async def _add(self, interaction, game_id, name, url, hours, role) -> None:
        old = await ga.get_game(self.bot, game_id)
        if old is None and not (name and url):
            raise ValidationError(f"new game {game_id} needs name and url", "A new game needs a `name` and a `url`.")
        here = {g.game_id: g for g in await ga.server_games(self.bot, interaction.guild_id)}.get(game_id)
        if role is None:
            role_id = here.role_id if here else None
        else:
            role_id = None if role.id == interaction.guild_id else role.id  # @everyone has the server's id
        saved = ga.Game(
            game_id,
            name or old.name,
            ga.clean_url(url) if url else old.url,
            hours or (old.hours if old else ga.DEFAULT_HOURS),
            role_id,
        )
        ga.site_key(game_id)  # refuse before saving if the secret is missing
        await ga.save_game(self.bot, saved, interaction.guild_id)
        _log.info(
            "manage_games save: game=%s guild=%s role=%s hours=%s by user=%s",
            game_id, interaction.guild_id, role_id, saved.hours, interaction.user.id,
        )
        await self._show_key(interaction, saved, "Game updated" if old else "Game added", True)

    async def _show_key(self, interaction, game: ga.Game, heading: str, with_role: bool = False) -> None:
        lines = [game.url, f"Links last {duration_text(game.hours)}."]
        if with_role:
            lines.append(f"Players here: {f'<@&{game.role_id}>' if game.role_id else 'everyone'}.")
        embed = create_base_embed(title=style.title("🎮", heading, game.name), description="\n".join(lines))
        embed.add_field(
            name="Setting for the game's server",
            value=(
                f"```\nGAME_ACCESS_KEY={ga.site_key(game.game_id)}\n```"
                "Keep it secret: anyone who has it can make their own links."
            ),
            inline=False,
        )
        await interaction.followup.send(embed=embed, ephemeral=True)

    async def _remove(self, interaction, game_id: str) -> None:
        here = {g.game_id: g for g in await ga.server_games(self.bot, interaction.guild_id)}.get(game_id)
        if here is None:
            raise ValidationError(f"game {game_id} not in guild", f"`{game_id}` isn't offered in this server.")
        await ga.remove_game(self.bot, game_id, interaction.guild_id)
        _log.info("manage_games remove: game=%s guild=%s by user=%s", game_id, interaction.guild_id, interaction.user.id)
        await interaction.followup.send(
            style.ok(f"**{inert_text(here.name)}** is no longer offered here. Links already given out work until they expire."),
            ephemeral=True,
        )

    async def _list(self, interaction) -> None:
        here = {g.game_id: g for g in await ga.server_games(self.bot, interaction.guild_id)}
        games = await ga.all_games(self.bot)
        if not games:
            await interaction.followup.send(style.info("No games yet."), ephemeral=True)
            return
        lines = []
        for g in games:
            local = here.get(g.game_id)
            who = "not offered here" if local is None else f"<@&{local.role_id}>" if local.role_id else "everyone here"
            lines.append(style.SEP.join([f"**{inert_text(g.name)}** (`{g.game_id}`)", duration_text(g.hours), who]) + f"\n{g.url}")
        await interaction.followup.send(
            embed=create_base_embed(title=style.title("🎮", "Games"), description="\n".join(lines)), ephemeral=True,
        )


async def setup(bot: VNClubBot):
    await bot.add_cog(GameAccess(bot))
