import json
import logging
from typing import Optional

import discord
from redbot.core import Config, commands
from redbot.core.utils.chat_formatting import pagify

log = logging.getLogger("red.durk-cogs.customcmds")

MAX_NAME_LENGTH = 32
MAX_MESSAGE_LENGTH = 2000


class CustomCmds(commands.Cog):
    """Add simple commands that reply with a message or embed."""

    def __init__(self, bot):
        self.bot = bot
        self.config = Config.get_conf(self, identifier=7203948816523, force_registration=True)
        # name -> {"content": str} or {"embed": dict}
        self.config.register_guild(cmds={})

    async def red_delete_data_for_user(self, **kwargs):
        return

    async def _find_conflict(self, guild: discord.Guild, name: str) -> Optional[str]:
        """Describe whatever already uses this name, or return None if it is free."""
        for existing, command in self.bot.all_commands.items():
            if existing.lower() == name:
                return f"the bot command `{command.qualified_name}`"

        if name in await self.config.guild(guild).cmds():
            return "an existing custom command (remove it first to replace it)"

        # These cogs answer from their own listeners, so their names aren't in all_commands.
        # They expose no public lookup; a change in their internals must not break adding.
        try:
            if alias_cog := self.bot.get_cog("Alias"):
                aliases = await alias_cog.config.guild(guild).entries()
                aliases = aliases + await alias_cog.config.entries()
                if any(a["name"].lower() == name for a in aliases):
                    return "an alias from the Alias cog"
            if cc_cog := self.bot.get_cog("CustomCommands"):
                ccs = await cc_cog.config.guild(guild).commands()
                if any(key.lower() == name and value for key, value in ccs.items()):
                    return "a command from Red's CustomCommands cog"
        except Exception:
            log.exception("Could not check Alias/CustomCommands for conflicts")
        return None

    async def _check_name(self, ctx: commands.Context, name: str) -> Optional[str]:
        """Return the normalised name, or tell the user why it can't be used."""
        name = name.lower()
        if not name or len(name) > MAX_NAME_LENGTH or any(c.isspace() or c == "`" for c in name):
            await ctx.send(
                f"Names must be a single word of at most {MAX_NAME_LENGTH} characters, "
                "without backticks."
            )
            return None
        if conflict := await self._find_conflict(ctx.guild, name):
            await ctx.send(f"`{name}` conflicts with {conflict}.")
            return None
        return name

    @staticmethod
    def _parse_embed(text: str, colour: discord.Colour) -> discord.Embed:
        """Build an embed from JSON or `title | description`. Raises on bad input."""
        text = text.strip()
        if text.startswith("```") and text.endswith("```"):
            text = text[3:-3].strip().removeprefix("json").strip()

        if text.startswith("{"):
            data = json.loads(text)
            if data.get("embeds"):
                data = data["embeds"][0]
            elif "embed" in data:
                data = data["embed"]
            return discord.Embed.from_dict(data)

        title, sep, description = text.partition("|")
        if not sep:
            return discord.Embed(description=text, colour=colour)
        return discord.Embed(
            title=title.strip(), description=description.strip(), colour=colour
        )

    @commands.group(name="customcmd", aliases=["ccmd"])
    @commands.guild_only()
    @commands.mod_or_permissions(manage_messages=True)
    async def customcmd(self, ctx: commands.Context):
        """Manage this server's custom commands."""

    @customcmd.command(name="add")
    async def customcmd_add(self, ctx: commands.Context, name: str, *, message: str):
        """Add a command that replies with a message.

        Example: `[p]customcmd add rules Read the rules in #rules!`
        """
        name = await self._check_name(ctx, name)
        if name is None:
            return
        if len(message) > MAX_MESSAGE_LENGTH:
            await ctx.send(f"Messages can be at most {MAX_MESSAGE_LENGTH} characters.")
            return
        await self.config.guild(ctx.guild).cmds.set_raw(name, value={"content": message})
        await ctx.send(f"Added `{ctx.clean_prefix}{name}`.")

    @customcmd.command(name="embed")
    @commands.bot_has_permissions(embed_links=True)
    async def customcmd_embed(self, ctx: commands.Context, name: str, *, embed: str):
        """Add a command that replies with an embed.

        Use `title | description`, just a description, or embed JSON.

        Example: `[p]customcmd embed rules Server Rules | Be nice.`
        """
        name = await self._check_name(ctx, name)
        if name is None:
            return
        try:
            parsed = self._parse_embed(embed, await ctx.embed_colour())
            data = parsed.to_dict()
        except (ValueError, TypeError, AttributeError, KeyError, IndexError) as e:
            await ctx.send(f"That isn't valid embed JSON: {str(e)[:200]}")
            return
        # Discord validates the embed for us: only save it if the preview sends.
        try:
            await ctx.send(f"Preview of `{ctx.clean_prefix}{name}`:", embed=parsed)
        except discord.HTTPException as e:
            await ctx.send(f"Discord rejected that embed, so it wasn't saved: {e.text[:500]}")
            return
        await self.config.guild(ctx.guild).cmds.set_raw(name, value={"embed": data})
        await ctx.send(f"Added `{ctx.clean_prefix}{name}`.")

    @customcmd.command(name="remove", aliases=["delete", "del"])
    async def customcmd_remove(self, ctx: commands.Context, name: str):
        """Remove a custom command."""
        name = name.lower()
        async with self.config.guild(ctx.guild).cmds() as cmds:
            removed = cmds.pop(name, None)
        if removed is None:
            await ctx.send("There's no custom command with that name.")
        else:
            await ctx.send(f"Removed `{name}`.")

    @customcmd.command(name="list")
    async def customcmd_list(self, ctx: commands.Context):
        """List this server's custom commands."""
        cmds = await self.config.guild(ctx.guild).cmds()
        if not cmds:
            await ctx.send("This server has no custom commands.")
            return
        lines = "\n".join(
            f"`{ctx.clean_prefix}{name}` ({'embed' if 'embed' in cmds[name] else 'message'})"
            for name in sorted(cmds)
        )
        for page in pagify(lines):
            await ctx.send(page)

    @commands.Cog.listener()
    async def on_message_without_command(self, message: discord.Message):
        # Only fires when no real command matched, so real commands always win.
        if message.guild is None or message.author.bot:
            return
        ctx = await self.bot.get_context(message)
        if ctx.prefix is None or not ctx.invoked_with:
            return
        response = (await self.config.guild(message.guild).cmds()).get(ctx.invoked_with.lower())
        if response is None:
            return
        if await self.bot.cog_disabled_in_guild(self, message.guild):
            return
        if not await self.bot.ignored_channel_or_guild(message):
            return
        if not await self.bot.allowed_by_whitelist_blacklist(message.author):
            return

        embed = discord.Embed.from_dict(response["embed"]) if "embed" in response else None
        try:
            await message.channel.send(
                response.get("content"),
                embed=embed,
                allowed_mentions=discord.AllowedMentions.none(),
            )
        except discord.Forbidden:
            log.debug("Missing permissions to reply in channel %s", message.channel.id)
