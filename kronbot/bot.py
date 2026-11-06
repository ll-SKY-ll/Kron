"""
KronBot — a maubot plugin for scheduled (cron / one-time) messages.

Schedules always fire in the room they were created in. Recurring schedules
use standard 5-field cron expressions (via croniter); one-time schedules use
an ISO-8601 timestamp.
"""
from __future__ import annotations

import asyncio
import re
from datetime import datetime, timezone
from fnmatch import fnmatch
from typing import Optional, Tuple, Type
from urllib.parse import quote

from croniter import croniter

from maubot import MessageEvent, Plugin
from maubot.handlers import command, event
from mautrix.types import (
    EventType,
    Format,
    Membership,
    MessageType,
    RoomID,
    StateEvent,
    TextMessageEventContent,
)
from mautrix.util.config import BaseProxyConfig, ConfigUpdateHelper

# Management verbs reserved as subcommands. A bare `!kron <expr> <msg>` is only
# treated as a cron add when its first token is NOT one of these. Cron fields
# never collide with these words (they're digits, *, /, ,, -), so detection is
# unambiguous.
RESERVED = frozenset(
    {"cron", "once", "html", "list", "info", "rm", "pause", "resume",
     "label", "msgtype", "reschedule", "edit", "help"}
)

HTML_TAG_RE = re.compile(r"<[^>]+>")

# Matches a leading single- or double-quoted cron expression, capturing the
# expression and the remaining message. Falls back to five bare fields.
QUOTED_CRON_RE = re.compile(r"""^\s*(['"])(.*?)\1\s*(.*)$""", re.DOTALL)

CRON_USAGE = (
    "Need 5 cron fields: `min hour dom month dow`\n\n"
    "Example: `!kron */5 * * * * Hello world`\n"
    'Or quoted: `!kron "0 9 * * 1-5" Hello`'
)


class Config(BaseProxyConfig):
    def do_update(self, helper: ConfigUpdateHelper) -> None:
        helper.copy("default_msgtype")
        helper.copy("tick_interval")
        helper.copy("max_schedules_per_user")
        helper.copy("admin_users")
        helper.copy("allowed_users")


class KronBot(Plugin):

    # ── Lifecycle ─────────────────────────────────────────────────

    async def start(self) -> None:
        await super().start()
        self.config.load_and_update()
        await self._init_db()
        await self._reconcile_rooms()
        self._loop_task = asyncio.create_task(self._scheduler_loop())
        self.log.info("KronBot started, tick=%ds", self.config["tick_interval"])

    async def stop(self) -> None:
        task = getattr(self, "_loop_task", None)
        if task and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    @classmethod
    def get_config_class(cls) -> Type[BaseProxyConfig]:
        return Config

    # ── Database ──────────────────────────────────────────────────

    async def _init_db(self) -> None:
        await self.database.execute(
            """
            CREATE TABLE IF NOT EXISTS schedule (
                id              SERIAL PRIMARY KEY,
                room_id         TEXT    NOT NULL,
                creator         TEXT    NOT NULL,
                cron_expr       TEXT,
                run_at          TEXT,
                message         TEXT    NOT NULL,
                msgtype         TEXT    NOT NULL DEFAULT 'm.text',
                format          TEXT,
                formatted_body  TEXT,
                active          BOOLEAN NOT NULL DEFAULT true,
                last_run        TEXT,
                created_at      TEXT    NOT NULL,
                label           TEXT,
                run_count       INTEGER NOT NULL DEFAULT 0
            )
            """
        )

    # ── Scheduler loop ────────────────────────────────────────────

    async def _scheduler_loop(self) -> None:
        try:
            await asyncio.sleep(5)
            while True:
                try:
                    now = datetime.now(timezone.utc)
                    rows = await self.database.fetch(
                        "SELECT * FROM schedule WHERE active=true ORDER BY id"
                    )
                    for row in rows:
                        try:
                            if self._is_due(row, now):
                                await self._fire(row, now)
                        except Exception:
                            self.log.exception("Error firing schedule #%d", row["id"])
                except asyncio.CancelledError:
                    raise
                except Exception:
                    self.log.exception("Error in scheduler tick")
                await asyncio.sleep(self.config["tick_interval"])
        except asyncio.CancelledError:
            return

    def _is_due(self, row, now: datetime) -> bool:
        if row["run_at"] and not row["cron_expr"]:
            return now >= self._parse_dt(row["run_at"])
        if row["cron_expr"]:
            base = self._parse_dt(row["last_run"] or row["created_at"])
            try:
                nxt = croniter(row["cron_expr"], base).get_next(datetime)
            except (ValueError, KeyError):
                return False
            if nxt.tzinfo is None:
                nxt = nxt.replace(tzinfo=timezone.utc)
            return now >= nxt
        return False

    async def _fire(self, row, now: datetime) -> None:
        content = TextMessageEventContent(
            msgtype=MessageType(row["msgtype"]),
            body=row["message"],
        )
        if row["format"] and row["formatted_body"]:
            content.format = Format(row["format"])
            content.formatted_body = row["formatted_body"]
        try:
            await self.client.send_message_event(
                room_id=RoomID(row["room_id"]),
                event_type=EventType.ROOM_MESSAGE,
                content=content,
            )
        except Exception:
            self.log.exception("Failed to send schedule #%d", row["id"])
            return
        await self.database.execute(
            "UPDATE schedule SET last_run=$1, run_count=run_count+1 WHERE id=$2",
            now.isoformat(), row["id"],
        )
        if row["run_at"] and not row["cron_expr"]:
            await self.database.execute(
                "UPDATE schedule SET active=false WHERE id=$1", row["id"]
            )

    # ── Membership cleanup ────────────────────────────────────────

    @event.on(EventType.ROOM_MEMBER)
    async def _on_member(self, evt: StateEvent) -> None:
        """Drop a room's schedules when the bot is kicked or banned from it.

        Without this, schedules for a room the bot can no longer post to would
        linger forever and fail on every scheduler tick.
        """
        # Only care about membership changes targeting the bot itself.
        if evt.state_key != self.client.mxid:
            return
        if evt.content.membership not in (Membership.LEAVE, Membership.BAN):
            return
        count = await self._drop_room(evt.room_id)
        if count:
            self.log.info(
                "Bot removed from %s (%s) — dropped %d schedule(s)",
                evt.room_id, evt.content.membership, count,
            )

    async def _reconcile_rooms(self) -> None:
        """On startup, drop schedules for rooms the bot is no longer joined to.

        The live membership handler only catches removals while the bot is
        running. If the bot was kicked/banned while offline, those events are
        missed, so we reconcile once at startup against the actual joined-room
        list. If the membership lookup fails, we leave schedules untouched
        rather than risk deleting on a transient error.
        """
        rows = await self.database.fetch("SELECT DISTINCT room_id FROM schedule")
        if not rows:
            return
        try:
            joined = set(await self.client.get_joined_rooms())
        except Exception:
            self.log.exception("Could not fetch joined rooms; skipping reconcile")
            return
        for row in rows:
            room_id = row["room_id"]
            if room_id not in joined:
                count = await self._drop_room(room_id)
                if count:
                    self.log.info(
                        "Not in %s at startup — dropped %d schedule(s)",
                        room_id, count,
                    )

    async def _drop_room(self, room_id: str) -> int:
        """Delete all schedules for a room. Returns how many rows were removed."""
        deleted = await self.database.execute(
            "DELETE FROM schedule WHERE room_id=$1", room_id
        )
        # asyncpg returns a status string like "DELETE 3"; parse out the count.
        if isinstance(deleted, str) and deleted.startswith("DELETE"):
            try:
                return int(deleted.split()[1])
            except (IndexError, ValueError):
                pass
        return 0

    # ── Helpers ───────────────────────────────────────────────────

    @staticmethod
    def _parse_dt(value: str) -> datetime:
        dt = datetime.fromisoformat(value)
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)

    def _is_admin(self, sender: str) -> bool:
        admins = self.config.get("admin_users", [])
        return bool(admins) and sender in admins

    def _is_allowed(self, sender: str) -> bool:
        """True if `sender` may use the bot at all.

        Admins always pass. If `allowed_users` is empty, the bot is open to
        everyone (default). Otherwise the sender must match at least one glob
        pattern (fnmatch), e.g. "@*:codestorm.net" or "@alice:example.org".
        """
        if self._is_admin(sender):
            return True
        patterns = self.config.get("allowed_users", [])
        if not patterns:
            return True
        return any(fnmatch(sender, pat) for pat in patterns)

    async def _gate(self, evt: MessageEvent) -> bool:
        """Reply with a denial and return False if the sender isn't allowed."""
        if self._is_allowed(evt.sender):
            return True
        await evt.reply("You're not allowed to use this bot here.")
        return False

    async def _resolve(
        self, evt: MessageEvent, schedule_id: str
    ) -> Tuple[Optional[dict], Optional[str]]:
        """Parse an id, fetch the row, and enforce room/owner access.

        Returns (row, None) on success or (None, error_message) otherwise.
        """
        try:
            sid = int(schedule_id)
        except ValueError:
            return None, "ID must be a number."
        row = await self.database.fetchrow("SELECT * FROM schedule WHERE id=$1", sid)
        if not row:
            return None, f"#{sid} not found."
        if row["room_id"] != evt.room_id:
            return None, f"Schedule #{sid} belongs to another room."
        if row["creator"] != evt.sender and not self._is_admin(evt.sender):
            return None, "You can only manage your own schedules."
        return row, None

    def _parse_cron(self, raw: str):
        """Extract a 5-field cron expression and message from a raw string.

        Accepts either a quoted whole expression (`"0 9 * * 1-5" msg`) or five
        bare space-separated fields followed by the message
        (`*/5 * * * * msg`). Returns (expr, message, error).
        """
        raw = (raw or "").strip()
        if raw[:1] in ("'", '"'):
            m = QUOTED_CRON_RE.match(raw)
            if m:
                return m.group(2).strip(), m.group(3).strip(), None
        parts = raw.split(None, 5)
        if len(parts) < 5:
            return None, None, CRON_USAGE
        expr = " ".join(parts[:5])
        message = parts[5] if len(parts) > 5 else ""
        return expr, message, None

    async def _add_schedule(
        self,
        evt: MessageEvent,
        *,
        cron_expr: Optional[str] = None,
        run_at: Optional[str] = None,
        message: str,
        fmt: Optional[str] = None,
        formatted_body: Optional[str] = None,
    ):
        """Insert a schedule after enforcing the per-user limit.

        Returns the inserted row, or None if the limit was hit (a reply has
        already been sent in that case).
        """
        limit = self.config.get("max_schedules_per_user", 50)
        if limit > 0:
            cnt = await self.database.fetchrow(
                "SELECT COUNT(*) AS cnt FROM schedule WHERE creator=$1", evt.sender
            )
            if cnt["cnt"] >= limit:
                await evt.reply(f"Limit of {limit} schedules reached.")
                return None
        return await self.database.fetchrow(
            "INSERT INTO schedule"
            " (room_id, creator, cron_expr, run_at, message, msgtype,"
            "  format, formatted_body, created_at)"
            " VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING *",
            evt.room_id, evt.sender, cron_expr, run_at, message,
            self.config.get("default_msgtype", "m.text"),
            fmt, formatted_body,
            datetime.now(timezone.utc).isoformat(),
        )

    def _next_run(self, expr: str) -> datetime:
        return croniter(expr, datetime.now(timezone.utc)).get_next(datetime)

    def _room_link(self, room_id: str) -> str:
        """Build a clickable matrix.to markdown link for a room ID.

        Uses the bot's own server as the `?via=` routing hint. This is always
        a valid route: the bot must be resident in the room for a schedule to
        exist and fire there, so its server is guaranteed to know the room.
        """
        target = quote(room_id, safe="")
        via = ""
        try:
            _, server = self.client.parse_user_id(self.client.mxid)
            if server:
                via = f"?via={quote(server, safe='')}"
        except (ValueError, AttributeError):
            pass
        return f"[{room_id}](https://matrix.to/#/{target}{via})"

    def _fmt(self, row, *, include_room: bool = False) -> str:
        state = "✓" if row["active"] else "✗"
        kind = (
            f"cron `{row['cron_expr']}`"
            if row["cron_expr"]
            else f"once @ `{row['run_at']}`"
        )
        lbl = f' "{row["label"]}"' if row["label"] else ""
        msg = row["message"]
        if len(msg) > 60:
            msg = msg[:57] + "..."
        runs = f" (runs: {row['run_count']})" if row["last_run"] else ""
        room_line = f"\n  ↳ {self._room_link(row['room_id'])}" if include_room else ""
        return (
            f"[{state}] **#{row['id']}**{lbl}\n"
            f"  {kind} | `{row['msgtype']}`{runs}{room_line}\n"
            f"  `{msg}`"
        )

    async def _create_cron(self, evt: MessageEvent, expr: str, message: str,
                           *, html: bool = False) -> None:
        """Shared add path for both bare-cron and `cron`/`html` subcommands."""
        if not croniter.is_valid(expr):
            await evt.reply(f"Invalid cron: `{expr}`")
            return
        if not message.strip():
            await evt.reply("Need a message to send.")
            return
        if html:
            row = await self._add_schedule(
                evt, cron_expr=expr,
                message=HTML_TAG_RE.sub("", message),
                fmt="org.matrix.custom.html", formatted_body=message,
            )
        else:
            row = await self._add_schedule(evt, cron_expr=expr, message=message)
        if row is None:
            return
        kind = "HTML schedule" if html else "Schedule"
        await evt.reply(
            f"{kind} **#{row['id']}** created ✓\n"
            f"Cron: `{expr}` (this room)\n"
            f"Next: `{self._next_run(expr):%Y-%m-%d %H:%M} UTC`\n"
            f"Message: `{message[:80]}`"
        )

    # ── Command tree ──────────────────────────────────────────────

    @command.new(name="kron", help="KronBot scheduler", arg_fallthrough=False)
    @command.argument("rest", pass_raw=True, required=False)
    async def kron_handler(self, evt: MessageEvent, rest: str) -> None:
        """Bare entry point: `!kron <cron> <message>`.

        Subcommands (list, rm, …) are matched by maubot before this body runs.
        If the line doesn't start with a reserved verb, treat it as a cron add.
        """
        rest = (rest or "").strip()
        if not rest:
            await evt.reply(self._help_text())
            return
        if not await self._gate(evt):
            return
        first = rest.split(None, 1)[0]
        if first in RESERVED:
            # Defense-in-depth: a reserved verb normally dispatches to its
            # subcommand before reaching here. If it slips through, show help
            # instead of misparsing it as a cron expression.
            await evt.reply(self._help_text())
            return
        cron_expr, msg, err = self._parse_cron(rest)
        if err:
            await evt.reply(err)
            return
        await self._create_cron(evt, cron_expr, msg)

    @kron_handler.subcommand("cron", help="Add recurring schedule (this room)")
    @command.argument("rest", pass_raw=True)
    async def cmd_cron(self, evt: MessageEvent, rest: str) -> None:
        if not await self._gate(evt):
            return
        cron_expr, msg, err = self._parse_cron(rest)
        if err:
            await evt.reply(err)
            return
        await self._create_cron(evt, cron_expr, msg)

    @kron_handler.subcommand("html", help="Recurring HTML schedule (this room)")
    @command.argument("rest", pass_raw=True)
    async def cmd_html(self, evt: MessageEvent, rest: str) -> None:
        if not await self._gate(evt):
            return
        cron_expr, msg, err = self._parse_cron(rest)
        if err:
            await evt.reply(err)
            return
        await self._create_cron(evt, cron_expr, msg, html=True)

    @kron_handler.subcommand("once", help="One-time message (this room)")
    @command.argument("when")
    @command.argument("message", pass_raw=True)
    async def cmd_once(self, evt: MessageEvent, when: str, message: str) -> None:
        if not await self._gate(evt):
            return
        try:
            run_at = datetime.fromisoformat(when).replace(tzinfo=timezone.utc)
        except ValueError:
            await evt.reply(f"Can't parse `{when}`. Use ISO: `2026-03-06T09:00`")
            return
        if run_at <= datetime.now(timezone.utc):
            await evt.reply("That's in the past.")
            return
        if not message.strip():
            await evt.reply("Need a message to send.")
            return
        row = await self._add_schedule(evt, run_at=run_at.isoformat(), message=message)
        if row is None:
            return
        await evt.reply(
            f"Schedule **#{row['id']}** created ✓\n"
            f"Fires: `{run_at:%Y-%m-%d %H:%M} UTC` (this room)\n"
            f"Message: `{message[:80]}`"
        )

    @kron_handler.subcommand("list", help="List schedules in this room")
    @command.argument("scope", required=False)
    async def cmd_list(self, evt: MessageEvent, scope: str) -> None:
        if not await self._gate(evt):
            return
        wants_all = scope == "all"
        cross_room = wants_all and self._is_admin(evt.sender)
        notice = None
        if wants_all and not cross_room:
            notice = (
                "⚠ `list all` is admin-only — you're not an admin. "
                "Showing this room's schedules instead.\n"
            )
        if cross_room:
            rows = await self.database.fetch("SELECT * FROM schedule ORDER BY id")
            header = "**All schedules (cross-room):**"
        else:
            rows = await self.database.fetch(
                "SELECT * FROM schedule WHERE room_id=$1 ORDER BY id", evt.room_id
            )
            header = "**Schedules in this room:**"
        if not rows:
            await evt.reply((notice or "") + "No schedules found.")
            return
        lines = ([notice] if notice else []) + [header, ""]
        for r in rows:
            lines.append(self._fmt(r, include_room=cross_room))
            lines.append("")
        await evt.reply("\n".join(lines))

    @kron_handler.subcommand("info", help="Show schedule details")
    @command.argument("schedule_id")
    async def cmd_info(self, evt: MessageEvent, schedule_id: str) -> None:
        if not await self._gate(evt):
            return
        row, err = await self._resolve(evt, schedule_id)
        if err:
            await evt.reply(err)
            return
        lines = [
            f"**Schedule #{row['id']}**",
            f"**Label:** {row['label'] or '(none)'}",
            f"**Creator:** `{row['creator']}`",
            f"**Active:** {'yes' if row['active'] else 'no'}",
            f"**Type:** `{row['msgtype']}`",
            f"**Created:** `{row['created_at']}`",
        ]
        if row["cron_expr"]:
            lines.append(f"**Cron:** `{row['cron_expr']}`")
            try:
                base = self._parse_dt(row["last_run"] or row["created_at"])
                nxt = croniter(row["cron_expr"], base).get_next(datetime)
                lines.append(f"**Next:** `{nxt:%Y-%m-%d %H:%M} UTC`")
            except (ValueError, KeyError):
                lines.append("**Next:** (invalid cron)")
        elif row["run_at"]:
            lines.append(f"**Run at:** `{row['run_at']}`")
        if row["last_run"]:
            lines.append(f"**Last run:** `{row['last_run']}`")
        lines.append(f"**Run count:** {row['run_count']}")
        lines.append(f"**Message:**\n```\n{row['message']}\n```")
        await evt.reply("\n".join(lines))

    @kron_handler.subcommand("rm", help="Delete a schedule")
    @command.argument("schedule_id")
    async def cmd_rm(self, evt: MessageEvent, schedule_id: str) -> None:
        if not await self._gate(evt):
            return
        row, err = await self._resolve(evt, schedule_id)
        if err:
            await evt.reply(err)
            return
        await self.database.execute("DELETE FROM schedule WHERE id=$1", row["id"])
        await evt.reply(f"Deleted **#{row['id']}** ✓")

    @kron_handler.subcommand("pause", help="Pause a schedule")
    @command.argument("schedule_id")
    async def cmd_pause(self, evt: MessageEvent, schedule_id: str) -> None:
        if not await self._gate(evt):
            return
        row, err = await self._resolve(evt, schedule_id)
        if err:
            await evt.reply(err)
            return
        if not row["active"]:
            await evt.reply(f"#{row['id']} already paused.")
            return
        await self.database.execute(
            "UPDATE schedule SET active=false WHERE id=$1", row["id"]
        )
        await evt.reply(f"Paused **#{row['id']}** ⏸")

    @kron_handler.subcommand("resume", help="Resume a schedule")
    @command.argument("schedule_id")
    async def cmd_resume(self, evt: MessageEvent, schedule_id: str) -> None:
        if not await self._gate(evt):
            return
        row, err = await self._resolve(evt, schedule_id)
        if err:
            await evt.reply(err)
            return
        if row["active"]:
            await evt.reply(f"#{row['id']} already active.")
            return
        await self.database.execute(
            "UPDATE schedule SET active=true WHERE id=$1", row["id"]
        )
        await evt.reply(f"Resumed **#{row['id']}** ▶")

    @kron_handler.subcommand("label", help="Label a schedule")
    @command.argument("schedule_id")
    @command.argument("label", pass_raw=True)
    async def cmd_label(self, evt: MessageEvent, schedule_id: str, label: str) -> None:
        if not await self._gate(evt):
            return
        row, err = await self._resolve(evt, schedule_id)
        if err:
            await evt.reply(err)
            return
        await self.database.execute(
            "UPDATE schedule SET label=$1 WHERE id=$2", label.strip(), row["id"]
        )
        await evt.reply(f'Labeled **#{row["id"]}** as "{label.strip()}" ✓')

    @kron_handler.subcommand("msgtype", help="Change msgtype")
    @command.argument("schedule_id")
    @command.argument("msgtype")
    async def cmd_msgtype(self, evt: MessageEvent, schedule_id: str, msgtype: str) -> None:
        if not await self._gate(evt):
            return
        if msgtype not in ("m.text", "m.notice"):
            await evt.reply("Must be `m.text` or `m.notice`.")
            return
        row, err = await self._resolve(evt, schedule_id)
        if err:
            await evt.reply(err)
            return
        await self.database.execute(
            "UPDATE schedule SET msgtype=$1 WHERE id=$2", msgtype, row["id"]
        )
        await evt.reply(f"**#{row['id']}** msgtype → `{msgtype}` ✓")

    @kron_handler.subcommand("reschedule", help="Change a schedule's timing")
    @command.argument("schedule_id")
    @command.argument("when", pass_raw=True)
    async def cmd_reschedule(self, evt: MessageEvent, schedule_id: str, when: str) -> None:
        if not await self._gate(evt):
            return
        row, err = await self._resolve(evt, schedule_id)
        if err:
            await evt.reply(err)
            return
        when = (when or "").strip()
        now = datetime.now(timezone.utc)

        if row["cron_expr"]:
            expr, extra, err = self._parse_cron(when)
            if err:
                await evt.reply(err)
                return
            if extra:
                await evt.reply(
                    "Cron schedules take only a cron expression here. "
                    "Use `!kron edit` to change the message."
                )
                return
            if not croniter.is_valid(expr):
                await evt.reply(f"Invalid cron: `{expr}`")
                return
            # last_run is reset to now so the new expression doesn't fire
            # immediately for a slot that already passed.
            await self.database.execute(
                "UPDATE schedule SET cron_expr=$1, last_run=$2 WHERE id=$3",
                expr, now.isoformat(), row["id"],
            )
            await evt.reply(
                f"Rescheduled **#{row['id']}** ✓\n"
                f"Cron: `{expr}`\n"
                f"Next: `{self._next_run(expr):%Y-%m-%d %H:%M} UTC`"
            )
            return

        try:
            run_at = datetime.fromisoformat(when).replace(tzinfo=timezone.utc)
        except ValueError:
            await evt.reply(
                f"Can't parse `{when}`. One-time schedules take an ISO "
                "datetime: `2026-03-06T09:00`"
            )
            return
        if run_at <= now:
            await evt.reply("That's in the past.")
            return
        # A fired one-time schedule is inactive; rescheduling re-arms it.
        await self.database.execute(
            "UPDATE schedule SET run_at=$1, active=true WHERE id=$2",
            run_at.isoformat(), row["id"],
        )
        rearmed = "" if row["active"] else " (re-activated)"
        await evt.reply(
            f"Rescheduled **#{row['id']}** ✓{rearmed}\n"
            f"Fires: `{run_at:%Y-%m-%d %H:%M} UTC`"
        )

    @kron_handler.subcommand("edit", help="Change a schedule's message")
    @command.argument("schedule_id")
    @command.argument("message", pass_raw=True)
    async def cmd_edit(self, evt: MessageEvent, schedule_id: str, message: str) -> None:
        if not await self._gate(evt):
            return
        row, err = await self._resolve(evt, schedule_id)
        if err:
            await evt.reply(err)
            return
        message = (message or "").strip()
        if not message:
            await evt.reply("Need a message to send.")
            return
        if row["format"] and row["formatted_body"]:
            await self.database.execute(
                "UPDATE schedule SET message=$1, formatted_body=$2 WHERE id=$3",
                HTML_TAG_RE.sub("", message), message, row["id"],
            )
        else:
            await self.database.execute(
                "UPDATE schedule SET message=$1 WHERE id=$2", message, row["id"]
            )
        await evt.reply(f"Edited **#{row['id']}** ✓\nMessage: `{message[:80]}`")

    @kron_handler.subcommand("help", help="Show usage")
    async def cmd_help(self, evt: MessageEvent) -> None:
        await evt.reply(self._help_text())

    @staticmethod
    def _help_text() -> str:
        return (
            "**KronBot** — scheduled messages\n\n"
            "All schedules fire in the room where created.\n\n"
            "**Add recurring (shortcut):**\n"
            "`!kron <min> <hr> <dom> <mon> <dow> <message>`\n"
            "e.g. `!kron */5 * * * * hello :)`\n\n"
            "**Add recurring (explicit / quoted):**\n"
            "`!kron cron <min> <hr> <dom> <mon> <dow> <message>`\n"
            '`!kron cron "0 9 * * 1-5" <message>`\n\n'
            "**Add one-time:**\n"
            "`!kron once <ISO_datetime> <message>`\n\n"
            "**Add HTML recurring:**\n"
            '`!kron html "<cron>" <html_body>`\n\n'
            "**Manage:**\n"
            "`!kron list` — this room's schedules\n"
            "`!kron list all` — all (admin)\n"
            "`!kron info <id>` / `!kron rm <id>`\n"
            "`!kron pause <id>` / `!kron resume <id>`\n"
            "`!kron label <id> <text>`\n"
            "`!kron reschedule <id> <cron|ISO_datetime>`\n"
            "`!kron edit <id> <message>`\n"
            "`!kron msgtype <id> m.text|m.notice`\n\n"
            "**Cron:** `min hour dom month dow`\n"
            "`*/5 * * * *` = every 5 min, `0 9 * * 1-5` = weekdays 9am UTC"
        )
