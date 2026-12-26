#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Discord Multi-Sender — настольная программа для рассылки сообщений
с нескольких аккаунтов в канал по ссылке, по всем каналам серверов и в ЛС.
"""

from __future__ import annotations

import asyncio
import json
import queue
import re
import sys
import threading
import time
import traceback
import zlib
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

try:
    import aiohttp
    import customtkinter as ctk
    import tkinter as tk
except ImportError as exc:
    raise SystemExit(
        f"Не установлены зависимости ({exc}). "
        "Выполните: pip install aiohttp customtkinter"
    )

API_BASE = "https://discord.com/api/v10"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

# Палитра
BG = "#070b13"
CARD = "#0e1524"
BORDER = "#1c2b45"
INPUT_BG = "#0a111d"
TEXT = "#f1f5fb"
MUTED = "#8fa3c0"
PLACEHOLDER = "#5f718e"
STEP_BG = "#142136"
STEP_HOVER = "#1c2f4c"
BLUE = "#2563eb"
BLUE_HOVER = "#3b82f6"
RED = "#b91c1c"
RED_HOVER = "#dc2626"
LOG_BG = "#080d17"
ACCENT = "#7dd3fc"
ACCENT_BG = "#16233d"
OK_COLOR = "#4ade80"
ERR_COLOR = "#f87171"
WARN_COLOR = "#fbbf24"
INFO_COLOR = "#93c5fd"

MODE_LINK = "Канал по ссылке"
MODE_AUTO = "Все каналы + ЛС"


def parse_channel_id(text: str) -> Optional[str]:
    text = text.strip()
    if text.isdigit():
        return text
    match = re.search(r"discord(?:app)?\.com/channels/(\d+)/(\d+)", text)
    if match:
        return match.group(2)
    match = re.search(r"/channels/(\d+)/(\d+)", text)
    if match:
        return match.group(2)
    return None


def token_headers(token: str) -> Dict[str, str]:
    return {"Authorization": token, "User-Agent": USER_AGENT}


API_ERROR_TRANSLATIONS = {
    "Missing Access": "Нет доступа",
    "Missing Permissions": "Недостаточно прав",
    "Unauthorized": "Неавторизован",
    "Invalid Form Body": "Неверные данные запроса",
    "Unknown Channel": "Неизвестный канал",
    "Unknown Guild": "Неизвестный сервер",
    "Unknown User": "Неизвестный пользователь",
}


def format_api_error(status: int, body: str) -> str:
    """Красиво форматирует ошибку Discord API (без \\uXXXX-escape)."""
    detail = ""
    code: Any = None
    try:
        data = json.loads(body)
    except (json.JSONDecodeError, ValueError):
        data = None
    if isinstance(data, dict):
        message = data.get("message")
        if isinstance(message, str):
            detail = " ".join(message.split())
        code = data.get("code")
    if not detail:
        detail = " ".join(str(body).split())
    detail = API_ERROR_TRANSLATIONS.get(detail, detail)[:160]
    suffix = f" (код {code})" if code is not None else ""
    return f"HTTP {status}: {detail}{suffix}"


# ---------- Шлюз Discord: сбор участников серверов ----------
# REST-метод /guilds/{id}/members закрыт для пользовательских токенов (403),
# поэтому участников берём через шлюз: подписываемся на диапазоны списка
# участников канала (BULK_GUILD_SUBSCRIBE, op 37) и читаем SYNC-события
# GUILD_MEMBER_LIST_UPDATE. Для ботов остаётся обычный REST-метод.
GATEWAY_URL = "wss://gateway.discord.gg/?v=9&encoding=json"
GATEWAY_CAPABILITIES = 22525  # набор возможностей клиента (как в discord.py-self)
GATEWAY_MAX_MEMBERS = 3000
VIEW_CHANNEL = 1 << 10
GATEWAY_CLOSE_ERRORS = {
    4000: "неизвестная ошибка",
    4001: "неизвестный opcode",
    4002: "некорректный payload",
    4003: "не отправлен identify",
    4004: "неверный токен",
    4005: "авторизация уже выполнена",
    4007: "некорректная последовательность",
    4008: "слишком частые подключения",
    4009: "таймаут сессии",
    4010: "неверный шард",
    4011: "требуется шардирование",
    4012: "неверная версия API",
    4013: "некорректные intents",
    4014: "запрещённые intents",
}


class _GatewayStopped(Exception):
    pass


class _GatewayReconnect(Exception):
    pass


class _GatewayInvalidSession(Exception):
    pass


class _GatewayError(Exception):
    pass


class _GuildScrapeError(Exception):
    pass


class _GatewayClosed(Exception):
    def __init__(self, code: Optional[int]) -> None:
        super().__init__(str(code))
        self.code = code


def _gateway_close_reason(code: Optional[int]) -> str:
    if code is None or code < 0:
        return "соединение со шлюзом закрыто"
    label = GATEWAY_CLOSE_ERRORS.get(code)
    suffix = f" — {label}" if label else ""
    return f"шлюз закрыл соединение (код {code}{suffix})"


def _gateway_identify_payload(token: str) -> Dict[str, Any]:
    return {
        "op": 2,
        "d": {
            "token": token,
            "capabilities": GATEWAY_CAPABILITIES,
            "properties": {
                "os": "Windows",
                "browser": "Chrome",
                "device": "",
                "system_locale": "en-US",
                "browser_user_agent": USER_AGENT,
                "browser_version": "126.0.0.0",
                "os_version": "10",
                "release_channel": "stable",
                "client_build_number": 300000,
                "native_build_number": 55000,
            },
            "presence": {
                "status": "online",
                "since": 0,
                "activities": [],
                "afk": False,
            },
            "compress": False,
            "client_state": {"guild_versions": {}},
        },
    }


class _GatewayMemberFetcher:
    def __init__(
        self,
        ws: aiohttp.ClientWebSocketResponse,
        token: str,
        stop_event: threading.Event,
        *,
        channels_by_guild: Dict[str, List[Dict[str, Any]]],
        on_status: Optional[Callable[[str], None]],
        max_members: int,
    ) -> None:
        self.ws = ws
        self.token = token
        self.stop_event = stop_event
        self.channels_by_guild = channels_by_guild
        self.on_status = on_status
        self.max_members = max(1, int(max_members))
        self.max_ranges = max(1, (self.max_members + 99) // 100)

        self.guild_meta: Dict[str, Dict[str, Any]] = {}
        self.seq: Optional[int] = None
        self.heartbeat_interval = 41.25
        self._next_heartbeat = float("inf")
        self._zlib = zlib.decompressobj()

        self.handshake_timeout = 10.0
        self.ready_timeout = 20.0
        self.meta_timeout = 3.0
        self.first_timeout = 10.0
        self.extra_timeout = 6.0

    # ----- низкоуровневый обмен -----
    async def _send(self, payload: Dict[str, Any]) -> None:
        await self.ws.send_str(
            json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        )

    def _update_meta(self, raw: Any) -> None:
        if not isinstance(raw, dict):
            return
        props = raw.get("properties")
        if isinstance(props, dict):
            merged = {k: v for k, v in raw.items() if k != "properties"}
            merged.update(props)
        else:
            merged = raw
        if merged.get("unavailable") is True:
            return
        gid = str(merged.get("id") or raw.get("id") or "")
        if not gid:
            return
        meta = self.guild_meta.setdefault(gid, {})
        for key in ("member_count", "channels", "roles", "name"):
            value = merged.get(key)
            if value is not None:
                meta[key] = value

    def _observe_dispatch(self, data: Dict[str, Any]) -> None:
        event = data.get("t")
        payload = data.get("d")
        if event == "READY" and isinstance(payload, dict):
            guilds = payload.get("guilds")
            if isinstance(guilds, list):
                for guild in guilds:
                    self._update_meta(guild)
        elif event == "GUILD_CREATE" and isinstance(payload, dict):
            self._update_meta(payload)

    async def _receive(self, timeout: float = 0.25) -> Optional[Dict[str, Any]]:
        if self.stop_event.is_set():
            raise _GatewayStopped()
        now = time.monotonic()
        if now >= self._next_heartbeat:
            await self._send({"op": 1, "d": self.seq})
            self._next_heartbeat = now + self.heartbeat_interval

        try:
            msg = await self.ws.receive(timeout=timeout)
        except asyncio.TimeoutError:
            return None

        if self.stop_event.is_set():
            raise _GatewayStopped()

        if msg.type == aiohttp.WSMsgType.TEXT:
            raw_text = msg.data
        elif msg.type == aiohttp.WSMsgType.BINARY:
            try:
                raw_text = self._zlib.decompress(msg.data).decode("utf-8")
            except Exception:
                try:
                    raw_text = bytes(msg.data).decode("utf-8")
                except Exception:
                    return None
        elif msg.type in (
            aiohttp.WSMsgType.CLOSE,
            aiohttp.WSMsgType.CLOSING,
            aiohttp.WSMsgType.CLOSED,
        ):
            code = self.ws.close_code
            if code is None and isinstance(msg.data, int):
                code = msg.data
            raise _GatewayClosed(code)
        elif msg.type == aiohttp.WSMsgType.ERROR:
            err = self.ws.exception()
            raise _GatewayError(
                f"ошибка соединения: {type(err).__name__ if err else 'websocket'}"
            )
        else:
            return None

        try:
            data = json.loads(raw_text)
        except (json.JSONDecodeError, TypeError):
            return None
        if not isinstance(data, dict):
            return None

        seq = data.get("s")
        if isinstance(seq, int):
            self.seq = seq

        op = data.get("op")
        if op == 1:
            await self._send({"op": 1, "d": self.seq})
            self._next_heartbeat = time.monotonic() + self.heartbeat_interval
            return None
        if op == 7:
            raise _GatewayReconnect()
        if op == 9:
            raise _GatewayInvalidSession()
        if op == 0:
            self._observe_dispatch(data)
        return data

    # ----- авторизация -----
    async def _handshake(self) -> None:
        deadline = time.monotonic() + self.handshake_timeout
        hello: Optional[Dict[str, Any]] = None
        while time.monotonic() < deadline:
            data = await self._receive(0.25)
            if data is None:
                continue
            if data.get("op") == 10:
                hello = data
                break
        if hello is None:
            raise _GatewayError("шлюз не прислал HELLO")

        payload = hello.get("d")
        try:
            interval_ms = float(payload.get("heartbeat_interval", 41250))
        except (AttributeError, TypeError, ValueError):
            interval_ms = 41250.0
        self.heartbeat_interval = min(max(interval_ms / 1000.0, 0.1), 120.0)
        self._next_heartbeat = (
            time.monotonic() + self.heartbeat_interval * 0.5
        )

        await self._send(_gateway_identify_payload(self.token))

        deadline = time.monotonic() + self.ready_timeout
        while time.monotonic() < deadline:
            data = await self._receive(0.25)
            if data is None:
                continue
            op = data.get("op")
            if op == 0 and data.get("t") == "READY":
                return
            if op == 9:
                raise _GatewayInvalidSession()
            if op == 7:
                raise _GatewayReconnect()
        raise _GatewayError("шлюз не подтвердил вход (нет READY)")

    # ----- выбор каналов и диапазонов -----
    @staticmethod
    def _choose_channels(
        gid: str,
        meta: Dict[str, Any],
        rest_channels: List[Dict[str, Any]],
    ) -> List[str]:
        raw_channels = meta.get("channels")
        if not isinstance(raw_channels, list) or not raw_channels:
            raw_channels = rest_channels
        if not isinstance(raw_channels, list):
            return []

        roles = meta.get("roles")
        everyone_perms: Optional[int] = None
        if isinstance(roles, list):
            for role in roles:
                if isinstance(role, dict) and str(role.get("id", "")) == gid:
                    try:
                        everyone_perms = int(role.get("permissions", 0))
                    except (TypeError, ValueError):
                        everyone_perms = None
                    break

        result: List[str] = []
        for channel in raw_channels:
            if not isinstance(channel, dict):
                continue
            if channel.get("type") not in (0, 2, 5, 13):
                continue
            cid = str(channel.get("id", ""))
            if not cid:
                continue

            allow_bits = 0
            deny_bits = 0
            overwrites = channel.get("permission_overwrites")
            if isinstance(overwrites, list):
                for overwrite in overwrites:
                    if not isinstance(overwrite, dict):
                        continue
                    if overwrite.get("type") != 0:
                        continue
                    if str(overwrite.get("id", "")) != gid:
                        continue
                    try:
                        allow_bits |= int(overwrite.get("allow", 0))
                        deny_bits |= int(overwrite.get("deny", 0))
                    except (TypeError, ValueError):
                        continue

            if everyone_perms is not None:
                perms = (everyone_perms & ~deny_bits) | allow_bits
                can_view = bool(perms & VIEW_CHANNEL)
            else:
                # Без роли @everyone считаем канал доступным, если просмотр
                # не запрещён явно в его permission_overwrites.
                can_view = not bool(deny_bits & VIEW_CHANNEL)
            if can_view:
                result.append(cid)
            if len(result) >= 5:
                break
        return result

    @staticmethod
    def _channel_subscription(
        gid: str,
        channels: List[str],
        starts: List[int],
    ) -> Dict[str, Any]:
        ranges = [[start, start + 99] for start in starts]
        return {
            "op": 37,
            "d": {
                "subscriptions": {
                    gid: {
                        "channels": {
                            channel_id: ranges for channel_id in channels
                        }
                    }
                }
            },
        }

    def _desired_ranges(self, data: Dict[str, Any]) -> int:
        member_count = data.get("member_count")
        online_count = data.get("online_count")
        groups = data.get("groups")
        if not isinstance(groups, list):
            groups = []
        group_ids = {
            str(group.get("id"))
            for group in groups
            if isinstance(group, dict)
        }

        if isinstance(member_count, int) and isinstance(online_count, int):
            offline_visible = ("offline" in group_ids) or (
                member_count == online_count
            )
            effective = member_count if offline_visible else online_count
            total_entries = max(1, effective + len(groups) + 2)
        elif isinstance(member_count, int) and member_count > 0:
            total_entries = member_count + len(groups) + 2
        else:
            total_entries = 300
        desired = max(1, (total_entries + 99) // 100)
        return max(1, min(self.max_ranges, desired))

    # ----- сбор по одному серверу -----
    async def _scrape_guild(self, gid: str) -> List[Dict[str, Any]]:
        # Подписываемся на сервер (typing), чтобы Discord считал его активным.
        await self._send(
            {
                "op": 37,
                "d": {
                    "subscriptions": {
                        gid: {
                            "typing": True,
                            "activities": True,
                            "threads": True,
                            "member_updates": True,
                        }
                    }
                },
            }
        )

        meta = self.guild_meta.get(gid, {})
        rest_channels = self.channels_by_guild.get(gid) or []
        # После подписки на сервер Discord присылает GUILD_CREATE с каналами,
        # ролями и числом участников — по ним точнее выбираются каналы.
        if not meta.get("channels"):
            deadline = time.monotonic() + self.meta_timeout
            while time.monotonic() < deadline:
                data = await self._receive(0.25)
                if data is None:
                    continue
                meta = self.guild_meta.get(gid, {})
                if meta.get("channels"):
                    break
            meta = self.guild_meta.get(gid, {})

        channels = self._choose_channels(gid, meta, rest_channels)
        if not channels:
            raise _GuildScrapeError("нет каналов, доступных @everyone")

        initial_count = min(3, self.max_ranges)
        requested_starts: Set[int] = set(
            range(0, initial_count * 100, 100)
        )
        await self._send(
            self._channel_subscription(
                gid, channels, sorted(requested_starts)
            )
        )

        members: Dict[str, Dict[str, Any]] = {}
        received_starts: Set[int] = set()
        seen_starts: Set[int] = set()
        first_deadline = time.monotonic() + self.first_timeout
        last_event = time.monotonic()
        desired: Optional[int] = None

        while True:
            if self.stop_event.is_set():
                raise _GatewayStopped()

            if desired is None:
                if time.monotonic() >= first_deadline:
                    raise _GuildScrapeError("шлюз не прислал список участников")
            else:
                missing = [
                    start
                    for start in range(0, desired * 100, 100)
                    if start not in received_starts
                ]
                if not missing:
                    break
                if time.monotonic() - last_event >= self.extra_timeout:
                    # Часть диапазонов не пришла — отдаём то, что успели собрать.
                    break

            data = await self._receive(0.25)
            if data is None:
                continue
            if data.get("op") != 0 or data.get("t") != "GUILD_MEMBER_LIST_UPDATE":
                continue
            payload = data.get("d")
            if not isinstance(payload, dict):
                continue
            if str(payload.get("guild_id", "")) != gid:
                continue
            ops = payload.get("ops")
            if not isinstance(ops, list):
                continue

            got_update = False
            for op in ops:
                if not isinstance(op, dict) or op.get("op") != "SYNC":
                    continue
                rng = op.get("range")
                if not isinstance(rng, list) or len(rng) < 2:
                    continue
                try:
                    start = int(rng[0])
                    end = int(rng[1])
                except (TypeError, ValueError):
                    continue
                seen_starts.add(start)
                covered = {
                    s
                    for s in requested_starts
                    if start <= s <= end
                }
                if covered:
                    received_starts.update(covered)
                got_update = True

                items = op.get("items")
                if not isinstance(items, list):
                    continue
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    member = item.get("member")
                    if not isinstance(member, dict):
                        continue
                    user = member.get("user")
                    if not isinstance(user, dict):
                        continue
                    uid = str(user.get("id", ""))
                    if not uid:
                        continue
                    members[uid] = {
                        "id": uid,
                        "username": str(user.get("username") or "?"),
                        "bot": bool(user.get("bot")),
                    }

            if not got_update:
                continue
            last_event = time.monotonic()

            if desired is None:
                desired = self._desired_ranges(payload)
                extra_starts: List[int] = []
                for start in range(0, desired * 100, 100):
                    if start in requested_starts or start in received_starts:
                        continue
                    if start in seen_starts:
                        received_starts.add(start)
                        continue
                    extra_starts.append(start)
                if extra_starts:
                    requested_starts.update(extra_starts)
                    try:
                        await self._send(
                            self._channel_subscription(
                                gid, channels, extra_starts
                            )
                        )
                    except aiohttp.ClientError as exc:
                        raise _GatewayClosed(self.ws.close_code) from exc

        return list(members.values())

    async def run(
        self, guild_ids: List[str]
    ) -> Tuple[Dict[str, List[Dict[str, Any]]], Optional[str], bool]:
        members_by_guild: Dict[str, List[Dict[str, Any]]] = {}
        try:
            await self._handshake()
            for pos, gid in enumerate(guild_ids, start=1):
                if self.stop_event.is_set():
                    raise _GatewayStopped()
                if self.on_status is not None:
                    self.on_status(
                        f"шлюз Discord: участники сервера {pos}/{len(guild_ids)}..."
                    )
                try:
                    users = await self._scrape_guild(gid)
                except _GuildScrapeError:
                    continue
                if users:
                    members_by_guild[gid] = users
            return members_by_guild, None, False
        except _GatewayStopped:
            return members_by_guild, None, True
        except _GatewayClosed as exc:
            return members_by_guild, _gateway_close_reason(exc.code), False
        except _GatewayReconnect:
            return members_by_guild, "шлюз запросил переподключение", False
        except _GatewayInvalidSession:
            return members_by_guild, "сессия шлюза отклонена", False
        except _GatewayError as exc:
            return members_by_guild, str(exc), False
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
            return (
                members_by_guild,
                f"сеть: {type(exc).__name__}: {exc}",
                False,
            )
        except Exception as exc:  # noqa: BLE001 — ошибка шлюза не должна ронять GUI
            return (
                members_by_guild,
                f"ошибка шлюза: {type(exc).__name__}: {exc}",
                False,
            )


async def fetch_members_via_gateway(
    token: str,
    guild_ids: List[str],
    stop_event: threading.Event,
    *,
    channels_by_guild: Optional[Dict[str, List[Dict[str, Any]]]] = None,
    on_status: Optional[Callable[[str], None]] = None,
    gateway_url: Optional[str] = None,
    max_members: int = GATEWAY_MAX_MEMBERS,
) -> Tuple[Dict[str, List[Dict[str, Any]]], Optional[str], bool]:
    """Возвращает (участники по серверам, ошибка шлюза, остановлено)."""
    targets: List[str] = []
    seen: Set[str] = set()
    for guild_id in guild_ids:
        gid = str(guild_id or "")
        if gid and gid not in seen:
            seen.add(gid)
            targets.append(gid)
    if not targets:
        return {}, None, False
    if stop_event.is_set():
        return {}, None, True

    url = gateway_url or GATEWAY_URL
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=15.0, sock_read=None)
    headers = {"User-Agent": USER_AGENT, "Origin": "https://discord.com"}
    try:
        async with aiohttp.ClientSession(timeout=timeout) as gateway_session:
            async with gateway_session.ws_connect(
                url,
                headers=headers,
                max_msg_size=16 * 1024 * 1024,
            ) as ws:
                fetcher = _GatewayMemberFetcher(
                    ws,
                    token,
                    stop_event,
                    channels_by_guild=channels_by_guild or {},
                    on_status=on_status,
                    max_members=max_members,
                )
                return await fetcher.run(targets)
    except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
        return {}, f"сеть: {type(exc).__name__}: {exc}", False
    except Exception as exc:  # noqa: BLE001
        return {}, f"ошибка шлюза: {type(exc).__name__}: {exc}", False


class Stepper(ctk.CTkFrame):
    def __init__(
        self,
        master,
        variable: tk.StringVar,
        minimum: int,
        maximum: int,
    ) -> None:
        super().__init__(master, fg_color="transparent")
        self.variable = variable
        self.minimum = minimum
        self.maximum = maximum

        self.minus_button = ctk.CTkButton(
            self,
            text="−",
            width=38,
            height=36,
            corner_radius=9,
            fg_color=STEP_BG,
            hover_color=STEP_HOVER,
            border_width=1,
            border_color=BORDER,
            text_color=TEXT,
            font=("Segoe UI", 18, "bold"),
            command=lambda: self._change(-1),
        )
        self.minus_button.pack(side="left")

        self.value_label = ctk.CTkLabel(
            self,
            textvariable=variable,
            width=58,
            height=36,
            corner_radius=9,
            fg_color=INPUT_BG,
            border_width=1,
            border_color=BORDER,
            text_color=TEXT,
            font=("Segoe UI", 14, "bold"),
        )
        self.value_label.pack(side="left", padx=6)

        self.plus_button = ctk.CTkButton(
            self,
            text="+",
            width=38,
            height=36,
            corner_radius=9,
            fg_color=STEP_BG,
            hover_color=STEP_HOVER,
            border_width=1,
            border_color=BORDER,
            text_color=TEXT,
            font=("Segoe UI", 18, "bold"),
            command=lambda: self._change(1),
        )
        self.plus_button.pack(side="left")

    def _change(self, delta: int) -> None:
        try:
            current = int(self.variable.get())
        except ValueError:
            current = self.minimum
        value = min(self.maximum, max(self.minimum, current + delta))
        self.variable.set(str(value))


class DiscordMultiSenderApp:
    def __init__(self) -> None:
        ctk.set_appearance_mode("dark")
        ctk.set_default_color_theme("blue")

        self.root = ctk.CTk(fg_color=BG)
        self.root.title("Discord Multi-Sender")
        self.root.minsize(680, 800)
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)

        self.events: "queue.Queue[tuple]" = queue.Queue()
        self.stop_event = threading.Event()
        self.running = False
        self._alive = True

        self._build_ui()
        self._center_window(720, 980)
        self.root.after(100, self._pump_events)

    def _center_window(self, width: int, height: int) -> None:
        self.root.update_idletasks()
        screen_w = self.root.winfo_screenwidth()
        screen_h = self.root.winfo_screenheight()
        x = max(0, (screen_w - width) // 2)
        y = max(0, (screen_h - height) // 2)
        self.root.geometry(f"{width}x{height}+{x}+{y}")

    def _card(self, parent, number: str, title: str):
        card = ctk.CTkFrame(
            parent,
            fg_color=CARD,
            border_color=BORDER,
            border_width=1,
            corner_radius=14,
        )
        card.pack(fill="x", pady=(6, 0))
        head = ctk.CTkFrame(card, fg_color="transparent")
        head.pack(fill="x", padx=16, pady=(9, 0))
        ctk.CTkLabel(
            head,
            text=number,
            width=32,
            height=22,
            corner_radius=6,
            fg_color=ACCENT_BG,
            text_color=ACCENT,
            font=("Segoe UI", 11, "bold"),
        ).pack(side="left")
        ctk.CTkLabel(
            head,
            text=title,
            text_color="#e8eefb",
            font=("Segoe UI", 14, "bold"),
        ).pack(side="left", padx=(10, 0))
        return card

    def _textbox(self, parent, height: int) -> ctk.CTkTextbox:
        return ctk.CTkTextbox(
            parent,
            height=height,
            fg_color=INPUT_BG,
            border_width=1,
            border_color="#16233a",
            corner_radius=9,
            text_color=TEXT,
            font=("Segoe UI", 13),
            wrap="word",
            border_spacing=10,
            scrollbar_button_color="#1e2a3f",
            scrollbar_button_hover_color="#2b3b57",
        )

    def _add_placeholder(self, textbox: ctk.CTkTextbox, text: str) -> None:
        label = ctk.CTkLabel(
            textbox,
            text=text,
            fg_color=INPUT_BG,
            text_color=PLACEHOLDER,
            font=("Segoe UI", 13),
            anchor="w",
            justify="left",
        )
        label.place(x=15, y=12)

        inner = textbox._textbox

        def hide(_event=None) -> None:
            label.place_forget()

        def maybe_show(_event=None) -> None:
            if not textbox.get("1.0", "end-1c").strip():
                label.place(x=15, y=12)
                label.lift()
            else:
                label.place_forget()

        inner.bind("<FocusIn>", hide, add="+")
        inner.bind("<FocusOut>", maybe_show, add="+")
        inner.bind("<KeyRelease>", hide, add="+")
        label.bind("<Button-1>", lambda _e: inner.focus_set())
        textbox._placeholder_label = label

    def _build_ui(self) -> None:
        main = ctk.CTkFrame(self.root, fg_color="transparent")
        main.pack(fill="both", expand=True, padx=18, pady=10)

        # Шапка
        hero = ctk.CTkFrame(
            main,
            fg_color="#0e1a2f",
            border_color="#1e3557",
            border_width=1,
            corner_radius=16,
        )
        hero.pack(fill="x")
        hero_inner = ctk.CTkFrame(hero, fg_color="transparent")
        hero_inner.pack(fill="x", padx=16, pady=10)
        ctk.CTkLabel(
            hero_inner,
            text="✉",
            width=46,
            height=46,
            corner_radius=12,
            fg_color=BLUE,
            text_color="#ffffff",
            font=("Segoe UI Symbol", 22, "bold"),
        ).pack(side="left")
        titles = ctk.CTkFrame(hero_inner, fg_color="transparent")
        titles.pack(side="left", padx=(12, 0))
        ctk.CTkLabel(
            titles,
            text="Discord Multi-Sender",
            text_color="#ffffff",
            font=("Segoe UI", 21, "bold"),
            anchor="w",
        ).pack(anchor="w")
        ctk.CTkLabel(
            titles,
            text="Рассылка в ЛС и по всем каналам серверов",
            text_color="#94accb",
            font=("Segoe UI", 12),
            anchor="w",
        ).pack(anchor="w", pady=(1, 0))

        # 1. Аккаунты
        card1 = self._card(main, "01", "Аккаунты")
        row1 = ctk.CTkFrame(card1, fg_color="transparent")
        row1.pack(fill="x", padx=16, pady=(8, 10))
        ctk.CTkLabel(
            row1,
            text="Количество аккаунтов (1–5):",
            text_color=TEXT,
            font=("Segoe UI", 13),
        ).pack(side="left")
        self.account_var = tk.StringVar(value="1")
        Stepper(row1, self.account_var, 1, 5).pack(side="left", padx=(12, 0))

        # 2. Токены
        card2 = self._card(main, "02", "Токены аккаунтов")
        self.tokens_box = self._textbox(card2, 54)
        self.tokens_box.pack(fill="x", padx=16, pady=(8, 10))
        self._add_placeholder(
            self.tokens_box, "Вставьте токены (по одному на строку)..."
        )
        inner_tokens = self.tokens_box._textbox
        inner_tokens.bind("<KeyRelease>", self._sync_account_count, add="+")
        inner_tokens.bind(
            "<<Paste>>",
            lambda _e: self.root.after(20, self._sync_account_count),
            add="+",
        )

        # 3. Куда отправлять
        card3 = self._card(main, "03", "Куда отправлять")
        self.mode_var = tk.StringVar(value=MODE_AUTO)
        self.mode_switch = ctk.CTkSegmentedButton(
            card3,
            values=[MODE_LINK, MODE_AUTO],
            variable=self.mode_var,
            command=self._on_mode_change,
            height=36,
            corner_radius=10,
            border_width=2,
            fg_color=INPUT_BG,
            selected_color=BLUE,
            selected_hover_color=BLUE_HOVER,
            unselected_color=INPUT_BG,
            unselected_hover_color="#13203a",
            text_color="#e5edf9",
            font=("Segoe UI", 13, "bold"),
        )
        self.mode_switch.pack(fill="x", padx=16, pady=(8, 0))

        self.link_frame = ctk.CTkFrame(card3, fg_color="transparent")
        self.link_frame.pack(fill="x", padx=16, pady=(8, 10))
        self.channel_entry = ctk.CTkEntry(
            self.link_frame,
            height=42,
            corner_radius=9,
            fg_color=INPUT_BG,
            border_width=1,
            border_color="#16233a",
            text_color=TEXT,
            placeholder_text="https://discord.com/channels/СЕРВЕР_ID/КАНАЛ_ID",
            placeholder_text_color=PLACEHOLDER,
            font=("Segoe UI", 13),
        )
        self.channel_entry.pack(fill="x")

        self.auto_frame = ctk.CTkFrame(card3, fg_color="transparent")
        switches_row = ctk.CTkFrame(self.auto_frame, fg_color="transparent")
        switches_row.pack(fill="x")
        self.channels_var = tk.IntVar(value=1)
        self.dms_var = tk.IntVar(value=1)
        ctk.CTkSwitch(
            switches_row,
            text="Все каналы серверов",
            variable=self.channels_var,
            onvalue=1,
            offvalue=0,
            progress_color=BLUE,
            fg_color="#1e2d47",
            button_color="#f8fafc",
            button_hover_color="#e2e8f0",
            text_color="#e5edf9",
            font=("Segoe UI", 13),
        ).pack(side="left", padx=(0, 22))
        ctk.CTkSwitch(
            switches_row,
            text="Личные сообщения",
            variable=self.dms_var,
            onvalue=1,
            offvalue=0,
            progress_color=BLUE,
            fg_color="#1e2d47",
            button_color="#f8fafc",
            button_hover_color="#e2e8f0",
            text_color="#e5edf9",
            font=("Segoe UI", 13),
        ).pack(side="left")
        ctk.CTkLabel(
            self.auto_frame,
            text=(
                "Каналы: текстовые, голосовые, новостные, сценические.\n"
                "ЛС: друзья и участники серверов (без ботов)."
            ),
            text_color=MUTED,
            font=("Segoe UI", 11),
            justify="left",
            anchor="w",
        ).pack(fill="x", pady=(7, 0))

        # Режим по умолчанию — «Все каналы + ЛС»
        self.link_frame.pack_forget()
        self.auto_frame.pack(fill="x", padx=16, pady=(8, 10))

        # 4. Текст сообщения
        card4 = self._card(main, "04", "Текст сообщения")
        self.message_box = self._textbox(card4, 64)
        self.message_box.pack(fill="x", padx=16, pady=(8, 10))
        self._add_placeholder(
            self.message_box, "Введите текст, который нужно отправлять..."
        )

        # 5. Задержка
        card5 = self._card(main, "05", "Задержка между сообщениями")
        row5 = ctk.CTkFrame(card5, fg_color="transparent")
        row5.pack(fill="x", padx=16, pady=(8, 10))
        ctk.CTkLabel(
            row5,
            text="Пауза после каждого сообщения (1–30 сек):",
            text_color=TEXT,
            font=("Segoe UI", 13),
        ).pack(side="left")
        self.delay_var = tk.StringVar(value="5")
        Stepper(row5, self.delay_var, 1, 30).pack(side="left", padx=(12, 0))

        # Кнопки
        buttons = ctk.CTkFrame(main, fg_color="transparent")
        buttons.pack(fill="x", pady=(10, 0))
        buttons.grid_columnconfigure(0, weight=1)
        buttons.grid_columnconfigure(1, weight=1)
        self.start_button = ctk.CTkButton(
            buttons,
            text="▶  Запустить отправку",
            height=44,
            corner_radius=10,
            fg_color=BLUE,
            hover_color=BLUE_HOVER,
            text_color="#ffffff",
            font=("Segoe UI", 15, "bold"),
            command=self._on_start,
        )
        self.start_button.grid(row=0, column=0, sticky="ew", padx=(0, 5))
        self.stop_button = ctk.CTkButton(
            buttons,
            text="■  Остановить",
            height=44,
            corner_radius=10,
            fg_color=RED,
            hover_color=RED_HOVER,
            border_width=1,
            border_color="#ef4444",
            text_color="#ffffff",
            font=("Segoe UI", 15, "bold"),
            command=self._on_stop,
        )
        self.stop_button.grid(row=0, column=1, sticky="ew", padx=(5, 0))

        # Статус
        self.status_label = ctk.CTkLabel(
            main,
            text="●  Готов к запуску",
            text_color=MUTED,
            font=("Segoe UI", 12),
            anchor="w",
        )
        self.status_label.pack(fill="x", pady=(8, 0))

        # Лог
        log_card = ctk.CTkFrame(
            main,
            fg_color=CARD,
            border_color=BORDER,
            border_width=1,
            corner_radius=14,
        )
        log_card.pack(fill="both", expand=True, pady=(6, 0))
        log_head = ctk.CTkFrame(log_card, fg_color="transparent")
        log_head.pack(fill="x", padx=16, pady=(8, 0))
        ctk.CTkLabel(
            log_head,
            text="Лог",
            text_color="#e8eefb",
            font=("Segoe UI", 13, "bold"),
        ).pack(side="left")
        ctk.CTkButton(
            log_head,
            text="Очистить",
            width=78,
            height=24,
            corner_radius=7,
            fg_color="transparent",
            hover_color="#15233a",
            border_width=1,
            border_color=BORDER,
            text_color=MUTED,
            font=("Segoe UI", 11),
            command=self._clear_log,
        ).pack(side="right")
        self.log_box = ctk.CTkTextbox(
            log_card,
            height=96,
            fg_color=LOG_BG,
            border_width=1,
            border_color="#131f33",
            corner_radius=10,
            text_color=MUTED,
            font=("Consolas", 12),
            wrap="word",
            border_spacing=10,
            scrollbar_button_color="#1e2a3f",
            scrollbar_button_hover_color="#2b3b57",
        )
        self.log_box.pack(fill="both", expand=True, padx=12, pady=(6, 10))
        self.log_box.configure(state="disabled")
        inner_log = self.log_box._textbox
        for tag, color in (
            ("ok", OK_COLOR),
            ("err", ERR_COLOR),
            ("warn", WARN_COLOR),
            ("info", INFO_COLOR),
            ("muted", MUTED),
        ):
            inner_log.tag_config(tag, foreground=color)

    # ---------- Режим ----------
    def _on_mode_change(self, _value=None) -> None:
        if self.mode_var.get() == MODE_AUTO:
            self.link_frame.pack_forget()
            self.auto_frame.pack(fill="x", padx=16, pady=(8, 10))
        else:
            self.auto_frame.pack_forget()
            self.link_frame.pack(fill="x", padx=16, pady=(8, 10))

    def _sync_account_count(self, _event=None) -> None:
        if not self._alive:
            return
        lines = [
            line
            for line in self.tokens_box.get("1.0", "end-1c").splitlines()
            if line.strip()
        ]
        if lines:
            self.account_var.set(str(min(5, max(1, len(lines)))))

    # ---------- Лог и статус ----------
    def _append_log(self, text: str, tag: str = "muted") -> None:
        if not self._alive:
            return
        self.log_box.configure(state="normal")
        self.log_box.insert("end", text + "\n", tag)
        self.log_box._textbox.see("end")
        self.log_box.configure(state="disabled")

    def _clear_log(self) -> None:
        if not self._alive:
            return
        self.log_box.configure(state="normal")
        self.log_box.delete("1.0", "end")
        self.log_box.configure(state="disabled")

    def _thread_log(self, text: str, tag: str = "muted") -> None:
        self.events.put(
            ("log", f"[{time.strftime('%H:%M:%S')}] {text}", tag)
        )

    def _set_status(self, text: str, color: str = MUTED) -> None:
        if self._alive:
            self.status_label.configure(
                text=f"●  {text}", text_color=color
            )

    def _pump_events(self) -> None:
        if not self._alive:
            return
        try:
            while True:
                event = self.events.get_nowait()
                kind = event[0]
                if kind == "log":
                    _, text, tag = event
                    self._append_log(text, tag)
                elif kind == "status":
                    _, text, color = event
                    self._set_status(text, color)
                elif kind == "done":
                    _, success, failed, stopped = event
                    self._finish(success, failed, stopped)
        except queue.Empty:
            pass
        self.root.after(100, self._pump_events)

    def _finish(self, success: int, failed: int, stopped: bool) -> None:
        self.running = False
        self.start_button.configure(state="normal")
        if stopped:
            self._set_status(
                f"Остановлено: отправлено {success}, ошибок {failed}",
                WARN_COLOR,
            )
        elif success == 0 and failed == 0:
            self._set_status("Завершено: цели не найдены", WARN_COLOR)
        elif failed == 0:
            self._set_status(
                f"Готово: отправлено {success} из {success}", OK_COLOR
            )
        else:
            self._set_status(
                f"Завершено: отправлено {success}, ошибок {failed}",
                ERR_COLOR if success == 0 else WARN_COLOR,
            )

    # ---------- Запуск / остановка ----------
    def _error(self, text: str) -> None:
        self._append_log(text, "err")
        self._set_status(text, ERR_COLOR)

    def _on_start(self) -> None:
        if self.running:
            return
        try:
            account_count = int(self.account_var.get())
            delay = int(self.delay_var.get())
        except ValueError:
            self._error("Некорректные параметры")
            return

        all_tokens = [
            line.strip()
            for line in self.tokens_box.get("1.0", "end-1c").splitlines()
            if line.strip()
        ]
        if len(all_tokens) < account_count:
            self._error(
                f"Нужно токенов: {account_count}, вставлено: {len(all_tokens)}"
            )
            return
        if len(all_tokens) > account_count:
            self._append_log(
                f"Используются первые {account_count} токенов "
                f"из {len(all_tokens)}",
                "warn",
            )
        tokens = all_tokens[:account_count]

        message_text = self.message_box.get("1.0", "end-1c").rstrip("\r\n")
        if not message_text.strip():
            self._error("Введите текст сообщения")
            return
        if len(message_text) > 2000:
            self._error(
                f"Сообщение длиннее 2000 символов ({len(message_text)})"
            )
            return

        mode = self.mode_var.get()
        if mode == MODE_AUTO:
            channels_on = bool(self.channels_var.get())
            dms_on = bool(self.dms_var.get())
            if not channels_on and not dms_on:
                self._error("Включите хотя бы каналы или личные сообщения")
                return
            job: Dict[str, Any] = {
                "mode": "auto",
                "channels": channels_on,
                "dms": dms_on,
            }
            start_note = (
                "режим: все каналы + ЛС"
                if channels_on and dms_on
                else ("режим: все каналы" if channels_on else "режим: ЛС")
            )
        else:
            channel_id = parse_channel_id(self.channel_entry.get())
            if not channel_id:
                self._error("Укажите корректную ссылку на канал Discord")
                return
            job = {"mode": "link", "channel_id": channel_id}
            start_note = f"канал {channel_id}"

        delay = min(30, max(1, delay))
        self.delay_var.set(str(delay))

        self.running = True
        self.stop_event.clear()
        self.start_button.configure(state="disabled")
        self._set_status("Отправка...", INFO_COLOR)
        self._append_log(
            f"[{time.strftime('%H:%M:%S')}] Запуск: аккаунтов {len(tokens)}, "
            f"{start_note}, задержка {delay} сек",
            "info",
        )
        thread = threading.Thread(
            target=self._worker,
            args=(tokens, job, message_text, delay),
            daemon=True,
        )
        thread.start()

    def _on_stop(self) -> None:
        if not self.running:
            return
        self.stop_event.set()
        self._set_status("Остановка...", WARN_COLOR)
        self._append_log(
            f"[{time.strftime('%H:%M:%S')}] Остановка запрошена...", "warn"
        )

    def _on_close(self) -> None:
        self._alive = False
        self.stop_event.set()
        self.root.destroy()

    # ---------- Сеть ----------
    def _worker(
        self,
        tokens,
        job: Dict[str, Any],
        message: str,
        delay: int,
    ) -> None:
        try:
            asyncio.run(self._process(tokens, job, message, delay))
        except Exception as exc:
            self._thread_log(
                f"Критическая ошибка: {type(exc).__name__}: {exc}", "err"
            )
            self.events.put(("done", 0, len(tokens), False))

    async def _sleep_stoppable(self, seconds: float) -> None:
        deadline = time.monotonic() + seconds
        while not self.stop_event.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            await asyncio.sleep(min(0.1, remaining))

    async def _read_retry_after(
        self, response: aiohttp.ClientResponse
    ) -> float:
        wait = 1.0
        header = response.headers.get("Retry-After")
        if header:
            try:
                wait = float(header)
            except ValueError:
                pass
        try:
            data = await response.json(content_type=None)
            if isinstance(data, dict) and "retry_after" in data:
                wait = float(data["retry_after"])
        except (ValueError, TypeError, aiohttp.ContentTypeError):
            pass
        return min(max(0.5, wait), 60.0) + 0.25

    async def _api_json(
        self,
        session: aiohttp.ClientSession,
        method: str,
        url: str,
        headers: Dict[str, str],
        *,
        params: Optional[Dict[str, str]] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ) -> Tuple[int, Any, Optional[str], bool]:
        attempts = 0
        while not self.stop_event.is_set():
            attempts += 1
            try:
                async with session.request(
                    method,
                    url,
                    headers=headers,
                    params=params,
                    json=json_body,
                ) as response:
                    if response.status == 429:
                        wait = await self._read_retry_after(response)
                        if attempts > 8:
                            return 429, None, "слишком много 429", False
                        self._thread_log(
                            f"Лимит запросов API, пауза {wait:.1f} сек",
                            "warn",
                        )
                        await self._sleep_stoppable(wait)
                        continue
                    text = await response.text()
                    if 200 <= response.status < 300:
                        if not text:
                            return response.status, None, None, False
                        try:
                            data = json.loads(text)
                        except json.JSONDecodeError:
                            data = text
                        return response.status, data, None, False
                    if response.status >= 500 and attempts <= 2:
                        await self._sleep_stoppable(1.5)
                        continue
                    snippet = format_api_error(response.status, text)
                    return (
                        response.status,
                        None,
                        snippet,
                        False,
                    )
            except asyncio.TimeoutError:
                return 0, None, "таймаут запроса", False
            except aiohttp.ClientError as exc:
                return 0, None, f"сеть: {type(exc).__name__}: {exc}", False
        return 0, None, "остановлено", True

    async def _send_one(
        self,
        session: aiohttp.ClientSession,
        account_index: int,
        url: str,
        token: str,
        message: str,
    ) -> Tuple[bool, Optional[str], bool]:
        headers = token_headers(token)
        payload = {"content": message, "allowed_mentions": {"parse": []}}
        attempts = 0
        while not self.stop_event.is_set():
            attempts += 1
            try:
                async with session.post(
                    url, json=payload, headers=headers
                ) as response:
                    if response.status == 429:
                        wait = await self._read_retry_after(response)
                        if attempts > 8:
                            return False, "слишком много 429", False
                        self._thread_log(
                            f"Аккаунт {account_index}: лимит запросов, пауза "
                            f"{wait:.1f} сек",
                            "warn",
                        )
                        await self._sleep_stoppable(wait)
                        continue
                    body = await response.text()
                    if 200 <= response.status < 300:
                        return True, None, False
                    if response.status == 401:
                        return False, "неверный токен (401)", False
                    if response.status == 403:
                        return False, "нет доступа (403)", False
                    if response.status == 404:
                        return False, "не найдено (404)", False
                    if response.status >= 500 and attempts <= 2:
                        await self._sleep_stoppable(1.5)
                        continue
                    return (
                        False,
                        format_api_error(response.status, body),
                        False,
                    )
            except asyncio.TimeoutError:
                return False, "таймаут запроса", False
            except aiohttp.ClientError as exc:
                return False, f"сеть: {type(exc).__name__}: {exc}", False
        return False, "остановлено", True

    async def _open_dm(
        self,
        session: aiohttp.ClientSession,
        user_id: str,
        headers: Dict[str, str],
    ) -> Tuple[Optional[str], Optional[str], bool]:
        status, data, error, stopped = await self._api_json(
            session,
            "POST",
            f"{API_BASE}/users/@me/channels",
            headers,
            json_body={"recipient_id": user_id},
        )
        if stopped:
            return None, "остановлено", True
        if (
            200 <= status < 300
            and isinstance(data, dict)
            and data.get("id")
        ):
            return str(data["id"]), None, False
        if status == 403:
            return None, "пользователь закрыл ЛС или нет доступа (403)", False
        return None, error or f"HTTP {status}", False

    async def _process(
        self,
        tokens,
        job: Dict[str, Any],
        message: str,
        delay: int,
    ) -> None:
        timeout = aiohttp.ClientTimeout(total=30)
        success = 0
        failed = 0
        stopped = False

        async with aiohttp.ClientSession(timeout=timeout) as session:
            if job["mode"] == "link":
                url = f"{API_BASE}/channels/{job['channel_id']}/messages"
                for index, token in enumerate(tokens, start=1):
                    if self.stop_event.is_set():
                        stopped = True
                        break
                    self.events.put(
                        (
                            "status",
                            f"Отправка: аккаунт {index} из {len(tokens)}...",
                            INFO_COLOR,
                        )
                    )
                    self._thread_log(f"Аккаунт {index}: отправка...", "muted")
                    ok, error, was_stopped = await self._send_one(
                        session, index, url, token, message
                    )
                    if was_stopped:
                        stopped = True
                        break
                    if ok:
                        success += 1
                        self._thread_log(
                            f"Аккаунт {index}: сообщение отправлено", "ok"
                        )
                    else:
                        failed += 1
                        self._thread_log(
                            f"Аккаунт {index}: ошибка — {error}", "err"
                        )
                    if (
                        ok
                        and index < len(tokens)
                        and not self.stop_event.is_set()
                    ):
                        self.events.put(
                            ("status", f"Пауза {delay} сек...", MUTED)
                        )
                        await self._sleep_stoppable(float(delay))
            else:
                for index, token in enumerate(tokens, start=1):
                    if self.stop_event.is_set():
                        stopped = True
                        break
                    acc_success, acc_failed, was_stopped = (
                        await self._process_account(
                            session,
                            index,
                            len(tokens),
                            token,
                            message,
                            delay,
                            job,
                        )
                    )
                    success += acc_success
                    failed += acc_failed
                    if was_stopped:
                        stopped = True
                        break

        stopped = stopped or self.stop_event.is_set()
        self.events.put(("done", success, failed, stopped))

    async def _process_account(
        self,
        session: aiohttp.ClientSession,
        index: int,
        total_accounts: int,
        token: str,
        message: str,
        delay: int,
        job: Dict[str, Any],
    ) -> Tuple[int, int, bool]:
        headers = token_headers(token)
        success = 0
        failed = 0

        self.events.put(
            (
                "status",
                f"Аккаунт {index} из {total_accounts}: авторизация...",
                INFO_COLOR,
            )
        )
        status, me, error, stopped = await self._api_json(
            session, "GET", f"{API_BASE}/users/@me", headers
        )
        if stopped:
            return success, failed, True
        if status != 200 or not isinstance(me, dict):
            self._thread_log(
                f"Аккаунт {index}: токен не подошёл — "
                f"{error or f'HTTP {status}'}",
                "err",
            )
            return 0, 1, False
        self_id = str(me.get("id", ""))
        is_bot_account = bool(me.get("bot"))
        username = str(me.get("username", "?") or "?")
        self._thread_log(
            f"Аккаунт {index}: @{username} — поиск целей...", "info"
        )

        status, raw_guilds, error, stopped = await self._api_json(
            session, "GET", f"{API_BASE}/users/@me/guilds", headers
        )
        if stopped:
            return success, failed, True
        guilds: List[Dict[str, Any]] = []
        if status == 200 and isinstance(raw_guilds, list):
            guilds = [g for g in raw_guilds if isinstance(g, dict)]
        else:
            self._thread_log(
                f"Аккаунт {index}: список серверов недоступен — "
                f"{error or f'HTTP {status}'}",
                "warn",
            )

        # Каналы серверов запрашиваются один раз и переиспользуются:
        # для рассылки по каналам и для поиска участников в истории.
        guild_channels: Dict[str, List[Dict[str, Any]]] = {}
        channels_error: Dict[str, str] = {}

        async def fetch_guild_channels(
            guild: Dict[str, Any],
        ) -> Tuple[Optional[List[Dict[str, Any]]], bool]:
            guild_id = str(guild.get("id", ""))
            guild_name = str(guild.get("name", guild_id))
            if guild_id in guild_channels:
                return guild_channels[guild_id], False
            if guild_id in channels_error:
                return None, False
            c_status, raw_channels, c_error, was_stopped = (
                await self._api_json(
                    session,
                    "GET",
                    f"{API_BASE}/guilds/{guild_id}/channels",
                    headers,
                )
            )
            if was_stopped:
                return None, True
            if c_status != 200 or not isinstance(raw_channels, list):
                channels_error[guild_id] = c_error or f"HTTP {c_status}"
                self._thread_log(
                    f"Аккаунт {index}: каналы «{guild_name}» недоступны — "
                    f"{channels_error[guild_id]}",
                    "warn",
                )
                return None, False
            valid = [ch for ch in raw_channels if isinstance(ch, dict)]
            guild_channels[guild_id] = valid
            return valid, False

        dm_actions: List[tuple] = []
        channel_actions: List[tuple] = []

        if job.get("dms"):
            recipients: Dict[str, str] = {}
            r_status, relations, r_error, stopped = await self._api_json(
                session, "GET", f"{API_BASE}/users/@me/relationships", headers
            )
            if stopped:
                return success, failed, True
            if r_status == 200 and isinstance(relations, list):
                for relation in relations:
                    if not isinstance(relation, dict):
                        continue
                    if relation.get("type") != 1:
                        continue
                    user = relation.get("user")
                    if not isinstance(user, dict):
                        continue
                    if user.get("bot"):
                        continue
                    uid = str(user.get("id", ""))
                    if uid and uid != self_id:
                        recipients[uid] = str(
                            user.get("username", "?") or "?"
                        )
            else:
                self._thread_log(
                    f"Аккаунт {index}: друзья недоступны — "
                    f"{r_error or f'HTTP {r_status}'}",
                    "warn",
                )

            members_blocked_reason: Optional[str] = None
            gateway_members: Dict[str, List[Dict[str, Any]]] = {}

            # Для пользовательских токенов REST /guilds/{id}/members закрыт
            # (403), поэтому участников серверов собираем через шлюз Discord.
            if not is_bot_account and guilds:
                gw_channels: Dict[str, List[Dict[str, Any]]] = {}
                for guild in guilds:
                    if self.stop_event.is_set():
                        return success, failed, True
                    raw_channels, stopped = await fetch_guild_channels(guild)
                    if stopped:
                        return success, failed, True
                    guild_id = str(guild.get("id", ""))
                    if raw_channels and guild_id:
                        gw_channels[guild_id] = raw_channels

                self.events.put(
                    (
                        "status",
                        f"Аккаунт {index}: сбор участников через шлюз Discord...",
                        INFO_COLOR,
                    )
                )
                gateway_members, gateway_error, gateway_stopped = (
                    await fetch_members_via_gateway(
                        token,
                        [str(g.get("id", "")) for g in guilds],
                        self.stop_event,
                        channels_by_guild=gw_channels,
                        on_status=lambda text: self.events.put(
                            ("status", f"Аккаунт {index}: {text}", INFO_COLOR)
                        ),
                        gateway_url=GATEWAY_URL,
                    )
                )
                if gateway_stopped:
                    return success, failed, True
                if gateway_error:
                    self._thread_log(
                        f"Аккаунт {index}: шлюз Discord недоступен — "
                        f"{gateway_error}. Недостающих участников беру "
                        "из истории каналов",
                        "warn",
                    )

            for guild in guilds:
                if self.stop_event.is_set():
                    return success, failed, True
                guild_id = str(guild.get("id", ""))
                guild_name = str(guild.get("name", guild_id))
                members_loaded = False

                if is_bot_account and members_blocked_reason is None:
                    after: Optional[str] = None
                    while True:
                        if self.stop_event.is_set():
                            return success, failed, True
                        params = {"limit": "1000"}
                        if after:
                            params["after"] = after
                        m_status, members, m_error, stopped = (
                            await self._api_json(
                                session,
                                "GET",
                                f"{API_BASE}/guilds/{guild_id}/members",
                                headers,
                                params=params,
                            )
                        )
                        if stopped:
                            return success, failed, True
                        if m_status != 200 or not isinstance(members, list):
                            members_blocked_reason = (
                                m_error or f"HTTP {m_status}"
                            )
                            self._thread_log(
                                f"Аккаунт {index}: список участников серверов "
                                f"закрыт — {members_blocked_reason}. "
                                "Беру участников из истории каналов",
                                "warn",
                            )
                            if m_status == 403:
                                self._thread_log(
                                    "Это токен бота: включите Server Members "
                                    "Intent в Developer Portal (Bot → "
                                    "Privileged Gateway Intents), чтобы "
                                    "получать полный список участников.",
                                    "muted",
                                )
                            break
                        members_loaded = True
                        last_id = ""
                        for member in members:
                            if not isinstance(member, dict):
                                continue
                            user = member.get("user")
                            if not isinstance(user, dict):
                                continue
                            uid = str(user.get("id", ""))
                            if not uid:
                                continue
                            last_id = uid
                            if uid == self_id or user.get("bot"):
                                continue
                            if uid not in recipients:
                                recipients[uid] = str(
                                    user.get("username", "?") or "?"
                                )
                        if (
                            len(members) < 1000
                            or not last_id
                            or last_id == after
                        ):
                            break
                        after = last_id

                if members_loaded:
                    continue

                if not is_bot_account:
                    gateway_users = gateway_members.get(guild_id)
                    if gateway_users:
                        before_gateway = len(recipients)
                        for user in gateway_users:
                            if not isinstance(user, dict):
                                continue
                            uid = str(user.get("id", ""))
                            if (
                                not uid
                                or uid == self_id
                                or user.get("bot")
                            ):
                                continue
                            if uid not in recipients:
                                recipients[uid] = str(
                                    user.get("username", "?") or "?"
                                )
                        found_gateway = len(recipients) - before_gateway
                        self._thread_log(
                            f"Аккаунт {index}: «{guild_name}» — через шлюз "
                            f"найдено участников: {found_gateway}",
                            "info",
                        )
                        continue
                    self._thread_log(
                        f"Аккаунт {index}: «{guild_name}» — через шлюз "
                        "участников не найдено, смотрю историю каналов",
                        "muted",
                    )

                # Резервный способ, если список участников недоступен:
                # собираем авторов последних сообщений из каналов сервера.
                self.events.put(
                    (
                        "status",
                        f"Аккаунт {index}: сбор участников «{guild_name}» "
                        "из истории каналов...",
                        INFO_COLOR,
                    )
                )
                raw_channels, stopped = await fetch_guild_channels(guild)
                if stopped:
                    return success, failed, True
                if not raw_channels:
                    continue

                before_harvest = len(recipients)
                history_errors = 0
                for channel in raw_channels:
                    if self.stop_event.is_set():
                        return success, failed, True
                    if channel.get("type") not in (0, 2, 5, 13):
                        continue
                    channel_id = str(channel.get("id", ""))
                    if not channel_id:
                        continue
                    before_id: Optional[str] = None
                    for _page in range(3):
                        if self.stop_event.is_set():
                            return success, failed, True
                        msg_params: Dict[str, str] = {"limit": "100"}
                        if before_id:
                            msg_params["before"] = before_id
                        h_status, messages, h_error, stopped = (
                            await self._api_json(
                                session,
                                "GET",
                                f"{API_BASE}/channels/{channel_id}/messages",
                                headers,
                                params=msg_params,
                            )
                        )
                        if stopped:
                            return success, failed, True
                        if h_status != 200 or not isinstance(messages, list):
                            history_errors += 1
                            break
                        last_message_id = ""
                        for msg in messages:
                            if not isinstance(msg, dict):
                                continue
                            msg_id = str(msg.get("id", ""))
                            if msg_id:
                                last_message_id = msg_id
                            author = msg.get("author")
                            if not isinstance(author, dict):
                                continue
                            uid = str(author.get("id", ""))
                            if (
                                not uid
                                or uid == self_id
                                or author.get("bot")
                            ):
                                continue
                            if uid not in recipients:
                                recipients[uid] = str(
                                    author.get("username", "?") or "?"
                                )
                        if (
                            len(messages) < 100
                            or not last_message_id
                            or last_message_id == before_id
                        ):
                            break
                        before_id = last_message_id

                found = len(recipients) - before_harvest
                if found:
                    self._thread_log(
                        f"Аккаунт {index}: «{guild_name}» — найдено "
                        f"участников в истории каналов: {found}",
                        "info",
                    )
                else:
                    self._thread_log(
                        f"Аккаунт {index}: «{guild_name}» — участников "
                        "в истории каналов не найдено",
                        "muted",
                    )
                if history_errors:
                    self._thread_log(
                        f"Аккаунт {index}: «{guild_name}» — история "
                        f"недоступна в каналах: {history_errors}",
                        "muted",
                    )

            dm_actions = [
                ("dm", uid, uname) for uid, uname in recipients.items()
            ]
            self._thread_log(
                f"Аккаунт {index}: получателей ЛС — {len(dm_actions)}",
                "info",
            )

        if job.get("channels"):
            channels: List[Tuple[str, str, str]] = []
            seen_channels = set()
            for guild in guilds:
                if self.stop_event.is_set():
                    return success, failed, True
                guild_name = str(guild.get("name", guild.get("id", "")))
                raw_channels, stopped = await fetch_guild_channels(guild)
                if stopped:
                    return success, failed, True
                if not raw_channels:
                    continue
                for channel in raw_channels:
                    if channel.get("type") not in (0, 2, 5, 13):
                        continue
                    channel_id = str(channel.get("id", ""))
                    if not channel_id or channel_id in seen_channels:
                        continue
                    seen_channels.add(channel_id)
                    channels.append(
                        (
                            guild_name,
                            str(channel.get("name", channel_id)),
                            channel_id,
                        )
                    )
            channel_actions = [
                ("channel", gname, cname, cid)
                for gname, cname, cid in channels
            ]
            self._thread_log(
                f"Аккаунт {index}: каналов для отправки — "
                f"{len(channel_actions)}",
                "info",
            )

        # Чередуем ЛС и каналы, чтобы оба типа целей гарантированно получали
        # сообщения, даже если один список длиннее другого.
        actions: List[tuple] = []
        max_len = max(len(dm_actions), len(channel_actions))
        for pos in range(max_len):
            if pos < len(dm_actions):
                actions.append(dm_actions[pos])
            if pos < len(channel_actions):
                actions.append(channel_actions[pos])

        if not actions:
            self._thread_log(f"Аккаунт {index}: цели не найдены", "warn")
            return success, failed, False

        total_actions = len(actions)
        for action_index, action in enumerate(actions, start=1):
            if self.stop_event.is_set():
                return success, failed, True
            ok = False
            if action[0] == "dm":
                _, uid, uname = action
                self.events.put(
                    (
                        "status",
                        f"Аккаунт {index}/{total_accounts}: ЛС @{uname} "
                        f"({action_index}/{total_actions})",
                        INFO_COLOR,
                    )
                )
                channel_id, dm_error, stopped = await self._open_dm(
                    session, uid, headers
                )
                if stopped:
                    return success, failed, True
                if not channel_id:
                    failed += 1
                    self._thread_log(
                        f"ЛС @{uname}: не удалось открыть — {dm_error}",
                        "err",
                    )
                    continue
                ok, send_error, stopped = await self._send_one(
                    session,
                    index,
                    f"{API_BASE}/channels/{channel_id}/messages",
                    token,
                    message,
                )
                if stopped:
                    return success, failed, True
                if ok:
                    success += 1
                    self._thread_log(
                        f"ЛС @{uname}: сообщение отправлено", "ok"
                    )
                else:
                    failed += 1
                    self._thread_log(
                        f"ЛС @{uname}: ошибка — {send_error}", "err"
                    )
            else:
                _, guild_name, channel_name, channel_id = action
                self.events.put(
                    (
                        "status",
                        f"Аккаунт {index}/{total_accounts}: "
                        f"#{channel_name} ({action_index}/{total_actions})",
                        INFO_COLOR,
                    )
                )
                ok, send_error, stopped = await self._send_one(
                    session,
                    index,
                    f"{API_BASE}/channels/{channel_id}/messages",
                    token,
                    message,
                )
                if stopped:
                    return success, failed, True
                if ok:
                    success += 1
                    self._thread_log(
                        f"#{channel_name} ({guild_name}): "
                        "сообщение отправлено",
                        "ok",
                    )
                else:
                    failed += 1
                    self._thread_log(
                        f"#{channel_name} ({guild_name}): "
                        f"ошибка — {send_error}",
                        "err",
                    )
            if (
                ok
                and action_index < total_actions
                and not self.stop_event.is_set()
            ):
                self.events.put(
                    ("status", f"Пауза {delay} сек...", MUTED)
                )
                await self._sleep_stoppable(float(delay))

        return success, failed, False

    def run(self) -> None:
        self.root.mainloop()


def main() -> int:
    try:
        app = DiscordMultiSenderApp()
    except Exception:
        crash_log = Path(__file__).resolve().parent / "gui_error.log"
        try:
            crash_log.write_text(traceback.format_exc(), encoding="utf-8")
        except OSError:
            pass
        raise
    app.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
