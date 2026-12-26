#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Асинхронная массовая отправка сообщений в Discord.

Режимы:
  * каналы по токену аккаунта (вручную или автоматически по всем серверам);
  * личные сообщения по токену (друзья, участники серверов, явные ID);
  * вебхуки.

Каждый канал/вебхук обслуживается отдельным воркером; личные сообщения
разбираются пулом воркеров из очереди. 429 обрабатывается по retry_after,
сетевые ошибки — с экспоненциальной паузой.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import re
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

try:
    import aiohttp
except ImportError:
    raise SystemExit("не установлен aiohttp: выполните pip install aiohttp")

API_BASE = "https://discord.com/api/v10"
MAX_CONTENT = 2000
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_CONFIG = SCRIPT_DIR / "config.json"
DEFAULT_MESSAGES = SCRIPT_DIR / "messages.txt"


@dataclass
class Target:
    label: str
    url: str
    headers: Dict[str, str]


@dataclass
class DmJob:
    token_index: int
    token: str
    user_id: str
    username: str = ""


@dataclass
class Config:
    tokens: List[str]
    channels: List[str]
    webhooks: List[str]
    messages: List[str]
    delay: float = 2.0
    jitter: float = 0.0
    proxy: Optional[str] = None
    random_order: bool = True
    limit: int = 0
    auto_channels: bool = False
    auto_dm: bool = False
    dm_count: int = 1
    dm_concurrency: int = 3
    dm_limit: int = 0
    guild_ids: List[str] = field(default_factory=list)
    user_ids: List[str] = field(default_factory=list)
    skip_bots: bool = True


def log(text: str) -> None:
    print(f"{time.strftime('%H:%M:%S')}  {text}", flush=True)


def token_headers(token: str) -> Dict[str, str]:
    return {"Authorization": token, "User-Agent": USER_AGENT}


async def read_retry_after(response: aiohttp.ClientResponse) -> float:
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
    return min(max(0.05, wait), 60.0) + 0.25


async def api_request(
    session: aiohttp.ClientSession,
    method: str,
    url: str,
    headers: Dict[str, str],
    *,
    json_body: Optional[Dict[str, Any]] = None,
    params: Optional[Dict[str, str]] = None,
    proxy: Optional[str] = None,
    max_retries: int = 3,
) -> Tuple[int, Any]:
    retries = 0
    while True:
        try:
            async with session.request(
                method,
                url,
                headers=headers,
                json=json_body,
                params=params,
                proxy=proxy,
            ) as response:
                if response.status == 429:
                    wait = await read_retry_after(response)
                    log(f"429 на {url}, пауза {wait:.2f}s")
                    await asyncio.sleep(wait)
                    continue
                text = await response.text()
                if 200 <= response.status < 300:
                    if not text:
                        return response.status, None
                    try:
                        return response.status, json.loads(text)
                    except json.JSONDecodeError:
                        return response.status, text
                if response.status >= 500 and retries < max_retries:
                    retries += 1
                    await asyncio.sleep(min(10.0, 1.0 * retries))
                    continue
                snippet = " ".join(text.split())[:200]
                return response.status, snippet
        except asyncio.CancelledError:
            raise
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
            if retries < max_retries:
                retries += 1
                await asyncio.sleep(min(10.0, 1.0 * retries))
                continue
            return 0, f"{type(exc).__name__}: {exc}"


def build_targets(cfg: Config) -> List[Target]:
    targets: List[Target] = []
    for token_index, token in enumerate(cfg.tokens, start=1):
        for channel in cfg.channels:
            targets.append(
                Target(
                    label=f"token#{token_index}->{channel}",
                    url=f"{API_BASE}/channels/{channel}/messages",
                    headers=token_headers(token),
                )
            )
    for index, url in enumerate(cfg.webhooks, start=1):
        targets.append(
            Target(
                label=f"webhook#{index}",
                url=url,
                headers={"User-Agent": USER_AGENT},
            )
        )
    return targets


async def discover_targets(
    session: aiohttp.ClientSession,
    cfg: Config,
    manual_targets: List[Target],
) -> Tuple[List[Target], List[DmJob]]:
    targets: List[Target] = []
    jobs: List[DmJob] = []
    if not cfg.tokens:
        return targets, jobs

    seen_channels = {
        (target.headers.get("Authorization"), target.url)
        for target in manual_targets
    }

    for token_index, token in enumerate(cfg.tokens, start=1):
        headers = token_headers(token)
        self_id = ""
        guilds: List[Dict[str, Any]] = []

        if cfg.auto_channels or cfg.auto_dm:
            status, me = await api_request(
                session, "GET", f"{API_BASE}/users/@me", headers,
                proxy=cfg.proxy,
            )
            if status != 200 or not isinstance(me, dict):
                log(
                    f"[token#{token_index}] профиль недоступен "
                    f"(HTTP {status}): {str(me)[:160]} — токен пропущен"
                )
                continue
            self_id = str(me.get("id", ""))
            log(
                f"[token#{token_index}] аккаунт: "
                f"{me.get('username', '?')} ({self_id})"
            )

            status, raw_guilds = await api_request(
                session, "GET", f"{API_BASE}/users/@me/guilds", headers,
                proxy=cfg.proxy,
            )
            if status == 200 and isinstance(raw_guilds, list):
                guilds = [
                    item for item in raw_guilds if isinstance(item, dict)
                ]
                if cfg.guild_ids:
                    allowed = set(cfg.guild_ids)
                    guilds = [
                        item for item in guilds
                        if str(item.get("id", "")) in allowed
                    ]
            else:
                log(
                    f"[token#{token_index}] список серверов недоступен "
                    f"(HTTP {status}): {str(raw_guilds)[:160]}"
                )

        if cfg.auto_channels:
            added = 0
            for guild in guilds:
                guild_id = str(guild.get("id", ""))
                guild_name = str(guild.get("name", guild_id))
                status, raw_channels = await api_request(
                    session,
                    "GET",
                    f"{API_BASE}/guilds/{guild_id}/channels",
                    headers,
                    proxy=cfg.proxy,
                )
                if status != 200 or not isinstance(raw_channels, list):
                    log(
                        f"[token#{token_index}] каналы сервера "
                        f"{guild_name} недоступны (HTTP {status})"
                    )
                    continue
                for channel in raw_channels:
                    if not isinstance(channel, dict):
                        continue
                    if channel.get("type") not in (0, 2, 5, 13):
                        continue
                    channel_id = str(channel.get("id", ""))
                    if not channel_id:
                        continue
                    url = f"{API_BASE}/channels/{channel_id}/messages"
                    if (token, url) in seen_channels:
                        continue
                    seen_channels.add((token, url))
                    channel_name = channel.get("name", channel_id)
                    targets.append(
                        Target(
                            label=(
                                f"token#{token_index}->"
                                f"{guild_name}/{channel_name}"
                            ),
                            url=url,
                            headers=dict(headers),
                        )
                    )
                    added += 1
            log(f"[token#{token_index}] найдено каналов: {added}")

        recipients: Dict[str, Dict[str, Any]] = {}
        if cfg.auto_dm:
            status, relations = await api_request(
                session,
                "GET",
                f"{API_BASE}/users/@me/relationships",
                headers,
                proxy=cfg.proxy,
            )
            if status == 200 and isinstance(relations, list):
                for relation in relations:
                    if not isinstance(relation, dict):
                        continue
                    if relation.get("type") != 1:
                        continue
                    user = relation.get("user")
                    if not isinstance(user, dict):
                        continue
                    if cfg.skip_bots and user.get("bot"):
                        continue
                    uid = str(user.get("id", ""))
                    if uid and uid != self_id:
                        recipients[uid] = user
            else:
                log(
                    f"[token#{token_index}] список друзей недоступен "
                    f"(HTTP {status}), беру участников серверов"
                )

            for guild in guilds:
                guild_id = str(guild.get("id", ""))
                guild_name = str(guild.get("name", guild_id))
                after: Optional[str] = None
                while True:
                    if cfg.dm_limit and len(recipients) >= cfg.dm_limit:
                        break
                    params = {"limit": "1000"}
                    if after:
                        params["after"] = after
                    status, members = await api_request(
                        session,
                        "GET",
                        f"{API_BASE}/guilds/{guild_id}/members",
                        headers,
                        params=params,
                        proxy=cfg.proxy,
                    )
                    if status != 200 or not isinstance(members, list):
                        log(
                            f"[token#{token_index}] участники {guild_name} "
                            f"недоступны (HTTP {status}): "
                            f"{str(members)[:120]}"
                        )
                        break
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
                        if uid == self_id:
                            continue
                        if cfg.skip_bots and user.get("bot"):
                            continue
                        if (
                            cfg.dm_limit
                            and uid not in recipients
                            and len(recipients) >= cfg.dm_limit
                        ):
                            continue
                        if uid not in recipients:
                            recipients[uid] = user
                    if len(members) < 1000 or not last_id or last_id == after:
                        break
                    after = last_id

        for uid in cfg.user_ids:
            if uid and uid != self_id:
                recipients.setdefault(uid, {"id": uid, "username": ""})

        for uid, user in recipients.items():
            jobs.append(
                DmJob(
                    token_index=token_index,
                    token=token,
                    user_id=uid,
                    username=str(user.get("username", "") or ""),
                )
            )
        if cfg.auto_dm or cfg.user_ids:
            log(
                f"[token#{token_index}] получателей ЛС: {len(recipients)}"
            )

    return targets, jobs


class Spammer:
    def __init__(self, cfg: Config, targets: List[Target]) -> None:
        self.cfg = cfg
        self.targets = targets
        self.stop = asyncio.Event()
        self.sent = 0
        self.failed = 0
        self.attempted = 0
        self.started = time.monotonic()

    async def _sleep(self, seconds: float) -> None:
        if seconds <= 0 or self.stop.is_set():
            return
        try:
            await asyncio.wait_for(self.stop.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass

    def _limit_reached(self) -> bool:
        if self.cfg.limit and self.attempted >= self.cfg.limit:
            self.stop.set()
            return True
        return False

    async def _send(
        self, session: aiohttp.ClientSession, target: Target, content: str
    ) -> Tuple[str, Optional[str]]:
        payload = {"content": content, "allowed_mentions": {"parse": []}}
        while not self.stop.is_set():
            try:
                async with session.post(
                    target.url,
                    json=payload,
                    headers=target.headers,
                    proxy=self.cfg.proxy or None,
                ) as response:
                    if response.status == 429:
                        wait = await read_retry_after(response)
                        log(f"[{target.label}] 429, пауза {wait:.2f}s")
                        await self._sleep(wait)
                        continue
                    body = await response.text()
                    if 200 <= response.status < 300:
                        return "ok", None
                    snippet = " ".join(body.split())[:200]
                    error = f"HTTP {response.status}: {snippet}"
                    if response.status in (401, 403, 404):
                        return "fatal", error
                    return "retry", error
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                return "retry", f"{type(exc).__name__}: {exc}"
        return "retry", "остановлено"

    async def worker(
        self, session: aiohttp.ClientSession, target: Target, rng: random.Random
    ) -> None:
        sent = 0
        failed = 0
        index = 0
        try:
            while not self.stop.is_set():
                if self._limit_reached():
                    break
                self.attempted += 1
                if self.cfg.random_order:
                    content = rng.choice(self.cfg.messages)
                else:
                    content = self.cfg.messages[index % len(self.cfg.messages)]
                    index += 1
                result, error = await self._send(session, target, content)
                if result == "ok":
                    sent += 1
                    self.sent += 1
                elif result == "fatal":
                    failed += 1
                    self.failed += 1
                    log(
                        f"[{target.label}] недоступно: {error} — "
                        "воркер остановлен"
                    )
                    break
                else:
                    if self.stop.is_set():
                        break
                    failed += 1
                    self.failed += 1
                    log(f"[{target.label}] ошибка: {error}")
                    lag = min(
                        30.0,
                        max(1.0, self.cfg.delay) * (2 ** min(failed, 5)),
                    )
                    await self._sleep(lag)
                    continue
                pause = self.cfg.delay + rng.uniform(
                    -self.cfg.jitter, self.cfg.jitter
                )
                await self._sleep(max(0.0, pause))
        except asyncio.CancelledError:
            raise
        finally:
            log(
                f"[{target.label}] завершено: "
                f"отправлено {sent}, ошибок {failed}"
            )

    async def _open_dm(
        self, session: aiohttp.ClientSession, job: DmJob
    ) -> Tuple[Optional[str], Optional[str]]:
        headers = token_headers(job.token)
        while not self.stop.is_set():
            try:
                async with session.post(
                    f"{API_BASE}/users/@me/channels",
                    json={"recipient_id": job.user_id},
                    headers=headers,
                    proxy=self.cfg.proxy or None,
                ) as response:
                    if response.status == 429:
                        wait = await read_retry_after(response)
                        log(f"[ЛС {job.user_id}] 429, пауза {wait:.2f}s")
                        await self._sleep(wait)
                        continue
                    body = await response.text()
                    if 200 <= response.status < 300:
                        try:
                            data = json.loads(body)
                        except json.JSONDecodeError:
                            return None, "некорректный ответ при открытии ЛС"
                        channel_id = (
                            str(data.get("id", ""))
                            if isinstance(data, dict)
                            else ""
                        )
                        if channel_id:
                            return channel_id, None
                        return None, "в ответе нет id канала"
                    snippet = " ".join(body.split())[:200]
                    return None, f"HTTP {response.status}: {snippet}"
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                return None, f"{type(exc).__name__}: {exc}"
        return None, "остановлено"

    async def dm_worker(
        self,
        session: aiohttp.ClientSession,
        queue: asyncio.Queue,
        rng: random.Random,
    ) -> None:
        sent = 0
        failed = 0
        dialogs = 0
        index = 0
        try:
            while not self.stop.is_set():
                if self._limit_reached():
                    break
                job = await queue.get()
                if job is None:
                    break
                if self.stop.is_set():
                    break
                who = f"@{job.username}" if job.username else job.user_id
                label = f"ЛС token#{job.token_index}->{who}"
                channel_id, error = await self._open_dm(session, job)
                if self.stop.is_set():
                    break
                if not channel_id:
                    failed += 1
                    self.failed += 1
                    log(f"[{label}] не открыть ЛС: {error}")
                    await self._sleep(0.3)
                    continue
                dialogs += 1
                target = Target(
                    label=label,
                    url=f"{API_BASE}/channels/{channel_id}/messages",
                    headers=token_headers(job.token),
                )
                for _ in range(max(1, self.cfg.dm_count)):
                    if self.stop.is_set() or self._limit_reached():
                        break
                    self.attempted += 1
                    if self.cfg.random_order:
                        content = rng.choice(self.cfg.messages)
                    else:
                        content = self.cfg.messages[index % len(self.cfg.messages)]
                        index += 1
                    result, err = await self._send(session, target, content)
                    if result == "ok":
                        sent += 1
                        self.sent += 1
                    else:
                        if self.stop.is_set():
                            break
                        failed += 1
                        self.failed += 1
                        log(f"[{label}] ошибка: {err}")
                        if result == "fatal":
                            break
                        lag = min(30.0, max(1.0, self.cfg.delay) * 2)
                        await self._sleep(lag)
                        continue
                    pause = self.cfg.delay + rng.uniform(
                        -self.cfg.jitter, self.cfg.jitter
                    )
                    await self._sleep(max(0.0, pause))
        except asyncio.CancelledError:
            raise
        finally:
            log(
                f"[ЛС-воркер] завершено: диалогов {dialogs}, "
                f"отправлено {sent}, ошибок {failed}"
            )

    async def reporter(self) -> None:
        while not self.stop.is_set():
            await self._sleep(5.0)
            if self.stop.is_set():
                break
            elapsed = max(0.001, time.monotonic() - self.started)
            rate = self.sent / elapsed
            log(
                f"статистика: отправлено {self.sent}, ошибок {self.failed}, "
                f"{rate:.2f} msg/s"
            )


async def supervised(coro: Any, label: str) -> None:
    try:
        await coro
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        log(f"[{label}] воркер упал: {type(exc).__name__}: {exc}")


async def run(cfg: Config) -> None:
    spammer = Spammer(cfg, [])
    log(
        f"сообщений в пуле: {len(cfg.messages)}, "
        f"задержка: {cfg.delay:.2f}s ± {cfg.jitter:.2f}s"
        + (f", лимит: {cfg.limit}" if cfg.limit else "")
        + (", прокси включён" if cfg.proxy else "")
    )
    connector = aiohttp.TCPConnector(limit=0)
    timeout = aiohttp.ClientTimeout(total=30)
    try:
        async with aiohttp.ClientSession(
            connector=connector, timeout=timeout
        ) as session:
            manual_targets = build_targets(cfg)
            auto_targets: List[Target] = []
            dm_jobs: List[DmJob] = []
            if cfg.tokens and (
                cfg.auto_channels or cfg.auto_dm or cfg.user_ids
            ):
                log("поиск каналов и получателей...")
                auto_targets, dm_jobs = await discover_targets(
                    session, cfg, manual_targets
                )
            targets = manual_targets + auto_targets
            spammer.targets = targets
            log(
                f"целей-каналов/вебхуков: {len(targets)}, "
                f"получателей ЛС: {len(dm_jobs)}"
            )
            if not targets and not dm_jobs:
                log("цели не найдены — нечего отправлять")
                return

            tasks: List[asyncio.Task] = []
            for target in targets:
                tasks.append(
                    asyncio.create_task(
                        supervised(
                            spammer.worker(session, target, random.Random()),
                            target.label,
                        )
                    )
                )
            if dm_jobs:
                queue: asyncio.Queue = asyncio.Queue()
                for job in dm_jobs:
                    queue.put_nowait(job)
                workers_count = max(
                    1, min(cfg.dm_concurrency, len(dm_jobs))
                )
                for _ in range(workers_count):
                    queue.put_nowait(None)
                for number in range(workers_count):
                    tasks.append(
                        asyncio.create_task(
                            supervised(
                                spammer.dm_worker(
                                    session, queue, random.Random()
                                ),
                                f"ЛС-воркер#{number + 1}",
                            )
                        )
                    )
            reporter_task = asyncio.create_task(spammer.reporter())
            try:
                await asyncio.gather(*tasks)
            finally:
                spammer.stop.set()
                for task in tasks + [reporter_task]:
                    task.cancel()
                await asyncio.gather(
                    *tasks, reporter_task, return_exceptions=True
                )
    finally:
        elapsed = time.monotonic() - spammer.started
        log(
            f"итог: отправлено {spammer.sent}, ошибок {spammer.failed}, "
            f"попыток {spammer.attempted}, время {elapsed:.1f}s"
        )


def _as_list(value: Any, name: str) -> List[str]:
    if value is None:
        return []
    if isinstance(value, (str, int)):
        return [str(value)]
    if not isinstance(value, list):
        raise SystemExit(f"поле '{name}' должно быть списком")
    return [str(item) for item in value]


def make_config(args: argparse.Namespace) -> Config:
    data: Dict[str, Any] = {}
    if args.config:
        try:
            with open(args.config, "r", encoding="utf-8-sig") as handle:
                data = json.load(handle)
        except OSError as exc:
            raise SystemExit(f"не удалось прочитать конфиг {args.config}: {exc}")
        except json.JSONDecodeError as exc:
            raise SystemExit(f"ошибка JSON в {args.config}: {exc}")
        if not isinstance(data, dict):
            raise SystemExit("конфиг должен быть JSON-объектом")

    tokens = args.token if args.token else _as_list(data.get("tokens"), "tokens")
    channels = (
        args.channel if args.channel else _as_list(data.get("channels"), "channels")
    )
    webhooks = (
        args.webhook if args.webhook else _as_list(data.get("webhooks"), "webhooks")
    )
    messages = (
        args.message if args.message else _as_list(data.get("messages"), "messages")
    )

    if args.messages_file:
        try:
            with open(args.messages_file, "r", encoding="utf-8-sig") as handle:
                messages = [
                    line.rstrip("\r\n") for line in handle if line.strip()
                ]
        except OSError as exc:
            raise SystemExit(f"не удалось прочитать файл сообщений: {exc}")

    tokens = [token.strip() for token in tokens if token and token.strip()]
    channels = [str(channel).strip() for channel in channels if str(channel).strip()]
    webhooks = [url.strip() for url in webhooks if url and url.strip()]
    messages = [message for message in messages if message and message.strip()]

    try:
        delay = (
            args.delay
            if args.delay is not None
            else float(data.get("delay", 2.0))
        )
        jitter = (
            args.jitter
            if args.jitter is not None
            else float(data.get("jitter", 0.0))
        )
        limit = (
            args.limit
            if args.limit is not None
            else int(data.get("limit", 0))
        )
        dm_count = (
            args.dm_count
            if args.dm_count is not None
            else int(data.get("dm_count", 1))
        )
        dm_concurrency = (
            args.dm_concurrency
            if args.dm_concurrency is not None
            else int(data.get("dm_concurrency", 3))
        )
        dm_limit = (
            args.dm_limit
            if args.dm_limit is not None
            else int(data.get("dm_limit", 0))
        )
    except (TypeError, ValueError):
        raise SystemExit(
            "delay, jitter, limit, dm_count, dm_concurrency и dm_limit "
            "должны быть числами"
        )

    if delay < 0 or jitter < 0:
        raise SystemExit("delay и jitter не могут быть отрицательными")
    if limit < 0:
        raise SystemExit("limit не может быть отрицательным")
    if dm_count < 1:
        raise SystemExit("dm_count должен быть не меньше 1")
    if dm_concurrency < 1:
        raise SystemExit("dm_concurrency должен быть не меньше 1")
    if dm_limit < 0:
        raise SystemExit("dm_limit не может быть отрицательным")

    auto_channels = bool(
        args.auto_channels or data.get("auto_channels", False)
    )
    auto_dm = bool(args.auto_dm or data.get("auto_dm", False))
    skip_bots = False if args.include_bots else bool(data.get("skip_bots", True))
    random_order = False if args.no_random else bool(data.get("random", True))

    guild_ids = (
        args.guild if args.guild else _as_list(data.get("guild_ids"), "guild_ids")
    )
    user_ids = (
        args.user if args.user else _as_list(data.get("user_ids"), "user_ids")
    )
    guild_ids = [item.strip() for item in guild_ids if item and item.strip()]
    user_ids = [item.strip() for item in user_ids if item and item.strip()]

    proxy = args.proxy if args.proxy is not None else data.get("proxy")
    if proxy in ("", None):
        proxy = None
    if proxy is not None and not isinstance(proxy, str):
        raise SystemExit("proxy должен быть строкой или null")

    if not messages:
        raise SystemExit(
            "нет сообщений: задайте messages в конфиге, --message или --messages-file"
        )
    for number, message in enumerate(messages, start=1):
        if len(message) > MAX_CONTENT:
            raise SystemExit(
                f"сообщение #{number} длиннее {MAX_CONTENT} символов ({len(message)})"
            )

    if (auto_channels or auto_dm or user_ids) and not tokens:
        raise SystemExit("auto_channels, auto_dm и user_ids требуют tokens")
    if channels and not tokens:
        raise SystemExit("указаны channels, но нет tokens")
    if not tokens and not webhooks:
        raise SystemExit(
            "нет целей: нужны tokens (с channels/auto_channels/auto_dm/user_ids) "
            "или webhooks"
        )
    if tokens and not (channels or auto_channels or auto_dm or user_ids):
        raise SystemExit(
            "у токена не заданы цели: укажите channels, user_ids "
            "или включите auto_channels / auto_dm"
        )
    for url in webhooks:
        if not url.startswith(("http://", "https://")):
            raise SystemExit(f"некорректный URL вебхука: {url}")

    return Config(
        tokens=tokens,
        channels=channels,
        webhooks=webhooks,
        messages=messages,
        delay=delay,
        jitter=jitter,
        proxy=proxy,
        random_order=random_order,
        limit=limit,
        auto_channels=auto_channels,
        auto_dm=auto_dm,
        dm_count=dm_count,
        dm_concurrency=dm_concurrency,
        dm_limit=dm_limit,
        guild_ids=guild_ids,
        user_ids=user_ids,
        skip_bots=skip_bots,
    )


def ask(prompt: str, default: Optional[str] = None) -> str:
    suffix = f" [{default}]" if default is not None else ""
    while True:
        value = input(f"{prompt}{suffix}: ").strip()
        if value:
            return value
        if default is not None:
            return default
        log("нужно ввести значение")


def ask_yes_no(prompt: str, default: bool = True) -> bool:
    default_text = "д" if default else "н"
    while True:
        value = input(f"{prompt} [{default_text}]: ").strip().lower()
        if not value:
            return default
        if value in ("д", "да", "y", "yes", "1"):
            return True
        if value in ("н", "нет", "n", "no", "0"):
            return False
        log("ответьте 'д' или 'н'")


def ask_number(prompt: str, default: str, integer: bool = False) -> float:
    while True:
        value = ask(prompt, default)
        try:
            number = int(value) if integer else float(value)
        except ValueError:
            log("нужно число")
            continue
        if number < 0:
            log("число не может быть отрицательным")
            continue
        return number


def _split_list(raw: str) -> List[str]:
    return [item for item in re.split(r"[,\s]+", raw.strip()) if item]


def interactive_setup(
    parser: argparse.ArgumentParser, offer_saved: bool = True
) -> Config:
    if offer_saved and DEFAULT_CONFIG.exists():
        try:
            saved_args = ["--config", str(DEFAULT_CONFIG)]
            if DEFAULT_MESSAGES.exists():
                saved_args += ["--messages-file", str(DEFAULT_MESSAGES)]
            saved = make_config(parser.parse_args(saved_args))
        except SystemExit as exc:
            log(f"config.json не подходит: {exc}")
        else:
            if ask_yes_no("Запустить с сохранёнными настройками?", True):
                return saved

    tokens: List[str] = []
    channels: List[str] = []
    webhooks: List[str] = []
    auto_channels = False
    auto_dm = False
    guild_ids: List[str] = []
    user_ids: List[str] = []
    dm_count = 1
    dm_concurrency = 3
    dm_limit = 0
    skip_bots = True

    log("Что рассылать?")
    log("  1 — автоматически по всем каналам серверов и в ЛС (токен)")
    log("  2 — автоматически только по каналам серверов (токен)")
    log("  3 — автоматически только в ЛС: друзья и участники серверов (токен)")
    log("  4 — вручную: токен + ID каналов и/или ID пользователей")
    log("  5 — вебхуки")
    while True:
        mode = ask("Выбор", "1")
        if mode in ("1", "2", "3", "4", "5"):
            break
        log("введите число от 1 до 5")

    if mode == "5":
        while True:
            webhooks = _split_list(
                ask("URL вебхуков через запятую или пробел")
            )
            if webhooks and all(
                url.startswith(("http://", "https://")) for url in webhooks
            ):
                break
            log("нужны URL, начинающиеся с http:// или https://")
    else:
        tokens = [
            token.strip()
            for token in ask(
                "Токен аккаунта (несколько — через запятую; бот: Bot <токен>)"
            ).split(",")
            if token.strip()
        ]
        if mode in ("1", "2", "3"):
            auto_channels = mode in ("1", "2")
            auto_dm = mode in ("1", "3")
            while True:
                raw_guilds = ask(
                    "ID серверов через запятую/пробел (Enter — все серверы)",
                    "",
                )
                guild_ids = _split_list(raw_guilds) if raw_guilds else []
                if not guild_ids or all(item.isdigit() for item in guild_ids):
                    break
                log("ID серверов должны состоять из цифр")
            if auto_dm:
                dm_count = int(
                    ask_number("Сообщений одному получателю", "1", integer=True)
                )
                if dm_count < 1:
                    dm_count = 1
                dm_concurrency = int(
                    ask_number("Параллельных ЛС-воркеров", "3", integer=True)
                )
                if dm_concurrency < 1:
                    dm_concurrency = 1
                dm_limit = int(
                    ask_number(
                        "Максимум получателей на токен (0 — все)", "0",
                        integer=True,
                    )
                )
                skip_bots = ask_yes_no("Не писать ботам?", True)
        else:
            while True:
                while True:
                    channels = _split_list(
                        ask(
                            "ID каналов через запятую/пробел "
                            "(Enter — без каналов)",
                            "",
                        )
                    )
                    if not channels or all(
                        item.isdigit() for item in channels
                    ):
                        break
                    log("ID каналов должны состоять из цифр")
                while True:
                    raw_users = ask(
                        "ID пользователей для ЛС через запятую/пробел "
                        "(Enter — без ЛС)",
                        "",
                    )
                    user_ids = _split_list(raw_users) if raw_users else []
                    if not user_ids or all(
                        item.isdigit() for item in user_ids
                    ):
                        break
                    log("ID пользователей должны состоять из цифр")
                if channels or user_ids:
                    break
                log("нужен хотя бы один канал или пользователь")

    messages: List[str] = []
    if DEFAULT_MESSAGES.exists():
        if ask_yes_no(
            f"Использовать сообщения из {DEFAULT_MESSAGES.name}?", True
        ):
            with open(DEFAULT_MESSAGES, "r", encoding="utf-8-sig") as handle:
                messages = [
                    line.rstrip("\r\n") for line in handle if line.strip()
                ]
            if not messages:
                log(f"{DEFAULT_MESSAGES.name} пуст — введите сообщения вручную")
    if not messages:
        log("Введите сообщения по одному в строке, пустая строка — завершить:")
        while True:
            try:
                line = input("> ").rstrip("\r\n")
            except EOFError:
                if messages:
                    break
                raise
            if not line.strip():
                if messages:
                    break
                log("нужно хотя бы одно сообщение")
                continue
            messages.append(line)

    delay = float(ask_number("Задержка между сообщениями, сек", "2.0"))
    jitter = float(ask_number("Разброс задержки ±сек", "0.0"))
    limit = int(ask_number("Лимит отправок (0 — без лимита)", "0", integer=True))
    proxy_raw = ask("Прокси (Enter — без прокси)", "")
    proxy = proxy_raw or None
    random_order = ask_yes_no("Случайный порядок сообщений?", True)

    raw = {
        "tokens": tokens,
        "channels": channels,
        "webhooks": webhooks,
        "messages": messages,
        "delay": delay,
        "jitter": jitter,
        "proxy": proxy,
        "random": random_order,
        "limit": limit,
        "auto_channels": auto_channels,
        "auto_dm": auto_dm,
        "dm_count": dm_count,
        "dm_concurrency": dm_concurrency,
        "dm_limit": dm_limit,
        "guild_ids": guild_ids,
        "user_ids": user_ids,
        "skip_bots": skip_bots,
    }
    try:
        DEFAULT_CONFIG.write_text(
            json.dumps(raw, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        log(f"настройки сохранены в {DEFAULT_CONFIG.name}")
    except OSError as exc:
        log(f"не удалось сохранить {DEFAULT_CONFIG.name}: {exc}")
    try:
        DEFAULT_MESSAGES.write_text(
            "\n".join(messages) + "\n", encoding="utf-8"
        )
        log(f"сообщения сохранены в {DEFAULT_MESSAGES.name}")
    except OSError as exc:
        log(f"не удалось сохранить {DEFAULT_MESSAGES.name}: {exc}")
    return make_config(parser.parse_args(["--config", str(DEFAULT_CONFIG)]))


def load_menu_config(
    parser: argparse.ArgumentParser,
) -> Tuple[Optional[Config], Optional[str]]:
    if not DEFAULT_CONFIG.exists():
        return None, "config.json не найден"
    args = ["--config", str(DEFAULT_CONFIG)]
    if DEFAULT_MESSAGES.exists():
        args += ["--messages-file", str(DEFAULT_MESSAGES)]
    try:
        cfg = make_config(parser.parse_args(args))
    except SystemExit as exc:
        return None, str(exc)
    return cfg, None


def show_settings(cfg: Config) -> None:
    def yes_no(value: bool) -> str:
        return "да" if value else "нет"

    print("-" * 52)
    print(f"Токенов: {len(cfg.tokens)} (скрыты)")
    print(f"Ручные каналы: {', '.join(cfg.channels) or '—'}")
    print(f"Вебхуки: {len(cfg.webhooks)}")
    print(f"Автопоиск каналов: {yes_no(cfg.auto_channels)}")
    print(f"Автопоиск ЛС: {yes_no(cfg.auto_dm)}")
    print(f"ID серверов: {', '.join(cfg.guild_ids) or 'все'}")
    print(f"ID пользователей для ЛС: {', '.join(cfg.user_ids) or '—'}")
    print(f"Сообщений: {len(cfg.messages)}")
    print(f"Сообщений одному в ЛС: {cfg.dm_count}")
    print(f"Параллельных ЛС-воркеров: {cfg.dm_concurrency}")
    print(f"Лимит получателей ЛС: {cfg.dm_limit or 'без лимита'}")
    print(f"Не писать ботам: {yes_no(cfg.skip_bots)}")
    print(f"Задержка: {cfg.delay:.2f} ± {cfg.jitter:.2f} сек")
    print(f"Общий лимит отправок: {cfg.limit or 'без лимита'}")
    print(f"Прокси: {'задан' if cfg.proxy else 'нет'}")
    print(f"Случайный порядок сообщений: {yes_no(cfg.random_order)}")
    print("-" * 52)


def edit_messages() -> None:
    if not DEFAULT_MESSAGES.exists():
        try:
            DEFAULT_MESSAGES.write_text("", encoding="utf-8")
        except OSError as exc:
            log(f"не удалось создать {DEFAULT_MESSAGES.name}: {exc}")
            return
    log(f"открываю {DEFAULT_MESSAGES.name} в Блокноте...")
    try:
        subprocess.run(["notepad.exe", str(DEFAULT_MESSAGES)], check=False)
    except OSError as exc:
        log(f"не удалось запустить Блокнот: {exc}")
        return
    try:
        with open(DEFAULT_MESSAGES, "r", encoding="utf-8-sig") as handle:
            count = sum(1 for line in handle if line.strip())
    except OSError as exc:
        log(f"не удалось прочитать {DEFAULT_MESSAGES.name}: {exc}")
        return
    log(f"сообщений в {DEFAULT_MESSAGES.name}: {count}")


def open_folder() -> None:
    try:
        os.startfile(str(SCRIPT_DIR))
    except (AttributeError, OSError) as exc:
        log(f"не удалось открыть папку: {exc}")


def run_and_report(cfg: Config) -> None:
    try:
        asyncio.run(run(cfg))
    except KeyboardInterrupt:
        log("остановлено пользователем")


def menu_loop(parser: argparse.ArgumentParser) -> int:
    while True:
        cfg, error = load_menu_config(parser)
        print()
        print("=" * 52)
        print("               DISCORD SPAMMER")
        print("=" * 52)
        if cfg is not None:
            print(
                f"Настройки готовы | сообщений: {len(cfg.messages)} | "
                f"токенов: {len(cfg.tokens)} | вебхуков: {len(cfg.webhooks)}"
            )
        else:
            print(f"Настройки не готовы: {error}")
        print("-" * 52)
        print("1 — Запустить рассылку")
        print("2 — Настроить / изменить настройки")
        print("3 — Редактировать сообщения (Блокнот)")
        print("4 — Показать настройки")
        print("5 — Открыть папку программы")
        print("0 — Выход")
        try:
            choice = input("Выбор: ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            print()
            return 0

        if choice in ("0", "q", "exit", "выход"):
            return 0
        if choice == "1":
            if cfg is None:
                log(f"нельзя запустить: {error}")
                continue
            run_and_report(cfg)
        elif choice == "2":
            try:
                new_cfg = interactive_setup(parser, offer_saved=False)
            except (EOFError, KeyboardInterrupt):
                log("настройка отменена")
                continue
            if ask_yes_no("Запустить рассылку сейчас?", True):
                run_and_report(new_cfg)
        elif choice == "3":
            edit_messages()
        elif choice == "4":
            if cfg is None:
                log(f"настройки не готовы: {error}")
            else:
                show_settings(cfg)
        elif choice == "5":
            open_folder()
        else:
            log("нет такого пункта")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="discord_spamer.py",
        description=(
            "Массовая отправка сообщений в каналы и ЛС Discord через токены "
            "аккаунтов и вебхуки."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Примеры:\n"
            "  python discord_spamer.py --config config.json\n"
            "  python discord_spamer.py --token TOKEN --auto-channels "
            '--auto-dm --message "привет" --limit 100\n'
            '  python discord_spamer.py --token TOKEN --channel 123456789 '
            '--message "привет" --delay 1.5\n'
            "  python discord_spamer.py --webhook https://discord.com/api/webhooks/... "
            '--message "текст"'
        ),
    )
    parser.add_argument("-c", "--config", help="путь к JSON-конфигу")
    parser.add_argument(
        "-i",
        "--interactive",
        action="store_true",
        help="мастер настройки: спросить параметры, сохранить config.json и запустить",
    )
    parser.add_argument(
        "--menu",
        action="store_true",
        help="главное меню программы",
    )
    parser.add_argument(
        "--token",
        action="append",
        help="токен аккаунта или 'Bot <токен>' (можно несколько)",
    )
    parser.add_argument(
        "--channel", action="append", help="ID канала (можно несколько)"
    )
    parser.add_argument(
        "--webhook", action="append", help="URL вебхука (можно несколько)"
    )
    parser.add_argument(
        "-m", "--message", action="append", help="текст сообщения (можно несколько)"
    )
    parser.add_argument(
        "--messages-file", help="файл с сообщениями, по одному на строку"
    )
    parser.add_argument(
        "--auto-channels",
        action="store_true",
        help="автоматически найти все каналы серверов токена",
    )
    parser.add_argument(
        "--auto-dm",
        action="store_true",
        help="автоматически рассылать в ЛС друзьям и участникам серверов",
    )
    parser.add_argument(
        "--user",
        action="append",
        help="ID пользователя для ЛС (можно несколько)",
    )
    parser.add_argument(
        "--guild",
        action="append",
        help="ID сервера для автопоиска (можно несколько; по умолчанию все)",
    )
    parser.add_argument(
        "--dm-count", type=int, help="сообщений одному получателю ЛС"
    )
    parser.add_argument(
        "--dm-concurrency", type=int, help="параллельных ЛС-воркеров"
    )
    parser.add_argument(
        "--dm-limit",
        type=int,
        help="максимум получателей ЛС на токен (0 — все)",
    )
    parser.add_argument(
        "--include-bots",
        action="store_true",
        help="не пропускать ботов при сборе получателей ЛС",
    )
    parser.add_argument(
        "--delay", type=float, help="базовая пауза между сообщениями, сек"
    )
    parser.add_argument(
        "--jitter", type=float, help="случайный разброс паузы, ±сек"
    )
    parser.add_argument(
        "--proxy", help="прокси, например http://user:pass@host:port"
    )
    parser.add_argument(
        "--limit", type=int, help="общее число попыток отправки (0 = без лимита)"
    )
    parser.add_argument(
        "--no-random",
        action="store_true",
        help="брать сообщения по порядку, без случайного выбора",
    )
    return parser


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, OSError):
            pass
    parser = build_parser()
    args = parser.parse_args()
    if len(sys.argv) == 1:
        parser.print_help()
        return 0
    if args.menu:
        return menu_loop(parser)
    if args.interactive:
        try:
            cfg = interactive_setup(parser)
        except (EOFError, KeyboardInterrupt):
            log("настройка отменена")
            return 0
    else:
        cfg = make_config(args)
    try:
        asyncio.run(run(cfg))
    except KeyboardInterrupt:
        log("остановлено пользователем")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
