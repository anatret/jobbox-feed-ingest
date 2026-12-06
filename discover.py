"""Поиск новых групп с объявлениями о работе (разово, вручную).

Ничего не пишет ни в базу, ни в Telegram: только читает.
1. Откуда пересылают сообщения в наших группах (sources.json) за 7 дней.
2. Поиск Telegram по словам (QUERIES) — открытые группы и каналы.
3. По каждому кандидату за 7 дней: сообщений, с телефоном, в наших городах,
   разных телефонов и сколько из них новых (нет в feed_ingest_log за 30 дней).

Репозиторий публичный: в лог — только @имя группы и цифры, без текстов
и телефонов.

Переменные: TG_API_ID, TG_API_HASH, TG_SESSION, SUPABASE_URL,
SUPABASE_SERVICE_KEY; DISCOVER_EXTRA — ещё @имена через запятую.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone

import httpx
from telethon import TelegramClient
from telethon.errors import FloodWaitError
from telethon.sessions import StringSession
from telethon.tl.functions.contacts import SearchRequest
from telethon.tl.types import Channel, PeerChannel

from ingest import FAR_RE, OURS_RE, phones_of

QUERIES = [
    'работа корея', 'работа в корее', 'вакансии корея', 'работа ансан', 'ансан',
    'работа хвасон', 'хвасон', 'работа инчхон', 'инчхон', 'работа сувон',
    'работа пхёнтэк', 'пхентэк', 'работа чонан', 'асан работа', 'работа сихын',
    'работа кимпо', 'работа сеул', 'арбайт', 'подработка корея', 'завод корея',
    'koreyada ish', 'koreya ish', 'ish ansan', 'korea job', 'korea rabota',
    '안산 일자리', '화성 일자리', '평택 일자리', '구인구직 러시아', '외국인 구인',
]
DAYS = 7
MAX_CANDIDATES = 70
PER_CHAT = 500


def known_phones() -> set[str]:
    url = os.environ['SUPABASE_URL'].rstrip('/') + '/rest/v1/feed_ingest_log'
    key = os.environ['SUPABASE_SERVICE_KEY']
    since = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
    out: set[str] = set()
    with httpx.Client(headers={'apikey': key}, timeout=60) as h:
        offset = 0
        while True:
            r = h.get(url, params={'select': 'phones', 'created_at': f'gte.{since}',
                                   'phones': 'not.is.null', 'limit': 1000, 'offset': offset})
            r.raise_for_status()
            rows = r.json()
            for row in rows:
                out.update(row['phones'] or [])
            if len(rows) < 1000:
                return out
            offset += 1000


async def safe(coro):
    try:
        return await coro
    except FloodWaitError as e:
        if e.seconds > 120:
            raise
        await asyncio.sleep(e.seconds + 1)
        return await coro


async def run() -> int:
    sources = json.load(open('sources.json', encoding='utf-8'))
    ours = {s['chat'].lower() for s in sources if s.get('chat')}
    known = known_phones()
    since = datetime.now(timezone.utc) - timedelta(days=DAYS)
    tg = TelegramClient(StringSession(os.environ['TG_SESSION']),
                        int(os.environ['TG_API_ID']), os.environ['TG_API_HASH'])
    await tg.connect()
    if not await tg.is_user_authorized():
        print('Telegram: сессия не действует')
        return 2
    try:
        # 1. Откуда пересылают в наши группы.
        fwd = Counter()
        for chat in sorted(ours):
            try:
                ent = await tg.get_entity(chat)
                async for m in tg.iter_messages(ent, limit=300):
                    if m.date < since:
                        break
                    f = m.fwd_from
                    if f and isinstance(f.from_id, PeerChannel):
                        fwd[f.from_id.channel_id] += 1
            except Exception as e:
                print(f'  {chat}: {type(e).__name__}')
        cand: dict[str, str] = {}   # username → откуда узнали
        for cid, n in fwd.most_common(40):
            try:
                ent = await tg.get_entity(PeerChannel(cid))
            except Exception:
                continue
            if getattr(ent, 'username', None):
                cand.setdefault(ent.username, f'пересылка×{n}')

        # 2. Поиск по словам.
        for q in QUERIES:
            try:
                res = await safe(tg(SearchRequest(q=q, limit=50)))
            except Exception as e:
                print(f'  поиск: {type(e).__name__}')
                continue
            for ch in res.chats:
                if isinstance(ch, Channel) and ch.username:
                    cand.setdefault(ch.username, 'поиск')
            await asyncio.sleep(2)
        for x in os.environ.get('DISCOVER_EXTRA', '').split(','):
            x = x.strip().lstrip('@')
            if x:
                cand[x] = 'вручную'
        cand = {k: v for k, v in cand.items() if k.lower() not in ours}
        print(f'Наших групп: {len(ours)}, телефонов за 30 дней: {len(known)}, кандидатов: {len(cand)}')

        # 3. Оценка кандидатов.
        rows = []
        for name, how in list(cand.items())[:MAX_CANDIDATES]:
            try:
                ent = await safe(tg.get_entity(name))
                kind = 'группа' if getattr(ent, 'megagroup', False) else 'канал'
                n = with_phone = city = far = 0
                phones: set[str] = set()
                last = None
                async for m in tg.iter_messages(ent, limit=PER_CHAT):
                    if m.date < since:
                        break
                    last = last or m.date
                    t = m.message or ''
                    n += 1
                    ph = phones_of(t)
                    if ph:
                        with_phone += 1
                        phones.update(ph)
                        if OURS_RE.search(t):
                            city += 1
                        elif FAR_RE.search(t):
                            far += 1
                new = len(phones - known)
                rows.append((new, name, kind, how, n, with_phone, city, far, len(phones),
                             last.astimezone(timezone(timedelta(hours=9))).strftime('%d.%m %H:%M') if last else '—'))
            except Exception as e:
                rows.append((-1, name, '?', how, 0, 0, 0, 0, 0, type(e).__name__))
            await asyncio.sleep(1)
        rows.sort(reverse=True)
        print('новых тел. | @группа | вид | откуда | сообщ. 7 дн | с тел. | наши города | далеко | тел. всего | последнее (KST)')
        for r in rows:
            print(' | '.join(str(x) for x in r))
    finally:
        await tg.disconnect()
    return 0


if __name__ == '__main__':
    sys.stdout.reconfigure(encoding='utf-8')
    sys.exit(asyncio.run(run()))
