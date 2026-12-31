"""Поиск новых групп с объявлениями о работе (разово, вручную).

Ничего не пишет ни в базу, ни в Telegram: только читает.
1. Откуда пересылают сообщения в наших группах (sources.json) за 7 дней.
   Там же — ссылки на другие чаты в тексте: t.me, приглашения, open.kakao.com.
2. Поиск Telegram по словам (QUERIES) — открытые группы и каналы.
3. По каждому кандидату за 7 дней: сообщений, с телефоном, в наших городах,
   разных телефонов и сколько из них новых (нет в feed_ingest_log за 30 дней),
   в том числе новых в объявлениях с нашим городом — по ним и решаем.

Репозиторий публичный: в лог — только @имя группы и цифры, без текстов
и телефонов. Закрытые приглашения и ссылки KakaoTalk — только в links.json,
который workflow шифрует (compare_pubkey.pem).

Переменные: TG_API_ID, TG_API_HASH, TG_SESSION, SUPABASE_URL,
SUPABASE_SERVICE_KEY; DISCOVER_EXTRA — ещё @имена через запятую;
DISCOVER_ONLY=1 — без поиска, только имена из DISCOVER_EXTRA. Тексты с новыми
телефонами — тоже в links.json: по ним видно, работа это или нет.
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
from telethon.tl.functions.messages import CheckChatInviteRequest
from telethon.tl.types import Channel, MessageEntityTextUrl, PeerChannel

from ingest import FAR_RE, OURS_RE, phones_of

QUERIES = [
    'работа корея', 'работа в корее', 'вакансии корея', 'работа ансан', 'ансан',
    'работа хвасон', 'хвасон', 'работа инчхон', 'инчхон', 'работа сувон',
    'работа пхёнтэк', 'пхентэк', 'работа чонан', 'асан работа', 'работа сихын',
    'работа кимпо', 'работа сеул', 'арбайт', 'подработка корея', 'завод корея',
    'koreyada ish', 'koreya ish', 'ish ansan', 'korea job', 'korea rabota',
    'работа паран', 'паран', 'работа посын', 'посын', 'намьян', 'работа осан', 'осан корея',
    'работа ансон', 'ансон', 'работа дунпо', 'дунпо', 'синчанг', 'асан чонан', 'чхонан',
    'работа чхонджу', 'чонджу работа', 'тэджон', 'пучхон', 'кимпхо', 'пхаджу', 'ичхон', 'йонин',
    'кванджу корея', 'сихын', 'шива корея', 'тэкпэ', 'текпе', 'мотель корея работа',
    'стройка корея', 'сельхоз корея', 'русские в корее', 'корейцы снг корея', 'объявления корея',
    'инчон работа', 'хвасонг', 'сувон', 'пёнтек', 'работа для женщин корея', 'хальба', 'аутсорсинг корея',
    'tekpe', 'arbayt', 'arbayt koreya', 'zavod koreya', 'ansan', 'hwaseong', 'incheon ish', 'pyeongtaek',
    'asan ish', 'cheonan', 'koreya zavod ish', 'koreadagi ishlar', 'work in korea', 'korea vakansii',
    '안산 일자리', '화성 일자리', '평택 일자리', '구인구직 러시아', '외국인 구인',
]
DAYS = 7
MAX_CANDIDATES = 320
PER_CHAT = 500
PER_SOURCE = 1000       # сообщений нашей группы — в поисках ссылок
MAX_MENTIONED = 60      # имён из ссылок t.me: разбор имени у Telegram ограничен

TG_LINK_RE = re.compile(r'(?:t|telegram)\.me/(\+|joinchat/)?([A-Za-z0-9_-]{5,})', re.I)
KAKAO_LINK_RE = re.compile(r'open\.kakao\.com/o/([A-Za-z0-9]+)', re.I)


def links_of(m) -> tuple[set[str], set[str], set[str]]:
    """Ссылки сообщения: имена t.me, приглашения, чаты KakaoTalk."""
    t = m.message or ''
    for e in m.entities or []:
        if isinstance(e, MessageEntityTextUrl):
            t += ' ' + e.url
    names, invites = set(), set()
    for inv, x in TG_LINK_RE.findall(t):
        (invites if inv else names).add(x if inv else x.lower())
    return names, invites, set(KAKAO_LINK_RE.findall(t))


def known_phones() -> set[str]:
    url = os.environ['SUPABASE_URL'].rstrip('/') + '/rest/v1/feed_ingest_log'
    key = os.environ['SUPABASE_SERVICE_KEY']
    since = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
    out: set[str] = set()
    with httpx.Client(headers={'apikey': key}, timeout=60) as h:
        offset = 0
        while True:
            r = h.get(url, params={'select': 'phones', 'order': 'id', 'created_at': f'gte.{since}',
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
    only = os.environ.get('DISCOVER_ONLY') in ('1', 'true')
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
        names, invites, kakao = Counter(), Counter(), Counter()

        def take(m) -> None:
            for counter, found in zip((names, invites, kakao), links_of(m)):
                counter.update(found)

        for chat in ([] if only else sorted(ours)):
            try:
                ent = await tg.get_entity(chat)
                async for m in tg.iter_messages(ent, limit=PER_SOURCE):
                    if m.date < since:
                        break
                    take(m)
                    f = m.fwd_from
                    if f and isinstance(f.from_id, PeerChannel):
                        fwd[f.from_id.channel_id] += 1
            except Exception as e:
                print(f'  {chat}: {type(e).__name__}')
        cand: dict[str, str] = {}   # username → откуда узнали
        ents = {}                   # username → сущность, чтобы не искать имя заново
        for cid, n in fwd.most_common(40):
            try:
                ent = await tg.get_entity(PeerChannel(cid))
            except Exception:
                continue
            if getattr(ent, 'username', None):
                cand.setdefault(ent.username, f'пересылка×{n}')
                ents[ent.username] = ent
        for name, n in names.most_common(MAX_MENTIONED):
            if name in ours:
                continue
            try:
                ent = await safe(tg.get_entity(name))
            except Exception:
                continue
            # Личные страницы людей не берём и в лог не выводим.
            if isinstance(ent, Channel) and ent.username:
                cand.setdefault(ent.username, f'ссылка×{n}')
                ents[ent.username] = ent
            await asyncio.sleep(1)

        # 2. Поиск по словам.
        for q in ([] if only else QUERIES):
            try:
                res = await safe(tg(SearchRequest(q=q, limit=50)))
            except Exception as e:
                print(f'  поиск: {type(e).__name__}')
                continue
            for ch in res.chats:
                if isinstance(ch, Channel) and ch.username:
                    cand.setdefault(ch.username, 'поиск')
                    ents[ch.username] = ch
            await asyncio.sleep(2)
        for x in os.environ.get('DISCOVER_EXTRA', '').split(','):
            x = x.strip().lstrip('@')
            if x:
                cand[x] = 'вручную'
        cand = {k: v for k, v in cand.items() if k.lower() not in ours}
        print(f'Наших групп: {len(ours)}, телефонов за 30 дней: {len(known)}, кандидатов: {len(cand)}')

        # 3. Оценка кандидатов.
        rows = []
        samples: dict[str, list] = {}
        for name, how in list(cand.items())[:MAX_CANDIDATES]:
            try:
                ent = ents.get(name) or await safe(tg.get_entity(name))
                kind = 'группа' if getattr(ent, 'megagroup', False) else 'канал'
                n = with_phone = city = far = 0
                phones: set[str] = set()
                city_phones: set[str] = set()
                last = None
                async for m in tg.iter_messages(ent, limit=PER_CHAT):
                    if m.date < since:
                        break
                    last = last or m.date
                    t = m.message or ''
                    n += 1
                    take(m)
                    ph = phones_of(t)
                    if ph:
                        with_phone += 1
                        phones.update(ph)
                        got = samples.setdefault(name, [])
                        if set(ph) - known and len(got) < 80 and all(x['text'] != t for x in got):
                            got.append({'text': t, 'date': m.date.isoformat(), 'ours': bool(OURS_RE.search(t))})
                        if OURS_RE.search(t):
                            city += 1
                            city_phones.update(ph)
                        elif FAR_RE.search(t):
                            far += 1
                rows.append((len(city_phones - known), len(phones - known), name, kind, how, n, with_phone, city, far, len(phones),
                             last.astimezone(timezone(timedelta(hours=9))).strftime('%d.%m %H:%M') if last else '—'))
            except Exception as e:
                rows.append((-1, -1, name, '?', how, 0, 0, 0, 0, 0, type(e).__name__))
            await asyncio.sleep(1)
        rows.sort(reverse=True)
        print('новых тел. в наших городах | новых тел. | @группа | вид | откуда | сообщ. 7 дн | с тел. | наши города | далеко | тел. всего | последнее (KST)')
        for r in rows:
            print(' | '.join(str(x) for x in r))

        # 4. Закрытые группы (без вступления видно название) и чаты KakaoTalk.
        closed = []
        for h, n in invites.most_common(40):
            try:
                inv = await safe(tg(CheckChatInviteRequest(h)))
                chat = getattr(inv, 'chat', None)
                closed.append({'invite': h, 'n': n, 'title': getattr(inv, 'title', None) or getattr(chat, 'title', None),
                               'members': getattr(inv, 'participants_count', None), 'joined': chat is not None})
            except Exception as e:
                closed.append({'invite': h, 'n': n, 'error': type(e).__name__})
            await asyncio.sleep(1)
        with open('links.json', 'w', encoding='utf-8') as f:
            json.dump({'closed': closed, 'kakao': kakao.most_common(), 'samples': samples}, f, ensure_ascii=False)
        print(f'Закрытых приглашений: {len(invites)}, ссылок KakaoTalk: {len(kakao)}')
    finally:
        await tg.disconnect()
    return 0


if __name__ == '__main__':
    sys.stdout.reconfigure(encoding='utf-8')
    sys.exit(asyncio.run(run()))
