"""Автозагрузка объявлений о работе из Telegram и KakaoTalk в ленту JobBox.

Запускается по расписанию в GitHub Actions (.github/workflows/feed-ingest.yml),
можно и вручную. Telegram — только чтение под аккаунтом владельца.

Порядок для каждого нового сообщения:
  1. Нет телефона → пропуск без вызова модели.
  2. Тот же текст уже разбирали (другая группа / повторный пост) → поднять
     те же карточки в ленте (не чаще раза в час), модель не вызываем.
  3. Иначе модель OpenAI разбирает сообщение по правилам (prompt.md) — несколько
     вакансий в одном посте по частям (split_parts): пропустить, новая карточка
     или обновить существующую (кандидаты — карточки с тем же телефоном из
     базы) → запись через RPC ingest_upsert_ad. Каждой карточке модель ставит
     оценку: ok — в ленту; сомнительное и запрещённое — не в ленту, а владельцу
     на проверку (RPC ingest_hold → очередь ad_submissions).
  4. Журнал feed_ingest_log, состояние feed_ingest_state, отчёт в Telegram.

KakaoTalk: телефон владельца (tool/kakao_collector в jobboxv3) кладёт
сообщения открытого чата в таблицу kakao_inbox. Источник в sources.json —
запись с ключом "kakao"; message_id = KAKAO_ID_BASE + id строки очереди.
Kakao обрезает текст в уведомлении до 500 знаков (truncated): телефон часто
отрезан, поэтому такой текст сравниваем с НАЧАЛОМ прежних полных постов.

Переменные окружения:
  TG_API_ID, TG_API_HASH, TG_SESSION   — Telegram (StringSession, см. export_session.py)
  OPENAI_API_KEY                       — тот же ключ, что у parse-job-terms
  SUPABASE_URL, SUPABASE_SERVICE_KEY   — база (сервисный ключ: RPC доступны только ему)
  OPENAI_MODEL     (по умолчанию gpt-6-luna; gpt-4.1-mini OpenAI отключает 14.01.2027)
  OPENAI_EFFORT    — усилие рассуждения (по умолчанию low; сравнение — compare_models.py)
  INGEST_MAX       — не больше N разборов моделью за запуск (по умолчанию 120)
  INGEST_DRY_RUN=1 — ничего не писать в базу и не слать отчёт (проверка)
  INGEST_REPORT_TO — кому отчёт (по умолчанию «me» — Избранное владельца)
  INGEST_ONLY=kakao — только очередь Kakao, без Telegram (проверка)
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from difflib import SequenceMatcher
from pathlib import Path
from typing import Literal, Optional

import httpx
from pydantic import BaseModel, Field
from telethon import TelegramClient
from telethon.sessions import StringSession

HERE = Path(__file__).parent
KST = timezone(timedelta(hours=9))
PHONE_RE = re.compile(r'(?:\+?82[\s\-.]*|0)1\s*0[\s\-.]*\d{3,4}[\s\-.]*\d{4}')
BUMP_EVERY = timedelta(hours=1)
SAME_TEXT_WINDOW = timedelta(days=3)
# Сообщения, на которых разбор упал (нет денег на OpenAI, сбой сети или базы),
# разбираем повторно в каждом запуске — сутки от первой ошибки, не больше
# RETRY_MAX за запуск (fetch_retries). 14–15.12.2026 так потерялись 104.
RETRY_WINDOW = timedelta(hours=24)
RETRY_MAX = 40
# Повторный пост с правками: совпадение текста с прежним постом того же
# телефона не меньше 85% за последнюю неделю — поднимаем без модели.
SIMILAR_MIN = 0.85
SIMILAR_WINDOW = timedelta(days=7)
# Обрезанный уведомлением текст Kakao: совпадение с началом прежнего поста.
PREFIX_MIN = 0.9
# Номера сообщений Kakao в feed_ingest_log: ручные выгрузки заняли 0–2xxx.
KAKAO_ID_BASE = 100_000

DRY = os.environ.get('INGEST_DRY_RUN') == '1'
ONLY = os.environ.get('INGEST_ONLY') or ''
MODEL = os.environ.get('OPENAI_MODEL') or 'gpt-6-luna'
EFFORT = os.environ.get('OPENAI_EFFORT') or 'low'
MAX_PARSE = int(os.environ.get('INGEST_MAX') or '120')


# ---------- что возвращает модель ----------

City = Literal['ansan', 'hwaseong', 'incheon', 'yongin', 'pyeongtaek', 'anseong', 'asan',
               'cheongju', 'seoul', 'other']


class Contact(BaseModel):
    phone: str = Field(description='Только цифры, 010XXXXXXXX')
    name: str
    note: Optional[str] = None


class PayAmount(BaseModel):
    """Одна сумма основной оплаты: кому, сколько, за что. Приложение
    показывает по ним оплату за день — своему полу или обе."""
    who: Literal['men', 'women', 'any']
    amount: int
    unit: Literal['hour', 'day', 'week', 'month']


class Ad(BaseModel):
    title: str
    city: City
    place: str
    work: str
    schedule: str
    pay: str
    pay_amounts: list[PayAmount] = Field(
        default_factory=list, description='Суммы оплаты: кому, сколько, за что')
    audience: Literal['women', 'men', 'any']
    age: Optional[str] = None
    visas: Optional[str] = None
    transport: Optional[str] = None
    conditions: Optional[str] = None
    rhythm: Literal['daily', 'weekly', 'monthly', 'mixed', 'delayed', 'unspecified']
    has_shuttle: bool
    needs_car: bool
    urgent: bool
    hourly_rate: Optional[int] = Field(
        default=None, description='Ставка за час основного времени, вон; null — не указана')
    shifts: list[Literal['day', 'night']] = Field(
        default_factory=list, description='Смены: day, night, обе; пусто — не указано')
    job_kind: Literal['factory', 'warehouse', 'construction', 'kitchen', 'beauty',
                      'driver', 'cleaning', 'care', 'office', 'service', 'other'] = Field(
        default='factory', description='Вид работы — фильтр ленты')
    contacts: list[Contact]


class Moderation(BaseModel):
    verdict: Literal['ok', 'doubtful', 'forbidden'] = Field(
        description='ok — публикуем; doubtful / forbidden — на проверку владельцу')
    reason: Optional[str] = Field(default=None, description='Почему не ok — коротко')


class Item(BaseModel):
    action: Literal['new', 'update']
    update_slug: Optional[str] = Field(
        default=None, description='Для update — slug из списка существующих карточек')
    slug_hint: str = Field(description='Латиница kebab-case: имя-место-суть, для new')
    moderation: Moderation
    ad: Ad


class Decision(BaseModel):
    skip_reason: Optional[str] = Field(
        default=None, description='Если items пуст — почему пропущено')
    items: list[Item]


# ---------- Supabase (REST, сервисный ключ) ----------

class Db:
    def __init__(self) -> None:
        url = os.environ['SUPABASE_URL'].rstrip('/')
        key = os.environ['SUPABASE_SERVICE_KEY']
        headers = {'apikey': key, 'Content-Type': 'application/json'}
        # Новый секретный ключ (sb_secret_…) — только в apikey: он не JWT.
        # Старый service_role (JWT) — ещё и в Authorization.
        if not key.startswith('sb_'):
            headers['Authorization'] = f'Bearer {key}'
        self.http = httpx.Client(base_url=f'{url}/rest/v1', headers=headers, timeout=30)

    def rpc(self, fn: str, args: dict):
        r = self.http.post(f'/rpc/{fn}', json=args)
        r.raise_for_status()
        return r.json()

    def state(self) -> dict[str, int]:
        r = self.http.get('/feed_ingest_state', params={'select': 'source,last_message_id'})
        r.raise_for_status()
        return {row['source']: row['last_message_id'] for row in r.json()}

    def save_state(self, source: str, last_id: int) -> None:
        if DRY:
            return
        r = self.http.post('/feed_ingest_state',
                           params={'on_conflict': 'source'},
                           headers={'Prefer': 'resolution=merge-duplicates'},
                           json={'source': source, 'last_message_id': last_id,
                                 'updated_at': datetime.now(timezone.utc).isoformat()})
        r.raise_for_status()

    def seen(self, text_hash: str) -> Optional[dict]:
        since = (datetime.now(timezone.utc) - SAME_TEXT_WINDOW).isoformat()
        r = self.http.get('/feed_ingest_log', params={
            'select': 'decision,slugs,created_at',
            'text_hash': f'eq.{text_hash}',
            'decision': 'in.(new,update,bump,skip,hold)',
            'created_at': f'gte.{since}',
            'order': 'created_at.desc', 'limit': '1'})
        r.raise_for_status()
        rows = r.json()
        return rows[0] if rows else None

    def similar(self, phones: list[str], norm: str, prefix: bool = False) -> Optional[dict]:
        """Самый похожий прежний пост с тем же телефоном (за неделю), если
        совпадает не меньше чем на SIMILAR_MIN. Возвращает строку журнала + ratio.
        prefix — текст обрезан: сравнивать с началом прежнего поста."""
        since = (datetime.now(timezone.utc) - SIMILAR_WINDOW).isoformat()
        r = self.http.get('/feed_ingest_log', params={
            'select': 'decision,slugs,text_norm',
            'phones': f'ov.{{{",".join(phones)}}}',
            'decision': 'in.(new,update,bump,hold)',
            'text_norm': 'not.is.null',
            'created_at': f'gte.{since}',
            'order': 'created_at.desc', 'limit': '40'})
        r.raise_for_status()
        return best_match(r.json(), norm, prefix, PREFIX_MIN if prefix else SIMILAR_MIN)

    def prefix_match(self, source: str, norm: str) -> Optional[dict]:
        """Обрезанный текст без телефона: прежний пост того же источника
        (за неделю), начало которого совпадает не меньше чем на PREFIX_MIN."""
        since = (datetime.now(timezone.utc) - SIMILAR_WINDOW).isoformat()
        r = self.http.get('/feed_ingest_log', params={
            'select': 'decision,slugs,text_norm',
            'source': f'eq.{source}',
            'decision': 'in.(new,update,bump,hold)',
            'text_norm': 'not.is.null',
            'created_at': f'gte.{since}',
            'order': 'created_at.desc', 'limit': '500'})
        r.raise_for_status()
        return best_match(r.json(), norm, True, PREFIX_MIN)

    def kakao_inbox(self, source: str, after_id: int) -> list[dict]:
        r = self.http.get('/kakao_inbox', params={
            'select': 'id,sender,posted_at,text,truncated',
            'source': f'eq.{source}', 'id': f'gt.{after_id}',
            'order': 'id', 'limit': '300'})
        r.raise_for_status()
        return r.json()

    def last_bump(self, slugs: list[str]) -> Optional[datetime]:
        r = self.http.get('/feed_ingest_log', params={
            'select': 'created_at', 'slugs': f'ov.{{{",".join(slugs)}}}',
            'decision': 'in.(new,update,bump)',
            'order': 'created_at.desc', 'limit': '1'})
        r.raise_for_status()
        rows = r.json()
        return datetime.fromisoformat(rows[0]['created_at']) if rows else None

    def log(self, retry: bool = False, **row) -> None:
        """retry — повтор после ошибки: строка «error» уже есть, перезаписать.
        Новая ошибка оставляет время первой — от него считается RETRY_WINDOW."""
        if DRY:
            return
        if retry and row.get('decision') != 'error':
            row['created_at'] = datetime.now(timezone.utc).isoformat()
        r = self.http.post('/feed_ingest_log',
                           params={'on_conflict': 'source,message_id'},
                           headers={'Prefer': 'resolution=' + (
                               'merge-duplicates' if retry else 'ignore-duplicates')},
                           json=row)
        r.raise_for_status()

    def errors(self) -> list[dict]:
        """Сообщения с ошибкой разбора за RETRY_WINDOW, старые первыми."""
        since = (datetime.now(timezone.utc) - RETRY_WINDOW).isoformat()
        r = self.http.get('/feed_ingest_log', params={
            'select': 'source,message_id', 'decision': 'eq.error',
            'created_at': f'gte.{since}', 'order': 'created_at', 'limit': str(RETRY_MAX)})
        r.raise_for_status()
        return r.json()

    def kakao_rows(self, ids: list[int]) -> list[dict]:
        r = self.http.get('/kakao_inbox', params={
            'select': 'id,source,sender,posted_at,text,truncated',
            'id': f'in.({",".join(map(str, ids))})'})
        r.raise_for_status()
        return r.json()

    def active_ads(self) -> Optional[int]:
        """Сколько объявлений сейчас в ленте (активных, не вакансий найма)."""
        try:
            r = self.http.head('/job_listings', params={
                'select': 'id', 'is_active': 'eq.true', 'in_contour': 'is.false'},
                headers={'Prefer': 'count=exact', 'Range': '0-0'})
            total = r.headers.get('content-range', '').rsplit('/', 1)[-1]
            return int(total) if total.isdigit() else None
        except Exception:
            return None

    def slug_taken(self, slug: str) -> bool:
        r = self.http.get('/job_listings', params={'select': 'slug', 'slug': f'eq.{slug}'})
        r.raise_for_status()
        return bool(r.json())


def is_skipped(row: dict) -> bool:
    """Строка журнала без карточки: пост пропущен (нет телефона, не работа)."""
    return row['decision'] == 'skip' or not row.get('slugs')


def best_match(rows: list[dict], norm: str, prefix: bool, need: float) -> Optional[dict]:
    """Лучшее совпадение текста со строками журнала; prefix — с их началом."""
    if prefix and len(norm) < 80:
        return None  # слишком мало текста для сравнения
    best = None
    for row in rows:
        if not row['slugs']:
            continue
        other = row['text_norm'][:len(norm)] if prefix else row['text_norm']
        ratio = SequenceMatcher(None, norm, other, autojunk=False).ratio()
        if ratio >= need and (best is None or ratio > best['ratio']):
            best = {**row, 'ratio': ratio}
    return best


# ---------- разбор ----------

def phones_of(text: str) -> list[str]:
    out = []
    for m in PHONE_RE.findall(text):
        d = re.sub(r'\D', '', m)
        if d.startswith('82'):
            d = '0' + d[2:]
        if re.fullmatch(r'01\d{8,9}', d) and d not in out:
            out.append(d)
    return out


def norm_text(text: str) -> str:
    """Текст для сравнения похожих постов: строчные буквы и цифры, до 2000 знаков."""
    return re.sub(r'[\W_]+', ' ', text.lower()).strip()[:2000]


JOBISH_RE = re.compile(r'требу|ваканс|набор|оплат|зарплат|ставк|смен|завод|склад|фабрик|'
                       r'график|\bвон\b|₩|krw|구인|모집|시급|일급', re.I)
LINK_RE = re.compile(r't\.me/|@[A-Za-z]\w{3,}|open\.kakao|kakao\.com|whatsapp|wa\.me', re.I)
LOOSE_PHONE_RE = re.compile(r'[0OoОо]\W{0,3}1\W{0,3}[0OoОо](?:\W{0,3}\d){7,8}')


def no_phone_kind(text: str) -> str:
    """Что за сообщение без телефона — без текста, для разбора в журнале.

    Нужно понять, не теряем ли вакансии: пустое (фото, стикер), короткое
    (переписка), со ссылкой / @имя, номер в необычной записи, похоже на
    вакансию.
    """
    t = (text or '').strip()
    if not t:
        return 'пусто'
    if LOOSE_PHONE_RE.search(t):
        return 'похоже на номер'
    jobish = len(t) >= 150 and len(JOBISH_RE.findall(t)) >= 2
    if LINK_RE.search(t):
        return 'вакансия, связь по ссылке' if jobish else 'ссылка'
    if jobish:
        return 'похоже на вакансию'
    return 'короткое' if len(t) < 80 else 'прочее'


def text_hash(text: str) -> str:
    norm = re.sub(r'[\W_]+', '', text.lower())
    return hashlib.sha1(norm.encode()).hexdigest()


# Города вне нашего региона (prompt.md, «Далёкий регион»). Карточка с таким
# местом не попадает в ленту, даже если модель её пропустила. Если в месте
# есть и наш город («Пусан и Инчхон», «развоз из Ансана») — оставляем.
# Название — только с начала слова: иначе «Сосан» считался нашим из-за «осан»
# (Осан), «Масан» — из-за «асан» (Асан). Модель пишет корейские города
# по-разному (Куми/Гуми, Тэгу/Тегу/Дэгу, Кунсан/Гунсан) — нужны все написания.
FAR_RE = re.compile(
    r'(?<![A-Za-zА-Яа-яЁё])(?:Пусан|Бусан|Кимх[эе]|Гимх[эе]|Чиньён|Кодже|Годже|Ульсан|Янсан'
    r'|Тэгу|Тегу|Дэгу|Дегу|Кёнсан|Кёнбук|Кённам|Куми|Гуми|Кёнджу|Гёнджу|Кенджу|Генджу|Пхохан|Похан'
    r'|Чангвон|Чханвон|Чанвон|Масан|Чинхэ|Чинджу|Джинджу'
    r'|Мокпо|Синан|Х[эе]нам|Ёсу|Кванъян|Гванъян|Наджу|Кванджу|Сунчхон|Чолла'
    r'|Каннын|Ганнын|Гангнын|Канвон|Гангвон|Донхе'
    r'|Тонхе|Самчхок|Сокчхо|Вонджу|Чхунджу|Чунджу|Чечхон|Джечхон'
    r'|Чеджу|Джеджу|Сосан|Танджин|Данджин|Дангджин|Тангджин|Тхэан|Иксан'
    r'|Кунсан|Гунсан|Чонджу|Джонджу|Ёнджу|Андон|Ульджин|Чхунчхон|Вандо|Кимыльдо|Тонъ?ён|Тхонъ?ён'
    r'|Busan|Gimhae|Geoje|Ulsan|Yangsan|Daegu|Gumi|Gyeongju|Pohang|Changwon|Masan'
    r'|Mokpo|Yeosu|Suncheon|Gwangyang|Gangneung|Wonju|Chuncheon|Chungju|Jecheon'
    r'|Jeju|Seosan|Dangjin|Taean|Iksan|Gunsan|Jeonju|Andong|Tongyeong'
    # Корейские объявления пишут место по-корейски («강원 인제», «경남 김해»).
    r'|부산|김해|진영|거제|울산|양산|대구|경남|경북|경상|구미|경주|포항|목포|신안|해남'
    r'|창원|마산|진해|김천|경산|칠곡|영천|밀양|통영|완도|금일도'
    r'|여수|광양|나주|순천|전남|전북|전라|익산|군산|전주|강원|강릉|원주|춘천|동해|삼척'
    r'|속초|충주|제천|제주|서산|당진|태안|영주'
    r'|안동|울진)', re.I)
OURS_RE = re.compile(
    r'(?<![A-Za-zА-Яа-яЁё])(?:Ансан|Шива|Сихын|Хвасон|Хвасонг|Инчхон|Инчон|Кимпо|Кимпхо|Пучхон|Сувон'
    r'|Ёнин|Йонин|Пх?ёнт[эе]?к|Осан|Посын|Паран|Ансон|Нери|Чхонан|Чонан|Асан'
    r'|Чхонджу|Тэджон|Ымсон|Кунпхо|Кунпо|Анян|Ыйван'
    # С 12.12.2026 — Конджу и Есан (рядом с Асаном и Чхонаном). 예산 не берём: это ещё и «бюджет».
    r'|Конджу|Гонджу|Есан|Йесан'
    # С 4.12.2026 весь Кёнгидо и Сеул — наш регион.
    r'|Сеул|К[её]нги|Намъянджу|Намьянджу|Ыйджонбу|Пхочхон|Пх?ачжу|Пх?аджу|Ичхон|Ёджу'
    r'|Гоян|Коян|Ильсан|С[оа]н[гн]?нам|Ханам|Кванмён|Квачхон|Янджу|Тондучхон'
    r'|Ёнчхон|Янпх?ён|Капх?ён|Пундан|Пангё'
    r'|Ansan|Siheung|Hwaseong|Incheon|Gimpo|Kimpo|Bucheon|Suwon|Yongin|Pyeongtaek'
    r'|Osan|Anseong|Cheonan|Asan|Cheongju|Daejeon|Sejong|Seoul|Gyeonggi|Gunpo|Anyang|Gongju|Yesan'
    r'|안산|시흥|화성|향남|인천|김포|부천|수원|용인|평택|오산|안성|천안|아산|청주|세종'
    r'|대전|음성|군포|안양|의왕|공주'
    r'|서울|경기|남양주|의정부|포천|파주|이천|여주|고양|일산|성남|분당|판교|구리|하남|광명'
    r'|과천|양주|동두천|연천|양평|가평)', re.I)


def is_far(place: str, title: str = '') -> bool:
    s = f'{place} {title}'
    return bool(FAR_RE.search(s)) and not OURS_RE.search(s)


def far_reason(place: str, title: str = '') -> str:
    """Причина пропуска: найденный далёкий город, а не поле «место» — оно
    бывает «Место скажут по телефону», когда город только в заголовке."""
    m = FAR_RE.search(f'{place} {title}')
    return f'далёкий регион: {m.group(0) if m else place}'


def ours_far_skip(reason: Optional[str]) -> Optional[str]:
    """Модель пропустила как «далёкий регион», а названные ею места — наш
    регион (OURS_RE) и далёких среди них нет: вернуть эти места, иначе None.
    5–9.12 так терялось ~3 вакансии в день (Сеул, Ичхон, Паджу, Кимпо, Тэджон)."""
    if not reason or not reason.lower().startswith('далёкий регион'):
        return None
    places = reason.split(':', 1)[1].strip() if ':' in reason else ''
    if places and OURS_RE.search(places) and not FAR_RE.search(places):
        return places
    return None


OURS_HINT = ('{places} — это наш регион (см. «Наш регион»: весь Сеул, вся провинция '
             'Кёнгидо, Тэджон, Чхонджу и др.). По региону это сообщение не пропускай; '
             'остальные правила те же.')
OURS_NOTE = 'модель сочла далёким наш регион — разобрано повторно'


# ---------- несколько объявлений в одном тексте ----------

# Заголовок сообщения, скопированного из чата: «[26.11.2026 6:00] Сандра: …»
# (Telegram на телефоне, tool/tg_fetch.py) или строка «Сандра, [26.11.2026 6:00]»
# (Telegram Desktop). Пользователи вставляют в «Добавить объявление» куски чата.
_STAMP = r'\d{1,2}\.\d{1,2}(?:\.\d{2,4})?,?\s+\d{1,2}:\d{2}(?::\d{2})?'
CHAT_HEAD_RE = re.compile(
    r'^\[' + _STAMP + r'\][ \t]*([^\n:\[\]]{1,60}):[ \t]*'
    r'|^([^\n:\[\]]{1,60}),[ \t]*\[' + _STAMP + r'\][ \t]*$', re.M)
# Разделитель между вакансиями — строка из одних «____», «———», «====».
SEP_RE = re.compile(r'^[ \t]*[_\-—–=─━~*•·.]{5,}[ \t]*$', re.M)
MAX_PARTS = 12
MIN_PART = 25  # короче — подпись или «[ Фотография ]», не вакансия


def split_parts(text: str) -> list[tuple[str, Optional[str]]]:
    """Текст → части, которые модель разбирает по одной: (текст, отправитель).

    Модель склеивает вакансии одного поста через «____» и теряет все, кроме
    первой, в длинном куске чата. Поэтому режем сами:
      * по заголовкам сообщений чата — сообщение без телефона (вопрос,
        «ищу работу», разговор) отбрасываем, имя из заголовка — отправитель;
      * внутри сообщения — по строкам-разделителям, но только если в каждом
        куске свой телефон (иначе разделитель — оформление одной вакансии:
        «ГРАФИК ——— ЗАРПЛАТА»).
    Нумерованные «1. 2.» не режем — их модель делит сама.
    """
    heads = list(CHAT_HEAD_RE.finditer(text))
    if heads:
        msgs = [(text[:heads[0].start()], None)]
        for i, h in enumerate(heads):
            end = heads[i + 1].start() if i + 1 < len(heads) else len(text)
            name = (h.group(1) or h.group(2)).strip()
            # Отправитель-эмодзи («🤩») — не имя: модель подпишет «Работодатель».
            msgs.append((text[h.end():end], name if re.search(r'[^\W\d_]', name) else None))
    else:
        msgs = [(text, None)]
    parts = []
    for body, sender in msgs:
        body = body.strip()
        if not phones_of(body):
            continue
        pieces = [x.strip() for x in SEP_RE.split(body)]
        pieces = [x for x in pieces if len(x) >= MIN_PART]
        if len(pieces) > 1 and all(phones_of(x) for x in pieces):
            parts += [(x, sender) for x in pieces]
        else:
            parts.append((body, sender))
    return parts[:MAX_PARTS] or [(text, None)]


# Пометка к телефону — только если в тексте о связи что-то сказано: модель
# любит дописывать «Только звонки» от себя (2026-11-26: в 7 карточках из 9).
NOTE_HINT_RE = re.compile(
    r'звон|смс|sms|сообщ|напиш|пиши|whats|ват[сц]|вотс|телеграм|telegram|kakao|какао'
    r'|рус|узб|каз|кыр|корейск|англ|не\s*дозвон|не\s*ответ|не\s*бер', re.I)
CALLS_ONLY_RE = re.compile(
    r'только\s+звон|звонки\s+только|без\s+(?:смс|sms)|(?:смс|sms)\s+не\s|не\s+пиш', re.I)


def clean_note(note: Optional[str], text: str) -> Optional[str]:
    """Пометка модели к телефону, если текст её подтверждает, иначе None."""
    if not note or not NOTE_HINT_RE.search(text):
        return None
    if re.search(r'только\s+звон', note, re.I) and not CALLS_ONLY_RE.search(text):
        return None
    return note


# «Нужна своя машина» — только если машина в тексте упомянута: модель ставит
# её на «развоза нет, добираться самим».
CAR_RE = re.compile(
    r'машин|сво[а-яё]*\s+авто|на\s+авто|с\s+авто|личн[а-яё]*\s+авто|자차|водител'
    r'|с\s+правами', re.I)


def confirm_car(flag: bool, text: str) -> bool:
    return bool(flag and CAR_RE.search(text))


# Имя у телефона — человек, а не канал. Модель иногда берёт в имя название
# канала, из которого пришло сообщение («ВСЕ ВАКАНСИИ КОРЕЯ РАБОТА»), «Админ»
# или эмодзи. Такое — «Работодатель», как велит prompt.md.
NAME_LETTER_RE = re.compile(r'[^\W\d_]')
NOT_NAMES = {'админ', 'администратор', 'admin', 'administrator', 'работодатель'}


def _fold(s: Optional[str]) -> str:
    return re.sub(r'[\W_]+', '', (s or '').casefold())


def clean_name(name: Optional[str], chats: tuple[str, ...] = ()) -> Optional[str]:
    """Имя к телефону; chats — названия канала / чата, откуда сообщение."""
    n = (name or '').strip()
    if not n:
        return None
    if (not NAME_LETTER_RE.search(n) or _fold(n) in NOT_NAMES
            or any(_fold(c) and _fold(c) == _fold(n) for c in chats)):
        return 'Работодатель'
    return n


def slugify(hint: str, h: str, prefix: str = 'tg') -> str:
    s = re.sub(r'[^a-z0-9]+', '-', hint.lower()).strip('-')[:48] or 'ad'
    return f'{prefix}-{s}-{h[:6]}'


def _nullable(t: str) -> dict:
    return {'type': [t, 'null']}


# Строгая JSON-схема ответа (structured outputs OpenAI: все поля в required,
# необязательные — через null). Совпадает с моделью Decision выше.
DECISION_SCHEMA = {
    'type': 'object', 'additionalProperties': False,
    'required': ['skip_reason', 'items'],
    'properties': {
        'skip_reason': _nullable('string'),
        'items': {'type': 'array', 'items': {
            'type': 'object', 'additionalProperties': False,
            'required': ['action', 'update_slug', 'slug_hint', 'moderation', 'ad'],
            'properties': {
                'action': {'type': 'string', 'enum': ['new', 'update']},
                'update_slug': _nullable('string'),
                'slug_hint': {'type': 'string'},
                'moderation': {
                    'type': 'object', 'additionalProperties': False,
                    'required': ['verdict', 'reason'],
                    'properties': {
                        'verdict': {'type': 'string',
                                    'enum': ['ok', 'doubtful', 'forbidden']},
                        'reason': _nullable('string'),
                    },
                },
                'ad': {
                    'type': 'object', 'additionalProperties': False,
                    'required': ['title', 'city', 'place', 'work', 'schedule', 'pay',
                                 'pay_amounts', 'audience', 'age', 'visas', 'transport', 'conditions',
                                 'rhythm', 'has_shuttle', 'needs_car', 'urgent',
                                 'hourly_rate', 'shifts', 'job_kind', 'contacts'],
                    'properties': {
                        'title': {'type': 'string'},
                        'city': {'type': 'string', 'enum': ['ansan', 'hwaseong', 'incheon',
                                                            'yongin', 'pyeongtaek', 'anseong',
                                                            'asan', 'cheongju', 'seoul', 'other']},
                        'place': {'type': 'string'},
                        'work': {'type': 'string'},
                        'schedule': {'type': 'string'},
                        'pay': {'type': 'string'},
                        'pay_amounts': {'type': 'array', 'items': {
                            'type': 'object', 'additionalProperties': False,
                            'required': ['who', 'amount', 'unit'],
                            'properties': {
                                'who': {'type': 'string', 'enum': ['men', 'women', 'any']},
                                'amount': {'type': 'integer'},
                                'unit': {'type': 'string',
                                         'enum': ['hour', 'day', 'week', 'month']}}}},
                        'audience': {'type': 'string', 'enum': ['women', 'men', 'any']},
                        'age': _nullable('string'),
                        'visas': _nullable('string'),
                        'transport': _nullable('string'),
                        'conditions': _nullable('string'),
                        'rhythm': {'type': 'string', 'enum': ['daily', 'weekly', 'monthly',
                                                              'mixed', 'delayed', 'unspecified']},
                        'has_shuttle': {'type': 'boolean'},
                        'needs_car': {'type': 'boolean'},
                        'urgent': {'type': 'boolean'},
                        'hourly_rate': _nullable('integer'),
                        'shifts': {'type': 'array', 'items': {
                            'type': 'string', 'enum': ['day', 'night']}},
                        'job_kind': {'type': 'string', 'enum': ['factory', 'warehouse', 'construction', 'kitchen', 'beauty', 'driver', 'cleaning', 'care', 'office', 'service', 'other']},
                        'contacts': {'type': 'array', 'items': {
                            'type': 'object', 'additionalProperties': False,
                            'required': ['phone', 'name', 'note'],
                            'properties': {'phone': {'type': 'string'},
                                           'name': {'type': 'string'},
                                           'note': _nullable('string')}}},
                    },
                },
            },
        }},
    },
}


def model_options(model: str, effort: str = EFFORT) -> dict:
    """gpt-4.1 — без рассуждения, temperature 0. Модели с рассуждением
    (gpt-6-luna) — усилие рассуждения вместо temperature."""
    if model.startswith('gpt-4'):
        return {'temperature': 0}
    return {'reasoning': {'effort': effort}}


class Parser:
    """Разбор через OpenAI Responses API — тот же ключ и тот же вид запроса,
    что у функции supabase/functions/parse-job-terms."""

    def __init__(self, model: str = MODEL, effort: str = EFFORT) -> None:
        self.model = model
        self.options = model_options(model, effort)
        self.http = httpx.Client(
            base_url='https://api.openai.com/v1',
            headers={'Authorization': f'Bearer {os.environ["OPENAI_API_KEY"]}',
                     'Content-Type': 'application/json'},
            timeout=120)
        self.instructions = (HERE / 'prompt.md').read_text(encoding='utf-8')
        self.calls = 0
        self.tokens_in = 0
        self.tokens_out = 0
        self.tokens_cached = 0
        self.tokens_reasoning = 0

    def decide(self, msg_text: str, sender: str, when: datetime,
               candidates: list[dict], hint: str = '',
               now: Optional[datetime] = None) -> Decision:
        """hint — подсказка для повторного разбора (ours_far_skip); без неё
        вид сообщения тот же, что modelInput в feed_ad.ts приложения.
        now — для сравнения моделей на старых сообщениях (compare_models.py)."""
        cand = '\n'.join(
            f'- slug={c["slug"]} | {c["title"]} | {c.get("place") or ""} | '
            f'{(c.get("work_description") or "")[:160]} | '
            f'{"активна" if c["is_active"] else "снята"}'
            for c in candidates) or '(нет)'
        now = now or datetime.now(KST)
        user = (
            f'Сейчас: {now:%d.%m.%Y %H:%M} по Корее.\n'
            f'Сообщение от «{sender}», {when.astimezone(KST):%d.%m.%Y %H:%M}:\n'
            f'<message>\n{msg_text}\n</message>\n\n'
            f'Существующие карточки с этими телефонами:\n{cand}')
        if hint:
            user += f'\n\nВажно: {hint}'
        r = self.http.post('/responses', json={
            'model': self.model,
            'instructions': self.instructions,
            'input': user,
            **self.options,
            'text': {'format': {'type': 'json_schema', 'name': 'job_ad_decision',
                                'strict': True, 'schema': DECISION_SCHEMA}},
        })
        if r.status_code != 200:
            raise RuntimeError(f'OpenAI {r.status_code}: {r.text[:300]}')
        data = r.json()
        self.calls += 1
        usage = data.get('usage') or {}
        self.tokens_in += usage.get('input_tokens', 0)
        self.tokens_out += usage.get('output_tokens', 0)
        self.tokens_cached += (usage.get('input_tokens_details') or {}).get('cached_tokens', 0)
        self.tokens_reasoning += (usage.get('output_tokens_details') or {}).get('reasoning_tokens', 0)
        for item in data.get('output') or []:
            for part in item.get('content') or []:
                if part.get('type') == 'refusal':
                    return Decision(skip_reason='модель отказалась разбирать', items=[])
                if part.get('type') == 'output_text':
                    return Decision.model_validate_json(part['text'])
        raise RuntimeError('OpenAI: пустой ответ')


def to_row(item: Item, slug: str, text: str, chats: tuple[str, ...] = ()) -> dict:
    """text — часть сообщения, из которой модель сделала эту карточку;
    chats — названия канала / чата (не имя человека, clean_name)."""
    a = item.ad
    contacts = []
    for c in a.contacts:
        d = re.sub(r'\D', '', c.phone)
        if re.fullmatch(r'01\d{8,9}', d):
            note = clean_note(c.note, text)
            contacts.append({k: v for k, v in
                             {'phone': d, 'name': clean_name(c.name, chats),
                              'note': note}.items() if v})
    if not contacts:
        raise ValueError('нет корректного телефона')
    return {
        'slug': slug, 'title': a.title, 'city': a.city, 'place': a.place,
        'work': a.work, 'schedule': a.schedule, 'pay': a.pay,
        # Суммы по полу и за что — приложение считает из них оплату за
        # день; неправдоподобные ingest_upsert_ad отбросит.
        'pay_amounts': [p.model_dump() for p in a.pay_amounts],
        'audience': a.audience, 'age': a.age, 'visas': a.visas,
        'transport': a.transport, 'conditions': a.conditions, 'rhythm': a.rhythm,
        'has_shuttle': a.has_shuttle, 'needs_car': confirm_car(a.needs_car, text),
        'urgent': a.urgent,
        # Ставка и смена — для фильтров ленты; неправдоподобную ставку
        # ingest_upsert_ad запишет как не указанную.
        'hourly_rate': a.hourly_rate,
        'shifts': sorted(set(a.shifts)),
        # Вид работы — фильтр «Вид работы» / «Не завод» в ленте.
        'job_kind': a.job_kind,
        'contacts': contacts,
        'posted_at': datetime.now(timezone.utc).isoformat(),
    }


def norm_title(title: Optional[str]) -> str:
    """Заголовок для сравнения: строчные буквы и цифры, ё = е."""
    return re.sub(r'[\W_]+', '', (title or '').lower().replace('ё', 'е'))


def pick_update(action: str, update_slug: Optional[str], title: str,
                cands: list[dict], used) -> tuple[Optional[str], str]:
    """Какую карточку обновить: (slug или None — новая, почему).

    model — модель выбрала карточку из кандидатов; same_title — модель
    ответила «new» (или назвала карточку, которой нет), но у тех же телефонов
    уже есть карточка с тем же заголовком: это повтор, обновляем её (9.12:
    так появлялось ~4% ленты, кандидат был у модели перед глазами);
    unknown_slug — модель назвала карточку не из списка; new — новая.
    Две части одного текста одну карточку не обновляют (used)."""
    known = {c['slug'] for c in cands}
    if action == 'update' and update_slug in known and update_slug not in used:
        return update_slug, 'model'
    t = norm_title(title)
    if t:
        for c in cands:  # свежие первыми (ingest_find_by_phones)
            if c['slug'] not in used and norm_title(c.get('title')) == t:
                return c['slug'], 'same_title'
    if action == 'update' and update_slug not in known:
        return None, 'unknown_slug'
    return None, 'new'


PICK_NOTES = {
    'same_title': 'модель: новая, но заголовок как у прежней — обновлена прежняя',
    'unknown_slug': 'модель назвала карточку не из кандидатов — новая',
}


def to_item(item: Item, text: str, cands: list[dict], chats: tuple[str, ...] = ()) -> dict:
    """Карточка на проверку владельцу — в виде items очереди ad_submissions
    (как decisionToItems в submit-job-ad): поля ingest_upsert_ad без slug и
    posted_at, плюс action / update_slug / update_title / slug_hint / moderation."""
    titles = {c['slug']: c['title'] for c in cands}
    row = to_row(item, '', text, chats)
    del row['slug'], row['posted_at']
    upd, _ = pick_update(item.action, item.update_slug, item.ad.title, cands, ())
    return {
        'action': 'update' if upd else 'new',
        'update_slug': upd,
        'update_title': titles.get(upd) if upd else None,
        'slug_hint': item.slug_hint,
        'moderation': item.moderation.model_dump(),
        **row,
    }


# ---------- источники ----------

@dataclass
class Msg:
    key: str            # источник: чат Telegram (/тема) или kakao/…
    id: int             # message_id в feed_ingest_log
    date: datetime
    text: str
    sender: str
    truncated: bool = False
    photo: bool = False  # с картинкой (её не читаем — только для журнала)
    # Названия канала / чата и отправителя-канала: это не имя человека.
    chats: tuple[str, ...] = ()
    retry: bool = False  # повтор после ошибки разбора (fetch_retries)

    @property
    def slug_prefix(self) -> str:
        return 'kk' if self.key.startswith('kakao/') else 'tg'


def fetch_kakao(db: 'Db', sources, state) -> list[Msg]:
    """Неразобранные строки очереди kakao_inbox (с телефона владельца)."""
    out = []
    for src in sources:
        if not src.get('kakao'):
            continue
        key = src['source']
        last = state.get(key, 0)
        rows = db.kakao_inbox(key, max(last - KAKAO_ID_BASE, 0))
        for row in rows:
            out.append(Msg(key, KAKAO_ID_BASE + row['id'],
                           datetime.fromisoformat(row['posted_at']),
                           (row['text'] or '').strip(), row['sender'] or 'Без имени',
                           bool(row['truncated'])))
        state[key] = max([last] + [KAKAO_ID_BASE + row['id'] for row in rows])
    return out


# ---------- Telegram ----------

def sender_chat(msg) -> Optional[str]:
    """Название, если пишет сам канал или группа, а не человек."""
    s = msg.sender
    if getattr(msg, 'post_author', None) or s is None or getattr(s, 'first_name', None):
        return None
    return getattr(s, 'title', None)


def sender_name(msg) -> str:
    if getattr(msg, 'post_author', None):
        return msg.post_author
    s = msg.sender
    if s is None:
        return 'Без имени'
    name = ' '.join(x for x in [getattr(s, 'first_name', None), getattr(s, 'last_name', None)] if x)
    return name or getattr(s, 'title', None) or getattr(s, 'username', None) or 'Без имени'


async def fetch(tg, sources, state) -> list[Msg]:
    """Новые сообщения всех чатов Telegram."""
    out = []
    since = datetime.now(timezone.utc) - timedelta(hours=2)
    for src in sources:
        if src.get('kakao'):
            continue
        key = src['chat'] + (f'/{src["topic_id"]}' if src.get('topic_id') else '')
        entity = await tg.get_entity(src['chat'])
        title = getattr(entity, 'title', None)
        last = state.get(key, 0)
        kw = {'reply_to': int(src['topic_id'])} if src.get('topic_id') else {}
        msgs = []
        async for m in tg.iter_messages(entity, min_id=last, limit=300, **kw):
            if not last and m.date < since:
                break
            if not m.action:
                msgs.append(m)
        for m in msgs:
            chats = tuple(x for x in {title, sender_chat(m)} if x)
            out.append(Msg(key, m.id, m.date, (m.message or '').strip(), sender_name(m),
                           chats=chats, photo=bool(m.photo)))
        state[key] = max([last] + [m.id for m in msgs])
    return out


async def fetch_retries(tg, db: 'Db', skip: set[tuple[str, int]]) -> list[Msg]:
    """Сообщения, на которых разбор упал (decision='error', не старше
    RETRY_WINDOW): текст заново из Telegram / kakao_inbox. Они уже позади
    last_message_id — состояние не трогают. skip — уже в этом запуске."""
    rows = [r for r in db.errors() if (r['source'], r['message_id']) not in skip]
    out = []
    kakao = [r['message_id'] - KAKAO_ID_BASE for r in rows if r['source'].startswith('kakao/')]
    if kakao:
        for k in db.kakao_rows(kakao):
            out.append(Msg(k['source'], KAKAO_ID_BASE + k['id'],
                           datetime.fromisoformat(k['posted_at']),
                           (k['text'] or '').strip(), k['sender'] or 'Без имени',
                           bool(k['truncated']), retry=True))
    by_key: dict[str, list[int]] = {}
    for r in rows:
        if not r['source'].startswith('kakao/'):
            by_key.setdefault(r['source'], []).append(r['message_id'])
    for key, ids in by_key.items() if tg else ():
        try:
            entity = await tg.get_entity(key.split('/')[0])
            msgs = await tg.get_messages(entity, ids=ids)
        except Exception as e:  # чат убрали или он недоступен — не повторяем
            print(f'Повтор: {key} — {type(e).__name__}', file=sys.stderr)
            continue
        title = getattr(entity, 'title', None)
        for m in msgs:
            if m and not m.action:  # удалённое сообщение — None
                chats = tuple(x for x in {title, sender_chat(m)} if x)
                out.append(Msg(key, m.id, m.date, (m.message or '').strip(), sender_name(m),
                               chats=chats, photo=bool(m.photo), retry=True))
    return sorted(out, key=lambda x: x.date)


# ---------- главный проход ----------

async def run() -> int:
    sources = json.loads((HERE / 'sources.json').read_text(encoding='utf-8'))
    db = Db()
    parser = Parser()
    state = db.state()
    start_state = dict(state)

    tg = None
    tg_broken = False
    if ONLY != 'kakao':
        tg = TelegramClient(StringSession(os.environ['TG_SESSION']),
                            int(os.environ['TG_API_ID']), os.environ['TG_API_HASH'],
                            device_model='JobBox ingest', app_version='1.0')
        await tg.connect()
        if not await tg.is_user_authorized():
            # Kakao разбираем всё равно — Telegram для него не нужен.
            print('Telegram: сессия недействительна — нужен новый TG_SESSION', file=sys.stderr)
            await tg.disconnect()
            tg, tg_broken = None, True

    stats = {'messages': 0, 'no_phone': 0, 'duplicate': 0, 'bump': 0,
             'skip': 0, 'hold': 0, 'new': 0, 'update': 0, 'error': 0,
             'same_title': 0, 'cut_bump': 0, 'region_retry': 0, 'region_saved': 0,
             'retry': 0, 'retry_failed': 0}
    new_titles, upd_titles, skipped, errors = [], [], [], []
    done_ids: dict[str, int] = {}

    def mark_done(m: Msg) -> None:
        # Повтор после ошибки уже позади состояния — его не двигает.
        if not m.retry:
            done_ids[m.key] = max(done_ids.get(m.key, 0), m.id)

    try:
        batch = (await fetch(tg, sources, state)) if tg else []
        batch += fetch_kakao(db, sources, state)
        batch.sort(key=lambda x: x.date)
        # Повторы после ошибки — после новых: новые важнее, если упрёмся в MAX_PARSE.
        batch += await fetch_retries(tg, db, {(m.key, m.id) for m in batch})
        for m in batch:
            key = m.key
            stats['retry' if m.retry else 'messages'] += 1
            text = m.text
            h = text_hash(text) if text else 'empty'
            base = {'source': key, 'message_id': m.id,
                    'posted_at': m.date.isoformat(), 'text_hash': h}
            phones = phones_of(text)
            cut = '; текст обрезан уведомлением' if m.truncated else ''
            if not phones and not m.truncated:
                stats['no_phone'] += 1
                db.log(m.retry, **base, decision='skip',
                       note='нет телефона: ' + no_phone_kind(text)
                       + (' + картинка' if m.photo else ''))
                mark_done(m)
                continue

            norm = norm_text(text)
            base.update(phones=phones, text_norm=norm)
            # Тот же текст — или почти тот же пост с тем же телефоном
            # (рекрутер поменял время, «срочно», цену): поднять, без модели.
            # Обрезанный текст Kakao — сравнить с началом прежних постов.
            prev = db.seen(h)
            similar = None
            # Обрезанный повтор, первая копия которого пропущена (телефон был
            # за обрезкой): полный текст с тех пор мог стать карточкой —
            # найти её по началу текста и поднять, а не считать повтором.
            look = not prev or (m.truncated and is_skipped(prev))
            if look and phones:
                similar = db.similar(phones, norm, prefix=m.truncated)
            if look and not similar and m.truncated:
                similar = db.prefix_match(key, norm)
            revived = bool(prev and similar)
            if similar:
                prev = similar
            if not prev and not phones:
                stats['no_phone'] += 1
                db.log(m.retry, **base, decision='skip',
                       note='нет телефона: ' + no_phone_kind(text)
                       + (' + картинка' if m.photo else '') + cut)
                mark_done(m)
                continue
            if prev:
                why = (f'похоже на прежний пост на {round(similar["ratio"] * 100)}%{cut}'
                       if similar else None)
                if is_skipped(prev):
                    stats['duplicate'] += 1
                    db.log(m.retry, **base, decision='duplicate', note='тот же текст пропущен ранее')
                else:
                    last = db.last_bump(prev['slugs'])
                    if last and datetime.now(timezone.utc) - last < BUMP_EVERY:
                        stats['duplicate'] += 1
                        db.log(m.retry, **base, decision='duplicate', slugs=prev['slugs'],
                               note=f'поднято меньше часа назад{"; " + why if why else ""}')
                    else:
                        if not DRY:
                            db.rpc('ingest_bump', {'p_slugs': prev['slugs']})
                        stats['bump'] += 1
                        stats['cut_bump'] += revived
                        db.log(m.retry, **base, decision='bump', slugs=prev['slugs'], note=why)
                mark_done(m)
                continue

            if parser.calls >= MAX_PARSE:
                break  # остальное — в следующий запуск (состояние не двигаем)

            try:
                cands = db.rpc('ingest_find_by_phones', {'p_phones': phones})
                # Несколько вакансий в одном тексте — модель разбирает каждую
                # часть отдельно (split_parts).
                pairs, reasons = [], []
                region_retry = False
                for part, who in split_parts(text):
                    dec = parser.decide(part, who or m.sender, m.date, cands)
                    ours = None if dec.items else ours_far_skip(dec.skip_reason)
                    if ours:
                        # Модель сочла далёким наш город — ещё раз с подсказкой.
                        stats['region_retry'] += 1
                        region_retry = True
                        dec = parser.decide(part, who or m.sender, m.date, cands,
                                            hint=OURS_HINT.format(places=ours))
                        stats['region_saved'] += bool(dec.items)
                    pairs += [(it, part) for it in dec.items]
                    if dec.skip_reason:
                        reasons.append(dec.skip_reason)
                # Далёкие города отсекаем сами: модель иногда пропускает их.
                far = [it for it, _ in pairs if is_far(it.ad.place, it.ad.title)]
                pairs = [(it, part) for it, part in pairs if it not in far]
                # Сомнительное — не в ленту, а владельцу на проверку (очередь
                # «Добавить объявление», ingest_hold). Запрещённое (платное
                # трудоустройство, ночная сфера, деньги вперёд…) владельцу не
                # шлём — решение и так понятно: пропуск.
                banned = [it for it, _ in pairs if it.moderation.verdict == 'forbidden']
                held = [(it, part) for it, part in pairs if it.moderation.verdict == 'doubtful']
                pairs = [(it, part) for it, part in pairs if it.moderation.verdict == 'ok']
                banned_note = ('запрещено: ' + '; '.join(
                    it.moderation.reason or 'forbidden' for it in banned)) if banned else None
                held_note = None
                if held:
                    if not DRY:
                        db.rpc('ingest_hold', {'p': {
                            'source': key, 'message_id': m.id, 'source_text': text,
                            'text_hash': h,
                            'items': [to_item(it, part, cands, m.chats) for it, part in held]}})
                    stats['hold'] += 1
                    held_note = 'на проверке: ' + '; '.join(
                        it.moderation.reason or it.moderation.verdict for it, _ in held)
                if not pairs and held:
                    db.log(m.retry, **base, decision='hold', note=held_note[:500])
                elif not pairs:
                    reason = (banned_note if banned
                              else far_reason(far[0].ad.place, far[0].ad.title) if far
                              else (reasons[0] if reasons else ''))[:200] or None
                    if region_retry and reason:
                        reason = f'{reason} (повторно)'
                    stats['skip'] += 1
                    skipped.append(reason or '—')
                    db.log(m.retry, **base, decision='skip', note=reason)
                else:
                    slugs, kinds, picks = [], set(), []
                    for it, part in pairs:
                        # Две части не обновляют одну карточку: вторая — новая.
                        upd, why = pick_update(it.action, it.update_slug, it.ad.title,
                                               cands, slugs)
                        if why in PICK_NOTES:
                            picks.append(PICK_NOTES[why])
                        if why == 'same_title':
                            stats['same_title'] += 1
                        if upd:
                            slug = upd
                            kinds.add('update')
                            upd_titles.append(it.ad.title)
                        else:
                            slug = slugify(it.slug_hint, h, m.slug_prefix)
                            n = 2
                            while slug in slugs or (not DRY and db.slug_taken(slug)):
                                slug = f'{slugify(it.slug_hint, h, m.slug_prefix)}-{n}'
                                n += 1
                            kinds.add('new')
                            new_titles.append(f'{it.ad.title} ({it.ad.place})')
                        row = to_row(it, slug, part, m.chats)
                        if not DRY:
                            db.rpc('ingest_upsert_ad', {'p': row})
                        slugs.append(slug)
                    kind = 'new' if 'new' in kinds else 'update'
                    stats[kind] += 1
                    note = '; '.join(x for x in [cut[2:], *dict.fromkeys(picks),
                                                 OURS_NOTE if region_retry else None,
                                                 held_note, banned_note] if x) or None
                    db.log(m.retry, **base, decision=kind, slugs=slugs,
                           note=note[:500] if note else None)
            except Exception as e:  # одно сообщение не должно ронять весь проход
                # Повтор не удался — о нём уже сообщали при первой ошибке.
                if m.retry:
                    stats['retry_failed'] += 1
                else:
                    stats['error'] += 1
                    errors.append(f'{key}#{m.id}: {type(e).__name__}: {str(e)[:200]}')
                db.log(m.retry, **base, decision='error', note=str(e)[:500])
            mark_done(m)

        # Состояние: до последнего обработанного по каждому источнику.
        for key in state:
            target = done_ids.get(key, start_state.get(key, 0))
            if parser.calls < MAX_PARSE:
                target = state[key]  # всё прочитанное разобрано
            if target != start_state.get(key):
                db.save_state(key, target)

        # Репозиторий публичный: в лог GitHub — только цифры, без текстов.
        # Подробности по каждому сообщению — в базе (feed_ingest_log).
        summary = make_summary(stats, len(new_titles), len(upd_titles), errors,
                               None if DRY else db.active_ads())
        print(summary)
        if parser.calls:
            print(f'OpenAI ({MODEL}): {parser.calls} разборов, '
                  f'токенов {parser.tokens_in}/{parser.tokens_out}')
        if tg and not DRY and (stats['new'] or stats['update'] or stats['error']):
            await tg.send_message(os.environ.get('INGEST_REPORT_TO', 'me'), summary,
                                  silent=not stats['error'])
    finally:
        if tg:
            await tg.disconnect()
    if tg_broken:
        return 2
    return 1 if stats['error'] and not (stats['new'] or stats['update']) else 0


def make_summary(stats, new, updated, errors, active) -> str:
    """Короткий отчёт в Telegram: только цифры."""
    now = datetime.now(KST)
    repeats = updated + stats['bump'] + stats['duplicate']
    lines = [
        f'JobBox {now:%H:%M}',
        f'Сообщений: {stats["messages"]}',
        f'Новых: {new}',
        f'Повторов: {repeats}'
        + (f' (по заголовку: {stats["same_title"]})' if stats['same_title'] else '')
        + (f' (обрезанных по началу: {stats["cut_bump"]})' if stats['cut_bump'] else ''),
        f'Не работа: {stats["skip"] + stats["no_phone"]}',
    ]
    if stats['hold']:
        lines.append(f'На проверку: {stats["hold"]}')
    if stats['region_retry']:
        lines.append(f'Наш регион, разобрано повторно: {stats["region_retry"]}, '
                     f'в ленту: {stats["region_saved"]}')
    if stats['retry']:
        lines.append(f'После ошибки разобрано повторно: '
                     f'{stats["retry"] - stats["retry_failed"]} из {stats["retry"]}')
    if active is not None:
        lines.append(f'В ленте: {active}')
    if errors:
        lines.append(f'Ошибок: {len(errors)} — {errors[0][:120]}')
    return '\n'.join(lines)


if __name__ == '__main__':
    sys.stdout.reconfigure(encoding='utf-8')
    sys.exit(asyncio.run(run()))
