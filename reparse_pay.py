"""Разово (14.12): заново разобрать оплату карточек, где модель перепутала,
за какой срок сумма.

Дневную сумму («90 000 вон, оплата на следующий день») модель записывала как
за час — приложение умножало её на 8 часов; «120 000 вон, платят раз в
неделю» — как за неделю; сокращение «2900» (= 2 900 000 в месяц) — как
«2900 вон/час». Правила в prompt.md поправлены; этот скрипт находит такие
карточки ленты и разбирает их заново тем же Parser.decide, что и сборщик:
последнее сообщение, из которого карточка записана (feed_ingest_log, new /
update → text_norm), с самой карточкой в кандидатах. Пишет только оплату:
pay_text, pay_amounts, pay_rhythm, hourly_rate.

В лог — только номера, суммы и единицы: репозиторий публичный.

Переменные окружения: как у ingest.py; REPARSE_WRITE=1 — записать в базу
(без неё — только показать, что получится).
"""

from __future__ import annotations

import os
import re
from datetime import datetime

from ingest import Db, Parser, norm_title

WRITE = os.environ.get('REPARSE_WRITE') == '1'

# Число до 9 999 перед «вон/час», не хвост числа «10 320».
SMALL_HOURLY = re.compile(r'(?<!\d)(?<!\d )\d{1,4}\s*вон\s*/\s*час')

# Как clean_pay_amounts в базе (миграция 20261214150000_pay_units_guard).
RANGES = {'hour': (9000, 30000), 'day': (30000, 1000000),
          'week': (250000, 5000000), 'month': (500000, 15000000)}


def clean(items: list[dict]) -> list[dict]:
    out = set()
    for i in items:
        who, unit, amount = i.get('who'), i.get('unit'), round(i.get('amount') or 0)
        if who not in ('men', 'women', 'any') or unit not in RANGES:
            continue
        if unit == 'hour' and amount > 30000:
            unit = 'day'
        if unit == 'week' and amount < 250000:
            unit = 'day'
        lo, hi = RANGES[unit]
        if lo <= amount <= hi:
            out.add((who, unit, amount))
    return [{'who': w, 'amount': a, 'unit': u} for w, u, a in sorted(out)]


def suspicious(card: dict) -> bool:
    for a in card.get('pay_amounts') or []:
        if a.get('unit') == 'hour' and not 9000 <= a.get('amount', 0) <= 30000:
            return True
        if a.get('unit') == 'week' and a.get('amount', 0) < 250000:
            return True
    if (card.get('hourly_rate') or 0) > 30000:
        return True
    return bool(SMALL_HOURLY.search(card.get('pay_text') or ''))


def short(amounts: list[dict]) -> str:
    return ' '.join(f'{a["who"][0]}{a["amount"]}/{a["unit"]}' for a in amounts) or '—'


def flags(pay: str) -> str:
    out = []
    if SMALL_HOURLY.search(pay):
        out.append('«N вон/час» меньше 10 000')
    if re.search(r'в неделю', pay):
        out.append('«в неделю»')
    if re.search(r'\d\s*вон\s*/\s*час|в час', pay):
        out.append('ставка в час')
    return ', '.join(out) or 'чисто'


def main() -> None:
    db = Db()
    parser = Parser()
    cards: list[dict] = []
    while True:
        r = db.http.get('/job_listings', params={
            'select': 'slug,title,place,work_description,is_active,pay_text,'
                      'pay_amounts,pay_rhythm,hourly_rate',
            'is_active': 'eq.true', 'in_contour': 'is.false', 'status': 'eq.open',
            'order': 'slug', 'offset': str(len(cards)), 'limit': '1000'})
        r.raise_for_status()
        page = r.json()
        cards += page
        if len(page) < 1000:
            break
    todo = [c for c in cards if suspicious(c)]
    print(f'Активных карточек: {len(cards)}, с подозрительной оплатой: {len(todo)}'
          f'{"" if WRITE else " — только проверка, без записи"}')

    done = 0
    for n, card in enumerate(todo, 1):
        r = db.http.get('/feed_ingest_log', params={
            'select': 'text_norm,created_at', 'slugs': f'cs.{{{card["slug"]}}}',
            'decision': 'in.(new,update)', 'text_norm': 'not.is.null',
            'order': 'created_at.desc', 'limit': '1'})
        r.raise_for_status()
        rows = r.json()
        old = f'{short(card["pay_amounts"])} ({card["pay_rhythm"]}, ставка {card["hourly_rate"]})'
        if not rows:
            print(f'{n:2}. было {old} → нет исходного сообщения в журнале')
            continue
        dec = parser.decide(rows[0]['text_norm'], 'автор объявления',
                            datetime.fromisoformat(rows[0]['created_at']), [card])
        items = dec.items
        item = (next((i for i in items if i.update_slug == card['slug']), None)
                or next((i for i in items if norm_title(i.ad.title) == norm_title(card['title'])), None)
                or (items[0] if len(items) == 1 else None))
        if item is None:
            print(f'{n:2}. было {old} → модель не вернула эту карточку ({len(items)} шт.)')
            continue
        a = item.ad
        amounts = clean([p.model_dump() for p in a.pay_amounts])
        rate = a.hourly_rate if a.hourly_rate and 9000 <= a.hourly_rate <= 30000 else None
        print(f'{n:2}. было {old} [{flags(card["pay_text"] or "")}]\n'
              f'    стало {short(amounts)} ({a.rhythm}, ставка {rate}) [{flags(a.pay)}]')
        if WRITE:
            w = db.http.patch('/job_listings', params={'slug': f'eq.{card["slug"]}'},
                              headers={'Prefer': 'return=minimal'},
                              json={'pay_text': a.pay, 'pay_amounts': amounts,
                                    'pay_rhythm': a.rhythm, 'hourly_rate': rate})
            w.raise_for_status()
            done += 1

    print(f'Записано: {done}' if WRITE else 'Проверка закончена, в базу ничего не записано')
    print(f'OpenAI: вызовов {parser.calls}, токенов {parser.tokens_in} вход, '
          f'{parser.tokens_out} выход')


if __name__ == '__main__':
    main()
