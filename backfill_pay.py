"""Разовое дозаполнение pay_amounts у видимых объявлений ленты Jobbox.

Сборщик пишет pay_amounts только при разборе моделью, а одинаковые повторные
посты заново не разбираются — у старых карточек остаётся []. Этот скрипт
отдаёт модели только поле «Оплата» (pay_text) таких карточек, пачками, по тем
же правилам pay_amounts, что в prompt.md (строка «- pay_amounts:» берётся
оттуда же), и пишет результат только туда, где всё ещё [].

Запуск — .github/workflows/backfill-pay.yml (вручную). В лог — только числа:
репозиторий публичный, тексты объявлений не выводим.

Переменные окружения:
  OPENAI_API_KEY, SUPABASE_URL, SUPABASE_SERVICE_KEY, OPENAI_MODEL — как у ingest.py
  BACKFILL_LIMIT — не больше N карточек (по умолчанию все)
  BACKFILL_DRY_RUN=1 — не писать в базу, только посчитать
"""

from __future__ import annotations

import json
import os
import re
import sys
from collections import Counter
from pathlib import Path

import httpx

HERE = Path(__file__).parent
MODEL = os.environ.get('OPENAI_MODEL') or 'gpt-4.1-mini'
DRY = os.environ.get('BACKFILL_DRY_RUN') == '1'
LIMIT = int(os.environ.get('BACKFILL_LIMIT') or 0)
BATCH = 20

# Как clean_pay_amounts в базе (миграция 20261204120000_job_pay_amounts).
RANGES = {'hour': (5000, 100000), 'day': (30000, 1000000),
          'week': (100000, 5000000), 'month': (500000, 15000000)}

SCHEMA = {
    'type': 'object', 'additionalProperties': False, 'required': ['results'],
    'properties': {'results': {'type': 'array', 'items': {
        'type': 'object', 'additionalProperties': False,
        'required': ['n', 'pay_amounts'],
        'properties': {
            'n': {'type': 'integer'},
            'pay_amounts': {'type': 'array', 'items': {
                'type': 'object', 'additionalProperties': False,
                'required': ['who', 'amount', 'unit'],
                'properties': {
                    'who': {'type': 'string', 'enum': ['men', 'women', 'any']},
                    'amount': {'type': 'integer'},
                    'unit': {'type': 'string', 'enum': ['hour', 'day', 'week', 'month']},
                }}},
        }}}},
}


def pay_rule() -> str:
    for line in (HERE / 'prompt.md').read_text(encoding='utf-8').splitlines():
        if line.startswith('- pay_amounts:'):
            return line[2:]
    sys.exit('prompt.md: нет строки «- pay_amounts:»')


def clean(items: list[dict]) -> list[dict]:
    out = {(i['who'], i['unit'], int(i['amount'])) for i in items
           if i.get('who') in ('men', 'women', 'any') and i.get('unit') in RANGES
           and RANGES[i['unit']][0] <= i['amount'] <= RANGES[i['unit']][1]}
    return [{'who': w, 'amount': a, 'unit': u} for w, u, a in sorted(out)]


def main() -> None:
    url = os.environ['SUPABASE_URL'].rstrip('/')
    key = os.environ['SUPABASE_SERVICE_KEY']
    headers = {'apikey': key, 'Content-Type': 'application/json'}
    if not key.startswith('sb_'):
        headers['Authorization'] = f'Bearer {key}'
    db = httpx.Client(base_url=f'{url}/rest/v1', headers=headers, timeout=60)
    ai = httpx.Client(base_url='https://api.openai.com/v1', timeout=180, headers={
        'Authorization': f'Bearer {os.environ["OPENAI_API_KEY"]}',
        'Content-Type': 'application/json'})

    rows: list[dict] = []
    while True:
        r = db.get('/job_feed', params={
            'select': 'id,pay_text', 'pay_amounts': 'eq.[]', 'in_contour': 'is.false',
            'order': 'posted_at.desc,id', 'offset': str(len(rows)), 'limit': '1000'})
        r.raise_for_status()
        page = r.json()
        rows += page
        if len(page) < 1000:
            break
    todo = [x for x in rows if re.search(r'\d', x.get('pay_text') or '')]
    if LIMIT:
        todo = todo[:LIMIT]
    print(f'Без pay_amounts: {len(rows)}, с цифрами в оплате: {len(todo)} — разбираем')

    instructions = (
        'Тебе дают пронумерованные тексты поля «Оплата» из объявлений о работе в '
        'Корее. Для каждого верни pay_amounts по правилу ниже, n — номер текста. '
        'Ответ — по одному элементу results на каждый номер. Ставку переработки '
        '(переработка, сверхурочные, чаноп в час, ×1,5) отдельной суммой не пиши; '
        'сумма за день с переработкой («с чанобом 135 000») — пиши.\n\n' + pay_rule())
    stats = Counter()
    units = Counter()
    tokens = [0, 0]
    for start in range(0, len(todo), BATCH):
        part = todo[start:start + BATCH]
        user = '\n\n'.join(f'<pay n="{i}">\n{x["pay_text"]}\n</pay>'
                           for i, x in enumerate(part))
        resp = ai.post('/responses', json={
            'model': MODEL, 'instructions': instructions, 'input': user,
            'temperature': 0,
            'text': {'format': {'type': 'json_schema', 'name': 'pay_amounts',
                                'strict': True, 'schema': SCHEMA}}})
        if resp.status_code != 200:
            print(f'OpenAI {resp.status_code} на пачке {start // BATCH + 1}')
            stats['ошибка модели'] += len(part)
            continue
        data = resp.json()
        usage = data.get('usage') or {}
        tokens[0] += usage.get('input_tokens', 0)
        tokens[1] += usage.get('output_tokens', 0)
        text = next((c['text'] for o in data.get('output') or []
                     for c in o.get('content') or [] if c.get('type') == 'output_text'), None)
        if not text:
            stats['пустой ответ'] += len(part)
            continue
        got = {res['n']: res['pay_amounts'] for res in json.loads(text)['results']}
        for i, x in enumerate(part):
            if i not in got:
                stats['нет в ответе'] += 1
                continue
            amounts = clean(got[i])
            if not amounts:
                stats['суммы нет'] += 1
                continue
            for a in amounts:
                units[f'{a["who"]}/{a["unit"]}'] += 1
            if DRY:
                stats['нашлась (проверка)'] += 1
                continue
            w = db.patch('/job_listings', params={
                'id': f'eq.{x["id"]}', 'pay_amounts': 'eq.[]', 'in_contour': 'is.false'},
                headers={'Prefer': 'return=representation'},
                json={'pay_amounts': amounts})
            w.raise_for_status()
            stats['записано' if w.json() else 'уже заполнено'] += 1
        print(f'Пачка {start // BATCH + 1}: готово {min(start + BATCH, len(todo))} из {len(todo)}')

    print('Итог:', dict(stats))
    print('Кому / за что:', dict(units))
    print(f'OpenAI ({MODEL}): токенов {tokens[0]} вход, {tokens[1]} выход')


if __name__ == '__main__':
    main()
