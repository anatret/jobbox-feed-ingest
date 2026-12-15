"""Сравнение моделей разбора на реальных сообщениях (переход с gpt-4.1-mini,
которую OpenAI отключает 14.01.2027).

Запуск — .github/workflows/compare-models.yml (вручную), в очереди сборщика
(concurrency feed-ingest): нужна та же сессия Telegram.
  1. Выборка сообщений за неделю, которые разбирала модель (new, update,
     skip, hold), с исходными текстами из Telegram / kakao_inbox.
  2. Каждое разбирается так же, как в ingest.py (split_parts, кандидаты по
     телефонам, тот же промпт и схема), каждой настройкой из CONFIGS.
  3. В лог — только числа; тексты и ответы — в results.json, который workflow
     шифрует открытым ключом compare_pubkey.pem (закрытый — только у
     владельца): репозиторий публичный.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import httpx

from ingest import (DECISION_SCHEMA, HERE, KAKAO_ID_BASE, KST, Db, Decision,
                    phones_of, sender_name, split_parts)

CONFIGS = {
    'mini': {'model': 'gpt-4.1-mini', 'temperature': 0},
    'luna-none': {'model': 'gpt-6-luna', 'reasoning': {'effort': 'none'}},
    'luna-low': {'model': 'gpt-6-luna', 'reasoning': {'effort': 'low'}},
    'luna-medium': {'model': 'gpt-6-luna', 'reasoning': {'effort': 'medium'}},
}
# Цена за 1 млн токенов: вход, кэшированный вход, выход (рассуждение — как выход).
PRICE = {'gpt-4.1-mini': (0.40, 0.10, 1.60), 'gpt-6-luna': (0.10, 0.01, 0.50)}
STRATA = {'new': 25, 'update': 10, 'skip': 20, 'hold': 5}
SEED = 15122026


# ---------- fetch ----------

def pick_sample(db: Db) -> list[dict]:
    since = (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()
    rnd = random.Random(SEED)
    out = []
    for decision, n in STRATA.items():
        r = db.http.get('/feed_ingest_log', params={
            'select': 'source,message_id,decision,note',
            'decision': f'eq.{decision}', 'created_at': f'gte.{since}',
            'phones': 'neq.{}', 'order': 'created_at.desc', 'limit': '1000'})
        r.raise_for_status()
        rows = [x for x in r.json() if not (x.get('note') or '').startswith('нет телефона')]
        out += rnd.sample(rows, min(n, len(rows)))
    return out


async def fetch_texts(rows: list[dict]) -> list[dict]:
    from telethon import TelegramClient
    from telethon.sessions import StringSession

    db = Db()
    out = []
    kakao = [x for x in rows if x['source'].startswith('kakao/')]
    for x in kakao:
        r = db.http.get('/kakao_inbox', params={
            'select': 'text,sender,posted_at', 'id': f'eq.{x["message_id"] - KAKAO_ID_BASE}'})
        r.raise_for_status()
        if r.json():
            k = r.json()[0]
            out.append({**x, 'text': k['text'], 'sender': k['sender'] or 'Без имени',
                        'date': k['posted_at']})
    tg = TelegramClient(StringSession(os.environ['TG_SESSION']),
                        int(os.environ['TG_API_ID']), os.environ['TG_API_HASH'],
                        device_model='JobBox ingest', app_version='1.0')
    await tg.connect()
    try:
        by_chat: dict[str, list[dict]] = {}
        for x in rows:
            if not x['source'].startswith('kakao/'):
                by_chat.setdefault(x['source'].split('/')[0], []).append(x)
        for chat, items in by_chat.items():
            entity = await tg.get_entity(chat)
            msgs = await tg.get_messages(entity, ids=[x['message_id'] for x in items])
            for x, m in zip(items, msgs):
                if m and m.message:
                    out.append({**x, 'text': m.message.strip(), 'sender': sender_name(m),
                                'date': m.date.isoformat()})
    finally:
        await tg.disconnect()
    return out


# ---------- compare ----------

def model_input(msg_text: str, sender: str, when: datetime, candidates: list[dict]) -> str:
    """Как Parser.decide в ingest.py (без подсказки)."""
    cand = '\n'.join(
        f'- slug={c["slug"]} | {c["title"]} | {c.get("place") or ""} | '
        f'{(c.get("work_description") or "")[:160]} | '
        f'{"активна" if c["is_active"] else "снята"}'
        for c in candidates) or '(нет)'
    now = datetime.now(KST)
    return (f'Сейчас: {now:%d.%m.%Y %H:%M} по Корее.\n'
            f'Сообщение от «{sender}», {when.astimezone(KST):%d.%m.%Y %H:%M}:\n'
            f'<message>\n{msg_text}\n</message>\n\n'
            f'Существующие карточки с этими телефонами:\n{cand}')


def call(ai: httpx.Client, instructions: str, cfg: dict, user: str) -> dict:
    t0 = time.monotonic()
    body = {**cfg, 'instructions': instructions, 'input': user,
            'text': {'format': {'type': 'json_schema', 'name': 'job_ad_decision',
                                'strict': True, 'schema': DECISION_SCHEMA}}}
    try:
        r = ai.post('/responses', json=body)
    except Exception as e:
        return {'error': f'{type(e).__name__}', 'sec': time.monotonic() - t0}
    sec = time.monotonic() - t0
    if r.status_code != 200:
        return {'error': f'{r.status_code}: {r.text[:300]}', 'sec': sec}
    data = r.json()
    u = data.get('usage') or {}
    res = {'sec': sec, 'in': u.get('input_tokens', 0),
           'cached': (u.get('input_tokens_details') or {}).get('cached_tokens', 0),
           'out': u.get('output_tokens', 0),
           'reasoning': (u.get('output_tokens_details') or {}).get('reasoning_tokens', 0)}
    for item in data.get('output') or []:
        for part in item.get('content') or []:
            if part.get('type') == 'output_text':
                try:
                    res['decision'] = Decision.model_validate_json(part['text']).model_dump()
                except Exception as e:
                    res['error'] = f'schema: {type(e).__name__}'
                return res
            if part.get('type') == 'refusal':
                res['error'] = 'refusal'
                return res
    res['error'] = 'empty'
    return res


def brief(item: dict) -> dict:
    a = item['ad']
    return {
        'action': item['action'], 'update_slug': item.get('update_slug'),
        'verdict': item['moderation']['verdict'], 'city': a['city'],
        'audience': a['audience'], 'job_kind': a['job_kind'], 'rhythm': a['rhythm'],
        'shifts': sorted(a['shifts']), 'hourly_rate': a.get('hourly_rate'),
        'pay_amounts': sorted((p['who'], p['unit'], p['amount']) for p in a['pay_amounts']),
        'has_shuttle': a['has_shuttle'], 'needs_car': a['needs_car'], 'urgent': a['urgent'],
        'visas': (a.get('visas') or '').replace(' ', ''), 'age': a.get('age') or '',
    }


FIELDS = ['action', 'update_slug', 'verdict', 'city', 'audience', 'job_kind', 'rhythm',
          'shifts', 'hourly_rate', 'pay_amounts', 'has_shuttle', 'needs_car', 'urgent',
          'visas', 'age']


def compare(sample: list[dict]) -> None:
    db = Db()
    instructions = (HERE / 'prompt.md').read_text(encoding='utf-8')
    ai = httpx.Client(base_url='https://api.openai.com/v1', timeout=300, headers={
        'Authorization': f'Bearer {os.environ["OPENAI_API_KEY"]}',
        'Content-Type': 'application/json'})

    jobs = []  # (msg index, part index, config, user)
    for i, m in enumerate(sample):
        cands = db.rpc('ingest_find_by_phones', {'p_phones': phones_of(m['text'])}) \
            if phones_of(m['text']) else []
        m['parts'] = []
        for j, (part, who) in enumerate(split_parts(m['text'])):
            user = model_input(part, who or m['sender'], datetime.fromisoformat(m['date']), cands)
            m['parts'].append({'text': part, 'cands': [c['slug'] for c in cands], 'res': {}})
            for name, cfg in CONFIGS.items():
                jobs.append((i, j, name, cfg, user))
    print(f'Сообщений: {len(sample)}, частей: {sum(len(m["parts"]) for m in sample)}, '
          f'вызовов: {len(jobs)}')

    def run(job):
        i, j, name, cfg, user = job
        return i, j, name, call(ai, instructions, cfg, user)

    with ThreadPoolExecutor(8) as ex:
        for i, j, name, res in ex.map(run, jobs):
            sample[i]['parts'][j]['res'][name] = res

    # Итог в лог — только числа.
    print('\nНастройка: ошибок | сек (медиана / макс) | токенов на разбор: вход (кэш) / выход (рассуждение) | $ на 1000 разборов')
    for name, cfg in CONFIGS.items():
        rs = [p['res'][name] for m in sample for p in m['parts']]
        ok = [r for r in rs if 'decision' in r]
        secs = sorted(r['sec'] for r in rs)
        n = max(len(ok), 1)
        tin = sum(r['in'] for r in ok) / n
        tc = sum(r['cached'] for r in ok) / n
        tout = sum(r['out'] for r in ok) / n
        treas = sum(r['reasoning'] for r in ok) / n
        p_in, p_c, p_out = PRICE[cfg['model']]
        cost = ((tin - tc) * p_in + tc * p_c + tout * p_out) / 1e6 * 1000
        print(f'  {name:12} {len(rs) - len(ok):3} | {secs[len(secs) // 2]:5.1f} / {secs[-1]:5.1f} | '
              f'{tin:6.0f} ({tc:5.0f}) / {tout:5.0f} ({treas:5.0f}) | ${cost:.2f}')
        errs = {}
        for r in rs:
            if 'error' in r:
                errs[r['error'][:60]] = errs.get(r['error'][:60], 0) + 1
        for e, c in errs.items():
            print(f'      ошибка ×{c}: {e}')

    print('\nСовпадение с mini (по частям, где обе ответили): пропуск/карточка, число карточек, поля первой карточки')
    for name in CONFIGS:
        if name == 'mini':
            continue
        same_skip = same_n = both = 0
        field_same = {f: 0 for f in FIELDS}
        field_n = 0
        for m in sample:
            for p in m['parts']:
                a, b = p['res'].get('mini', {}), p['res'].get(name, {})
                if 'decision' not in a or 'decision' not in b:
                    continue
                both += 1
                ia, ib = a['decision']['items'], b['decision']['items']
                same_skip += (not ia) == (not ib)
                same_n += len(ia) == len(ib)
                if ia and ib:
                    field_n += 1
                    ba, bb = brief(ia[0]), brief(ib[0])
                    for f in FIELDS:
                        field_same[f] += ba[f] == bb[f]
        print(f'  {name}: частей {both}, пропуск/карточка {same_skip}/{both}, '
              f'число карточек {same_n}/{both}; поля (из {field_n}): '
              + ', '.join(f'{f} {v}' for f, v in field_same.items()))

    (HERE / 'results.json').write_text(json.dumps(sample, ensure_ascii=False, indent=1),
                                       encoding='utf-8')


def main() -> None:
    rows = pick_sample(Db())
    sample = asyncio.run(fetch_texts(rows))
    print(f'Выборка: {len(rows)}, с текстом: {len(sample)}; по решениям: '
          + ', '.join(f'{d} {sum(x["decision"] == d for x in sample)}' for d in STRATA))
    compare(sample)


if __name__ == '__main__':
    main()
