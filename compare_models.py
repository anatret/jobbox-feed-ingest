"""Сравнение моделей разбора на реальных сообщениях (переход с gpt-4.1-mini,
которую OpenAI отключает 14.01.2027).

Запуск — .github/workflows/compare-models.yml (вручную), в очереди сборщика
(concurrency feed-ingest): нужна та же сессия Telegram.
  1. Выборка сообщений за неделю, которые разбирала модель (new, update,
     skip, hold), с исходными текстами из Telegram / kakao_inbox.
  2. Каждое разбирается так же, как в ingest.py (Parser, split_parts,
     кандидаты по телефонам, повтор с подсказкой, отсев далёких), каждой
     настройкой из CONFIGS; «Сейчас» — время сообщения + 15 минут.
  3. В лог — только числа; тексты и ответы — в results.json, который workflow
     шифрует открытым ключом compare_pubkey.pem (закрытый — только у
     владельца): репозиторий публичный.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Optional


from ingest import (HERE, KAKAO_ID_BASE, KST, OURS_HINT, Db, Parser, is_far,
                    ours_far_skip, phones_of, sender_name, split_parts)

ALL_CONFIGS = {
    'mini': {'model': 'gpt-4.1-mini'},
    'mini-2': {'model': 'gpt-4.1-mini'},
    'luna-none': {'model': 'gpt-6-luna', 'effort': 'none'},
    'luna-low': {'model': 'gpt-6-luna', 'effort': 'low'},
    'luna-medium': {'model': 'gpt-6-luna', 'effort': 'medium'},
    # Инструкция с main (prompt_main.md кладут рядом в ветке с правкой prompt.md):
    # сравнить правку инструкции с тем, что работает сейчас.
    'luna-main': {'model': 'gpt-6-luna', 'effort': 'low', 'prompt': 'prompt_main.md'},
    'mini-main': {'model': 'gpt-4.1-mini', 'prompt': 'prompt_main.md'},
}
# COMPARE_CONFIGS — имена через запятую (первое — с чем сравнивают остальные).
CONFIGS = {k: ALL_CONFIGS[k] for k in
           (os.environ.get('COMPARE_CONFIGS') or 'mini,mini-2,luna-none,luna-low,luna-medium').split(',')}
BASE = next(iter(CONFIGS))
# COMPARE_MODE=funnel — случайные сообщения, дошедшие до модели (как есть, без
# долей по решениям), за COMPARE_DAYS дней; COMPARE_N — сколько.
MODE = os.environ.get('COMPARE_MODE') or 'strata'
# COMPARE_MODE=fair — обновления и новые (2 : 1) с карточками, какими они были до
# сообщения: job_listings хранит уже переписанную им карточку, и повтор на ней
# всегда «совпадает» (ошибка проверки 21.12.2026).
# Цена за 1 млн токенов: вход, кэшированный вход, выход (рассуждение — как выход).
PRICE = {'gpt-4.1-mini': (0.40, 0.10, 1.60), 'gpt-6-luna': (0.10, 0.01, 0.50)}
STRATA = {'new': 25, 'update': 10, 'skip': 20, 'hold': 5}
SEED = 15122026


# ---------- fetch ----------

def log_rows(db: Db, since: str, *decisions: str) -> list[dict]:
    out: list[dict] = []
    while True:
        r = db.http.get('/feed_ingest_log', params={
            'select': 'id,source,message_id,decision,note,slugs,created_at',
            'decision': f'in.({",".join(decisions)})', 'created_at': f'gte.{since}',
            'order': 'created_at.asc,id.asc', 'limit': '1000', 'offset': str(len(out))})
        r.raise_for_status()
        out += r.json()
        if len(r.json()) < 1000:
            return out


def pick_sample(db: Db) -> list[dict]:
    since = (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()
    rnd = random.Random(SEED)
    out = []
    if MODE == 'fair':
        days = int(os.environ.get('COMPARE_DAYS') or 7)
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        n = int(os.environ.get('COMPARE_N') or 90)
        for decision, k in (('update', n * 2 // 3), ('new', n // 3)):
            rows = log_rows(db, since, decision)
            out += rnd.sample(rows, min(k, len(rows)))
        return out
    if MODE == 'funnel':
        days = int(os.environ.get('COMPARE_DAYS') or 6)
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        rows = []
        for decision in ('new', 'update', 'skip', 'hold'):
            r = db.http.get('/feed_ingest_log', params={
                'select': 'source,message_id,decision,note,created_at',
                'decision': f'eq.{decision}', 'created_at': f'gte.{since}',
                'phones': 'neq.{}', 'limit': '5000'})
            r.raise_for_status()
            rows += [x for x in r.json() if not (x.get('note') or '').startswith('нет телефона')]
        return rnd.sample(rows, min(int(os.environ.get('COMPARE_N') or 120), len(rows)))
    for decision, n in STRATA.items():
        r = db.http.get('/feed_ingest_log', params={
            'select': 'source,message_id,decision,note,created_at',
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

def pipeline(parser: Parser, m: dict, cands: list[dict]) -> dict:
    """Как главный проход ingest.py: части, повтор с подсказкой, далёкие.
    «Сейчас» — через 15 минут после сообщения, как в обычном запуске."""
    when = datetime.fromisoformat(m['date'])
    now = when.astimezone(KST) + timedelta(minutes=15)
    items, reasons, retried = [], [], 0
    for part, who in split_parts(m['text']):
        dec = parser.decide(part, who or m['sender'], when, cands, now=now)
        ours = None if dec.items else ours_far_skip(dec.skip_reason)
        if ours:
            retried += 1
            dec = parser.decide(part, who or m['sender'], when, cands,
                                hint=OURS_HINT.format(places=ours), now=now)
        items += dec.items
        if dec.skip_reason:
            reasons.append(dec.skip_reason)
    far = [it for it in items if is_far(it.ad.place, it.ad.title)]
    items = [it for it in items if it not in far]
    return {'items': [it.model_dump() for it in items], 'reasons': reasons,
            'far': len(far), 'retried': retried}


def run_one(m: dict, name: str, cfg: dict) -> dict:
    parser = Parser(cfg['model'], cfg.get('effort', 'low'))
    if cfg.get('prompt'):
        parser.instructions = (HERE / cfg['prompt']).read_text(encoding='utf-8')
    t0 = time.monotonic()
    try:
        res = pipeline(parser, m, m['cands'])
    except Exception as e:
        res = {'error': f'{type(e).__name__}: {str(e)[:200]}'}
    res.update(sec=time.monotonic() - t0, calls=parser.calls, tin=parser.tokens_in,
               cached=parser.tokens_cached, tout=parser.tokens_out,
               reasoning=parser.tokens_reasoning)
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
    }


FIELDS = ['action', 'update_slug', 'verdict', 'city', 'audience', 'job_kind', 'rhythm',
          'shifts', 'hourly_rate', 'pay_amounts', 'has_shuttle', 'needs_car', 'urgent']


def action(res: dict) -> str:
    """Что стало бы в ленте: new / update (сохранили бы карточку) / hold / forbidden / skip."""
    if 'error' in res:
        return 'error'
    ok = [it for it in res.get('items', []) if it['moderation']['verdict'] == 'ok']
    if ok:
        return 'new' if any(it['action'] == 'new' for it in ok) else 'update'
    v = [it['moderation']['verdict'] for it in res.get('items', [])]
    return {'doubtful': 'hold'}.get(v[0], v[0]) if v else 'skip'


def first_seen(db: Db, slug: str) -> Optional[str]:
    """Когда карточка впервые появилась в журнале сборщика (None — не от сборщика)."""
    r = db.http.get('/feed_ingest_log', params={
        'select': 'created_at', 'slugs': f'cs.{{{slug}}}', 'order': 'created_at.asc', 'limit': '1'})
    r.raise_for_status()
    return r.json()[0]['created_at'] if r.json() else None


def restore_cards(sample: list[dict]) -> None:
    """m['cands'] — карточки, какими их видела модель в момент m: переписанные
    позже разбираем заново из сообщения, которое было в карточке тогда."""
    db = Db()
    since = (datetime.now(timezone.utc) - timedelta(days=60)).isoformat()
    hist: dict[str, list[dict]] = {}
    for x in log_rows(db, since, 'new', 'update'):
        for s in x['slugs'] or []:
            hist.setdefault(s, []).append(x)
    need: dict[int, dict] = {}
    plan = []
    for m in sample:
        ph = phones_of(m['text'])
        for c in db.rpc('ingest_find_by_phones', {'p_phones': ph}) if ph else []:
            h = hist.get(c['slug'], [])
            old = [x for x in h if x['created_at'] < m['created_at']]
            if h and not old:
                continue  # карточки ещё не было
            if h and h[-1]['id'] != old[-1]['id']:
                need[old[-1]['id']] = old[-1]
                plan.append((m, c, old[-1]))
            else:
                plan.append((m, c, None))
    texts = {x['id']: x for x in asyncio.run(fetch_texts(list(need.values())))}

    def reparse(x: dict):
        try:
            return x['id'], pipeline(Parser('gpt-6-luna', 'low'), x, [])['items']
        except Exception:
            return x['id'], []

    with ThreadPoolExecutor(16) as ex:
        items = dict(ex.map(reparse, texts.values()))
    lost = 0
    for m in sample:
        m['cands'] = []
    for m, c, x in plan:
        c = dict(c)
        if x:
            its = items.get(x['id']) or []
            if len(its) != len(x['slugs']):
                lost += 1
                m['lost'] = m.get('lost', 0) + 1
                continue
            a = its[x['slugs'].index(c['slug'])]['ad']
            c.update(title=a['title'], place=a['place'], work_description=a['work'],
                     is_active=True, restored=True)
        m['cands'].append(c)
    print(f'Карточек-кандидатов: {len(plan)}, восстановлено прежних: '
          f'{sum(bool(x) for *_, x in plan) - lost}, не удалось: {lost}')


def outcome(res: dict) -> str:
    v = [it['moderation']['verdict'] for it in res.get('items', [])]
    if 'error' in res:
        return 'error'
    if 'ok' in v:
        return 'ok'
    return v[0] if v else 'skip'


def compare(sample: list[dict]) -> None:
    db = Db()
    if MODE == 'fair':
        restore_cards(sample)
    for m in sample:
        m['res'] = {}
        if MODE == 'fair':
            continue
        ph = phones_of(m['text'])
        cands = db.rpc('ingest_find_by_phones', {'p_phones': ph}) if ph else []
        if m.get('created_at'):
            # Только карточки, которые были в момент разбора этого сообщения
            # (иначе модель видит карточку, сделанную из него же).
            seen = {c['slug']: first_seen(db, c['slug']) for c in cands}
            cands = [c for c in cands if not seen[c['slug']] or seen[c['slug']] < m['created_at']]
        m['cands'] = cands
    jobs = [(i, name, cfg) for i in range(len(sample)) for name, cfg in CONFIGS.items()]
    print(f'Сообщений: {len(sample)}, прогонов: {len(jobs)}')

    def run(job):
        i, name, cfg = job
        return i, name, run_one(sample[i], name, cfg)

    with ThreadPoolExecutor(16) as ex:
        for i, name, res in ex.map(run, jobs):
            sample[i]['res'][name] = res

    # Итог в лог — только числа.
    print('\nНастройка: ошибок | сек на сообщение (медиана / макс) | вызовов | '
          'токенов на вызов: вход (кэш) / выход (рассуждение) | $ на 1000 вызовов | '
          'повторов с подсказкой | итог: ok / doubtful / forbidden / пропуск')
    for name, cfg in CONFIGS.items():
        rs = [m['res'][name] for m in sample]
        secs = sorted(r['sec'] for r in rs)
        calls = max(sum(r['calls'] for r in rs), 1)
        tin = sum(r['tin'] for r in rs) / calls
        tc = sum(r['cached'] for r in rs) / calls
        tout = sum(r['tout'] for r in rs) / calls
        treas = sum(r['reasoning'] for r in rs) / calls
        p_in, p_c, p_out = PRICE[cfg['model']]
        cost = ((tin - tc) * p_in + tc * p_c + tout * p_out) / 1e6 * 1000
        oc = [outcome(r) for r in rs]
        print(f'  {name:12} {oc.count("error"):2} | {secs[len(secs) // 2]:5.1f} / {secs[-1]:5.1f} | '
              f'{calls:3} | {tin:5.0f} ({tc:5.0f}) / {tout:4.0f} ({treas:4.0f}) | ${cost:.2f} | '
              f'{sum(r.get("retried", 0) for r in rs):2} | '
              f'{oc.count("ok")} / {oc.count("doubtful")} / {oc.count("forbidden")} / {oc.count("skip")}')
        errs: dict[str, int] = {}
        for r in rs:
            if 'error' in r:
                errs[r['error'][:60]] = errs.get(r['error'][:60], 0) + 1
        for e, c in errs.items():
            print(f'      ошибка ×{c}: {e}')

    acts = ['new', 'update', 'hold', 'forbidden', 'skip', 'error']
    print('\nЧто стало бы в ленте (new / update / hold / forbidden / skip / error); в журнале было: '
          + ' / '.join(str(sum(m['decision'] == d for m in sample)) for d in ('new', 'update', 'hold', 'skip')))
    for name in CONFIGS:
        a = [action(m['res'][name]) for m in sample]
        print(f'  {name:12} ' + ' / '.join(str(a.count(x)) for x in acts))
    for name in CONFIGS:
        if name == BASE:
            continue
        moves: dict[str, int] = {}
        for m in sample:
            k = f"{action(m['res'][BASE])}→{action(m['res'][name])}"
            if k.split('→')[0] != k.split('→')[1]:
                moves[k] = moves.get(k, 0) + 1
        print(f'  {BASE} → {name}: ' + ', '.join(f'{k} {v}' for k, v in sorted(moves.items(), key=lambda x: -x[1])))

    print(f'\nСовпадение с {BASE}')
    for name in CONFIGS:
        if name == BASE:
            continue
        same_oc = same_n = n = fn = 0
        fs = {f: 0 for f in FIELDS}
        for m in sample:
            a, b = m['res'][BASE], m['res'][name]
            if 'error' in a or 'error' in b:
                continue
            n += 1
            same_oc += outcome(a) == outcome(b)
            same_n += len(a['items']) == len(b['items'])
            if a['items'] and b['items']:
                fn += 1
                ba, bb = brief(a['items'][0]), brief(b['items'][0])
                for f in FIELDS:
                    fs[f] += ba[f] == bb[f]
        print(f'  {name:12} итог {same_oc}/{n}, карточек столько же {same_n}/{n}; '
              f'поля первой карточки (из {fn}): ' + ', '.join(f'{f} {v}' for f, v in fs.items()))

    (HERE / 'results.json').write_text(json.dumps(sample, ensure_ascii=False, indent=1),
                                       encoding='utf-8')


def main() -> None:
    rows = pick_sample(Db())
    sample = asyncio.run(fetch_texts(rows))
    print(f'Выборка: {len(rows)}, с текстом: {len(sample)}; по решениям: '
          + ', '.join(f'{d} {sum(x["decision"] == d for x in sample)}' for d in STRATA))
    print('Настройки: ' + ', '.join(CONFIGS) + (f'; режим {MODE}'))
    compare(sample)


if __name__ == '__main__':
    main()
