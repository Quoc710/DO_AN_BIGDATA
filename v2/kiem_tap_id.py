"""Check that PostgreSQL and Elasticsearch return the same records for the five queries of
Tables 6 and 7, not only the same counts. For Q1 and Q2 the full sets of log ids are compared
(ILIKE form, tsvector form and Elasticsearch match_phrase); for Q3 and Q4 the per-group
counts; for Q5 the 100 newest ids, allowing for ties at the cut-off timestamp.
Writes v2/ket-qua/kiem-tap-id.txt. Needs PostgreSQL on localhost:5432 and Elasticsearch on
localhost:9200 with the tables/indexes log_q (Apache) and log_h (HDFS) loaded."""
import hashlib, json, os, sys, urllib.request
from pathlib import Path
import psycopg2

OUT = Path(os.environ.get('OUT_FILE', Path(__file__).resolve().parent / 'ket-qua' / 'kiem-tap-id.txt'))
ES = os.environ.get('ES_URL', 'http://127.0.0.1:9200')

def es(method, path, body=None):
    req = urllib.request.Request(ES + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(r.read())

def es_ids(index, query):
    pit = es('POST', f'/{index}/_pit?keep_alive=5m')['id']
    ids, after = [], None
    while True:
        body = {'size': 10000, 'query': query, '_source': False, 'pit': {'id': pit, 'keep_alive': '5m'}, 'sort': [{'_shard_doc': 'asc'}]}
        if after: body['search_after'] = after
        hits = es('POST', '/_search', body)['hits']['hits']
        if not hits: break
        ids += [int(h['_id']) for h in hits]; after = hits[-1]['sort']
    es('DELETE', '/_pit', {'id': pit})
    return ids

def digest(ids): return hashlib.sha256(','.join(map(str, sorted(ids))).encode()).hexdigest()[:16]

SETS = {
    'log_q': dict(
        Q1=("message ILIKE '%forbidden%'", "msg_tsv @@ phraseto_tsquery('simple','forbidden')", {'match_phrase': {'message': 'forbidden'}}),
        Q2=("message ILIKE '%error state%'", "msg_tsv @@ phraseto_tsquery('simple','error state')", {'match_phrase': {'message': 'error state'}}),
        Q4=("ts >= '2026-01-10' AND ts < '2026-01-11'", {'range': {'ts': {'gte': '2026-01-10T00:00:00Z', 'lt': '2026-01-11T00:00:00Z', 'format': 'strict_date_optional_time'}}}),
        Q5="error"),
    'log_h': dict(
        Q1=("message ILIKE '%succeeded%'", "msg_tsv @@ phraseto_tsquery('simple','succeeded')", {'match_phrase': {'message': 'succeeded'}}),
        Q2=("message ILIKE '%is added to%'", "msg_tsv @@ phraseto_tsquery('simple','is added to')", {'match_phrase': {'message': 'is added to'}}),
        Q4=("ts >= '2008-11-10 10:00:00+00' AND ts < '2008-11-10 11:00:00+00'", {'range': {'ts': {'gte': '2008-11-10T10:00:00Z', 'lt': '2008-11-10T11:00:00Z', 'format': 'strict_date_optional_time'}}}),
        Q5="WARN"),
}

def main():
    con = psycopg2.connect(host=os.environ.get('PG_HOST', '127.0.0.1'), port=5432, user='loguser', password='logpass', dbname='logdb'); cur = con.cursor()
    lines = []; ok_all = True
    def say(s):
        print(s, flush=True); lines.append(s)
    for t, q in SETS.items():
        say(f'=== {t}')
        for k in ('Q1', 'Q2'):
            il, tv, eq = q[k]
            cur.execute(f'SELECT log_id FROM {t} WHERE {il}'); a = [r[0] for r in cur.fetchall()]
            cur.execute(f'SELECT log_id FROM {t} WHERE {tv}'); b = [r[0] for r in cur.fetchall()]
            c = es_ids(t, eq)
            sa, sb, sc = set(a), set(b), set(c)
            same = sa == sb == sc
            ok_all &= same
            say(f'{k}: ILIKE {len(sa):,} ({digest(a)})  tsvector {len(sb):,} ({digest(b)})  Elasticsearch {len(sc):,} ({digest(c)})  '
                f'identical={same}  only_ILIKE={len(sa - sc)} only_ES={len(sc - sa)} only_tsv={len(sb - sc)}')
        for k, field, where, query in (('Q3', 'level', 'TRUE', {'match_all': {}}), ('Q4', 'service_id', q['Q4'][0], q['Q4'][1])):
            cur.execute(f'SELECT {field}, count(*) FROM {t} WHERE {where} GROUP BY 1'); p = {str(x): n for x, n in cur.fetchall()}
            r = es('POST', f'/{t}/_search', {'size': 0, 'query': query, 'aggs': {'g': {'terms': {'field': field, 'size': 1000}}}})
            e = {b['key']: b['doc_count'] for b in r['aggregations']['g']['buckets']}
            same = p == e; ok_all &= same
            say(f'{k}: groups PG {len(p)} ES {len(e)} identical counts per group={same}')
        lvl = q['Q5']
        cur.execute(f"SELECT log_id, ts FROM {t} WHERE level = %s ORDER BY ts DESC LIMIT 100", (lvl,)); pr = cur.fetchall()
        cut = pr[-1][1]
        cur.execute(f"SELECT log_id FROM {t} WHERE level = %s AND ts > %s", (lvl, cut)); above = {r[0] for r in cur.fetchall()}
        cur.execute(f"SELECT log_id FROM {t} WHERE level = %s AND ts = %s", (lvl, cut)); tie = {r[0] for r in cur.fetchall()}
        r = es('POST', f'/{t}/_search', {'size': 100, 'query': {'term': {'level': lvl}}, 'sort': [{'ts': 'desc'}], '_source': False})
        e = {int(h['_id']) for h in r['hits']['hits']}; p = {x for x, _ in pr}
        same = above <= e and e <= above | tie and len(e) == 100
        ok_all &= same
        say(f'Q5: 100 newest {lvl}: {len(above)} rows strictly newer than the cut-off, {len(tie)} rows tied at it; '
            f'ES set consistent with PG (all strictly newer included, rest from the tie)={same}; identical sets={p == e}')
    say(f'ALL CONSISTENT={ok_all}')
    OUT.write_text('\n'.join(lines) + '\n', encoding='utf-8')

if __name__ == '__main__':
    main()
