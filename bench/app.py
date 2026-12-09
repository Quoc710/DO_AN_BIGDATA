"""Web interface of the benchmark tool: http://localhost:8090"""
import copy, json
from pathlib import Path

from flask import Flask, jsonify, request, send_file, abort

import runner as R
import i18n

app = Flask(__name__)
run = R.Runner()


def list_runs():
    out = []
    if R.DATA.exists():
        for d in sorted(R.DATA.iterdir(), reverse=True):
            if (d / 'cau-hinh.json').exists():
                st = (d / 'trang-thai.txt').read_text().strip() if (d / 'trang-thai.txt').exists() else '?'
                out.append({'name': d.name, 'status': st, 'report': (d / 'bao-cao.html').exists()})
    return out


@app.get('/')
def index():
    return (Path(__file__).parent / 'index.html').read_text(encoding='utf-8')


@app.get('/api/langs')
def langs():
    return jsonify({'languages': i18n.available(), 'default': i18n.DEFAULT})


@app.get('/api/i18n/<code>')
def strings(code):
    code = i18n.normalize(code)
    return jsonify({'lang': code, 'strings': i18n.load(code), 'name': i18n.available()[code]})


@app.get('/api/defaults')
def defaults():
    return jsonify({'default': R.DEFAULT, 'quick': R.QUICK, 'min_mem': R.MIN_MEM, 'host': safe_host()})


def safe_host():
    try:
        return run.host_info()
    except Exception as e:
        return {'error': str(e)}


def parse_cfg(body):
    cfg = copy.deepcopy(R.DEFAULT)
    cfg['lang'] = i18n.normalize(body.get('lang'))
    if body.get('mode') == 'quick':
        cfg.update(copy.deepcopy(R.QUICK))
    for k in ('label', 'repeats', 'workers', 'rest', 'query_copies', 'query_reps'):
        if k in body and body[k] not in ('', None):
            cfg[k] = body[k] if k == 'label' else int(body[k])
    if body.get('rates'):
        cfg['rates'] = sorted({int(x) for x in str(body['rates']).replace(';', ',').split(',') if str(x).strip()})
    if body.get('systems'):
        cfg['systems'] = {k: bool(body['systems'].get(k)) for k in R.DEFAULT['systems']}
    if body.get('long'):
        for k in ('rate', 'minutes', 'preload'):
            v = body['long'].get(k)
            if v not in ('', None):
                cfg['long'][k] = int(float(v))
    for k, v in (body.get('resources') or {}).items():
        if k in cfg['resources']:
            cfg['resources'][k] = [float(v[0]), int(v[1])]
    return cfg


@app.post('/api/check')
def check():
    cfg = parse_cfg(request.get_json(force=True))
    lang = cfg['lang']
    errors, warns = run.preflight(cfg, lang)
    A, B = run.plan(cfg)
    s = cfg['systems']
    minutes = len(A) * (2.2 + cfg['rest'] / 60) + len(B) * (3.2 + cfg['rest'] / 60)
    minutes += (8 if A else 0) + (12 if B else 0)
    minutes += (3 + cfg['query_copies'] * 0.7) if s.get('query_pg') else 0
    minutes += (3 + cfg['query_copies'] * 1.2) if s.get('query_es') else 0
    if s.get('long'):
        L = cfg['long']
        nl = 2 if L['preload'] > 0 else 1
        minutes += nl * (L['minutes'] + 1.5 + cfg['rest'] / 60) + L['preload'] / 10_000_000 * 6 + 2 + (1 if L['preload'] else 0)
        if L['rate'] > 4000:
            warns.append(i18n.tr(lang, 'The long run should use a rate below the breaking point of A row by row (about 4,000 logs/s); the paper uses 2,500.'))
    nruns = len(A) + len(B) + (len(run.long_runs_for(cfg)) if s.get('long') else 0)
    return jsonify({'errors': errors, 'warnings': warns, 'runs': nruns, 'minutes': round(minutes), 'config': cfg})


@app.post('/api/start')
def start():
    body = request.get_json(force=True)
    try:
        if body.get('resume'):
            run.start_run(None, resume_dir=R.DATA / Path(body['resume']).name, lang=i18n.normalize(body.get('lang')))
        else:
            cfg = parse_cfg(body)
            errors, _ = run.preflight(cfg, cfg['lang'])
            if errors:
                return jsonify({'ok': False, 'errors': errors}), 400
            run.start_run(cfg)
    except Exception as e:
        return jsonify({'ok': False, 'errors': [str(e)]}), 400
    return jsonify({'ok': True})


@app.post('/api/stop')
def stop():
    run.stop_flag = True
    return jsonify({'ok': True})


@app.get('/api/status')
def status():
    s = {k: v for k, v in run.state.items() if k != 't_start'}
    s['log'] = s.get('log', [])[-60:]
    s['runs'] = list_runs()
    return jsonify(s)


@app.get('/ket-qua/<name>/<path:f>')
def files(name, f):
    p = (R.DATA / Path(name).name / f).resolve()
    if not str(p).startswith(str(R.DATA.resolve())) or not p.is_file():
        abort(404)
    return send_file(p)


@app.post('/api/rebuild/<name>')
def rebuild(name):
    from report import build_report
    lang = i18n.normalize(request.args.get('lang') or (request.get_json(silent=True) or {}).get('lang'))
    build_report(R.DATA / Path(name).name, lang)
    return jsonify({'ok': True, 'lang': lang})


if __name__ == '__main__':
    R.DATA.mkdir(parents=True, exist_ok=True)
    app.run(host='0.0.0.0', port=8090, threaded=True)
