"""Compute statistics and build the self-contained HTML report (charts embedded) for one measurement."""
import base64, io, json, sys, textwrap
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, NullLocator
import numpy as np
import pandas as pd
from scipy import stats as st

from i18n import tr, num, normalize

LANG = 'en'  # language of the report being built (set by build_report)


def _(text, **kw):
    return tr(LANG, text, **kw)

REF = Path(__file__).parent / 'reference'
INK, MUTED, GRID = '#1f1f1d', '#6b6a63', '#e6e5e0'
COL = {'A1': '#2a78d6', 'A2': '#7a5bd6', 'B': '#eb6834'}
def LAB():
    return {'A1': _('A: row by row'), 'A2': _('A: batched'), 'B': _('B: Kafka, Spark, Elasticsearch')}
plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 10, 'axes.edgecolor': GRID, 'axes.labelcolor': MUTED,
                     'xtick.color': MUTED, 'ytick.color': MUTED, 'axes.titlecolor': INK})
DEFAULT_RES = {'postgres': [1.0, 512], 'app': [1.5, 768], 'kafka': [1.0, 1024], 'elasticsearch': [1.5, 1200],
               'spark_master': [1.0, 1536], 'spark_worker_1': [0.75, 1024], 'spark_worker_2': [0.75, 1024]}


def vn(v, d=0):
    return num(LANG, v, d)


def ci(x):
    x = np.asarray(x, float)
    x = x[~np.isnan(x)]
    n = len(x)
    if n == 0:
        return np.nan, np.nan
    h = st.t.ppf(0.975, n - 1) * x.std(ddof=1) / np.sqrt(n) if n > 1 else np.nan
    return x.mean(), h


def load_runs(d):
    frames = []
    a = d / 'ket-qua-A.csv'
    if a.exists():
        frames.append(pd.read_csv(a))
    b = d / 'ket-qua-B.csv'
    if b.exists():
        x = pd.read_csv(b)
        x['he_thong'] = 'B'
        frames.append(x)
    if not frames:
        return pd.DataFrame()
    df = pd.concat(frames, ignore_index=True)
    for c in ['rate', 'ti_le_mat_pct', 'throughput_log_per_s', 'p50_ms', 'p95_ms', 'p99_ms', 'max_ms']:
        df[c] = pd.to_numeric(df[c], errors='coerce')
    return df


def summarize(df):
    rows = []
    for (s, r), g in df.groupby(['he_thong', 'rate']):
        o = {'sys': s, 'rate': int(r), 'n': len(g)}
        for c, k in [('ti_le_mat_pct', 'loss'), ('throughput_log_per_s', 'thr'), ('p50_ms', 'p50'), ('p95_ms', 'p95')]:
            o[k], o[k + '_ci'] = ci(g[c])
        o['p99_med'] = g.p99_ms.median()
        rows.append(o)
    return pd.DataFrame(rows)


def reference():
    try:
        a = pd.read_csv(REF / 'tong-hop.csv')
        b = pd.read_csv(REF / 'tong-hop-pipeline.csv')
    except FileNotFoundError:
        return pd.DataFrame()
    s = a[a.run_id.str.match(r'^pg-\d+-v2-r\d$')].assign(he_thong='A1')
    t = a[a.run_id.str.match(r'^pgb-\d+-r\d$')].assign(he_thong='A2')
    k = b[b.run_id.str.match(r'^kf-\d+-r\d$')].assign(he_thong='B')
    return summarize(pd.concat([s, t, k]))


def png(fig):
    buf = io.BytesIO()
    fig.savefig(buf, format='png', dpi=160, bbox_inches='tight')
    plt.close(fig)
    return base64.b64encode(buf.getvalue()).decode()


def base_ax(ax, rates, title, ylab):
    ax.grid(axis='y', color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    for s in ('top', 'right', 'left'):
        ax.spines[s].set_visible(False)
    ax.tick_params(length=0)
    ax.set_title(title, loc='left', fontsize=11)
    ax.set_ylabel(ylab)
    ax.set_xticks(rates)
    gaps = np.diff(rates) if len(rates) > 1 else [1]
    tight = min(gaps) / max(rates[-1] - rates[0], 1) < 0.09  # neighbouring labels would overlap
    ax.set_xticklabels([vn(r) for r in rates], fontsize=8.5, rotation=35 if tight else 0, ha='right' if tight else 'center')
    ax.set_xlabel(_('Offered load (logs/s)'))


def chart_line(S, R, key, title, ylab, logy=False, ideal=False):
    rates = sorted(S.rate.unique())
    fig, ax = plt.subplots(figsize=(6.8, 3.9))
    if ideal:
        ax.plot(rates, rates, ls='--', color=MUTED, lw=1, label=_('Ideal (stored = offered)'))
    for s in ['A1', 'A2', 'B']:
        g = S[S.sys == s].sort_values('rate')
        if g.empty:
            continue
        ax.errorbar(g.rate, g[key], yerr=g.get(key + '_ci'), color=COL[s], marker='o', ms=4, lw=1.8, capsize=3, label=LAB()[s])
        if R is not None and not R.empty:
            r = R[(R.sys == s) & (R.rate.isin(rates))].sort_values('rate')
            if not r.empty:
                ax.plot(r.rate, r[key], color=COL[s], lw=1, ls=':', alpha=0.6)
    if R is not None and not R.empty:
        ax.plot([], [], color=MUTED, ls=':', lw=1, label=_('Numbers in the paper (reference machine)'))
    if logy:
        ax.set_yscale('log')
        ax.yaxis.set_minor_locator(NullLocator())
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, p: vn(v, 0 if v >= 1 else 1)))
    base_ax(ax, rates, title, ylab)
    ax.legend(frameon=False, fontsize=8)
    return png(fig)


def chart_loss(S):
    rates = sorted(S.rate.unique())
    systems = [s for s in ['A1', 'A2', 'B'] if s in set(S.sys)]
    fig, ax = plt.subplots(figsize=(6.8, 3.6))
    gap = min(np.diff(rates)) if len(rates) > 1 else 1000
    w = gap * 0.8 / max(len(systems), 1)
    for i, s in enumerate(systems):
        g = S[S.sys == s].set_index('rate').reindex(rates)
        ax.bar(np.array(rates) + (i - (len(systems) - 1) / 2) * w, g.loss, w, color=COL[s], label=LAB()[s],
               yerr=g.loss_ci, error_kw=dict(ecolor=INK, lw=0.8, capsize=2))
    base_ax(ax, rates, _('Loss rate (mean, ± 95% CI)'), '%')
    ax.legend(frameon=False, fontsize=8, loc='upper left')
    return png(fig)


def chart_cpu(d, prefix, title):
    p = d / 'docker-stats.csv'
    if not p.exists():
        return None
    ds = pd.read_csv(p)
    ds = ds[ds.run_id.str.match(rf'^{prefix}-\d+-r\d+$')]
    if ds.empty:
        return None
    ds['rate'] = ds.run_id.str.extract(r'-(\d+)-r').astype(int)
    P = ds.pivot_table(index='rate', columns='container', values='cpu_tb_pct', aggfunc='mean')
    rates = list(P.index)
    fig, ax = plt.subplots(figsize=(6.8, 3.8))
    palette = ['#eb6834', '#2a78d6', '#1a9e77', '#7a5bd6', '#b5893a', '#8f8a80', '#c44e9b']
    for i, c in enumerate(P.columns):
        ax.plot(rates, P[c], marker='o', ms=3.5, lw=1.5, color=palette[i % len(palette)], label=c.replace('la-', ''))
    base_ax(ax, rates, title, '% (100% = 1 CPU)')
    ax.legend(frameon=False, fontsize=7.5, loc='upper left', ncol=2)
    return png(fig), P.round(1)


def chart_query(d):
    pg, es = d / 'truy-van-pg.csv', d / 'truy-van-es.csv'
    if not pg.exists() and not es.exists():
        return None, None
    labs = [_('Q1 rare word'), _('Q2 common phrase'), _('Q3 count by level'), _('Q4 by service, 1 day'), _('Q5 latest 100 logs')]
    T = pd.DataFrame({_('Query'): labs})
    series = []
    if pg.exists():
        q = pd.read_csv(pg).sort_values('cau')
        no = q[q.nhan == 'khong-index'].trung_vi_ms.astype(float).values
        co = q[q.nhan == 'co-index'].trung_vi_ms.astype(float).values
        T[_('PostgreSQL without index (ms)')] = no
        T[_('PostgreSQL with index (ms)')] = co
        series += [(no, '#2a78d6', _('PostgreSQL without index')), (co, '#7a5bd6', _('PostgreSQL with index'))]
    if es.exists():
        e = pd.read_csv(es).sort_values('cau')
        ev = e.trung_vi_ms.astype(float).values
        T['Elasticsearch (ms)'] = ev
        T[_('Result count')] = e.ket_qua.values
        series.append((ev, '#eb6834', 'Elasticsearch'))
    x = np.arange(5)
    w = 0.8 / len(series)
    fig, ax = plt.subplots(figsize=(6.8, 3.9))
    for i, (vals, col, lab) in enumerate(series):
        ax.bar(x + (i - (len(series) - 1) / 2) * w, np.maximum(vals, 0.05), w, color=col, label=lab)
    ax.set_yscale('log')
    ax.yaxis.set_minor_locator(NullLocator())
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, p: vn(v, 0 if v >= 1 else 1)))
    ax.grid(axis='y', color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    for s in ('top', 'right', 'left'):
        ax.spines[s].set_visible(False)
    ax.tick_params(length=0)
    ax.set_xticks(x)
    ax.set_xticklabels([l.split(' ', 1)[0] + '\n' + textwrap.fill(l.split(' ', 1)[1], 13) for l in labs], fontsize=8)
    ax.set_ylabel(_('ms (log scale)'))
    ax.set_ylim(0.05, max(float(np.max(v)) for v, _c, _l in series) * 40)  # head-room so the legend does not cover bars
    ax.set_title(_('Query time (median)'), loc='left', fontsize=11)
    ax.legend(frameon=False, fontsize=8, loc='upper right')
    return png(fig), T


def tests(df):
    out = []
    for r in sorted(df.rate.unique()):
        for a, b in [('B', 'A1'), ('B', 'A2'), ('A2', 'A1')]:
            x, y = df[(df.he_thong == a) & (df.rate == r)], df[(df.he_thong == b) & (df.rate == r)]
            if len(x) < 3 or len(y) < 3:
                continue
            row = {_('Load'): vn(r), _('Comparison'): _('{a} vs {b}', a=a, b=b)}
            for c, lab in [('throughput_log_per_s', _('p throughput')), ('ti_le_mat_pct', _('p loss')), ('p50_ms', _('p p50'))]:
                try:
                    # all values identical (e.g. 0% loss on both sides): the difference is exactly zero, p = 1
                    # (newer SciPy versions return NaN here, older ones returned 1)
                    same = np.ptp(np.concatenate([x[c].to_numpy(float), y[c].to_numpy(float)])) == 0
                    p = 1.0 if same else st.mannwhitneyu(x[c], y[c], alternative='two-sided').pvalue
                    row[lab] = num(LANG, p, 3)
                except ValueError:
                    row[lab] = 'n/a'
            out.append(row)
    return pd.DataFrame(out)


def long_section(d):
    p = d / 'chay-dai.csv'
    if not p.exists():
        return ''
    S = pd.read_csv(p)
    P = pd.read_csv(d / 'chay-dai-theo-phut.csv') if (d / 'chay-dai-theo-phut.csv').exists() else pd.DataFrame()
    M = pd.read_csv(d / 'chay-dai-theo-doi.csv') if (d / 'chay-dai-theo-doi.csv').exists() else pd.DataFrame()
    name = lambda r: _('Empty table') if r.nap_san == 0 else _('Table preloaded with {rows} rows', rows=vn(r.nap_san))
    colr = lambda pre: '#2a78d6' if pre == 0 else '#eb6834'
    ref = None
    try:
        R = pd.read_csv(REF / 'chay-dai-dot-dau.csv')
        if set(S.rate) == {2500} and set(S.phut) == {30}:
            ref = R
    except FileNotFoundError:
        pass
    rows = []
    for _, r in S.iterrows():
        rows.append({_('Run'): name(r), _('Final rows'): vn(r.tong_dong_cuoi), _('Size'): f'{vn(r.dung_luong_mb)} MB',
                     _('Loss'): f'{vn(r.ti_le_mat_pct, 2)}%', 'Throughput': vn(r.throughput_log_per_s),
                     'p50 (ms)': vn(r.p50_ms, 1), 'p95 (ms)': vn(r.p95_ms, 1), _('p99 mean (ms)'): vn(r.p99_ms, 1), _('p99 max (ms)'): vn(r.p99_max_ms, 1),
                     _('PostgreSQL CPU'): f'{vn(r.pg_cpu_tb_pct)}%', _('App CPU'): f'{vn(r.app_cpu_tb_pct)}%',
                     _('Autovacuum (times seen)'): str(int(r.autovacuum_lan_thay)), 'Checkpoint': '' if pd.isna(r.checkpoint_tang) else str(int(r.checkpoint_tang))})
    if ref is not None:
        for tag, lab in [('trong', _('First round: empty table')), ('lon', _('First round: 10-million-row table'))]:
            g = ref[(ref.bang == tag) & (ref.phut >= 4)]
            rows.append({_('Run'): lab, _('Loss'): f'{vn(100 * (1 - g.da_luu.sum() / g.can_nhan.sum()), 2)}%', 'Throughput': vn(g.throughput_log_per_s.mean()),
                         'p50 (ms)': vn(g.p50_ms.mean(), 1), 'p95 (ms)': vn(g.p95_ms.mean(), 1), _('p99 mean (ms)'): vn(g.p99_ms.mean(), 1),
                         _('p99 max (ms)'): vn(g.p99_ms.max(), 1)})
    T = pd.DataFrame(rows)
    L = S.iloc[0]
    out = [f'<section><h2>{_("Long run on a large table")}</h2><p class="note">' + _('A row by row, {rate} logs/s continuously for {minutes} minutes per run. ', rate=vn(L.rate), minutes=L.phut)
           + _('Numbers in the table start from minute 4 (the first 3 minutes are warm-up). Loss, throughput and latency are computed per minute and then averaged.')
           + (_(' The two "First round" rows are the numbers in the paper (load generator running on Windows; the latency of the empty-table run has 61 ms of clock error subtracted).') if ref is not None else '')
           + '</p>' + table_html(T)]
    if not P.empty:
        fig, axs = plt.subplots(1, 2, figsize=(9.6, 3.6))
        for k, (ax, col, title) in enumerate([(axs[0], 'p50_ms', _('p50 per minute')), (axs[1], 'p99_ms', _('p99 per minute'))]):
            for run, g in P.groupby('run_id', sort=False):
                pre = g.nap_san.iloc[0]
                ax.plot(g.phut, g[col], color=colr(pre), lw=1.8, marker='o', ms=2.5, label=(_('Empty table') if pre == 0 else _('Preloaded {millions} million rows', millions=vn(pre / 1e6, 1))))
            if ref is not None:
                for tag, pre in [('trong', 0), ('lon', 1)]:
                    g = ref[ref.bang == tag]
                    ax.plot(g.phut, g[col], color=colr(pre), lw=1, ls=':', alpha=0.7)
                ax.plot([], [], color=MUTED, ls=':', lw=1, label=_('First round (in the paper)'))
            ax.grid(axis='y', color=GRID, lw=0.8); ax.set_axisbelow(True)
            for sp in ('top', 'right', 'left'):
                ax.spines[sp].set_visible(False)
            ax.tick_params(length=0); ax.set_title(title, loc='left', fontsize=11); ax.set_xlabel(_('Minute')); ax.set_ylabel('ms')
            vals = pd.concat([P[col], ref[col]]) if ref is not None else P[col]
            top = vals.quantile(0.9) * 1.8 if len(vals) > 5 else None
            if top:
                ax.set_ylim(0, max(top, 1))
            if k == 0:
                ax.legend(frameon=False, fontsize=8)
        out.append(f'<img src="data:image/png;base64,{png(fig)}"><p class="note">' + _('The vertical axis is cut near the top to show the trend; a few warm-up points may fall outside the frame.') + '</p>')
    if not M.empty:
        fig, axs = plt.subplots(1, 2, figsize=(9.6, 3.4))
        for run, g in M.groupby('run_id', sort=False):
            pre = S[S.run_id == run].nap_san.iloc[0] if run in set(S.run_id) else 0
            lab = _('Empty table') if pre == 0 else _('Preloaded {millions} million rows', millions=vn(pre / 1e6, 1))
            axs[0].plot(g.giay / 60, pd.to_numeric(g.pg_cpu_pct, errors='coerce'), color=colr(pre), lw=1.2, label=lab)
        if not P.empty:
            for run, g in P.groupby('run_id', sort=False):
                pre = g.nap_san.iloc[0]
                axs[1].plot(g.phut, g.throughput_log_per_s, color=colr(pre), lw=1.8, marker='o', ms=2.5)
            axs[1].axhline(S.rate.iloc[0], color=MUTED, ls='--', lw=1)
        for ax, title, yl in [(axs[0], _('PostgreSQL CPU (every 5 seconds)'), _('% (100% = 1 CPU)')), (axs[1], _('Throughput per minute'), _('logs/s'))]:
            ax.grid(axis='y', color=GRID, lw=0.8); ax.set_axisbelow(True)
            for sp in ('top', 'right', 'left'):
                ax.spines[sp].set_visible(False)
            ax.tick_params(length=0); ax.set_title(title, loc='left', fontsize=11); ax.set_xlabel(_('Minute')); ax.set_ylabel(yl)
        axs[0].set_ylim(0, 110); axs[0].legend(frameon=False, fontsize=8)
        out.append(f'<img src="data:image/png;base64,{png(fig)}">')
    return ''.join(out) + '</section>'


def table_html(df):
    return df.to_html(index=False, border=0, classes='t', na_rep='')


def build_report(d, lang=None):
    global LANG
    d = Path(d)
    cfg = json.loads((d / 'cau-hinh.json').read_text())
    LANG = normalize(lang or cfg.get('lang'))
    df = load_runs(d)
    parts = []
    same = cfg.get('resources') == DEFAULT_RES
    R = reference() if same else None
    m = cfg.get('may', {})
    res_rows = ''.join(f'<tr><td>{k}</td><td>{v[0]}</td><td>{v[1]} MB</td></tr>' for k, v in cfg['resources'].items())
    parts.append(f'''<section><h2>{_("Configuration that was run")}</h2>
<p>{_("Machine: {cpus} CPUs for Docker, {mem} GB RAM, {os}, Docker {docker}. Started: {started}.", cpus=m.get("cpus"), mem=m.get("mem_gb"), os=m.get("os"), docker=m.get("docker"), started=cfg.get("bat_dau"))}
{_("Loads: {rates} logs/s; {repeats} runs per level; each run 90 seconds (30 warm-up + 60 measured).", rates=", ".join(vn(r) for r in cfg["rates"]), repeats=cfg["repeats"])}</p>
<table class="t"><tr><th>{_("Component")}</th><th>CPU</th><th>RAM</th></tr>{res_rows}</table>
<p class="note">{_("Same configuration as the paper: the faint dotted lines are the paper's numbers (reference machine Ryzen 5 7535HS) for comparison.") if same else _("The configuration differs from the paper, so the reference numbers are not drawn.")}</p></section>''')
    if not df.empty:
        S = summarize(df)
        show = S.copy()
        show[_('System')] = show.sys.map(LAB())
        show[_('Load')] = show.rate.map(vn)
        show[_('Loss')] = [f'{vn(a, 2)} ± {vn(b, 2)}%' if not np.isnan(b) else f'{vn(a, 2)}%' for a, b in zip(show.loss, show.loss_ci)]
        show['Throughput'] = [f'{vn(a)} ± {vn(b)}' if not np.isnan(b) else vn(a) for a, b in zip(show.thr, show.thr_ci)]
        show['p50 (ms)'] = [f'{vn(a, 1)} ± {vn(b, 1)}' if not np.isnan(b) else vn(a, 1) for a, b in zip(show.p50, show.p50_ci)]
        show['p95 (ms)'] = show.p95.map(lambda v: vn(v, 1))
        show[_('p99 median (ms)')] = show.p99_med.map(lambda v: vn(v, 1))
        show[_('Runs')] = show.n
        parts.append(f'<section><h2>{_("Log ingestion")}</h2>' + table_html(show[[_('System'), _('Load'), _('Runs'), _('Loss'), 'Throughput', 'p50 (ms)', 'p95 (ms)', _('p99 median (ms)')]]))
        parts.append(f'<img src="data:image/png;base64,{chart_line(S, R, "thr", _("Throughput (mean, ± 95% CI)"), _("logs/s"), ideal=True)}">')
        parts.append(f'<img src="data:image/png;base64,{chart_line(S, R, "p50", _("Latency p50 (log scale)"), "ms", logy=True)}">')
        parts.append(f'<img src="data:image/png;base64,{chart_loss(S)}">')
        T = tests(df)
        if not T.empty:
            parts.append(f'<h3>{_("Mann-Whitney test (two-sided)")}</h3><p class="note">' + _('A p below 0.05 means the difference is unlikely to be due to chance. With 5 runs per side, the smallest possible p is 0.008. No correction for multiple comparisons; a non-significant result does not prove equivalence.') + '</p>' + table_html(T))
        else:
            parts.append('<p class="note">' + _('At least 3 runs per level are needed for a statistical test.') + '</p>')
        parts.append('</section>')
        for prefix, title in [('pg', _('CPU per container, A row by row')), ('pgb', _('CPU per container, A batched')),
                              ('kf', _('CPU per container, B'))]:
            r = chart_cpu(d, prefix, title)
            if r:
                img, P = r
                P.index = [vn(i) for i in P.index]
                parts.append(f'<section><h2>{title}</h2><img src="data:image/png;base64,{img}">'
                             + P.reset_index().rename(columns={'index': _('Load (logs/s)')}).to_html(index=False, border=0, classes='t') + '</section>')
    parts.append(long_section(d))
    img, T = chart_query(d)
    if img:
        parts.append(f'<section><h2>{_("Queries ({rows} rows)", rows=vn(cfg.get("query_copies", 10) * 500_000))}</h2><img src="data:image/png;base64,{img}">'
                     + table_html(T) + '</section>')
    html = f'''<!DOCTYPE html><html lang="{LANG}"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>{_('Results')} {d.name}</title><style>
:root{{--bg:#fafaf8;--fg:#1f1f1d;--mut:#6b6a63;--line:#e6e5e0;--card:#fff}}
@media (prefers-color-scheme: dark){{:root{{--bg:#1b1b19;--fg:#ecebe6;--mut:#a3a29b;--line:#34332f;--card:#232320}} img{{background:#fff;border-radius:6px}}}}
body{{margin:0;background:var(--bg);color:var(--fg);font:15px/1.55 system-ui,-apple-system,Segoe UI,sans-serif}}
main{{max-width:900px;margin:0 auto;padding:24px 16px 60px}} h1{{font-size:24px;margin:0 0 4px}} h2{{font-size:18px;margin:0 0 10px}}
section{{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:18px;margin:16px 0}}
img{{max-width:100%;display:block;margin:12px 0}} .note{{color:var(--mut);font-size:13.5px}}
table.t{{border-collapse:collapse;width:100%;font-size:13px;display:block;overflow-x:auto}} table.t th,table.t td{{padding:6px 8px;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap}}
table.t th:first-child,table.t td:first-child{{text-align:left}} a{{color:#2a78d6}}
</style></head><body><main><h1>{_('Results')}: {d.name}</h1>
<p class="note">{_('Generated automatically by the Log Analytics benchmark tool. Raw data: ket-qua-A.csv, ket-qua-B.csv, docker-stats.csv, chay-dai*.csv, truy-van-*.csv in the same folder.')}</p>
{"".join(parts)}</main></body></html>'''
    (d / 'bao-cao.html').write_text(html, encoding='utf-8')
    return d / 'bao-cao.html'


if __name__ == '__main__':
    # usage: python report.py <results-folder> [lang]
    print(build_report(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None))
