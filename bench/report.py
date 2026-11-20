"""Tinh thong ke va tao trang bao cao HTML (tu chua anh) cho mot lan do."""
import base64, io, json, sys
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, NullLocator
import numpy as np
import pandas as pd
from scipy import stats as st

REF = Path(__file__).parent / 'reference'
INK, MUTED, GRID = '#1f1f1d', '#6b6a63', '#e6e5e0'
COL = {'A1': '#2a78d6', 'A2': '#7a5bd6', 'B': '#eb6834'}
LAB = {'A1': 'A: ghi từng dòng', 'A2': 'A: ghi theo lô', 'B': 'B: Kafka, Spark, Elasticsearch'}
plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 10, 'axes.edgecolor': GRID, 'axes.labelcolor': MUTED,
                     'xtick.color': MUTED, 'ytick.color': MUTED, 'axes.titlecolor': INK})
DEFAULT_RES = {'postgres': [1.0, 512], 'app': [1.5, 768], 'kafka': [1.0, 1024], 'elasticsearch': [1.5, 1200],
               'spark_master': [1.0, 1536], 'spark_worker_1': [0.75, 1024], 'spark_worker_2': [0.75, 1024]}


def vn(v, d=0):
    return f'{v:,.{d}f}'.replace(',', 'X').replace('.', ',').replace('X', '.')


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
    ax.set_xticklabels([vn(r) for r in rates], fontsize=8.5)
    ax.set_xlabel('Tải đặt (log/s)')


def chart_line(S, R, key, title, ylab, logy=False, ideal=False):
    rates = sorted(S.rate.unique())
    fig, ax = plt.subplots(figsize=(6.8, 3.9))
    if ideal:
        ax.plot(rates, rates, ls='--', color=MUTED, lw=1, label='Lý tưởng (lưu bằng tải đặt)')
    for s in ['A1', 'A2', 'B']:
        g = S[S.sys == s].sort_values('rate')
        if g.empty:
            continue
        ax.errorbar(g.rate, g[key], yerr=g.get(key + '_ci'), color=COL[s], marker='o', ms=4, lw=1.8, capsize=3, label=LAB[s])
        if R is not None and not R.empty:
            r = R[(R.sys == s) & (R.rate.isin(rates))].sort_values('rate')
            if not r.empty:
                ax.plot(r.rate, r[key], color=COL[s], lw=1, ls=':', alpha=0.6)
    if R is not None and not R.empty:
        ax.plot([], [], color=MUTED, ls=':', lw=1, label='Số trong bài báo (máy tham chiếu)')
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
        ax.bar(np.array(rates) + (i - (len(systems) - 1) / 2) * w, g.loss, w, color=COL[s], label=LAB[s],
               yerr=g.loss_ci, error_kw=dict(ecolor=INK, lw=0.8, capsize=2))
    base_ax(ax, rates, 'Tỉ lệ mất log (trung bình, ± KTC 95%)', '%')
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
    labs = ['Q1 tìm chữ hiếm', 'Q2 tìm cụm phổ biến', 'Q3 đếm theo level', 'Q4 theo service 1 ngày', 'Q5 100 log mới nhất']
    T = pd.DataFrame({'Câu': labs})
    series = []
    if pg.exists():
        q = pd.read_csv(pg).sort_values('cau')
        no = q[q.nhan == 'khong-index'].trung_vi_ms.astype(float).values
        co = q[q.nhan == 'co-index'].trung_vi_ms.astype(float).values
        T['PostgreSQL không chỉ mục (ms)'] = no
        T['PostgreSQL có chỉ mục (ms)'] = co
        series += [(no, '#2a78d6', 'PostgreSQL không chỉ mục'), (co, '#7a5bd6', 'PostgreSQL có chỉ mục')]
    if es.exists():
        e = pd.read_csv(es).sort_values('cau')
        ev = e.trung_vi_ms.astype(float).values
        T['Elasticsearch (ms)'] = ev
        T['Số kết quả'] = e.ket_qua.values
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
    ax.set_xticklabels([l.replace(' ', '\n', 1) for l in labs], fontsize=8)
    ax.set_ylabel('ms (thang log)')
    ax.set_title('Thời gian truy vấn (trung vị)', loc='left', fontsize=11)
    ax.legend(frameon=False, fontsize=8)
    return png(fig), T


def tests(df):
    out = []
    for r in sorted(df.rate.unique()):
        for a, b in [('B', 'A1'), ('B', 'A2'), ('A2', 'A1')]:
            x, y = df[(df.he_thong == a) & (df.rate == r)], df[(df.he_thong == b) & (df.rate == r)]
            if len(x) < 3 or len(y) < 3:
                continue
            row = {'Tải': vn(r), 'So sánh': f'{a} với {b}'}
            for c, lab in [('throughput_log_per_s', 'p throughput'), ('ti_le_mat_pct', 'p mất log'), ('p50_ms', 'p p50')]:
                try:
                    row[lab] = f'{st.mannwhitneyu(x[c], y[c], alternative="two-sided").pvalue:.3f}'.replace('.', ',')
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
    name = lambda r: 'Bảng trống' if r.nap_san == 0 else f'Bảng nạp sẵn {vn(r.nap_san)} dòng'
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
        rows.append({'Lần': name(r), 'Dòng cuối': vn(r.tong_dong_cuoi), 'Dung lượng': f'{vn(r.dung_luong_mb)} MB',
                     'Mất log': f'{vn(r.ti_le_mat_pct, 2)}%', 'Throughput': vn(r.throughput_log_per_s),
                     'p50 (ms)': vn(r.p50_ms, 1), 'p95 (ms)': vn(r.p95_ms, 1), 'p99 TB (ms)': vn(r.p99_ms, 1), 'p99 cao nhất (ms)': vn(r.p99_max_ms, 1),
                     'CPU PostgreSQL': f'{vn(r.pg_cpu_tb_pct)}%', 'CPU app': f'{vn(r.app_cpu_tb_pct)}%',
                     'Autovacuum (lần thấy)': str(int(r.autovacuum_lan_thay)), 'Checkpoint': '' if pd.isna(r.checkpoint_tang) else str(int(r.checkpoint_tang))})
    if ref is not None:
        for tag, lab in [('trong', 'Đợt đầu: bảng trống'), ('lon', 'Đợt đầu: bảng 10 triệu dòng')]:
            g = ref[(ref.bang == tag) & (ref.phut >= 4)]
            rows.append({'Lần': lab, 'Mất log': f'{vn(100 * (1 - g.da_luu.sum() / g.can_nhan.sum()), 2)}%', 'Throughput': vn(g.throughput_log_per_s.mean()),
                         'p50 (ms)': vn(g.p50_ms.mean(), 1), 'p95 (ms)': vn(g.p95_ms.mean(), 1), 'p99 TB (ms)': vn(g.p99_ms.mean(), 1),
                         'p99 cao nhất (ms)': vn(g.p99_ms.max(), 1)})
    T = pd.DataFrame(rows)
    L = S.iloc[0]
    out = [f'<section><h2>Chạy dài trên bảng lớn</h2><p class="note">A ghi từng dòng, {vn(L.rate)} log/s liên tục {L.phut} phút mỗi lần. '
           'Số trong bảng tính từ phút 4 (3 phút đầu là khởi động). Mất log, throughput, độ trễ tính theo từng phút rồi lấy trung bình.'
           + (' Hai dòng "Đợt đầu" là số trong bài (bộ bắn tải chạy trên Windows; độ trễ lần bảng trống đã trừ 61 ms sai số đồng hồ).' if ref is not None else '')
           + '</p>' + table_html(T)]
    if not P.empty:
        fig, axs = plt.subplots(1, 2, figsize=(9.6, 3.6))
        for k, (ax, col, title) in enumerate([(axs[0], 'p50_ms', 'p50 theo phút'), (axs[1], 'p99_ms', 'p99 theo phút')]):
            for run, g in P.groupby('run_id', sort=False):
                pre = g.nap_san.iloc[0]
                ax.plot(g.phut, g[col], color=colr(pre), lw=1.8, marker='o', ms=2.5, label=('Bảng trống' if pre == 0 else f'Nạp sẵn {vn(pre / 1e6, 1)} triệu dòng'))
            if ref is not None:
                for tag, pre in [('trong', 0), ('lon', 1)]:
                    g = ref[ref.bang == tag]
                    ax.plot(g.phut, g[col], color=colr(pre), lw=1, ls=':', alpha=0.7)
                ax.plot([], [], color=MUTED, ls=':', lw=1, label='Đợt đầu (trong bài)')
            ax.grid(axis='y', color=GRID, lw=0.8); ax.set_axisbelow(True)
            for sp in ('top', 'right', 'left'):
                ax.spines[sp].set_visible(False)
            ax.tick_params(length=0); ax.set_title(title, loc='left', fontsize=11); ax.set_xlabel('Phút'); ax.set_ylabel('ms')
            vals = pd.concat([P[col], ref[col]]) if ref is not None else P[col]
            top = vals.quantile(0.9) * 1.8 if len(vals) > 5 else None
            if top:
                ax.set_ylim(0, max(top, 1))
            if k == 0:
                ax.legend(frameon=False, fontsize=8)
        out.append(f'<img src="data:image/png;base64,{png(fig)}"><p class="note">Trục dọc cắt ở mức gần cao nhất để thấy xu hướng; vài điểm khởi động có thể nằm ngoài khung.</p>')
    if not M.empty:
        fig, axs = plt.subplots(1, 2, figsize=(9.6, 3.4))
        for run, g in M.groupby('run_id', sort=False):
            pre = S[S.run_id == run].nap_san.iloc[0] if run in set(S.run_id) else 0
            lab = 'Bảng trống' if pre == 0 else f'Nạp sẵn {vn(pre / 1e6, 1)} triệu dòng'
            axs[0].plot(g.giay / 60, pd.to_numeric(g.pg_cpu_pct, errors='coerce'), color=colr(pre), lw=1.2, label=lab)
        if not P.empty:
            for run, g in P.groupby('run_id', sort=False):
                pre = g.nap_san.iloc[0]
                axs[1].plot(g.phut, g.throughput_log_per_s, color=colr(pre), lw=1.8, marker='o', ms=2.5)
            axs[1].axhline(S.rate.iloc[0], color=MUTED, ls='--', lw=1)
        for ax, title, yl in [(axs[0], 'CPU PostgreSQL (mỗi 5 giây)', '% (100% = 1 CPU)'), (axs[1], 'Throughput theo phút', 'log/s')]:
            ax.grid(axis='y', color=GRID, lw=0.8); ax.set_axisbelow(True)
            for sp in ('top', 'right', 'left'):
                ax.spines[sp].set_visible(False)
            ax.tick_params(length=0); ax.set_title(title, loc='left', fontsize=11); ax.set_xlabel('Phút'); ax.set_ylabel(yl)
        axs[0].set_ylim(0, 110); axs[0].legend(frameon=False, fontsize=8)
        out.append(f'<img src="data:image/png;base64,{png(fig)}">')
    return ''.join(out) + '</section>'


def table_html(df):
    return df.to_html(index=False, border=0, classes='t', na_rep='')


def build_report(d):
    d = Path(d)
    cfg = json.loads((d / 'cau-hinh.json').read_text())
    df = load_runs(d)
    parts = []
    same = cfg.get('resources') == DEFAULT_RES
    R = reference() if same else None
    m = cfg.get('may', {})
    res_rows = ''.join(f'<tr><td>{k}</td><td>{v[0]}</td><td>{v[1]} MB</td></tr>' for k, v in cfg['resources'].items())
    parts.append(f'''<section><h2>Cấu hình đã chạy</h2>
<p>Máy: {m.get("cpus")} CPU cho Docker, RAM {m.get("mem_gb")} GB, {m.get("os")}, Docker {m.get("docker")}. Bắt đầu: {cfg.get("bat_dau")}.
Mức tải: {", ".join(vn(r) for r in cfg["rates"])} log/s; {cfg["repeats"]} lần mỗi mức; mỗi lần 90 giây (30 khởi động + 60 đo).</p>
<table class="t"><tr><th>Thành phần</th><th>CPU</th><th>RAM</th></tr>{res_rows}</table>
<p class="note">{"Cấu hình trùng bài báo: các đường chấm mờ là số trong bài (máy tham chiếu Ryzen 5 7535HS) để so tỉ lệ." if same else "Cấu hình khác bài báo, nên không vẽ số tham chiếu."}</p></section>''')
    if not df.empty:
        S = summarize(df)
        show = S.copy()
        show['Hệ thống'] = show.sys.map(LAB)
        show['Tải'] = show.rate.map(vn)
        show['Mất log'] = [f'{vn(a, 2)} ± {vn(b, 2)}%' if not np.isnan(b) else f'{vn(a, 2)}%' for a, b in zip(show.loss, show.loss_ci)]
        show['Throughput'] = [f'{vn(a)} ± {vn(b)}' if not np.isnan(b) else vn(a) for a, b in zip(show.thr, show.thr_ci)]
        show['p50 (ms)'] = [f'{vn(a, 1)} ± {vn(b, 1)}' if not np.isnan(b) else vn(a, 1) for a, b in zip(show.p50, show.p50_ci)]
        show['p95 (ms)'] = show.p95.map(lambda v: vn(v, 1))
        show['p99 trung vị (ms)'] = show.p99_med.map(lambda v: vn(v, 1))
        show['Số lần'] = show.n
        parts.append('<section><h2>Ghi log</h2>' + table_html(show[['Hệ thống', 'Tải', 'Số lần', 'Mất log', 'Throughput', 'p50 (ms)', 'p95 (ms)', 'p99 trung vị (ms)']]))
        parts.append(f'<img src="data:image/png;base64,{chart_line(S, R, "thr", "Throughput (trung bình, ± KTC 95%)", "log/s", ideal=True)}">')
        parts.append(f'<img src="data:image/png;base64,{chart_line(S, R, "p50", "Độ trễ p50 (thang log)", "ms", logy=True)}">')
        parts.append(f'<img src="data:image/png;base64,{chart_loss(S)}">')
        T = tests(df)
        if not T.empty:
            parts.append('<h3>Kiểm định Mann-Whitney (2 phía)</h3><p class="note">p nhỏ hơn 0,05 nghĩa là khác biệt khó do may rủi. Với 5 lần mỗi bên, p nhỏ nhất có thể là 0,008.</p>' + table_html(T))
        else:
            parts.append('<p class="note">Cần ít nhất 3 lần mỗi mức để làm kiểm định thống kê.</p>')
        parts.append('</section>')
        for prefix, title in [('pg', 'CPU từng container khi A ghi từng dòng'), ('pgb', 'CPU từng container khi A ghi theo lô'),
                              ('kf', 'CPU từng container khi chạy B')]:
            r = chart_cpu(d, prefix, title)
            if r:
                img, P = r
                P.index = [vn(i) for i in P.index]
                parts.append(f'<section><h2>{title}</h2><img src="data:image/png;base64,{img}">'
                             + P.reset_index().rename(columns={'index': 'Tải (log/s)'}).to_html(index=False, border=0, classes='t') + '</section>')
    parts.append(long_section(d))
    img, T = chart_query(d)
    if img:
        parts.append(f'<section><h2>Truy vấn ({cfg.get("query_copies", 10) * 500_000:,} dòng)</h2><img src="data:image/png;base64,{img}">'.replace(',', '.')
                     + table_html(T) + '</section>')
    html = f'''<!DOCTYPE html><html lang="vi"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Kết quả đo {d.name}</title><style>
:root{{--bg:#fafaf8;--fg:#1f1f1d;--mut:#6b6a63;--line:#e6e5e0;--card:#fff}}
@media (prefers-color-scheme: dark){{:root{{--bg:#1b1b19;--fg:#ecebe6;--mut:#a3a29b;--line:#34332f;--card:#232320}} img{{background:#fff;border-radius:6px}}}}
body{{margin:0;background:var(--bg);color:var(--fg);font:15px/1.55 system-ui,-apple-system,Segoe UI,sans-serif}}
main{{max-width:900px;margin:0 auto;padding:24px 16px 60px}} h1{{font-size:24px;margin:0 0 4px}} h2{{font-size:18px;margin:0 0 10px}}
section{{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:18px;margin:16px 0}}
img{{max-width:100%;display:block;margin:12px 0}} .note{{color:var(--mut);font-size:13.5px}}
table.t{{border-collapse:collapse;width:100%;font-size:13px;display:block;overflow-x:auto}} table.t th,table.t td{{padding:6px 8px;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap}}
table.t th:first-child,table.t td:first-child{{text-align:left}} a{{color:#2a78d6}}
</style></head><body><main><h1>Kết quả đo: {d.name}</h1>
<p class="note">Tạo tự động bởi công cụ đo Log Analytics. Dữ liệu thô: ket-qua-A.csv, ket-qua-B.csv, docker-stats.csv, chay-dai*.csv, truy-van-*.csv trong cùng thư mục.</p>
{"".join(parts)}</main></body></html>'''
    (d / 'bao-cao.html').write_text(html, encoding='utf-8')
    return d / 'bao-cao.html'


if __name__ == '__main__':
    print(build_report(sys.argv[1]))
