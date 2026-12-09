"""List the translatable strings of the tool and check the language files.

  python bench/i18n_check.py              check every bench/lang/<code>.json (missing, stale, placeholder mismatch)
  python bench/i18n_check.py --template   (re)write bench/lang/_template.json with every English string

Strings are found in bench/runner.py, bench/report.py and bench/app.py (calls to t(), _(), tr(lang, ...))
and in bench/index.html (data-i18n elements, t('...') calls and the NOTE table).
"""
import ast, json, re, sys
from pathlib import Path

HERE = Path(__file__).parent
LANG_DIR = HERE / 'lang'


def py_strings(path):
    out = set()
    for node in ast.walk(ast.parse(path.read_text(encoding='utf-8'))):
        if not isinstance(node, ast.Call):
            continue
        f = node.func
        name = f.id if isinstance(f, ast.Name) else f.attr if isinstance(f, ast.Attribute) else None
        idx = 1 if name == 'tr' else 0 if name in ('t', '_') else None
        if idx is not None and len(node.args) > idx and isinstance(node.args[idx], ast.Constant) and isinstance(node.args[idx].value, str):
            out.add(node.args[idx].value)
    return out


def html_strings(path):
    h = path.read_text(encoding='utf-8')
    out = set()
    for m in re.finditer(r'<(\w+)[^>]*\bdata-i18n\b[^>]*>([^<]+)</\1>', h):
        out.add(m.group(2).strip())
    js = h[h.index('<script>'):]
    for m in re.finditer(r"\bt\('((?:[^'\\]|\\.)*)'", js):
        out.add(m.group(1).replace("\\'", "'"))
    note = re.search(r'const NOTE=\{(.*?)\};', js, re.S)
    if note:
        for m in re.finditer(r":'((?:[^'\\]|\\.)*)'", note.group(1)):
            out.add(m.group(1))
    return out


def all_keys():
    keys = set()
    for f in ('runner.py', 'report.py', 'app.py'):
        keys |= py_strings(HERE / f)
    keys |= html_strings(HERE / 'index.html')
    return sorted(keys)


def placeholders(s):
    return sorted(re.findall(r'\{(\w+)\}', s))


def main():
    keys = all_keys()
    if '--template' in sys.argv:
        LANG_DIR.mkdir(exist_ok=True)
        (LANG_DIR / '_template.json').write_text(
            json.dumps({'_name': 'Language name (in that language)', '_decimal': '.', '_thousands': ',', **{k: k for k in keys}}, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
        print(f'wrote bench/lang/_template.json with {len(keys)} strings')
        return 0
    bad = 0
    for p in sorted(LANG_DIR.glob('*.json')):
        if p.stem.startswith('_'):
            continue
        cat = json.loads(p.read_text(encoding='utf-8'))
        missing = [k for k in keys if k not in cat]
        stale = [k for k in cat if not k.startswith('_') and k not in keys]
        mism = [k for k in keys if k in cat and placeholders(k) != placeholders(cat[k])]
        print(f'{p.stem}: {len(keys) - len(missing)}/{len(keys)} translated, {len(missing)} missing, {len(stale)} stale, {len(mism)} placeholder mismatches')
        for k in missing[:20]: print('  missing:', k[:90])
        for k in stale[:20]: print('  stale:  ', k[:90])
        for k in mism: print('  placeholders differ:', k[:90])
        bad += len(missing) + len(mism)
    return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main())
