"""Tiny gettext-style translation helper for the benchmark tool.

The source language is English: every user-facing string is written in English in the code, and the
English text itself is the key. Other languages are JSON files in bench/lang/<code>.json that map the
English text to its translation. Missing keys fall back to English, so a partial translation still works.

To add a language: copy bench/lang/_template.json to bench/lang/<code>.json, translate the values,
set "_name" (the language's own name) and run `python bench/i18n_check.py` to see what is missing.
"""
import json
from pathlib import Path

LANG_DIR = Path(__file__).parent / 'lang'
DEFAULT = 'en'
_cache = {}


def _path(code):
    return LANG_DIR / f'{code}.json'


def normalize(code):
    """'vi-VN' -> 'vi'; unknown codes fall back to English."""
    code = (code or DEFAULT).lower().replace('_', '-').split('-')[0]
    return code if code == DEFAULT or _path(code).is_file() else DEFAULT


def load(code):
    code = normalize(code)
    if code == DEFAULT:
        return {}
    if code not in _cache:
        _cache[code] = json.loads(_path(code).read_text(encoding='utf-8'))
    return _cache[code]


def available():
    """{code: native name}, English first."""
    out = {DEFAULT: 'English'}
    for p in sorted(LANG_DIR.glob('*.json')):
        if not p.stem.startswith('_'):
            out[p.stem] = load(p.stem).get('_name', p.stem)
    return out


def tr(lang, text, **kw):
    s = load(lang).get(text, text)
    return s.format(**kw) if kw else s


def num(lang, v, decimals=0):
    """Locale-style number: English 1,234.5 ; Vietnamese 1.234,5 (separators come from the language file)."""
    cat = load(lang)
    dec, thou = cat.get('_decimal', '.'), cat.get('_thousands', ',')
    s = f'{v:,.{decimals}f}'
    return s.replace(',', '\0').replace('.', dec).replace('\0', thou)
