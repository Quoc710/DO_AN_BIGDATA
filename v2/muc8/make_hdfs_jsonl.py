"""Muc 8 (V2): tao bo du lieu ghi khong lap tu HDFS_v1 cho LoadGen.
Doc v2/data/hdfs_5m.log.gz (5 trieu dong dau cua Loghub HDFS_v1), lay N dong hop le dau tien theo dung thu tu,
ghi thanh loadgen/hdfs_700k.jsonl.gz cung dinh dang voi apache_500k.jsonl.gz.
  service_id = thanh phan (vd dfs.DataNode$PacketResponder), level = INFO/WARN, message = phan sau dau ':'.
Bo cac dong message dai hon 255 ky tu hoac service_id dai hon 40 ky tu (gioi han cot cua bang app_log).
  python v2\\muc8\\make_hdfs_jsonl.py"""
import gzip, json, re, sys
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / 'v2' / 'data' / 'hdfs_5m.log.gz'
DST = ROOT / 'loadgen' / 'hdfs_700k.jsonl.gz'
N = int(sys.argv[1]) if len(sys.argv) > 1 else 700_000   # >= 7.000 log/s x 90 s, nen khong dong nao lap trong mot lan chay
PAT = re.compile(r'^\d{6} \d{6} \d+ (\w+) ([^:\s]+): (.*)$')
kept = bad = toolong = 0
msgs = set()
with gzip.open(SRC, 'rt', encoding='utf-8', errors='replace') as f, gzip.open(DST, 'wt', encoding='utf-8') as out:
    for line in f:
        m = PAT.match(line.rstrip('\n'))
        if not m: bad += 1; continue
        level, comp, msg = m.groups()
        if len(msg) > 255 or len(comp) > 40: toolong += 1; continue
        kept += 1
        msgs.add(msg)
        out.write(json.dumps({'log_id': kept, 'service_id': comp, 'level': level, 'message': msg}, ensure_ascii=False) + '\n')
        if kept >= N: break
print(f'ghi {kept} dong vao {DST}; bo {bad} dong sai dinh dang, {toolong} dong qua dai; {len(msgs)} message khac nhau')
