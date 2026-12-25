#!/usr/bin/env bash
# Retain per-process traces of both handoffs in a unique scratch directory.
# Sum successful write and kernel-copy bytes, including overwritten offsets.
set -euo pipefail
binary=${1:?provide the bounded_inventory_test executable}
out=$(mktemp -d adoption-trace.XXXXXXXX)
echo "Traces in $out"
args=(-ff -yy -s 512 -e trace=%file,write,writev,pwrite64,pwritev,pwritev2,copy_file_range,sendfile,ftruncate,fsync,fdatasync,close)
if [[ ${2:-} == --resident-pair ]]; then
    strace "${args[@]}" -o "$out/pair" "$binary" --resident-pair
else
    strace "${args[@]}" -o "$out/resident" "$binary" --resident
    strace "${args[@]}" -o "$out/ordinary" "$binary" --live
fi
python3 - "$out" <<'PY'
"""Check both controls and classify successful file I/O by decoded destination."""
from collections import Counter
from pathlib import Path
import re
import sys

groups = {
    'table': r'table\d+_\d+',
    'bloom': r'table\d+_\d+\.bf',
    'table_manifest': r'table\d+_manifest(?:\.bak)?',
    'db_manifest': r'db_manifest(?:\.bak)?',
    'mode_marker': r'\.jungle-resident',
    'selector': r'CURRENT|NEXT',
    'segment': r'log\d+_\d+',
    'log_manifest': r'log\d+_manifest(?:\.bak)?',
}
modes = ('resident', 'ordinary')
if any(Path(sys.argv[1]).glob('pair.*')):
    modes = ('pair',)
    groups.update(receipt='receipt', synthetic_redo='redo', simulated_witness='witness')
for mode in modes:
    totals = Counter()
    writes = Counter()
    barriers = Counter()
    renamed = False
    for trace in Path(sys.argv[1]).glob(mode + '.*'):
        for line in trace.read_text(errors='replace').splitlines():
            if mode != 'ordinary' and re.search(r'log[0-9]{4}_', line):
                raise SystemExit('unexpected serving log operation: ' + line)
            if re.match(r'rename\("NEXT", "CURRENT"\)\s+= 0', line):
                renamed = True
            record = re.match(r'(write|writev|pwrite64|pwritev2?|copy_file_range|sendfile|fsync|fdatasync)\((.*)\)\s+= (\d+)$', line)
            if not record:
                continue
            op, args, count = record.groups()
            # copy_file_range puts its output descriptor third, sendfile first.
            dest = args.split(', ', 3)[2 if op == 'copy_file_range' else 0]
            path = re.match(r'\d+<(.+)>', dest)
            if not path:
                continue
            for group, pattern in groups.items():
                if re.fullmatch(pattern, Path(path[1]).name):
                    if op in ('fsync', 'fdatasync'):
                        barriers[group] += 1
                    else:
                        totals[group] += int(count)
                        writes[group] += 1
                    break
    required = ['table', 'bloom', 'table_manifest', 'selector']
    required += ['mode_marker'] if mode != 'ordinary' else ['segment', 'log_manifest']
    if not renamed or not all(totals[name] for name in required):
        raise SystemExit('missing control I/O for ' + mode + ' ' + str(totals))
    for group in groups:
        print(mode, group, "writes", writes[group], 'bytes', totals[group], 'barriers', barriers[group])
PY
