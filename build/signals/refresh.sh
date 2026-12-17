#!/bin/sh
# Pull every live source again and rebuild data/signals.json. No keys needed. Usage: sh build/signals/refresh.sh
# A source that fails keeps its last good rows; the sources are public and sometimes refuse or time out.
cd "$(dirname "$0")/../.." || exit 1
D=build/signals/raw; mkdir -p "$D"
pull() { python3 -I "build/signals/$1.py" "$D/$2.tmp" $3 && [ "$(wc -c < "$D/$2.tmp")" -gt 10 ] && mv "$D/$2.tmp" "$D/$2" || echo "KEPT OLD ROWS: $1"; }
pull us_awards us_raw.json 60 & pull sec sec_raw.json 45 & pull trade trade_raw.json 90 & pull world_awards world_raw.json & pull plants plants_raw.json & wait
python3 -I build/signals/tidy.py "$D" && python3 -I build/merge_signals.py "$D"
