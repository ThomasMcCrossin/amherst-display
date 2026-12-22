#!/usr/bin/env bash
# Build once, then run the independent proof groups side by side. About 15 seconds once checksums are cached.
set -euo pipefail
cd "$(dirname "$0")"
out="${HOCKEY_PROOF_DIR:-$HOME/.local/state/my-web-scrapers/hockey-db-659}/out"
mkdir -p "$out"
python3 load.py > "$out/tables.txt"
groups=(timeline video records use safety others)
pids=()
for g in "${groups[@]}"; do python3 prove.py "$g" > "$out/$g.json" 2> "$out/$g.err" & pids+=($!); done
bad=0
for i in "${!pids[@]}"; do wait "${pids[$i]}" || { bad=1; echo "group ${groups[$i]} failed:"; tail -3 "$out/${groups[$i]}.err"; }; done
python3 - "$out" "${groups[@]}" <<'PY'
import json, sys
out, *groups = sys.argv[1:]
cells = []
for g in groups:
    text = open(f"{out}/{g}.json").read()
    cells += json.loads(text) if text else []
json.dump(cells, open("results.json", "w"), indent=1, ensure_ascii=False)
for c in cells:
    print(c["candidate"], c["status"], "|", c["case"], "|", c["condition"], "|", c["observed"])
PY
exit $bad
