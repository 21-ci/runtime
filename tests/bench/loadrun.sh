#!/usr/bin/env bash
# Load-box side of tests/bench/run.sh: `loadrun.sh OUTFILE CMD...` runs CMD with stdout to OUTFILE
# while sampling the box's total CPU every second, then prints OUTFILE followed by the line
# `@@CPU <avg %> <peak %>` (all cores, 100 = the whole box busy). Touches only /root/bench.
set -uo pipefail
out="$1"; shift
snap() { awk '/^cpu /{print $2+$3+$4+$5+$6+$7+$8+$9, $5+$6}' /proc/stat; }
samples="$out.cpu"; : >"$samples"
(
  read -r t0 i0 < <(snap)
  while sleep 1; do
    read -r t1 i1 < <(snap)
    dt=$((t1 - t0)); [[ $dt -gt 0 ]] && echo $(( 100 * (dt - (i1 - i0)) / dt )) >>"$samples"
    t0=$t1 i0=$i1
  done
) &
sampler=$!
"$@" >"$out" 2>"$out.err"
status=$?
echo "$status" >"$out.exit"
kill "$sampler" 2>/dev/null; wait "$sampler" 2>/dev/null
cat "$out"
echo
awk 'BEGIN{n=0;s=0;m=0} {n++; s+=$1; if ($1>m) m=$1} END{printf "@@CPU %d %d\n", n ? s/n : 0, m}' "$samples"
exit "$status"
