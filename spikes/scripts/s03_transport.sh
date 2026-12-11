#!/usr/bin/env bash
# Spike S0.3: an alarm drains an outbox in ordered per-target lanes (<=6 lanes x <=128 rows per lap) over
# stub.fetch, receivers dedupe by (source, seq), and deliveries chain A->B->C->D via alarms.
# Usage: s03_transport.sh [BASE_URL] [ROWS] [LANES]
set -uo pipefail
BASE=${1:-http://127.0.0.1:8787}
ROWS=${2:-1536}
LANES=${3:-12}
RUN=${RUN:-$(date +%s)}
TMO=${TMO:-15}
DEADLINE=${DEADLINE:-60}
pass=0
fail=0

state() { curl -s --max-time "$TMO" "$BASE/obj/$1/state"; }
field() { state "$1" | jq -r ".$2"; }
check() {
  if [[ "$2" == "$3" ]]; then echo "PASS  $1 (=$3)"; pass=$((pass + 1));
  else echo "FAIL  $1: expected=$2 actual=$3"; fail=$((fail + 1)); fi
}
info() { echo "INFO  $1"; }
now_ms() { python3 -c 'import time; print(int(time.time()*1000))'; }
# wait_for OBJ FIELD VALUE: poll until .FIELD == VALUE or DEADLINE seconds pass; prints elapsed ms
wait_for() {
  local start; start=$(now_ms)
  while (( $(now_ms) - start < DEADLINE * 1000 )); do
    [[ "$(field "$1" "$2")" == "$3" ]] && { echo $(( $(now_ms) - start )); return 0; }
    sleep 0.2
  done
  echo "timeout"; return 1
}

echo "== target $BASE  run $RUN  rows $ROWS  lanes $LANES"
src="src-$RUN"
sink="sink-$RUN"

staged=$(curl -s --max-time "$TMO" -X POST "$BASE/obj/$src/outbox/fill?rows=$ROWS&lanes=$LANES&prefix=$sink" | jq -r .staged)
check "S0.3 outbox rows staged with the drain alarm" "$ROWS" "$staged"
elapsed=$(wait_for "$src" outbox_rows 0)
check "S0.3 outbox fully drained within ${DEADLINE}s" 0 "$(field "$src" outbox_rows)"
info "S0.3 drain wall time ~${elapsed} ms for $ROWS rows"

total=0
ordered=1
for i in $(seq 0 $((LANES - 1))); do
  s=$(state "$sink-$i")
  n=$(jq -r .received_rows <<<"$s")
  total=$((total + n))
  [[ "$(jq -r '.checkpoints | length' <<<"$s")" == "1" ]] || ordered=0
done
check "S0.3 every row received exactly once across $LANES sinks" "$ROWS" "$total"
check "S0.3 each sink has a single per-source checkpoint" 1 "$ordered"

s=$(state "$src")
info "S0.3 alarm invocations on source = $(jq -r .alarms_fired <<<"$s")"
info "S0.3 drain laps (lanes/rows/ms/failures): $(jq -c '[.drains[] | [.lanes, .rows, .ms, .failures]]' <<<"$s")"

dup=$(curl -s --max-time "$TMO" -X POST -H 'content-type: application/json' \
  -d "{\"source\":\"$src\",\"rows\":[{\"seq\":1,\"body\":{}},{\"seq\":2,\"body\":{}}]}" \
  "$BASE/obj/$sink-0/deliver" | jq -c .)
info "S0.3 redelivery of old seqs to $sink-0 -> $dup"
check "S0.3 redelivered rows are dropped as duplicates" 2 "$(jq -r .duplicates <<<"$dup")"

a="chainA-$RUN"; b="chainB-$RUN"; c="chainC-$RUN"; d="chainD-$RUN"
curl -s --max-time "$TMO" -X POST "$BASE/obj/$a/chain/start?hops=$b,$c,$d" >/dev/null
elapsed=$(wait_for "$d" received_rows 1)
check "S0.3 delivery chains A->B->C->D through alarms" 1 "$(field "$d" received_rows)"
info "S0.3 chain A->D end-to-end ~${elapsed} ms (3 alarm hops)"

echo "== $pass passed, $fail failed"
[[ $fail -eq 0 ]]
