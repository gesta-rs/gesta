#!/usr/bin/env bash
# Spikes S0.1 + S0.2: the macro-exported DO class serves requests, and transactionSync (called via js_sys)
# gives atomic SQL + alarm writes. Usage: s02_atomicity.sh [BASE_URL]   (default: local wrangler dev)
# PASS/FAIL lines are assertions; INFO lines are observations recorded in FINDINGS.md.
set -uo pipefail
BASE=${1:-http://127.0.0.1:8787}
RUN=${RUN:-$(date +%s)}
WAIT=${WAIT:-2}
TMO=${TMO:-10}
pass=0
fail=0

state() { curl -s --max-time "$TMO" "$BASE/obj/$1/state"; }
field() { state "$1" | jq -r ".$2"; }
pair() { local s; s=$(state "$1"); echo "$(jq -r .counter <<<"$s")/$(jq -r .log_rows <<<"$s")"; }
post() { curl -s --max-time "$TMO" -o /dev/null -w '%{http_code}' -X POST "$BASE/obj/$1/$2"; }
code() { curl -s --max-time "$TMO" -o /dev/null -w '%{http_code}' "$BASE/obj/$1/state"; }
check() {
  if [[ "$2" == "$3" ]]; then echo "PASS  $1 (=$3)"; pass=$((pass + 1));
  else echo "FAIL  $1: expected=$2 actual=$3"; fail=$((fail + 1)); fi
}
info() { echo "INFO  $1"; }

echo "== target $BASE  run $RUN"

o="s01-$RUN"
check "S0.1 macro-exported class serves /state" 200 "$(code "$o")"
info "S0.1 state.id().name() inside the DO = $(field "$o" id_name)"

o="txok-$RUN"
post "$o" tx/ok >/dev/null
check "S0.2a tx/ok commits both writes (counter/log)" "1/1" "$(pair "$o")"

o="txerr-$RUN"
info "S0.2a tx/err http=$(post "$o" tx/err)"
check "S0.2a tx/err rolls back both writes" "0/0" "$(pair "$o")"

o="txpanic-$RUN"
info "S0.2b tx/panic http=$(post "$o" tx/panic)"
check "S0.2b request after a panic succeeds" 200 "$(code "$o")"
check "S0.2b tx/panic rolls back both writes" "0/0" "$(pair "$o")"
post "$o" tx/ok >/dev/null
check "S0.2b object still commits after the panic" "1/1" "$(pair "$o")"

o="txalarm-$RUN"
post "$o" tx/alarm >/dev/null
sleep "$WAIT"
check "S0.2c non-awaited setAlarm inside transactionSync fires" 1 "$(field "$o" alarms_fired)"
check "S0.2c writes alongside the alarm committed" "1/1" "$(pair "$o")"

o="txalarmerr-$RUN"
info "S0.2c tx/alarm-err http=$(post "$o" tx/alarm-err)"
sleep "$WAIT"
check "S0.2c setAlarm is rolled back with the transaction" 0 "$(field "$o" alarms_fired)"

o="implok-$RUN"
post "$o" implicit/ok >/dev/null
check "S0.2d implicit/ok commits both writes" "1/1" "$(pair "$o")"

o="implerr-$RUN"
info "S0.2d implicit/err http=$(post "$o" implicit/err); writes kept (counter/log) = $(pair "$o")"

o="implpanic-$RUN"
info "S0.2d implicit/panic http=$(post "$o" implicit/panic); next request http=$(code "$o"); writes kept = $(pair "$o")"

o="implalarm-$RUN"
post "$o" implicit/alarm >/dev/null
sleep "$WAIT"
check "S0.2d non-awaited setAlarm without a transaction fires" 1 "$(field "$o" alarms_fired)"

echo "== $pass passed, $fail failed"
[[ $fail -eq 0 ]]
