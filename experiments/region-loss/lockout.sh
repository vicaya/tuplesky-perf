#!/bin/bash
# What an edge does once a domain that had no quorum for a while has one again. No Kubernetes,
# no delay: three voters and one edge on this machine; two voters are stopped and continued.
#   lockout.sh BIN DIR COORDD WRITES
set -eu; B=$(realpath "$1") D=$2 C=$3 N=$4; rm -rf "$D"; mkdir -p "$D"; D=$(realpath "$D"); S=$D/s
"$B/coord-harness" provision --dir "$S" --hosts n1=127.0.0.1:9101:9102,n2=127.0.0.1:9111:9112,n3=127.0.0.1:9121:9122 --issuer-listen 127.0.0.1:9143 --edge-host 127.0.0.1 --edge-port 9179 >/dev/null
trap 'kill $(jobs -p) 2>/dev/null; pkill -KILL -f "^$B/$C .*$S" || true' EXIT
for n in 1 2 3; do "$B/coord-harness" start --dir "$S" --node $n --coordd "$B/$C" --init >"$D/v$n" 2>&1 & done
"$B/coord-harness" issuer --dir "$S" >"$D/i" 2>&1 &
for n in 1 2 3; do until grep -q "harness node-ready" "$D/v$n"; do sleep .2; done; done
get() { python3 -c "import json,sys;print(json.load(open('$S/harness.json'))['edge']['$1'])"; }
edge() { "$B/kine-coord" -endpoint "$("$B/coord-harness" dsn --dir "$S" --voter 1)" -ca-file "$S/roots.pem" -listener tls://127.0.0.1:9179 -server-cert-file "$(get server_certificate)" \
  -server-key-file "$(get server_key)" -client-ca-file "$(get client_ca)" -allowed-client "$(get allowed_client)" >"$D/e" 2>&1 & E=$!; }
edge; until [ -e "$D/e" ] && grep -q "kine-coord: serving" "$D/e"; do sleep .2; done
w() { echo "$1"; shift; "$B/tool" burst --etcd https://127.0.0.1:9179 --ca "$(get server_ca)" --cert "$(get client_certificate)" --cert-key "$(get client_key)" "$@"; }
w "before:" --n 100
pids=$(pgrep -f "$B/$C .*$S/n[23]" || pgrep -f "$S.*n[23].*coordd" ); kill -STOP $pids
w "two of three voters stopped, $N writes:" --n "$N"
kill -CONT $pids; sleep 8
w "8 s after they went on:" --n 100
sleep 10; w "10 s later:" --n 300
kill $E; sleep 1; edge; until grep -q "kine-coord: serving" "$D/e"; do sleep .2; done
w "with the edge started again:" --n 100
