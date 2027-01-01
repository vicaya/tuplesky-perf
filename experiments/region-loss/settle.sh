#!/bin/bash
# What a load of 100 writes a second sees before, during and after 6 s without a quorum: the
# writes answered of each second's 100, each given up after TIMEOUT. One machine, no delay.
#   settle.sh BIN DIR [TIMEOUT]
set -eu; B=$(realpath "$1") D=$2 T=${3:-2s}; rm -rf "$D"; mkdir -p "$D"; D=$(realpath "$D"); S=$D/s
"$B/coord-harness" provision --dir "$S" --hosts n1=127.0.0.1:9101:9102,n2=127.0.0.1:9111:9112,n3=127.0.0.1:9121:9122 --issuer-listen 127.0.0.1:9143 --edge-host 127.0.0.1 --edge-port 9179 >/dev/null
trap 'kill $(jobs -p) 2>/dev/null; pkill -KILL -f "^$B/coordd .*$S" || true' EXIT
for n in 1 2 3; do "$B/coord-harness" start --dir "$S" --node $n --coordd "$B/coordd" --init >"$D/v$n" 2>&1 & done
"$B/coord-harness" issuer --dir "$S" >"$D/i" 2>&1 &
for n in 1 2 3; do until grep -q "harness node-ready" "$D/v$n"; do sleep .2; done; done
get() { python3 -c "import json;print(json.load(open('$S/harness.json'))['edge']['$1'])"; }
"$B/kine-coord" -endpoint "$("$B/coord-harness" dsn --dir "$S" --voter 1)" -ca-file "$S/roots.pem" -listener tls://127.0.0.1:9179 -server-cert-file "$(get server_certificate)" \
  -server-key-file "$(get server_key)" -client-ca-file "$(get client_ca)" -allowed-client "$(get allowed_client)" >"$D/e" 2>&1 &
until [ -e "$D/e" ] && grep -q "kine-coord: serving" "$D/e"; do sleep .2; done
A=(--etcd https://127.0.0.1:9179 --ca "$(get server_ca)" --cert "$(get client_certificate)" --cert-key "$(get client_key)" --rate 100 --n 100 --timeout "$T")
"$B/tool" burst "${A[@]}" >/dev/null
pids=$(pgrep -f "$B/coordd .*$S/n[23]"); w=()
for t in $(seq 10 35); do
  [ $t = 13 ] && kill -STOP $pids; [ $t = 19 ] && kill -CONT $pids
  "$B/tool" burst "${A[@]}" >"$D/w$t" 2>&1 & w+=($!); sleep 1
done
wait "${w[@]}"
for t in $(seq 10 35); do printf "%s " "$(awk '$2=="ok"{n=$1} END{print n+0}' "$D/w$t")"; done; echo
echo "connections closed: $(grep -c "connection closed" "$D/e" || true)"
