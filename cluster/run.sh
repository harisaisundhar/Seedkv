#!/usr/bin/env bash
# Start a 3-node seedkv cluster on 127.0.0.1. Ctrl-C stops every node.
#
#   cluster/run.sh            # fresh data under ./tmp/cluster
#   KEEP=1 cluster/run.sh     # keep existing data (restart the same cluster)
#   READ_MODE=lease cluster/run.sh
#   TLS=1 cluster/run.sh      # mTLS with certs from cluster/certs/gen.sh
#
# Clients: 127.0.0.1:7001,7002,7003   Peers: 7101-7103   Admin (HTTP): 7201-7203
set -euo pipefail

cd "$(dirname "$0")/.."
DATA=${DATA:-./tmp/cluster}
READ_MODE=${READ_MODE:-readindex}
BIN=./bin/seedkv

go build -o ./bin/ ./cmd/seedkv ./cmd/seedkvctl

if [[ -z "${KEEP:-}" ]]; then
  rm -rf "$DATA"
fi
mkdir -p "$DATA"

CLUSTER="1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103"
CERTS=cluster/certs/out
CTL=(./bin/seedkvctl)
if [[ -n "${TLS:-}" ]]; then
  [[ -f "$CERTS/ca.pem" ]] || cluster/certs/gen.sh
  CTL+=(--tls-ca "$CERTS/ca.pem" --tls-cert "$CERTS/client.pem" --tls-key "$CERTS/client-key.pem")
fi
pids=()
cleanup() {
  echo
  echo "stopping nodes: ${pids[*]}"
  kill "${pids[@]}" 2>/dev/null || true
  wait 2>/dev/null || true
}
trap cleanup EXIT INT TERM

for i in 1 2 3; do
  tls=()
  if [[ -n "${TLS:-}" ]]; then
    tls=(--tls-ca "$CERTS/ca.pem" --tls-cert "$CERTS/node$i.pem" --tls-key "$CERTS/node$i-key.pem")
  fi
  "$BIN" --id "$i" --data-dir "$DATA/$i" \
    --client-addr "127.0.0.1:700$i" --peer-addr "127.0.0.1:710$i" --admin-addr "127.0.0.1:720$i" \
    --initial-cluster "$CLUSTER" --read-mode "$READ_MODE" ${tls[@]+"${tls[@]}"} \
    >"$DATA/$i.log" 2>&1 &
  pids+=($!)
  echo "node $i: pid $! client 127.0.0.1:700$i admin http://127.0.0.1:720$i  log $DATA/$i.log"
done

echo -n "waiting for a leader"
for _ in $(seq 1 50); do
  if curl -fs 127.0.0.1:7201/readyz >/dev/null 2>&1; then
    echo " ok"
    "${CTL[@]}" cluster status || true
    echo
    echo "try:  ${CTL[*]} put hello world && ${CTL[*]} get hello"
    echo "kill the leader (kill -9 <pid>) and watch the cluster recover."
    wait
    exit 0
  fi
  echo -n "."
  sleep 0.2
done
echo " no leader after 10s; see $DATA/*.log"
exit 1
