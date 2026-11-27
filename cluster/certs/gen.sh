#!/usr/bin/env bash
# Create a throwaway CA, three node certs and one client cert for local mTLS.
#
#   cluster/certs/gen.sh            # writes cluster/certs/out/
#   TLS=1 cluster/run.sh            # start the local cluster with mTLS
#   seedkvctl --tls-ca cluster/certs/out/ca.pem \
#     --tls-cert cluster/certs/out/client.pem --tls-key cluster/certs/out/client-key.pem cluster status
#
# Node certs carry serverAuth and clientAuth, because a node presents the same
# cert when it dials its peers. Never use these outside local testing.
set -euo pipefail

OUT=${OUT:-"$(dirname "$0")/out"}
DAYS=${DAYS:-365}
mkdir -p "$OUT"
cd "$OUT"

openssl ecparam -name prime256v1 -genkey -noout -out ca-key.pem
openssl req -x509 -new -key ca-key.pem -sha256 -days "$DAYS" -subj "/CN=seedkv local CA" -out ca.pem

issue() { # name cn san eku
  local name=$1 cn=$2 san=$3 eku=$4
  openssl ecparam -name prime256v1 -genkey -noout -out "$name-key.pem"
  openssl req -new -key "$name-key.pem" -subj "/CN=$cn" -out "$name.csr"
  printf 'subjectAltName=%s\nextendedKeyUsage=%s\nkeyUsage=digitalSignature\n' "$san" "$eku" >"$name.ext"
  openssl x509 -req -in "$name.csr" -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
    -days "$DAYS" -sha256 -extfile "$name.ext" -out "$name.pem" 2>/dev/null
  rm -f "$name.csr" "$name.ext"
}

for i in 1 2 3; do
  issue "node$i" "seedkv node $i" "DNS:localhost,DNS:node$i,IP:127.0.0.1" "serverAuth,clientAuth"
done
issue client "seedkv client" "DNS:client" "clientAuth"
rm -f ca.srl
chmod 600 ./*-key.pem
echo "wrote $(pwd): ca.pem, node{1,2,3}.pem, client.pem (+ keys)"
