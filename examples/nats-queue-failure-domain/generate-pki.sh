#!/bin/sh
set -eu

output=$1
name=${2:-ca}
mkdir -p "$output"
umask 077

openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 30 \
  -subj "/CN=celld queue test $name" \
  -keyout "$output/ca-key.pem" -out "$output/ca.pem" >/dev/null 2>&1

issue() {
  identity=$1
  usage=$2
  san=$3
  openssl req -newkey rsa:2048 -nodes -sha256 -subj "/CN=$identity" \
    -keyout "$output/$identity-key.pem" -out "$output/$identity.csr" >/dev/null 2>&1
  {
    echo "basicConstraints=critical,CA:FALSE"
    echo "keyUsage=critical,digitalSignature,keyEncipherment"
    echo "extendedKeyUsage=$usage"
    [ -z "$san" ] || echo "subjectAltName=$san"
  } >"$output/$identity.ext"
  openssl x509 -req -sha256 -days 14 -in "$output/$identity.csr" \
    -CA "$output/ca.pem" -CAkey "$output/ca-key.pem" -CAcreateserial \
    -extfile "$output/$identity.ext" -out "$output/$identity.pem" >/dev/null 2>&1
}

for index in 1 2 3; do
  issue "nats-$index" "serverAuth,clientAuth" \
    "IP:127.0.0.1,DNS:localhost,DNS:nats-$index.internal"
done
issue celld-operator clientAuth ""
issue celld-runtime clientAuth ""
issue celld-runtime-next clientAuth ""

chmod 0600 "$output"/*-key.pem
chmod 0644 "$output"/*.pem
