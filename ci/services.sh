#!/usr/bin/env bash
# Starts what the tests need and waits until it answers: CI runs this before the tests (the
# shared workflow looks for it), and so can you. CouchDB answers on `/_up` once it is ready; so
# does the TLS front, through it.
set -euo pipefail
cd "$(dirname "$0")/.."
testing/gen-keys.sh
docker compose -f testing/compose.yaml up -d --wait
for _ in $(seq 1 30); do
  curl -sf --cacert testing/keys/ca.crt --resolve couchdb.spelaion.test:19484:127.0.0.1 \
    https://couchdb.spelaion.test:19484/_up >/dev/null && break
  sleep 1
done
curl -sf --cacert testing/keys/ca.crt --resolve couchdb.spelaion.test:19484:127.0.0.1 \
  https://couchdb.spelaion.test:19484/_up >/dev/null
echo "CouchDB ready: 127.0.0.1:19984, and over TLS on 127.0.0.1:19484"
