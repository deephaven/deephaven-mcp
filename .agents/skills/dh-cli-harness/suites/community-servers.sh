#!/usr/bin/env bash
# Starts the Community servers suites/community.sh uses, replacing any from an
# earlier run. Needs docker and DH_PSK.
#
#   dh-cli-test-community  localhost:10000   PSK ($DH_PSK)
#   dh-cli-test-anon       localhost:10001   anonymous
#   dh-cli-test-tls        localhost:10443   PSK over TLS; cert from tests/fixtures/tls
#
# Stop them with: docker rm -f dh-cli-test-community dh-cli-test-anon dh-cli-test-tls
set -eu
: "${DH_PSK:?set DH_PSK}"
REPO="$(cd "$(dirname "$0")/../../../.." && pwd)"
IMAGE=ghcr.io/deephaven/server:latest
PSK_OPTS="-DAuthHandlers=io.deephaven.authentication.psk.PskAuthenticationHandler -Dauthentication.psk=$DH_PSK"

start() { # name, docker run args...
  docker rm -f "$1" >/dev/null 2>&1 || true
  docker run -d --name "$@" >/dev/null
}

start dh-cli-test-community -p 10000:10000 \
  -e START_OPTS="-Xmx2g $PSK_OPTS" "$IMAGE"
start dh-cli-test-anon -p 10001:10000 \
  -e START_OPTS="-Xmx1g -DAuthHandlers=io.deephaven.auth.AnonymousAuthenticationHandler" "$IMAGE"
# With a TLS identity the server listens on 443.
start dh-cli-test-tls -p 10443:443 -v "$REPO/tests/fixtures/tls:/tls:ro" \
  -e START_OPTS="-Xmx1g $PSK_OPTS -Dssl.identity.type=privatekey -Dssl.identity.certChainPath=/tls/localhost.pem -Dssl.identity.privateKeyPath=/tls/localhost.key" \
  "$IMAGE"

wait_for() { # url, curl args...
  for _ in $(seq 1 60); do
    if [ "$(curl -s -o /dev/null -w '%{http_code}' "$@")" = 200 ]; then return 0; fi
    sleep 2
  done
  echo "not ready: $1" >&2
  return 1
}
wait_for http://localhost:10000/ide/
wait_for http://localhost:10001/ide/
wait_for https://localhost:10443/ide/ --cacert "$REPO/tests/fixtures/tls/ca.pem"
echo "Community servers ready: 10000 (PSK), 10001 (anonymous), 10443 (PSK, TLS)"
