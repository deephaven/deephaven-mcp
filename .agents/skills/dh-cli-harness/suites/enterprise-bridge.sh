#!/usr/bin/env bash
# Routes an Enterprise server's direct connections through the HTTP proxy.
# Usage: enterprise-bridge.sh <host> <port>...   start (replaces a running bridge)
#        enterprise-bridge.sh --stop <host>
#
# dh reaches an Enterprise server's gRPC ports directly, never through
# HTTPS_PROXY (docs/AUTH.md). In a sandbox whose only way out is that proxy,
# this maps <host> to its own loopback address in /etc/hosts (sudo) and runs
# one socat per port that tunnels to <host>:<port> with CONNECT. The proxy's
# rules still decide what gets through, and TLS still checks <host>.
set -eu

PROXY=${HTTPS_PROXY:-${https_proxy:-}}
[ -n "$PROXY" ] || { echo "HTTPS_PROXY is not set" >&2; exit 1; }
PROXY=${PROXY#*://}; PROXY=${PROXY%%/*}
PROXY_HOST=${PROXY%:*}; PROXY_PORT=${PROXY##*:}

STOP=0
if [ "${1:-}" = --stop ]; then STOP=1; shift; fi
HOST=${1:?usage: enterprise-bridge.sh <host> <port>... | --stop <host>}; shift
STATE=${XDG_RUNTIME_DIR:-/tmp}/dh-cli-bridge/$HOST

if [ -d "$STATE" ]; then
  for f in "$STATE"/*.pid; do [ -e "$f" ] && kill "$(cat "$f")" 2>/dev/null || true; done
  rm -rf "$STATE"
fi
if [ "$STOP" = 1 ]; then
  sudo sed -i "/[[:space:]]$HOST # dh-cli-bridge\$/d" /etc/hosts
  echo "Bridge for $HOST stopped"
  exit 0
fi
[ $# -gt 0 ] || { echo "No ports given" >&2; exit 1; }

# One loopback address per host, so two servers can use the same ports.
IP=$(awk -v h="$HOST" '$2 == h && /# dh-cli-bridge$/ { print $1; exit }' /etc/hosts)
if [ -z "$IP" ]; then
  n=2
  while grep -q "^127\.0\.0\.$n[[:space:]]" /etc/hosts; do n=$((n + 1)); done
  IP=127.0.0.$n
  echo "$IP $HOST # dh-cli-bridge" | sudo tee -a /etc/hosts >/dev/null
fi

mkdir -p "$STATE"
for port in "$@"; do
  socat "TCP-LISTEN:$port,bind=$IP,fork,reuseaddr" \
    "PROXY:$PROXY_HOST:$HOST:$port,proxyport=$PROXY_PORT" \
    >"$STATE/$port.log" 2>&1 &
  echo $! >"$STATE/$port.pid"
done
sleep 0.5
for port in "$@"; do
  kill -0 "$(cat "$STATE/$port.pid")" 2>/dev/null ||
    { echo "socat for port $port exited: $(cat "$STATE/$port.log")" >&2; exit 1; }
done
echo "Bridge for $HOST on $IP: $*"
