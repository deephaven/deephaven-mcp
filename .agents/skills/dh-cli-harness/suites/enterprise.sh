#!/usr/bin/env bash
# Enterprise regression suite. Usage: enterprise.sh <session>
# Needs: DH_CLI_TEST_ENT_SERVER (host:port), DH_CLI_TEST_ENT_USER and
# DH_CLI_TEST_ENT_PASSWORD; a session made with --pass-env DH_CLI_TEST_ENT_PASSWORD.
# DH_CLI_TEST_ENT_USER2 and DH_CLI_TEST_ENT_PASSWORD2: a second ordinary user,
# who shares a console with the first as viewer only (console_forbidden).
# The server must let this user create temporary consoles, with a 2048 MB
# temporary queue (the console_not_ready steps fill it) and nothing else of
# this user's running. Every console the suite creates, it deletes.
# Prints one line per step; render or combine the session after.
set -u
S=$1
HERE="$(cd "$(dirname "$0")" && pwd)"
REC="$HERE/../scripts/rec.ts"
: "${DH_CLI_TEST_ENT_SERVER:?}" "${DH_CLI_TEST_ENT_USER:?}" "${DH_CLI_TEST_ENT_PASSWORD:?}"
: "${DH_CLI_TEST_ENT_USER2:?}" "${DH_CLI_TEST_ENT_PASSWORD2:?}"
SERVER=$DH_CLI_TEST_ENT_SERVER
USER_=$DH_CLI_TEST_ENT_USER
HIDE=(--secret DH_CLI_TEST_USER="$USER_" --secret DH_CLI_TEST_USER2="$DH_CLI_TEST_ENT_USER2")
r(){ bun "$REC" run "$S" "${HIDE[@]}" "$@" | head -1; }
# Environment-only password sign-in: no key upload, so DH-24860 doesn't apply.
e(){ bun "$REC" run "$S" "${HIDE[@]}" --timeout 600 --env DH_CLI_SERVER="$SERVER" \
  --secret DH_CLI_USERNAME="$USER_" --secret DH_CLI_PASSWORD="$DH_CLI_TEST_ENT_PASSWORD" "$@"; }
# Each user in its own config directory, as two people would be.
mkdir -p "$S/config-viewer" "$S/config-owner"
VIEWER=(--env DH_CLI_CONFIG_DIR="$(cd "$S/config-viewer" && pwd)")
OWNER=(--env DH_CLI_CONFIG_DIR="$(cd "$S/config-owner" && pwd)")
e2(){ bun "$REC" run "$S" "${HIDE[@]}" --timeout 600 --env DH_CLI_SERVER="$SERVER" "${OWNER[@]}" \
  --secret DH_CLI_USERNAME="$DH_CLI_TEST_ENT_USER2" --secret DH_CLI_PASSWORD="$DH_CLI_TEST_ENT_PASSWORD2" "$@"; }
e1(){ e "$@" | head -1; }
# The shortcode in a step's JSON output.
shortcode(){ e "$@" | grep -o '"shortcode":"[a-z0-9]*"' | head -1 | cut -d'"' -f4; }

# --- profile login: fails while HTTPS_PROXY is set, until DH-24873 merges (dh
# takes the key upload through the proxy, where Bun's HTTP/2 fetch fails)
r --title "login: password from env" --want-exit 0 --timeout 120 \
  --note "Fails key_upload_failed behind HTTPS_PROXY: DH-24873 (auth-nodejs side: DH-24860)." \
  -- dh auth login "$SERVER" --method password --username "$USER_" --password-env DH_CLI_TEST_ENT_PASSWORD
r --title "login: password, json (key upload fails)" --want-exit 4 --timeout 120 \
  --note "Covers key_upload_failed while DH-24873 stands; once it's fixed, this needs another trigger." \
  -- dh auth login "$SERVER" --method password --username "$USER_" --password-env DH_CLI_TEST_ENT_PASSWORD -o json

# --- environment-only sign-in
e1 --title "env-only: auth status" --want-exit 0 -- dh auth status
e1 --title "env-only: console list" --want-exit 0 -- dh console
e1 --title "env-only: objects with no console" --want-exit 2 \
  --note "Expect console_required: none selected, none running; object commands don't create one." \
  -- dh object -o json

# --- defaults (global; keep workers at 1 GB on the shared server)
e1 --title "default: show" --want-exit 0 -- dh console default
e1 --title "default: language, server, engine" --want-exit 0 \
  -- dh console default --language python --server AutoQuery --engine DeephavenCommunity
e1 --title "default: --json" --want-exit 0 -- dh console default --json '{"heapSizeGb":1,"autoDeleteTimeoutSeconds":300}'
e1 --title "default: show json" --want-exit 0 -- dh console default -o json
e1 --title "default: --reset" --want-exit 0 -- dh console default --reset
e1 --title "default: after reset" --want-exit 0 -- dh console default -o json
e1 --title "default: heap 1 GB" --want-exit 0 \
  --note "Writes config/consoles.json under environment-only sign-in; docs/AUTH.md says env-only doesn't write the config directory." \
  -- dh console default --heap-size-gb 1

# --- create
C1=$(shortcode --title "create: every flag, --no-use" --want-exit 0 \
  -- dh console create --language groovy --heap-size-gb 1 --server AutoQuery --engine DeephavenCommunity --no-use -o json)
e1 --title "list: the --no-use console" --want-exit 0 \
  --note "The sole running console is marked ● even though --no-use left it unselected (docs/CONSOLE.md)." -- dh console
e1 --title "delete $C1" --want-exit 0 -- dh console delete "$C1" -f
C2=$(shortcode --title "create: --json" --want-exit 0 -- dh console create --json '{"language":"python","heapSizeGb":1}' -o json)
e1 --title "list json: the --json console in use" --want-exit 0 -- dh console -o json
e1 --title "create: impossible heap" --want-exit 5 \
  --note "Expect console_failed: the server rejects a heap over the queue's capacity. Open question: the error says outcome 'unknown' and suggests 'console detail' for a console the server never created." \
  -- dh console create --heap-size-gb 4096 --no-use -o json

# --- console_not_ready: with the 2048 MB queue full, a third console waits queued
C3=$(shortcode --title "create: second 1 GB console fills the queue" --want-exit 0 -- dh console create --no-use -o json)
e1 --title "create: third console queues; Ctrl-C the wait" --want-exit 3 \
  --note "The queue is full, so this console waits; Ctrl-C stops the CLI wait, not the create." \
  --sleep 8000 --signal SIGINT -- dh console create --no-use
C4=$(e --title "list json: the queued console" --want-exit 0 -- dh console -o json \
  | grep -o '"shortcode":"[a-z0-9]*","name":"[^"]*","state":"[A-Za-z]*"' \
  | grep -v '"state":"Running"' | grep -v "\"$C2\"\|\"$C3\"" | head -1 | cut -d'"' -f4)
e1 --title "exec on the queued console" --want-exit 5 --note "Expect console_not_ready: the console isn't running." \
  -- dh exec --console "$C4" -c 'print(1)' -o json

# --- clean up
for c in "$C4" "$C3" "$C2"; do e1 --title "delete $c" --want-exit 0 -- dh console delete "$c" -f; done
e1 --title "list: none left" --want-exit 0 -- dh console

# --- console_forbidden: user 2's console, shared with the test user as viewer only
# User 2's config has no defaults; the server's default heap can exceed the queue.
SHARED=$(e2 --title "user 2: create a console to share" --want-exit 0 \
  -- dh console create --heap-size-gb 1 --no-use -o json)
C5=$(echo "$SHARED" | grep -o '"shortcode":"[a-z0-9]*"' | head -1 | cut -d'"' -f4)
ID5=$(echo "$SHARED" | grep -o '"id":"[0-9]*"' | head -1 | cut -d'"' -f4)
if [ -z "$C5" ] || ! bun "$HERE/share-console.ts" "$C5"; then
  echo "console_forbidden steps skipped: user 2's console wasn't created or shared" >&2
  exit 1
fi
e1 "${VIEWER[@]}" --title "viewer: list a console shared by user 2" --want-exit 0 \
  --note "Finding: another user's console, shared as viewer, is listed and marked ● in use; as the sole running console, an unqualified exec would run on it." \
  -- dh console
e1 "${VIEWER[@]}" --title "viewer: delete user 2's console" --want-exit 4 \
  --note "Expect console_forbidden: the test user can see the console but not administer it." \
  -- dh console delete "$ID5" -f -o json
e1 "${VIEWER[@]}" --title "viewer: delete user 2's console, human" --want-exit 4 -- dh console delete "$ID5" -f
e2 --title "user 2: delete the shared console" --want-exit 0 -- dh console delete "$ID5" -f | head -1
e2 --title "user 2: none left" --want-exit 0 -- dh console | head -1

# --- key files: a key uploaded by an unproxied login, written as a key file.
# Setup only; the proxied login above keeps failing until DH-24873.
HOST=${SERVER%%:*}
KEY=$(cd "$S" && pwd)/files/test.key
mkdir -p "$S/files"
r --title "setup: password login, upload not proxied" --want-exit 0 --timeout 120 \
  --note "Setup for the key-file steps: NO_PROXY for the server, so the upload goes direct, as on a network without a proxy." \
  --env NO_PROXY="$HOST" --env no_proxy="$HOST" \
  -- dh auth login "$SERVER" --method password --username "$USER_" --password-env DH_CLI_TEST_ENT_PASSWORD
# A Deephaven key file has the base64 of "EC:" plus the key bytes.
S="$S" KEY="$KEY" bun -e '
const { credentials } = JSON.parse(await Bun.file(`${process.env.S}/config/credentials.json`).text());
const k = Object.values(credentials).find((c) => c.type === "keyPair");
const ec = (b) => Buffer.concat([Buffer.from("EC:"), Buffer.from(b, "base64")]).toString("base64");
const { writeFileSync } = await import("node:fs");
writeFileSync(process.env.KEY, `user ${process.env.DH_CLI_TEST_ENT_USER}\npublic ${ec(k.publicKey)}\nprivate ${ec(k.privateKey)}\n`, { mode: 0o600 });
'
r --title "login: --private-key-file" --want-exit 0 --timeout 120 \
  --note "Finding (edge case): the file holds the key dh generated for this profile, yet replacing the credential makes dh try to delete 'the previous key', which is this one. It fails only through the proxy, and is queued for the next sign-in." \
  -- dh auth login "$SERVER" --private-key-file "$KEY"
r --title "login: --private-key-file --copy-key" --want-exit 0 --timeout 120 \
  --note "Saves the key itself instead of the file's path." \
  -- dh auth login "$SERVER" --private-key-file "$KEY" --copy-key
r --title "login: --operate-as user 2 (refused)" --want-exit 4 --timeout 120 \
  --note "The test user may not operate as user 2. Open question: the detail, 'Challenge-response authentication failed', doesn't say operate-as was the cause, and dh adds no hint." \
  -- dh auth login "$SERVER" --private-key-file "$KEY" --operate-as "$DH_CLI_TEST_ENT_USER2" -o json
r --title "status: the key works" --want-exit 0 --timeout 120 -- dh auth status
# dh never deletes a supplied key; remove it on the server.
NO_PROXY=$HOST no_proxy=$HOST bun --experimental-http2-fetch "$HERE/delete-key.ts" "$KEY"
r --title "status: the deleted key is refused" --want-exit 4 --timeout 120 -- dh auth status -o json
r --title "logout" --want-exit 0 --timeout 120 -- dh auth logout --no-prompt
rm -f "$KEY"
