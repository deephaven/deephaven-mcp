#!/usr/bin/env bash
# Community regression suite. Usage: community.sh <session>
# Needs: a session made with --pass-env DH_PSK, and the servers from
# community-servers.sh. Prints one line per step; render the session after.
set -u
S=$1
HERE="$(cd "$(dirname "$0")" && pwd)"
REC="$HERE/../scripts/rec.ts"
CA="$HERE/../../../../tests/fixtures/tls/ca.pem"
FX=$S/files; mkdir -p "$FX"
r(){ bun "$REC" run "$S" "$@" | head -1; }
defer(){ bun "$REC" defer "$S" "$1" --reason "$2" >/dev/null; }

# Only a plugin reports these, and dh registers only built-in plugins until
# local and worker plugin loading lands; suites/test-plugin is ready for it.
PLUGINS_PENDING="Needs plugin loading (DH_CLI_PLUGIN_PACKAGES or a worker's js-plugins), not yet in dh; then suites/test-plugin's test-fail view covers it."
for c in conflict permission_denied plugin_failed; do defer "code:$c" "$PLUGINS_PENDING"; done

cat > "$FX/legacy-v1.json" <<JSON
{
  community: {
    sessions: {
      local: { host: "localhost", port: 10000, auth_type: "PSK", auth_token_env_var: "DH_PSK" },
      gone: { host: "dh-gone.example.invalid", port: 10000 },
    },
    session_creation: { max_concurrent_sessions: 2 },
  },
  enterprise: {
    systems: {
      corp: { connection_json_url: "https://dhe.example.invalid:8123/iris/connection.json", auth_type: "saml" },
    },
  },
}
JSON

# --- a config file that isn't valid JSON: internal (exit 1) by design today,
# though docs/AUTH.md describes internal as a bug in dh
mkdir -p "$FX/bad-config"; printf '{ not json' > "$FX/bad-config/config.json"
r --title "internal: config.json isn't valid JSON" --want-exit 1 \
  --note "internal by design (src/actions/auth/store.ts); docs/AUTH.md says internal is a bug in dh, and docs/CHANNELS.md documents another non-bug internal. Open question: a code of its own, or broaden the docs." \
  --env DH_CLI_CONFIG_DIR="$(cd "$FX/bad-config" && pwd)" -- dh auth status -o json

# --- no profile, fresh config
r --title "bare dh" --want-exit 0 -- dh
r --title "bare dh json" --want-exit 0 -- dh -o json
r --title "version" --want-exit 0 -- dh --version
r --title "channel list" --want-exit 0 --note "Expect this install's channel marked." -- dh channel
r --title "channel list json" --want-exit 0 -- dh channel -o json
r --title "agents" --want-exit 0 -- dh agents
r --title "agents json" --want-exit 0 -- dh agents -o json
r --title "auth: list, no profiles" -- dh auth
r --title "auth status, no profile" --want-exit 4 -- dh auth status -o json
r --title "migrate, no legacy config" -- dh auth migrate -o json
r --title "login: interactive, type server then PSK" --want-exit 0 \
  --wait-for 'log in to' --send 'localhost:10000\r' --wait-for 'Pre-shared key' --send "$DH_PSK" --send '\r' \
  --note "Community with only PSK enabled: no method question." -- dh auth login
r --title "logout" --want-exit 0 -- dh auth logout localhost:psk
r --title "first login finds a legacy config; --yes migrates it" --want-exit 4 --timeout 90 \
  --env DH_MCP_CONFIG_FILE="$FX/legacy-v1.json" \
  --note "docs/AUTH.md: the first login offers migration; failed entries make it exit migration_failed (4)." \
  -- dh auth login --yes

# --- migrate from a v1 legacy config
r --title "migrate --from the same config: local already migrated" --want-exit 4 \
  --wait-for 'Which servers' --send '\r' --timeout 90 \
  --note "Two entries still fail; session_creation listed as not migrated." \
  -- dh auth migrate --from "$FX/legacy-v1.json"
r --title "migrate again, piped --yes" --pipe --want-exit 4 --timeout 90 -- dh auth migrate --from "$FX/legacy-v1.json" --yes -o json
r --title "auth status after migrate" --want-exit 0 -- dh auth status
r --title "auth: list profiles" --want-exit 0 -- dh auth
r --title "auth: list profiles json" --want-exit 0 -- dh auth -o json

# --- every command's --help, from the manifest
bun -e '
  const m = await Bun.file(process.argv[1]).json();
  const walk = (cs) => cs.flatMap((c) => [c.command, ...walk(c.commands ?? [])]);
  console.log(["dh", ...walk(m.commands)].join("\n"));
' "$S/manifest.json" | while read -r cmd; do
  # shellcheck disable=SC2086 # the command path splits into words on purpose
  r --title "help: $cmd" --want-exit 0 -- $cmd --help </dev/null
done

# --- exec and objects, both entry points
r --title "exec inline: table t" --want-exit 0 -- dh exec -c 'from deephaven import empty_table
t = empty_table(5).update(["X = i", "Y = X * X"])'
r --title "console exec (canonical) json" --want-exit 0 -- dh console exec -c 'from deephaven import empty_table
t2 = empty_table(2)' -o json
printf 'from deephaven import time_table\ntt = time_table("PT1s")\n' > "$FX/script.py"
r --title "exec file" --want-exit 0 -- dh exec "$FX/script.py"
r --title "exec file --console shared" --want-exit 0 -- dh exec "$FX/script.py" --console shared
r --title "exec -c from stdin" --pipe --stdin 'from deephaven import empty_table
p = empty_table(3)' --want-exit 0 -- dh exec -c
r --title "exec: file and -c" --want-exit 2 -- dh exec "$FX/script.py" -c 'x = 1' -o json
r --title "exec: missing file" --want-exit 2 -- dh exec "$FX/nope.py" -o json
r --title "exec_failed" --want-exit 5 -- dh exec -c 'raise ValueError("boom")'
r --title "exec_failed json" --want-exit 5 -- dh exec -c 'raise ValueError("boom")' -o json
r --title "exec -o silent" --want-exit 0 -- dh exec -c 'v = 2' -o silent
r --title "exec interrupted" --want-exit 3 --sleep 1500 --signal INT -- dh exec -c 'import time; time.sleep(10)'
r --title "object list" --want-exit 0 -- dh object
r --title "console object list json" --want-exit 0 -- dh console object -o json
r --title "object detail t" --want-exit 0 -- dh object detail t
r --title "object detail t json" --want-exit 0 -- dh object detail t -o json
r --title "console object detail tt" --want-exit 0 -- dh console object detail tt
r --title "object table t" --want-exit 0 -- dh object table t
r --title "object table t --reverse" --want-exit 0 -- dh object table t --reverse
r --title "console object table --reverse json" --want-exit 0 -- dh console object table t --reverse -o json
r --title "object table --console shared (inherited flag)" --want-exit 0 -- dh object table t --console shared
# The full names, so each name of an aliased command is covered on its own.
r --title "console exec --console shared (canonical)" --want-exit 0 -- dh console exec -c 'v = 3' --console shared
r --title "console object --console shared (canonical)" --want-exit 0 -- dh console object --console shared
r --title "console object detail t json (canonical)" --want-exit 0 -- dh console object detail t -o json
r --title "console object table t (canonical)" --want-exit 0 -- dh console object table t
r --title "object table piped" --pipe --want-exit 0 -- dh object table t
r --title "object table: not_found" --want-exit 2 -- dh object table nope -o json
r --title "object: console_not_found" --want-exit 2 -- dh object --console zzzzzz -o json

# --- consoles on Community
r --title "console list" --want-exit 0 -- dh console
r --title "console list json" --want-exit 0 -- dh console -o json
r --title "console use shared" --want-exit 0 -- dh console use shared
r --title "console use shared json" --want-exit 0 -- dh console use shared -o json
for c in create detail default; do
  r --title "console $c: unsupported" --want-exit 5 -- dh console $c
  r --title "console $c json: unsupported" --want-exit 5 -- dh console $c -o json
done
r --title "console delete: unsupported" --want-exit 5 -- dh console delete -f
r --title "console delete json: unsupported" --want-exit 5 -- dh console delete -f -o json

# --- profiles
r --title "auth rename" --want-exit 0 -- dh auth rename localhost:psk lh
r --title "auth rename json" --want-exit 0 -- dh auth rename lh lh2 -o json
r --title "auth use" --want-exit 0 -- dh auth use lh2
r --title "auth use json" --want-exit 0 -- dh auth use lh2 -o json
r --title "--profile unknown" --want-exit 2 -- dh --profile nope auth status -o json
r --title "auth use, --no-prompt" --pipe --want-exit 2 -- dh --no-prompt auth use
r --title "logout --all" --want-exit 0 -- dh auth logout --all -o json

# --- login (starts with no profile)
r --title "login: --no-prompt, no server" --pipe --want-exit 2 -- dh --no-prompt auth login
r --title "login: picker ignores typed text; Enter picks the highlighted server" --want-exit 3 \
  --wait-for 'Other' --send 'localhost:10000\r' --wait-for 'Pre-shared key' --send '\x03' -- dh auth login
r --title "login: picker, paste a server with a newline" --timeout 10 \
  --wait-for 'Other' --paste 'localhost:10000\r' --wait-for 'Pre-shared key' --send '\x03' \
  --note "Known finding (minor): a paste ending in a newline arrives as one chunk; the picker ignores it, Enter included, and waits until killed. Typed keys work (previous step)." -- dh auth login
r --title "login: picker offers the migrated server; Enter picks it" --want-exit 0 \
  --wait-for 'Other' --send '\r' --wait-for 'Pre-shared key' --send "$DH_PSK" --send '\r' \
  --note "logout --all keeps the server migrate imported; login offers it." -- dh auth login
r --title "login with a profile: menu, re-authenticate" --want-exit 0 \
  --wait-for 'What would you like to do' --send '\e[B\e[B\r' \
  --wait-for 'Which profile' --send '\r' --wait-for 'Pre-shared key' --send "$DH_PSK" --send '\r' \
  --note "Third menu item: Re-authenticate a profile. It asks which profile though only one exists." -- dh auth login
r --title "login: cancel at the key prompt" --want-exit 3 \
  --wait-for 'Pre-shared key' --send '\x03' -- dh auth login localhost:10000
r --title "login again: same server, --psk-env" --want-exit 0 -- dh auth login localhost:10000 --method psk --psk-env DH_PSK
r --title "login json" --want-exit 0 -- dh auth login localhost:10000 --method psk --psk-env DH_PSK -o json
r --title "login: --psk-stdin" --pipe --stdin "$DH_PSK" --want-exit 0 -- dh auth login localhost:10000 --method psk --psk-stdin
r --title "login: wrong PSK" --want-exit 4 --secret DH_BAD_PSK=not-the-psk -- dh auth login localhost:10000 --method psk --psk-env DH_BAD_PSK -o json
r --title "login: --psk-env unset" --want-exit 2 --note "Flag error at login: usage. credential_unavailable is for a saved profile." -- dh auth login localhost:10000 --method psk --psk-env DH_UNSET_PSK -o json
r --title "login: nothing listening" --want-exit 5 -- dh auth login localhost:10999 --method psk --psk-env DH_PSK -o json
r --title "login: method the server doesn't offer" --want-exit 2 --note "usage, with the available methods in the hint." -- dh auth login localhost:10000 --method password --username u -o json --no-prompt

# --- login: other servers and flags
r --title "login: anonymous server, --no-default" --want-exit 0 -- dh auth login localhost:10001 --method anonymous --no-default
r --title "login: TLS without --ca-cert" --want-exit 5 --note "server_unreachable; the hint names the certificate problem." -- dh auth login https://localhost:10443 --method psk --psk-env DH_PSK -o json
r --title "login: TLS with --ca-cert, --default" --want-exit 0 -- dh auth login https://localhost:10443 --method psk --psk-env DH_PSK --ca-cert "$CA" --default
r --title "auth status: TLS profile is the default" --want-exit 0 -- dh auth status -o json
r --title "login: custom handler, --token-env" --want-exit 2 \
  --note "usage: the PSK handler class reads as psk, so this server offers no custom method. A real custom path needs a server with another handler." \
  -- dh auth login localhost:10000 --method custom --handler io.deephaven.authentication.psk.PskAuthenticationHandler --token-env DH_PSK -o json --no-default
r --title "login: custom handler, --token-stdin" --pipe --stdin "$DH_PSK" --want-exit 2 \
  -- dh auth login localhost:10000 --method custom --handler io.deephaven.authentication.psk.PskAuthenticationHandler --token-stdin -o json --no-default
r --title "login: --password-env on a PSK-only server" --want-exit 2 --note "usage. The real password path is Enterprise." \
  -- dh auth login localhost:10000 --method password --username u --password-env DH_PSK -o json --no-default
r --title "login: --password-stdin on a PSK-only server" --pipe --stdin x --want-exit 2 \
  -- dh auth login localhost:10000 --method password --username u --password-stdin -o json --no-default
r --title "login: SSO flags with PSK" --want-exit 0 \
  --note "UX question: --expect-user and --no-browser are SSO-only (checked only for SAML), and are accepted without a warning here." \
  -- dh auth login localhost:10000 --method psk --psk-env DH_PSK --expect-user psk --no-browser --no-default

# --- errors that need set-up
r --title "login: profile reading DH_PSK_ALT" --want-exit 0 --secret DH_PSK_ALT="$DH_PSK" -- dh auth login localhost:10000 --method psk --psk-env DH_PSK_ALT --no-default
r --title "credential_unavailable: DH_PSK_ALT not set" --want-exit 4 -- dh --profile localhost:psk auth status -o json
bun "$HERE/fake-enterprise.ts" 10098 & FAKE=$!
sleep 1
r --title "server_unsupported: Enterprise without a client library" --want-exit 5 -- dh auth login localhost:10098 -o json --no-prompt
kill "$FAKE"
docker rm -f dh-cli-test-expire >/dev/null 2>&1
docker run -d --name dh-cli-test-expire -p 10002:10000 -e START_OPTS="-Xmx1g -DAuthHandlers=io.deephaven.authentication.psk.PskAuthenticationHandler -Dauthentication.psk=first-psk" ghcr.io/deephaven/server:latest >/dev/null
until curl -sf -o /dev/null http://localhost:10002/ide/; do sleep 2; done
r --title "login to a server whose key will change" --pipe --stdin first-psk --redact first-psk --want-exit 0 \
  -- dh auth login 127.0.0.1:10002 --method psk --psk-stdin --no-default
docker rm -f dh-cli-test-expire >/dev/null
docker run -d --name dh-cli-test-expire -p 10002:10000 -e START_OPTS="-Xmx1g -DAuthHandlers=io.deephaven.authentication.psk.PskAuthenticationHandler -Dauthentication.psk=second-psk" ghcr.io/deephaven/server:latest >/dev/null
until curl -sf -o /dev/null http://localhost:10002/ide/; do sleep 2; done
r --title "auth_expired: the server's key changed" --want-exit 4 -- dh --profile 127.0.0.1:psk auth status -o json
docker rm -f dh-cli-test-expire >/dev/null
r --title "logout --all" --want-exit 0 -- dh auth logout --all -o json

# --- channels (replaces only the session's copy of dh)
r --title "channel use: unknown" --want-exit 2 -- dh channel use nope -o json
r --title "channel use release" --want-exit 0 -- dh channel use release
r --title "version after channel use" --want-exit 0 -- dh --version
r --title "channel list after switch" --want-exit 0 -- dh channel
