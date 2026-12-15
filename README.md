# dh — Deephaven CLI

A single compiled binary, built with Bun, that updates itself from GitHub
releases.

```sh
curl -fsSL https://github.com/deephaven/deephaven-mcp/releases/download/cli-channel-release/install.sh | sh
```

On Windows (PowerShell):

```powershell
irm https://github.com/deephaven/deephaven-mcp/releases/download/cli-channel-release/install.ps1 | iex
```

This installs to `~/.local/bin/dh` (Windows:
`%LOCALAPPDATA%\Programs\dh\dh.exe`; override with `DH_CLI_INSTALL_DIR`) and adds
that directory to your `PATH`: on macOS/Linux via your shell's startup file
(`.zshrc`, `.bashrc`/`.bash_profile`, fish `config.fish`, or `.profile`), on
Windows via the user `PATH`. Set `DH_CLI_INSTALL_NO_MODIFY_PATH=1` to skip that. The
directory must be writable by the user, or `dh` can't update itself.

To install a specific version (`3.0.1`, `v3.0.1` or `cli-v3.0.1`, pre-releases
included), set `DH_CLI_INSTALL_VERSION`. To stay on it, also set
`DH_CLI_AUTO_UPDATE=off`; otherwise the next `dh` command updates to the channel's
build.

```sh
curl -fsSL https://github.com/deephaven/deephaven-mcp/releases/download/cli-channel-release/install.sh | DH_CLI_INSTALL_VERSION=3.0.1 sh
export DH_CLI_AUTO_UPDATE=off
```

## Signing in

```sh
dh auth login dhe.example.com      # Enterprise: SSO in the browser, once
dh auth login localhost:10000      # Community
dh auth                            # list profiles
```

Each sign-in is saved as a profile, and later commands use the default one.
Methods, profiles, scripting and CI, JSON output and error codes are covered in
[Signing in with `dh auth`](docs/AUTH.md).

## Interactive consoles

Manage CLI-created Enterprise interactive consoles with `dh console`. Create
and select one with `dh console create`, inspect it with `dh console detail`,
or select an existing one with `dh console use`. See
[Interactive consoles](docs/CONSOLE.md) for settings, defaults, cancellation,
and Community support.

## Persistent queries

Manage Enterprise persistent queries with `dh pq`, including profiles, PQ
selection, lifecycle commands, settings, collection shaping, and worker
execution. See [Persistent queries](docs/PQ.md) for commands and examples.

## Release channels

Each install follows one release channel: `release` (the default), `rc`, or an
experimental `alpha-<id>`. Install on a channel with `DH_CLI_CHANNEL=rc` in the
install command; switch an existing install with `dh channel use rc`. See
[Release channels](docs/CHANNELS.md) for side-by-side installs, JSON output and
per-channel profiles.

## Objects

List a console's objects with `dh object`, and look at one with its view,
such as `dh object table my_tbl` or `dh object ui-dashboard my_dash`, or with
`dh object detail`, which picks the view for you. See [Objects](docs/OBJECTS.md)
for object ids, views and JSON output.

## Plugins

Plugins add ways to look at objects, such as `dh object ui-dashboard` for
`deephaven.ui` dashboards. Built-in plugins show tables and `deephaven.ui`
objects; others come from your Deephaven server, so what `dh` can show matches
the server it's connected to, and there's nothing to install in `dh` itself.
See [Plugins](docs/PLUGINS.md), [TypeScript Plugins](docs/PLUGINS_TS.md) and
[Shell Plugins](docs/PLUGINS_SHELL.md).

Shell plugins add commands that run tools on the same machine, such as
`dh ctl intraday truncate` for `dhctl` on a Deephaven Enterprise node.

## Auto-update

`dh` checks its channel's build at most once per `DH_CLI_UPDATE_INTERVAL` (default
24 hours) and, if its version differs, replaces itself after verifying its
SHA-256.

| Env var                  | Effect                                                               |
| ------------------------ | -------------------------------------------------------------------- |
| `DH_CLI_UPDATE_URL`      | Manifest URL (unset or empty: the `cli-channel-<channel>` release's) |
| `DH_CLI_UPDATE_INTERVAL` | Hours between update checks (default 24; 0 = always)                 |
| `DH_CLI_AUTO_UPDATE=off` | Disable auto-update                                                  |
| `DH_CLI_DEBUG=1`         | Print update errors (otherwise updates fail silently)                |

Update and install URLs, including every redirect, must use HTTPS. Plain HTTP is
allowed only for loopback (`localhost`, `127.0.0.1`, `[::1]`) test servers;
`install.sh` allows it only for the starting URL, so its redirects must still be
HTTPS.

## Development

Building, testing and releasing are covered in the
[Developer Guide](docs/DEVELOPER_GUIDE.md). Read
[Architecture](docs/ARCHITECTURE.md) before adding or changing a command.
