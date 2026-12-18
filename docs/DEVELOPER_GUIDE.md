# dh — Developer Guide

For installing and using `dh`, see the [README](../README.md). For how the code
is organized and the rules for adding commands, see
[Architecture](ARCHITECTURE.md).

## Prerequisites

[Bun](https://bun.sh); the version is pinned in `package.json`'s
`packageManager` field, which CI also reads. Run `bun install` first.

## Common tasks

```sh
bun run dev              # run from source (never auto-updates)
bun run build            # compile for this platform -> dist/ (--all for every target)
bun test                 # unit and CLI tests, plus an install from a fake GitHub that proves dh updates itself
bun run check            # Biome format + lint, and tsc type-check
```

For profile-backed, exploratory CLI testing or reproducing a bug, use the
[CLI testing skill](../.agents/skills/dh-cli-testing/SKILL.md). Its reports are
written to the Git-ignored `.cli-test-transcripts/` directory; the agent must
not commit them. Reports retain useful nonsecret details and are checked for
accidentally exposed secrets before saving.
The skill's formatter tests run separately:
`bun test ./.agents/skills/dh-cli-testing/tests/transcript_formatter.test.ts`.

CI (`.github/workflows/ci.yml`) runs `check` on Ubuntu and `test` on Ubuntu,
macOS and Windows for every pull request and push to `main` or `v3_rewrite`.
Each publish runs it again without macOS: macOS jobs can wait a long time for a
hosted runner, or be cancelled when none is free.

## Built-in plugins

Built-in plugins, such as `table`, live in `src/plugins/builtin/<name>/` and
are written like any plugin, with `definePlugin` from `@deephaven/cli-plugin`
(`packages/cli-plugin/`, a workspace package). `bun run build` checks and
bundles each one into the binary. From source, `dh` reads each definition for
its views, and bundles its code only when a view runs.

Tests against a real Community server are skipped unless
`DH_TEST_DHC_PSK_URL` (such as `localhost:10123`) and `DH_TEST_DHC_PSK` are
set; see `tests/object/live.test.ts` for a `docker run` that starts one.

## How auto-update works

Channels, publishing and versions are described in
[Release architecture](RELEASE_ARCHITECTURE.md); this section covers what the
binary does.

Updates come from **channel releases**: one GitHub release per channel, named
`cli-channel-<channel>` (`cli-channel-release`, `cli-channel-rc`, …), whose
`manifest.json` always names that channel's current build. Every publish to the
channel replaces the manifest and moves the release's tag; the builds it names
live in the versioned `cli-v…` releases, which never change.

After each command finishes and prints its output (except `--help` and
`--version`), `dh` checks for an update, at most once per `DH_CLI_UPDATE_INTERVAL`.
It reads its channel from `dh.meta` beside the executable (else `release`) and
fetches that channel release's manifest, e.g.
`https://github.com/deephaven/deephaven-mcp/releases/download/cli-channel-rc/manifest.json`
(the repo is baked in at build time: `GITHUB_REPOSITORY` on CI, so a fork's
builds update from the fork). If the manifest's version differs from the
installed one in `dh.meta` (higher or lower), `dh` downloads the build for this platform, checks the
SHA-256, swaps it in place of its own executable, and saves the new version in
`dh.meta`. The time of the last check is kept there too. Only compiled binaries on a published channel update
themselves: the build bakes in the version and channel with `--define`, and
`bun run dev` and local `bun run build` binaries are `dev` builds, which never
update.

`dh.meta` (`dh.exe.meta` on Windows) is a JSON object, `{"channel":"rc",
"version":"3.1.1-rc.2","lastUpdateCheck":"<ISO 8601>"}`. The install scripts write it fresh; the CLI
changes only its own keys, keeps unknown ones, and treats a bad file as empty.

```json
{
  "version": "3.0.1",
  "binaries": {
    "darwin-arm64": {
      "url": "https://github.com/deephaven/deephaven-mcp/releases/download/cli-v3.0.1/dh-darwin-arm64",
      "sha256": "..."
    }
  }
}
```

Every shipped binary reads this URL and format, so keep both backward
compatible.

## Releasing

Every push or merge to a `cli-channel/<channel>` branch publishes the next build
on that channel; CI computes the version. Why it works this way, and what each
publish creates, is in [Release architecture](RELEASE_ARCHITECTURE.md).

- **Release candidate:** open a PR from `v3_rewrite` into `cli-channel/rc` and
  merge it with a merge commit. PRs into `cli-channel/rc` and
  `cli-channel/release` use merge commits, never squash.
- **Release:** open a PR from `cli-channel/rc` into `cli-channel/release`. The
  `release-pr` check and the macOS tests must pass; merging publishes.
- **Experiment:** push a new `cli-channel/alpha-<id>` branch to create the
  channel, then merge a feature branch into it with a PR.
- **Hotfix:** follow [Hotfixes](RELEASE_ARCHITECTURE.md#hotfixes).
- **Minor or major bump:** set `version` in `package.json` (e.g. `3.2.0`) in a PR
  into `v3_rewrite`. It takes effect when `v3_rewrite` is next merged into
  `cli-channel/rc` (`3.2.0-rc.0`), then promoted to release (`3.2.0`); see
  [Minor and major bumps](RELEASE_ARCHITECTURE.md#minor-and-major-bumps).
- **Failed publish:** a run can fail partway through publishing. It may leave a
  versioned release that no channel points to, which is harmless, or a channel
  release without its `manifest.json`, so updates and installs on that channel
  fail until it's republished. Check the run's log, fix the cause if needed, and
  use "Re-run jobs" in Actions on the run for the branch's newest commit (the
  failed run, unless a newer commit has landed since): it publishes the next
  version and completes the channel release. Don't re-run an older commit's
  run: it never moves the channel, and while the newest commit's run is still
  pending, starting it cancels that run, so nothing publishes the newest commit.
- **Deleted channel tag:** `cli-channel-*` tags aren't protected by a ruleset
  (GitHub can't let only the workflow move them). If one is deleted, its
  channel release becomes a draft and installs and updates on that channel
  fail. Delete the draft release, then re-run the channel's newest Release run
  as for a failed publish; it recreates the tag and the channel release.

To try a published channel's build in an existing install without changing its
saved channel (this replaces the binary when the versions differ, and the next
normal update puts the saved channel's build back):

```sh
DH_CLI_UPDATE_URL=https://github.com/deephaven/deephaven-mcp/releases/download/cli-channel-rc/manifest.json \
  DH_CLI_UPDATE_INTERVAL=0 DH_CLI_DEBUG=1 dh
```

To leave the main install untouched, install a second copy instead:
`DH_CLI_CHANNEL=rc DH_CLI_INSTALL_DIR=~/dh-rc`.

### Repo setup

The repo's settings and rulesets are managed with Terraform in
`deephaven/infra` (`terraform/github.tf`, the `deephaven-mcp` resources);
change them there, not in GitHub's settings. They are:

- Merge commits allowed for the repo, with a ruleset keeping PRs into `main`
  and `mcp2` squash-only.
- Branch ruleset on `cli-channel/release` and `cli-channel/rc`: block force
  pushes and deletion; require a pull request with 0 approvals and allow only
  merge commits (no squash or rebase); require the checks `check`,
  `test (ubuntu-latest)` and `test (windows-latest)`.
- Branch ruleset on `cli-channel/release`: require a pull request with an
  approving review, and require the checks `release-pr` and
  `test (macos-latest)`.
- Tag ruleset on `cli-v*`: block updates and deletion.

Then a repo admin creates `cli-channel/release` and `cli-channel/rc` from
`v3_rewrite`.

On a fork, set these up by hand instead: allow merge commits (Settings →
General) and create the three `cli-*` rulesets (Settings → Rules →
Rulesets).

### Moving the trunk

The trunk, where features land and `rc` is promoted from, is `v3_rewrite` for
now. When it moves to `main`:

- Set `TRUNK_BRANCH` in `scripts/release-check.ts` to `main`. It names the
  trunk in the `release-contains` hint, and the tests use it.
- Remove `v3_rewrite` from the `push` branches in `.github/workflows/ci.yml`.
- Replace `v3_rewrite` in `docs/DEVELOPER_GUIDE.md` and
  `docs/RELEASE_ARCHITECTURE.md`, and remove this section.
  `git grep v3_rewrite` should then find nothing outside `plans/`.

### Testing on a fork

The release workflow takes the repo from `GITHUB_REPOSITORY`, so merging into a
fork's `cli-channel/<channel>` branch (with Actions enabled) produces binaries,
a manifest and install scripts that all point at the fork. Apply the repo setup
to the fork too, to test the rulesets. Make every PR within the fork: GitHub's
new-PR page defaults the base to the upstream repo, and the release checks
reject a PR that crosses repos. Merge into `cli-channel/release` once so
the install scripts exist, install from the fork's
`releases/download/cli-channel-release/install.sh` with `DH_CLI_CHANNEL=rc`, merge
into `cli-channel/rc` twice, and run `DH_CLI_UPDATE_INTERVAL=0 DH_CLI_DEBUG=1 dh` to see
it update, with no other overrides.
