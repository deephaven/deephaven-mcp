# TypeScript Plugins

Plugins add `dh object` views and resolvers, documented in
[Object plugins](OBJECTS.md#object-plugins).

A plugin is built into `dh` (`table` and `ui`) or bundled in a Deephaven web
plugin. The `ui` plugin starts built in; the plan is to bundle it with the
existing `deephaven.ui` web plugin. Installing the web plugin on a worker
provides it, and `dh` fetches it from the worker that holds the object, so
what `dh` can show matches the server, and there's nothing to install in `dh`
itself.

Plugins run in a sandbox. They can use the Deephaven JS API on the object
they're given, signed in with your profile and limited to its permissions.
They can't reach your file system, other profiles or saved credentials.

How plugins are defined, packaged and sandboxed is documented in
[TypeScript plugins design](PLUGINS_TS_DESIGN.md). Listing plugins and
fetching them is documented in [Plugins](PLUGINS.md#managing-plugins).

## Errors

Errors from plugins. Errors from `dh object` itself, such as an unknown view
or locator, are documented in [Objects](OBJECTS.md#errors).

| Exit | Code | Meaning | What to do |
| --- | --- | --- | --- |
| 2 | `plugin_invalid` | The plugin's files are malformed or don't match its spec | Tell the plugin's author |
| 2 | `not_found` | A plugin reported something missing | — |
| 2 | `conflict` | A plugin reported a conflicting state | — |
| 4 | `permission_denied` | A plugin reported that you aren't allowed | — |
| 6 | `plugin_failed` | The plugin's code failed; the message is the plugin's | Rerun with `DH_CLI_DEBUG=1` for its stack |

A plugin that reaches for something it isn't allowed fails with
`plugin_failed` and a message naming it, for example
`Table.setTotalsConfig is not available to plugins`.

## Environment variables

| Variable | Effect |
| --- | --- |
| `DH_CLI_PLUGIN_PACKAGES` | Local plugin package directories, separated by `:` (`;` on Windows), used instead of the worker's same-named packages; for plugin authors |
| `DH_CLI_DEBUG=1` | Show plugin stacks |
