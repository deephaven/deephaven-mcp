# PQ fields

This reference describes the fields exposed by Enterprise persistent-query
configuration and runtime objects. Names use the JSON field names accepted by
`dh pq -o json`, create and modify settings, and the Enterprise API vocabulary.

## Create and modify flags

These flags apply to both `dh pq create` and `dh pq modify`, except
`--pq-name` (modify only). Editable fields without a flag use `--json` or
positional JSON. See [create and modify](PQ.md#create-and-modify) for input
precedence and replacement behavior.

| Flag | JSON field | Value |
| --- | --- | --- |
| `--pq-name <name>` | `name` | New name; modify only. |
| `--configuration-type <type>` | `type` | `Script` or `RunAndDone`. |
| `--enabled` / `--disabled` | `enabled` | Enable or disable the PQ. |
| `--owner <user>` | `owner` | Owner username. |
| `--server <name>` | `dbServerName` | Enterprise server pool. |
| `--engine <name>` | `workerKind` | Worker engine. |
| `--language <language>` | `scriptLanguage` | `Python` or `Groovy`, case-insensitive. |
| `--git-script-path <path>` / `--script-path <path>` | `scriptPath` | Server repository script path. |
| `--script-body <code>` | `scriptCode` | Inline script. |
| `--script-body-path <path>` | `scriptCode` | Local script file, or `-` for stdin. |
| `--heap-size-gb <n>` | `heapSize` | Heap size in GB. |
| `--additional-memory-gb <n>` | `additionalMemory` | Additional worker memory in GB. |
| `--data-memory-ratio <n>` | `dataMemoryRatio` | Buffer pool to heap ratio. |
| `--jvm-profile <name>` | `jvmProfile` | JVM profile name. |
| `--jvm-arg <arg>` | `jvmArguments` | One argument; repeatable. |
| `--class-path <path>` | `classpathAdditions` | One server-side classpath entry; repeatable. |
| `--env <key=value>` | `envVarEntries` | One environment variable; repeatable. |
| `--enable-gc-logs` / `--disable-gc-logs` | `enableGcLogs` | Enable or disable GC logs. |
| `--init-timeout-ms <n>` | `timeout` | Initialization timeout in whole milliseconds. |
| `--python-venv <json>` | `pythonControl` | JSON object serialized into the string field. |
| `--generic-worker-control <json>` | `genericWorkerControl` | JSON worker-control text. |
| `--kubernetes-control <json>` | `kubernetesControl` | JSON worker-control text. |
| `--schedule <key=value>` | `scheduling` | One scheduler entry; repeatable. |
| `--auto-delete-timeout <seconds>` | `scheduling`, `typeSpecificFields` | Replace scheduler and termination delay. |
| `--replica-count <n>` | `replicaCount` | Desired replicas. |
| `--spare-count <n>` | `spareCount` | Desired spares. |
| `--assignment-policy <policy>` | `assignmentPolicy` | Worker assignment policy. |
| `--assignment-policy-params <value>` | `assignmentPolicyParams` | Assignment policy parameters. |
| `--admin-group <group>` | `adminGroups` | One admin group; repeatable. |
| `--viewer-group <group>` | `viewerGroups` | One viewer group; repeatable. |
| `--restart-users <policy>` | `restartUsers` | `RU_ADMIN`, `RU_ADMIN_AND_VIEWERS`, or `RU_VIEWERS_WHEN_DOWN`. |

`--env` splits on the first `=` and stores alternating names and values.
`--python-venv` accepts an object such as `{"ephemeral_venv":true}` and
replaces the entire `pythonControl` document. Timeout updates via either the
flag or JSON must be whole milliseconds.

## Identity and status

| Field | JSON type | Editable | Description |
| --- | --- | --- | --- |
| `name` | String | Yes | PQ name. |
| `serial` | Decimal string | Read-only | Stable server identifier. |
| `type` | String | Yes | Query configuration type. |
| `enabled` | Boolean | Yes | Whether the PQ is enabled. |
| `displayable` | Boolean | Read-only | Whether the PQ is available for display. |
| `owner` | String | Yes | PQ owner. |
| `configVersion` | String or null | Read-only | Configuration version used for edit conflict checks. |

## Worker configuration

| Field | JSON type | Editable | Description |
| --- | --- | --- | --- |
| `dbServerName` | String | Yes | Database or query server name. |
| `workerKind` | String or null | Yes | Worker engine. |
| `scriptLanguage` | String or null | Yes | Script language. |
| `scriptPath` | String or null | Yes | Script path. |
| `scriptCode` | String or null | Yes | Script source. |
| `heapSize` | Number | Yes | Heap size in GB. |
| `additionalMemory` | Number | Yes | Additional worker memory in GB. |
| `dataMemoryRatio` | Number | Yes | Buffer pool to heap ratio. |
| `jvmProfile` | String | Yes | JVM profile. |
| `jvmArguments` | Array of strings | Yes | One JVM argument per array element. |
| `classpathAdditions` | Array of strings | Yes | Additional classpath entries. |
| `envVarEntries` | Array of strings | Yes | Alternating environment variable names and values. |
| `enableGcLogs` | Boolean | Yes | Whether GC logging is enabled. |
| `timeout` | Number | Yes | Worker initialization timeout in milliseconds. |
| `genericWorkerControl` | String or null | Yes | JSON worker-control text for generic workers. |
| `kubernetesControl` | String or null | Yes | JSON worker-control text for Kubernetes. |
| `pythonControl` | String or null | Yes | JSON worker-control text for Python workers. |
| `typeSpecificFields` | Object or null | Yes | Query-type-specific typed fields. |

`envVarEntries` uses pairs:

```json
["MODE", "test", "REGION", "east"]
```

`jvmArguments` uses one argument per element:

```json
["-Xmx4g", "-Dmode=test"]
```

The worker control fields are JSON text stored in string properties:

```json
{
  "pythonControl": "{\"autoUpgrade\":true}",
  "kubernetesControl": "{\"podTemplate\":\"...\"}"
}
```

## Scheduling

| Field | JSON type | Editable | Description |
| --- | --- | --- | --- |
| `scheduling` | Array of strings | Yes | Scheduling definition entries. |
| `schedulingStartTime` | String or null | Read-only | Effective scheduling start. |
| `schedulingEndTime` | String or null | Read-only | Effective scheduling end. |
| `schedulingTimeZone` | String or null | Read-only | Scheduling time zone. |
| `schedulingDetails` | String or null | Read-only | Effective scheduling details. |

Scheduling entries use the Enterprise API string format. The server supplies
default entries, for example `StartTime=07:55:00`, and the query editor parses
them.

`RestartWhenRunning=Yes` or `RestartWhenRunning=No` is an entry in
`scheduling`. When changing it, include all scheduling entries to retain:
the supplied list replaces the whole schedule. It controls scheduled restart,
not an immediate restart; use `dh pq start --restart` for that.

## Replicas and assignment

| Field | JSON type | Editable | Description |
| --- | --- | --- | --- |
| `replicaCount` | Integer | Yes | Desired replica count. |
| `spareCount` | Integer | Yes | Desired spare replica count. |
| `assignmentPolicy` | String or null | Yes | Worker assignment policy. |
| `assignmentPolicyParams` | String or null | Yes | Assignment policy parameters. |
| `replicas` | Array | Read-only | Active replica states. |
| `spares` | Array | Read-only | Spare replica states. |
| `designated` | Object or null | Read-only | Designated replica state for this PQ. |

Each replica and spare object has runtime fields:

| Field | JSON type | Description |
| --- | --- | --- |
| `status` | String or null | Replica status. |
| `runningVersion` | String | Configuration version used by the running worker. |
| `numberFailures` | Integer | Observed worker failures. |
| `workerHost` | String or null | Worker host. |
| `workerName` | String or null | Worker name. |
| `processInfoId` | String or null | Worker process identifier. |
| `grpcUrl` | String | Worker gRPC endpoint. |
| `websocketUrl` | String or null | Worker WebSocket endpoint. |
| `ideUrl` | String or null | Worker IDE endpoint. |
| `jsApiUrl` | String or null | Worker JavaScript API endpoint. |
| `communityPort` | Integer | Community port. |
| `websocketPort` | Integer | WebSocket port. |
| `workerPort` | Integer | Worker port. |
| `dispatcherHost` | String or null | Dispatcher host. |
| `dispatcherPort` | Integer | Dispatcher port. |
| `initStartTime` | Timestamp or null | Worker initialization start. |
| `initEndTime` | Timestamp or null | Worker initialization end. |
| `lastUpdateTime` | Timestamp or null | Most recent worker update. |
| `lastModifiedByAuthenticated` | String | Authenticated user who last changed the worker state. |
| `errorMessage` | String or null | Worker error message. |
| `shortCauses` | String or null | Short error cause summary. |
| `fullStackTrace` | String or null | Full worker stack trace. |
| `objects` | Array | Objects exposed by the replica. |

Status is also available through `designated.status` for the designated worker
and through `replicas[n].status` for each replica.

## Permissions and restart behavior

| Field | JSON type | Editable | Description |
| --- | --- | --- | --- |
| `adminGroups` | Array of strings | Yes | Groups allowed to administer the PQ. |
| `viewerGroups` | Array of strings | Yes | Groups allowed to view the PQ. |
| `restartUsers` | Integer | Yes | Restart policy: `1` for admins, `2` for admins and viewers, `4` for viewers when down. |

## Type-specific fields

`typeSpecificFields` is an object whose values contain both a type and value:

```json
{
  "typeSpecificFields": {
    "TerminationDelay": {
      "type": "long",
      "value": "600000"
    }
  }
}
```

Supported names and value types depend on the query type and server version.

