# PQ fields

This reference describes the fields exposed by Enterprise persistent-query
configuration and runtime objects. Names use the JSON field names accepted by
`dh pq -o json`, create and modify settings, and the Enterprise API vocabulary.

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
| `additionalMemory` | Number | Yes | Additional worker memory. |
| `dataMemoryRatio` | Number | Yes | Data memory ratio. |
| `jvmProfile` | String | Yes | JVM profile. |
| `jvmArguments` | Array of strings | Yes | One JVM argument per array element. |
| `classpathAdditions` | Array of strings | Yes | Additional classpath entries. |
| `envVarEntries` | Array of strings | Yes | Alternating environment variable names and values. |
| `enableGcLogs` | Boolean | Yes | Whether GC logging is enabled. |
| `timeout` | Number | Yes | Worker initialization timeout. |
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

Scheduled restart behavior has a query-specific setting named
`restartWhenRunning`.

`restartWhenRunning` controls scheduled restart behavior; it does not restart
a running worker on save. Use `dh pq start --restart` for an immediate restart.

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
| `restartUsers` | Integer | Yes | Restart user count or policy value. |

## Type-specific fields

`typeSpecificFields` is an object whose values contain both a type and value:

```json
{
  "TerminationDelay": {
    "type": "long",
    "value": "600000"
  }
}
```

Supported names and value types depend on the query type and server version.

