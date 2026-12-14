# pd-ctl

`pd-ctl` is a command line tool for PD, used to obtain the state information of the cluster and tune the cluster.

## Build

1. [Go](https://golang.org/) Version 1.27.3 or later
2. In the root directory of the [PD project](https://github.com/tikv/pd), use the `make pd-ctl` command to compile and generate `bin/pd-ctl`.

## Usage

The details about how to use `pd-ctl` can be found in [PD Control User Guide](https://docs.pingcap.com/tidb/dev/pd-control).

## GC commands

Run `pd-ctl gc` or `pd-ctl gc --help` to see the available commands. Both `gc state` and `gc barrier` accept `--timeout` to set a positive timeout per RPC (default `30s`). They write JSON results to stdout and warnings and errors to stderr.

### GC state troubleshooting

Use `gc state keyspace <id>` or `gc state all` to inspect the safe points and barriers that can block GC. Both commands are read-only and emit deterministic JSON for scripts and diffs.

The default `keyspace` and `all` views request global barriers. They omit barriers that PD returns with a zero TTL because those barriers normally represent expired barriers awaiting lazy deletion. Add `--include-expired` to include those barriers in the existing `gc_barriers` or `global_gc_barriers` array with `ttl_seconds` set to `0`. An empty `global_gc_barriers` array means PD returned no global barriers.

For example, inspect one keyspace and include zero-TTL barriers:

```bash
pd-ctl gc state keyspace 42 --include-expired
```

Use `keyspace` when diagnosing one GC scope. Inspect a keyspace by its decimal ID:

```bash
pd-ctl gc state keyspace 42
```

```json
{
  "requested_keyspace_id": 42,
  "effective_keyspace_id": 4294967295,
  "is_keyspace_level_gc": false,
  "txn_safe_point": 465000000000000000,
  "gc_safe_point": 464900000000000000,
  "gc_barriers": [
    {
      "barrier_id": "br",
      "barrier_ts": 464950000000000000,
      "ttl_seconds": 3600
    }
  ],
  "global_gc_barriers": [
    {
      "barrier_id": "native_br",
      "barrier_ts": 464940000000000000,
      "ttl_seconds": 9223372036854775807
    }
  ]
}
```

The response contains both `requested_keyspace_id` and `effective_keyspace_id`. They are equal for keyspace-level GC. A keyspace that uses unified GC returns `4294967295`, the NullKeyspace ID, as its effective scope. The local and global barriers come from one `GetGCState` read. The same global list applies to every keyspace.

Use `all` only when you need every effective GC scope because it enumerates all keyspaces. Inspect every effective GC scope together with cluster-wide state:

```bash
pd-ctl gc state all
```

```json
{
  "gc_states": [
    {
      "keyspace_id": 4294967295,
      "is_keyspace_level_gc": false,
      "txn_safe_point": 465000000000000000,
      "gc_safe_point": 464900000000000000,
      "gc_barriers": [
        {
          "barrier_id": "br",
          "barrier_ts": 464950000000000000,
          "ttl_seconds": 3600
        }
      ]
    }
  ],
  "global_gc_barriers": [
    {
      "barrier_id": "native_br",
      "barrier_ts": 464940000000000000,
      "ttl_seconds": 9223372036854775807
    }
  ]
}
```

The combined response sorts effective `gc_states` by `keyspace_id` and reports cluster-wide barriers once in the top-level `global_gc_barriers` array. Unified GC keyspaces share the NullKeyspace scope, so their marker records are not reported as separate states. The real NullKeyspace state appears once with its safe points and local barriers. When no local or global barriers exist, the corresponding arrays are encoded as `[]`. Barrier TTLs use remaining seconds, and `9223372036854775807` means that a barrier never expires. Because PD rounds remaining TTLs down to whole seconds, a zero TTL can also represent a barrier with less than one second remaining.

If a large cluster takes longer to enumerate, increase the timeout using Go duration syntax.

```bash
pd-ctl gc state all --timeout 2m
```

Use `--exclude-global-barriers` to skip the global-barrier read and remove the `global_gc_barriers` field from the JSON output. The flag applies to both subcommands:

```bash
pd-ctl gc state keyspace 42 --exclude-global-barriers
pd-ctl gc state all --exclude-global-barriers --include-expired
```

When combined with `--include-expired`, exclusion wins for global barriers, while expired local barriers remain visible.

### Managing individual GC barriers

List barriers with `pd-ctl gc state keyspace <id>` or `pd-ctl gc state all`, then use `gc barrier` to inspect or change one record by its exact ID and scope. A barrier keeps the transaction safe point from advancing past its timestamp while the barrier is active. Raising that timestamp, shortening the TTL, or deleting the record can release history that a service still needs. **A new barrier cannot restore data that GC has already removed.**

```text
pd-ctl gc barrier show <barrier-id> <scope>
pd-ctl gc barrier set <barrier-id> <scope> --ts <timestamp> --ttl <duration> [--execute] [--expect-cluster-id <id>]
pd-ctl gc barrier delete <barrier-id> <scope> [--execute] [--expect-cluster-id <id>]
```

Choose exactly one scope. The same ID can identify separate barriers in different scopes.

| Scope | Effect |
|---|---|
| `--keyspace-id <id>` | Targets a keyspace with independent GC. Use a decimal ID from 0 through 16777215. If PD resolves it to unified GC, `show` reports the effective scope and writes are rejected. |
| `--unified` | Targets the shared GC state of all keyspaces using unified GC (NullKeyspace). |
| `--global` | Targets a global barrier that affects every GC scope, including independent keyspaces. |

All three commands accept the usual `-u/--pd` and TLS flags. Output uses JSON numbers for IDs, timestamps, and TTLs. Use a parser that preserves 64-bit integers when passing values to another command.

- `show` returns a single record, including a zero-TTL record awaiting cleanup, and fails if the ID is absent. A zero TTL may also mean that less than a second remains.
- `set` creates or replaces the record. Always supply both the timestamp and TTL. Updating an existing record restarts its lease.
- `delete` returns the record PD deleted. If it was absent, the command succeeds with `"deleted_barrier": null`.

`set` and `delete` **preview by default**. Check the PD endpoints, cluster ID, scope, and current record. For `set`, compare the requested values with the current ones. Pass `--execute` to write and optionally `--expect-cluster-id` to reject a different cluster. A preview does not lock the record. Another client may renew or replace it before execution. If a write times out or the connection drops, check the record before retrying. Repeating a write can extend a lease or delete a replacement.

#### Timestamps and TTLs

Use a decimal TSO or an RFC3339 timestamp with a time zone and at most millisecond precision. For example, `2026-09-10T12:00:00+08:00` maps to `468978971443200000` with a logical component of zero. PD decides whether to accept the requested timestamp. Check the stored `barrier_ts` returned by `set --execute`.

An explicit `--ts 0` passes through to PD in every scope. For global barriers, PD versions that support automatic timestamp selection choose the timestamp at execution time. Older PD versions can reject zero or store it literally. During a rolling upgrade, wait until all eligible PD leaders support automatic selection before relying on it. Follow the [PD client upgrade guidance for separate TSO services](../../client/clients/gc/client.go). To renew at the same point, specify the stored TSO explicitly.

Use a positive Go duration that resolves to whole seconds, such as `30s`, `1h30m`, or `24h`. Use `--ttl never` for a barrier that persists until updated or deleted. Its `ttl_seconds` is `9223372036854775807`.

#### Example of releasing history in stages

Suppose a retired TiCDC changefeed left a barrier at 03:30 UTC in a keyspace with independent GC. You want GC to advance up to 04:00 UTC while protecting history from that point onward for another 24 hours. Replace the example IDs and times with values verified for your cluster.

First, inspect the scope and confirm with the service owner that the old record is no longer needed and will not be renewed.

```bash
pd-ctl gc state keyspace 42
pd-ctl gc barrier show ticdc-example --keyspace-id 42
```

Preview a temporary barrier under an unused ID. Verify the cluster ID and check that `current_barrier` is `null` before creating it.

```bash
pd-ctl gc barrier set emergency-hold --keyspace-id 42 --ts 2026-09-10T04:00:00Z --ttl 24h
pd-ctl gc barrier set emergency-hold --keyspace-id 42 --ts 2026-09-10T04:00:00Z --ttl 24h \
    --expect-cluster-id 7523456789012345678 --execute
pd-ctl gc barrier show emergency-hold --keyspace-id 42
```

Verify that the temporary barrier has the expected timestamp and enough time remaining. Only then preview the deletion, confirm the target, and delete the old barrier.

```bash
pd-ctl gc barrier delete ticdc-example --keyspace-id 42
pd-ctl gc barrier delete ticdc-example --keyspace-id 42 --expect-cluster-id 7523456789012345678 --execute
pd-ctl gc state keyspace 42
```

Check both safe points over subsequent GC cycles. Other barriers or active transactions may still limit progress. Renew the temporary barrier before it expires if protection is still needed.

On older PD versions that cannot return global barriers through `GetGCState`, global `show` and previews report an error. Explicit `--global --execute` operations call the write RPC directly and can still succeed if PD supports it.
