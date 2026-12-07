# Keyed state and state backends

> How operators store per-key and per-operator state, the pluggable backends that hold it, and how that state is snapshotted, restored, queried and disaggregated.

## Overview

State in clink is keyed: every keyed operator (window, join, aggregate, custom) reads and writes a value per key. The runtime models all state as opaque serialized byte strings behind a single `StateBackend` interface, and operators reach it through typed views (`KeyedState<K,V>`, `BroadcastState<V>`, and the collection types in `typed_state.hpp`) that own `Codec<T>`s and (de)serialize on the way in and out. Several backends implement the interface with different durability and performance characteristics, selected by URI scheme through a process-wide factory. Snapshots are Apache Arrow IPC streams for the in-memory family and native checkpoint dirs for RocksDB. A two-tier `RemoteReadBackend` adds a hot in-memory tier over a durable remote pool so working state can exceed RAM, and a queryable-state layer exposes a slot for external reads over HTTP.

## Where it lives

| Path | What |
| --- | --- |
| `include/clink/state/state_backend.hpp` | The `StateBackend` abstract interface: put/get/erase, scan, snapshot/restore, the async read and async-persist hooks, operator-state prefixing |
| `include/clink/state/keyed_state.hpp` | `KeyedState<K,V>` typed view, key encoding, TTL, `get_async`/`get_many_async` |
| `include/clink/state/broadcast_state.hpp` | `BroadcastState<V>` over the operator-state path |
| `include/clink/state/typed_state.hpp` | `ListState`, `MapState`, `AggregatingState`, `ReducingState` (thin wrappers over a `KeyedState` slot) |
| `include/clink/state/in_memory_state_backend.hpp`, `src/state/in_memory_state_backend.cpp` | Default backend; Arrow IPC snapshot format |
| `include/clink/state/sharded_in_memory_state_backend.hpp` | Key-group-sharded in-memory variant (`memory+sharded://`) |
| `include/clink/state/file_backed_state_backend.hpp` | In-memory working copy with on-disk Arrow IPC snapshots |
| `include/clink/state/changelog_state_backend.hpp`, `src/state/changelog_state_backend.cpp` | Write-ahead log + periodic materialisation |
| `impls/rocksdb/include/clink/state/rocksdb_state_backend.hpp` | RocksDB backend with native SST checkpoints |
| `include/clink/state/remote_read_backend.hpp` | Two-tier hot + remote backend |
| `include/clink/state/remote_pool.hpp` | `RemotePool` durable tier interface + `InMemoryRemotePool` |
| `include/clink/state/snapshot_store.hpp` | `SnapshotStore` seam for where checkpoint dirs are published |
| `include/clink/state/coalescing_backend.hpp` | Read-coalescing decorator (`CoalescingBackend`) |
| `include/clink/state/state_backend_factory.hpp`, `src/state/state_backend_factory.cpp` | URI-scheme -> backend builder registry |
| `include/clink/state/schema_version.hpp` | `StateVersionMap`, `SchemaVersionTrait`, `StateMigrationRegistry` |
| `include/clink/runtime/runtime_context.hpp` | `RuntimeContext::keyed_state`/`broadcast_state`/`list_state`/... factories operators call in `open()` |
| `include/clink/runtime/key_groups.hpp` | Key-group hashing and ranges (the rescale partitioning primitive) |
| `include/clink/queryable_state/` | HTTP registry (`registry.hpp`), worker routes (`server.hpp`), coordinator routing (`coordinator_routes.hpp`), binding helpers (`bind.hpp`) |

## How it works

### The backend interface

`StateBackend` (`state_backend.hpp`) is the one abstraction over keyed-state storage. The core surface is per-`(OperatorId, key)`:

```
put(op, key, value)            get(op, key) -> optional<Value>
erase(op, key)                 scan(op, visitor)
snapshot(id) -> Snapshot       restore(snapshot, kg_filter)
```

Keys and values are byte strings (`std::string_view` in, `std::vector<std::byte>` out); the backend is deliberately schema-agnostic, so the typed layer above it owns all (de)serialization. `OperatorId` namespaces every entry so one backend instance can hold the state of several fused operators.

Two opt-in extensions sit on the base interface, both default-off so a plain backend works unchanged:

- An asynchronous read surface: `supports_async_get()`, `get_async()` (single key, plus a deadline-aware 3-argument overload tagging the read with an `order_key`), and `get_many_async()` (batched). The base `get_async` is `co_return get(op, key)`, so every backend is async-correct in a single resume with no override. Backends whose reads can genuinely block override these and return `true` from `supports_async_get()`. The runner wires completion hand-back via `set_async_resume_scheduler` / `set_deadline_resume_scheduler`. See [./async-state-execution.md](./async-state-execution.md) for the execution mechanics.
- An asynchronous checkpoint split: `supports_async_persist()`, `capture(id)` (cheap, on the operator thread, produces a detached `CaptureHandle`), and `persist(handle)` (slow durable write, off-thread on the snapshot worker). The invariant is that a checkpoint is only ack'd as durable after `persist()` returns, never after `capture()` alone. `snapshot()` must remain equal to `persist(capture(id))` for callers that do not use the split. See [./checkpointing.md](./checkpointing.md).

### Moving state to new operator ids

State is keyed by the id of the operator that wrote it, and the ids a build derives changed: builds up to v0.15.0 hashed the id string with `std::hash`, which libc++ and libstdc++ compute differently, and the stable ids hash it with FNV-1a 64 (`include/clink/core/types.hpp`, `OperatorIdScheme`). After a restore, `LocalExecutor` moves the state written under each old id to the operator's new one (`JobConfig::operator_id_aliases`, `StateBackend::remap_operator_ids`), before the schema migration reads the version stamps and before any operator reads its state. A row already present under the new id wins. Each backend records the scheme of its rows (`operator_id_scheme`) and every canonical snapshot carries it (`clink.format_version` 2 and `clink.operator_id_scheme`, see the [snapshot format](state-snapshot-format.md)), with the identities of the operators the subtask runs (`set_operator_identities`, the `clink.operators` entry).

| Backend | How it moves an operator's state |
| --- | --- |
| In-memory, file-backed, sharded | Rekeys its map, version stamps and fingerprints; the sharded backend moves every shard's share. |
| RocksDB, ForSt | Rewrites nothing: records an alias in the default column family (`__clink.operator_aliases`), so the new id resolves to the column family named after the old one, in the working database, in later checkpoints and in the offline export; the scheme marker is `__clink.operator_id_scheme`. |
| Changelog | Moves the rows through its own put and erase, so the log records the move: a restore replays the log over a materialisation that may still hold the old ids, and an unlogged move would let an erase of a moved key bring the old value back. |
| Remote-read | Moves what the hot tier holds. The pool keeps the state under the old id and no object is rewritten: reads of the new id fall back to the old one, scans and exports fold the old entries in under the new id, an erase deletes the key under both, and a key written again goes to the new id. Every deploy derives the same aliases, so the fallback holds across restores without being recorded. |
| Any other | The default walks the backend: it collects an operator's keys with `scan`, moves each value with `get`, `put` and `erase`, and moves the version stamps. |

Once the state has moved, a backend lists what it restored for the [restore verdict](fault-tolerance-and-rescale.md#the-restore-verdict) (`restored_operator_rows`: each operator id with its keyed and operator-state row counts). The in-memory family counts its map, the file-backed, coalescing and changelog backends ask the backend they wrap, the sharded backend adds up its shards, and RocksDB and ForSt report each column family that holds keys, under the id an alias moved it to, with RocksDB's estimate of its keys, since presence is what the verdict needs. A backend that does not override it reports that it cannot list, and its subtask's state is not checked.

### Operator-state vs keyed state

State with no key (source offsets, broadcast slots) goes through `put_operator_state` / `get_operator_state` / `scan_operator_state`, which store under the same primitives but prepend a reserved leading byte `kOperatorStateKeyPrefix` (`0xFF`, defined in `key_groups.hpp`). Because that byte is `>= kNumKeyGroups` it can never be mistaken for a key group, so the rescale restore filter (below) never narrows operator-state rows: every subtask restores them whole, which is the broadcast/union semantics those rows need. `get_operator_state` also falls back to the raw (unprefixed) key so checkpoints taken before prefixing still load.

### Typed views and key encoding

`KeyedState<K,V>` (`keyed_state.hpp`) is what operators hold. It owns a key codec, a value codec, a slot name, and an optional `TtlConfig`. The stored key layout is:

```
[ kg_byte ][ slot_name ][ '|' ][ user_key_bytes ]
```

The leading byte is the FNV-1a-derived key group computed over the user key bytes only (`key_group_for_key`). A single-byte compare therefore lets any backend filter by key-group range at restore without knowing the user codec or slot names. The user key is the state's own key, in the encoding its codec writes, which is the key a record was routed by only when the operator keys its state that way: a window operator's entry is keyed by the window's start and the key together (`pair_codec`), so its leading byte is not the key group of the key alone. The `'|'` separates the slot namespace from the user key, so several keyed-state slots in one operator never collide; slot names containing `'|'` or `'\n'` are rejected (`validate_slot_name_`) because both are reserved delimiters. The hot put/get path reuses `thread_local` scratch buffers and a codec `encode_into` to avoid per-record heap allocation.

TTL is per-slot. When enabled, each value is stored as `[8B expire-at-ms LE][user value bytes]`; `refresh_on_write` (the default) resets the expiry on every put, `refresh_on_read` also resets it on get. Expired entries are not reported by get/scan and are lazy-purged on first observation; there is no background sweep.

**Hiding an entry is not releasing it, and nothing sweeps on your behalf.** Lazy expiry only makes an entry invisible to readers. The memory is reclaimed when `KeyedState::cleanup_batch(budget)` runs, which either scans a bounded slice of the slot (portable backends) or delegates to the backend's own compaction when `supports_expiry_compaction()` is true (RocksDB, ForSt - an LSM rewrites every live SST during compaction, so dropping expired entries there is free). Note that the compaction route is entered *from inside* `cleanup_batch`, so it is not automatic either.

No part of the runtime calls `cleanup_batch` for you, and the SQL runtime no longer calls it at all. An operator written against the typed API must call it itself, periodically - once per checkpoint, or every N records. A job that sets a TTL and never sweeps grows without bound, because every expired-but-unswept entry is still resident and is still written into every snapshot.

**Two things to know before relying on `cleanup_batch` in your own operator.** The budget bounds erasures, not traversal: `StateBackend::scan`'s visitor cannot stop early, so every key under the operator is visited on every call whatever the budget says (and the in-memory backend copies the whole operator's state before visiting it). And the resume cursor lives on the `KeyedState` object, so a caller that rebuilds it per sweep - which is what `RuntimeContext::keyed_state` returning by value encourages - restarts from the front every time and reclaims at most `budget` entries per call however far behind it is. Hold one `KeyedState` across sweeps, and size the budget against the arrival rate rather than against the state.

The five unbounded SQL constructs take the other route: `StateTtlTracker` (`include/clink/sql/state_ttl.hpp`) keeps an in-memory index of absolute per-key deadlines, persisted alongside the data it belongs to, and evicts on each advancing watermark with targeted erases. That is O(expired) rather than O(state), and it is the only shape that works on a deferring backend, where a scan means fetching every value object from the store. Bounded state through this machinery is qualified end to end by [QUAL-05](../qualification/qual-05-ttl-steady-state.md).

`BroadcastState<V>` stores a single value at the fixed key `<slot>|` through the operator-state path. The collection types in `typed_state.hpp` (`ListState`, `MapState`, `AggregatingState`, `ReducingState`) are thin wrappers over one `KeyedState` slot that serialize the whole collection as a single value per key, so add/put is a read-modify-write that is O(collection size). They inherit key encoding, TTL and snapshot/restore from `KeyedState` unchanged.

Operators never construct these directly: they call `RuntimeContext::keyed_state<K,V>(slot, kc, vc)` (and the `broadcast_state` / `list_state` / `map_state` / `aggregating_state` / `reducing_state` variants) in `open()`. Those throw if no state backend is configured for the job.

### The backends

```mermaid
flowchart TD
  SB["StateBackend (interface)"]
  SB --> IM["InMemory<br/>(memory://)"]
  SB --> SH["Sharded InMemory<br/>(memory+sharded://)"]
  SB --> FB["FileBacked<br/>(file://)"]
  SB --> CL["Changelog<br/>(changelog*://)"]
  SB --> RD["RocksDB<br/>(rocksdb*)"]
  SB --> RR["RemoteRead<br/>(remote-read, disagg-local)"]
```

- **InMemoryStateBackend** (`memory://`, the default): a nested hash map under one mutex, with heterogeneous (string_view) lookup so the hot path never builds a `std::string` just to probe. `snapshot()`/`restore()` are Arrow IPC (see below). Fine for tests, examples and small workloads; state is lost on process death unless a wrapping backend persists it.
- **ShardedInMemoryStateBackend** (`memory+sharded://`): splits state across `kNumShards = 16` independent `InMemoryStateBackend` shards, routed by the leading key byte (the key group), each with its own mutex, removing the single-mutex contention for concurrent keyed access. Snapshots are byte-compatible with the mono backend (it merges the per-shard Arrow blobs), so it is a drop-in. A skewed key set still serializes on one shard.
- **FileBackedStateBackend** (`file://<dir>` or a bare path): delegates put/get/erase/scan to an inner `InMemoryStateBackend` and persists snapshots to `<dir>/checkpoint-<id>.snap`. `restore()` reads that file back; a missing file leaves the backend empty. Writes go through `write_fsync_rename` (a temp file, fsync, atomic rename, dir fsync) so a crash mid-write can never leave a partial checkpoint that restore would load. It supports the async-persist split: `capture()` serialises a detached blob, `persist()` does the durable write off-thread.
- **ChangelogStateBackend** (`changelog://`, `changelog+file://<dir>`, `changelog+rocksdb`): wraps an inner backend and keeps a write-ahead log of every mutation. A snapshot embeds the most-recent materialisation plus the log delta since it; reads pass straight through to the inner backend (the log is write-side only). Materialisation fires automatically when the log byte estimate crosses `materialization_threshold_bytes` (default 64 KiB) or on `materialize_now()`. Two materialisation storage modes: in-blob (materialisation and log both inside the `Snapshot` bytes, the default) and external store (the inner snapshot bytes go to an `ExternalMaterializationStore` and only the handle is embedded, keeping snapshots small as state grows). Version stamps forward to the inner backend and ride the materialisation payload. Offline tooling reads either mode: `canonicalise_state_snapshot` (`snapshot_canonicalise.hpp`) replays a changelog snapshot to the canonical 3-column form, resolving external handles through a supplied store - the `--materialisation-store` flag on the state CLI verbs. Optional in-place log compaction (default on) makes a repeated mutation to the same key replace its log entry instead of appending.
- **RocksDBStateBackend** (`rocksdb`, `changelog+rocksdb`): keyed state in a RocksDB instance. Always built (bundled via `FetchContent`). Checkpoints are RocksDB-native, not Arrow: `snapshot()` hard-links the live immutable SSTs into a per-checkpoint dir, so unchanged SSTs share one physical file across checkpoints (incremental space cost) and each checkpoint dir is a complete, openable instance. `last_snapshot_stats()` exposes the per-checkpoint SST list and the shared-SST count for sizing incremental storage. A restore rebuilds the database at the backend's own working path from the checkpoint's files (hard links, a plain copy where linking fails) and opens it there, so later checkpoints stay at `<path>.cp-<id>`, which is where the next restore looks for them. State-as-data: `export_arrow_snapshot()` renders the live contents as the canonical Arrow IPC snapshot stream (point-in-time via a RocksDB snapshot, ops ascending, keys in byte order), and the free function `rocksdb_checkpoint_to_arrow(dir)` does the same for a checkpoint directory opened read-only - so RocksDB-held state is readable by any Arrow consumer and by every snapshot-format tool, while the native SST checkpoint path stays untouched. When CMake cannot find RocksDB the `.cpp` compiles a stub that throws on construction; the public ABI is identical either way.
- **ForStStateBackend** (`forst`, `changelog+forst`; opt-in, `CLINK_WITH_FORST=ON`): keyed state in a [ForSt](https://github.com/ververica/ForSt) instance - an LSM store of RocksDB lineage aimed at disaggregated deployments. Behaviourally a parity peer of the RocksDB backend (same CF-per-operator layout, buffered writes, hard-link incremental checkpoints, `last_snapshot_stats()`, version stamps, `export_arrow_snapshot()` plus the offline `forst_checkpoint_to_arrow(dir)`), verified by a mirrored test suite. Build integration is deliberately isolated: ForSt's CMake still calls itself `rocksdb`, so it builds via ExternalProject at a pinned tag (`impls/forst/CMakeLists.txt`), and it compiles under its own `forstdb` C++ namespace, so one binary can carry both engines - `clink_node` does. Two fetch-time patches keep coexistence sound: the upstream source list hardcodes a JNI-only remote-filesystem bridge (stripped; a native build has no JVM), and two symbol families living outside the engine namespace (`pmull_runtime_flag`, the `XXH*` hash family) are re-prefixed so the two archives' symbol tables are fully disjoint. Upstream's remote-DFS layer is that JNI bridge, so remote storage comes from clink's own seams (`clink::forst_s3`, mirroring `rocksdb_s3`), in two shapes. Checkpoint publication: `s3+forst://` and `changelog+s3+forst://` publish checkpoint dirs / materialization payloads to object storage through the `SnapshotStore` / materialization-store seams, which also flips `supports_async_persist()` on so the durable upload runs on the snapshot worker, off the barrier path. Live remote data files: `s3sst+forst://` runs the engine over a clink-authored filesystem (`impls/forst-s3/src/forst_remote_filesystem.cpp`, on Arrow's S3 filesystem) that keeps the immutable `*.sst` files on object storage - written once via multipart upload, random-read on block-cache miss, checkpoint "hard links" become server-side copies, and the checkpoint's staging-dir rename migrates the objects with it - while the small mutable metadata files (MANIFEST, CURRENT, WAL, LOCK) stay local, so the working set is bounded by object storage rather than local disk. The backend's `DataFileMirror` seam covers the remote half of restore / purge / stats, and the engine's durability point for a remote data file is upload completion at file close - sound here because an SST is fully written and closed before the MANIFEST references it, and job-level durability is clink's checkpoint, not engine crash recovery. Three operational refinements ride the same mapping: checkpoint metadata publishes to the checkpoint's object prefix at persist (via a `SnapshotStore` that also flips the capture/persist split on), so restore needs only the same URI - a fresh machine with an empty disk re-materialises the metadata from the bucket; an optional local read cache (`?sst_cache=` / `?sst_cache_bytes=`) is populated by write-tee as SSTs upload (flush and compaction outputs - the bulk of steady-state reads - serve locally), evicted LRU to its byte budget and dropped when the engine GCs an SST; and stale checkpoint staging left by a crash (`<subtask>.cp-*.tmp` objects - the engine renames its staging dir into place, so a crash strands the remote half) is swept at backend construction. Finally, a deferred-read mode (`Options::defer_reads`; `?defer_reads=1` on `forst://`, DEFAULT ON for `s3sst+forst://` whose block-cache misses are ranged GETs against object storage) makes the backend report `supports_async_get()` and run `get_async` / `get_many_async` on a sized IO executor with per-thread resume-scheduler hand-back (the RemoteReadBackend contract: deadline-aware overload preferred, inline blocking fallback with no runner wired, a batch is one executor job and one suspension). That flips the SQL window / aggregate / join operators onto their async KeyedState paths, so per-record hot state lives in the engine (memtable + SSTs, remote in the s3sst mode) instead of operator-local maps - forst then genuinely carries hot-path state, not just checkpoints. Cross-key emission order becomes completion order (the per-key gate orders only same-key records), the same semantics as every deferring backend.
- **RemoteReadBackend** (`remote-read://...` on S3, `disagg-local://`): the two-tier disaggregated backend, covered in its own section below. Qualified at 29 GiB of live keyed state under sustained fault injection by [QUAL-04](../qualification/qual-04-large-keyed-state.md), which also documents the store-footprint behaviour and the `clink state-sweep` reclamation it calls for.

### The Arrow IPC snapshot format

The format is a stable public contract, documented in full (key encoding, metadata, derived projections, evolution policy) in [./state-snapshot-format.md](./state-snapshot-format.md); this section summarises it.

InMemory, Sharded, FileBacked and Changelog all share one on-disk snapshot encoding. `InMemoryStateBackend::snapshot()` writes an Arrow IPC stream of one RecordBatch with three columns:

```
op_id        : uint64    (operator id)
key_bytes    : binary    (full encoded key: kg byte + slot|user-key)
value_bytes  : binary    (raw value bytes, opaque to the backend)
```

One row per `(op, key)` entry; an empty backend produces a valid zero-row stream. The schema's `arrow::KeyValueMetadata` carries an optional `clink.state_versions` entry holding the packed `StateVersionMap` so any Arrow consumer (and tooling such as `clink_check_savepoint`) can read the versions. Because it is plain Arrow IPC the files are readable by pyarrow, DuckDB, Polars and the like. `ChangelogStateBackend` uses the same encoding with an extra leading `row_kind : uint8` column distinguishing materialisation (0), put (1) and erase (2); restore replays the materialisation first then applies log rows in order. FileBacked stores the inner InMemory blob in its `.snap` file. Every producer of the format routes through one writer (`SnapshotArrowWriter`, `include/clink/state/snapshot_arrow_writer.hpp`), so the bytes agree by construction. RocksDB checkpoints remain native SST directories (incremental hard-link cost is the point), but its live backend and any checkpoint dir render to this same format on demand via the Arrow export above - so there is no state a standard Arrow reader cannot open. The `StateVersionMap` rides RocksDB checkpoints too: `set_state_versions` writes the packed map under a reserved key in the DEFAULT column family (which the keyed path never touches), so every checkpoint carries it, restore recovers it, and both Arrow exports embed it in the stream's schema metadata - `check-savepoint` and migrate-at-restore see real stamps on RocksDB-backed jobs. The shape-fingerprint map of described types rides the same channels: a `clink.state_fingerprints` metadata entry beside the version map in every Arrow snapshot, and a second reserved key in the DEFAULT column family on RocksDB and ForSt. The file-backed, sharded, changelog, RocksDB, ForSt and remote-read (hot tier) backends all persist it; see [Declared types](./derived-types.md) for the gate it drives.

### Key groups and rescale restore

Rescale partitioning lives in `key_groups.hpp`. Every keyed record is bucketed into one of `kNumKeyGroups = 128` groups by `key_group_for_key` (FNV-1a mod 128), and the owning subtask is `key_group * parallelism / kNumKeyGroups` (contiguous ranges, so a rescale moves only the groups in the non-overlapping slices). `restore()` takes a `KeyGroupRange{first, last}` filter; the default `{0, kNumKeyGroups}` accepts every group, which is what a subtask restoring its own snapshot is given, while a restore that names a parent (a rescale) narrows it so each new subtask loads only its assigned slice. A backend counts what a narrowed restore leaves out (`clink_state_restore_keys_dropped_total`). The narrowing follows the stored key group, so it follows a key only for state keyed by the routing key in the same encoding; see the known issues in [fault tolerance](./fault-tolerance-and-rescale.md). Because the key group is the leading byte of every stored keyed key, a backend filters with a single byte compare; operator-state rows (leading byte `0xFF >= kNumKeyGroups`) are always kept. `combine_snapshots` folds several parent snapshots into one for scale-down (InMemory merges the IPC streams, RocksDB joins the checkpoint dirs). The factory and runtime drive these paths; see [./fault-tolerance-and-rescale.md](./fault-tolerance-and-rescale.md).

### The factory and URI schemes

`StateBackendFactory` (`state_backend_factory.hpp`) is a process-wide registry mapping a URI scheme to a builder closure. It consumes a `StateBackendSpec` (working `uri`, `subtask_idx`, `restore_uri`, `restore_checkpoint_id`, and the rescale knobs `restore_from_subtask_idx` / `restore_from_parent_count`) and returns a `BuiltStateBackend` (the `shared_ptr<StateBackend>` plus an optional `restore_from` Snapshot the caller forwards to `JobConfig::restore_from`). A bare path is treated as `file://`; an empty URI is `memory://`. Core pre-registers `memory`, `memory+sharded`, `file`, `changelog`, `changelog+file` and `disagg-local`; the RocksDB impl adds `rocksdb` and `changelog+rocksdb` via `register_scheme` at startup, the S3 impl adds `remote-read`, the rocksdb_s3 composition adds `s3+rocksdb` / `changelog+s3+rocksdb` / `changelog+s3`, and the opt-in ForSt impls add `forst` / `changelog+forst` (base) plus `s3+forst` / `changelog+s3+forst` / `s3sst+forst` (forst_s3 composition). Every builder composes its subtask's directory under the `uri` it is given with `state_dir_for`, as `<uri>/v<generation>/<subtask_idx>` (design record 007), and the file builder, on rescale, merges the assigned parents' snapshot files before restore. **Operator-state rows are unioned from every other participating subtask on every restore, not only on a rescale**, and a subtask's own row always wins a key collision. Both halves of that rule are load-bearing. The union is needed because operator-state ownership is not always pinned to a subtask index: a Kafka source subscribes to a consumer group, so the broker decides which subtask owns which partition and that assignment is not stable across a restart - a subtask that comes back holding a partition it never checkpointed would otherwise find no offset for it and silently resume from the broker's committed group offset, replaying or skipping records. Own-wins is needed because not all operator state is partition-scoped: the file, directory, polling and vector sources each store their position under one fixed key, so every subtask writes the same key with a different value, and the merge's keep-the-greater-i64 rule would otherwise hand each subtask the furthest position any of them reached. The union then keeps only the rows of the operators the restoring subtask runs (`StateBackendSpec::hosted_operators`, which the Worker fills from the subtask's `Dag`; `InMemoryStateBackend::retain_operator_state_of`). A sink or an operator subtask used to come back holding the sources' offsets as well and carried them in every later snapshot: copies that only ever lost a collision, but that anything reading the snapshots had to know to discard. Its own snapshot's copies from before the rule go the same way, and a caller that leaves the list empty keeps every row. All three are pinned by tests in `tests/test_state_backend_factory.cpp`.

### Where a job's state lives

The `uri` a cluster subtask's backend is built from is its job's own state root, not the configured base. The coordinator composes it (`job_state_root`, `include/clink/cluster/state_location.hpp`) as `<base>/_state/<job id>`, where `<base>` is the job's `state_backend_uri`, or its `checkpoint_dir` when it names none, and sends it in `DeployMsg::state_backend_uri`. The segment goes into the URI's location, before any `?query`, and into its `local=` parameter; a URI naming no location (`memory://`, `changelog://`, `disagg-local://`) is sent as it is. An S3 composition given no `local=` keeps its working directory below the temp directory under the location's own name, `<tmp>/clink-rocksdb-s3/<bucket>/<prefix>` (or `clink-forst-s3`), so that is per job too. A file-backed job checkpointing into `/ckpt` therefore writes:

| Path | What |
| --- | --- |
| `/ckpt/_state/<job id>/v<generation>/<subtask>/checkpoint-<id>.snap` | Subtask snapshots, with their integrity sidecars |
| `/ckpt/_jobs/<job id>/COMPLETED-<id>` | The completion marker, recording the generation, the participants, `state=_state/<job id>`, and for each participant the operator and subtask it was deployed as (`participant.<index>=<subtask>:<operator id>`, a line older readers skip) |
| `/ckpt/_jobs/<job id>/receipts/` | Commit receipts of the job's two-phase-commit sinks |

Jobs sharing a base never share a file. A restore reads the state root its restore point's marker records (`resolve_restore_source`): `DeployMsg::restore_from_dir` carries that root, and the builders read `StateBackendSpec::restore_uri` from it. A checkpoint written before state was namespaced by job (a marker with no `state=` line) is read where state lived then, under the base itself. Two builders cannot read another location in place and copy the checkpoint into their own first: `remote-read://` relocates it into its own prefix, and `s3sst+forst://` copies its metadata and objects into its own mapping (`copy_checkpoint_between`), each within one bucket. The full rules, and the compatibility reasoning, are design record [013](../design/013-state-namespaced-by-job.md).

### RemoteReadBackend: the two-tier disaggregated model

`RemoteReadBackend` (`remote_read_backend.hpp`) holds state in two tiers: a hot `InMemoryStateBackend` (recent writes plus filled-on-read keys) and a cold remote tier. A hot key reads immediately; a cold key is fetched from the remote tier. It has two constructions:

- Loader-only: cold reads run a pluggable `RemoteLoader`; snapshot/restore capture the hot tier only, with no durable remote write-back. Used for read-through caching over an external loader and for tests.
- Pool-backed (production disaggregation): state lives in a durable `RemotePool` (`remote_pool.hpp`). The `disagg-local://` scheme uses a process-local `InMemoryRemotePool`; the `remote-read://` scheme uses the S3-backed pool. Cold reads fetch `(op, key)` from the pool as-of the current committed checkpoint, a snapshot commits only the delta since the last checkpoint (state is off the checkpoint-barrier path), and restore is lazy (cold reads serve the restored checkpoint, nothing is loaded eagerly), which is the fast-recovery and fast-rescale win. That holds for the backend's own snapshot, which is only a marker naming a checkpoint in the pool. A snapshot that carries its own state, such as a savepoint written with `state_processor::Savepoint` or a checkpoint another backend took, names a checkpoint the pool has never held, so `restore()` loads its entries into the hot tier instead, filtered to the subtask's key groups, and keeps them there, dirty, until the first checkpoint after the restore commits them to the pool from an empty base. A marker for a checkpoint the pool does not hold is refused (`RemotePool::holds_checkpoint`), because every key would otherwise read as absent; the in-memory pool knows its checkpoints, and a pool that cannot tell cheaply answers that it holds them.

```mermaid
flowchart TD
  OPS["put / get / erase, snapshot barrier, cold get (async)"] --> HOT
  subgraph HOT["Hot tier (InMemoryStateBackend)"]
    H1["recent writes, fill-on-read keys;<br/>single-writer on the runner thread"]
  end
  HOT -->|"capture(id): detach delta<br/>(dirty_/deleted_ since last ckpt)"| PC["PendingCommit<br/>base, changed list, deleted list"]
  PC -->|"persist(handle): pool-&gt;commit<br/>(off the operator thread, on the snapshot worker)"| RP["RemotePool (durable, checkpoint-scoped)<br/>InMemoryRemotePool (disagg-local) or<br/>S3RemotePool (remote-read)"]
  IOT["IO thread runs the blocking load,<br/>then posts the suspended coroutine back to the runner"] -->|"fill_hot_ (write-through)<br/>on the runner thread"| HOT
```

The async-persist split is the production lever. `capture(id)` runs on the operator thread under the backend mutex and detaches the delta (the `dirty_` and `deleted_` sets since the last checkpoint) into a `PendingCommit` keyed by checkpoint id, pinning the captured keys (ref-counted `persisting_dirty_` / `persisting_deleted_`) so a read during the commit window still sees this checkpoint's effect rather than cold-loading the stale pre-delta value. `persist(handle)` does the slow `pool->commit` off the operator thread on the snapshot worker, then advances `last_ckpt_` (the checkpoint cold reads load from) and releases the pins. Two counters separate the windows: `last_captured_` (the next delta's base, advanced in `capture`) and `last_ckpt_` (the committed checkpoint, advanced in `persist`); they differ exactly during an in-flight async persist.

The single backend instance is shared by every runner of a fused subtask, so the state writer and the checkpoint owner can be different threads; `sync_mu_` guards the working set (`hot_`, `dirty_`, `deleted_`, the LRU bookkeeping) so the owner's snapshot cannot race a writer's `dirty_` inserts and silently drop them. The async cold-read path never holds that lock across the blocking load: the IO thread only runs the loader (touching `pool_` and `last_ckpt_`, never the guarded set), and the write-through (`fill_hot_`) re-takes the lock back on the runner thread, keeping the hot tier single-writer.

Hot-tier eviction makes working state genuinely exceed RAM. With a non-zero `hot_max_bytes` budget, once over budget the LRU clean keys (those already durable in the pool at the last committed checkpoint) are evicted and re-fetched on next read. Dirty and pinned keys are never evicted, because the pool does not yet hold their latest value, so eviction never loses state; if every over-budget key is pinned the tier transiently exceeds budget and the next snapshot reclaims it. The futile skip-scan past pinned keys is capped at `kMaxPinnedSkips = 256` so a write burst stays O(n) on the runner thread rather than O(n^2); productive evictions are uncapped.

`RemotePool::commit` takes `(id, base, changed, deleted)` and builds each checkpoint incrementally: unchanged keys are inherited from `base`. `read`/`read_many` run on the backend's IO threads and must be thread-safe. `prepare_restore(restore_cp, kg)` lets a pool materialise a checkpoint under this subtask's own location on a rescale or cross-location relocate (merge the parent checkpoints, key-group-filter, relocate objects, write the merged manifest) so the first post-restore incremental commit inherits the full assigned state. The `remote-read://` builder hands the pool the source prefixes whenever the checkpoint is not already under the subtask's own prefix: on a rescale, and when the restore URI names another prefix of the same bucket or the checkpoint was written by another generation. A restore URI of another scheme reads the subtask's own prefix.

### Queryable state

Queryable state exposes keyed operator state for external reads over HTTP - a serving surface for live state, not just plumbing. Two tiers:

**Byte-level slots** (custom operators, codecs agreed out of band):

- `queryable_state::Registry` (`registry.hpp`): a process-wide map from slot name to a byte-level `Lookup` closure (`key bytes -> optional value bytes`). `register_slot` / `unregister_slot` / `lookup` / `has_slot` / `slots`, guarded by a shared mutex; the closure is copied out before it runs so it can take its own locks. `Registry::global()` is the instance the Worker's routes serve; operators bind into it.
- `bind_keyed_state` (`bind.hpp`): wires a `KeyedState<K,V>` into a registry slot; the closure decodes the inbound key bytes via the K codec, hits the slot through the operator's encode-key path, and encodes the value back via the V codec. `bind_keyed_state_for_subtask` composes a `(role, subtask_idx, slot)` triple so subtasks of one op on the same worker do not collide.
- `register_routes` (`server.hpp`): adds worker HTTP routes. `GET /api/v1/queryable_state` lists byte and JSON slots; `GET /api/v1/queryable_state/:slot?key=<hex>` looks one up; a subtask-scoped route mirrors it under `/op/:role/subtask/:subtask/slot/:slot`. Key and value bytes are lowercase-hex on the wire.
- `register_coordinator_routes` (`coordinator_routes.hpp`): coordinator-side discovery and key routing. `/job/:job_id/workers` lists the workers hosting the job; `/job/:job_id/op/:role/route?key=<hex>` computes `key_group_for_key` and returns the single subtask responsible (host, port, subtask_idx) plus a `topology_version`; `/job/:job_id/topology_version` is a cheap poll clients use to detect rescales and invalidate cached routes.

**JSON serving slots** (the zero-code surface SQL state uses):

- `Registry` holds a parallel map of `JsonLookup` closures (`key string -> optional JSON document`): `register_json_slot` / `lookup_json` and friends. No codec agreement, no hex.
- The SQL `aggregate_row` operator (unbounded GROUP BY, in-memory path) **binds automatically**: at `open()` it registers a JSON slot at `(deployment role, global subtask, "agg")` when the runner identity is present, and unregisters at `close()`. The served value is the key's current FINALISED output row (group columns + aggregate results) - what a downstream consumer would see - built on demand from the live bucket. The slot text is clink's internal JSON, where a NaN or infinite value is the tagged string `config::parse` reads back as the double. The JSON routes serve it as `null`, with no option (`detail::served_json` in `server.hpp`), so a response body is always valid JSON and the `queryable_state` source reads a null; the Arrow scans carry the float64 value itself. The coordinator's fan-out asks each worker's JSON scan for the internal form (`non_finite=tagged`) so its own Arrow scan keeps the value too. Lookups run on the worker's HTTP thread against operator-thread state, so the fold paths and the closure share a serving mutex the hot path takes once per batch (not per record). Keys are the operator's composite group-key string; for the common single-TEXT-key GROUP BY the closure also accepts the bare string (it retries it JSON-quoted).
- Worker route: `GET /api/v1/queryable_state/op/:role/subtask/:subtask/json/:slot?key=<string>` returns `{"key":"...","value":{...}}`.
- Coordinator one-call serving route: `GET /api/v1/queryable_state/job/:job_id/op/:role/json/:slot?key=<string>` fans the lookup out across the role's subtasks (in subtask order) and relays the first hit - correct at any parallelism without reproducing the shuffle's key hashing coordinator-side; the key-group `/route` fast path remains for latency-sensitive clients. Keys must be URL-safe.
- Scans (state-as-table): the registry's `JsonScan` closures return up to `limit` (key, value) entries plus a `truncated` flag. The worker route `.../json/:slot/scan?limit=N` (default 1000, clamped to 100000 - a scan holds the operator's serving lock for its duration, so reads are bounded snapshots, not cursors); the coordinator's `.../op/:role/json/:slot/scan` merges every subtask's scan in subtask order. The SQL source `connector='queryable_state'` reads the coordinator scan route and emits one Row per key, so one job can SELECT from (or join against) another job's live state - see [the built-in connectors page](../connectors/builtin.md).
- Arrow bulk reads (`arrow_scan.hpp`): the same scans as ONE Arrow IPC stream over plain HTTP - `.../scan.arrow?limit=N` on both the worker (subtask-scoped) and the coordinator (fanned out and merged). The body is directly readable by pyarrow / polars / duckdb (`Content-Type: application/vnd.apache.arrow.stream`; truncation rides the `X-Clink-Truncated` header since the body is binary). Schema: `__key` utf8 plus the value documents' fields, kinds inferred from the first entry (number -> float64 - JSON numbers are doubles - bool -> bool, string -> utf8, anything else -> utf8 of the serialised JSON; a missing or differently-kinded field in a later row becomes null). Deliberately NOT Arrow Flight: serving state adds no gRPC dependency. The routes register via `register_arrow_scan_route` / `register_coordinator_arrow_scan_route`, kept out of `server.hpp`/`coordinator_routes.hpp` so only Arrow-serving binaries pay for the Arrow includes.
- Live whole-job export (`live_export.hpp`): `GET /api/v1/state/export/job/:job_id` on the worker merges every hosted subtask backend's live Arrow export for the job into one canonical state-snapshot stream (`Worker::export_job_state_arrow`, served off the checkpoint-registered `per_job_backends_`); the same path on the coordinator fans out across every worker hosting the job (`workers_hosting_job`) and merges their streams. Per-subtask atomic, NOT a checkpoint-consistent global cut (no barrier alignment) - use a savepoint or a completed checkpoint where cross-subtask consistency matters, exported whole with `clink state-export --checkpoint-dir` ([checkpoint datasets](state-snapshot-format.md#checkpoint-datasets)). The pool-backed `RemoteReadBackend` exports its COMPLETE live view - the last durably-committed pool checkpoint enumerated via `RemotePool::scan_checkpoint` (implemented by the in-memory and S3 pools; one object GET per distinct content hash on S3), overlaid with the hot tier's dirty writes and masked by erased keys, mirroring `get()`'s precedence exactly. Only the loader-only construction refuses (no enumerable durable tier); refusals are counted in the worker response's `X-Clink-Skipped-Subtasks` header rather than silently omitted. `clink state-export --job=<id> [--coordinator=host:port]` and `clink state-query --job/--coordinator` consume the coordinator route.
- Identity plumbing: the DeploymentTask role + global subtask index travel `RunnerContext.runner_role` -> `JobConfig` -> `RuntimeContext::set_runner_identity`, so an operator binds under exactly the address the coordinator routes clients to. In-process/legacy paths carry no role and operators skip binding.
- Production wiring: `clink_node` registers the worker routes (against `Registry::global()`) and the coordinator routes whenever `--http-port` is set.

## Memory accounting

In-memory and file-backed backends accept an optional shared `MemoryBudget`
before state is populated. Working key/value estimates and staged checkpoint
copies charge separate categories in that domain; the canonical snapshot writer
uses a budgeted Arrow pool. SQL aggregate working maps carry separate charges
because a checkpoint can hold both the working and encoded copies. See
[Memory budgets](memory-management.md) for the exact coverage and exclusions.

## Key types and APIs

| Type / function | Responsibility |
| --- | --- |
| `StateBackend` | Abstract keyed-state storage: put/get/erase, scan, snapshot/restore, optional async read + async-persist hooks, operator-state prefixing |
| `KeyedState<K,V>` | Typed per-key view with codecs, slot namespace, key-group key encoding, TTL, sync `get`/`put` and async `get_async`/`get_many_async` |
| `BroadcastState<V>` | Single value per `(operator, slot)` over the operator-state path |
| `ListState` / `MapState` / `AggregatingState` / `ReducingState` | Collection state wrappers over one `KeyedState` slot |
| `RuntimeContext::keyed_state` (and friends) | Operator-facing factories that construct the typed views in `open()` |
| `InMemoryStateBackend` | Default backend; Arrow IPC snapshot/restore; `operator_ids`, `merge_snapshot_bytes`, `extract_operator_state_bytes` for the State Processor and rescale paths |
| `ShardedInMemoryStateBackend` | 16-shard in-memory backend, snapshot-compatible with the mono backend |
| `FileBackedStateBackend` | On-disk Arrow IPC snapshots via `write_fsync_rename`; async-persist split |
| `ChangelogStateBackend` | WAL + materialisation; in-blob or external-store modes; async-persist when a working dir is set |
| `RocksDBStateBackend` | RocksDB keyed state; hard-linked incremental SST checkpoints; `SnapshotStore` seam for object-store publishing; `export_arrow_snapshot()` / `rocksdb_checkpoint_to_arrow()` render contents as the canonical Arrow stream |
| `RemoteReadBackend` | Hot in-memory tier over a durable `RemotePool`; async cold reads; incremental commit; lazy restore; LRU eviction |
| `RemotePool` / `InMemoryRemotePool` | Durable, checkpoint-scoped, incrementally-committed remote tier; `commit`/`read`/`read_many`/`purge`/`prepare_restore` |
| `SnapshotStore` / `LocalSnapshotStore` | Where a backend's checkpoint dirs are published and fetched; `defers_durable_write()` drives the async split |
| `CoalescingBackend` | Decorator coalescing per-record `get_async` reads into one `get_many_async` batch |
| `StateBackendFactory` | URI-scheme -> builder registry; `build`, `register_scheme`, `has_scheme` |
| `SnapshotArrowWriter` | The one canonical writer of the Arrow snapshot format (in-memory family snapshots, operator-state extraction, RocksDB export) |
| `StateVersionMap` / `SchemaVersionTrait` / `StateMigrationRegistry` | Schema-version stamping and migrate-at-restore |
| `queryable_state::Registry` / `register_routes` / `register_coordinator_routes` / `bind_keyed_state` | External read access and coordinator key routing |

## Configuration and knobs

| Knob | Where | Default |
| --- | --- | --- |
| State backend URI scheme | `StateBackendSpec::uri` / `JobConfig::state_backend` | `memory://` (empty URI) |
| Built-in schemes | `state_backend_factory.cpp` | `memory`, `memory+sharded`, `file`, `changelog`, `changelog+file`, `disagg-local`; plus `rocksdb` / `changelog+rocksdb` (RocksDB impl), `remote-read` (S3 impl), and `forst` / `changelog+forst` / `s3sst+forst` (opt-in ForSt impls) |
| `kNumKeyGroups` | `key_groups.hpp` | 128 (compile-time; protocol allows 16-1024) |
| `ShardedInMemoryStateBackend::kNumShards` | `sharded_in_memory_state_backend.hpp` | 16 |
| Changelog materialisation threshold | `set_materialization_threshold_bytes` | 64 KiB |
| Changelog log compaction | `set_log_compaction_enabled` | on |
| `TtlConfig.ttl` / `refresh_on_write` / `refresh_on_read` | per `keyed_state` slot | 0 (disabled) / true / false |
| `RemoteReadBackend` `hot_max_bytes` | ctor / `?hot_max_bytes=` | `default_remote_hot_max_bytes()` = 25% physical RAM (floor 64 MiB, fallback 256 MiB); `?hot_max_bytes=0` forces unbounded |
| `RemoteReadBackend` `io_threads` | ctor / `?io_threads=` | `async::kDefaultIoThreads` |
| `kMaxPinnedSkips` (eviction skip-scan cap) | `remote_read_backend.hpp` | 256 (compile-time) |
| `remote-read://` query params | S3 scheme | `endpoint`, `region`, `anonymous`, `hot_max_bytes`, `io_threads` |
| fsync of file checkpoints | `write_fsync_rename` | on; `CLINK_STATE_FSYNC=0` disables |
| Queryable-state `treat_missing_as_404` | `register_routes` | true |

## Guarantees and caveats

- The factory only registers `rocksdb` / `changelog+rocksdb`, `remote-read`, and the `forst` family when the respective impls are linked and call `register_scheme` at startup; an unregistered scheme throws at `build()` time.
- The in-memory family (`memory`, `memory+sharded`) and the RAM-only `changelog://` and `disagg-local://` schemes are not durable across a process restart. `disagg-local://` keeps state in process RAM, so there is no cross-process failover or rescale (a restore of its checkpoint in another process is refused rather than starting empty, while a savepoint, which carries its own state, restores into it), and reads hit RAM, so it overlaps no remote IO latency: it is a correctness/dev path for the disaggregated execution code, not a throughput win over `memory://`.
- Async persist (capture on the operator thread, persist + ack off-thread) is available for FileBacked, disk-backed Changelog, RocksDB-with-a-deferring-`SnapshotStore`, and pool-backed `RemoteReadBackend`. In-memory and RAM-only changelog stay fully synchronous (`supports_async_persist()` is false). A persist failure is non-lossy: the checkpoint is never ack'd, so the job rolls back to the last completed checkpoint and sources replay.
- A failed `RemotePool::commit` propagates: the runner fails the checkpoint, triggering whole-job rollback and source replay.
- The typed collection state (`ListState`/`MapState`) stores the whole collection as one value per key, so add/put is O(collection size); a true O(1) incremental append would need a backend merge operator and is not implemented.
- TTL has no background sweep: expired entries are skipped on read/scan and lazy-purged on first observation, so a key that is never read again keeps occupying its slot until something sweeps it.
- **A snapshot does not drop expired entries.** An earlier version of this page said it did. It cannot: the expiry stamp is a `KeyedState` layer convention over the value's first eight bytes, and the backends store opaque bytes with no TTL awareness at all, so `snapshot()` persists expired entries and `restore()` brings them back. Reclaiming memory means calling `cleanup_batch` (see the TTL section above); nothing in the runtime does that for a hand-written operator.
- Queryable state is read-only (no write-through, no delete) and byte-level (the client agrees the value codec out of band). The worker-side registered closure captures references to the operator's state, so the operator should unregister in `close()` if the registry outlives the backend. Coordinator-side key routing returns the single subtask owning a key's key group; without it a client must query each worker.
- Rescale of file / RocksDB / changelog backends repartitions by key group without full replay (scale-up and scale-down); sources must store offsets as operator-state to survive rescale (see [./fault-tolerance-and-rescale.md](./fault-tolerance-and-rescale.md)).

## Related

- [./checkpointing.md](./checkpointing.md) - barriers, the snapshot worker, and the capture/persist split that drives async persist
- [./fault-tolerance-and-rescale.md](./fault-tolerance-and-rescale.md) - key-group rescale, restore, and schema evolution
- [./async-state-execution.md](./async-state-execution.md) - the async execution path that `RemoteReadBackend`'s `get_async` and the `CoalescingBackend` ride
- [./task-lifecycle.md](./task-lifecycle.md) - how the executor wires a backend onto each operator's `RuntimeContext`
- [./distributed-runtime.md](./distributed-runtime.md) - the coordinator/worker cluster the queryable-state coordinator routes run on
- [./columnar-execution.md](./columnar-execution.md) - the Arrow stack the IPC snapshot format reuses
- [../connectors/README.md](../connectors/README.md) - sources and sinks, including the S3 and RocksDB impls that register state-backend schemes

### SQL working-state spill

With a memory budget and `CLINK_SQL_SPILL_DIR`, covered synchronous GROUP BY,
window/session, equi/interval join, OVER, last-N and partitioned ranking maps
use entry-level scratch storage. GROUP BY and OVER split running accumulators;
GROUP BY also splits its built-in distinct, retractable, percentile, string and
array collections into individual value cells. Windows split panes and sessions;
join buffers split rows. Null-aware joins also store exact-key probes and cross-key
null entries individually. Null probes and wildcard tuples checkpoint in separate
entry slots; recovery also reads the legacy single-blob null-state representation.
This is separate from backend selection: spilled groups are still copied to
entry slots before a checkpoint and restored from those slots. Legacy
whole-partition slots remain readable for migration.
Memory/file backends can therefore still run out of budget at checkpoint time;
use a disk-backed backend for larger durable state. See
[Memory budgets](memory-management.md#sql-working-map-spill) for the complete scope.
