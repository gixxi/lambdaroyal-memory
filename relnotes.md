# ver 1.6.1 - 2026-12-10

RocksDB: shared database options for the eviction channel and the maintenance store (`eviction.rocksdb-options/db-options`),
with two caps over all column families (one per collection):
- all WAL files together: 1 GiB (`max_total_wal_size`, system property `rocksdb.max-total-wal-size`). One WAL holds the
  writes of every collection; a rarely written one kept old WAL files alive - RocksDB's default cap is ~89 GB at 174
  collections. Past the cap the column families holding the oldest WAL are flushed.
- all memtables together: 512 MiB (`db_write_buffer_size`, system property `rocksdb.db-write-buffer-size`). Memtables are
  native memory outside the heap: up to 2 x 64 MB per collection, ~22 GB at 174 collections, against a container limit of
  Xmx + 2 GB. Past the cap the largest memtable is flushed.

# ver 1.6.0 - 2026-12-08

Maintenance of the persisted data without starting a context, for when the read-in fails (constraint violation on a
broken record): `lambdaroyal.memory.maintenance` (store protocol, create/put/set/unset/delete, orphans, journal, undo),
stores for CouchDB (`maintenance.couchdb`) and RocksDB (`maintenance.rocksdb`, incl. `rocksdb-store-of` a running
channel), and a CLI `lambdaroyal.memory.maintenance.cli`. See doc/maintenance.md.

RocksDB channel: `ensure-open!`, `reset-collection!`, `bulk-put!` (batched, for migrations), `read-record` (for probes).

Write health of the RocksDB channel (eviction stays asynchronous, memory the source of truth): a write the database refuses
is recorded (`write-error`: since, count, collections, last message), `alive?` is false until `clear-write-error!`, and
the optional `:on-write-error` callback of `create` hears of it at once. `write-health` (background errors, write stop,
throttling), `probe-write!` (synchronous probe write), `reopen!` (leaves RocksDB's read-only state after e.g. a full disk).

CouchDB channel, the same: refused writes recorded (`write-error`, `alive?`, `:on-write-error`), `probe-write!` (bounded
HTTP write into `<prefix>___probe`), `sync-collection!` (makes a database equal to memory writing only what differs).
Transport errors (a dead pooled connection after a blip, connection reset/refused) are retried 3 times with backoff before a
write counts as lost; deleting a document that was never persisted is no longer an error. RocksDB: `sync-collection!`
(non-destructive). Write errors are shared in `eviction.core` (`record-write-error!`, `write-error`, `clear-write-error!`).
`EvictionChannelProxy` knows the change its consumer is writing: `eviction.core/pending` = queued + in flight.

Write guard of the tx layer: `lambdaroyal.memory.core.tx/write-guard`, a fn [coll-name] -> nil or a message. `insert`,
`insert-bulk`, `alter-document` and `delete` throw `ex-info {:write-guard true}` before anything changes while it refuses;
`insert-raw` (read-in) is not affected. The guard may return `{:message .. :data {..}}`; `:data` is merged into the ex-data (e.g. an
application's HTTP code). For applications that go read-only while the persistence layer can not write.

# ver 0.9.15 - 2017-10-04

Auto-compaction for CouchDB evictor. Just call _lambdaroyal.memory.eviction.couchdb/schedule-compaction_ with parameters _eviction-channel and _context_, this starts the eviction right away and recurs this everyday midnight

# ver0.9.2 - 2017-04-14

Adding attribute indexes dynamically at runtime. Refer to *context* namespace

# ver0.9 - 2017-02-10

_EvictorChannel protocol changed_

*ATTENTION* Evictor Channels are not backward compatible to ver < 0.9
The respective *delete* function must incooperate a additional parameter that denotes the user value of the association that was just deleted, rather than only the the collection key and the keyval key

_CouchDB EvictorChannel does not stop default on failed retries anymore. Set atom *lambdaroyal.memory.eviction.couchdb/stop-on-fatal* to true iff you desire the old behaviour_
