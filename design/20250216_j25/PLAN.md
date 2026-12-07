# Replace CouchDB with RocksDB Evictor + Simplify Dockerfile

## Overview

Replace CouchDB with an embedded RocksDB evictor in lambdaroyal-memory, add a REPL maintenance namespace for direct storage manipulation, then simplify the vlic_app Dockerfile.

## Tasks

- [ ] Implement RocksDB evictor in lambdaroyal-memory repo (`src/lambdaroyal/memory/eviction/rocksdb.clj`)
- [ ] Write midje tests for RocksDB evictor (`test/rocksdb/test_rocksdb.clj`) -- protocol compliance, round-trip, FK constraints, GTID tracking
- [ ] Implement REPL maintenance namespace (`src/lambdaroyal/memory/eviction/rocksdb_maintenance.clj`) for direct storage-level CRUD bypassing STM constraints
- [ ] Write midje tests for maintenance namespace (`test/rocksdb/test_rocksdb_maintenance.clj`) -- orphan detection, fix-then-start integration test
- [ ] Rewrite `vlic_app/Dockerfile`: remove npm/bower/node, remove CouchDB entirely, keep only LaTeX + lftp on top of vlic_base
- [ ] Remove CouchDB-specific files: `local.ini`, `vm.args`, `docker-entrypoint.sh` (no longer needed)
- [ ] Test docker build of the simplified image

## Rationale

CouchDB is used purely as a persistence layer for lambdaroyal-memory's STM. All CouchDB-specific features (replication, HTTP API, conflict resolution, revisions) are unused overhead. RocksDB is an embedded key-value store that maps directly to the `EvictionChannel` protocol with far less complexity.

## Part 1: RocksDB Evictor in lambdaroyal-memory

New file: `src/lambdaroyal/memory/eviction/rocksdb.clj`

The evictor implements the same `EvictionChannel` protocol defined in `src/lambdaroyal/memory/eviction/core.clj`:

```clojure
(defprotocol EvictionChannel
  (start [this ctx colls] ...)   ;; read all KVs back into STM
  (started? [this])
  (stop [this])                  ;; close RocksDB handle
  (stopped? [this])
  (insert [this coll-name unique-key user-value])
  (update [this coll-name unique-key old new])
  (delete [this coll-name unique-key old])
  (delete-coll [this coll-name])) ;; drop column family
```

### Key design decisions

- **One RocksDB instance** at a configurable `db-path` (e.g. `/data/rocksdb`)
- **One Column Family per collection** -- maps 1:1 to the current "one CouchDB database per collection" model. Column families share the same WAL but have independent SST files and can be dropped independently.
- **Key format**: `(str unique-key)` as UTF-8 bytes (same as current CouchDB `_id`)
- **Value format**: Use [nippy](https://github.com/taoensso/nippy) for fast binary serialization of Clojure maps (much faster than JSON). Alternatively EDN via `pr-str`/`read-string` for human-readable data at slight performance cost.
- **No revision tracking needed** -- RocksDB is single-writer, put simply overwrites
- **No compaction scheduling needed** -- RocksDB manages LSM compaction internally
- **No heartbeat needed** -- embedded, always alive

### Dependencies to add to `project.clj`

```clojure
[org.rocksdb/rocksdbjni "9.x.x"]  ;; official Java JNI bindings
[com.taoensso/nippy "3.x.x"]       ;; fast Clojure serialization (optional)
```

### Implementation sketch

```clojure
(defrecord RocksEvictionChannel [db-path db-handle column-families started]
  evict/EvictionChannel
  (start [this ctx colls]
    ;; Open RocksDB at db-path
    ;; Create/open column families for each collection
    ;; Iterate each CF, deserialize values, insert-raw into STM
    ;; Return future
    )
  (insert [this coll-name unique-key user-value]
    ;; (.put cf-handle (bytes key) (nippy/freeze user-value))
    )
  (update [this coll-name unique-key _ new-user-value]
    ;; same as insert -- RocksDB put is an upsert
    )
  (delete [this coll-name unique-key _]
    ;; (.delete cf-handle (bytes key))
    )
  (delete-coll [this coll-name]
    ;; (.dropColumnFamily db-handle cf-handle)
    ))
```

### Comparison to CouchDB evictor (`src/lambdaroyal/memory/eviction/couchdb.clj`)

- **Eliminated**: revision tracking atom, conflict retry loops (lines 67-105), HTTP connection checks, compaction scheduling (lines 196-221), clutch/clj-http dependencies
- **Simplified**: `insert` and `update` become a single `.put()` call, `delete` becomes `.delete()`, `start` iterates with a RocksDB iterator instead of HTTP bulk fetch

## Part 2: Simplified vlic_app Dockerfile

With CouchDB removed, `vlic_app/Dockerfile` (in the lambdaroyal-docker repo) shrinks dramatically:

```dockerfile
FROM vlic/vlic_base:v5
LABEL maintainer="Christian Meichsner <christian.meichsner@live.com>"

# LaTeX and utilities
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      texlive \
      texlive-latex-base \
      texlive-latex-extra \
      lftp && \
    rm -rf /var/lib/apt/lists/*

VOLUME ["/data"]
ENV LEIN_ROOT=1
```

- **Removed**: npm, bower, node (not needed -- Clojure webserver)
- **Removed**: entire CouchDB build-from-source block (~100 lines: gosu, tini, erlang, GPG keys, make, etc.)
- **Removed**: CouchDB config files (`local.ini`, `vm.args`), `docker-entrypoint.sh`
- **Kept**: LaTeX packages, lftp, `/data` volume (now for RocksDB files instead of CouchDB)
- **Base**: `vlic_base/Dockerfile` (Debian Trixie + JDK 25 + Leiningen) -- no changes needed

The `/data` volume now holds a RocksDB directory instead of `.couch` files.

## Migration Path

Since you already have JSON dump/slurp tooling:

1. Dump all ~200 databases from existing CouchDB instances as JSON
2. Deploy the new image with the RocksDB evictor
3. Slurp the JSON dumps into the new system -- the RocksDB evictor persists them automatically
4. Decommission CouchDB

## Part 3: REPL Maintenance Namespace

New file: `src/lambdaroyal/memory/eviction/rocksdb_maintenance.clj`

### Problem

When the evictor's `start` method reads data back into the STM context, it calls `insert-raw` which goes through the normal `insert'` path in `src/lambdaroyal/memory/core/tx.clj` (line 454). This triggers `process-constraints :insert precommit`, including `ReferrerIntegrityConstraint` checks (line 365). If a document references a foreign key that doesn't exist in the target collection, startup fails with a `ConstraintException` and the context never comes up -- making it impossible to fix the data through the normal STM API.

### Solution

A dedicated namespace that operates **directly on the RocksDB storage**, completely bypassing the STM context, constraints, and eviction proxy. This gives you a "backdoor" to fix data inconsistencies from the REPL before attempting to start the context.

### API

```clojure
(ns lambdaroyal.memory.eviction.rocksdb-maintenance
  "REPL-accessible functions for direct RocksDB storage manipulation.
   Bypasses the STM context and all constraint checks.
   Use to fix data inconsistencies that prevent context startup.")

;; Connection
(open-db db-path)              ;; -> db handle
(close-db db)                  ;; close handle

;; Inspection
(list-collections db)          ;; -> seq of collection names (column families)
(count-records db coll)        ;; -> number of records
(list-keys db coll)            ;; -> lazy seq of all keys in collection
(get-record db coll key)       ;; -> deserialized document map, or nil
(scan db coll)                 ;; -> lazy seq of [key value] pairs
(scan db coll prefix)          ;; -> lazy seq filtered by key prefix

;; Mutation (constraint-free)
(put-record! db coll key val)  ;; insert/overwrite a document
(delete-record! db coll key)   ;; delete a single document
(delete-collection! db coll)   ;; drop entire column family

;; Diagnostics
(find-orphans db source-coll foreign-key-attr target-coll)
  ;; -> seq of [key doc] where doc[foreign-key-attr] references
  ;;    a key that does not exist in target-coll.
  ;; This is the main tool for diagnosing FK violations that
  ;; block context startup.

(delete-orphans! db source-coll foreign-key-attr target-coll)
  ;; delete all orphaned records found by find-orphans

(fix-orphans! db source-coll foreign-key-attr target-coll default-or-fn)
  ;; fix orphaned records by either:
  ;;   - setting the FK to nil (if default-or-fn is nil)
  ;;   - applying (default-or-fn doc) to compute a new FK value
```

### Typical REPL workflow for fixing a broken database

```clojure
;; 1. Open the storage directly
(require '[lambdaroyal.memory.eviction.rocksdb-maintenance :as maint])
(def db (maint/open-db "/data/rocksdb"))

;; 2. Diagnose: which orders reference a non-existent customer?
(maint/find-orphans db :order :customer-id :customer)
;; => ([42 {:customer-id 999, :amount 100, ...}]
;;     [87 {:customer-id 1001, :amount 250, ...}])

;; 3a. Fix by deleting the orphans
(maint/delete-orphans! db :order :customer-id :customer)

;; 3b. Or fix by nullifying the FK
(maint/fix-orphans! db :order :customer-id :customer nil)

;; 3c. Or fix a single record manually
(let [doc (maint/get-record db :order 42)]
  (maint/put-record! db :order 42 (assoc doc :customer-id 123)))

;; 4. Close and retry context startup
(maint/close-db db)
```

### Implementation notes

- The namespace reuses the same RocksDB JNI classes (`org.rocksdb.RocksDB`, `ColumnFamilyHandle`, `RocksIterator`) and the same nippy serialization as the evictor, but has **no dependency on the STM context, tx.clj, or the EvictionChannel protocol**.
- `find-orphans` iterates the source collection, extracts the FK attribute from each document, and checks for existence in the target collection via RocksDB `.get()` -- no STM involved.
- All mutation functions are suffixed with `!` to signal side effects, following Clojure conventions.
- Estimated size: ~100-150 lines.

## Part 4: Midje Tests for the RocksDB Evictor

New file: `test/rocksdb/test_rocksdb.clj`

A major advantage over the CouchDB tests is that RocksDB is embedded -- no external service needed. The CouchDB tests in `test/couchdb/test_couchdb.clj` are wrapped in `(comment ...)` because they require a running CouchDB instance. The RocksDB tests can run as part of `lein midje` with zero external dependencies.

### Test structure

Follow the same pattern as `test/lambdaroyal/memory/eviction/test_core.clj` and `test_couchdb.clj`:

```
test/
├── rocksdb/
│   ├── test_rocksdb.clj               ;; evictor integration tests
│   └── test_rocksdb_maintenance.clj   ;; maintenance namespace tests
```

### Helper: temp directory fixture

Each test group creates a fresh RocksDB in a temp directory and cleans up afterwards. This ensures test isolation:

```clojure
(defn with-temp-db [f]
  (let [dir (java.nio.file.Files/createTempDirectory
             "rocksdb-test" (into-array java.nio.file.attribute.FileAttribute []))]
    (try
      (f (.toString dir))
      (finally
        ;; recursive delete of temp dir
        ))))
```

### Test categories for `test_rocksdb.clj`

**1. Protocol compliance** -- verifies the evictor satisfies the `EvictionChannel` protocol (mirrors `test_core.clj` line 9-21 pattern):

```clojure
(facts "RocksDB evictor implements EvictionChannel protocol"
  (with-temp-db
    (fn [db-path]
      (let [evictor (rocksdb/create :db-path db-path)]
        (fact "satisfies EvictionChannel"
          (satisfies? evict/EvictionChannel evictor) => true)
        (fact "satisfies EvictionChannelHeartbeat"
          (satisfies? evict/EvictionChannelHeartbeat evictor) => true)
        (fact "is alive"
          (.alive? evictor) => true)))))
```

**2. State model** -- evictor must be started before creating transactions (mirrors `test_couchdb.clj` line 37-48):

```clojure
(facts "cannot create tx before evictor is started"
  (with-temp-db
    (fn [db-path]
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:indexes [] :evictor evictor :evictor-delay 10}}
            ctx (create-context meta-model)]
        (fact (create-tx ctx) => (throws IllegalStateException))))))
```

**3. Insert -> stop -> restart -> read-back** -- the core round-trip test. Inserts documents, stops the evictor, creates a fresh context, starts a new evictor from the same db-path, and verifies all documents are recovered (mirrors `test_couchdb.clj` lines 57-126):

```clojure
(facts "round-trip: insert, stop, restart, read-back"
  (with-temp-db
    (fn [db-path]
      ;; Phase 1: insert 100 documents
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
            ctx (create-context meta-model)
            _ @(.start (-> @ctx :order :evictor) ctx [(:order @ctx)])
            tx (create-tx ctx)]
        (try
          (gtid-dosync
           (doseq [r (range 100)]
             (insert tx :order r {:type :gaga :run r})))
          ;; delete 50
          (gtid-dosync
           (doseq [d (drop 50 (select tx :order >= 0))]
             (delete tx :order (first d))))
          (finally
            (.stop (-> @ctx :order :evictor))
            (-> @ctx :order :evictor :consumer deref))))
      ;; Phase 2: restart from same db-path, verify 50 documents remain
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
            ctx (create-context meta-model)
            _ @(.start (-> @ctx :order :evictor) ctx [(:order @ctx)])
            tx (create-tx ctx)]
        (try
          (fact "must recover 50 documents after restart"
            (count (select tx :order >= 0)) => 50)
          (finally
            (.stop (-> @ctx :order :evictor))
            (-> @ctx :order :evictor :consumer deref)))))))
```

**4. Insert + delete in same transaction** -- verifies that an insert followed by a delete within one STM transaction results in nothing persisted (mirrors `test_couchdb.clj` lines 158-185):

```clojure
(facts "insert and delete in same tx => nothing persisted"
  (with-temp-db
    (fn [db-path]
      ;; insert and delete in one tx
      (let [evictor (rocksdb/create :db-path db-path) ...]
        (gtid-dosync
         (insert tx :order 0 {:type :gaga})
         (delete tx :order 0))
        (.stop ...))
      ;; restart: should be empty
      (let [evictor (rocksdb/create :db-path db-path) ...]
        (fact (select-first tx :order 0) => falsey)))))
```

**5. Insert + update + delete + re-insert** -- verifies the final state is the re-inserted document (mirrors `test_couchdb.clj` lines 217-249).

**6. Update round-trip** -- insert, update, stop, restart, verify the updated value is recovered.

**7. Dynamic collections with foreign key constraints** -- add a `:part-order` collection referencing `:order`, insert valid FK references, stop, restart, verify both collections recover correctly (mirrors `test_couchdb.clj` lines 81-126).

**8. GTID tracking** -- verify `vlicGtid` is preserved through the eviction round-trip (mirrors `test_couchdb.clj` lines 254-294).

**9. delete-coll** -- verify that `delete-coll` drops the column family and data is gone on restart.

**10. Multiple collections sharing one evictor** -- verify that one `RocksEvictionChannel` instance can handle multiple collections (column families) simultaneously.

### Test categories for `test_rocksdb_maintenance.clj`

**1. Direct CRUD** -- open a db, `put-record!`, `get-record`, `delete-record!`, verify.

**2. scan and list-keys** -- insert several records, verify `scan` returns all of them, `list-keys` returns sorted keys.

**3. find-orphans** -- set up two collections (`:order` and `:part-order`), insert records in `:part-order` that reference non-existent keys in `:order`, verify `find-orphans` finds them.

**4. delete-orphans!** -- same setup, call `delete-orphans!`, verify orphans are gone, non-orphans remain.

**5. fix-orphans!** -- same setup, call `fix-orphans!` with a nil default, verify FK is set to nil.

**6. Integration: fix then start context** -- the end-to-end scenario:

- Insert data directly via maintenance functions (including a broken FK reference)
- Verify context startup fails with `ConstraintException`
- Use `find-orphans` to detect the problem
- Use `delete-orphans!` to fix it
- Verify context startup now succeeds

### Dependencies to add to `project.clj`

```clojure
:dependencies [... [org.rocksdb/rocksdbjni "9.x.x"] ...]
```

No additional test dependencies beyond the existing midje setup are needed. RocksDB is embedded, so no test containers or external services.

## Scope Boundary

This plan covers the Dockerfile changes in the lambdaroyal-docker repository. The RocksDB evictor, maintenance namespace, and tests live in the lambdaroyal-memory repository and would be a separate effort:

- Evictor: ~150-200 lines
- Maintenance namespace: ~100-150 lines
- Tests: ~200-300 lines
