# Repairing persisted data when the context cannot start

When a context starts, its eviction channel reads every collection into memory. Each record passes the collection's
constraints: referrer integrity (foreign keys), unique indexes, unique keys. One broken record is enough to stop the
read-in, and the system built on top never comes up. Typical messages:

- `referrer integrity constraint violated. no document with key 99 within collection :customer`
- `unique index constraint violated on index ...`
- `PERSISTENT BACKEND CORRUPTION. Failure checking data for key ...` (e.g. a collection with mixed key types)

Then the data can't be fixed through the system. The maintenance tools work on the persistence layer
directly: **no context, no STM, no constraints, no eviction hooks, no rules.**

| | needs |
|---|---|
| CouchDB | the CouchDB server is reachable (URL with credentials) |
| RocksDB | the database directory is present and **not open in another process** |

Plus a JVM and a jar containing lambdaroyal-memory (≥ 1.6.0): the library jar with its dependencies, or the uberjar of the
application. The application itself is not started.

## CLI

```bash
java -cp app-standalone.jar clojure.main -m lambdaroyal.memory.maintenance.cli --help

# CouchDB: collection <coll> is the database <prefix>_<coll>
CLI="java -cp app-standalone.jar clojure.main -m lambdaroyal.memory.maintenance.cli --couchdb http://admin:<pw>@127.0.0.1:5984 --prefix vlic"
# RocksDB
CLI="java -cp app-standalone.jar clojure.main -m lambdaroyal.memory.maintenance.cli --rocksdb /data/rocksdb"
```

On JDK 22+, add `--enable-native-access=ALL-UNNAMED` after `java` to silence the native-access warnings of RocksDB.

Instead of `--couchdb`/`--rocksdb`, the env variables `COUCHDB_URL` or `ROCKSDB_PATH` work too, which keeps the password
out of the shell history and the process list.

| command | |
|---|---|
| `colls` | collections with their number of records |
| `keys COLL [--limit N]` | keys of a collection |
| `get COLL KEY` | a record |
| `find COLL ATTR VALUE [--limit N]` | records whose attribute equals the edn `VALUE` |
| `create COLL KEY EDN-MAP` | create a record, refused if `KEY` exists |
| `put COLL KEY EDN-MAP` | create or overwrite a record |
| `set COLL KEY ATTR EDN-VALUE` | set one attribute |
| `unset COLL KEY ATTR` | remove one attribute |
| `delete COLL KEY` | delete a record |
| `orphans COLL ATTR TARGET-COLL` | records of `COLL` whose `ATTR` references a key missing in `TARGET-COLL`. These are exactly what a referrer integrity constraint fails on. Add `--fix EDN`, `--unset` or `--delete` to repair them all |
| `journal [N]` | the last N changes of this store |
| `undo [N]` | revert the last N changes of this store (default 1) |

- Values are edn: `'{:name "x" :client 17}'`, `42`, `'"text"'`, `nil`. Use `@file.edn` to read a value from a file.
- Every change shows the value before and after, then asks `[y/N]`. `--yes` skips the question, and `--dry-run` only
  shows the change.
- Every applied change is appended to the journal `maintenance-journal.edn` (`--journal FILE`): one edn map per line with
  `:ts :store :op :coll :key :before :after`. Keep it with the incident. `undo` uses it.
- Exit codes: `0` ok, `1` not found / refused / failed, `2` usage error. The CouchDB password is never printed.

### Keys are typed

`17` and `"17"` are different keys. A key that is a number on the command line is read as a number; use `--string-key`
for a string. Within one collection all keys must have the same type. The in-memory collection is a sorted map, and
a string key among numbers makes the read-in fail. `create`/`put` refuse such a key. In CouchDB both share the
document id `"17"`; the typed key is stored in `unique-key`, and a key of the wrong type is refused rather than mixed up.

### Recipes

The log of the failed start names the collection, the key and the constraint.

```bash
# a record references a record that does not exist
$CLI orphans order customer customer                 # which orders, which missing customers
$CLI create customer 99 '{:name "restored"}'         # bring the referenced record back ...
$CLI orphans order customer customer --unset         # ... or remove the dangling reference ...
$CLI set order 11 customer 1                         # ... or point it to an existing record ...
$CLI orphans order customer customer --delete        # ... or delete the referencing records

# a corrupt record
$CLI get order 11 > order-11.edn                     # inspect / keep a copy
$CLI delete order 11                                 # or: edit order-11.edn, then  $CLI put order 11 @order-11.edn

# two records violate a unique index
$CLI find article ean '"4001234567890"'
$CLI unset article 4711 ean

# a change was wrong
$CLI journal 5
$CLI undo
```

Then start the system again. If it fails on the next record, repeat.

## REPL

The same operations are functions of `lambdaroyal.memory.maintenance`:

```clojure
(require '[lambdaroyal.memory.maintenance :as m]
         '[lambdaroyal.memory.maintenance.couchdb :as mc]
         '[lambdaroyal.memory.maintenance.rocksdb :as mr])

(def s (mc/couchdb-store "http://admin:<pw>@127.0.0.1:5984" "vlic"))   ; or (mr/rocksdb-store "/data/rocksdb")
(m/summary s)
(m/find-orphans s :order :customer :customer)
(m/create! s :customer 99 {:name "restored"})
(m/fix-orphans! s :order :customer :customer :unset)               ; or :delete, a value, or (fn [record] new-value)
(m/set-attr! s :order 11 :customer 1 {:dry-run true})               ; every mutation takes {:dry-run true}
(m/close! s)
```

Mutations are journaled to `m/*journal*` (rebind it, or bind it to `nil` to switch journaling off).

## Safety rules

- **CouchDB: write only while the system is stopped.** A running `CouchEvictionChannel` keeps the document revisions in
  memory, so the next eviction of the record overwrites your change, or runs into a conflict and overwrites it on retry.
  A system whose start failed holds no data, so changing CouchDB under it is fine; restart it afterwards.
- **RocksDB allows only one process per database.** The process that opened it holds an OS lock on `<dir>/LOCK`. While a
  system has the database open, even one whose start failed or hangs, the CLI stops with *"RocksDB at ... is locked by
  another process"*. Two ways out:
  1. Stop that JVM. In a container where the JVM is the main process, `docker stop <container>` is enough: the lock dies
     with the process, and the `LOCK` file left behind is harmless. A hard kill does not lose committed writes either:
     the write-ahead log is replayed on the next open. Then run the CLI as a second, short-lived container on **the same
     volume**:
     ```bash
     docker stop app
     docker run --rm -it -v <rocksdb-volume>:/data <app-image> \
       java -cp /app/app-standalone.jar clojure.main -m lambdaroyal.memory.maintenance.cli --rocksdb /data/rocksdb colls
     docker start app
     ```
     Use `docker stop`, not `docker rm`: if the database is not on a volume, removing the container deletes it.
     `docker exec` into the stuck container does not help, because the JVM there still holds the lock.
  2. Work in the REPL of that JVM, on the database its channel already holds open:
     `(mr/rocksdb-store-of <RocksEvictionChannel>)`. Closing that store leaves the channel's database open. Restart the
     system afterwards.
- The CLI refuses a RocksDB path without RocksDB's `CURRENT` file instead of creating an empty database there.
- Nothing here checks constraints, by design. `orphans` covers foreign keys; for anything else, compare with the
  constraint named in the log before you restart.
