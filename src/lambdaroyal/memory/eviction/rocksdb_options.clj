(ns ^{:doc "Database options shared by every opener of a RocksDB database (eviction channel, maintenance)."}
    lambdaroyal.memory.eviction.rocksdb-options
  (:import [org.rocksdb DBOptions]))

(defn- size-property [k default]
  (or (some-> (System/getProperty k) not-empty Long/parseLong) default))

(def default-max-total-wal-size
  "Cap of all WAL files together, in bytes: 1 GiB.

  Every collection is a column family, and one WAL holds the writes of all of them. A WAL file is deleted only when every
  column family has flushed its memtable past it - a rarely written collection whose memtable never fills keeps old WAL
  files alive. Past the cap, RocksDB flushes the column families that hold the oldest WAL, so it can be deleted.
  RocksDB's default (0) puts the cap at 4 x the memtables of all column families: ~89 GB with 174 collections, 64 MB
  write buffers and 2 of them each - the disk fills long before the data does. 1 GiB keeps the replay at the next open
  short and the flushes it forces rare."
  (* 1024 1024 1024))

(defn max-total-wal-size
  "the WAL cap in bytes: system property rocksdb.max-total-wal-size, else default-max-total-wal-size"
  []
  (size-property "rocksdb.max-total-wal-size" default-max-total-wal-size))

(def default-db-write-buffer-size
  "Cap of the memtables of all column families together, in bytes: 512 MiB.

  Memtables live in native memory, outside the JVM heap (-Xmx does not limit them). Each column family (one per collection)
  may hold up to 2 memtables of 64 MB: ~22 GB with 174 collections, against a container limit of Xmx + 2 GB. Past the cap,
  RocksDB flushes the largest memtable. 512 MiB stays well inside that headroom; most collections are small, so flushes it
  forces are rare."
  (* 512 1024 1024))

(defn db-write-buffer-size
  "the memtable cap in bytes: system property rocksdb.db-write-buffer-size, else default-db-write-buffer-size"
  []
  (size-property "rocksdb.db-write-buffer-size" default-db-write-buffer-size))

(defn db-options
  "DBOptions for opening a database with all its column families. The caller closes them after closing the database."
  ^DBOptions []
  (doto (DBOptions.)
    (.setCreateIfMissing true)
    (.setCreateMissingColumnFamilies true)
    (.setMaxTotalWalSize (max-total-wal-size))
    (.setDbWriteBufferSize (db-write-buffer-size))))
