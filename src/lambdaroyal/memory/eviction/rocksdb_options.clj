(ns ^{:doc "Database options shared by every opener of a RocksDB database (eviction channel, maintenance)."}
    lambdaroyal.memory.eviction.rocksdb-options
  (:import [org.rocksdb DBOptions]))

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
  (or (some-> (System/getProperty "rocksdb.max-total-wal-size") not-empty Long/parseLong)
      default-max-total-wal-size))

(defn db-options
  "DBOptions for opening a database with all its column families. The caller closes them after closing the database."
  ^DBOptions []
  (doto (DBOptions.)
    (.setCreateIfMissing true)
    (.setCreateMissingColumnFamilies true)
    (.setMaxTotalWalSize (max-total-wal-size))))
