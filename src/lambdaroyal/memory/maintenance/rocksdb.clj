(ns ^{:doc "MaintenanceStore on the RocksDB persistence (lambdaroyal.memory.eviction.rocksdb) - built on rocksdb-maintenance.
  RocksDB allows only one process to open a database: run it while the system is down, or use rocksdb-store-of on the
  RocksEvictionChannel of the (failed/hanging) system from its REPL."}
 lambdaroyal.memory.maintenance.rocksdb
  (:require [lambdaroyal.memory.maintenance :as m]
            [lambdaroyal.memory.eviction.rocksdb-maintenance :as rm])
  (:import [org.rocksdb ColumnFamilyOptions RocksDBException]))

(defrecord RocksStore [handle path owned?]
  m/MaintenanceStore
  (store-name [this] (str "RocksDB " path))
  (collections [this] (sort (rm/list-collections handle)))
  (record-count [this coll] (rm/count-records handle coll))
  (record-keys [this coll {:keys [limit]}]
    (let [ks (rm/list-keys handle coll)] (if limit (take limit ks) ks)))
  (fetch [this coll key] (rm/get-record handle coll key))
  (scan-records [this coll {:keys [limit where]}]
    (let [xs (rm/scan handle coll)
          xs (if where (filter (fn [[_ v]] (where v)) xs) xs)]
      (if limit (take limit xs) xs)))
  (write! [this coll key value] (rm/put-record! handle coll key value))
  (remove! [this coll key] (rm/delete-record! handle coll key))
  (close! [this] (when owned? (rm/close-db handle))))

(defn- locked? [^Throwable t]
  (some #(and (instance? RocksDBException %) (re-find #"(?i)lock" (str (.getMessage ^Throwable %))))
        (take-while some? (iterate #(.getCause ^Throwable %) t))))

(defn rocksdb-store
  "opens the RocksDB database at [path] for maintenance. Fails with a clear message if the database is locked by another
  process (typically the system itself)."
  [path]
  (when-not (.isDirectory (java.io.File. (str path)))
    (throw (ex-info (format "RocksDB directory %s does not exist" path) {:path path})))
  (when-not (.isFile (java.io.File. (str path) "CURRENT"))
    (throw (ex-info (format "%s is no RocksDB database (no CURRENT file) - wrong path? Refusing to create an empty one" path) {:path path})))
  (try
    (->RocksStore (rm/open-db (str path)) (str path) true)
    (catch Exception e
      (if (locked? e)
        (throw (ex-info (format (str "RocksDB at %s is locked by another process - most likely the system. Stop it, or work "
                                     "from the REPL of that JVM with (lambdaroyal.memory.maintenance.rocksdb/rocksdb-store-of <RocksEvictionChannel>)")
                                path)
                        {:path path :locked true} e))
        (throw e)))))

(defn rocksdb-store-of
  "a store on the database a running RocksEvictionChannel [channel] holds open - for the REPL of a system whose start failed
  or hangs. Closing the store does not close the channel's database."
  [channel]
  (let [db @(:db channel)]
    (when-not db
      (throw (ex-info "the RocksEvictionChannel has no open database (not started?) - use rocksdb-store with its path" {})))
    (->RocksStore {:db db :cf-handles (:column-families channel) :cf-opts (ColumnFamilyOptions.) :db-path (:db-path channel)}
                  (str (:db-path channel)) false)))
