(ns ^{:doc "An Eviction Channel that uses an embedded RocksDB instance to load persistent
data and to backup all transactions to. The database directory is configurable via
:db-path parameter or the rocksdb.path environment variable."}
    lambdaroyal.memory.eviction.rocksdb
  (:require [lambdaroyal.memory.eviction.core :as evict]
            [lambdaroyal.memory.core.context :refer :all]
            [lambdaroyal.memory.core.tx :refer :all]
            [lambdaroyal.memory.helper :refer :all]
            [clojure.tools.logging :as log]
            [clojure.edn :as edn]
            [taoensso.nippy :as nippy])
  (:import [org.rocksdb RocksDB Options DBOptions ColumnFamilyDescriptor
            ColumnFamilyOptions ColumnFamilyHandle RocksIterator]))

(RocksDB/loadLibrary)

(def verbose (atom false))
(def read-only (atom false))

(defn- coll-name-str
  "Converts a collection name (keyword or string) to a string for use as column family name"
  [coll-name]
  (if (keyword? coll-name) (name coll-name) (str coll-name)))

(defn- key->bytes
  "Serializes a unique-key to bytes using pr-str to preserve type (number vs string)"
  [unique-key]
  (.getBytes (pr-str unique-key) "UTF-8"))

(defn- bytes->key
  "Deserializes bytes back to a unique-key, preserving original type"
  [^bytes bs]
  (edn/read-string (String. bs "UTF-8")))

(defn- value->bytes
  "Serializes a Clojure map to bytes via nippy. The unique-key is NOT stored in the
   value; it is recovered from the RocksDB key during start. Nippy preserves Clojure
   types, so keyword values stay keywords (unlike the CouchDB evictor, where they
   come back as strings after a restart)."
  [user-value]
  (nippy/freeze user-value))

(defn- bytes->value
  "Deserializes bytes back to a Clojure map"
  [^bytes bs]
  (nippy/thaw bs))

(defn- strip-internal-keys
  "Remove keys starting with _ from the value, following CouchDB evictor convention"
  [user-value]
  (apply dissoc user-value
         (filter #(and (keyword? %) (.startsWith (name %) "_")) (keys user-value))))

(defn open-rocksdb
  "Opens a RocksDB database at db-path.
   Returns {:db RocksDB-instance :cf-map {cf-name-string -> ColumnFamilyHandle}}"
  [^String db-path]
  (let [_ (.mkdirs (java.io.File. db-path))
        opts (doto (Options.) (.setCreateIfMissing true))
        existing-cfs (try (vec (RocksDB/listColumnFamilies opts db-path))
                          (catch Exception _ []))
        _ (.close opts)
        cf-opts (ColumnFamilyOptions.)
        cf-descriptors (if (empty? existing-cfs)
                         [(ColumnFamilyDescriptor. (RocksDB/DEFAULT_COLUMN_FAMILY) cf-opts)]
                         (mapv #(ColumnFamilyDescriptor. % cf-opts) existing-cfs))
        cf-handles (java.util.ArrayList.)
        db-opts (doto (DBOptions.)
                  (.setCreateIfMissing true)
                  (.setCreateMissingColumnFamilies true))
        db (RocksDB/open db-opts db-path cf-descriptors cf-handles)
        cf-names (if (empty? existing-cfs)
                   ["default"]
                   (mapv #(String. ^bytes % "UTF-8") existing-cfs))
        cf-map (zipmap cf-names (vec cf-handles))]
    {:db db :cf-map cf-map}))

(defn- ensure-cf!
  "Gets or creates a column family handle for the given collection name.
   Thread-safe via double-checked locking."
  [channel coll-name]
  (let [cf-name (coll-name-str coll-name)]
    (or (get @(.column-families channel) cf-name)
        (locking (.column-families channel)
          (or (get @(.column-families channel) cf-name)
              (let [cf-opts (ColumnFamilyOptions.)
                    cf-handle (.createColumnFamily
                               ^RocksDB @(.db channel)
                               (ColumnFamilyDescriptor. (.getBytes cf-name "UTF-8") cf-opts))]
                (swap! (.column-families channel) assoc cf-name cf-handle)
                cf-handle))))))

(defn- iterate-cf
  "Iterates all key-value pairs in a column family,
   calling (f key-bytes value-bytes) for each entry"
  [^RocksDB db ^ColumnFamilyHandle cf-handle f]
  (let [iter (.newIterator db cf-handle)]
    (try
      (.seekToFirst iter)
      (while (.isValid iter)
        (f (.key iter) (.value iter))
        (.next iter))
      (finally
        (.close iter)))))

;; Eviction is asynchronous, memory is the source of truth. A write the database refuses can not be retried in a
;; meaningful order here - it is recorded instead (write-error): {:since :last :count :colls #{..} :message ..}, cleared by
;; clear-write-error! once the application re-synchronized the affected collections from memory (see resync below).
(defrecord RocksEvictionChannel [db-path db column-families ^clojure.lang.Atom started ^clojure.lang.Atom stopped
                                 ^clojure.lang.Atom write-error on-write-error]
  evict/EvictionChannel
  (start [this ctx colls]
    (future
      (let [colls (if (> (count colls) 1)
                    (dependency-model-ordered colls)
                    (map :name colls))]
        (when-not @(.db this)
          (locking (.db this)
            (when-not @(.db this)
              (let [{:keys [db cf-map]} (open-rocksdb (.db-path this))]
                (reset! (.db this) db)
                (swap! (.column-families this) merge cf-map)))))
        (println (format "collection order %s" (apply str (interpose " -> " colls))))
        (log-info-timed
         "read-in collections"
         (doall
          (map
           (fn [coll-name]
             (let [_ (print (format "read in collection %s ... " coll-name))
                   cf-handle (ensure-cf! this coll-name)
                   tx (create-tx ctx :force true)
                   doc-count (atom 0)]
               (iterate-cf @(.db this) cf-handle
                           (fn [k-bytes v-bytes]
                             (let [unique-key (bytes->key k-bytes)
                                   doc (bytes->value v-bytes)]
                               (dosync
                                (insert-raw tx coll-name unique-key doc))
                               (swap! doc-count inc))))
               (println (format "contains %d documents" @doc-count))))
           colls)))
        (reset! (.started this) true))))

  (started? [this] @(.started this))

  (stop [this]
    (reset! (.stopped this) true)
    (reset! (.started this) false)
    (locking (.db this)
      (when-let [db @(.db this)]
        (try
          (doseq [[_ ^ColumnFamilyHandle cf-handle] @(.column-families this)]
            (try (.close cf-handle) (catch Exception _)))
          (.close db)
          (finally
            (reset! (.db this) nil)
            (reset! (.column-families this) {}))))))

  (stopped? [this] @(.stopped this))

  (insert [this coll-name unique-key user-value]
    (when (and @(.started this) (not @read-only))
      (try
        (let [cf-handle (ensure-cf! this coll-name)
              cleaned (strip-internal-keys (dissoc user-value :vlicCalculated))]
          (.put ^RocksDB @(.db this) cf-handle
                (key->bytes unique-key) (value->bytes cleaned)))
        (catch Exception e
          (evict/record-write-error! this :insert coll-name unique-key e)))))

  (update [this coll-name unique-key old-user-value new-user-value]
    (when (and @(.started this) (not @read-only))
      (try
        (let [cf-handle (ensure-cf! this coll-name)
              cleaned (strip-internal-keys (dissoc new-user-value :vlicCalculated))]
          (.put ^RocksDB @(.db this) cf-handle
                (key->bytes unique-key) (value->bytes cleaned)))
        (catch Exception e
          (evict/record-write-error! this :update coll-name unique-key e)))))

  (delete [this coll-name unique-key old-user-value]
    (when (and @(.started this) (not @read-only))
      (try
        (let [cf-handle (ensure-cf! this coll-name)]
          (.delete ^RocksDB @(.db this) cf-handle (key->bytes unique-key)))
        (catch Exception e
          (evict/record-write-error! this :delete coll-name unique-key e)))))

  (delete-coll [this coll-name]
    (when (and @(.started this) (not @read-only))
      (try
        (let [cf-name (coll-name-str coll-name)]
          (when-let [^ColumnFamilyHandle cf-handle (get @(.column-families this) cf-name)]
            (.dropColumnFamily ^RocksDB @(.db this) cf-handle)
            (.close cf-handle)
            (swap! (.column-families this) dissoc cf-name)))
        (catch Exception e
          (evict/record-write-error! this :delete-coll coll-name "*" e)))))

  evict/EvictionChannelHeartbeat
  ;; not alive while a write failed and the collections were not re-synchronized yet
  (alive? [this] (boolean (and @(.db this) (not @(.stopped this)) (nil? @(.write-error this))))))

(defn create
  "Creates a RocksDB eviction channel. The DB is opened lazily on first start.
   Usage: (create :db-path \"/data/rocksdb\")
   Options:
     :db-path  - path to the RocksDB database directory (default: env rocksdb.path or /data/rocksdb)
     :started  - atom for started state (for testing)
     :on-write-error - fn [write-error] called on every write the database refuses (see write-error)"
  [& args]
  (let [args (if args (apply hash-map args) {})
        {:keys [db-path] :or {db-path (or (System/getenv "rocksdb.path") "/data/rocksdb")}} args]
    (log/info (format "Creating RocksDB eviction channel at %s" db-path))
    (RocksEvictionChannel. db-path (atom nil) (atom {}) (or (:started args) (atom false)) (atom false)
                           (atom nil) (:on-write-error args))))

(defn stop-evictors!
  "Stops the given eviction proxies, waits until each one has drained its queue,
   and only then closes the distinct underlying eviction channels.

   Several collections usually share one RocksEvictionChannel, but every collection
   has its own proxy and queue. The channel must not be closed before ALL of those
   queues are drained, otherwise pending writes are silently lost."
  [proxies]
  (let [proxies (distinct (remove nil? proxies))]
    (doseq [p proxies] (evict/stop p))
    (doseq [p proxies] @(:consumer p))
    (doseq [channel (distinct (map :eviction-channel proxies))]
      (evict/stop channel))))

(defn stop-context!
  "Stops all eviction proxies of the context [ctx] and closes their channels.
   Use this instead of stopping single proxies when collections share a channel."
  [ctx]
  (stop-evictors! (keep :evictor (vals @ctx))))

(defn stop-evictor!
  "Stops a single evictor proxy, drains it, and closes its RocksDB channel.
   WARNING: closes the shared database. If other collections use the same channel,
   their pending writes are lost: use stop-context! or stop-evictors! instead."
  [evictor-proxy]
  (stop-evictors! [evictor-proxy]))

;; ---- Bulk access for migrations and probes (independent of the started state) ----

(defn ensure-open!
  "opens the channel's database if it is not open yet (as start does). Returns the channel."
  [channel]
  (when-not @(.db channel)
    (locking (.db channel)
      (when-not @(.db channel)
        (let [{:keys [db cf-map]} (open-rocksdb (.db-path channel))]
          (reset! (.db channel) db)
          (swap! (.column-families channel) merge cf-map)))))
  channel)

(defn reset-collection!
  "removes all persisted records of collection [coll-name] (drops and recreates its column family)"
  [channel coll-name]
  (ensure-open! channel)
  (locking (.column-families channel)
    (let [cf-name (coll-name-str coll-name)]
      (when-let [^ColumnFamilyHandle cf-handle (get @(.column-families channel) cf-name)]
        (.dropColumnFamily ^RocksDB @(.db channel) cf-handle)
        (.close cf-handle)
        (swap! (.column-families channel) dissoc cf-name))))
  (ensure-cf! channel coll-name)
  nil)

(defn bulk-put!
  "persists the [key value] pairs [docs] to collection [coll-name] in atomic batches of [batch-size] (default 1000), with
  the same serialization as insert. Throws on failure. Returns the number of records written."
  [channel coll-name docs & [{:keys [batch-size] :or {batch-size 1000}}]]
  (ensure-open! channel)
  (let [cf-handle (ensure-cf! channel coll-name)
        ^RocksDB db @(.db channel)]
    (reduce
     (fn [n chunk]
       (with-open [batch (org.rocksdb.WriteBatch.)
                   opts (org.rocksdb.WriteOptions.)]
         (doseq [[k v] chunk]
           (.put batch ^ColumnFamilyHandle cf-handle ^bytes (key->bytes k)
                 ^bytes (value->bytes (strip-internal-keys (dissoc v :vlicCalculated)))))
         (.write db opts batch))
       (+ n (count chunk)))
     0
     (partition-all batch-size docs))))

(defn read-record
  "the persisted value of record [unique-key] of [coll-name] as read from disk, nil if absent - e.g. for heartbeat probes"
  [channel coll-name unique-key]
  (when-let [^RocksDB db @(.db channel)]
    (when-let [cf-handle (get @(.column-families channel) (coll-name-str coll-name))]
      (when-let [v (.get db ^ColumnFamilyHandle cf-handle ^bytes (key->bytes unique-key))]
        (bytes->value v)))))

;; ---- Write health (for heartbeats / circuit breakers) ----

(defn write-error "see lambdaroyal.memory.eviction.core/write-error" [channel] (evict/write-error channel))

(defn clear-write-error! "see lambdaroyal.memory.eviction.core/clear-write-error!" [channel] (evict/clear-write-error! channel))

(defn write-health
  "cheap RocksDB properties of the open database: {:background-errors n :write-stopped bool :delayed-write-rate n}
  - background-errors > 0: RocksDB stopped writing (read-only) after e.g. an IO error or a full disk, until reopened
  - write-stopped: writes are stopped (write stall), delayed-write-rate > 0: writes are throttled
  nil if the database is not open."
  [channel]
  (when-let [^RocksDB db @(.db channel)]
    {:background-errors (.getLongProperty db "rocksdb.background-errors")
     :write-stopped (= 1 (.getLongProperty db "rocksdb.is-write-stopped"))
     :delayed-write-rate (.getLongProperty db "rocksdb.actual-delayed-write-rate")}))

(def probe-collection "column family of the write probe - not a collection of the context, never read in" "__probe")

(defn probe-write!
  "writes and deletes a probe record synchronously (fsync) - out of band, next to the asynchronous eviction. Throws if the
  database refuses the write; may BLOCK while writes are stalled, so call it with a timeout. Returns the millis it took."
  [channel]
  (let [t0 (System/currentTimeMillis)
        ^RocksDB db (or @(.db channel) (throw (IllegalStateException. "RocksDB not open")))
        cf (ensure-cf! channel probe-collection)
        k (.getBytes "probe" "UTF-8")]
    (with-open [opts (doto (org.rocksdb.WriteOptions.) (.setSync true))]
      (.put db ^ColumnFamilyHandle cf opts k (.getBytes (str t0) "UTF-8"))
      (.delete db ^ColumnFamilyHandle cf opts k))
    (- (System/currentTimeMillis) t0)))

(defn reopen!
  "closes and reopens the database - the only way to leave the read-only state after a background error (RocksJava has
  no resume). Only while nothing writes (eviction refused by the application). The write-error is kept."
  [channel]
  (locking (.db channel)
    (when-let [db @(.db channel)]
      (doseq [[_ ^ColumnFamilyHandle cf] @(.column-families channel)] (try (.close cf) (catch Exception _)))
      (try (.close ^RocksDB db) (catch Exception _))
      (reset! (.db channel) nil)
      (reset! (.column-families channel) {}))
    (let [{:keys [db cf-map]} (open-rocksdb (.db-path channel))]
      (reset! (.db channel) db)
      (swap! (.column-families channel) merge cf-map)))
  channel)

(defn sync-collection!
  "makes collection [coll-name] in RocksDB equal to [records] (seq of [key value], e.g. memory): deletes the keys that are
  not in [records], then writes all of them (batched). Non-destructive - the column family is never empty in between, so a
  crash leaves old and new data, never none. Returns {:written n :deleted n}."
  [channel coll-name records & [{:keys [batch-size] :or {batch-size 1000}}]]
  (ensure-open! channel)
  (let [^RocksDB db @(.db channel)
        ^ColumnFamilyHandle cf (ensure-cf! channel coll-name)
        wanted (into #{} (map first) records)
        stale (with-open [it (.newIterator db cf)]
                (.seekToFirst it)
                (loop [acc []]
                  (if (.isValid it)
                    (let [k (bytes->key (.key it))]
                      (.next it)
                      (recur (if (contains? wanted k) acc (conj acc k))))
                    acc)))]
    (doseq [chunk (partition-all batch-size stale)]
      (with-open [batch (org.rocksdb.WriteBatch.) opts (org.rocksdb.WriteOptions.)]
        (doseq [k chunk] (.delete batch cf ^bytes (key->bytes k)))
        (.write db opts batch)))
    (bulk-put! channel coll-name records {:batch-size batch-size})
    {:written (count records) :deleted (count stale)}))
