(ns ^{:doc "REPL-accessible functions for direct RocksDB storage manipulation.
Bypasses the STM context and all constraint checks.
Use to fix data inconsistencies that prevent context startup.

Typical workflow:
  (def db (open-db \"/data/rocksdb\"))
  (find-orphans db :order :customer-id :customer)
  (delete-orphans! db :order :customer-id :customer)
  (close-db db)"}
    lambdaroyal.memory.eviction.rocksdb-maintenance
  (:require [clojure.tools.logging :as log]
            [clojure.edn :as edn]
            [taoensso.nippy :as nippy])
  (:import [org.rocksdb RocksDB Options DBOptions ColumnFamilyDescriptor
            ColumnFamilyOptions ColumnFamilyHandle RocksIterator]))

(RocksDB/loadLibrary)

;; ---- Serialization (mirrors rocksdb.clj) ----

(defn- key->bytes [unique-key]
  (.getBytes (pr-str unique-key) "UTF-8"))

(defn- bytes->key [^bytes bs]
  (edn/read-string (String. bs "UTF-8")))

(defn- value->bytes [user-value]
  (nippy/freeze user-value))

(defn- bytes->value [^bytes bs]
  (nippy/thaw bs))

;; ---- Connection ----

(defn open-db
  "Opens a RocksDB database at the given path for maintenance operations.
   Returns a handle map {:db RocksDB :cf-handles {name -> handle} :cf-opts ColumnFamilyOptions}.
   Close with (close-db handle)."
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
        cf-handles-list (java.util.ArrayList.)
        db-opts (doto (DBOptions.)
                  (.setCreateIfMissing true)
                  (.setCreateMissingColumnFamilies true))
        db (RocksDB/open db-opts db-path cf-descriptors cf-handles-list)
        cf-names (if (empty? existing-cfs)
                   ["default"]
                   (mapv #(String. ^bytes % "UTF-8") existing-cfs))
        cf-handles (zipmap cf-names (vec cf-handles-list))]
    {:db db :cf-handles (atom cf-handles) :cf-opts cf-opts :db-path db-path}))

(defn close-db
  "Closes a maintenance database handle. Must be called when done."
  [{:keys [^RocksDB db cf-handles]}]
  (doseq [[_ ^ColumnFamilyHandle h] @cf-handles]
    (try (.close h) (catch Exception _)))
  (.close db))

;; ---- Column family helpers ----

(defn- coll-name-str [coll-name]
  (if (keyword? coll-name) (name coll-name) (str coll-name)))

(defn- get-cf-handle
  "Gets an existing column family handle, or nil"
  [{:keys [cf-handles]} coll-name]
  (get @cf-handles (coll-name-str coll-name)))

(defn- ensure-cf-handle!
  "Gets or creates a column family handle"
  [{:keys [^RocksDB db cf-handles cf-opts]} coll-name]
  (let [cf-name (coll-name-str coll-name)]
    (or (get @cf-handles cf-name)
        (locking cf-handles
          (or (get @cf-handles cf-name)
              (let [cf-handle (.createColumnFamily db
                                (ColumnFamilyDescriptor. (.getBytes cf-name "UTF-8") cf-opts))]
                (swap! cf-handles assoc cf-name cf-handle)
                cf-handle))))))

;; ---- Inspection ----

(defn list-collections
  "Returns a seq of collection name strings present in the database.
   Excludes the 'default' column family."
  [{:keys [cf-handles]}]
  (remove #{"default" "__probe"} (keys @cf-handles)))

(defn count-records
  "Returns the number of records in a collection"
  [{:keys [^RocksDB db] :as handle} coll-name]
  (if-let [^ColumnFamilyHandle cf (get-cf-handle handle coll-name)]
    (let [iter (.newIterator db cf)
          cnt (atom 0)]
      (try
        (.seekToFirst iter)
        (while (.isValid iter)
          (swap! cnt inc)
          (.next iter))
        @cnt
        (finally (.close iter))))
    0))

(defn list-keys
  "Returns a seq of all keys (deserialized) in a collection"
  [{:keys [^RocksDB db] :as handle} coll-name]
  (if-let [^ColumnFamilyHandle cf (get-cf-handle handle coll-name)]
    (let [iter (.newIterator db cf)
          result (atom [])]
      (try
        (.seekToFirst iter)
        (while (.isValid iter)
          (swap! result conj (bytes->key (.key iter)))
          (.next iter))
        @result
        (finally (.close iter))))
    []))

(defn get-record
  "Returns the deserialized document for a key, or nil if not found"
  [{:keys [^RocksDB db] :as handle} coll-name unique-key]
  (when-let [^ColumnFamilyHandle cf (get-cf-handle handle coll-name)]
    (when-let [v (.get db cf (key->bytes unique-key))]
      (bytes->value v))))

(defn scan
  "Returns a seq of [key value] pairs for all records in a collection"
  [{:keys [^RocksDB db] :as handle} coll-name]
  (if-let [^ColumnFamilyHandle cf (get-cf-handle handle coll-name)]
    (let [iter (.newIterator db cf)
          result (atom [])]
      (try
        (.seekToFirst iter)
        (while (.isValid iter)
          (swap! result conj [(bytes->key (.key iter)) (bytes->value (.value iter))])
          (.next iter))
        @result
        (finally (.close iter))))
    []))

;; ---- Mutation (constraint-free) ----

(defn put-record!
  "Inserts or overwrites a document at the given key in a collection.
   Creates the collection (column family) if it doesn't exist."
  [handle coll-name unique-key user-value]
  (let [^ColumnFamilyHandle cf (ensure-cf-handle! handle coll-name)
        ^RocksDB db (:db handle)]
    (.put db cf (key->bytes unique-key) (value->bytes user-value))))

(defn delete-record!
  "Deletes a single record by key from a collection. Returns nil."
  [{:keys [^RocksDB db] :as handle} coll-name unique-key]
  (when-let [^ColumnFamilyHandle cf (get-cf-handle handle coll-name)]
    (.delete db cf (key->bytes unique-key))))

(defn delete-collection!
  "Drops an entire collection (column family) and all its data."
  [{:keys [^RocksDB db cf-handles]} coll-name]
  (let [cf-name (coll-name-str coll-name)]
    (when-let [^ColumnFamilyHandle cf (get @cf-handles cf-name)]
      (.dropColumnFamily db cf)
      (.close cf)
      (swap! cf-handles dissoc cf-name))))

;; ---- Diagnostics ----

(defn find-orphans
  "Finds records in source-coll whose foreign-key-attr references a key
   that does not exist in target-coll.
   Returns a seq of [key doc] for each orphaned record.

   Example: (find-orphans db :order :customer-id :customer)
   => ([42 {:customer-id 999, ...}] [87 {:customer-id 1001, ...}])"
  [{:keys [^RocksDB db] :as handle} source-coll foreign-key-attr target-coll]
  (let [target-cf (get-cf-handle handle target-coll)]
    (if-not target-cf
      (scan handle source-coll)
      (let [source-records (scan handle source-coll)]
        (filter
         (fn [[_ doc]]
           (when-let [fk-value (get doc foreign-key-attr)]
             (nil? (.get db ^ColumnFamilyHandle target-cf (key->bytes fk-value)))))
         source-records)))))

(defn delete-orphans!
  "Deletes all orphaned records found by find-orphans.
   Returns the number of deleted records."
  [{:keys [^RocksDB db] :as handle} source-coll foreign-key-attr target-coll]
  (let [orphans (find-orphans handle source-coll foreign-key-attr target-coll)
        source-cf (get-cf-handle handle source-coll)
        cnt (atom 0)]
    (doseq [[k _] orphans]
      (.delete db ^ColumnFamilyHandle source-cf (key->bytes k))
      (swap! cnt inc))
    @cnt))

(defn fix-orphans!
  "Fixes orphaned records by updating their foreign key.
   If default-or-fn is nil, sets the FK attribute to nil.
   If default-or-fn is a function, applies (default-or-fn doc) to compute the new FK value.
   Otherwise uses default-or-fn as the literal replacement value.
   Returns the number of fixed records."
  [{:keys [^RocksDB db] :as handle} source-coll foreign-key-attr target-coll default-or-fn]
  (let [orphans (find-orphans handle source-coll foreign-key-attr target-coll)
        source-cf (get-cf-handle handle source-coll)
        cnt (atom 0)]
    (doseq [[k doc] orphans]
      (let [new-fk (cond
                     (nil? default-or-fn) nil
                     (fn? default-or-fn) (default-or-fn doc)
                     :else default-or-fn)
            fixed-doc (assoc doc foreign-key-attr new-fk)]
        (.put db ^ColumnFamilyHandle source-cf
              (key->bytes k) (value->bytes fixed-doc))
        (swap! cnt inc)))
    @cnt))
