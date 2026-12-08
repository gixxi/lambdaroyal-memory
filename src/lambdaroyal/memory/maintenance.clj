(ns ^{:doc "Maintenance of the persisted data of an eviction channel - WITHOUT starting a context.

  For the case that the context (resp. the system on top of it) cannot start, e.g. because the read-in stops with a
  constraint violation (referrer integrity, unique index) caused by a broken record. The functions here work on the
  persistence layer directly: no STM, no constraints, no eviction hooks.

  Minimal requirements: the CouchDB server is up resp. the RocksDB files are present (and not locked by another process).

  (1) MaintenanceStore - protocol implemented per persistence layer:
      lambdaroyal.memory.maintenance.couchdb/couchdb-store, lambdaroyal.memory.maintenance.rocksdb/rocksdb-store
  (2) backend neutral operations on top: create!, put!, set-attr!, unset-attr!, delete!, find-where, find-orphans, fix-orphans!, ...
      Every mutation is appended to a journal (edn, one map per line) with the value before and after - the way back.
  (3) the CLI lambdaroyal.memory.maintenance.cli

  Keys are typed: 17 and \"17\" are different keys (see parse-key)."}
 lambdaroyal.memory.maintenance
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as string]))

;; --------------------------------------------------------------------
;; STORE CONTRACT
;; --------------------------------------------------------------------

(defprotocol MaintenanceStore
  (store-name [s] "human readable description of the store, never containing credentials")
  (collections [s] "names (strings) of the collections present in the store")
  (record-count [s coll] "number of records in collection [coll], 0 if the collection does not exist")
  (record-keys [s coll opts] "typed keys of collection [coll]. opts {:limit n}")
  (fetch [s coll key] "the persisted value of record [key] of [coll] (internal keys like _id/_rev stripped), nil if absent")
  (scan-records [s coll opts] "seq of [key value] of collection [coll]. opts {:limit n :where (fn [value] bool)}")
  (write! [s coll key value] "creates or overwrites record [key] of [coll] with [value] - raw, no constraint, no hook. Creates the collection if absent.")
  (remove! [s coll key] "deletes record [key] of [coll], no-op if absent")
  (close! [s] "releases the resources of the store"))

;; --------------------------------------------------------------------
;; KEYS AND VALUES
;; --------------------------------------------------------------------

(defn parse-key
  "parses a key given as text (CLI): integer literals become numbers, everything else stays a string.
  With [string-key?] the key is always a string. 17 and \"17\" are different keys in a collection."
  ([s] (parse-key s false))
  ([s string-key?]
   (cond
     string-key? (str s)
     (re-matches #"-?\d+" (str s)) (Long/parseLong (str s))
     :else (str s))))

(defn parse-value
  "parses an edn value (CLI), e.g. 42, \"text\", :kw, nil, {:a 1}"
  [s]
  (edn/read-string s))

(defn attr-key
  "attribute names are keywords in the stores - accepts :name, name"
  [s]
  (if (keyword? s) s (keyword (string/replace (str s) #"^:" ""))))

;; --------------------------------------------------------------------
;; JOURNAL
;; --------------------------------------------------------------------

(def ^:dynamic *journal*
  "path of the journal file mutations get appended to, nil to switch journaling off"
  "maintenance-journal.edn")

(defn- journal! [store entry]
  (when *journal*
    (let [entry (assoc entry :ts (str (java.time.OffsetDateTime/now)) :store (store-name store))]
      (locking #'*journal*
        (with-open [w (io/writer (io/file *journal*) :append true)]
          (binding [*print-length* nil *print-level* nil]
            (.write w (str (pr-str entry) "\n"))))))))

(defn read-journal
  "all entries of the journal file [path], oldest first"
  [path]
  (with-open [r (io/reader path)]
    (doall (map edn/read-string (remove string/blank? (line-seq r))))))

;; --------------------------------------------------------------------
;; MUTATIONS - all return {:op :coll :key :before :after :applied}
;; :dry-run true computes the change without applying (and without journaling) it
;; --------------------------------------------------------------------

(defn- mutate! [store op coll key before after {:keys [dry-run]}]
  (let [result {:op op :coll (name coll) :key key :before before :after after :applied (not dry-run)}]
    (when-not dry-run
      (if (nil? after)
        (remove! store coll key)
        (write! store coll key after))
      (journal! store (dissoc result :applied)))
    result))

(defn- check-key-type!
  "a collection is a sorted map in memory: all its keys must be comparable to each other. A key of another type (\"42\"
  among numbers) would make the read-in fail on start - refused here."
  [store coll key]
  (when-let [sample (first (record-keys store coll {:limit 1}))]
    (when-not (try (compare key sample) true (catch ClassCastException _ false))
      (throw (ex-info (format "key %s (%s) does not fit the keys of collection %s, e.g. %s (%s) - the system could not start anymore. Mind the key type (--string-key)"
                              (pr-str key) (.getSimpleName (class key)) (name coll) (pr-str sample) (.getSimpleName (class sample)))
                      {:coll coll :key key :sample sample})))))

(defn put!
  "creates or overwrites record [key] of [coll] with the map [value]"
  [store coll key value & [opts]]
  {:pre [(map? value)]}
  (let [before (fetch store coll key)]
    (when-not before (check-key-type! store coll key))
    (mutate! store :put coll key before value opts)))

(defn create!
  "creates record [key] of [coll] with the map [value]. Refuses (ex-info) if the record exists."
  [store coll key value & [opts]]
  {:pre [(map? value)]}
  (if-let [existing (fetch store coll key)]
    (throw (ex-info (format "record %s of collection %s exists already - use put! to overwrite" (pr-str key) (name coll))
                    {:coll coll :key key :existing existing}))
    (do (check-key-type! store coll key)
        (mutate! store :create coll key nil value opts))))

(defn- existing! [store coll key]
  (or (fetch store coll key)
      (throw (ex-info (format "record %s of collection %s not found" (pr-str key) (name coll)) {:coll coll :key key :not-found true}))))

(defn set-attr!
  "sets attribute [attr] of record [key] of [coll] to [value]"
  [store coll key attr value & [opts]]
  (let [before (existing! store coll key)]
    (mutate! store :set coll key before (assoc before (attr-key attr) value) opts)))

(defn unset-attr!
  "removes attribute [attr] from record [key] of [coll]"
  [store coll key attr & [opts]]
  (let [before (existing! store coll key)]
    (mutate! store :unset coll key before (dissoc before (attr-key attr)) opts)))

(defn delete!
  "deletes record [key] of [coll]"
  [store coll key & [opts]]
  (let [before (existing! store coll key)]
    (mutate! store :delete coll key before nil opts)))

;; --------------------------------------------------------------------
;; DIAGNOSTICS
;; --------------------------------------------------------------------

(defn find-where
  "[key value] of the records of [coll] whose attribute [attr] equals [value]. Also matches if the persisted value is the
  string form of [value] (CouchDB persists keywords as strings)."
  [store coll attr value & [{:keys [limit]}]]
  (let [attr (attr-key attr)
        match? (fn [v] (let [x (get v attr)] (or (= x value) (and (some? value) (= x (if (keyword? value) (name value) (str value)))))))]
    (scan-records store coll {:where match? :limit limit})))

(defn find-orphans
  "[key value] of the records of [source-coll] whose attribute [attr] references a key that does not exist in [target-coll]
  - what makes a referrer integrity constraint fail on start. Records without the attribute are no orphans."
  [store source-coll attr target-coll]
  (let [attr (attr-key attr)
        targets (set (record-keys store target-coll {}))]
    (scan-records store source-coll {:where (fn [v] (let [fk (get v attr)] (and (some? fk) (not (contains? targets fk)))))})))

(defn fix-orphans!
  "fixes all orphans of [source-coll] (see find-orphans): (:unset) removes the attribute, (:delete) deletes the record,
  otherwise the attribute is set to [fix] resp. (fix value) if [fix] is a fn. Returns the mutation results."
  [store source-coll attr target-coll fix & [opts]]
  (doall
   (for [[k v] (find-orphans store source-coll attr target-coll)]
     (cond
       (= fix :unset) (mutate! store :unset source-coll k v (dissoc v (attr-key attr)) opts)
       (= fix :delete) (mutate! store :delete source-coll k v nil opts)
       :else (mutate! store :set source-coll k v (assoc v (attr-key attr) (if (fn? fix) (fix v) fix)) opts)))))

(defn summary
  "collection -> record count"
  [store]
  (into (sorted-map) (map (fn [c] [c (record-count store c)]) (collections store))))

(defmacro with-store
  "evaluates body with [sym] bound to [store-expr], closes the store afterwards"
  [[sym store-expr] & body]
  `(let [~sym ~store-expr]
     (try ~@body (finally (close! ~sym)))))
