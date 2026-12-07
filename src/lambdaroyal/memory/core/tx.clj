(ns lambdaroyal.memory.core.tx
  (:require [lambdaroyal.memory.core]
            [lambdaroyal.memory.eviction.core :as evict])
  (:import [lambdaroyal.memory.core ConstraintException])
  (:refer-clojure :exclude [update find])
  (:gen-class))

(def ^:const debug (atom true))

(def tree-verbose (atom false))

;;use this contains information on the old user-value during card alterings
(declare ^{:dynamic true} *alter-context*)

;;thread-local global transaction id
(declare  ^{:dynamic true} *gtid*)

(declare ^{:dynamic true :doc "thread-local hierarchial datastructure that maps collections to map', where map' associates an attribute k to a function 
(λ [user-scope-tuple] -> [v' c]) that can map the value of attribute k to the value v' if necessary. If the calculation was necessary the c denotes true. If and only if there was any calculation necessary then the user-scope-tuple will contain an association vlicCalculated: xs where x:xs is an attribute a value was calculated before."} *calculated-field-lambdas*)

;;thread-local bulk-mode flag for optimized batch loading
(declare ^{:dynamic true :doc "When bound to true, enables bulk loading optimizations that defer index building"} *bulk-mode*)

;;thread-local storage for bulk loading - collects index entries to be applied at flush time
(declare ^{:dynamic true :doc "Volatile map of {index-name -> vector of [unique-key coll-tuple]} for deferred index updates"} *bulk-index-entries*)

(defmacro with-calculated-field-lambdas [lambdas & body]
  `(if (bound? #'*calculated-field-lambdas*)
     (do
       ~@body)
     (binding [*calculated-field-lambdas* ~lambdas]
       ~@body)))


(def gtid (atom (- (System/currentTimeMillis) (.getTime (.parse (java.text.SimpleDateFormat. "ddMMyyyy") "25052019")))))

;;this macro sets the gtid for the outermost call
(defmacro gtid-dosync [& body]
  `(if-not (bound? #'*gtid*)
     (binding [*gtid* (swap! gtid inc)]
       (dosync ~@body))
     (dosync ~@body)))

(defn get-gtid []
  (if (bound? #'*gtid*)
    *gtid*
    (swap! gtid inc)))

(defn decorate-with-gtid [val]
  (if (bound? #'*gtid*)
    (assoc val :vlicGtid *gtid*)
    (assoc val :vlicGtid (swap! gtid inc))))

(defn decorate-coll-with-gtid [coll gtid]
  (if (some? gtid)
    (let [old (:gtid coll)]
      (if (or (nil? @old) (< @old gtid))
        (reset! (:gtid coll) gtid)))))

(defn create-tx
  "creates a transaction upon user-scope function like select, insert, alter-document, delete can be executed. Iff an eviction channel is assigned to a collection then this channel needs to be started otherwise a. 
   Options:
   :force - bypass evictor startup check
   :bulk-mode - enable bulk loading optimizations (defers index building until flush-bulk is called)"
  [ctx & opts]
  (let [opts (apply hash-map opts)
        {:keys [force bulk-mode]} opts]
    (do
      (if-not force
        (doseq [coll (vals @ctx)]
          (if-let [eviction-proxy (:evictor coll)]
            (if-not
             (.started? eviction-proxy)
              (throw (IllegalStateException. (format "eviction channel for collection %s is not yet started." (:coll-name coll))))))))
      {:context ctx :bulk-mode (boolean bulk-mode)})))

(def ^:const constraint-appl-domain
  "donotes database actions suitable for certain types of domains"
  #{:insert :update :delete})

(defn create-constraint-exception [coll key msg]
  (lambdaroyal.memory.core.ConstraintException. (format "Lambdaroyal-Memory Constraint Exception while handling key [%s] for collection [%s]: %s" key (:name coll) msg)))

(defn create-no-applicable-index-exception [coll key]
  (lambdaroyal.memory.core.ConstraintException. (format "Lambdaroyal-Memory No applicable index defined for key %s on collection [%s]" key (:name coll))))

(defn- evictor-watch
  "returns an stm ref watch that calls the evictor when inserting the stm ref, when updating the respetive value and when deleting the stm ref"
  [coll]
  (fn [watch ref old new]
    (if-let [evictor (-> coll :evictor)]
      (let [started (.started? evictor)
            coll-name (-> ref meta :coll-name)
            deleted (-> ref meta :deleted)
            unique-key (-> ref meta :unique-key)]
        (if started
          (do
            (if @evict/verbose'
              (println :started started :coll-name coll-name :key unique-key
                       :fn (cond (and (nil? old) (-> ref meta :deleted)) :insert-and-delete
                                 (-> ref meta :deleted) :delete
                                 (nil? old) :insert
                                 :else :update)
                       :old old :new new))
            (cond
              ;;insert and delete -> nada
              (and (nil? old) (-> ref meta :deleted)) nil
              (-> ref meta :deleted)
              (evict/delete evictor coll-name unique-key old)
              (nil? old) (evict/insert evictor coll-name unique-key new)
              :else (evict/update evictor coll-name unique-key old new))))))))

(defn- value-wrapper
  "takes a value [user-value] to be stored into the database and returns a respective STM ref with meta-data attached used for reverse index key handling. this map denotes key/value pairs, where key is the name of a index refering the inserted user-value as well as value denotes the key within this very index"
  [coll unique-key user-value]
  (let [x (ref (if (:evictor coll) nil user-value) :meta {:coll-name (:name coll) :unique-key unique-key :idx-keys (ref {})})]
    (do
      (if-let [eviction-proxy (:evictor coll)]
        (do
          (add-watch x :evictor (evictor-watch coll))
          (ref-set x user-value)))
      x)))

(defn- get-idx-keys
  "takes a value-wrapper into account, that is the wrapper around the user value that is inserted into the database and returns the STM ref to the reverse lookup map from the index name to the key that refers this value-wrapper within this very index"
  [value-wrapper]
  (-> value-wrapper meta :idx-keys))

(defn- is-unique-key? [key]
  (let [m (meta key)]
    (or (and m
             (-> m :unique-key true?)) false)))

(defn create-unique-key
  "creates a unique key [key running] from a user space key using the running bigint index key is a seq of attributes values for all attributes of the  index
  We pass in primary key in order to sort indexed results by primary-key.
  "
  ([coll key primary-key]
   (if (is-unique-key? key)
     key
     (with-meta [key (if (string? primary-key) (alter (:running coll) inc) primary-key)] {:unique-key true})))
  ([coll key]
   (if (is-unique-key? key)
     key
     (with-meta [key (alter (:running coll) inc)] {:unique-key true})))
  ([key]
   (if (is-unique-key? key)
     key
     [key (bigint -1)])))

(defn create-unique-stop-key
  "creates a unique key [key running] that can be used for < and <= comparator"
  [key primary-key-is-string]
  (if (is-unique-key? key)
    key
    [key (if primary-key-is-string (bigint Long/MAX_VALUE) Long/MAX_VALUE)]))

(defn- stage-next-unique-key
  "returns the next key that would be used for the collection [coll] and the given user key [key]. this can be used to return bounded subsets that match only those 
  documents associated with the user key [key]"
  [coll key]
  (with-meta [key (-> coll :running deref inc)] {:unique-key true}))

(defn find-first "returns the first collection tuple whose key is equal to the user key [key]. This is not a userscope method."
  [coll key]
  (if-let [v (get (-> coll :data deref) key)]
    [key v]))

(defn contains-key? "returns true iff the collection [coll] contains a tuple whose key is equal to the user key [key]."
  [coll key]
  (try
    (contains? (-> coll :data deref) key)
    (catch Exception e (throw (ex-info "PERSISTENT BACKEND CORRUPTION. Failure checking data for key" {:data (-> coll :data deref) :key key :coll (:name coll)} e)))))

(defprotocol Constraint
  (precommit [this ctx coll application key value] "This function gets called before a key/value pair is inserted to/updated within a collection. Implementing this function if a necessary precondition needs to be checked before performing an costly update to the underlying datastructure holding the key/value pair. Implementations should raise. Here ctx aims to handle constraint to need to check on other collections as well")
  (postcommit [this ctx coll application coll-tuple] "This function gets called after a key/value pair is inserted to/updated within a collection. Constraint like indexes implement this for the update of the very index after the update to the key/value pair data structure took place")
  (application [this] "returns a set of database actions this constraint type is relevant for"))

(defprotocol Index
  (find [this start-test start-key stop-test stop-key]
    "takes all values from the collection using this index that fulfil (start-test start-key) until the collection is fully realized or (stop-test stop-key) is fulfilled. start-test as well as stop-test are of >,>=,<,<=. The returning sequence contains of items [[uk i] (ref v)], where uk is the user-key, i is the running index for the collection and (ref v) denotes a STM reference type instance to the value v")
  (find-without-stop [this start-test start-key]
    "takes all values from the collection using this index that fulfil (start-test start-key) until the collection is fully realized. start-test is of >,>=,<,<=. The returning sequence contains of items [[uk i] (ref v)], where uk is the user-key, i is the running index for the collection and (ref v) denotes a STM reference type instance to the value v")
  (applicable? [this key]
    "return true iff this index can be used to find values as per the given key.")
  (rating [this key]
    "returns a natural number denoting an order by which two indexes can be compared in order to use one for a finding a certain key. the index with the lower rating result wins")
  (get-data [this]
    "For testing purposes"))

(defprotocol ReverseIndex
  (rfind [this start-test start-key stop-test stop-key]
    "takes all values from the collection using this index that fulfil (start-test start-key) until the collection is fully realized or (stop-test stop-key) is fulfilled. start-test as well as stop-test are of >,>=,<,<=. The retcrrning sequence contains of items [[uk i] (ref v)], where uk is the user-key, i is the running index for the collection and (ref v) denotes a STM reference type instance to the value v. yields reverse order")
  (rfind-without-stop [this start-test start-key]
    "takes all values from the collection using this index that fulfil (start-test start-key) until the collection is fully realized. start-test is of >,>=,<,<=. The returning sequence contains of items [[uk i] (ref v)], where uk is the user-key, i is the running index for the collection and (ref v) denotes a STM reference type instance to the value v. yields reverse order"))

(defn- attribute-values
  "returns a vector of all attribute values as per the attributes [attributes] for the value within coll-tuple <- [[k i] (ref value)]"
  [value attributes]
  (vec (map #(get value %) attributes)))

(defn bulk-mode? 
  "Returns true if bulk-mode is currently active"
  []
  (and (bound? #'*bulk-mode*) *bulk-mode*))

(defn- bulk-collect-index-entry!
  "Collects an index entry for deferred bulk processing. Called during bulk-mode inserts."
  [index-name unique-key coll-tuple]
  (when (bound? #'*bulk-index-entries*)
    (let [entries (get @*bulk-index-entries* index-name [])]
      (vswap! *bulk-index-entries* assoc index-name (conj entries [unique-key coll-tuple])))))

(defn- create-unique-key-for-comp  [start-test key primary-key-is-string]
  (cond
    (= (type start-test) (type >)) (create-unique-stop-key key primary-key-is-string)
    (= (type start-test) (type >=)) (create-unique-key key)
    (= (type start-test) (type <=)) (create-unique-stop-key key primary-key-is-string)
    (= (type start-test) (type <)) (create-unique-key key)
    (= (type start-test) (type =)) (create-unique-stop-key key primary-key-is-string)
    :else (throw (IllegalArgumentException. (str "cannot use comparator " start-test " as argument to create a match-key")))))

(deftype
 ^{:doc "A index implementation that is defined over a set of comparable attributes. The attributes are given as per the access keys that refer to the attributes to be indexed"}
 AttributeIndex [this name unique attributes]
  Index
  (find [this start-test start-key stop-test stop-key]
    (let [this (.this this)
          data (-> this :data deref)
          primary-key-is-string (if-let [first-record (first data)]
                                  (-> first-record first string?)
                                  false)
          start-key (create-unique-key-for-comp start-test start-key primary-key-is-string)
          stop-key (create-unique-key-for-comp stop-test stop-key primary-key-is-string)]
      (map last (subseq data start-test start-key stop-test stop-key))))
  (find-without-stop [this start-test start-key]
    (let [this (.this this)
          data (-> this :data deref)
          primary-key-is-string (if-let [first-record (first data)]
                                  (-> first-record first string?)
                                  false)
          start-key (create-unique-key-for-comp start-test start-key primary-key-is-string)]
      (map last (subseq data start-test start-key))))
  (applicable? [this key]
    (and
     (sequential? key)
     (>= (-> this .attributes count) (count key))
     (not-empty (take-while true?
                            (map (fn [[a b]] (= a b))
                                 (map list (.attributes this) key))))))
  (rating [this key]
    (count attributes))

  (get-data [this]
    (-> (.this this) :data deref))

  ;; BREAKING CHANGE - 20200914 Support for reverse order secondary index scans
  ReverseIndex
  (rfind [this start-test start-key stop-test stop-key]
    (let [this (.this this)
          data (-> this :data deref)
          primary-key-is-string (if-let [first-record (first data)]
                                  (-> first-record first string?)
                                  false)
          start-key (create-unique-key-for-comp start-test start-key primary-key-is-string)
          stop-key (create-unique-key-for-comp stop-test stop-key primary-key-is-string)]
      (map last (rsubseq data start-test start-key stop-test stop-key))))
  (rfind-without-stop [this start-test start-key]
    (let [this (.this this)
          data (-> this :data deref)
          primary-key-is-string (if-let [first-record (first data)]
                                  (-> first-record first string?)
                                  false)
          start-key (create-unique-key-for-comp start-test start-key primary-key-is-string)]
      (map last (rsubseq data start-test start-key))))


  Constraint
  (application [this] #{:insert :delete})
  (precommit [this ctx coll application primary-key value]
    (if (= :insert application)
      ;; Skip unique constraint check in bulk mode - will be validated at flush time
      (when-not (bulk-mode?)
        (let [index-attr-value-seq (attribute-values value attributes)
              unique-key (create-unique-key (.this this) index-attr-value-seq primary-key)]
          (if unique
            (if-let [match (first (.find-without-stop this >= index-attr-value-seq))]
              (if (= index-attr-value-seq (attribute-values (-> match last deref) attributes))
                (throw (create-constraint-exception coll primary-key (format "unique index constraint violated on index %s when precommit value %s" attributes value))))))))))
  (postcommit [this ctx coll application coll-tuple]
    (cond
      (= :insert application)
      (let [this' (.this this)
            user-value (-> coll-tuple last deref)
            primary-key (-> coll-tuple first)
            user-key (attribute-values user-value attributes)
            unique-key (create-unique-key this' user-key primary-key)]
        (alter (-> coll-tuple last get-idx-keys) assoc name unique-key)
        (if (bulk-mode?)
          ;; In bulk mode, collect entries for deferred batch insertion
          (bulk-collect-index-entry! name unique-key coll-tuple)
          ;; Normal mode - immediate index update
          (alter (:data this') assoc unique-key coll-tuple)))
      (= :delete application)
      (if coll-tuple
        (let [this (.this this)
              idx-keys (-> coll-tuple get-idx-keys)]
          (if-let [idx-key (get @idx-keys name)]
            (alter (:data this) dissoc idx-key)
            (throw (RuntimeException. (format "FATAL RUNTIME EXCEPTION: index %s is inconsistent, failed to remove a key from value-wrapper %s. Failed to reverse lookup index key." name coll-tuple)))))))))

(defn create-attribute-index
  "creates an attribute index for attributes a"
  [name unique a]
  {:pre (sequential? a)}
  (AttributeIndex.
   {:running (ref (bigint 0)) :data (ref (sorted-map))}
   name
   unique
   a))

(defn applicable-indexes [coll key]
  (sort-by #(.rating % key)
           (filter
            #(.applicable? % key)
            (filter
             #(satisfies? Index %) (map last (-> coll :constraints deref))))))

(defn applicable-indexes'
  "checks whether collection :coll within the context of a transaction :tx provides an applicable attribute index for the attribute seq :key"
  [tx coll key]
  (applicable-indexes (get (-> tx :context deref) coll) key))

(defn select-from-coll "Secondary index scan"
  ([coll attributes start-test start-key stop-test stop-key]
   (let [indexes (applicable-indexes coll attributes)]
     (if-let [index (first indexes)]
       (.find index start-test start-key stop-test stop-key)
       (throw (create-no-applicable-index-exception coll attributes)))))
  ([coll attributes start-test start-key]
   (let [indexes (applicable-indexes coll attributes)]
     (if-let [index (first indexes)]
       (.find-without-stop index start-test start-key)
       (throw (create-no-applicable-index-exception coll attributes))))))

(defn rselect-from-coll "Secondary index scan in reverse order"
  ([coll attributes start-test start-key stop-test stop-key]
   (let [indexes (applicable-indexes coll attributes)]
     (if-let [index (first indexes)]
       (.rfind index start-test start-key stop-test stop-key)
       (throw (create-no-applicable-index-exception coll attributes)))))
  ([coll attributes start-test start-key]
   (let [indexes (applicable-indexes coll attributes)]
     (if-let [index (first indexes)]
       (.rfind-without-stop index start-test start-key)
       (throw (create-no-applicable-index-exception coll attributes))))))


(deftype
 ^{:doc "The child (foreign key) part of the referential integrity constraint that checks during insert and alterations of documents refering a referenced/parent document"}
 ReferrerIntegrityConstraint [this name foreign-coll foreign-key]
  Constraint
  (application [this] #{:insert :update})
  (precommit [this ctx coll application key value]
    {:pre [(contains? ctx foreign-coll)]}
    (let [foreign-coll (get ctx foreign-coll)]
      ;;check whether the user-value has a non-nil foreign key,
      ;;otherwise we don't have to check at all
      (if-let [foreign-key (get value foreign-key)]
        (if-not (contains-key? foreign-coll foreign-key)
          (throw (create-constraint-exception coll key (format "referrer integrity constraint violated. no document with key %s within collection %s" foreign-key (.foreign-coll this))))))))
  (postcommit [this ctx coll application coll-tuple] nil))

(defn create-referrer-integrity-constraint
  [name foreign-coll foreign-key]
  (ReferrerIntegrityConstraint.
   {}
   name
   foreign-coll
   foreign-key))

(deftype
 ^{:doc "The referenced/parent (primary key) part of the referential integrity constraint that checks during deleting of a documents whether it is referenced by another document"}
 ReferencedIntegrityConstraint [this name referencing-coll referencing-key]
  Constraint
  (application [this] #{:delete})
  (precommit [this ctx coll application key value]
    {:pre [(contains? ctx referencing-coll)]}
    (let [;;select the referencee using the automatically generated index on the referencing-key
          match (first (take-while
                        #(= key (-> % last deref referencing-key))
                        (select-from-coll (get ctx referencing-coll) [referencing-key] >= [key])))]
      (if match
        (throw (create-constraint-exception coll key (format "referenced integrity constraint violated. a document with key %s within collection %s references this document" referencing-coll referencing-key))))))
  (postcommit [this ctx coll application coll-tuple] nil))

(defn create-referenced-integrity-constraint
  [name referencing-coll referencing-key]
  (ReferencedIntegrityConstraint.
   {}
   name
   referencing-coll
   referencing-key))

(defn create-unique-key-constraint []
  (reify
    Constraint
    (precommit [this ctx coll application key value]
      (if (contains-key? coll key)
        (throw (create-constraint-exception coll key "unique key constraint violated"))))
    (postcommit [this ctx coll application coll-tuple] nil)
    (application [this] #{:insert})))

(defn process-constraints [application f ctx coll & attr]
  (doseq [c (filter #(contains? (.application %) application) (-> coll :constraints deref vals))]
    (apply f c ctx coll application attr)))

(defn user-scope-tuple "within a collection a key-value-pair consists of k -> r, where k is [uk i], r is a STM reference to document v, uk
  is the key the user used to store document v. i is a running index that allows
  the uk being non-unique with respect to the collection. since v is wrapped by an STM reference we provide back the _raw_ value v in order to prevent the user from altering the value using STM mechanism directly, since this would bypass the secondary indexes and make them invalid."
;;^clojure.lang.PersistentVector
  ([^clojure.lang.PersistentVector x]
   (let [[k r] x]
     [k @r]))
  ([scoped-calculated-field-lambdas ^clojure.lang.PersistentVector x]
   (let [[k r] x]
     (if scoped-calculated-field-lambdas
       (let [user-scope-tuple [k @r]]
         [k (reduce
             (fn [acc [attribute lambda]]
               (let [[calculated is-calculated] (lambda user-scope-tuple)]
                 (if is-calculated
                   (assoc acc attribute calculated :vlicCalculated (if-let [vlicCalculated (:vlicCalculated acc)]
                                                                     (cons attribute vlicCalculated)
                                                                     (list attribute)))
                   acc)))
             (last user-scope-tuple)
             scoped-calculated-field-lambdas)])
       [k @r]))))

(defn get-scoped-user-scope-tuple [collection]
  (or
   (if (bound? #'*calculated-field-lambdas*)
     (if-let [scoped-calculated-field-lambdas (and (some? *calculated-field-lambdas*) (get *calculated-field-lambdas* collection))]
       (partial user-scope-tuple scoped-calculated-field-lambdas)))
   (partial user-scope-tuple)))

(defn user-scope-key
  "takes a user-scope-tuple into account and returns the user scope key that was provided when storing this document"
  [^clojure.lang.PersistentVector user-scope-tuple]
  (-> user-scope-tuple first))

;; --------------------------------------------------------------------
;; WRITE GUARD - refuse writes while the persistence cannot take them
;; --------------------------------------------------------------------

(defonce ^{:doc "nil, or a fn [coll-name] -> nil (write allowed), or a message or {:message str :data map} (write refused; :data
  is merged into the ex-data, e.g. an application's error code). Checked by insert, insert-bulk,
  alter-document and delete BEFORE anything changes - a refused write throws ex-info {:write-guard true ...} and leaves
  memory untouched (the transaction aborts). Not checked by insert-raw: the read-in always works.
  Set it e.g. while the persistence layer cannot write, so that memory and disk do not drift apart."}
  write-guard (atom nil))

(defn check-write-guard!
  "throws iff the write guard refuses writes to collection [coll-name]"
  [coll-name]
  (when-let [guard @write-guard]
    (when-let [r (guard coll-name)]
      (if (map? r)
        (throw (ex-info (str (:message r)) (merge (:data r) {:write-guard true :coll coll-name})))
        (throw (ex-info (str r) {:write-guard true :coll coll-name}))))))

(defn- insert' ^clojure.lang.PersistentVector [tx ^clojure.lang.Keyword coll-name key ^clojure.lang.PersistentArrayMap value]
  "inserts a document [value] by key [key] into collection with name [coll-name] using the transaction [tx]. the transaction can be created from context using (create-tx [context])"
  {:pre [(contains? (-> tx :context deref) coll-name)]}
  (let [ctx (-> tx :context deref)
        coll (get ctx coll-name)
        data (:data coll)
        coll-tuple [key (value-wrapper coll key value)]]
    (do
      (decorate-coll-with-gtid coll (:vlicGtid value))
      (process-constraints :insert precommit ctx coll key value)
      (alter data assoc key (last coll-tuple))
      (process-constraints :insert postcommit ctx coll coll-tuple)
      (let [user-scope-tuple' (get-scoped-user-scope-tuple coll-name)]
        (user-scope-tuple' coll-tuple)))))

(defn ^clojure.lang.PersistentVector insert "inserts a document [value] by key [key] into collection with name [coll-name] using the transaction [tx]. the transaction can be created from context using (create-tx [context])" [tx ^clojure.lang.Keyword coll-name key ^clojure.lang.PersistentArrayMap value]
  (check-write-guard! coll-name)
  (insert' tx coll-name key (decorate-with-gtid (dissoc value :vlicCalculated))))

(defn insert-raw "ONLY FOR INTERNAL PURPOSE" [tx coll-name key value]
  (insert' tx coll-name key (dissoc value :vlicCalculated)))

(defn flush-bulk-indexes
  "Flushes collected bulk index entries into their respective indexes. 
   Call this after completing bulk inserts to finalize index construction.
   This builds each index sorted-map in a single operation using `into` which is 
   more efficient than incremental `assoc` operations during bulk loading."
  [tx]
  (when (bound? #'*bulk-index-entries*)
    (let [ctx (-> tx :context deref)
          entries @*bulk-index-entries*]
      (doseq [[coll-name coll] ctx]
        (doseq [[_ constraint] (-> coll :constraints deref)]
          (when (instance? AttributeIndex constraint)
            (let [index-name (.name constraint)
                  index-entries (get entries index-name)]
              (when (seq index-entries)
                ;; Validate unique constraints before building index (#3)
                (when (.unique constraint)
                  (let [seen (java.util.HashSet.)]
                    (doseq [[unique-key _] index-entries]
                      (let [attr-key (first unique-key)]
                        (when-not (.add seen attr-key)
                          (throw (create-constraint-exception
                                  coll unique-key
                                  (format "unique index constraint violated on index %s during bulk flush" (.attributes constraint)))))))))
                ;; Build sorted-map in one operation using into
                (let [idx-data (-> constraint .this :data)]
                  (alter idx-data into index-entries))))))))))

(defmacro with-bulk-mode
  "Executes body with bulk-mode enabled. Defers index building until the end of the block.
   Usage: (with-bulk-mode [tx] (doseq [item items] (insert tx :coll key item)))
   The macro automatically flushes bulk indexes at the end."
  [[tx] & body]
  `(binding [*bulk-mode* true
             *bulk-index-entries* (volatile! {})]
     (let [result# (do ~@body)]
       (flush-bulk-indexes ~tx)
       result#)))

(defn insert-bulk
  "Bulk insert multiple documents into a collection. More efficient than repeated insert calls.
   Accepts a sequence of [key value] pairs. Returns the count of inserted documents.
   Usage: (insert-bulk tx :coll [[k1 v1] [k2 v2] ...])
   
   This function uses bulk-mode internally to defer index construction, building
   indexes in a single pass at the end for better performance."
  [tx ^clojure.lang.Keyword coll-name entries]
  {:pre [(contains? (-> tx :context deref) coll-name)]}
  (check-write-guard! coll-name)
  (binding [*bulk-mode* true
            *bulk-index-entries* (volatile! {})]
    (let [count' (atom 0)]
      (doseq [[key value] entries]
        (insert' tx coll-name key (decorate-with-gtid (dissoc value :vlicCalculated)))
        (swap! count' inc))
      (flush-bulk-indexes tx)
      @count')))


(defn- alter-index
  ;;RISK
  [idx coll-tuple ^clojure.lang.PersistentArrayMap old-user-value ^clojure.lang.PersistentArrayMap new-user-value]
  (let [old-attribute-values (attribute-values old-user-value (.attributes idx))
        new-attribute-values (attribute-values new-user-value (.attributes idx))
        primary-key (-> coll-tuple first)
        alter-sorted-map' (fn [sorted-map old-key new-key coll-tuple]
                            (assoc (dissoc sorted-map old-key) new-key coll-tuple))]
    (let [idx-keys (-> coll-tuple last get-idx-keys)]
      (if-let [idx-key (get @idx-keys (.name idx))]
        (let [new-unique-index-key (create-unique-key (.this idx) new-attribute-values primary-key)]
          (do
            (alter (-> idx .this :data) alter-sorted-map' idx-key new-unique-index-key coll-tuple)
            ;;alter reverse lookup
            (alter idx-keys assoc (.name idx) new-unique-index-key)
            (comment (print (.name idx) :old old-user-value :new new-user-value :old-a old-attribute-values :new-a new-attribute-values :idx-keys idx-keys))))
        (throw (RuntimeException. (format "FATAL RUNTIME EXCEPTION: index %s is inconsistent, failed to remove key %s from value-wrapper %s. Failed to reverse lookup index key."
                                          name idx-keys coll-tuple)))))))

(defn ^clojure.lang.PersistentArrayMap alter-document
  "alters a document given by [user-scope-tuple] within the collection denoted by [coll-name] by applying the function [fn] with the parameters [args] to it. An user-scope-tuple can be obtained using find-first, find and select. returns the new user value"
  [tx ^clojure.lang.Keyword coll-name ^clojure.lang.PersistentVector user-scope-tuple fn & args]
  {:pre [(contains? (-> tx :context deref) coll-name)]}
  (check-write-guard! coll-name)
  (let [ctx (-> tx :context deref)
        coll (get ctx coll-name)
        coll-tuple (find-first coll (first user-scope-tuple))
        _ (if (nil? coll-tuple)
            (throw (create-constraint-exception coll key "cannot alter document since document is not present in the collection")))
        old-user-value (last user-scope-tuple)
        constraints (map last (-> coll :constraints deref))
        idxs (filter
              #(instance? AttributeIndex %) constraints)
        constraints (filter
                     #(contains? (.application %) :update)
                     (filter
                      #(or
                        (not (instance? AttributeIndex %))
                        (instance? ReferrerIntegrityConstraint %)) constraints))


        new-user-value (let [res (apply alter (last coll-tuple) fn args)]
                         (if-let [gtid' (get-gtid)]
                           (alter (last coll-tuple) assoc :vlicGtid gtid')
                           res))]
    (binding [*alter-context* {:old-user-value old-user-value :new-user-value new-user-value}]
      (do

        (decorate-coll-with-gtid coll (:vlicGtid new-user-value))
        ;;check all relevant constraints on the referrer site of the coin
        (doseq [_ constraints]
          (precommit _ ctx coll :update (first user-scope-tuple) new-user-value))
        ;;alter all indexes to consider the document change
        (doseq [idx idxs]
          (alter-index idx coll-tuple old-user-value new-user-value))
        ;;check all relevant constraints on the referrer site of the coin
        (doseq [_ constraints]
          (postcommit _ ctx coll :update coll-tuple))
        new-user-value))))

(defn delete
  "deletes a document by key [key] from collection with name [coll-name] using the transaction [tx]. the transaction can be created from context using (create-tx [context]. returns number of removed items."
  [tx ^clojure.lang.Keyword coll-name key]
  {:pre [(contains? (-> tx :context deref) coll-name)]}
  (check-write-guard! coll-name)
  (let [ctx (-> tx :context deref)
        coll (get ctx coll-name)
        data (:data coll)]
    (if-let [x (get @data key)]
      (let [old-val @x]
        (decorate-coll-with-gtid coll (get-gtid))
        (process-constraints :delete precommit ctx coll key old-val)
        (alter data dissoc key)
        (process-constraints :delete postcommit ctx coll x)
        (alter-meta! x assoc :deleted true)
        ;; set again to notify the eviction watch. STM watches fire only after
        ;; a successful commit, so a retried or rolled-back transaction never
        ;; evicts the delete. Do NOT call the evictor directly from here.
        (ref-set x old-val)
        1) 0)))

(defn coll-empty?
  "returns true iff the collection with name [coll-name] is empty"
  [tx coll-name]
  {:pre [(contains? (-> tx :context deref) coll-name)]}
  (-> (get (-> tx :context deref) coll-name) :data deref empty?))

(defn coll-count
  "returns the number of elements in a collection with name [coll-name]"
  [tx coll-name]
  {:pre [(contains? (-> tx :context deref) coll-name)]}
  (-> (get (-> tx :context deref) coll-name) :data deref count))

(defn select-first
  "returns the first key/value pair of the collection [coll-name] that matches the key [key] or nil"
  [tx coll-name key]
  {:pre [(contains? (-> tx :context deref) coll-name)]}
  (if-let [f (if (some? key)
               (find-first (get (-> tx :context deref) coll-name) key))]
    (let [user-scope-tuple' (get-scoped-user-scope-tuple coll-name)]
      (user-scope-tuple' f))))

(defn select
  "test(s) one of <, <=, > or
  >=. Returns a seq of those entries [key, value] with keys ek for
  which (test (.. sc comparator (compare ek key)) 0) is true. iff just [tx] and coll-name are given, then we return all tupels."
  ([tx coll-name] ;; full table scan
   {:pre [(contains? (-> tx :context deref) coll-name)]}
   (let [all (-> (get  (-> tx :context deref) coll-name) :data deref)
         user-scope-tuple' (get-scoped-user-scope-tuple coll-name)
         result-count (count all)]
     (if (> result-count 100)  ;; Only use transients for larger collections
       ;; Use transients for larger collections
       (persistent!
        (reduce
         (fn [acc item] (conj! acc (user-scope-tuple' item)))
         (transient [])
         all))
       ;; Use regular map for smaller collections
       (map user-scope-tuple' all))))
  ([tx coll-name start-test start-key] ;; forward index scan
   {:pre [(contains? (-> tx :context deref) coll-name)]}
   (let [sub (subseq (-> (get  (-> tx :context deref) coll-name) :data deref) start-test start-key)
         user-scope-tuple' (get-scoped-user-scope-tuple coll-name)]
     (map user-scope-tuple' sub)))

  ([tx coll-name start-test start-key stop-test stop-key] ;; forward index scan with stop condition
   {:pre [(contains? (-> tx :context deref) coll-name)]}
   (let [sub (subseq (-> (get  (-> tx :context deref) coll-name) :data deref) start-test start-key stop-test stop-key)
         user-scope-tuple' (get-scoped-user-scope-tuple coll-name)]
     (map user-scope-tuple' sub)))

  ([tx coll-name attributes start-test start-key stop-test stop-key]
   {:pre [(contains? (-> tx :context deref) coll-name)]}
   (let [coll (get (-> tx :context deref) coll-name)
         user-scope-tuple' (get-scoped-user-scope-tuple coll-name)]
     (map user-scope-tuple' (select-from-coll coll attributes start-test start-key stop-test stop-key))))
  ([tx coll-name attributes start-test start-key]
   {:pre [(contains? (-> tx :context deref) coll-name)]}
   (let [coll (get (-> tx :context deref) coll-name)
         user-scope-tuple' (get-scoped-user-scope-tuple coll-name)]
     (map user-scope-tuple' (select-from-coll coll attributes start-test start-key)))))

(defn rselect
  "REVERSE ORDER SELECT. test(s) one of <, <=, > or
  >=. Returns a seq of those entries [key, value] with keys ek for
  which (test (.. sc comparator (compare ek key)) 0) is true. iff just [tx] and coll-name are given, then we return all tupels starting from the highest rank to the lowest rank"

  ;; full table scan
  ([tx coll-name]
   {:pre [(contains? (-> tx :context deref) coll-name)]}
   (let [all (-> (get  (-> tx :context deref) coll-name) :data deref)
         user-scope-tuple' (get-scoped-user-scope-tuple coll-name)
         rseq-all (rseq all)
         result-count (count all)]
     (if (> result-count 100)
       (persistent!
        (reduce
         (fn [acc item] (conj! acc (user-scope-tuple' item)))
         (transient [])
         rseq-all))
       (map user-scope-tuple' rseq-all))))

  ;; forward primary index scan
  ([tx coll-name start-test start-key]
   {:pre [(contains? (-> tx :context deref) coll-name)]}
   (let [sub (rsubseq (-> (get  (-> tx :context deref) coll-name) :data deref) start-test start-key)
         user-scope-tuple' (get-scoped-user-scope-tuple coll-name)]
     (map user-scope-tuple' sub)))

  ;; forward primary index scan with stop condition
  ([tx coll-name start-test start-key stop-test stop-key]
   {:pre [(contains? (-> tx :context deref) coll-name)]}
   (let [sub (rsubseq (-> (get  (-> tx :context deref) coll-name) :data deref) start-test start-key stop-test stop-key)
         user-scope-tuple' (get-scoped-user-scope-tuple coll-name)]
     (map user-scope-tuple' sub)))

  ([tx coll-name attributes start-test start-key stop-test stop-key]
   {:pre [(contains? (-> tx :context deref) coll-name)]}
   (let [coll (get (-> tx :context deref) coll-name)
         user-scope-tuple' (get-scoped-user-scope-tuple coll-name)]
     (map user-scope-tuple' (rselect-from-coll coll attributes start-test start-key stop-test stop-key))))
  ([tx coll-name attributes start-test start-key]
   {:pre [(contains? (-> tx :context deref) coll-name)]}
   (let [coll (get (-> tx :context deref) coll-name)
         user-scope-tuple' (get-scoped-user-scope-tuple coll-name)]
     (map user-scope-tuple' (rselect-from-coll coll attributes start-test start-key)))))

(defn tree-referencees
  "takes a document [user-scope-tuple] from the collection with name [coll-name] and gives back a hash-map denoting all foreign-key referenced documents. The key in hash-map is [coll-name user-scope-key]."
  [tx coll-name user-scope-tuple & opts]
  {:pre [(contains? (-> tx :context deref) coll-name)]}
  (let [opts (apply hash-map opts)]
    (loop [todo #{[coll-name user-scope-tuple]}
           done (or (:cache opts) {})
           depth 0]
      (if (empty? todo)
        done
        ;;else
        (let [next (first todo)
              [next-coll-name _] next
              _ (if @tree-verbose (println "[tree-referencees]" :depth depth :coll-name next-coll-name :id (if user-scope-tuple (first user-scope-tuple))))
              ctx (-> tx :context deref)
              coll (get ctx next-coll-name)
              constraints (map last (-> coll :constraints deref))
              idxs (filter
                    #(satisfies? Index %) constraints)
              rics (filter
                    #(instance? ReferrerIntegrityConstraint %) constraints)
              ;;filter out all rics that denote an entity already within 'done
              rics (remove (fn [ric]
                             (let [foreign-key (get (-> next last last) (.foreign-key ric))]
                               (or
                                (nil? foreign-key)
                                (contains? done [(.foreign-coll ric) foreign-key]))))
                           rics)
              done (reduce
                    (fn [acc ric]
                      (let [foreign-key (get (-> next last last) (.foreign-key ric))]
                        (assoc acc [(.foreign-coll ric) foreign-key]
                               [(.foreign-coll ric) (select-first tx (.foreign-coll ric) foreign-key)])))
                    done
                    rics)]
          (recur (rest todo) done (inc depth)))))))

(defn- replace-in-tree [tx coll-name user-scope-tuple referencees & opts]
  ;; done is {[coll-name (first user-scope-tuple) (.foreign-key ric)]}
  (let [{use-attr-name :use-attr-name done :done :or {done (atom #{})}} (if opts (apply hash-map opts) {})
        referencees (apply tree-referencees tx coll-name user-scope-tuple opts)
        ctx (-> tx :context deref)
        coll (get ctx coll-name)
        constraints (map last (-> coll :constraints deref))
        idxs (filter
              #(satisfies? Index %) constraints)
        rics (filter
              #(instance? ReferrerIntegrityConstraint %) constraints)
        ;;filter out all rics that are not used in user-scope-tuple
        rics (remove (fn [ric]
                       (nil? (get (last user-scope-tuple) (.foreign-key ric))))
                     rics)
        ;;get a map of key->referencee
        merge-map (reduce
                   (fn [acc ric]
                     (let [done-key [coll-name (first user-scope-tuple) (.foreign-key ric)]]
                       (if-not (contains? @done done-key)
                         (do
                           (swap! done conj done-key)
                           (assoc acc (if-not use-attr-name (.foreign-coll ric) (.foreign-key ric))
                                  (apply replace-in-tree tx (.foreign-coll ric) (last (get referencees [(.foreign-coll ric) (get (last user-scope-tuple) (.foreign-key ric))])) referencees opts)))
                         (do
                           (if @tree-verbose (println "[replace-in-tree] stop at" done-key))
                           acc))))
                   {} rics)]
    [(first user-scope-tuple) (assoc
                               (merge (last user-scope-tuple) merge-map)
                               :coll coll-name)]))

(defn tree
  "takes a document [user-scope-tuple] from the collection with name [coll-name] and gives back derived document where all foreign keys are replaced by their respective documents."
  [tx coll-name user-scope-tuple & opts]
  {:pre [(contains? (-> tx :context deref) coll-name)]}
  (let [{use-attr-name :use-attr-name, :or {use-attr-name false}} (if opts (try (apply hash-map opts)
                                                                                (catch Throwable t {})) {})]
    (replace-in-tree tx coll-name user-scope-tuple tree-referencees :cache {} :use-attr-name use-attr-name :done (atom #{}))))


