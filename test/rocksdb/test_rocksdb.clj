(ns rocksdb.test-rocksdb
  (:require [midje.sweet :refer :all]
            [lambdaroyal.memory.eviction.core :as evict]
            [lambdaroyal.memory.core.context :refer :all]
            [lambdaroyal.memory.core.tx :refer :all]
            [lambdaroyal.memory.eviction.rocksdb :as rocksdb]
            [lambdaroyal.memory.helper :refer :all])
  (:import [lambdaroyal.memory.core ConstraintException]
           [lambdaroyal.memory.core.tx ReferrerIntegrityConstraint]
           [org.apache.log4j BasicConfigurator]))

(BasicConfigurator/configure)
(reset! rocksdb/verbose false)

(defn delete-dir
  "Recursively deletes a directory"
  [path]
  (let [f (java.io.File. path)]
    (when (.exists f)
      (doseq [child (reverse (file-seq f))]
        (.delete child)))))

(defn with-temp-db
  "Creates a temp directory, calls (f db-path), then cleans up"
  [f]
  (let [dir (java.nio.file.Files/createTempDirectory
             "rocksdb-test" (into-array java.nio.file.attribute.FileAttribute []))
        db-path (.toString dir)]
    (try
      (f db-path)
      (finally
        (delete-dir db-path)))))

(defn start-coll [ctx coll]
  @(.start (-> @ctx coll :evictor) ctx [(get @ctx coll)]))

(defn stop-evictor!
  "stops ALL evictors of the context. collections share one RocksDB channel, so
   stopping a single proxy would close the db under the feet of the others.
   [coll] is kept for call-site readability only."
  [ctx _coll]
  (rocksdb/stop-context! ctx))

;; ---------- 1. Protocol compliance ----------

(facts "RocksDB evictor implements EvictionChannel protocol"
  (with-temp-db
    (fn [db-path]
      (let [evictor (rocksdb/create :db-path db-path)]
        (fact "satisfies EvictionChannel"
          (satisfies? evict/EvictionChannel evictor) => true)
        (fact "satisfies EvictionChannelHeartbeat"
          (satisfies? evict/EvictionChannelHeartbeat evictor) => true)))))

;; ---------- 2. State model ----------

(facts "cannot create tx before evictor is started"
  (with-temp-db
    (fn [db-path]
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:indexes [] :evictor evictor :evictor-delay 10}}
            ctx (create-context meta-model)]
        (fact "create-tx throws before start"
          (create-tx ctx) => (throws IllegalStateException))))))

(facts "can create tx after evictor is started"
  (with-temp-db
    (fn [db-path]
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:indexes [] :evictor evictor :evictor-delay 10}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)]
        (try
          (fact "create-tx succeeds after start"
            (create-tx ctx) => truthy)
          (finally
            (stop-evictor! ctx :order)))))))

;; ---------- 3. Round-trip: insert, stop, restart, read-back ----------

(facts "round-trip: insert 100, delete 50, restart, verify 50 remain"
  (with-temp-db
    (fn [db-path]
      ;; Phase 1: insert 100 documents, delete 50
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)
            tx (create-tx ctx)]
        (try
          (let [_
                (gtid-dosync
                 (doseq [r (range 100)]
                   (insert tx :order r {:type :gaga :receiver :foo :run r})))
                inserted (select tx :order >= 0)]
            (gtid-dosync
             (doseq [d (drop 50 inserted)]
               (delete tx :order (first d)))))
          (finally
            (stop-evictor! ctx :order))))
      ;; Phase 2: restart from same db-path, verify 50 documents remain
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)
            tx (create-tx ctx)]
        (try
          (let [inserted (gtid-dosync (select tx :order >= 0))]
            (fact "must reload 50 documents during ramp-up"
              (count inserted) => 50)
            (fact "all :run values must be updated"
              (apply + (map #(-> % last :run) inserted)) => (apply + (range 50))))
          (finally
            (stop-evictor! ctx :order)))))))

;; ---------- 4. Insert + delete in same transaction ----------

(facts "insert and delete in same tx => nothing persisted"
  (with-temp-db
    (fn [db-path]
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)
            tx (create-tx ctx)]
        (try
          (gtid-dosync
           (insert tx :order 0 {:type :gaga :receiver :foo})
           (delete tx :order 0))
          (finally
            (stop-evictor! ctx :order))))
      ;; restart: should be empty
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)
            tx (create-tx ctx)]
        (try
          (fact "document that was added and removed in same tx must not be persisted"
            (select-first tx :order 0) => falsey)
          (finally
            (stop-evictor! ctx :order)))))))

;; ---------- 5. Insert + update + delete + re-insert ----------

(facts "insert, update, delete, re-insert => final state is re-inserted document"
  (with-temp-db
    (fn [db-path]
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)
            tx (create-tx ctx)]
        (try
          (gtid-dosync
           (insert tx :order 0 {:type :gaga :receiver :foo})
           (alter-document tx :order (select-first tx :order 0) assoc :type :gogo)
           (delete tx :order 0)
           (insert tx :order 0 {:type :gugus :receiver :foo}))
          (finally
            (stop-evictor! ctx :order))))
      ;; restart: should have the re-inserted document
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)
            tx (create-tx ctx)]
        (try
          (let [x (select-first tx :order 0)]
            (fact "re-inserted document must be present"
              x => truthy)
            (fact "re-inserted document must have final :type value"
              (-> x last :type) => :gugus))
          (finally
            (stop-evictor! ctx :order)))))))

;; ---------- 6. Update round-trip ----------

(facts "insert, update, restart => updated value recovered"
  (with-temp-db
    (fn [db-path]
      (let [gtid' (atom nil)]
        (let [evictor (rocksdb/create :db-path db-path)
              meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
              ctx (create-context meta-model)
              _ (start-coll ctx :order)
              tx (create-tx ctx)]
          (try
            (gtid-dosync
             (insert tx :order 0 {:type :gaga :receiver :foo})
             (let [x (alter-document tx :order (select-first tx :order 0) assoc :type :gogo)]
               (reset! gtid' (:vlicGtid x))))
            (finally
              (stop-evictor! ctx :order))))
        ;; restart: should have the updated document
        (let [evictor (rocksdb/create :db-path db-path)
              meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
              ctx (create-context meta-model)
              _ (start-coll ctx :order)
              tx (create-tx ctx)]
          (try
            (let [x (select-first tx :order 0)]
              (fact "updated document must be present"
                x => truthy)
              (fact "updated :type must be gogo"
                (-> x last :type) => :gogo)
              (fact "coll gtid must match mru object gtid after reread"
                (-> ctx deref :order :gtid deref) => @gtid'))
            (finally
              (stop-evictor! ctx :order))))))))

;; ---------- 7. Dynamic collections with foreign key constraints ----------

(facts "dynamic collections with FK constraints survive restart"
  (with-temp-db
    (fn [db-path]
      ;; Phase 1: create context, add dynamic collection, insert data
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)]
        (try
          (let [tx (create-tx ctx)]
            (gtid-dosync
             (doseq [r (range 10)]
               (insert tx :order r {:type :gaga :receiver :foo :run r}))))
          ;; add dynamic collection with FK constraint
          (let [_ (add-collection ctx {:name :part-order
                                       :evictor evictor
                                       :evictor-delay 100
                                       :foreign-key-constraints [{:name :order
                                                                  :foreign-coll :order
                                                                  :foreign-key :order}]})]
            (start-coll ctx :part-order)
            (let [tx (create-tx ctx)]
              (gtid-dosync
               (insert tx :part-order 1 {:type :part :order 1 :desc "part 1"}))))
          (finally
            (stop-evictor! ctx :order))))
      ;; Phase 2: restart, verify both collections
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)
            _ (add-collection ctx {:name :part-order
                                   :evictor evictor
                                   :evictor-delay 100
                                   :foreign-key-constraints [{:name :order
                                                              :foreign-coll :order
                                                              :foreign-key :order}]})
            _ (start-coll ctx :part-order)
            tx (create-tx ctx)]
        (try
          (fact "must recover all 10 orders"
            (count (select tx :order >= 0)) => 10)
          (fact "must recover part-order"
            (select-first tx :part-order 1) => truthy)
          (fact "part-order must reference the correct order"
            (-> (select-first tx :part-order 1) last :order) => 1)
          (finally
            (stop-evictor! ctx :order)))))))

;; ---------- 8. delete-coll ----------

(facts "delete-coll drops data permanently"
  (with-temp-db
    (fn [db-path]
      ;; Phase 1: insert data, delete the collection
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)
            ;; delete-collection removes the coll (and its proxy) from ctx
            proxy (-> @ctx :order :evictor)
            tx (create-tx ctx)]
        (try
          (gtid-dosync
           (doseq [r (range 10)]
             (insert tx :order r {:type :gaga :run r})))
          (delete-collection ctx :order)
          (finally
            (rocksdb/stop-evictors! [proxy]))))
      ;; Phase 2: restart, collection should be empty
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)
            tx (create-tx ctx)]
        (try
          (fact "collection must be empty after delete-coll and restart"
            (count (select tx :order >= 0)) => 0)
          (finally
            (stop-evictor! ctx :order)))))))

;; ---------- 9. Multiple collections sharing one evictor ----------

(facts "multiple collections sharing one evictor instance"
  (with-temp-db
    (fn [db-path]
      ;; Phase 1: create two collections with shared evictor
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:customers {:unique true :indexes [] :evictor evictor :evictor-delay 100}
                        :orders {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
            ctx (create-context meta-model)
            _ @(.start (-> @ctx :customers :evictor) ctx [(:customers @ctx) (:orders @ctx)])
            tx (create-tx ctx)]
        (try
          (gtid-dosync
           (insert tx :customers 1 {:name "Alice"})
           (insert tx :customers 2 {:name "Bob"})
           (insert tx :orders 100 {:customer 1 :item "Widget"})
           (insert tx :orders 101 {:customer 2 :item "Gadget"}))
          (finally
            (stop-evictor! ctx :customers))))
      ;; Phase 2: restart, verify both collections
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:customers {:unique true :indexes [] :evictor evictor :evictor-delay 100}
                        :orders {:unique true :indexes [] :evictor evictor :evictor-delay 100}}
            ctx (create-context meta-model)
            _ @(.start (-> @ctx :customers :evictor) ctx [(:customers @ctx) (:orders @ctx)])
            tx (create-tx ctx)]
        (try
          (fact "must recover 2 customers"
            (count (select tx :customers >= 0)) => 2)
          (fact "must recover 2 orders"
            (count (select tx :orders >= 0)) => 2)
          (fact "customer Alice present"
            (-> (select-first tx :customers 1) last :name) => "Alice")
          (fact "order 100 present with correct customer"
            (-> (select-first tx :orders 100) last :customer) => 1)
          (finally
            (stop-evictor! ctx :customers)))))))

;; ---------- 10. Rolled back delete must not be evicted ----------

(facts "delete within a rolled back transaction is not persisted"
  (with-temp-db
    (fn [db-path]
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 10}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)
            tx (create-tx ctx)]
        (try
          (gtid-dosync
           (insert tx :order 0 {:type :gaga}))
          (fact "tx aborting after delete throws"
            (gtid-dosync
             (delete tx :order 0)
             (throw (IllegalStateException. "abort")))
            => (throws IllegalStateException))
          (fact "document still present in memory"
            (select-first tx :order 0) => truthy)
          (finally
            (stop-evictor! ctx :order))))
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 10}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)
            tx (create-tx ctx)]
        (try
          (fact "document must still be persisted after restart"
            (select-first tx :order 0) => truthy)
          (fact "restored document must not carry an internal :unique-key attribute"
            (contains? (last (select-first tx :order 0)) :unique-key) => false)
          (finally
            (stop-evictor! ctx :order)))))))

;; ---------- 11. Deleting a collection with pending writes ----------

(facts "delete-coll is ordered after pending writes and does not resurrect data"
  (with-temp-db
    (fn [db-path]
      (let [evictor (rocksdb/create :db-path db-path)
            ;; long delay so writes are still queued when delete-collection runs
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 500}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)
            proxy (-> @ctx :order :evictor)
            tx (create-tx ctx)]
        (try
          (gtid-dosync
           (doseq [r (range 100)]
             (insert tx :order r {:run r})))
          (delete-collection ctx :order)
          (finally
            (rocksdb/stop-evictors! [proxy]))))
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:order {:unique true :indexes [] :evictor evictor :evictor-delay 10}}
            ctx (create-context meta-model)
            _ (start-coll ctx :order)
            tx (create-tx ctx)]
        (try
          (fact "collection must be empty after restart"
            (count (select tx :order >= 0)) => 0)
          (finally
            (stop-evictor! ctx :order)))))))
