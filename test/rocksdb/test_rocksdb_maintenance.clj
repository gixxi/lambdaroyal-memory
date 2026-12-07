(ns rocksdb.test-rocksdb-maintenance
  (:require [midje.sweet :refer :all]
            [lambdaroyal.memory.eviction.rocksdb-maintenance :as maint]
            [lambdaroyal.memory.eviction.rocksdb :as rocksdb]
            [lambdaroyal.memory.eviction.core :as evict]
            [lambdaroyal.memory.core.context :refer :all]
            [lambdaroyal.memory.core.tx :refer :all])
  (:import [lambdaroyal.memory.core ConstraintException]
           [org.apache.log4j BasicConfigurator]))

(BasicConfigurator/configure)

(defn delete-dir [path]
  (let [f (java.io.File. path)]
    (when (.exists f)
      (doseq [child (reverse (file-seq f))]
        (.delete child)))))

(defn with-temp-db [f]
  (let [dir (java.nio.file.Files/createTempDirectory
             "rocksdb-maint-test" (into-array java.nio.file.attribute.FileAttribute []))
        db-path (.toString dir)]
    (try
      (f db-path)
      (finally
        (delete-dir db-path)))))

;; ---------- 1. Direct CRUD ----------

(facts "direct CRUD operations"
  (with-temp-db
    (fn [db-path]
      (let [db (maint/open-db db-path)]
        (try
          (maint/put-record! db :order 1 {:type :gaga :amount 100})
          (maint/put-record! db :order 2 {:type :gogo :amount 200})
          (maint/put-record! db :order 3 {:type :gugu :amount 300})

          (fact "get-record returns inserted document"
            (:type (maint/get-record db :order 1)) => :gaga)

          (fact "get-record returns nil for missing key"
            (maint/get-record db :order 999) => nil)

          (fact "count-records returns correct count"
            (maint/count-records db :order) => 3)

          ;; overwrite
          (maint/put-record! db :order 1 {:type :updated :amount 150})
          (fact "overwrite updates the document"
            (:type (maint/get-record db :order 1)) => :updated)

          ;; delete
          (maint/delete-record! db :order 2)
          (fact "delete removes the record"
            (maint/get-record db :order 2) => nil)
          (fact "count after delete"
            (maint/count-records db :order) => 2)

          (finally
            (maint/close-db db)))))))

;; ---------- 2. scan and list-keys ----------

(facts "scan and list-keys"
  (with-temp-db
    (fn [db-path]
      (let [db (maint/open-db db-path)]
        (try
          (maint/put-record! db :items 1 {:name "Widget"})
          (maint/put-record! db :items 2 {:name "Gadget"})
          (maint/put-record! db :items 3 {:name "Thingamajig"})

          (fact "list-keys returns all keys"
            (set (maint/list-keys db :items)) => #{1 2 3})

          (fact "scan returns all records as [key value] pairs"
            (count (maint/scan db :items)) => 3)

          (fact "scan records contain correct data"
            (let [records (into {} (maint/scan db :items))]
              (:name (get records 2)) => "Gadget"))

          (fact "list-collections shows the collection"
            (maint/list-collections db) => (contains "items"))

          (fact "count-records on non-existent collection returns 0"
            (maint/count-records db :nonexistent) => 0)

          (fact "list-keys on non-existent collection returns empty"
            (maint/list-keys db :nonexistent) => [])

          (finally
            (maint/close-db db)))))))

;; ---------- 3. find-orphans ----------

(facts "find-orphans detects broken FK references"
  (with-temp-db
    (fn [db-path]
      (let [db (maint/open-db db-path)]
        (try
          ;; set up parent collection
          (maint/put-record! db :customer 1 {:name "Alice"})
          (maint/put-record! db :customer 2 {:name "Bob"})

          ;; set up child collection with some orphaned references
          (maint/put-record! db :order 10 {:customer-id 1 :item "Widget"})
          (maint/put-record! db :order 11 {:customer-id 2 :item "Gadget"})
          (maint/put-record! db :order 12 {:customer-id 999 :item "Orphan 1"})
          (maint/put-record! db :order 13 {:customer-id 1001 :item "Orphan 2"})
          (maint/put-record! db :order 14 {:item "No FK"})

          (let [orphans (maint/find-orphans db :order :customer-id :customer)]
            (fact "finds exactly the 2 orphaned records"
              (count orphans) => 2)
            (fact "orphan keys are correct"
              (set (map first orphans)) => #{12 13}))

          (finally
            (maint/close-db db)))))))

;; ---------- 4. delete-orphans! ----------

(facts "delete-orphans! removes broken FK references"
  (with-temp-db
    (fn [db-path]
      (let [db (maint/open-db db-path)]
        (try
          (maint/put-record! db :customer 1 {:name "Alice"})
          (maint/put-record! db :order 10 {:customer-id 1 :item "Valid"})
          (maint/put-record! db :order 11 {:customer-id 999 :item "Orphan"})
          (maint/put-record! db :order 12 {:customer-id 1000 :item "Orphan 2"})

          (fact "delete-orphans! returns count of deleted"
            (maint/delete-orphans! db :order :customer-id :customer) => 2)

          (fact "orphans are gone"
            (maint/get-record db :order 11) => nil)

          (fact "valid records remain"
            (maint/get-record db :order 10) => truthy)

          (fact "total count is correct"
            (maint/count-records db :order) => 1)

          (finally
            (maint/close-db db)))))))

;; ---------- 5. fix-orphans! ----------

(facts "fix-orphans! repairs broken FK references"
  (with-temp-db
    (fn [db-path]
      (let [db (maint/open-db db-path)]
        (try
          (maint/put-record! db :customer 1 {:name "Alice"})
          (maint/put-record! db :order 10 {:customer-id 999 :item "Orphan"})

          ;; fix by nullifying FK
          (fact "fix-orphans! returns count of fixed"
            (maint/fix-orphans! db :order :customer-id :customer nil) => 1)

          (fact "FK is set to nil"
            (:customer-id (maint/get-record db :order 10)) => nil)

          ;; set up another orphan and fix with a function
          (maint/put-record! db :order 11 {:customer-id 888 :item "Orphan 2"})
          (maint/fix-orphans! db :order :customer-id :customer (constantly 1))

          (fact "FK is fixed to the value returned by the function"
            (:customer-id (maint/get-record db :order 11)) => 1)

          (finally
            (maint/close-db db)))))))

;; ---------- 6. delete-collection! ----------

(facts "delete-collection! drops entire column family"
  (with-temp-db
    (fn [db-path]
      (let [db (maint/open-db db-path)]
        (try
          (maint/put-record! db :temp 1 {:data "foo"})
          (maint/put-record! db :temp 2 {:data "bar"})
          (fact "collection exists before delete"
            (maint/count-records db :temp) => 2)

          (maint/delete-collection! db :temp)

          (fact "collection is gone after delete"
            (maint/count-records db :temp) => 0)
          (fact "collection no longer listed"
            (maint/list-collections db) =not=> (contains "temp"))

          (finally
            (maint/close-db db)))))))

;; ---------- 7. Integration: fix then start context ----------

(facts "integration: fix orphans then start context successfully"
  (with-temp-db
    (fn [db-path]
      ;; Step 1: seed data directly via maintenance, including a broken FK reference
      (let [db (maint/open-db db-path)]
        (try
          (maint/put-record! db :type 1 {:name "Standard"})
          (maint/put-record! db :order 1 {:type 1 :desc "Valid order"})
          (maint/put-record! db :order 2 {:type 999 :desc "Broken FK!"})
          (finally
            (maint/close-db db))))

      ;; Step 2: try to start context -- should fail due to FK violation
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:type {:unique true :indexes [] :evictor evictor :evictor-delay 100}
                        :order {:unique true :indexes [] :evictor evictor :evictor-delay 100
                                :foreign-key-constraints [{:name :type
                                                           :foreign-coll :type
                                                           :foreign-key :type}]}}
            ctx (create-context meta-model)]
        (fact "context startup fails with broken FK"
          (try
            @(.start (-> @ctx :type :evictor) ctx [(:type @ctx) (:order @ctx)])
            false
            (catch Exception e true)) => true)
        (rocksdb/stop-context! ctx))

      ;; Step 3: fix the orphan via maintenance
      (let [db (maint/open-db db-path)]
        (try
          (let [orphans (maint/find-orphans db :order :type :type)]
            (fact "maintenance finds the orphan"
              (count orphans) => 1)
            (fact "orphan has the broken FK"
              (-> orphans first last :type) => 999))
          (maint/delete-orphans! db :order :type :type)
          (finally
            (maint/close-db db))))

      ;; Step 4: start context again -- should succeed now
      (let [evictor (rocksdb/create :db-path db-path)
            meta-model {:type {:unique true :indexes [] :evictor evictor :evictor-delay 100}
                        :order {:unique true :indexes [] :evictor evictor :evictor-delay 100
                                :foreign-key-constraints [{:name :type
                                                           :foreign-coll :type
                                                           :foreign-key :type}]}}
            ctx (create-context meta-model)
            _ @(.start (-> @ctx :type :evictor) ctx [(:type @ctx) (:order @ctx)])
            tx (create-tx ctx)]
        (try
          (fact "context starts successfully after fix"
            (create-tx ctx) => truthy)
          (fact "valid order is present"
            (select-first tx :order 1) => truthy)
          (fact "orphaned order is gone"
            (select-first tx :order 2) => falsey)
          (fact "type collection is intact"
            (select-first tx :type 1) => truthy)
          (finally
            (rocksdb/stop-context! ctx)))))))

;; ---------- bulk access of the channel (migrations, probes) ----------

(facts "bulk-put!, reset-collection!, read-record on a channel that is not started"
  (with-temp-db
    (fn [db-path]
      (let [ch (rocksdb/create :db-path db-path)]
        (try
          (fact "bulk-put! writes in batches, strips internal keys"
            (rocksdb/bulk-put! ch :order (map (fn [i] [i {:i i :_rev "x" :vlicCalculated 1}]) (range 2500)) {:batch-size 1000}) => 2500
            (rocksdb/read-record ch :order 7) => {:i 7})
          (rocksdb/reset-collection! ch :order)
          (fact "reset-collection! empties the collection"
            (rocksdb/read-record ch :order 7) => nil)
          (rocksdb/bulk-put! ch :order [[1 {:a 1}]])
          (finally (.stop ch))))
      (let [db (maint/open-db db-path)]
        (try
          (fact "visible to a later reader" (maint/get-record db :order 1) => {:a 1})
          (finally (maint/close-db db)))))))
