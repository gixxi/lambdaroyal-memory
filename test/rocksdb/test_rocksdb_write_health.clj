(ns rocksdb.test-rocksdb-write-health
  "write errors, health, probe and reopen of the RocksDB channel, and the write guard of the tx layer"
  (:require [midje.sweet :refer :all]
            [lambdaroyal.memory.eviction.rocksdb :as rocksdb]
            [lambdaroyal.memory.eviction.core :as evict]
            [lambdaroyal.memory.core.context :refer [create-context]]
            [lambdaroyal.memory.core.tx :as tx]))

(defn temp-dir []
  (str (java.nio.file.Files/createTempDirectory "rocks-health" (into-array java.nio.file.attribute.FileAttribute []))))

(facts "a write the database refuses is recorded, not only logged"
  (let [errors (atom [])
        ch (rocksdb/create :db-path (temp-dir) :started (atom true) :on-write-error #(swap! errors conj %))]
    (rocksdb/ensure-open! ch)
    (try
      (evict/insert ch :order 1 {:a 1})
      (fact "a good write leaves no error" (rocksdb/write-error ch) => nil (evict/alive? ch) => true)
      ;; nippy refuses to freeze a plain Object - the write fails inside the channel
      (evict/insert ch :order 2 {:a (Object.)})
      (evict/update ch :customer 7 {} {:b (Object.)})
      (let [err (rocksdb/write-error ch)]
        (fact "recorded with count, collections and message" (:count err) => 2 (:colls err) => #{"order" "customer"}
              (:message err) => #"update customer/7 failed")
        (fact "the callback got every error" (count @errors) => 2)
        (fact "not alive while writes are lost" (evict/alive? ch) => false))
      (evict/insert ch :order 3 {:a 3})
      (fact "a later good write does not clear it - the lost writes need a resync" (:count (rocksdb/write-error ch)) => 2)
      (rocksdb/clear-write-error! ch)
      (fact "cleared after the resync" (rocksdb/write-error ch) => nil (evict/alive? ch) => true)
      (finally (evict/stop ch)))))

(facts "write health, probe write, reopen"
  (let [path (temp-dir)
        ch (rocksdb/create :db-path path :started (atom true))]
    (fact "no health while closed" (rocksdb/write-health ch) => nil)
    (rocksdb/ensure-open! ch)
    (try
      (fact "healthy properties" (rocksdb/write-health ch) => {:background-errors 0 :write-stopped false :delayed-write-rate 0})
      (fact "probe write returns its duration" (rocksdb/probe-write! ch) => #(and (integer? %) (>= % 0)))
      (fact "the probe leaves no record" (rocksdb/read-record ch rocksdb/probe-collection "probe") => nil)
      (evict/insert ch :order 1 {:a 1})
      (rocksdb/reopen! ch)
      (fact "reopen keeps the data and the database writable"
        (rocksdb/read-record ch :order 1) => {:a 1}
        (rocksdb/probe-write! ch) => integer?)
      (finally (evict/stop ch)))))

(facts "write guard of the tx layer: refused writes leave memory untouched, the read-in is not affected"
  (let [ctx (create-context {:order {:unique true :indexes []}})
        tx (tx/create-tx ctx)]
    (dosync (tx/insert tx :order 1 {:a 1}))
    (reset! tx/write-guard (fn [coll] (when (= coll :order) "READ-ONLY: persistence not writable")))
    (try
      (fact "insert refused" (dosync (tx/insert tx :order 2 {:a 2})) => (throws clojure.lang.ExceptionInfo #"READ-ONLY"))
      (fact "alter refused" (dosync (tx/alter-document tx :order (tx/select-first tx :order 1) assoc :a 9)) => (throws clojure.lang.ExceptionInfo #"READ-ONLY"))
      (fact "delete refused" (dosync (tx/delete tx :order 1)) => (throws clojure.lang.ExceptionInfo #"READ-ONLY"))
      (fact "insert-bulk refused" (dosync (tx/insert-bulk tx :order [[3 {:a 3}]])) => (throws clojure.lang.ExceptionInfo #"READ-ONLY"))
      (fact "the ex-data marks it" (try (dosync (tx/insert tx :order 2 {})) (catch clojure.lang.ExceptionInfo e (ex-data e))) => {:write-guard true :coll :order})
      (fact "memory untouched" (map first (tx/select tx :order)) => [1] (:a (last (tx/select-first tx :order 1))) => 1)
      (fact "insert-raw (read-in) still works" (dosync (tx/insert-raw tx :order 5 {:a 5})) => truthy)
      (reset! tx/write-guard (fn [_] {:message "READ-ONLY" :data {:code 503}}))
      (fact "a map from the guard: message, and its data merged into the ex-data"
            (try (dosync (tx/insert tx :order 2 {})) (catch clojure.lang.ExceptionInfo e [(.getMessage e) (ex-data e)]))
            => ["READ-ONLY" {:code 503 :write-guard true :coll :order}])
      (finally (reset! tx/write-guard nil))))
  (fact "without guard everything writes" @tx/write-guard => nil))
