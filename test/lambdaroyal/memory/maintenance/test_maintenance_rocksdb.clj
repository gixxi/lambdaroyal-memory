(ns lambdaroyal.memory.maintenance.test-maintenance-rocksdb
  (:require [midje.sweet :refer :all]
            [lambdaroyal.memory.maintenance :as m]
            [lambdaroyal.memory.maintenance.rocksdb :as mr]
            [lambdaroyal.memory.maintenance.scenario :as sc]
            [lambdaroyal.memory.eviction.rocksdb :as rocksdb]))

(defn temp-dir []
  (str (java.nio.file.Files/createTempDirectory "maint-rocks" (into-array java.nio.file.attribute.FileAttribute []))))

(defn temp-file []
  (let [f (java.io.File/createTempFile "maint-journal" ".edn")] (.delete f) (str f)))

(defn rocksdb-maintenance-open-close [p]
  (lambdaroyal.memory.eviction.rocksdb-maintenance/close-db (lambdaroyal.memory.eviction.rocksdb-maintenance/open-db p)))

(defn start [path] (sc/try-start (rocksdb/create :db-path path) rocksdb/stop-context!))

(facts "basic operations, typed keys, journal"
  (let [path (doto (temp-dir) rocksdb-maintenance-open-close)
        journal (temp-file)]
    (binding [m/*journal* journal]
      (m/with-store [s (mr/rocksdb-store path)]
        (m/create! s :article 17 {:name "numeric"})
        (fact "17 and \"17\" are different keys - and \"17\" does not fit a collection with numeric keys"
          (m/fetch s :article "17") => nil
          (m/create! s :article "17" {:name "string"}) => (throws clojure.lang.ExceptionInfo #"does not fit the keys")
          (m/put! s :article "17" {:name "string"}) => (throws clojure.lang.ExceptionInfo #"does not fit the keys"))
        (m/create! s :article 18 {:name "string"})
        (fact "create refuses an existing key"
          (m/create! s :article 17 {:name "again"}) => (throws clojure.lang.ExceptionInfo #"exists already"))
        (m/set-attr! s :article 17 :price 42)
        (m/unset-attr! s :article 17 "name")
        (fact "set / unset attribute" (m/fetch s :article 17) => {:price 42})
        (fact "dry run changes nothing"
          (:applied (m/delete! s :article 17 {:dry-run true})) => false
          (m/fetch s :article 17) => {:price 42})
        (m/delete! s :article 17)
        (fact "deleted" (m/fetch s :article 17) => nil)
        (fact "delete of a missing record is refused"
          (m/delete! s :article 17) => (throws clojure.lang.ExceptionInfo #"not found"))
        (fact "find-where" (map first (m/find-where s :article :name "string")) => [18])
        (fact "summary" (m/summary s) => {"article" 1})
        (fact "journal has before/after of every applied change"
          (map (juxt :op :key) (m/read-journal journal)) => [[:create 17] [:create 18] [:set 17] [:unset 17] [:delete 17]]
          (:before (last (m/read-journal journal))) => {:price 42})))))

(facts "opening refuses a wrong path and a locked database"
  (fact "no directory" (mr/rocksdb-store "/nonexistent/rocks") => (throws clojure.lang.ExceptionInfo #"does not exist"))
  (fact "a directory that is no RocksDB is not turned into an empty one"
    (let [p (temp-dir)]
      (mr/rocksdb-store p) => (throws clojure.lang.ExceptionInfo #"no CURRENT file")
      (.exists (java.io.File. p "CURRENT")) => false))
  (fact "locked by another holder (the system)"
    (let [p (doto (temp-dir) rocksdb-maintenance-open-close)
          held (mr/rocksdb-store p)]
      (try
        (mr/rocksdb-store p) => (throws clojure.lang.ExceptionInfo #"locked by another process")
        (finally (m/close! held))))))

(defn broken-db []
  (let [p (doto (temp-dir) rocksdb-maintenance-open-close)]
    (binding [m/*journal* nil] (m/with-store [s (mr/rocksdb-store p)] (sc/seed-broken! s)))
    p))

(facts "broken database: the start fails, maintenance repairs it, the start succeeds"
  (doseq [[fix-name fix expected-orders]
          [["create the missing customer" #(m/create! % :customer 99 {:name "restored"}) {10 1 11 99}]
           ["re-point the reference" #(m/set-attr! % :order 11 :customer 1) {10 1 11 1}]
           ["remove the reference" #(m/unset-attr! % :order 11 :customer) {10 1 11 nil}]
           ["delete the broken record" #(m/delete! % :order 11) {10 1}]
           ["fix-orphans! :delete" #(m/fix-orphans! % :order :customer :customer :delete) {10 1}]]]
    (let [path (broken-db)
          failed (start path)]
      (fact {:midje/description (str fix-name " - the start fails on the referrer constraint")}
        (:ok failed) => false
        (sc/root-message (:error failed)) => #"referrer integrity constraint violated")
      (binding [m/*journal* nil]
        (m/with-store [s (mr/rocksdb-store path)]
          (fact {:midje/description (str fix-name " - orphans found")}
            (map first (m/find-orphans s :order :customer :customer)) => [11])
          (fix s)
          (fact {:midje/description (str fix-name " - no orphans left")}
            (m/find-orphans s :order :customer :customer) => empty?)))
      (let [ok (start path)]
        (fact {:midje/description (str fix-name " - the start succeeds")}
          (:ok ok) => true
          (:orders ok) => expected-orders)))))

(facts "REPL path: a store on the database a channel holds open"
  (let [path (broken-db)
        channel (rocksdb/create :db-path path)
        ctx (lambdaroyal.memory.core.context/create-context (sc/meta-model channel))
        starting (future (try @(.start (-> @ctx :customer :evictor) ctx [(:customer @ctx) (:order @ctx)]) (catch Throwable e e)))]
    (fact "the start fails and the channel keeps the database (and its lock)"
      (deref starting 30000 :timeout) => #(instance? Throwable %)
      (mr/rocksdb-store path) => (throws clojure.lang.ExceptionInfo #"locked"))
    (binding [m/*journal* nil]
      (m/with-store [s (mr/rocksdb-store-of channel)]
        (m/delete! s :order 11)))
    (fact "closing that store did not close the channel's database"
      @(:db channel) => some?)
    (rocksdb/stop-context! ctx)
    (fact "after the system stopped, the start succeeds"
      (:orders (start path)) => {10 1})))
