(ns lambdaroyal.memory.maintenance.test-maintenance-couchdb
  "needs env COUCHDB_URL (http://user:pw@host:port) - skipped otherwise. Uses databases with a random prefix and drops them."
  (:require [midje.sweet :refer :all]
            [lambdaroyal.memory.maintenance :as m]
            [lambdaroyal.memory.maintenance.couchdb :as mc]
            [lambdaroyal.memory.maintenance.scenario :as sc]
            [lambdaroyal.memory.eviction.couchdb :as couchdb]
            [clj-http.client :as http]))

(def url (System/getenv "COUCHDB_URL"))

(defn prefix [] (str "mainttest" (Long/toHexString (System/nanoTime))))

(defn drop-dbs! [p]
  (doseq [c ["customer" "order" "article"]]
    (http/delete (str url "/" p "_" c) {:throw-exceptions false})))

(defn start [p] (sc/try-start (couchdb/create :url url :prefix p)
                              (fn [ctx] (doseq [e (distinct (keep :evictor (vals @ctx)))] (.stop e)))))

(if-not url
  (println "COUCHDB_URL not set - CouchDB maintenance tests skipped")
  (do
    (facts "CouchDB: basic operations, typed keys, masking"
      (let [p (prefix)]
        (try
          (binding [m/*journal* nil]
            (let [s (mc/couchdb-store url p)]
              (fact "the password is never shown"
                (m/store-name s) =not=> (re-pattern (second (re-find #"://[^:]+:([^@]+)@" url)))
                (m/store-name s) => #"\*\*\*")
              (fact "reading a missing collection creates nothing"
                (m/record-count s :article) => 0
                (m/fetch s :article 1) => nil
                (m/collections s) => [])
              (m/create! s :article 17 {:name "numeric" :type :pallet :tags [:a :ns/b]})
              (fact "keywords come back as strings, as the evictor reads them in"
                (m/fetch s :article 17) => {:name "numeric" :type "pallet" :tags ["a" "ns/b"]})
              (fact "17 and \"17\" share the CouchDB _id - the wrong type is refused, not mixed up"
                (m/fetch s :article "17") => (throws clojure.lang.ExceptionInfo #"mind the key type")
                (m/create! s :article "17" {:name "string"}) => (throws clojure.lang.ExceptionInfo #"mind the key type"))
              (m/set-attr! s :article 17 :price 42)
              (m/set-attr! s :article 17 :price 43)
              (fact "updates follow the revision" (:price (m/fetch s :article 17)) => 43)
              (m/unset-attr! s :article 17 :tags)
              (fact "keys / count / scan"
                (m/record-keys s :article {}) => [17]
                (m/record-count s :article) => 1
                (m/summary s) => {"article" 1})
              (m/delete! s :article 17)
              (fact "deleted" (m/fetch s :article 17) => nil (m/record-count s :article) => 0)))
          (finally (drop-dbs! p)))))

    (facts "CouchDB: paging over more than one page"
      (let [p (prefix)]
        (try
          (binding [m/*journal* nil]
            (let [s (mc/couchdb-store url p)]
              (doseq [i (range 1005)] (m/write! s :article i {:i i}))
              (fact (count (m/record-keys s :article {})) => 1005)
              (fact (count (m/find-where s :article :i 1004)) => 1)))
          (finally (drop-dbs! p)))))

    (facts "CouchDB: broken database - the start fails, maintenance repairs it, the start succeeds"
      (doseq [[fix-name fix expected]
              [["create the missing customer" #(m/create! % :customer 99 {:name "restored"}) {10 1 11 99}]
               ["fix-orphans! :unset" #(m/fix-orphans! % :order :customer :customer :unset) {10 1 11 nil}]
               ["delete the broken record" #(m/delete! % :order 11) {10 1}]]]
        (let [p (prefix)]
          (try
            (let [s (mc/couchdb-store url p)]
              (sc/seed-broken! s)
              (let [failed (start p)]
                (fact {:midje/description (str fix-name " - start fails")}
                  (:ok failed) => false
                  (sc/root-message (:error failed)) => #"referrer integrity constraint violated"))
              (binding [m/*journal* nil]
                (fact {:midje/description (str fix-name " - orphans")}
                  (map first (m/find-orphans s :order :customer :customer)) => [11])
                (fix s))
              (let [ok (start p)]
                (fact {:midje/description (str fix-name " - start succeeds")}
                  (:ok ok) => true
                  (:orders ok) => expected)))
            (finally (drop-dbs! p))))))

    (facts "CouchDB: a record the evictor wrote can be changed (revision taken from the server)"
      (let [p (prefix)]
        (try
          (let [ch (couchdb/create :url url :prefix p)
                ctx (lambdaroyal.memory.core.context/create-context (sc/meta-model ch))
                _ @(.start (-> @ctx :customer :evictor) ctx [(:customer @ctx) (:order @ctx)])
                tx (lambdaroyal.memory.core.tx/create-tx ctx)]
            (dosync (lambdaroyal.memory.core.tx/insert tx :customer 5 {:name "via evictor"}))
            (Thread/sleep 1500)
            (doseq [e (distinct (keep :evictor (vals @ctx)))] (.stop e))
            (binding [m/*journal* nil]
              (let [s (mc/couchdb-store url p)]
                (fact (:name (m/fetch s :customer 5)) => "via evictor")
                (m/set-attr! s :customer 5 :name "fixed")
                (fact (:name (m/fetch s :customer 5)) => "fixed"))))
          (finally (drop-dbs! p)))))))
