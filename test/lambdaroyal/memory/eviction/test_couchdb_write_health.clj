(ns lambdaroyal.memory.eviction.test-couchdb-write-health
  "write errors, probe write and sync-collection! of the CouchDB channel. Needs env COUCHDB_URL - skipped otherwise."
  (:require [midje.sweet :refer :all]
            [lambdaroyal.memory.eviction.couchdb :as couchdb]
            [lambdaroyal.memory.eviction.core :as evict]
            [clj-http.client :as client]
            [cheshire.core :as json]))

(def url (System/getenv "COUCHDB_URL"))

(defn- db [prefix coll] (str url "/" prefix "_" coll))
(defn- doc [prefix coll id] (let [r (client/get (str (db prefix coll) "/" id) {:throw-exceptions false})]
                              (when (= 200 (:status r)) (json/parse-string (:body r) true))))

(if-not url
  (println "COUCHDB_URL not set - CouchDB write health tests skipped")
  (let [prefix (str "wh" (System/currentTimeMillis))
        errors (atom [])
        ch (couchdb/create :url url :prefix prefix :started (atom true) :on-write-error #(swap! errors conj %))
        ;; same channel (shared atoms) towards a port nobody listens on - stands for CouchDB down
        down (assoc ch :url "http://127.0.0.1:1")]
    (try
      (facts "refused writes are recorded"
        (evict/insert ch :order 1 {:a 1})
        (fact "a good write leaves no error" (evict/write-error ch) => nil (evict/alive? ch) => true (:a (doc prefix "order" 1)) => 1)
        (evict/delete ch :order 4711 {:never "persisted"})
        (fact "deleting a document that was never persisted is no lost write" (evict/write-error ch) => nil)
        (evict/update down :order 1 {:a 1} {:a 2})
        (evict/insert down :customer 7 {:b 1})
        (let [err (evict/write-error ch)]
          (fact "recorded with count, collections and message" (:count err) => 2 (:colls err) => #{"order" "customer"}
                (:message err) => #"put customer/7 failed")
          (fact "the callback got every error" (count @errors) => 2)
          (fact "not alive while writes are lost" (evict/alive? ch) => false)))

      (facts "probe write"
        (fact "works, also repeatedly (revision of the probe document)" (couchdb/probe-write! ch 5000) => integer? (couchdb/probe-write! ch 5000) => integer?)
        (fact "fails fast when CouchDB is down" (couchdb/probe-write! down 2000) => (throws Exception)))

      (facts "sync-collection! writes only what differs"
        ;; CouchDB: order 1 {:a 1} (the update to 2 got lost), plus a document memory does not have
        (client/put (str (db prefix "order") "/9") {:body (json/generate-string {:unique-key 9 :x 1}) :content-type :json})
        (let [memory [[1 {:a 2}] [2 {:b 2 :kw :k :nested {:n [1 2.5 "s"]}}] [3 {:c 3}]]]
          (evict/insert ch :order 3 {:c 3})
          (fact "first sync: order 1 changed, 2 missing, 9 extra, 3 equal"
                (couchdb/sync-collection! ch :order memory) => {:checked 3 :written 2 :deleted 1})
          (fact "CouchDB equals memory" (:a (doc prefix "order" 1)) => 2 (:b (doc prefix "order" 2)) => 2 (doc prefix "order" 9) => nil)
          (fact "second sync writes nothing (keyword and nested values compare as stored)"
                (couchdb/sync-collection! ch :order memory) => {:checked 3 :written 0 :deleted 0})
          (evict/clear-write-error! ch)
          (evict/update ch :order 2 {} {:b 3})
          (fact "the channel knows the new revisions - a later update goes through without error"
                (:b (doc prefix "order" 2)) => 3 (evict/write-error ch) => nil)))
      (finally
        (doseq [c ["order" "customer" "__probe"]] (client/delete (db prefix c) {:throw-exceptions false}))))))
