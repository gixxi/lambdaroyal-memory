(ns lambdaroyal.memory.maintenance.scenario
  "the broken-start scenario, independent of the persistence layer: a persisted order references a customer that does not
  exist - the read-in fails on the referrer integrity constraint. Used by the RocksDB and the CouchDB maintenance tests."
  (:require [lambdaroyal.memory.maintenance :as m]
            [lambdaroyal.memory.core.context :refer [create-context]]
            [lambdaroyal.memory.core.tx :refer [create-tx select-first]]))

(defn meta-model [evictor]
  {:customer {:unique true :indexes [] :evictor evictor :evictor-delay 10}
   :order {:unique true :indexes [] :evictor evictor :evictor-delay 10
           :foreign-key-constraints [{:name :customer :foreign-coll :customer :foreign-key :customer}]}})

(defn seed-broken!
  "persists customer 1, order 10 -> customer 1 and the broken order 11 -> customer 99"
  [store]
  (binding [m/*journal* nil]
    (m/put! store :customer 1 {:name "Alice"})
    (m/put! store :order 10 {:customer 1 :item "valid"})
    (m/put! store :order 11 {:customer 99 :item "broken"})))

(defn try-start
  "starts a context on [evictor] like a system does. Returns {:ok true :ctx ctx} or {:ok false :error e}.
  [stop!] (fn [ctx]) releases the persistence afterwards (RocksDB lock)."
  [evictor stop!]
  (let [ctx (create-context (meta-model evictor))]
    (try
      @(.start (-> @ctx :customer :evictor) ctx [(:customer @ctx) (:order @ctx)])
      (let [tx (create-tx ctx)
            res {:ok true
                 :customers (set (map first (lambdaroyal.memory.core.tx/select tx :customer)))
                 :orders (into {} (map (fn [[k v]] [k (:customer v)]) (lambdaroyal.memory.core.tx/select tx :order)))}]
        (stop! ctx)
        res)
      (catch Throwable e
        (stop! ctx)
        {:ok false :error e}))))

(defn root-message [^Throwable e]
  (->> (iterate #(.getCause ^Throwable %) e) (take-while some?) (map #(.getMessage ^Throwable %)) (remove nil?) (clojure.string/join " | ")))
