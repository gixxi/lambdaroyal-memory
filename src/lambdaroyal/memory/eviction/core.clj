(ns ^{:doc "an eviction channel listenes for successful database inserts/updates and deletes and performs some kind of I/O to them. For instance a concrete implementation could write all successful changes to the in-memory database to a external database to create a persistent version that can be imported during application ramp-up. Eviction channels can be configured to follow certain timing constraints like immediate post transaction eviction or cron like eviction, that is forwarding all the changes every x seconds. Invariants are: (1) Eviction is asynchronous to to the actual transaction, (2) Eviction might fail but to not cause the transaction to fail."} 
  lambdaroyal.memory.eviction.core
  (:require [clojure.tools.logging :as log])
  (:refer-clojure :exclude [update])
  (:gen-class))

(def verbose' (atom false))

(defprotocol EvictionChannel
  (start [this ctx colls] "starts the eviction channel by reading in the persistent data into the in-memory db denoted by [ctx]. This function assumes that is eviction channel instance is handling all the collection [colls]. returns a future that can be joined to wait for the database to got warmed up.")
  (started? [this])
  (stop [this] "closes the channel. Further evictions must throw an exception.")
  (stopped? [this] "returns true iff the channel was closed.")
  (insert [this coll-name unique-key user-value] "called when a new value gets inserted into the database.")
  (update [this coll-name unique-key old-user-value new-user-value] "called when an update took place")
  (delete [this coll-name unique-key old-user-value] "called when a delete took place")
  (delete-coll [this coll-name] "call this to delete the respective collection/db at all"))

(defprotocol EvictionChannelHeartbeat
  (alive? [this] "returns true iff the eviction channel is up'n running"))

(defrecord EvictionChannelProxy [queue delay stopped eviction-channel]
  EvictionChannel
  (start [this ctx colls] (.start (.eviction-channel this) ctx colls))
  (started? [this] (.started? (.eviction-channel this)))
  (stop [this] (reset! (.stopped this) true))
  (stopped? [this] (true? @(.stopped this)))
  (insert [this coll-name unique-key user-value]
    (if (-> this .eviction-channel .started?)
      (.add (.queue this) [:insert eviction-channel coll-name unique-key (dissoc user-value :vlicCalculated)])))
  (update [this coll-name unique-key old-user-value new-user-value]
    (if (-> this .eviction-channel .started?)
      (.add (.queue this) [:update eviction-channel coll-name unique-key old-user-value (dissoc new-user-value :vlicCalculated)])))
  (delete [this coll-name unique-key old-user-value]
    (if (-> this .eviction-channel .started?)
      (.add (.queue this) [:delete eviction-channel coll-name unique-key old-user-value])))
  (delete-coll [this coll-name]
    ;; enqueue rather than call directly, so that pending inserts/updates for
    ;; this collection are evicted BEFORE the collection is dropped and do not
    ;; resurrect it afterwards
    (if (-> this .eviction-channel .started?)
      (.add (.queue this) [:delete-coll eviction-channel coll-name]))))

(defn- log-verbose [fn coll key]
  (if (-> verbose' deref true?) 
    (log/info :fn fn :coll coll :key key)))

(defn create-proxy [eviction-channel delay]
  (let [;; 1 while the consumer dispatches a change it already took from the queue (see in-flight)
        busy (java.util.concurrent.atomic.AtomicInteger. 0)
        proxy
        (assoc
         (EvictionChannelProxy. 
          (java.util.concurrent.ConcurrentLinkedQueue.) 
          ;; at least 100 ms pause whenever the queue gets empty
          (or delay 100) 
          (atom false) 
          eviction-channel)
         :busy busy)
        consumer
        (future
          (while (or 
                  (-> proxy stopped? not)
                  (not (.isEmpty (.queue proxy))))
            (if-let [i (do (.set busy 1) (or (.poll (.queue proxy)) (.set busy 0)))]
              (try
                (let [[fn & args] i]
                  (do
                    (let [[_ coll key & _2] args]
                      (log-verbose fn coll key))
                    (cond (= :insert fn)
                          (let [[channel coll key value] args]
                            (.insert channel coll key value))
                          (= :update fn)
                          (let [[channel coll key old new] args]
                            (.update channel coll key old new))
                          (= :delete fn)
                          (let [[channel coll key old-user-value] args]
                            (.delete channel coll key old-user-value))
                          (= :delete-coll fn)
                          (let [[channel coll] args]
                            (.delete-coll channel coll)))))
                (catch Throwable e (log/fatal "failed to dispatch " i " to evitor channel" e))
                (finally (.set busy 0)))
              (Thread/sleep (or delay 100)))))]
    (assoc proxy :consumer consumer)))

(defn pending
  "changes of the proxy not yet done by the eviction channel: the queued ones plus the one being dispatched (an empty queue
  does not mean done - the consumer may still wait for the persistence on the last change it took)"
  [proxy]
  (+ (.size ^java.util.Queue (:queue proxy)) (if-let [^java.util.concurrent.atomic.AtomicInteger b (:busy proxy)] (.get b) 0)))

(defrecord SysoutEvictionChannel [this started]
  EvictionChannel
  (start [this ctx colls] (future nil))
  (started? [this] @(.started this))
  (stopped? [this] nil)
  (insert [this coll-name unique-key user-value]
    (println :insert coll-name unique-key))
  (update [this coll-name unique-key old-user-value new-user-value]
    (println :update coll-name unique-key))
  (delete [this coll-name unique-key old-user-value]
    (println :delete coll-name unique-key old-user-value))
  (delete-coll [this coll-name]
    (println :delete-coll coll-name)))

(defn create-SysoutEvictionChannel []
  (SysoutEvictionChannel. (atom false) (atom true)))

;; ---- write errors (asynchronous eviction: a write the persistence refuses is recorded, not only logged) ----

(defn record-write-error!
  "records a write the persistence of [channel] refused - the channel carries an atom :write-error and optionally a callback
  :on-write-error [write-error]. write-error: {:since :last :count :colls #{coll-name-str} :message}"
  [channel op coll-name unique-key ^Throwable e]
  (let [now (System/currentTimeMillis)
        coll (if (keyword? coll-name) (name coll-name) (str coll-name))
        msg (or (some-> e .getMessage) (str (class e)))
        err (swap! (:write-error channel)
                   (fn [prev] {:since (or (:since prev) now) :last now :count (inc (or (:count prev) 0))
                               :colls (conj (or (:colls prev) #{}) coll)
                               :message (format "%s %s/%s failed: %s" (name op) coll unique-key msg)}))]
    (log/fatal (format "PERSISTENCE WRITE FAILED - %s/%s (%s) - %s writes not persisted since %s"
                       coll unique-key (name op) (:count err) (java.util.Date. (long (:since err)))) e)
    (when-let [f (:on-write-error channel)]
      (try (f err) (catch Throwable t (log/error t "on-write-error callback failed"))))
    err))

(defn write-error
  "nil, or the writes the persistence of [channel] refused since the last clear-write-error!: {:since :last :count :colls :message}"
  [channel]
  (some-> (:write-error channel) deref))

(defn clear-write-error!
  "forgets the refused writes - call it once the affected collections (:colls) were re-synchronized from memory"
  [channel]
  (some-> (:write-error channel) (reset! nil)))
