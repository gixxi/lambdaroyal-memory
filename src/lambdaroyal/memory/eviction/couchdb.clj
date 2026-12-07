(ns ^{:doc "An Eviction Channel that uses a Couch DB server to load persistent data and to backup all transaction to. The couch db server
is supposed to run on http://localhost:5984 or as per JVM System Parameter -Dcouchdb.url or individually configured per eviction channel instance"} 
    lambdaroyal.memory.eviction.couchdb
  (:require [lambdaroyal.memory.eviction.core :as evict]
            [lambdaroyal.memory.core.context :refer :all]
            [lambdaroyal.memory.core.tx :refer :all]
            [lambdaroyal.memory.helper :refer :all]
            [com.ashafa.clutch :as clutch]
            [com.ashafa.clutch.utils :as utils]
            [clojure.string :as str]
            [clojure.java.io :as io]
            [clojure.tools.logging :as log]
            [clj-http.client :as client]
            [cheshire.core :as json]
            [clojure.set :refer [union]])
  (:use com.ashafa.clutch.http-client)
  (:import [java.net ConnectException]))

(def flush-idx (atom (- (System/currentTimeMillis) (.getTime (.parse (java.text.SimpleDateFormat. "ddMMyyyy") "11092019")))))
(def verbose (atom false))

;; change this to true for testing purposes
(def read-only (atom false))
(def avoid-read-in-collections (atom #{}))

(def flush-log-format "FL %3s %3s %12d | %30s %-20s %s")
(defn- log-try [method collection id rev]
  (if @verbose
    (let [flush-idx' (swap! flush-idx inc)]
      (log/info (format flush-log-format method "TRY" flush-idx' (name collection) id (or rev "")))
      flush-idx')))

(format "g%-12s" "foo")

(defn- log-result [flush-idx' ok method collection id rev]
  (if @verbose
    (log/info (format flush-log-format method (if ok "OK" "NOK") flush-idx' (name collection) id (or rev "")))))

(defn- check-couchdb-connection [url]
  (let [_ (log/info (format "try to access couchdb server using url %s" url))
        _ (if (-> read-only deref true?) (log/info "CouchDB evictor works in READ-ONLY MODE. THIS IS NOT THE PRODUCTION MODE"))
        e (format "Cannot access Couch DB server on %s. Did you start it (probably by sudo /usr/local/etc/init.d/couchdb start" url)]
    (try
      (if-not 
          (= "Welcome" (:couchdb (clutch/couchdb-info url)))
        (throw (IllegalArgumentException. e)))
      (catch ConnectException ex 
        (throw (IllegalStateException. e ex))))))

(defn get-database-url [url db-name]
  (utils/url (utils/url url) db-name))

(defn get-database-url-by-channel [channel coll-name]
  (let [db-name (if (keyword? coll-name) (name coll-name) (str coll-name))
        db-name (if (.prefix channel) (str (.prefix channel) "_" db-name) db-name)]
    (get-database-url (.url channel) db-name)))

(defn- get-database [channel coll-name]
  (let [db-name (if (keyword? coll-name) (name coll-name) (str coll-name))
        db-name (if (.prefix channel) (str (.prefix channel) "_" db-name) db-name)]
    (clutch/get-database (get-database-url (.url channel) db-name))))

(defn- with-transport-retry
  "calls [f], retrying transport errors (java.io.IOException: a dead pooled connection after a network blip -
  NoHttpResponseException, connection reset/refused) up to 3 times with a short backoff (0.25s, 0.5s, 0.75s), so that a
  blip does not lose the write. HTTP errors (ExceptionInfo) are not retried here."
  [f]
  (loop [i 0]
    (let [r (try {:ok (f)}
                 (catch java.io.IOException e
                   (if (< i 3) {:retry e} (throw e))))]
      (if (contains? r :ok)
        (:ok r)
        (do (log/warn (format "CouchDB transport error, retry %d: %s" (inc i) (.getMessage ^Exception (:retry r))))
            (Thread/sleep (* 250 (inc i)))
            (recur (inc i)))))))

(defn- is-update-conflict [e]
  (and (instance? clojure.lang.ExceptionInfo e) 
       (if-let [body (-> e ex-data :body)]
         (boolean (re-find #"update conflict" body)))))

(defn- put-document 
  "inserts a document to the couchdb instance referenced by the CouchEvictionChannel [channel]. if a version conflict occurs then this function trys again"
  [channel coll-name unique-key user-value]
  (let [;; 2022-08-31 BIG BUG _realized sneaked into the evictor, rendering certain PUTS without result, we not realizing this
        user-value (apply dissoc
                          user-value
                          (filter #(.startsWith (name %) "_") (keys user-value)))]
    (let [rev-key [coll-name unique-key]
          rev (get @(:revs channel) rev-key)
          doc (assoc user-value :_id (str unique-key) :unique-key unique-key)
          doc (if rev (assoc doc :_rev rev) doc)



          put (fn [doc] 
                (let [flush-idx' (log-try "PUT" coll-name unique-key (:_rev doc))]
                  (try
                    (let [result (with-transport-retry #(clutch/put-document (get-database channel coll-name) doc))]
                      (do 
                        (swap! (.revs channel) assoc rev-key (:_rev result))
                        (log-result flush-idx' true "PUT" coll-name unique-key (:_rev doc))
                        true))
                    (catch Exception e
                      (if (is-update-conflict e) 
                        false
                        (do
                          (log-result flush-idx' false "PUT" coll-name unique-key (:_rev doc))
                          (throw e)))))))]
      (try
        (loop [doc doc retries 0]
          (if-not (put doc)
            (if (>= retries 10)
              (evict/record-write-error! channel :put coll-name unique-key
                                         (IllegalStateException. (format "giving up after %d update conflicts" retries)))
              (let [existing (with-transport-retry #(clutch/get-document (get-database channel coll-name) (str unique-key)))
                    doc (assoc doc :_rev (:_rev existing))]
                (log/warn (format "update conflict on %s. try again (retry %d)." doc (inc retries)))
                (recur doc (inc retries))))))
        (catch Exception e
          (evict/record-write-error! channel :put coll-name unique-key e))))))

(defn- delete-document 
  "deletes a document from the couchdb"
  [channel coll-name unique-key]
  (let [delete (fn [document]
                 (let [flush-idx' (log-try "DEL" coll-name unique-key (:_rev document))]
                   (try
                     (do
                       (with-transport-retry #(clutch/delete-document (get-database channel coll-name) document))
                       (swap! (.revs channel) dissoc [coll-name unique-key])
                       (log-result flush-idx' true "DEL" coll-name unique-key (:_rev document))
                       true)
                     (catch Exception e
                       (if (is-update-conflict e) 
                         false
                         (do
                           (log-result flush-idx' false "PUT" coll-name unique-key (:_rev document))
                           (throw e)))))))]
    (try
      (loop [existing (with-transport-retry #(clutch/get-document (get-database channel coll-name) (str unique-key)))]
        ;; nil: never persisted / already gone - nothing to delete
        (when (and existing (not (delete existing)))
          (recur (with-transport-retry #(clutch/get-document (get-database channel coll-name) (str unique-key))))))
      (catch Exception e
        (evict/record-write-error! channel :delete coll-name unique-key e)))))

(defn- delete-coll
  "deletes a document db from the couchdb"
  [channel coll-name]
  (try
    (do
      (clutch/delete-database
       (get-database channel coll-name)))
    (catch Exception e
      (evict/record-write-error! channel :delete-coll coll-name "*" e))))

;; write-error: see lambdaroyal.memory.eviction.core/record-write-error! - writes CouchDB refused (eviction is asynchronous,
;; memory the source of truth; the application re-synchronizes the collections, see sync-collection!)
(defrecord CouchEvictionChannel [url prefix revs ^clojure.lang.Atom started ^clojure.lang.Atom write-error on-write-error]
  evict/EvictionChannel
  (start [this ctx colls]
    (future
      ;;order them by referential integrity constraints
      (let [colls (if (> (count colls) 1) 
                    (dependency-model-ordered colls)
                    (map :name colls))]
        (do
          (println (format "collection order %s" (apply str (interpose " -> " colls))))
          (log-info-timed 
           "read-in collections"
           (doall 
            (map
             #(let [_ (print (format "read in collection %s ... " %))
                    db (get-database this %)
                    docs (if-not (contains? @avoid-read-in-collections (keyword %)) (clutch/all-documents db {:include_docs true}) [])
                    tx (create-tx ctx :force true)]
                (doseq [doc docs]
                  (let [existing (:doc doc)                         
                        user-scope-tuple (dosync
                                          (insert-raw tx % (:unique-key existing) existing))]
                    (swap! (.revs this) assoc [% (first user-scope-tuple)] (:_rev existing))))
                (println (format "contains %d documents" (count docs))))
             colls)))
          (reset! (.started this) true)))))
  (started? [this] @(.started this))
  (stopped? [this] nil)
  (insert [this coll-name unique-key user-value]
    (if (and @(.started this) (-> read-only deref false?))
      (put-document this coll-name unique-key (dissoc user-value :vlicCalculated))))
  (update [this coll-name unique-key old-user-value new-user-value]
    (if (and @(.started this) (-> read-only deref false?))
      (put-document this coll-name unique-key (dissoc new-user-value :vlicCalculated))))
  (delete [this coll-name unique-key old-user-value]
    (if (and @(.started this) (-> read-only deref false?))
      (delete-document this coll-name unique-key)))
  (delete-coll [this coll-name]    
    (if (and @(.started this) (-> read-only deref false?))
      (delete-coll this coll-name)))
  evict/EvictionChannelHeartbeat
  ;; not alive while a write failed and the collections were not re-synchronized yet
  (alive? [this] (try
                   (do
                     (check-couchdb-connection (.url this))
                     (nil? @(.write-error this)))
                   (catch Exception e false))))

(defn create 
  "provide custom url by calling this function with varargs :url \"https://username:password@account.cloudant.com\"
  :on-write-error - fn [write-error] called on every write CouchDB refuses (see lambdaroyal.memory.eviction.core/write-error)"
  [& args]
  (let [args (if args (apply hash-map args) {})
        {:keys [url prefix] :or {url (or (System/getenv "couchdb.url") "http://localhost:5984")}} args
        _ (check-couchdb-connection url)]
    (CouchEvictionChannel. url prefix (atom {}) (or (:started args) (atom false)) (atom nil) (:on-write-error args))))

(defn schedule-compaction [eviction-channel ctx]
  (let [next-midnight (fn []
                        (let [next-midnight (.plusDays (.atStartOfDay (java.time.LocalDate/now)) 1)
                              instant (.toInstant (.atZone next-midnight (java.time.ZoneId/systemDefault)))]
                          (java.util.Date/from instant)))
        compaction-fn (fn [coll]
                        (let [coll-name (:name coll)
                              url (str (get-database-url-by-channel eviction-channel coll-name) "/_compact")]
                          ;; Send form params as a json encoded body (POST or PUT)
                          (client/post url {:form-params {} :content-type :json})))]
    (future
      (loop [next (System/currentTimeMillis)]
        (if (.started? eviction-channel)
          (do
            (Thread/sleep 1000)
            (recur
             (if (<= next (System/currentTimeMillis))
               (do
                 (try
                   (doseq [coll (vals @ctx)]
                     (compaction-fn coll))
                   (catch Throwable t (log/error t)))
                 (let [next (next-midnight)
                       _ (log/info (format "schedule next compaction for %s" next))]
                   (.getTime next)))
               next))))))))

















;; ---- Write health (for heartbeats / circuit breakers) ----

(def probe-collection "database <prefix>___probe of the write probe - not a collection of the context, never read in" "__probe")

(defn- db-url-str [channel coll-name] (str (get-database-url-by-channel channel coll-name)))

(defn- http-opts [timeout-ms] {:throw-exceptions false :conn-timeout timeout-ms :socket-timeout timeout-ms})

(defn- ok-or-throw [res what]
  (when-not (<= 200 (:status res) 299)
    (throw (ex-info (format "CouchDB %s: HTTP %s %s" what (:status res) (some-> (:body res) str (subs 0 (min 200 (count (str (:body res))))))) {:status (:status res)})))
  res)

(defn probe-write!
  "writes the probe document synchronously (bounded by [timeout-ms] per request) - out of band, next to the asynchronous
  eviction. Creates the probe database if needed. Throws if CouchDB refuses or does not answer in time. Returns the millis."
  [channel timeout-ms]
  (let [t0 (System/currentTimeMillis)
        db (db-url-str channel probe-collection)
        doc-url (str db "/probe")
        opts (http-opts timeout-ms)
        cur (client/get doc-url opts)
        cur (if (= 404 (:status cur))
              (let [c (client/put db opts)]
                (when-not (contains? #{201 202 412} (:status c)) (ok-or-throw c "create probe database"))
                (client/get doc-url opts))
              cur)
        rev (when (= 200 (:status cur)) (second (re-find #"\"_rev\"\s*:\s*\"([^\"]+)\"" (:body cur))))]
    (when-not (contains? #{200 404} (:status cur)) (ok-or-throw cur "read probe"))
    (ok-or-throw (client/put doc-url (assoc opts :content-type :json
                                            :body (str "{\"ts\":" t0 (when rev (str ",\"_rev\":\"" rev "\"")) "}")))
                 "write probe")
    (- (System/currentTimeMillis) t0)))

(defn- stored-shape
  "[value] as CouchDB stores it for key [k] - the document put-document writes, through JSON and back (no _rev)"
  [k value]
  (let [v (apply dissoc value :vlicCalculated (filter #(.startsWith (name %) "_") (keys value)))]
    (json/parse-string (json/generate-string (assoc v :_id (str k) :unique-key k)) true)))

(defn sync-collection!
  "makes database of collection [coll-name] equal to [records] (seq of [key value], e.g. memory), writing only what differs:
  documents missing or different are put, documents not in [records] deleted (_bulk_docs, batches of [batch-size]).
  Non-destructive and cheap after a short outage. Updates the channel's revisions. Each request bounded by [timeout-ms].
  Throws if CouchDB refuses a document. Returns {:checked n :written n :deleted n}."
  [channel coll-name records & [{:keys [batch-size timeout-ms] :or {batch-size 1000 timeout-ms 60000}}]]
  (let [db (db-url-str channel coll-name)
        opts (http-opts timeout-ms)
        _ (let [c (client/put db opts)] (when-not (contains? #{201 202 412} (:status c)) (ok-or-throw c (str "create database of " coll-name))))
        ;; stored documents, paged by _id
        stored (loop [acc {} start nil]
                 (let [res (ok-or-throw (client/get (str db "/_all_docs")
                                                    (assoc opts :query-params (cond-> {"include_docs" "true" "limit" (str (inc batch-size))}
                                                                                start (assoc "startkey" (json/generate-string start)))))
                                        "read all docs")
                       rows (:rows (json/parse-string (:body res) true))
                       page (take batch-size rows)
                       acc (into acc (map (fn [r] [(:id r) (:doc r)])) (remove #(.startsWith (str (:id %)) "_design/") page))]
                   (if (> (count rows) batch-size) (recur acc (:id (last rows))) acc)))
        wanted (into {} (map (fn [[k v]] [(str k) [k v]])) records)
        puts (keep (fn [[id [k v]]]
                     (let [have (get stored id)
                           want (stored-shape k v)]
                       (when (not= want (dissoc have :_rev))
                         [k (cond-> want (:_rev have) (assoc :_rev (:_rev have)))])))
                   wanted)
        dels (for [[id doc] stored :when (not (contains? wanted id))]
               [(:unique-key doc id) {:_id id :_rev (:_rev doc) :_deleted true}])
        coll (if (keyword? coll-name) coll-name (keyword (str coll-name)))]
    (doseq [chunk (partition-all batch-size (concat puts dels))]
      (let [res (ok-or-throw (client/post (str db "/_bulk_docs")
                                          (assoc opts :content-type :json :body (json/generate-string {:docs (map second chunk)})))
                             "bulk write")
            results (json/parse-string (:body res) true)
            failed (filter :error results)]
        (when (seq failed)
          (throw (ex-info (format "CouchDB sync of %s: %s of %s docs refused, first %s" (name coll) (count failed) (count chunk) (first failed))
                          {:coll coll :failed (take 10 failed)})))
        (doseq [[[k doc] {:keys [rev]}] (map vector chunk results)]
          (if (:_deleted doc)
            (swap! (.revs channel) dissoc [coll k])
            (swap! (.revs channel) assoc [coll k] rev)))))
    {:checked (count wanted) :written (count puts) :deleted (count dels)}))
