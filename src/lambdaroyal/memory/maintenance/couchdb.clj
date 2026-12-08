(ns ^{:doc "MaintenanceStore on the CouchDB persistence (lambdaroyal.memory.eviction.couchdb).
  Collection [coll] is the database <prefix>_<coll>, a record is the document with _id (str key) and the typed key in
  :unique-key - exactly what CouchEvictionChannel writes and reads in. Needs nothing but the CouchDB server.
  Never creates a database as a side effect of reading.

  Caution: write only while the system is stopped (or not started) - a running CouchEvictionChannel keeps revisions in
  memory and overwrites what you changed underneath."}
 lambdaroyal.memory.maintenance.couchdb
  (:require [lambdaroyal.memory.maintenance :as m]
            [clj-http.client :as http]
            [clojure.data.json :as json]
            [clojure.string :as string]
            [clojure.walk :as walk]))

(defn mask-url
  "the url without the password"
  [url]
  (string/replace (str url) #"(://[^:/@]+:)[^@/]*@" "$1***@"))

(defn- enc [s]
  (-> (java.net.URLEncoder/encode (str s) "UTF-8") (string/replace "+" "%20")))

(defn- json-shape
  "keywords (keys and values) as strings incl. namespace - as cheshire, used by the evictor, encodes them"
  [x]
  (walk/postwalk #(if (keyword? %) (subs (str %) 1) %) x))

(defn- req [store method path & [{:keys [body query] :as opts}]]
  (let [res (http/request (merge {:method method
                                  :url (str (string/replace (:url store) #"/+$" "") "/" path)
                                  :throw-exceptions false
                                  :socket-timeout (:timeout-ms store)
                                  :conn-timeout (:timeout-ms store)
                                  :headers {"Accept" "application/json"}}
                                 (when query {:query-params query})
                                 (when body {:body (json/write-str (json-shape body)) :content-type :json})))
        parsed (when-not (string/blank? (:body res)) (json/read-str (:body res) :key-fn keyword))]
    (when (>= (:status res) 500)
      (throw (ex-info (format "CouchDB %s %s failed: %s %s" (name method) path (:status res) (pr-str parsed)) {:status (:status res)})))
    (when (#{401 403} (:status res))
      (throw (ex-info (format "CouchDB refused %s %s: %s - credentials in the URL?" (name method) path (:status res)) {:status (:status res)})))
    {:status (:status res) :body parsed}))

(defn- db-name [store coll]
  (let [c (if (keyword? coll) (name coll) (str coll))]
    (if (:prefix store) (str (:prefix store) "_" c) c)))

(defn- strip [doc]
  (apply dissoc doc (filter #(and (keyword? %) (.startsWith (name %) "_")) (keys doc))))

(defn- user-value [doc]
  (dissoc (strip doc) :unique-key))

(defn- doc-key [doc]
  (if (contains? doc :unique-key) (:unique-key doc) (:_id doc)))

(defn- get-doc [store coll key]
  (let [{:keys [status body]} (req store :get (str (enc (db-name store coll)) "/" (enc (str key))))]
    (when (= 200 status) body)))

(defn- check-key-type!
  "17 and \"17\" share the CouchDB _id \"17\" - refuse to silently treat one as the other"
  [coll key doc]
  (when (and doc (not= (doc-key doc) key))
    (throw (ex-info (format "document %s of collection %s holds the key %s, not %s - mind the key type (--string-key)"
                            (pr-str (:_id doc)) (name coll) (pr-str (doc-key doc)) (pr-str key))
                    {:coll coll :key key :persisted-key (doc-key doc)}))))

(def ^:private page-size 1000)

(defn- docs
  "lazy seq of the documents of [coll], paged, design documents excluded"
  [store coll]
  (let [db (enc (db-name store coll))
        page (fn page [startkey]
               (lazy-seq
                (let [{:keys [status body]} (req store :get (str db "/_all_docs")
                                                 {:query (cond-> {"include_docs" "true" "limit" (str (inc page-size))}
                                                           startkey (assoc "startkey" (json/write-str startkey)))})]
                  (when (= 200 status)
                    (let [rows (:rows body)
                          more? (> (count rows) page-size)
                          rows (take page-size rows)]
                      (concat (map :doc (remove #(.startsWith (str (:id %)) "_design/") rows))
                              (when more? (page (:id (nth (:rows body) page-size))))))))))]
    (page nil)))

(defrecord CouchStore [url prefix timeout-ms]
  m/MaintenanceStore
  (store-name [this] (format "CouchDB %s prefix %s" (mask-url url) (or prefix "-")))
  (collections [this]
    (let [{:keys [body]} (req this :get "_all_dbs")
          p (when prefix (str prefix "_"))]
      (sort (keep #(cond (nil? p) (when-not (.startsWith (str %) "_") %)
                         (.startsWith (str %) p) (subs % (count p)))
                  (remove #(.endsWith (str %) "__probe") body)))))
  (record-count [this coll]
    (let [{:keys [status body]} (req this :get (enc (db-name this coll)))]
      (if (= 200 status) (:doc_count body) 0)))
  (record-keys [this coll {:keys [limit]}]
    (let [ks (map doc-key (docs this coll))] (if limit (take limit ks) ks)))
  (fetch [this coll key]
    (let [doc (get-doc this coll key)]
      (check-key-type! coll key doc)
      (when doc (user-value doc))))
  (scan-records [this coll {:keys [limit where]}]
    (let [xs (map (juxt doc-key user-value) (docs this coll))
          xs (if where (filter (fn [[_ v]] (where v)) xs) xs)]
      (if limit (take limit xs) xs)))
  (write! [this coll key value]
    (let [db (enc (db-name this coll))
          _ (when (= 404 (:status (req this :get db))) (req this :put db))]
      (loop [attempt 1]
        (let [existing (get-doc this coll key)
              _ (check-key-type! coll key existing)
              doc (cond-> (assoc (strip value) :_id (str key) :unique-key key)
                    existing (assoc :_rev (:_rev existing)))
              {:keys [status body]} (req this :put (str db "/" (enc (str key))) {:body doc})]
          (cond
            (#{200 201 202} status) body
            (and (= 409 status) (< attempt 3)) (recur (inc attempt))
            :else (throw (ex-info (format "CouchDB PUT %s/%s failed: %s %s" (name coll) (pr-str key) status (pr-str body)) {:status status})))))))
  (remove! [this coll key]
    (when-let [existing (get-doc this coll key)]
      (check-key-type! coll key existing)
      (let [{:keys [status body]} (req this :delete (str (enc (db-name this coll)) "/" (enc (str key)))
                                       {:query {"rev" (:_rev existing)}})]
        (when-not (#{200 202 404} status)
          (throw (ex-info (format "CouchDB DELETE %s/%s failed: %s %s" (name coll) (pr-str key) status (pr-str body)) {:status status}))))))
  (close! [this] nil))

(defn couchdb-store
  "a store on the CouchDB server [url] (credentials in the url: http://user:pw@host:5984), collections are the databases
  <prefix>_<coll>. Fails fast if the server does not answer within [timeout-ms] (default 10000)."
  [url prefix & [{:keys [timeout-ms] :or {timeout-ms 10000}}]]
  (let [s (->CouchStore (str url) (when-not (string/blank? (str prefix)) (str prefix)) timeout-ms)
        {:keys [status body]} (try (req s :get "")
                                   (catch Exception e
                                     (throw (ex-info (format "CouchDB %s not reachable: %s" (mask-url url) (.getMessage e)) {:url (mask-url url)}))))]
    (when-not (and (= 200 status) (:couchdb body))
      (throw (ex-info (format "%s is no CouchDB server (status %s)" (mask-url url) status) {:url (mask-url url)})))
    s))
