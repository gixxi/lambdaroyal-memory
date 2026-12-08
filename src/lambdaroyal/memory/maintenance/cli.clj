(ns ^{:doc "Command line for lambdaroyal.memory.maintenance - repairs the persisted data while the system can not start.

  java -cp <app-or-lib.jar> clojure.main -m lambdaroyal.memory.maintenance.cli --help"}
 lambdaroyal.memory.maintenance.cli
  (:require [lambdaroyal.memory.maintenance :as m]
            [lambdaroyal.memory.maintenance.couchdb :as couchdb]
            [lambdaroyal.memory.maintenance.rocksdb :as rocksdb]
            [clojure.tools.cli :refer [parse-opts]]
            [clojure.pprint :refer [pprint]]
            [clojure.string :as string]
            [clojure.java.io :as io])
  (:gen-class))

(def cli-options
  [[nil "--couchdb URL" "CouchDB server, credentials in the URL: http://user:pw@host:5984 (env COUCHDB_URL)"]
   [nil "--prefix PREFIX" "database prefix of the CouchDB collections: <prefix>_<coll>" :default "vlic"]
   [nil "--rocksdb PATH" "RocksDB directory (env ROCKSDB_PATH)"]
   [nil "--journal FILE" "journal every change is appended to (before/after values)" :default "maintenance-journal.edn"]
   ["-y" "--yes" "apply changes without asking"]
   ["-n" "--dry-run" "show what would change, change nothing"]
   [nil "--limit N" "at most N results" :parse-fn #(Long/parseLong %)]
   [nil "--string-key" "KEY is a string even if it looks like a number (17 vs \"17\")"]
   [nil "--fix EDN" "orphans: set the attribute to this value"]
   [nil "--unset" "orphans: remove the attribute"]
   [nil "--delete" "orphans: delete the orphaned records"]
   [nil "--timeout-ms MS" "CouchDB request timeout" :default 10000 :parse-fn #(Long/parseLong %)]
   ["-h" "--help"]])

(def commands
  "  colls                              collections with their number of records
  keys    COLL                       keys of a collection (--limit)
  get     COLL KEY                   a record
  find    COLL ATTR VALUE            records whose ATTR equals the edn VALUE (--limit)
  create  COLL KEY EDN-MAP           create a record, refused if KEY exists
  put     COLL KEY EDN-MAP           create or overwrite a record
  set     COLL KEY ATTR EDN-VALUE    set one attribute
  unset   COLL KEY ATTR              remove one attribute
  delete  COLL KEY                   delete a record
  orphans COLL ATTR TARGET-COLL      records of COLL whose ATTR references a missing key of TARGET-COLL;
                                     with --fix EDN | --unset | --delete they get repaired
  journal [N]                        the last N (default 20) journal entries of this store
  undo    [N]                        revert the last N (default 1) journal entries of this store

  EDN-MAP / EDN-VALUE: edn, e.g. '{:name \"x\" :client 17}' '42' '\"text\"' 'nil' - or @file.edn to read it from a file.
  Mutations show before/after and ask for confirmation unless --yes; --dry-run changes nothing.")

(defn usage [summary]
  (str "Repair the persisted data of lambdaroyal-memory without starting the system: no constraints, no hooks.\n"
       "Needs only the CouchDB server resp. the RocksDB files (not locked by a running system).\n\n"
       "usage: java -cp <jar> clojure.main -m lambdaroyal.memory.maintenance.cli (--couchdb URL [--prefix P] | --rocksdb PATH) [options] COMMAND ARGS\n\n"
       "commands:\n" commands "\n\noptions:\n" summary "\n\n"
       "exit codes: 0 ok, 1 not found / refused / failed, 2 usage"))

(defn- edn-arg [s]
  (m/parse-value (if (.startsWith (str s) "@") (slurp (subs s 1)) s)))

(defn- show [x] (with-out-str (binding [*print-length* nil *print-level* nil] (pprint x))))

(defn- print-change [{:keys [op coll key before after]}]
  (println (format "%s %s %s" (name op) coll (pr-str key)))
  (let [indent #(string/replace (string/trim (show %)) "\n" "\n          ")]
    (println "  before:" (if before (indent before) "-"))
    (println "  after: " (if after (indent after) "-"))))

(defn- confirmed? [options question]
  (or (:yes options)
      (do (print (str question " [y/N] ")) (flush)
          (contains? #{"y" "yes"} (some-> (read-line) string/trim string/lower-case)))))

(defn- mutate
  "computes the change(s) with :dry-run, shows them, asks, applies. [f] takes the opts map."
  [options f]
  (let [preview (f {:dry-run true})
        preview (if (map? preview) [preview] preview)]
    (if (empty? preview)
      (do (println "nothing to change") 0)
      (do
        (doseq [c preview] (print-change c))
        (cond
          (:dry-run options) (do (println (format "dry run - %d change(s) NOT applied" (count preview))) 0)
          (confirmed? options (format "apply %d change(s)?" (count preview)))
          (let [done (f {})
                done (if (map? done) [done] done)]
            (println (format "applied %d change(s), journal %s" (count done) m/*journal*))
            0)
          :else (do (println "not applied") 1))))))

(defn- journal-entries [store]
  (let [f (io/file m/*journal*)]
    (if (.exists f)
      (filter #(= (:store %) (m/store-name store)) (m/read-journal f))
      [])))

(defn- undo-fn [store entries]
  (fn [opts]
    (doall
     (for [{:keys [coll key before after]} (reverse entries)]
       (if before
         (m/put! store coll key before opts)
         (if (m/fetch store coll key)
           (m/delete! store coll key opts)
           {:op :noop :coll coll :key key :before nil :after nil}))))))

(defn- command [store options [cmd & args]]
  (let [k #(m/parse-key % (:string-key options))
        arity! (fn [n] (when (< (count args) n)
                         (throw (ex-info (format "%s needs %d argument(s)" cmd n) {:usage true}))))]
    (case cmd
      "colls" (do (doseq [[c n] (m/summary store)] (println (format "%-40s %8d" c n))) 0)
      "keys" (do (arity! 1) (doseq [x (m/record-keys store (first args) {:limit (:limit options)})] (println (pr-str x))) 0)
      "get" (do (arity! 2)
                (if-let [v (m/fetch store (first args) (k (second args)))]
                  (do (print (show v)) 0)
                  (do (println "not found") 1)))
      "find" (do (arity! 3)
                 (let [[coll attr v] args
                       xs (m/find-where store coll attr (edn-arg v) {:limit (:limit options)})]
                   (doseq [[key value] xs] (println (pr-str key) (pr-str value)))
                   (println (format "%d record(s)" (count xs)))
                   0))
      "create" (do (arity! 3) (let [[coll key v] args] (mutate options #(m/create! store coll (k key) (edn-arg v) %))))
      "put" (do (arity! 3) (let [[coll key v] args] (mutate options #(m/put! store coll (k key) (edn-arg v) %))))
      "set" (do (arity! 4) (let [[coll key attr v] args] (mutate options #(m/set-attr! store coll (k key) attr (edn-arg v) %))))
      "unset" (do (arity! 3) (let [[coll key attr] args] (mutate options #(m/unset-attr! store coll (k key) attr %))))
      "delete" (do (arity! 2) (let [[coll key] args] (mutate options #(m/delete! store coll (k key) %))))
      "orphans" (do (arity! 3)
                    (let [[coll attr target] args
                          fix (cond (:unset options) :unset
                                    (:delete options) :delete
                                    (:fix options) (edn-arg (:fix options)))]
                      (if (nil? fix)
                        (let [xs (m/find-orphans store coll attr target)]
                          (doseq [[key value] xs] (println (pr-str key) (pr-str (get value (m/attr-key attr)))))
                          (println (format "%d orphan(s) in %s.%s -> %s" (count xs) coll (name (m/attr-key attr)) target))
                          0)
                        (mutate options #(m/fix-orphans! store coll attr target fix %)))))
      "journal" (let [n (if (first args) (Long/parseLong (first args)) 20)]
                  (doseq [e (take-last n (journal-entries store))] (println (pr-str e)))
                  0)
      "undo" (let [n (if (first args) (Long/parseLong (first args)) 1)
                   entries (take-last n (remove #(= :undo (:op %)) (journal-entries store)))]
               (if (empty? entries)
                 (do (println "nothing to undo in" m/*journal*) 1)
                 (mutate options (undo-fn store entries))))
      (throw (ex-info (str "unknown command " cmd) {:usage true})))))

(defn open-store [options]
  (let [couch (or (:couchdb options) (when-not (:rocksdb options) (System/getenv "COUCHDB_URL")))
        rocks (or (:rocksdb options) (when-not couch (System/getenv "ROCKSDB_PATH")))]
    (cond
      (and couch rocks) (throw (ex-info "either --couchdb or --rocksdb, not both" {:usage true}))
      couch (couchdb/couchdb-store couch (:prefix options) {:timeout-ms (:timeout-ms options)})
      rocks (rocksdb/rocksdb-store rocks)
      :else (throw (ex-info "--couchdb URL or --rocksdb PATH is required" {:usage true})))))

(defn run
  "runs the CLI with [args], prints to *out*, reads confirmations from *in*. Returns the exit code."
  [args]
  (let [{:keys [options arguments errors summary]} (parse-opts args cli-options)]
    (cond
      (:help options) (do (println (usage summary)) 0)
      errors (do (println (string/join "\n" errors)) (println (usage summary)) 2)
      (empty? arguments) (do (println (usage summary)) 2)
      :else
      (try
        (binding [m/*journal* (:journal options)]
          (let [store (open-store options)]
            (try
              (println (str "# " (m/store-name store)))
              (command store options arguments)
              (finally (m/close! store)))))
        (catch clojure.lang.ExceptionInfo e
          (println "ERROR:" (.getMessage e))
          (if (:usage (ex-data e)) (do (println "see --help") 2) 1))
        (catch Exception e
          (println "ERROR:" (str e))
          1)))))

(defn -main [& args]
  (let [code (run args)]
    (flush)
    (shutdown-agents)
    (System/exit code)))
