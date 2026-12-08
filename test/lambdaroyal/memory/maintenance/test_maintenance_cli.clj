(ns lambdaroyal.memory.maintenance.test-maintenance-cli
  (:require [midje.sweet :refer :all]
            [lambdaroyal.memory.maintenance :as m]
            [lambdaroyal.memory.maintenance.cli :as cli]
            [lambdaroyal.memory.maintenance.rocksdb :as mr]
            [lambdaroyal.memory.maintenance.scenario :as sc]
            [lambdaroyal.memory.eviction.rocksdb-maintenance :as rm]
            [lambdaroyal.memory.eviction.rocksdb :as rocksdb]))

(defn temp-dir []
  (str (java.nio.file.Files/createTempDirectory "maint-cli" (into-array java.nio.file.attribute.FileAttribute []))))

(defn cli
  "runs the CLI, answers confirmations with [input]. Returns {:exit :out}"
  [args & [input]]
  (let [exit (atom nil)
        out (with-in-str (or input "")
              (with-out-str (reset! exit (cli/run args))))]
    {:exit @exit :out out}))

(let [db (temp-dir)
      _ (rm/close-db (rm/open-db db))
      _ (binding [m/*journal* nil] (m/with-store [s (mr/rocksdb-store db)] (sc/seed-broken! s)))
      journal (str (temp-dir) "/journal.edn")
      base ["--rocksdb" db "--journal" journal]
      run (fn [args & [input]] (cli (concat base args) input))]

  (facts "usage"
    (cli ["--help"]) => (contains {:exit 0 :out #"commands:"})
    (cli []) => (contains {:exit 2})
    (when-not (or (System/getenv "COUCHDB_URL") (System/getenv "ROCKSDB_PATH"))   ; otherwise the env is the store
      (cli ["colls"]) => (contains {:exit 2 :out #"--couchdb URL or --rocksdb PATH is required"}))
    (run ["frobnicate"]) => (contains {:exit 2 :out #"unknown command"})
    (run ["get" "order"]) => (contains {:exit 2 :out #"needs 2 argument"}))

  (facts "reading"
    (run ["colls"]) => (contains {:exit 0 :out #"(?s)customer\s+1.*order\s+2"})
    (run ["keys" "order"]) => (contains {:exit 0 :out #"(?s)10\n11"})
    (run ["get" "order" "11"]) => (contains {:exit 0 :out #":customer 99"})
    (run ["get" "order" "12"]) => (contains {:exit 1 :out #"not found"})
    (run ["find" "order" "item" "\"valid\""]) => (contains {:exit 0 :out #"1 record"})
    (run ["orphans" "order" "customer" "customer"]) => (contains {:exit 0 :out #"(?s)11 99.*1 orphan"}))

  (facts "mutations ask, dry-run changes nothing"
    (run ["set" "order" "11" "customer" "1"] "n\n") => (contains {:exit 1 :out #"not applied"})
    (run ["--dry-run" "set" "order" "11" "customer" "1"]) => (contains {:exit 0 :out #"dry run"})
    (run ["get" "order" "11"]) => (contains {:out #":customer 99"})
    (fact "nothing journaled yet" (.exists (java.io.File. journal)) => false))

  (facts "repair: create the missing customer, then undo, then fix the orphans"
    (run ["create" "customer" "99" "{:name \"restored\"}"] "y\n") => (contains {:exit 0 :out #"applied 1 change"})
    (run ["create" "customer" "99" "{:name \"again\"}" "--yes"]) => (contains {:exit 1 :out #"exists already"})
    (run ["orphans" "order" "customer" "customer"]) => (contains {:out #"0 orphan"})
    (run ["undo" "--yes"]) => (contains {:exit 0 :out #"delete customer 99"})
    (run ["get" "customer" "99"]) => (contains {:exit 1})
    (run ["orphans" "order" "customer" "customer" "--unset" "--yes"]) => (contains {:exit 0 :out #"applied 1 change"})
    (run ["get" "order" "11"]) => (contains {:out #"(?s)^(?!.*:customer).*:item \"broken\""})
    (run ["unset" "order" "10" "item" "-y"]) => (contains {:exit 0})
    (run ["put" "customer" "7" "{:name \"x\"}" "-y"]) => (contains {:exit 0})
    (run ["delete" "customer" "7" "-y"]) => (contains {:exit 0})
    (run ["journal"]) => (contains {:exit 0 :out #"(?s):create.*:delete.*:unset.*:unset.*:put.*:delete"}))

  (facts "string keys"
    (fact "a string key among numeric keys is refused - it would break the start"
      (run ["--string-key" "put" "customer" "42" "{:name \"s\"}" "-y"]) => (contains {:exit 1 :out #"does not fit the keys"}))
    (run ["--string-key" "put" "tag" "42" "{:name \"s\"}" "-y"]) => (contains {:exit 0})
    (run ["get" "tag" "42"]) => (contains {:exit 1})
    (run ["--string-key" "get" "tag" "42"]) => (contains {:exit 0})
    (run ["put" "tag" "43" "{:name \"n\"}" "-y"]) => (contains {:exit 1 :out #"does not fit"}))

  (facts "values from a file"
    (let [f (java.io.File/createTempFile "val" ".edn")]
      (spit f "{:name \"from file\"}")
      (run ["put" "customer" "8" (str "@" f) "-y"]) => (contains {:exit 0})
      (run ["get" "customer" "8"]) => (contains {:out #"from file"})))

  (facts "the repaired database starts"
    (:ok (sc/try-start (rocksdb/create :db-path db) rocksdb/stop-context!)) => true))
