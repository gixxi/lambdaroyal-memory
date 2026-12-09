(ns rocksdb.test-rocksdb-wal-cap
  "the cap of all WAL files together (rocksdb-options/max-total-wal-size): a rarely written collection must not keep old
  WAL files alive"
  (:require [midje.sweet :refer :all]
            [lambdaroyal.memory.eviction.rocksdb :as rocksdb]
            [lambdaroyal.memory.eviction.rocksdb-options :as rocksdb-options]
            [lambdaroyal.memory.eviction.core :as evict]))

(defn- temp-dir []
  (str (java.nio.file.Files/createTempDirectory "rocks-wal" (into-array java.nio.file.attribute.FileAttribute []))))

(defn- files [dir suffix]
  (filter #(.endsWith (.getName ^java.io.File %) suffix) (.listFiles (java.io.File. ^String dir))))

(defn- wal-bytes [dir] (reduce + (map #(.length ^java.io.File %) (files dir ".log"))))

(defn- run
  "opens a channel on a fresh directory with the WAL cap [cap] (nil: the default), writes one record to :rare and then
  [n] records of ~1 KB to :busy - the memtables (64 MB) never fill. Returns the WAL bytes and the .sst count afterwards."
  [cap n]
  (let [dir (temp-dir)]
    (if cap
      (System/setProperty "rocksdb.max-total-wal-size" (str cap))
      (System/clearProperty "rocksdb.max-total-wal-size"))
    (try
      (let [ch (rocksdb/create :db-path dir :started (atom true))]
        (rocksdb/ensure-open! ch)
        (try
          (evict/insert ch :rare 1 {:a 1})
          (doseq [i (range n)] (evict/insert ch :busy i {:payload (apply str (repeat 1000 (char (+ 65 (mod i 26)))))}))
          ;; the forced flushes run in the background
          (loop [t 0] (when (and (< t 50) (empty? (files dir ".sst"))) (Thread/sleep 100) (recur (inc t))))
          (Thread/sleep 500)
          {:wal (wal-bytes dir) :sst (count (files dir ".sst"))}
          (finally (evict/stop ch))))
      (finally (System/clearProperty "rocksdb.max-total-wal-size")))))

(facts "the default cap"
  (fact "1 GiB unless the system property says otherwise"
    (rocksdb-options/max-total-wal-size) => (* 1024 1024 1024)
    (try (System/setProperty "rocksdb.max-total-wal-size" "4711")
         (rocksdb-options/max-total-wal-size)
         (finally (System/clearProperty "rocksdb.max-total-wal-size"))) => 4711))

(facts "the WAL stays below the cap, the data goes to .sst files"
  (let [cap (* 256 1024)
        {:keys [wal sst]} (run cap 3000)]
    (fact "flushes were forced" sst => pos?)
    (fact "the WAL stays in the order of the cap, not the 3 MB written" wal => #(< % (* 4 cap))))
  (let [{:keys [wal sst]} (run nil 3000)]
    (fact "with the 1 GiB default, 3 MB stay in the WAL - nothing forces a flush" sst => 0 wal => #(> % (* 3 1000 1000)))))
