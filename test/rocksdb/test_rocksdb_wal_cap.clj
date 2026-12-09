(ns rocksdb.test-rocksdb-wal-cap
  "the caps of rocksdb-options: all WAL files together (max-total-wal-size) - a rarely written collection must not keep
  old WAL files alive - and all memtables together (db-write-buffer-size) - native memory outside the heap"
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
  "opens a channel on a fresh directory with the system properties [props] (the defaults for the others), writes one
  record to :rare and then [n] records of ~1 KB to :busy - a single memtable (64 MB) never fills. Returns the WAL bytes
  and the .sst count afterwards."
  [props n]
  (let [dir (temp-dir)
        ks ["rocksdb.max-total-wal-size" "rocksdb.db-write-buffer-size"]]
    (doseq [k ks] (System/clearProperty k))
    (doseq [[k v] props] (System/setProperty k (str v)))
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
      (finally (doseq [k ks] (System/clearProperty k))))))

(facts "the default cap"
  (fact "1 GiB unless the system property says otherwise"
    (rocksdb-options/max-total-wal-size) => (* 1024 1024 1024)
    (try (System/setProperty "rocksdb.max-total-wal-size" "4711")
         (rocksdb-options/max-total-wal-size)
         (finally (System/clearProperty "rocksdb.max-total-wal-size"))) => 4711))

(facts "the WAL stays below the cap, the data goes to .sst files"
  (let [cap (* 256 1024)
        {:keys [wal sst]} (run {"rocksdb.max-total-wal-size" cap} 3000)]
    (fact "flushes were forced" sst => pos?)
    (fact "the WAL stays in the order of the cap, not the 3 MB written" wal => #(< % (* 4 cap))))
  (let [{:keys [wal sst]} (run {} 3000)]
    (fact "with the defaults (1 GiB WAL, 512 MiB memtables), 3 MB stay in the WAL - nothing forces a flush"
      sst => 0 wal => #(> % (* 3 1000 1000)))))

(facts "the memtable cap"
  (fact "512 MiB unless the system property says otherwise"
    (rocksdb-options/db-write-buffer-size) => (* 512 1024 1024)
    (try (System/setProperty "rocksdb.db-write-buffer-size" "4711")
         (rocksdb-options/db-write-buffer-size)
         (finally (System/clearProperty "rocksdb.db-write-buffer-size"))) => 4711)
  (let [{:keys [sst]} (run {"rocksdb.db-write-buffer-size" (* 512 1024)} 3000)]
    (fact "past the cap the memtables are flushed, though none is full and the WAL cap is far" sst => pos?)))
