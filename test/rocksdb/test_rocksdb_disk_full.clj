(ns rocksdb.test-rocksdb-disk-full
  "a real full disk under RocksDB (macOS: a 20 MB disk image via hdiutil, skipped elsewhere): the channel records the
  refused writes, the probe write fails, and after freeing space reopen! makes the database writable again"
  (:require [midje.sweet :refer :all]
            [lambdaroyal.memory.eviction.rocksdb :as rocksdb]
            [lambdaroyal.memory.eviction.core :as evict]
            [clojure.java.shell :refer [sh]]
            [clojure.java.io :as io]))

(defn- hdiutil? [] (zero? (:exit (sh "sh" "-c" "command -v hdiutil"))))

(defn with-small-volume [f]
  (let [img (str (java.io.File/createTempFile "rocks-full" ".dmg"))
        _ (io/delete-file img true)
        mnt (str (java.nio.file.Files/createTempDirectory "rocks-mnt" (into-array java.nio.file.attribute.FileAttribute [])))]
    (sh "hdiutil" "create" "-size" "20m" "-fs" "HFS+" "-volname" "rocksfull" img)
    (let [att (sh "hdiutil" "attach" "-nobrowse" "-mountpoint" mnt img)]
      (try
        (when-not (zero? (:exit att)) (throw (ex-info "hdiutil attach failed" att)))
        (f mnt)
        (finally
          (sh "hdiutil" "detach" "-force" mnt)
          (io/delete-file img true))))))

(defn- fill! [dir]
  ;; fill the volume completely - write 1 MB chunks until the disk refuses
  (let [f (io/file dir "filler")]
    (with-open [o (io/output-stream f)]
      (try (dotimes [_ 100] (.write o (byte-array (* 1024 1024))) (.flush o))
           (catch java.io.IOException _ nil)))
    f))

(if-not (hdiutil?)
  (println "hdiutil not available - disk-full test skipped")
  (facts "full disk under RocksDB"
    (with-small-volume
      (fn [mnt]
        (let [ch (rocksdb/create :db-path (str mnt "/db") :started (atom true))]
          (rocksdb/ensure-open! ch)
          (try
            (evict/insert ch :order 1 {:a 1})
            (fact "healthy before" (rocksdb/probe-write! ch) => integer? (rocksdb/write-error ch) => nil)
            (let [filler (fill! mnt)]
              ;; writes until RocksDB refuses (the WAL needs space)
              (doseq [i (range 2 2000)] (evict/insert ch :order i {:payload (apply str (repeat 2000 "x"))}))
              (fact "the refused writes are recorded" (:count (rocksdb/write-error ch)) => pos?)
              (fact "the probe write fails" (rocksdb/probe-write! ch) => (throws Exception))
              (fact "RocksDB reports background errors or the probe fails - not alive" (evict/alive? ch) => false)
              (println "write-health on a full disk:" (rocksdb/write-health ch) "error:" (:message (rocksdb/write-error ch)))
              (io/delete-file filler)
              (rocksdb/reopen! ch)
              (fact "after freeing space and reopen the database is writable again" (rocksdb/probe-write! ch) => integer?)
              (fact "health clean after reopen" (:background-errors (rocksdb/write-health ch)) => 0)
              (fact "data written before the disk was full is still there" (rocksdb/read-record ch :order 1) => {:a 1}))
            (finally (evict/stop ch))))))))
