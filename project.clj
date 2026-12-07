(defproject org.clojars.gixxi/lambdaroyal-memory "1.6.0-SNAPSHOT"
  :description "STM-based in-memory database storing persistent data structures"
  :url "https://github.com/gixxi/lambdaroyal-memory"
  :license {:name "FreeBSD License"
            :url "http://www.freebsd.org/copyright/freebsd-license.html"}
  :dependencies [[org.clojure/clojure "1.9.0"]
                 [org.clojure/spec.alpha "0.2.176"]
                 [org.clojure/tools.cli "0.3.3"]
                 [org.clojure/core.async "0.4.474"]
                 [clj-http "2.0.0"]
                 ;;accepting nRepl Connections
                 [org.clojure/tools.nrepl "0.2.12"]
                 [com.ashafa/clutch "0.4.0"
                  :exclusions [clj-http]]
                 [org.clojure/tools.logging "0.3.1"]
                 [org.clojure/data.json "0.2.6"]
                 [org.slf4j/slf4j-log4j12 "1.7.1"]
                 [log4j "1.2.17"
                  :exclusions [javax.mail/mail
                               javax.jms/jms
                               com.sun.jdmk/jmxtools
                               com.sun.jmx/jmxri]]
                 ;; RocksDB embedded persistence
                 [org.rocksdb/rocksdbjni "9.9.3"]
                 ;; Fast binary serialization for RocksDB values
                 [com.taoensso/nippy "3.4.2"]]
  :test-paths ["test" "test-java"]
  :profiles {:dev {:dependencies [[midje "1.9.4"]]
                   :plugins [[lein-midje "3.2.1"]]}}
  :deploy-repositories [["clojars" {:url "https://clojars.org/repo"
                                    :sign-releases false}]]
  :aot [lambdaroyal.memory.core lambdaroyal.memory.eviction.core lambdaroyal.memory.helper])
