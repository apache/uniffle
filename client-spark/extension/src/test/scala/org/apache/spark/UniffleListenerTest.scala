/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark

import org.apache.spark.scheduler.{ReplayListenerBus, SparkListenerEnvironmentUpdate, SparkListenerJobStart}
import org.apache.spark.status.ElementTrackingStore
import org.apache.spark.util.kvstore.InMemoryStore
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

import scala.collection.mutable

class UniffleListenerTest {

  private def withTrackingStore(conf: SparkConf)(f: (ElementTrackingStore, UniffleStatusStore) => Unit): Unit = {
    val kvStore = new InMemoryStore()
    val trackingStore = new ElementTrackingStore(kvStore, conf)
    try {
      f(trackingStore, new UniffleStatusStore(kvStore))
    } finally {
      trackingStore.close()
    }
  }

  @Test
  def testUnifflePropertiesFromEnvironmentUpdateOnHistoryServer(): Unit = {
    val historyServerConf = new SparkConf(false)
      .set("spark.history.fs.logDirectory", "/tmp/spark-events")

    withTrackingStore(historyServerConf) { (trackingStore, statusStore) =>
      val plugin = new UniffleHistoryServerPlugin()
      val bus = new ReplayListenerBus()
      plugin.createListeners(historyServerConf, trackingStore).foreach(bus.addListener)

      val sparkProps = mutable.ArrayBuffer(
        "spark.rss.storage.type" -> "MEMORY_LOCALFILE",
        "spark.app.name" -> "test-app",
        "spark.rss.coordinator.quorum" -> "host1:19999,host2:19999",
        "spark.shuffle.manager" -> "org.apache.spark.shuffle.RssShuffleManager",
        "spark.rss.client.type" -> "GRPC"
      )
      val systemProps = Seq("spark.rss.ignored.system.prop" -> "should-not-appear")
      val envUpdate = SparkListenerEnvironmentUpdate(
        Map(
          "Spark Properties" -> sparkProps,
          "System Properties" -> systemProps
        )
      )

      bus.postToAll(envUpdate)
      bus.postToAll(SparkListenerJobStart(0, System.currentTimeMillis(), Seq.empty))

      val expected = Seq(
        "spark.rss.client.type" -> "GRPC",
        "spark.rss.coordinator.quorum" -> "host1:19999,host2:19999",
        "spark.rss.storage.type" -> "MEMORY_LOCALFILE"
      )
      assertEquals(expected, statusStore.uniffleProperties().info)
    }
  }

  @Test
  def testUnifflePropertiesUpdatedAndPreservedAcrossEnvironmentUpdates(): Unit = {
    val conf = new SparkConf(false)

    withTrackingStore(conf) { (trackingStore, statusStore) =>
      val listener = new UniffleListener(conf, trackingStore)

      listener.onEnvironmentUpdate(
        SparkListenerEnvironmentUpdate(
          Map(
            "Spark Properties" -> Seq(
              "spark.rss.storage.type" -> "MEMORY_LOCALFILE"
            )
          )
        )
      )
      assertEquals(
        Seq("spark.rss.storage.type" -> "MEMORY_LOCALFILE"),
        statusStore.uniffleProperties().info
      )

      listener.onEnvironmentUpdate(
        SparkListenerEnvironmentUpdate(
          Map(
            "Spark Properties" -> Seq(
              "spark.rss.storage.type" -> "MEMORY_LOCALFILE_HDFS",
              "spark.rss.client.retry.max" -> "5"
            )
          )
        )
      )
      val expectedUpdated = Seq(
        "spark.rss.client.retry.max" -> "5",
        "spark.rss.storage.type" -> "MEMORY_LOCALFILE_HDFS"
      )
      assertEquals(expectedUpdated, statusStore.uniffleProperties().info)

      listener.onEnvironmentUpdate(
        SparkListenerEnvironmentUpdate(
          Map(
            "JVM Information" -> Seq("Java Version" -> "17")
          )
        )
      )
      assertEquals(expectedUpdated, statusStore.uniffleProperties().info)

      listener.onEnvironmentUpdate(
        SparkListenerEnvironmentUpdate(
          Map(
            "Spark Properties" -> Seq(
              "spark.app.id" -> "app-1",
              "spark.master" -> "local[*]"
            )
          )
        )
      )
      assertEquals(Seq.empty, statusStore.uniffleProperties().info)
    }
  }
}
