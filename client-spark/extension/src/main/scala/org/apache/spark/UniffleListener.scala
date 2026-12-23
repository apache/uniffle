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

import org.apache.commons.lang3.StringUtils
import org.apache.spark.internal.Logging
import org.apache.spark.scheduler.{SparkListener, SparkListenerEnvironmentUpdate, SparkListenerEvent, SparkListenerJobEnd, SparkListenerTaskEnd}
import org.apache.spark.shuffle.events.{ShuffleAssignmentInfoEvent, ShuffleWriteTimes, TaskReassignInfoEvent, TaskShuffleReadInfoEvent, TaskShuffleWriteInfoEvent}
import org.apache.spark.status.ElementTrackingStore
import org.apache.uniffle.common.ShuffleReadTimes

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import scala.collection.JavaConverters.mapAsScalaMapConverter

class UniffleListener(conf: SparkConf, kvstore: ElementTrackingStore)
  extends SparkListener with Logging {

  private val writeTaskInfo = ShuffleTaskSummary(shuffleType = ShuffleType.WRITE)
  private val readTaskInfo = ShuffleTaskSummary(shuffleType = ShuffleType.READ)

  private val aggregatedShuffleReadTimes = ShuffleReadTimesSummary()
  private val aggregatedShuffleWriteTimes = ShuffleWriteTimesSummary()
  private val aggregatedShuffleWriteMetric = new ConcurrentHashMap[String, AggregatedShuffleWriteMetric]
  private val aggregatedShuffleReadMetric = new ConcurrentHashMap[String, AggregatedShuffleReadMetric]

  private val totalTaskCpuTime = new AtomicLong(0)
  private val totalShuffleReadTime = new AtomicLong(0)
  private val totalShuffleWriteTime = new AtomicLong(0)
  private val totalShuffleBytes = new AtomicLong(0)
  private val totalUncompressedShuffleBytes = new AtomicLong(0)

  private val updateIntervalMillis = 5000
  private var updateLastTimeMillis: Long = -1

  // Using the async interval update to reduce state store pressure
  private def mayUpdate(force: Boolean): Unit = {
    val now = System.currentTimeMillis()
    if (force || now - updateLastTimeMillis > updateIntervalMillis) {
      updateLastTimeMillis = now
      kvstore.write(
        new AggregatedShuffleWriteMetricsUIData(this.aggregatedShuffleWriteMetric)
      )
      kvstore.write(
        new AggregatedShuffleReadMetricsUIData(this.aggregatedShuffleReadMetric)
      )
      kvstore.write(
        AggregatedTaskInfoUIData(
          totalTaskCpuTime.get(),
          totalShuffleWriteTime.get(),
          totalShuffleReadTime.get(),
          totalShuffleBytes.get(),
          totalUncompressedShuffleBytes.get())
      )
      kvstore.write(
        AggregatedShuffleWriteTimesUIData(aggregatedShuffleWriteTimes)
      )
      kvstore.write(
        AggregatedShuffleReadTimesUIData(aggregatedShuffleReadTimes)
      )
      kvstore.write(writeTaskInfo)
      kvstore.write(readTaskInfo)
    }
  }

  override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
    this.mayUpdate(false)
    if (taskEnd.taskMetrics != null && (taskEnd.taskMetrics.shuffleReadMetrics.recordsRead > 0
      || taskEnd.taskMetrics.shuffleWriteMetrics.recordsWritten > 0)) {
      totalTaskCpuTime.addAndGet(taskEnd.taskInfo.duration)
      totalShuffleWriteTime.addAndGet(taskEnd.taskMetrics.shuffleWriteMetrics.writeTime / 1000000)
      totalShuffleReadTime.addAndGet(taskEnd.taskMetrics.shuffleReadMetrics.fetchWaitTime)
      totalShuffleBytes.addAndGet(taskEnd.taskMetrics.shuffleWriteMetrics.bytesWritten)
    }
  }

  override def onEnvironmentUpdate(environmentUpdate: SparkListenerEnvironmentUpdate): Unit = {
    environmentUpdate.environmentDetails.get("Spark Properties").foreach { sparkProperties =>
      val rssConf = sparkProperties.filter(_._1.startsWith("spark.rss.")).toList.sortBy(_._1)
      kvstore.write(new UniffleProperties(rssConf))
    }
  }

  override def onJobEnd(jobEnd: SparkListenerJobEnd): Unit = {
    this.mayUpdate(true)
  }

  private def onBuildInfo(event: BuildInfoEvent): Unit = {
    val uiData = new BuildInfoUIData(event.info.toSeq.sortBy(_._1))
    kvstore.write(uiData)
  }

  private def onAssignmentInfo(info: ShuffleAssignmentInfoEvent): Unit = {
    kvstore.write(
      new ShuffleAssignmentUIData(
        info.getShuffleId,
        info.getAssignedServers
      )
    )
  }

  private def onTaskShuffleWriteInfo(event: TaskShuffleWriteInfoEvent): Unit = {
    val metrics = event.getMetrics
    for (metric <- metrics.asScala) {
      val id = metric._1
      val agg_metric = this.aggregatedShuffleWriteMetric.computeIfAbsent(id, _ => new AggregatedShuffleWriteMetric(0, 0, 0, 0, ""))
      agg_metric.byteSize += metric._2.getByteSize
      agg_metric.durationMillis += metric._2.getDurationMillis
      agg_metric.requireBufferFailureNumber += metric._2.getRequireBufferFailureNumber
      agg_metric.pushFailureNumber += metric._2.getPushFailureNumber
      if (!StringUtils.isEmpty(metric._2.getLastFailureReason)) {
        agg_metric.lastPushFailureReason = metric._2.getLastFailureReason
      }
    }
    aggregatedShuffleWriteTimes.inc(event.getWriteTimes)
    totalUncompressedShuffleBytes.addAndGet(event.getUncompressedByteSize)

    val failureReason = event.getFailureReason
    if (StringUtils.isNotEmpty(failureReason)) {
      writeTaskInfo.failureReasons.add(failureReason)
      writeTaskInfo.failedTaskNumber += 1
      if (event.getTaskAttemptNumber > writeTaskInfo.failedTaskMaxAttemptNumber) {
        writeTaskInfo.failedTaskMaxAttemptNumber = event.getTaskAttemptNumber
      }
    }
  }

  private def onTaskShuffleReadInfo(event: TaskShuffleReadInfoEvent): Unit = {
    val metrics = event.getMetrics
    for (metric <- metrics.asScala) {
      val id = metric._1
      val rmetric = metric._2
      val agg_metric = this.aggregatedShuffleReadMetric.computeIfAbsent(id, _ => new AggregatedShuffleReadMetric(0, 0, 0, 0, 0, 0, 0, 0))
      agg_metric.byteSize += rmetric.getByteSize
      agg_metric.durationMillis += rmetric.getDurationMillis

      agg_metric.memoryByteSize += rmetric.getMemoryByteSize
      agg_metric.memoryDurationMills += rmetric.getMemoryDurationMillis

      agg_metric.localfileDurationMillis += rmetric.getLocalfileDurationMillis
      agg_metric.localfileByteSize += rmetric.getLocalfileByteSize

      agg_metric.hadoopByteSize += rmetric.getHadoopByteSize
      agg_metric.hadoopDurationMillis += rmetric.getHadoopDurationMillis
    }
    aggregatedShuffleReadTimes.inc(event.getShuffleReadTimes)

    val failureReason = event.getFailureReason
    if (StringUtils.isNotEmpty(failureReason)) {
      readTaskInfo.failureReasons.add(failureReason)
      readTaskInfo.failedTaskNumber += 1
      if (event.getTaskAttemptNumber > readTaskInfo.failedTaskMaxAttemptNumber) {
        readTaskInfo.failedTaskMaxAttemptNumber = event.getTaskAttemptNumber
      }
    }
  }

  override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
    case e: BuildInfoEvent => onBuildInfo(e)
    case e: TaskShuffleWriteInfoEvent => onTaskShuffleWriteInfo(e)
    case e: TaskShuffleReadInfoEvent => onTaskShuffleReadInfo(e)
    case e: ShuffleAssignmentInfoEvent => onAssignmentInfo(e)
    case e: TaskReassignInfoEvent => onReassignInfo(e)
    case _ => // Ignore
  }

  private def onReassignInfo(event: TaskReassignInfoEvent) = {
    kvstore.write(
      ReassignInfoUIData(event)
    )
  }
}

object UniffleListener {
  def register(ctx: SparkContext): Unit = {
    val kvStore = ctx.statusStore.store.asInstanceOf[ElementTrackingStore]
    val listener = new UniffleListener(ctx.conf, kvStore)
    ctx.listenerBus.addToStatusQueue(listener)
  }
}