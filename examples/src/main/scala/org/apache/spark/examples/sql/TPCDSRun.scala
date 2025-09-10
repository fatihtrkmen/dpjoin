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
//scalastyle:off
package org.apache.spark.examples.sql

import java.lang.{Boolean => JBoolean}
import java.nio.file.{Files, Paths}

import scala.collection.JavaConverters._

import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted, SparkListenerTaskEnd}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.{GlobalLimit, Join, LocalLimit, LogicalPlan}
import org.apache.spark.sql.catalyst.util.resourceToString
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.internal.SQLConf

/**
 * This class generates TPCDS table data by using tpcds-kit:
 *  - https://github.com/databricks/tpcds-kit
 *
 * To run this:
 * {{{
 *   build/sbt "sql/test:runMain <this class> --dsdgenDir <path> --location <path> --scaleFactor 1"
 * }}}
 */
object TPCDSRun extends TPCDSRunBase with SQLQueryTestHelper {
  private def formatOperators(operators: Map[String, (Int, Long)],
                              complexity: Map[String, (Int, Int)]): String = {
    val json = new StringBuilder("{")
    var first = true
    for ((k, (count, size)) <- operators) {
      if (!first) json.append(", ")
      json.append(s""""$k": {"count": $count, "size": $size,
      "complexity": ${complexity.getOrElse(k, (0, 0))._2}}""")
      first = false
    }
    json.append("}")
    json.toString
  }

  var tpcdsDataPath = ""
  var injectStats = true
  var command = "execute"
  var runTimes = 1
  var joinStr = "RelJoin"
  var scaleValue = 1
  var replicationFactorValue = 1

  private var taskCounter = 0
  private var allResults = List[QueryPerformance]()
  private var allJoinInfo = List[Map[String, Any]]()
  private var partitionCount = 200

  case class PlanOperator(
                           operatorData: BigInt,  // in bytes
                           operatorRow: Double, // row count
                           operatorHeight: Int, // height from leaf
                           operatorDeep: Int,   // depth from root
                           operatorId: Int,     // unique identifier for each operator
                           parentId: Option[Int], // parent operator's ID
                           parallelOperators: Set[Int], // IDs of operators that can run in parallel
                           operatorType: String
                         )

  case class QueryPerformance(
    timestamp: String,
    queryName: String,
    replication: Int,
    scale: Int,
    partition: Int,
    executionTime: Long,
    executor: Int,
    core: Int,
    executorMemory: Long,
    resultCount: Long,
    confName: String,
    resourceConsumption: Map[String, Long],
    cost: Map[String, Any],
    runNumber: Int,
    taskCount: Long,
    stageCount: Long,
    shuffleWriteBytes: Long,
    gcTime: Long,
    memoryUsed: Long,
    planComplexity: Map[String, Any],
    coordinationCost: Long,
    schedulerDelay: Long,
    resultFetchTime: Long,
    computationCost: Long,
    networkCost: Long,
    allTasksExecutionTime: Long,
    totalRpcBytes: Long,
    totalRpcMessages: Long,
    processLocalTasks: Long,
    nodeLocalTasks: Long,
    totalInputReadTime: Long,
    totalInputBytesRead: Long,
    totalOutputBytesWritten: Long,
    totalDiskSpillBytes: Long,
    totalMemorySpillBytes: Long,
    totalPeakExecutionMemory: Long,
    totalJvmGCTime: Long,
    totalExecutorCpuTime: Long,
    totalExecutorDeserializeCpuTime: Long,
    totalExecutorDeserializeTime: Long,
    totalResultSerializationTime: Long,
    totalResultSize: Long,
    totalExecutorRunTime: Long,
    totalExecutorCores: Long,
    remoteBytesRead: Long,
    remoteBytesWritten: Long,
    localBytesRead: Long,
    localBytesWritten: Long,
    dpv2OperatorCount: Int,
    dpv2PathCount: Int,
    dpv2JoinDepths: List[Int],
    dpv2ParallelismScore: Double,
    dpv2ScaledPartitions: Int,
    dpv2FinalPartitions: Int,
    joinDetails: List[Any] = List.empty
  ) {
    private def toJson(value: Any): String = value match {
      case s: String => s""""${s.replace("\"", "\\\"")}""""
      case m: Map[_, _] => m.asInstanceOf[Map[String, Any]].map {
        case (k, v) => s""""$k": ${toJson(v)}"""
      }.mkString("{", ",", "}")
      case l: List[_] => l.map(toJson).mkString("[", ",", "]")
      case d: Double if d.isNaN || d.isInfinity => "null"
      case other => other.toString
    }

    override def toString: String = {
      // Get metrics from task metrics (all in milliseconds)
      val executorRunTime = allTasksExecutionTime
      val coordinationTime = schedulerDelay + resultFetchTime + gcTime
      val networkTime = math.max(0, executorRunTime - computationCost - coordinationTime)
      val avgRpcMessageSize = if (totalRpcMessages > 0)
      { totalRpcBytes.toDouble / totalRpcMessages } else 0.0

      // Calculate CPU utilization metrics
      val avgCpuTimePerTask = if (taskCount > 0)
      { totalExecutorCpuTime.toDouble / taskCount } else 0.0
      val avgDeserializeTimePerTask = if (taskCount > 0)
      { totalExecutorDeserializeTime.toDouble / taskCount } else 0.0
      val avgResultSerializationTimePerTask = if (taskCount > 0)
      { totalResultSerializationTime.toDouble / taskCount } else 0.0
      val avgResultSizePerTask = if (taskCount > 0)
      { totalResultSize.toDouble / taskCount } else 0.0
      val cpuUtilization = if (totalExecutorRunTime > 0)
      { (totalExecutorCpuTime.toDouble / totalExecutorRunTime) * 100 } else 0.0

      // Calculate locality percentages
      val totalTasks = processLocalTasks + nodeLocalTasks
      val processLocalPercent = if (totalTasks > 0)
      { (processLocalTasks.toDouble / totalTasks) * 100 } else 0.0
      val nodeLocalPercent = if (totalTasks > 0)
      { (nodeLocalTasks.toDouble / totalTasks) * 100 } else 0.0

      // Calculate I/O metrics
      val avgInputReadTime = if (taskCount > 0)
      { totalInputReadTime.toDouble / taskCount } else 0.0
      val avgInputBytesRead = if (taskCount > 0)
      { totalInputBytesRead.toDouble / taskCount } else 0.0
      val avgOutputBytesWritten = if (taskCount > 0)
      { totalOutputBytesWritten.toDouble / taskCount } else 0.0

      val coordinationCostRatio = if (executorRunTime > 0)
        { (coordinationTime.toDouble / executorRunTime) * 100 } else 0.0
      val networkCostRatio = if (executorRunTime > 0)
        { (networkTime.toDouble / executorRunTime) * 100 } else 0.0
      val computationCostRatio = if (executorRunTime > 0)
        { (computationCost.toDouble / executorRunTime) * 100 } else 0.0

      s"""{
         |  "query": "$queryName",
         |  "scale": $scale,
         |  "replication": $replication,
         |  "partition": $partition,
         |  "duration": $executionTime,
         |  "confName": "$confName",
         |  "runNumber": $runNumber,
         |  "taskCount": $taskCount,
         |  "stageCount": $stageCount,
         |  "coordinationCost": $coordinationTime,
         |  "networkCost": $networkTime,
         |  "computationCost": $computationCost,
         |  "coordinationCostRatio": $coordinationCostRatio,
         |  "networkCostRatio": $networkCostRatio,
         |  "computationCostRatio": $computationCostRatio,
         |  "cost": $executorRunTime,
         |  "shuffleWrite": ${resourceConsumption.getOrElse("shuffleWrite", 0L)},
         |  "schedulerDelay": $schedulerDelay,
         |  "avgRpcMessageSize": $avgRpcMessageSize,
         |  "totalRpcMessages": $totalRpcMessages,
         |  "totalRpcBytes": $totalRpcBytes,
         |  "remoteBytesRead": $remoteBytesRead,
         |  "localBytesRead": $localBytesRead,
         |  "processLocalTasks": $processLocalTasks,
         |  "nodeLocalTasks": $nodeLocalTasks,
         |  "processLocalPercent": $processLocalPercent,
         |  "nodeLocalPercent": $nodeLocalPercent,
         |  "avgInputReadTime": $avgInputReadTime,
         |  "avgInputBytesRead": $avgInputBytesRead,
         |  "avgOutputBytesWritten": $avgOutputBytesWritten,
         |  "totalDiskSpillBytes": $totalDiskSpillBytes,
         |  "totalInputReadTime": $totalInputReadTime,
         |  "totalInputBytesRead": $totalInputBytesRead,
         |  "totalOutputBytesWritten": $totalOutputBytesWritten,
         |  "localBytesWritten": $localBytesWritten,
         |  "totalPeakExecutionMemory_bytes": $totalPeakExecutionMemory,
         |  "totalJvmGCTime_ms": $totalJvmGCTime,
         |  "memoryUsed_bytes": $memoryUsed,
         |  "joinCount": ${planComplexity.getOrElse("joinCount", 0)},
         |  "maxDepth": ${planComplexity.getOrElse("maxDepth", 0)},
         |  "operatorCount": ${planComplexity.getOrElse("operatorCount", 0)},
         |  "parallelism": ${planComplexity.getOrElse("parallelism", 0)},
         |  "joinDetails": ${toJson(joinDetails)}
         |}""".stripMargin
    }
  }

  def createTable(
                   spark: SparkSession,
                   tableName: String,
                   format: String = "parquet",
                   options: Seq[String] = Nil): Unit = {
    val sql = s"""
                 |CREATE TABLE `$tableName` (${tableColumns(tableName)})
                 |USING $format
                 |LOCATION '${tpcdsDataPath}/$tableName'
                 |${options.mkString("\n")}
       """.stripMargin
    spark.sql(sql)
  }

  def createTables(spark: SparkSession): Unit = {
    tableNames.foreach { tableName =>
      createTable(spark, tableName)
    }
  }

  def dropTables(spark: SparkSession): Unit = {
    tableNames.foreach { tableName =>
      spark.sessionState.catalog.dropTable(TableIdentifier(tableName), true, true)
    }
  }

  def tryPrintConf(spark: SparkSession, key: String): Unit = {
    try {
      print(s"$key = ${spark.conf.get(key)}\n")
    } catch {
      case _: Throwable =>
        print(s"$key not found in the config}\n")
    }
  }

  def calculatePerformanceMetrics(
                                   spark: SparkSession,
                                   query: String,
                                   optimizedPlan: LogicalPlan,
                                   executionTime: Long,
                                   resultCount: Long,
                                   confName: String
                                 ): QueryPerformance = {
    var planOperators = List[PlanOperator]()
    var totalNetworkCost = 0.0
    var operatorIdCounter = 0

    // Traverse the optimized plan to collect operator information
    def traversePlan(plan: LogicalPlan, height: Int, depth:
    Int, parentId: Option[Int] = None): Unit = {
      val operatorType = plan.nodeName
      val operatorData = plan.stats.sizeInBytes
      val operatorHeight = height
      val operatorDeep = depth
      val currentId = operatorIdCounter
      operatorIdCounter += 1

      // Calculate network cost for Exchange operators
      if (operatorType == "Exchange") {
        val inputSize = plan.children.map(_.stats.sizeInBytes.toDouble).sum
        totalNetworkCost += inputSize
      }

      // Find parallel operators
      val parallelOps = planOperators.filter(op =>
        op.operatorDeep == depth &&
          op.operatorId != currentId
      ).map(_.operatorId).toSet

      // Create PlanOperator and add to list
      val operator = PlanOperator(
        operatorData = operatorData,
        operatorRow = 0.0,
        operatorHeight = operatorHeight,
        operatorDeep = operatorDeep,
        operatorId = currentId,
        parentId = parentId,
        parallelOperators = parallelOps,
        operatorType = operatorType
      )
      planOperators = operator :: planOperators

      // Recursively traverse children
      plan.children.foreach(child => traversePlan(child,
        height + 1, depth + 1, Some(currentId)))
    }

    // Start traversal from root
    traversePlan(optimizedPlan, 0, 0)

    // Calculate total data processed
    val totalDataProcessed = planOperators.map(_.operatorData).sum

    // Calculate performance score
    val performanceScore = if (executionTime > 0) {
      totalDataProcessed / executionTime
    } else 0.0

    // Create QueryPerformance object
    QueryPerformance(
      timestamp = new java.text.SimpleDateFormat("MMdd_HH_mm").format(new java.util.Date()),
      queryName = query,
      replication = replicationFactorValue,
      scale = scaleValue,
      partition = spark.conf.get("spark.sql.shuffle.partitions", "200").toInt,
      executionTime = executionTime,
      executor = spark.sparkContext.statusTracker.getExecutorInfos.length - 1,
      core = spark.conf.get("spark.executor.cores", "1").toInt,
      executorMemory = spark.conf.get("spark.executor.memory", "1g")
        .toLowerCase(java.util.Locale.ROOT) match {
        case mem if mem.endsWith("g") => mem.stripSuffix("g").toLong * 1024 * 1024 * 1024
        case mem if mem.endsWith("m") => mem.stripSuffix("m").toLong * 1024 * 1024
        case mem if mem.endsWith("k") => mem.stripSuffix("k").toLong * 1024
        case mem => mem.toLong
      },
      resultCount = resultCount,
      confName = confName,
      resourceConsumption = Map.empty,
      cost = Map.empty,
      runNumber = 1,
      taskCount = 0,
      stageCount = 0,
      shuffleWriteBytes = 0,
      gcTime = 0,
      memoryUsed = 0,
      planComplexity = Map.empty,
      coordinationCost = 0L,
      schedulerDelay = 0L,
      resultFetchTime = 0L,
      computationCost = 0L,
      networkCost = 0L,
      allTasksExecutionTime = 0L,
      totalRpcBytes = 0L,
      totalRpcMessages = 0L,
      processLocalTasks = 0L,
      nodeLocalTasks = 0L,
      totalInputReadTime = 0L,
      totalInputBytesRead = 0L,
      totalOutputBytesWritten = 0L,
      totalDiskSpillBytes = 0L,
      totalMemorySpillBytes = 0L,
      totalPeakExecutionMemory = 0L,
      totalJvmGCTime = 0L,
      totalExecutorCpuTime = 0L,
      totalExecutorDeserializeCpuTime = 0L,
      totalExecutorDeserializeTime = 0L,
      totalResultSerializationTime = 0L,
      totalResultSize = 0L,
      totalExecutorRunTime = 0L,
      totalExecutorCores = 0L,
      remoteBytesRead = 0L,
      remoteBytesWritten = 0L,
      localBytesRead = 0L,
      localBytesWritten = 0L,
      dpv2OperatorCount = 0,
      dpv2PathCount = 0,
      dpv2JoinDepths = List.empty[Int],
      dpv2ParallelismScore = 0.0,
      dpv2ScaledPartitions = 0,
      dpv2FinalPartitions = 0,
      joinDetails = List.empty
    )
  }

  private def parseScientificNotation(str: String): Double = {
    try {
      // Check if the string contains 'E' or 'e' in the middle
      if (str.matches(".*[Ee].*")) {
        // Split on E/e and handle both parts
        val parts = str.split("[Ee]")
        if (parts.length == 2) {
          val base = parts(0).trim.toDouble
          // Remove any + sign and convert exponent
          val exp = parts(1).trim.replace("+", "").toDouble
          base * Math.pow(10, exp)
        } else {
          str.toDouble // If split didn't result in 2 parts, try direct conversion
        }
      } else {
        str.toDouble // Not in scientific notation, convert directly
      }
    } catch {
      case e: Exception =>
        println(s"Failed to parse number: $str - ${e.getMessage}")
        0.0
    }
  }

  def findOptimalPartition23(
                              spark: SparkSession,
                              planOperators: List[PlanOperator]
                            ): Int = {
    val basePartitionCount = 200
    val minPartitions = 20
    val maxPartitions = 400

    // Calculate total data size across all operators
    val totalDataSize = planOperators.map(_.operatorData).sum

    // Calculate network cost as ratio of shuffle data to total data
    val networkDataSize = planOperators
      .filter(op => op.operatorType.contains("Exchange") ||
        op.operatorType.contains("Join") ||
        op.operatorType.contains("Sort"))
      .map(_.operatorData)
      .sum

    val networkCost: Double = (BigDecimal(networkDataSize) / BigDecimal(totalDataSize)).toDouble

    // Adjust partition count based on network cost ratio
    val adjustedPartitionCount = {
      if (networkCost > 0.7) {
        // High network cost, increase parallelism significantly
        math.min(basePartitionCount * 1.8, maxPartitions)
      } else if (networkCost > 0.5) {
        // Medium-high network cost, increase parallelism
        math.min(basePartitionCount * 1.5, maxPartitions)
      } else if (networkCost > 0.3) {
        // Medium network cost, slight increase in parallelism
        math.min(basePartitionCount * 1.2, maxPartitions)
      } else if (networkCost < 0.1) {
        // Very low network cost, decrease parallelism
        math.max(basePartitionCount * 0.6, minPartitions)
      } else {
        // Balanced costs, keep base partition count
        basePartitionCount
      }
    }.toInt

    adjustedPartitionCount
  }

  def findOptimalPartition_sigmoidfff(
                                       spark: SparkSession,
                                       planOperators: List[PlanOperator],
                                       plan: LogicalPlan
                                     ): Int = {
    // Base values
    val basePartitionCount = 200
    val minPartitions = 20
    val maxPartitions = 400

    // Calculate plan complexity metrics
    val totalOperators = planOperators.size

    // Find operators that might cause shuffle
    val shuffleCausingOperators = planOperators.filter(op =>
      op.operatorType.contains("Exchange") ||
        op.operatorType.contains("ShuffledHashJoin") ||
        op.operatorType.contains("SortMergeJoin") ||
        op.operatorType.contains("Sort") ||
        (op.operatorType.contains("Aggregate") && !op.operatorType.contains("Local"))
    )
    val hasShuffle = shuffleCausingOperators.nonEmpty
    val maxShuffleDepth = if (hasShuffle) shuffleCausingOperators.map(_.operatorDeep).max else 0

    // Find join operators
    val joinOperators = planOperators.filter(_.operatorType.contains("Join"))
    val hasJoin = joinOperators.nonEmpty
    val maxJoinDepth = if (hasJoin) joinOperators.map(_.operatorDeep).max else 0

    // Find aggregation operators
    val aggOperators = planOperators.filter(_.operatorType.contains("Aggregate"))
    val hasAgg = aggOperators.nonEmpty
    val maxAggDepth = if (hasAgg) aggOperators.map(_.operatorDeep).max else 0

    // Calculate maximum depth of the plan
    val maxPlanDepth = planOperators.map(_.operatorDeep).max

    // Calculate partition count based on plan complexity
    val adjustedPartitionCount = {
      // Base complexity factor
      val baseComplexity = 1.0

      // If there are no complex operators, use operatorData
      if (!hasJoin && !hasAgg) {
        // Calculate total data size from operators
        val totalDataSize = planOperators.map(_.operatorData).sum

        // Calculate based on data size
        val dataSizeFactor = if (totalDataSize > 0) {
          if (totalDataSize < 1024 * 1024) 0.2 // < 1MB
          else if (totalDataSize < 1024 * 1024 * 100) 0.3 // < 100MB
          else if (totalDataSize < 1024 * 1024 * 1024) 1.0 // < 1GB
          else if (totalDataSize < 1024 * 1024 * 1024 * 10) 1.5 // < 10GB
          else 2.0 // > 10GB
        } else 0.3 // Default for unknown size

        // Shuffle impact (if any)
        val shuffleImpact = if (hasShuffle) {
          val shuffleCountFactor = shuffleCausingOperators.size * 0.1
          val shuffleDepthFactor = maxShuffleDepth * 0.05
          1.0 + shuffleCountFactor + shuffleDepthFactor
        } else 1.0

        // Calculate final partition count
        val calculatedPartitions = (basePartitionCount * dataSizeFactor * shuffleImpact).toInt
        math.min(math.max(calculatedPartitions, minPartitions), maxPartitions)
      } else {
        // Complex plan (has joins or aggregations)
        // Use complexity-based calculation

        // Join impact
        val joinImpact = if (hasJoin) {
          val joinCountFactor = joinOperators.size * 0.08
          val joinDepthFactor = maxJoinDepth * 0.04
          1.0 + joinCountFactor + joinDepthFactor
        } else 1.0

        // Aggregation impact
        val aggImpact = if (hasAgg) {
          val aggCountFactor = aggOperators.size * 0.06
          val aggDepthFactor = maxAggDepth * 0.03
          1.0 + aggCountFactor + aggDepthFactor
        } else 1.0

        // Shuffle impact
        val shuffleImpact = if (hasShuffle) {
          val shuffleCountFactor = shuffleCausingOperators.size * 0.1
          val shuffleDepthFactor = maxShuffleDepth * 0.05
          1.0 + shuffleCountFactor + shuffleDepthFactor
        } else 1.0

        // Overall plan depth impact
        val depthImpact = 1.0 + (maxPlanDepth * 0.02)

        // Calculate final partition count
        val calculatedPartitions = (basePartitionCount * baseComplexity *
          joinImpact * aggImpact * shuffleImpact * depthImpact).toInt
        math.min(math.max(calculatedPartitions, minPartitions), maxPartitions)
        200
      }
    }

    adjustedPartitionCount
  }

  case class MetricsData(
    taskCount: Long,
    stageCount: Long,
    shuffleWriteBytes: Long,
    gcTime: Long,
    memoryUsed: Long,
    planComplexity: Map[String, Any],
    coordinationCost: Long,
    schedulerDelay: Long,
    resultFetchTime: Long,
    computationCost: Long,
    networkCost: Long,
    totalExecutionTime: Long,
    totalRpcBytes: Long,
    totalRpcMessages: Long,
    processLocalTasks: Long,
    nodeLocalTasks: Long,
    totalInputReadTime: Long,
    totalInputBytesRead: Long,
    totalOutputBytesWritten: Long,
    totalDiskSpillBytes: Long,
    totalMemorySpillBytes: Long,
    totalPeakExecutionMemory: Long,
    totalJvmGCTime: Long,
    totalExecutorCpuTime: Long,
    totalExecutorDeserializeCpuTime: Long,
    totalExecutorDeserializeTime: Long,
    totalResultSerializationTime: Long,
    totalResultSize: Long,
    totalExecutorRunTime: Long,
    totalExecutorCores: Long,
    remoteBytesRead: Long,
    remoteBytesWritten: Long,
    localBytesRead: Long,
    localBytesWritten: Long
  )

  class MetricsCollector extends SparkListener {
    private var taskCount: Long = 0L
    private var stageCount: Long = 0L
    private var shuffleWriteBytes: Long = 0L
    private var gcTime: Long = 0L
    private var memoryUsed: Long = 0L
    private var planComplexity: Map[String, Any] = Map.empty
    private var coordinationCost: Long = 0L
    private var schedulerDelay: Long = 0L
    private var resultFetchTime: Long = 0L
    private var computationCost: Long = 0L
    private var networkCost: Long = 0L
    private var totalExecutionTime: Long = 0L
    private var totalRpcBytes: Long = 0L
    private var totalRpcMessages: Long = 0L
    private var processLocalTasks: Long = 0L
    private var nodeLocalTasks: Long = 0L
    private var totalInputReadTime: Long = 0L
    private var totalInputBytesRead: Long = 0L
    private var totalOutputBytesWritten: Long = 0L
    private var totalDiskSpillBytes: Long = 0L
    private var totalMemorySpillBytes: Long = 0L
    private var totalPeakExecutionMemory: Long = 0L
    private var totalJvmGCTime: Long = 0L
    private var totalExecutorCpuTime: Long = 0L
    private var totalExecutorDeserializeCpuTime: Long = 0L
    private var totalExecutorDeserializeTime: Long = 0L
    private var totalResultSerializationTime: Long = 0L
    private var totalResultSize: Long = 0L
    private var totalExecutorRunTime: Long = 0L
    private var totalExecutorCores: Long = 0L
    private var remoteBytesRead: Long = 0L
    private var remoteBytesWritten: Long = 0L
    private var localBytesRead: Long = 0L
    private var localBytesWritten: Long = 0L

    def getMetrics: MetricsData = {
      MetricsData(
        taskCount = taskCount,
        stageCount = stageCount,
        shuffleWriteBytes = shuffleWriteBytes,
        gcTime = gcTime,
        memoryUsed = memoryUsed,
        planComplexity = planComplexity,
        coordinationCost = coordinationCost,
        schedulerDelay = schedulerDelay,
        resultFetchTime = resultFetchTime,
        computationCost = computationCost,
        networkCost = networkCost,
        totalExecutionTime = totalExecutionTime,
        totalRpcBytes = totalRpcBytes,
        totalRpcMessages = totalRpcMessages,
        processLocalTasks = processLocalTasks,
        nodeLocalTasks = nodeLocalTasks,
        totalInputReadTime = totalInputReadTime,
        totalInputBytesRead = totalInputBytesRead,
        totalOutputBytesWritten = totalOutputBytesWritten,
        totalDiskSpillBytes = totalDiskSpillBytes,
        totalMemorySpillBytes = totalMemorySpillBytes,
        totalPeakExecutionMemory = totalPeakExecutionMemory,
        totalJvmGCTime = totalJvmGCTime,
        totalExecutorCpuTime = totalExecutorCpuTime,
        totalExecutorDeserializeCpuTime = totalExecutorDeserializeCpuTime,
        totalExecutorDeserializeTime = totalExecutorDeserializeTime,
        totalResultSerializationTime = totalResultSerializationTime,
        totalResultSize = totalResultSize,
        totalExecutorRunTime = totalExecutorRunTime,
        totalExecutorCores = totalExecutorCores,
        remoteBytesRead = remoteBytesRead,
        remoteBytesWritten = remoteBytesWritten,
        localBytesRead = localBytesRead,
        localBytesWritten = localBytesWritten
      )
    }

    override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
      taskCount += 1
      val metrics = taskEnd.taskMetrics
      if (metrics != null) {
        // Update CPU metrics
        totalExecutorCpuTime += metrics.executorCpuTime / 1000000 // Convert to milliseconds
        totalExecutorDeserializeCpuTime += metrics.executorDeserializeCpuTime / 1000000
        totalExecutorDeserializeTime += metrics.executorDeserializeTime
        totalResultSerializationTime += metrics.resultSerializationTime
        totalResultSize += metrics.resultSize
        totalExecutorRunTime += metrics.executorRunTime
        // Remove executorCores as it's not available in TaskMetrics

        // Update locality metrics
        if (taskEnd.taskInfo != null) {
          val taskLocality = taskEnd.taskInfo.taskLocality.toString
          taskLocality match {
            case "PROCESS_LOCAL" => processLocalTasks += 1
            case "NODE_LOCAL" => nodeLocalTasks += 1
            case "RACK_LOCAL" => nodeLocalTasks += 1
            case "ANY" => nodeLocalTasks += 1
            case _ => nodeLocalTasks += 1
          }
        } else {
          nodeLocalTasks += 1
        }

        // Update input metrics
        if (metrics.inputMetrics != null) {
          totalInputReadTime += metrics.inputMetrics.bytesRead / 1024
          totalInputBytesRead += metrics.inputMetrics.bytesRead
          localBytesRead += metrics.inputMetrics.bytesRead
        }

        // Update output metrics
        if (metrics.outputMetrics != null) {
          totalOutputBytesWritten += metrics.outputMetrics.bytesWritten
        }

        // Update shuffle metrics
        if (metrics.shuffleReadMetrics != null) {
          totalDiskSpillBytes += metrics.shuffleReadMetrics.localBytesRead
          remoteBytesRead += metrics.shuffleReadMetrics.remoteBytesRead
          localBytesRead += metrics.shuffleReadMetrics.localBytesRead
        }
        if (metrics.shuffleWriteMetrics != null) {
          shuffleWriteBytes += metrics.shuffleWriteMetrics.bytesWritten
          localBytesWritten += metrics.shuffleWriteMetrics.bytesWritten
        }

        // Update memory metrics
        totalPeakExecutionMemory += metrics.peakExecutionMemory
        totalJvmGCTime += metrics.jvmGCTime

        // Calculate coordination cost components
        val executorCoordinationCost = math.max(0, metrics.executorRunTime -
          (metrics.executorCpuTime / 1000000))

        // Calculate scheduler delay using TaskMetrics
        val taskSchedulerDelay = if (metrics != null) {
          metrics.executorDeserializeTime + (metrics.executorDeserializeCpuTime / 1000000)
        } else 0L

        // Calculate result fetch time
        val taskResultFetchTime =
          if (taskEnd.taskInfo != null && taskEnd.taskInfo.gettingResultTime > 0) {
            if (taskEnd.taskInfo.gettingResultTime > taskEnd.taskInfo.finishTime) {
              taskEnd.taskInfo.gettingResultTime - taskEnd.taskInfo.finishTime
            } else 0L
          } else 0L

        // Calculate computation cost (CPU time in milliseconds)
        val taskComputationCost = metrics.executorCpuTime / 1000000

        // Calculate network cost (shuffle read + write in bytes)
        val taskNetworkCost = (if (metrics.shuffleReadMetrics != null) {
          metrics.shuffleReadMetrics.remoteBytesRead
        } else 0L) +
          (if (metrics.shuffleWriteMetrics != null) {
            metrics.shuffleWriteMetrics.bytesWritten
          } else 0L)

        // Update total execution time (already in milliseconds)
        totalExecutionTime += metrics.executorRunTime

        // Update all metrics
        coordinationCost += executorCoordinationCost
        schedulerDelay += taskSchedulerDelay
        resultFetchTime += taskResultFetchTime
        computationCost += taskComputationCost
        networkCost += taskNetworkCost

        // Update RPC metrics
        if (metrics.inputMetrics != null) {
          totalRpcBytes += metrics.inputMetrics.bytesRead
          totalRpcMessages += 1
        }
      }
    }

    override def onStageCompleted(stageCompleted: SparkListenerStageCompleted): Unit = {
      stageCount += 1
    }

    // Alternative approach for collecting executor metrics
    def updateExecutorMetrics(gcTimeValue: Long, memoryUsedValue: Long): Unit = {
      gcTime = gcTimeValue
      memoryUsed = memoryUsedValue
    }

    // Alternative approach for calculating plan complexity
    def updatePlanComplexity(plan: LogicalPlan): Unit = {
      val operators = calculateOperatorMetrics(plan)
      val joinCount = operators.count(_.operatorType.contains("Join"))
      val maxDepth = operators.map(_.operatorDeep).max
      val operatorCount = operators.size
      val parallelism = operators.map(_.parallelOperators.size).sum

      planComplexity = Map(
        "joinCount" -> joinCount,
        "maxDepth" -> maxDepth,
        "operatorCount" -> operatorCount,
        "parallelism" -> parallelism
      )
    }
  }

  def runQuery(
    replicationFactor: Int,
    spark: SparkSession,
    queryName: String,
    confName: String,
    queryString: String,
    conf: Map[String, String],
    scaleValue: Int,
    runNumber: Int = 1
  ): Unit = {
    SparkSession.setActiveSession(spark)
    withSQLConf(conf.toSeq: _*) {
      try {
        // Create and add metrics collector
        val metricsCollector = new MetricsCollector
        spark.sparkContext.addSparkListener(metricsCollector)

        val startTime = System.nanoTime()
        val queryPlan = spark.sql(queryString)
        val explainOutput = spark.sql(s"EXPLAIN COST $queryString")
          .collect().map(_.getString(0)).mkString("\n")

        // Update plan complexity
        metricsCollector.updatePlanComplexity(queryPlan.queryExecution.optimizedPlan)

        // Update executor metrics
        val executorMetrics = spark.sparkContext.getExecutorMemoryStatus
        val totalMemoryUsed = executorMetrics.values.map(_._2).sum
        metricsCollector.updateExecutorMetrics(0L, totalMemoryUsed) // Using 0 for GC time

        val resultCount = queryPlan.count()
        // val resultCount = queryPlan.rdd.mapPartitions(it => Iterator(it.size)).reduce(_ + _)


        val endTime = System.nanoTime()
        val duration = (endTime - startTime) / 1e9

        // Collect metrics
        val metrics = metricsCollector.getMetrics

        // Fetch and parse join info for debugging
        val queryKey = s"${queryName}_${runNumber}"
        val joinInfoStr = spark.conf.get(queryKey, "{}")
        val parsedJson = scala.util.parsing.json.JSON.parseFull(joinInfoStr)
        val joinDetails = parsedJson match {
          case Some(map: Map[_, _]) =>
            map.values.headOption.collect { case l: List[_] => l }.getOrElse(List.empty)
          case _ => List.empty
        }

        // Print query execution results
        println(s"Query: $queryName, Run: $runNumber, Time: ${(duration * 1000).toLong}ms, " +
          s"Result Count: $resultCount, Join Strategy: $confName, " +
          s"Network Cost: ${metrics.networkCost}, Computation Cost: ${metrics.computationCost}, " +
          s"All Tasks Execution Time: ${metrics.totalExecutionTime}ms")

        // Update resource consumption map
        val resourceConsumption = Map(
          "memoryUsed" -> metrics.memoryUsed,
          "shuffleWrite" -> metrics.shuffleWriteBytes
        )

        // Create QueryPerformance object
        val performance = QueryPerformance(
          timestamp = new java.text.SimpleDateFormat("MMdd_HH_mm").format(new java.util.Date()),
          queryName = queryName,
          replication = replicationFactor,
          scale = scaleValue,
          partition = spark.conf.get("spark.sql.shuffle.partitions", "200").toInt,
          executionTime = (duration * 1000).toLong,
          executor = spark.sparkContext.statusTracker.getExecutorInfos.length - 1,
          core = spark.conf.get("spark.executor.cores", "1").toInt,
          executorMemory = spark.conf.get("spark.executor.memory", "1g")
            .toLowerCase(java.util.Locale.ROOT) match {
            case mem if mem.endsWith("g") => mem.stripSuffix("g").toLong * 1024 * 1024 * 1024
            case mem if mem.endsWith("m") => mem.stripSuffix("m").toLong * 1024 * 1024
            case mem if mem.endsWith("k") => mem.stripSuffix("k").toLong * 1024
            case mem => mem.toLong
          },
          resultCount = resultCount,
          confName = confName,
          resourceConsumption = resourceConsumption,
          cost = Map.empty,
          runNumber = runNumber,
          taskCount = metrics.taskCount,
          stageCount = metrics.stageCount,
          shuffleWriteBytes = metrics.shuffleWriteBytes,
          gcTime = metrics.gcTime,
          memoryUsed = metrics.memoryUsed,
          planComplexity = metrics.planComplexity,
          coordinationCost = metrics.coordinationCost,
          schedulerDelay = metrics.schedulerDelay,
          resultFetchTime = metrics.resultFetchTime,
          computationCost = metrics.computationCost,
          networkCost = metrics.networkCost,
          allTasksExecutionTime = metrics.totalExecutionTime,
          totalRpcBytes = metrics.totalRpcBytes,
          totalRpcMessages = metrics.totalRpcMessages,
          processLocalTasks = metrics.processLocalTasks,
          nodeLocalTasks = metrics.nodeLocalTasks,
          totalInputReadTime = metrics.totalInputReadTime,
          totalInputBytesRead = metrics.totalInputBytesRead,
          totalOutputBytesWritten = metrics.totalOutputBytesWritten,
          totalDiskSpillBytes = metrics.totalDiskSpillBytes,
          totalMemorySpillBytes = metrics.totalMemorySpillBytes,
          totalPeakExecutionMemory = metrics.totalPeakExecutionMemory,
          totalJvmGCTime = metrics.totalJvmGCTime,
          totalExecutorCpuTime = metrics.totalExecutorCpuTime,
          totalExecutorDeserializeCpuTime = metrics.totalExecutorDeserializeCpuTime,
          totalExecutorDeserializeTime = metrics.totalExecutorDeserializeTime,
          totalResultSerializationTime = metrics.totalResultSerializationTime,
          totalResultSize = metrics.totalResultSize,
          totalExecutorRunTime = metrics.totalExecutorRunTime,
          totalExecutorCores = metrics.totalExecutorCores,
          remoteBytesRead = metrics.remoteBytesRead,
          remoteBytesWritten = metrics.remoteBytesWritten,
          localBytesRead = metrics.localBytesRead,
          localBytesWritten = metrics.localBytesWritten,
          dpv2OperatorCount = 0,
          dpv2PathCount = 0,
          dpv2JoinDepths = List.empty[Int],
          dpv2ParallelismScore = 0.0,
          dpv2ScaledPartitions = 0,
          dpv2FinalPartitions = 0,
          joinDetails = joinDetails
        )

        // Add results to list
        allResults = performance :: allResults

        // Remove listener
        spark.sparkContext.removeSparkListener(metricsCollector)

      } catch {
        case e: Exception =>
          println(s"Error executing query $queryName: ${e.getMessage}")
          e.printStackTrace()
      }
    }
  }

  private def explainQuery(
                            spark: SparkSession,
                            queryName: String,
                            confName: String,
                            query: String,
                            conf: Map[String, String]): Unit = {
    SparkSession.setActiveSession(spark)
    withSQLConf(conf.toSeq: _*) {
      try {

        explainQuery(spark, queryName, confName, query)

        tryPrintConf(spark, SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key)
        tryPrintConf(spark, SQLConf.PREFER_SORTMERGEJOIN.key)
        tryPrintConf(spark, "spark.sql.join.forceApplyShuffledHashJoin")
        tryPrintConf(spark, SQLConf.ADAPTIVE_EXECUTION_ENABLED.key)

      } catch {
        case e: Throwable =>
          val configs = conf.map {
            case (k, v) => s"$k=$v"
          }
          throw new Exception(s"${e.getMessage}\nError using configs:\n${configs.mkString("\n")}")
      }
    }
  }

  val shuffleSortJoinConf = Map(
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
    SQLConf.PREFER_SORTMERGEJOIN.key -> "true",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")

  val staticBroadcastHashJoinConf = Map(
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10485760",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")

  val shuffleHashJoinConf = Map(
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
    "spark.sql.join.forceApplyShuffledHashJoin" -> "true",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")

  val aqeJoinConf = Map(
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10485760",
    SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "false",
    SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
    SQLConf.SKEW_JOIN_ENABLED.key -> "false",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true")

  val aqeRelJoinConf = Map(
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10485760",
    SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "false",
    SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
    SQLConf.SKEW_JOIN_ENABLED.key -> "false",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
    SQLConf.ADAPTIVE_COST_JOIN_ENABLE.key -> "true")

  val aqeRelJoinW10Conf = Map(
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10485760",
    SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "false",
    SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
    SQLConf.SKEW_JOIN_ENABLED.key -> "false",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
    SQLConf.ADAPTIVE_COST_JOIN_ENABLE.key -> "true",
    SQLConf.ADAPTIVE_NETWORK_WEIGHT.key -> "10")

  val aqeRelJoinW100Conf = Map(
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10485760",
    SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "false",
    SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
    SQLConf.SKEW_JOIN_ENABLED.key -> "false",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
    SQLConf.ADAPTIVE_COST_JOIN_ENABLE.key -> "true",
    SQLConf.ADAPTIVE_NETWORK_WEIGHT.key -> "100")

  val dp = Map(
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10485760",
    SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "false",
    SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
    SQLConf.SKEW_JOIN_ENABLED.key -> "false",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
    SQLConf.ADAPTIVE_COST_JOIN_ENABLE.key -> "true",
    SQLConf.ADAPTIVE_NETWORK_WEIGHT.key -> "100"
  )

  val dpW10 = Map(
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10485760",
    SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "false",
    SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
    SQLConf.SKEW_JOIN_ENABLED.key -> "false",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
    SQLConf.ADAPTIVE_COST_JOIN_ENABLE.key -> "true",
    SQLConf.ADAPTIVE_NETWORK_WEIGHT.key -> "10",
    "spark.sql.cbo.enabled" -> "true",
    "spark.sql.statistics.histogram.enabled" -> "true",
    "spark.sql.statistics.histogram.numBins" -> "254"
  )

  val dpW100 = Map(
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10485760",
    SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "false",
    SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
    SQLConf.SKEW_JOIN_ENABLED.key -> "false",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
    SQLConf.ADAPTIVE_COST_JOIN_ENABLE.key -> "true",
    SQLConf.ADAPTIVE_NETWORK_WEIGHT.key -> "100"
  )

  val strConfMap = Map(
    "ShuffleSortJoin" -> shuffleSortJoinConf,
    "ShuffleHashJoin" -> shuffleHashJoinConf,
    "AQEJoin" -> aqeJoinConf,
    "RelJoin" -> aqeRelJoinConf,
    "RelJoinW100" -> aqeRelJoinW100Conf,
    "RelJoinW10" -> aqeRelJoinW10Conf,
    "dpW100" -> dpW100,
    "dpW10" -> dpW10,
    "dp" -> dp
  )

  def updateTableStatistics(spark: SparkSession): Unit = {
    // scalastyle:off println
    tableNames.foreach { tableName =>
      spark.sql(s"ANALYZE TABLE $tableName COMPUTE STATISTICS")
      spark.sql(s"ANALYZE TABLE $tableName COMPUTE STATISTICS FOR ALL COLUMNS")
    }
    println("Statistics update completed.")
    // scalastyle:on println
  }

  def main(args: Array[String]): Unit = {
    val options = (0 to 5).map(i => if (i < args.length) Some(args(i)) else None)

    options.toArray match {
      case Array(dataPath, c, join, times, scale, replicationFactor) =>
        tpcdsDataPath = dataPath.getOrElse("")
        command = c.getOrElse("execute")
        joinStr = join.getOrElse("RelJoin")
        runTimes = times.getOrElse("1").toInt
        scaleValue = scale.getOrElse("1").toInt
        replicationFactorValue = replicationFactor.getOrElse("1").toInt
      case Array(dataPath, inject) =>
        tpcdsDataPath = dataPath.getOrElse("")
        injectStats = JBoolean.valueOf(inject.getOrElse("true"))
      case _ =>
        System.err.print("Usage: TPCDSRun dataPath injectStats\n")
        System.exit(1)
    }

    // Create timestamp for the experiment
    val timestamp = new java.text.SimpleDateFormat("MMdd_HH_mm").format(new java.util.Date())

    val allJoinConfCombinations = (1 to runTimes)
      .map(_ => strConfMap.getOrElse(joinStr, aqeRelJoinConf))

    val sparkBuilder = SparkSession
      .builder
      .appName(getClass.getName)
      .config("spark.hadoop.yarn.resourcemanager.hostname", "master")
      .config("spark.hadoop.yarn.resourcemanager.address", "master:8032")
      .config("spark.yarn.stagingDir", "hdfs://master:54310/")
      .config("spark.master", "yarn")
      .config("spark.driver.host", "master")

    val spark = sparkBuilder.getOrCreate();


    val joinConfs: Seq[Map[String, String]] = {
      sys.env.get("SPARK_TPCDS_JOIN_CONF").map { s =>
        val p = new java.util.Properties()
        p.load(new java.io.StringReader(s))
        Seq(p.asScala.toMap)
      }.getOrElse(allJoinConfCombinations)
    }

    if (tpcdsDataPath.nonEmpty && !tpcdsDataPath.startsWith("hdfs:")) {
      val nonExistentTables = tableNames.filterNot { tableName =>
        Files.exists(Paths.get(s"${tpcdsDataPath}/$tableName"))
      }
      if (nonExistentTables.nonEmpty) {
        throw new Exception(s"Non-existent TPCDS table paths found in ${tpcdsDataPath}: " +
          nonExistentTables.mkString(", "))
      }
    }

    if (tpcdsDataPath.nonEmpty) {
      try {
        // Setup tables and statistics once
        createTables(spark)
        updateTableStatistics(spark)

        val tpcdsQueries1 = List("q1", "q2", "q3", "q4", "q5", "q6")
        val tpcdsQueries2 = List("q7", "q8", "q9", "q10", "q11", "q12")
        val tpcdsQueries3 = List("q13", "q14a", "q15", "q16")
        val tpcdsQueries4 = List("q17", "q18", "q19", "q20", "q21")
        val tpcdsQueries5 = List("q22", "q23a", "q24a")
        val tpcdsQueries6 = List("q25", "q26", "q27", "q28", "q29")
        val tpcdsQueries7 = List("q30", "q31", "q32", "q33", "q34", "q35", "q36")
        val tpcdsQueries8 = List("q37", "q38", "q39a", "q40")
        val tpcdsQueries9 = List("q41", "q42", "q43", "q44", "q45")
        val tpcdsQueries10 = List("q46", "q47", "q48", "q49", "q50")
        val tpcdsQueries11 = List("q51", "q52", "q53", "q54", "q55")
        val tpcdsQueries12 = List("q56" ,"q57", "q58", "q59", "q60")
        val tpcdsQueries13 = List("q61", "q62", "q63", "q64" ,"q65", "q66")
        val tpcdsQueries14 = List("q67", "q68", "q69" ,"q70", "q71", "q72")
        val tpcdsQueries15 = List("q73", "q74", "q75", "q76", "q77")
        val tpcdsQueries16 = List("q78", "q79", "q80", "q81", "q82")
        val tpcdsQueries17 = List("q83", "q84", "q85", "q86", "q87")
        val tpcdsQueries18 = List("q88", "q89", "q90", "q91", "q92")
        val tpcdsQueries19 = List("q93", "q94", "q95", "q96", "q97")
        val tpcdsQueries20 = List("q98", "q99")

        val fastQueries = List("q1", "q2", "q3","q5","q12", "q13", "q18", "q2", "q20",
          "q10","q11" ,"q21", "q26", "q27", "q3", "q32", "q36", "q41", "q42", "q43",
          "q44", "q52", "q53", "q55", "q59", "q62", "q63", "q66", "q68",
          "q7", "q70", "q71", "q73", "q79", "q8", "q83", "q86",
          "q89", "q9", "q90", "q91", "q92", "q96", "q98", "q99")

        val slowQueries = List("q4","q15", "q16", "q19", "q22",
          "q28", "q30", "q31", "q33", "q38", "q39a",
          "q39b", "q40", "q45", "q46", "q47", "q48", "q49",
          "q6","q51", "q56", "q57", "q58", "q60", "q61",
          "q65", "q76", "q80", "q81", "q84", "q85", "q87", "q88",
          "q93", "q94", "q97")

        val finalQueries = tpcdsQueries1 ++ tpcdsQueries2 ++ tpcdsQueries3 ++
        tpcdsQueries4 ++ tpcdsQueries5 ++ tpcdsQueries6 ++ tpcdsQueries7 ++
          tpcdsQueries8 ++ tpcdsQueries9 ++ tpcdsQueries10 ++ tpcdsQueries11 ++
          tpcdsQueries12 ++ tpcdsQueries13 ++ tpcdsQueries14 ++ tpcdsQueries15 ++
          tpcdsQueries16 ++ tpcdsQueries17 ++ tpcdsQueries18 ++ tpcdsQueries19

        val finalQueries1 = List("q4")
        val finalQueries2 = List("q5")
        val finalQueries3 = List("q6", "q7")
        val finalQueries4 = List("q8", "q9", "q11")
        val finalQueries5 = List("q14a", "q14b")
        val finalQueries55 = List("q19", "q23a", "q23b", "q24a", "q24b")
        val finalQueries6 = List("q30","q31","q32")
        val finalQueries7 = List("q33")
        val finalQueries8 = List("q29", "q34", "q35")
        val finalQueries9 = List("q42")
        val finalQueries10 = List("q1", "q2", "q3", "q10", "q12", "q13",
          "q15", "q16", "q17", "q18", "q20",
          "q21", "q22", "q25", "q26", "q27", "q28", "q36", "q37", "q38", "q39a", "q39b", "q40",
          "q41", "q43", "q44", "q45", "q46", "q47", "q48", "q49", "q50")
        val finalQueries11 = List("q51","q52")
        val finalQueries12 = List("q53","q54","q55")
        val finalQueries13 = List("q60","q61","q62")
        val finalQueries14 = List("q67","q71")
        val finalQueries15 = List("q56", "q57", "q58", "q59", "q63")
        val finalQueries16 = List("q64", "q65", "q66", "q68", "q69")
        val finalQueries17 = List("q70","q73", "q74", "q75", "q76")
        val finalQueries18 = List("q78", "q79", "q80","q81")
        val finalQueries19 = List("q82", "q83", "q84", "q85", "q86", "q87", "q88", "q89", "q90",
          "q91", "q92", "q93", "q94", "q95", "q96", "q97", "q98", "q99")

        val finalQueries20 = List("q72")

        val heavyQs1 = List("q14a", "q14b", "q23a", "q23b",
          "q29", "q4", "q42", "q5", "q52", "q55", "q56")

        val heavyQs2 = List("q11", "q14a", "q14b","q17", "q23a", "q23b","q24a",
          "q24b","q25", "q29", "q39a", "q39b","q4", "q47", "q51", "q64", "q67",
          "q74", "q75", "q78", "q80", "q88", "q93", "q95"
        )

        val heavyQs3 = List("q72")

        val lightQs1 = List("q1", "q2", "q3", "q5", "q6", "q7", "q8",
          "q9", "q10", "q12", "q13", "q15", "q16", "q18", "q19", "q20",
          "q21", "q22", "q26", "q27", "q28", "q30", "q31", "q32", "q33",
          "q34", "q35", "q36", "q37", "q38", "q39a", "q39b", "q40", "q41",
          "q42", "q43", "q44", "q45", "q46", "q48", "q49", "q50", "q52",
          "q53", "q54", "q55", "q56", "q57", "q58", "q59", "q60", "q61",
          "q62", "q63", "q65", "q66", "q68", "q69", "q70", "q71", "q73",
          "q76", "q77", "q79", "q81", "q82", "q83", "q84", "q85", "q86",
          "q87", "q89", "q90", "q91", "q92", "q94", "q96", "q97", "q98",
          "q99")

        val lightQs2 = List("q95")

        val skipQueries: Set[String] = if (joinStr == "dp" || joinStr == "ShuffleHashJoin"
        || joinStr == "ShuffleSortJoin") {
          Set("q72", "q95") }
        else Set.empty[String]

        var temp = finalQueries16 ++ finalQueries17 ++ finalQueries18 ++ finalQueries19
        var patlama = tpcdsQueries15 ++ tpcdsQueries16 ++ tpcdsQueries17 ++ tpcdsQueries18 ++
        tpcdsQueries19 ++ tpcdsQueries20

        val s50r0 = List("q14a","q14b","q23a","q23b","q24a","q24b","q39a","q39b","q72","q83","q84","q85","q86","q87","q88","q89","q90","q91","q92","q93","q94","q95","q96","q97","q98","q99")
        val s50r1 = List("q14a")

        for (name <- tpcdsQueries) { // heavyQs2 lightQs1
          if (skipQueries.contains(name)) {
            println(s"Skipping query: $name")
          } else {
            val queryString = resourceToString(s"tpcds/$name.sql",
              classLoader = Thread.currentThread().getContextClassLoader)

            if (command == "execute") {
              spark.conf.set("query", name)
              spark.conf.set("spark.sql.conf.name", name)

              for (runNum <- 1 to runTimes) {
                // Simple GC + waiting pattern
                System.gc()
                Thread.sleep(1000)

                spark.conf.set("runNumber", runNum.toString)

                runQuery(
                  replicationFactorValue,
                  spark,
                  name,
                  joinStr,
                  queryString,
                  strConfMap(joinStr),
                  scaleValue,
                  runNumber = runNum
                )
              }

            } else if (command == "explain") {
              explainQuery(spark, name, joinStr, queryString, strConfMap(joinStr))
            }
          }
        }


      } finally {
        // Write all results to a single JSON file
        val outputFile = new java.io.File(s"results_${timestamp}_${joinStr}.json")
        val writer = new java.io.FileWriter(outputFile)
        try {
          writer.write("[\n")
          writer.write(allResults.map(_.toString).mkString(",\n"))
          writer.write("\n]")
        } finally {
          writer.close()
        }

        dropTables(spark)
        spark.stop()
      }
    } else {
      print("skipped because env `SPARK_TPCDS_DATA` is not set.\n")
    }
  }

  def calculateOperatorMetrics(plan: LogicalPlan): List[PlanOperator] = {
    var operators = List[PlanOperator]()
    var operatorIdCounter = 0

    def getHeight(node: LogicalPlan): Int = {
      if (node.children.isEmpty) 0
      else 1 + node.children.map(getHeight).max
    }

    def traverse(node: LogicalPlan, depth: Int, parentId: Option[Int] = None): Unit = {
      val operatorName = node match {
        case j: Join => s"${j.getClass.getSimpleName}Join"
        case _: GlobalLimit => "GlobalLimit"
        case _: LocalLimit => "LocalLimit"
        case r: LogicalRelation => s"Relation:${r.getClass.getSimpleName}"
        case _ => node.getClass.getSimpleName.replaceAll("Exec$", "")
      }

      val height = getHeight(node)
      val sizeInBytes = node.stats.sizeInBytes
      val currentId = operatorIdCounter
      operatorIdCounter += 1

      // Find parallel operators (operators at the same depth that can run in parallel)
      val parallelOps = operators.filter(op =>
        op.operatorDeep == depth &&
          op.operatorId != currentId
      ).map(_.operatorId).toSet

      operators = PlanOperator(
        operatorData = sizeInBytes,
        operatorRow = 0.0, // We'll calculate this later
        operatorHeight = height,
        operatorDeep = depth,
        operatorId = currentId,
        parentId = parentId,
        parallelOperators = parallelOps,
        operatorType = operatorName
      ) :: operators

      // Process children with current operator as parent
      node.children.foreach(child => traverse(child, depth + 1, Some(currentId)))
    }

    traverse(plan, 0)
    operators.reverse
  }
}

//scalastyle:off