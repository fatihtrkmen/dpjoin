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
// scalastyle:off
package org.apache.spark.sql.execution.cost

import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

class CostModel(sqlConf: org.apache.spark.sql.internal.SQLConf) {
  // Reduce memory usage ratio from 0.5 to 0.2 (safer)
  private val memoryUsageRatio = 0.2
  
  private def log2(num : BigInt) : BigInt = {
    if (num <= 1) 0 else BigDecimal(math.log(num.doubleValue()) / math.log(2.0)).toBigInt
  }

  // New method: Calculate dynamic initial parallelism
  private def calculateInitialParallelism(dataSizeMB: BigInt, executorMemoryMB: BigInt): BigDecimal = {
    val usableMemoryMB = (executorMemoryMB.toDouble * memoryUsageRatio).toLong
    val initialParallelism = BigDecimal(dataSizeMB.toDouble / usableMemoryMB)
    // Limit to minimum 0.1, maximum 4.0
    math.max(0.05, math.min(0.1, initialParallelism.toDouble))
  }

  def costOfBroadcastHashJoin(left: LogicalPlan, right: LogicalPlan): (BigInt, Int) = {
    val leftSize = left.stats.sizeInBytes
    val rightSize = right.stats.sizeInBytes
    if (leftSize > sqlConf.adaptiveMaxValidCost || rightSize > sqlConf.adaptiveMaxValidCost) {
      return (-1, sqlConf.numShufflePartitions)
    }

    val smaller = leftSize.min(rightSize)
    val dataSizeMB = (leftSize + rightSize) / (1024 * 1024)
    val executorMemoryMB = BigInt(10 * 1024)

    // Calculate dynamic initial parallelism
    val initialParallelism = calculateInitialParallelism(dataSizeMB, executorMemoryMB)
    val numPartitions = BigInt(sqlConf.numShufflePartitions)

    // Locality effect (0.0 - 1.0, where 1.0 means perfect locality)
    val localityEffect = BigDecimal(0.25)

    // Constants for saturation detection
    val BASE_PARTITIONS = BigInt(200)
    val complexity = getOperatorCount(left) + getOperatorCount(right)
    val adaptiveEpsilon = BigDecimal(1.0 / complexity.toDouble)

    // Variables to track previous values
    var prevCompCost = BigInt(0)
    var prevNetworkCost = BigInt(0)
    var prevCoordinationCost = BigInt(0)
    var prevScore = BigDecimal(0)
    var bestPartitions = numPartitions
    var bestScore = BigDecimal(0)

    val replicationFactor = BigInt(4) // Default replication factor
    val operatorCount = getOperatorCount(left) + getOperatorCount(right)
    val operatorCost = BigInt((1.45 * 1024).toLong)
    val nodeCount = BigInt(4) // Default replication factor

    // Find optimal partition count in parallelism range
    for (parallelism <- initialParallelism to BigDecimal(4.0) by BigDecimal(0.1)) {
      val partitions = if (parallelism > BigDecimal(1)) {
        BigInt(200)
      } else {
        (parallelism * BigDecimal(BASE_PARTITIONS)).toBigInt
      }

      // Computation cost: smaller / partitions
      val compCost = smaller / partitions

      // Network cost: smaller * partitions * replication_factor / 4
      val networkCost = smaller * (nodeCount - 1) * (1 - (replicationFactor / BigInt(4)))
      val coordinationCost = operatorCount * operatorCost

      // Calculate relative changes
      val compChange = if (prevCompCost > BigInt(0)) {
        BigDecimal(compCost - prevCompCost) / BigDecimal(prevCompCost)
      } else BigDecimal(0)

      val networkChange = if (prevNetworkCost > BigInt(0)) {
        BigDecimal(networkCost - prevNetworkCost) / BigDecimal(prevNetworkCost)
      } else BigDecimal(0)

      val coordinationChange = if (prevCoordinationCost > BigInt(0)) {
        BigDecimal(coordinationCost - prevCoordinationCost) / BigDecimal(prevCoordinationCost)
      } else BigDecimal(0)

      // Calculate score
      val score = BigDecimal(1) -
        (compChange.abs + networkChange.abs + coordinationChange.abs) / BigDecimal(3)

      // Update previous values
      prevCompCost = compCost
      prevNetworkCost = networkCost
      prevCoordinationCost = coordinationCost

      // Check saturation
      val scoreImprovement = score - prevScore
      if (scoreImprovement.abs < adaptiveEpsilon) {
        // Saturation detected, calculate final costs and return
        val finalCompCost = smaller / partitions
        val finalNetworkCost = smaller * (nodeCount - 1) * (1 - (replicationFactor / BigInt(4)))
        val finalCoordinationCost = operatorCount * operatorCost
        val totalCost = finalCompCost + finalNetworkCost + finalCoordinationCost
        println(s"Complexity: $complexity, Selected bh partition count: $parallelism")
        return (totalCost, partitions.toInt)
      }

      // Update prevScore at the end of iteration
      prevScore = score
    }

    // Calculate final costs with best partition count
    // Saturation detected, calculate final costs and return
    val finalCompCost = smaller / 200
    val finalNetworkCost = smaller * (nodeCount - 1) * (1 - (replicationFactor / BigInt(4)))
    val finalCoordinationCost = operatorCount * operatorCost
    val totalCost = finalCompCost + finalNetworkCost + finalCoordinationCost
    println(s"Complexity: $complexity, Selected bh partition count: $bestPartitions")
    return (totalCost, bestPartitions.toInt)
  }

  def costOfShuffleHashJoin(left: LogicalPlan, right: LogicalPlan) : (BigInt, Int) = {
    val leftSize = left.stats.sizeInBytes
    val rightSize = right.stats.sizeInBytes
    if (leftSize > sqlConf.adaptiveMaxValidCost || rightSize > sqlConf.adaptiveMaxValidCost) {
      return (-1, sqlConf.numShufflePartitions)
    }
    val smaller = leftSize.min(rightSize)
    val dataSizeMB = (leftSize + rightSize) / (1024 * 1024)
    val executorMemoryMB = BigInt(10 * 1024)
    
    // Calculate dynamic initial parallelism
    val initialParallelism = calculateInitialParallelism(dataSizeMB, executorMemoryMB)
    val numPartitions = BigInt(sqlConf.numShufflePartitions)

    // Constants for saturation detection
    val BASE_PARTITIONS = BigInt(200)
    val complexity = getOperatorCount(left) + getOperatorCount(right)
    val adaptiveEpsilon = BigDecimal(1.0 / complexity.toDouble)

    // Variables to track previous values
    var prevCompCost = BigInt(0)
    var prevNetworkCost = BigInt(0)
    var prevCoordinationCost = BigInt(0)
    var prevScore = BigDecimal(0)
    var bestPartitions = numPartitions
    var bestScore = BigDecimal(0)

    val replicationFactor = BigInt(4) // Default replication factor
    // Coordination cost: 1.45KB per operator
    val operatorCount = getOperatorCount(left) + getOperatorCount(right)
    val operatorCost = BigInt((1.45 * 1024).toLong) // 1.45KB per operator
    val nodeCount = BigInt(4) // Default replication factor

    // Find optimal partition count in parallelism range
    for (parallelism <- initialParallelism to BigDecimal(4.0) by BigDecimal(0.1)) {
      val partitions = if (parallelism > BigDecimal(1)) {
        BigInt(200)
      } else {
        (parallelism * BigDecimal(BASE_PARTITIONS)).toBigInt
      }

      // Computation cost: smaller / partitions
      val compCost = (leftSize + rightSize) / partitions

      // Network cost: smaller * nodeCount * (1 - replicationFactor/4)
      val networkCost = (leftSize + rightSize) * (nodeCount - 1) * (1 - (replicationFactor / BigInt(4)))

      // Coordination cost: 1.45KB per operator
      val coordinationCost = operatorCount * operatorCost

      // Calculate relative changes
      val compChange = if (prevCompCost > BigInt(0)) {
        BigDecimal(compCost - prevCompCost) / BigDecimal(prevCompCost)
      } else BigDecimal(0)

      val networkChange = if (prevNetworkCost > BigInt(0)) {
        BigDecimal(networkCost - prevNetworkCost) / BigDecimal(prevNetworkCost)
      } else BigDecimal(0)

      val coordinationChange = if (prevCoordinationCost > BigInt(0)) {
        BigDecimal(coordinationCost - prevCoordinationCost) / BigDecimal(prevCoordinationCost)
      } else BigDecimal(0)

      // Calculate score
      val score = BigDecimal(1) -
        (compChange.abs + networkChange.abs + coordinationChange.abs) / BigDecimal(3)

      // Update previous values
      prevCompCost = compCost
      prevNetworkCost = networkCost
      prevCoordinationCost = coordinationCost

      // Check saturation
      val scoreImprovement = score - prevScore
      if (scoreImprovement.abs < adaptiveEpsilon) {
        // Saturation detected, calculate final costs and return
        val finalCompCost = (leftSize + rightSize) / partitions
        val finalNetworkCost = (leftSize + rightSize) * (nodeCount - 1) * (1 - (replicationFactor / BigInt(4)))
        val finalCoordinationCost = operatorCount * operatorCost
        val totalCost = finalCompCost + finalNetworkCost + finalCoordinationCost
        println(s"Complexity: $complexity, Selected sh partition count: $parallelism")
        return (totalCost, partitions.toInt)
      }

      // Update prevScore at the end of iteration
      prevScore = score
    }

    // Saturation detected, calculate final costs and return
    val finalCompCost = (leftSize + rightSize) / 200
    val finalNetworkCost = (leftSize + rightSize) * (nodeCount - 1) * (1 - (replicationFactor / BigInt(4)))
    val finalCoordinationCost = operatorCount * operatorCost
    val totalCost = finalCompCost + finalNetworkCost + finalCoordinationCost
    println(s"Complexity: $complexity, Selected sh partition count: $bestPartitions")
    return (totalCost, bestPartitions.toInt)
  }

  def costOfSortMerge(left: LogicalPlan, right: LogicalPlan) : (BigInt, Int) = {
    val leftSize = left.stats.sizeInBytes
    val rightSize = right.stats.sizeInBytes
    if (leftSize > sqlConf.adaptiveMaxValidCost || rightSize > sqlConf.adaptiveMaxValidCost) {
      return (-1, sqlConf.numShufflePartitions)
    }
    val leftRow: BigInt = left.stats.rowCount.getOrElse(1)
    val rightRow: BigInt = right.stats.rowCount.getOrElse(1)
    val dataSizeMB = (leftSize + rightSize) / (1024 * 1024)
    val executorMemoryMB = BigInt(10 * 1024)
    
    // Calculate dynamic initial parallelism
    val initialParallelism = calculateInitialParallelism(dataSizeMB, executorMemoryMB)
    val numPartitions = BigInt(sqlConf.numShufflePartitions)

    // Constants for saturation detection
    val BASE_PARTITIONS = BigInt(200)
    val complexity = getOperatorCount(left) + getOperatorCount(right)
    val adaptiveEpsilon = BigDecimal(1.0 / complexity.toDouble)

    // Variables to track previous values
    var prevCompCost = BigInt(0)
    var prevNetworkCost = BigInt(0)
    var prevCoordinationCost = BigInt(0)
    var prevScore = BigDecimal(0)
    var bestPartitions = numPartitions
    var bestScore = BigDecimal(0)

    val replicationFactor = BigInt(4) // Default replication factor
    // Coordination cost: 1.45KB per operator
    val operatorCount = getOperatorCount(left) + getOperatorCount(right)
    val operatorCost = BigInt((1.45 * 1024).toLong) // 1.45KB per operator
    val nodeCount = BigInt(4) // Default replication factor

    // Find optimal partition count in parallelism range
    for (parallelism <- initialParallelism to BigDecimal(4.0) by BigDecimal(0.1)) {
      val partitions = if (parallelism > BigDecimal(1)) {
        BigInt(200)
      } else {
        (parallelism * BigDecimal(BASE_PARTITIONS)).toBigInt
      }

      // Computation cost: sort cost + merge cost
      val compCost = leftSize * log2(leftRow / partitions) +
        rightSize * log2(rightRow / partitions) + leftSize + rightSize

      // Network cost: shuffle cost
      val networkCost = (leftSize + rightSize) *
        (nodeCount -1) * (1 - (replicationFactor / BigInt(4)))

      // Coordination cost: 1.45KB per operator
      val coordinationCost = operatorCount * operatorCost

      // Calculate relative changes
      val compChange = if (prevCompCost > BigInt(0)) {
        BigDecimal(compCost - prevCompCost) / BigDecimal(prevCompCost)
      } else BigDecimal(0)

      val networkChange = if (prevNetworkCost > BigInt(0)) {
        BigDecimal(networkCost - prevNetworkCost) / BigDecimal(prevNetworkCost)
      } else BigDecimal(0)

      val coordinationChange = if (prevCoordinationCost > BigInt(0)) {
        BigDecimal(coordinationCost - prevCoordinationCost) / BigDecimal(prevCoordinationCost)
      } else BigDecimal(0)

      // Calculate score
      val score = BigDecimal(1) -
        (compChange.abs + networkChange.abs + coordinationChange.abs) / BigDecimal(3)

      // Update previous values
      prevCompCost = compCost
      prevNetworkCost = networkCost
      prevCoordinationCost = coordinationCost

      // Check saturation
      val scoreImprovement = score - prevScore
      if (scoreImprovement.abs < adaptiveEpsilon) {
        // Saturation detected, calculate final costs and return
        val finalCompCost = leftSize * log2(leftRow / partitions) +
          rightSize * log2(rightRow / partitions) + leftSize + rightSize
        val finalNetworkCost = (leftSize + rightSize) *
          (nodeCount - 1) * (1 - (replicationFactor / BigInt(4)))
        val finalCoordinationCost = operatorCount * operatorCost
        val totalCost = finalCompCost + finalNetworkCost + finalCoordinationCost
        println(s"Complexity: $complexity, Selected sm partition count: $parallelism")
        return (totalCost, partitions.toInt)
      }

      // Update prevScore at the end of iteration
      prevScore = score
    }

    // Saturation detected, calculate final costs and return
    val finalCompCost = leftSize * log2(leftRow / 200) +
      rightSize * log2(rightRow / 200) + leftSize + rightSize
    val finalNetworkCost = (leftSize + rightSize) *
      (nodeCount - 1) * (1 - (replicationFactor / BigInt(4)))
    val finalCoordinationCost = operatorCount * operatorCost
    val totalCost = finalCompCost + finalNetworkCost + finalCoordinationCost
    println(s"Complexity: $complexity, Selected sm partition count: $bestPartitions")
    return (totalCost, bestPartitions.toInt)
  }

  def costOfBroadcastNL(left: LogicalPlan, right: LogicalPlan) : (BigInt, Int) = {
    val leftSize = left.stats.sizeInBytes
    val rightSize = right.stats.sizeInBytes
    if (leftSize > sqlConf.adaptiveMaxValidCost || rightSize > sqlConf.adaptiveMaxValidCost) {
      return (-1, sqlConf.numShufflePartitions)
    }
    val leftRow: BigInt = left.stats.rowCount.getOrElse(1)
    val rightRow: BigInt = right.stats.rowCount.getOrElse(1)
    val smaller = leftSize.min(rightSize)
    val bigger = leftSize.max(rightSize)
    val rowOfBiggerSide = if (leftSize == bigger) leftRow else rightRow
    val dataSizeMB = (leftSize + rightSize) / (1024 * 1024)
    val executorMemoryMB = BigInt(10 * 1024)
    
    // Calculate dynamic initial parallelism
    val initialParallelism = calculateInitialParallelism(dataSizeMB, executorMemoryMB)
    val numPartitions = BigInt(sqlConf.numShufflePartitions)

    // Constants for saturation detection
    val BASE_PARTITIONS = BigInt(200)
    val complexity = getOperatorCount(left) + getOperatorCount(right)
    val adaptiveEpsilon = BigDecimal(1.0 / complexity.toDouble)

    // Variables to track previous values
    var prevCompCost = BigInt(0)
    var prevNetworkCost = BigInt(0)
    var prevCoordinationCost = BigInt(0)
    var prevScore = BigDecimal(0)
    var bestPartitions = numPartitions
    var bestScore = BigDecimal(0)

    val replicationFactor = BigInt(4) // Default replication factor
    // Coordination cost: 1.45KB per operator
    val operatorCount = getOperatorCount(left) + getOperatorCount(right)
    val operatorCost = BigInt((1.45 * 1024).toLong) // 1.45KB per operator
    val nodeCount = BigInt(4) // Default replication factor

    // Find optimal partition count in parallelism range
    for (parallelism <- initialParallelism to BigDecimal(4.0) by BigDecimal(0.1)) {
      val partitions = if (parallelism > BigDecimal(1)) {
        BigInt(200)
      } else {
        (parallelism * BigDecimal(BASE_PARTITIONS)).toBigInt
      }

      // Computation cost: bigger + rowOfBiggerSide * smaller
      val compCost = bigger + rowOfBiggerSide * smaller

      // Network cost: smaller * (nodeCount-1) * (1 - replicationFactor/4)
      val networkCost = smaller * (nodeCount - 1) * (1 - (replicationFactor / BigInt(4)))

      // Coordination cost: 1.45KB per operator
      val coordinationCost = operatorCount * operatorCost

      // Calculate relative changes
      val compChange = if (prevCompCost > BigInt(0)) {
        BigDecimal(compCost - prevCompCost) / BigDecimal(prevCompCost)
      } else BigDecimal(0)

      val networkChange = if (prevNetworkCost > BigInt(0)) {
        BigDecimal(networkCost - prevNetworkCost) / BigDecimal(prevNetworkCost)
      } else BigDecimal(0)

      val coordinationChange = if (prevCoordinationCost > BigInt(0)) {
        BigDecimal(coordinationCost - prevCoordinationCost) / BigDecimal(prevCoordinationCost)
      } else BigDecimal(0)

      // Calculate score
      val score = BigDecimal(1) -
        (compChange.abs + networkChange.abs + coordinationChange.abs) / BigDecimal(3)

      // Update previous values
      prevCompCost = compCost
      prevNetworkCost = networkCost
      prevCoordinationCost = coordinationCost

      // Check saturation
      val scoreImprovement = score - prevScore
      if (scoreImprovement.abs < adaptiveEpsilon) {
        // Saturation detected, calculate final costs and return
        val finalCompCost = bigger + rowOfBiggerSide * smaller
        val finalNetworkCost = smaller * (nodeCount - 1) * (1 - (replicationFactor / BigInt(4)))
        val finalCoordinationCost = operatorCount * operatorCost
        val totalCost = finalCompCost + finalNetworkCost + finalCoordinationCost
        println(s"Complexity: $complexity, Selected bnl partition count: $parallelism")
        return (totalCost, partitions.toInt)
      }

      // Update prevScore at the end of iteration
      prevScore = score
    }

    // Saturation detected, calculate final costs and return
    val finalCompCost = bigger + rowOfBiggerSide * smaller
    val finalNetworkCost = smaller * (nodeCount - 1) * (1 - (replicationFactor / BigInt(4)))
    val finalCoordinationCost = operatorCount * operatorCost
    val totalCost = finalCompCost + finalNetworkCost + finalCoordinationCost
    println(s"Complexity: $complexity, Selected bnl partition count: $bestPartitions")
    return (totalCost, bestPartitions.toInt)
  }

  def costOfCartesian(left: LogicalPlan, right: LogicalPlan) : (BigInt, Int) = {
    val leftSize = left.stats.sizeInBytes
    val rightSize = right.stats.sizeInBytes
    if (leftSize > sqlConf.adaptiveMaxValidCost || rightSize > sqlConf.adaptiveMaxValidCost) {
      return (-1, sqlConf.numShufflePartitions)
    }
    val leftRow: BigInt = left.stats.rowCount.getOrElse(1)
    val rightRow: BigInt = right.stats.rowCount.getOrElse(1)
    val smaller = leftSize.min(rightSize)
    val bigger = leftSize.max(rightSize)
    val rowOfBiggerSide = if (leftSize == bigger) leftRow else rightRow
    val dataSizeMB = (leftSize + rightSize) / (1024 * 1024)
    val executorMemoryMB = BigInt(10 * 1024)
    
    // Calculate dynamic initial parallelism
    val initialParallelism = calculateInitialParallelism(dataSizeMB, executorMemoryMB)
    val numPartitions = BigInt(sqlConf.numShufflePartitions)

    // Constants for saturation detection
    val BASE_PARTITIONS = BigInt(200)
    val complexity = getOperatorCount(left) + getOperatorCount(right)
    val adaptiveEpsilon = BigDecimal(1.0 / complexity.toDouble)

    // Variables to track previous values
    var prevCompCost = BigInt(0)
    var prevNetworkCost = BigInt(0)
    var prevCoordinationCost = BigInt(0)
    var prevScore = BigDecimal(0)
    var bestPartitions = numPartitions
    var bestScore = BigDecimal(0)

    val replicationFactor = BigInt(4) // Default replication factor
    // Coordination cost: 1.45KB per operator
    val operatorCount = getOperatorCount(left) + getOperatorCount(right)
    val operatorCost = BigInt((1.45 * 1024).toLong) // 1.45KB per operator
    val nodeCount = BigInt(4) // Default replication factor

    // Find optimal partition count in parallelism range
    for (parallelism <- initialParallelism to BigDecimal(4.0) by BigDecimal(0.1)) {
      val partitions = if (parallelism > BigDecimal(1)) {
        BigInt(200)
      } else {
        (parallelism * BigDecimal(BASE_PARTITIONS)).toBigInt
      }

      // Computation cost: bigger + rowOfBiggerSide * smaller / partitions
      val compCost = bigger + rowOfBiggerSide * smaller / partitions

      // Network cost: (leftSize + rightSize) * (nodeCount-1) * (1 - replicationFactor/4)
      val networkCost = (leftSize + rightSize) * (nodeCount - 1) * (1 - (replicationFactor / BigInt(4)))

      // Coordination cost: 1.45KB per operator
      val coordinationCost = operatorCount * operatorCost

      // Calculate relative changes
      val compChange = if (prevCompCost > BigInt(0)) {
        BigDecimal(compCost - prevCompCost) / BigDecimal(prevCompCost)
      } else BigDecimal(0)

      val networkChange = if (prevNetworkCost > BigInt(0)) {
        BigDecimal(networkCost - prevNetworkCost) / BigDecimal(prevNetworkCost)
      } else BigDecimal(0)

      val coordinationChange = if (prevCoordinationCost > BigInt(0)) {
        BigDecimal(coordinationCost - prevCoordinationCost) / BigDecimal(prevCoordinationCost)
      } else BigDecimal(0)

      // Calculate score
      val score = BigDecimal(1) -
        (compChange.abs + networkChange.abs + coordinationChange.abs) / BigDecimal(3)

      // Update previous values
      prevCompCost = compCost
      prevNetworkCost = networkCost
      prevCoordinationCost = coordinationCost

      // Check saturation
      val scoreImprovement = score - prevScore
      if (scoreImprovement.abs < adaptiveEpsilon) {
        // Saturation detected, calculate final costs and return
        val finalCompCost = bigger + rowOfBiggerSide * smaller / partitions
        val finalNetworkCost = (leftSize + rightSize) * (nodeCount - 1) * (1 - (replicationFactor / BigInt(4)))
        val finalCoordinationCost = operatorCount * operatorCost
        val totalCost = finalCompCost + finalNetworkCost + finalCoordinationCost
        println(s"Complexity: $complexity, Selected cart partition count: $parallelism")
        return (totalCost, partitions.toInt)
      }

      // Update prevScore at the end of iteration
      prevScore = score
    }

    // Saturation detected, calculate final costs and return
    val finalCompCost = bigger + rowOfBiggerSide * smaller / 200
    val finalNetworkCost = (leftSize + rightSize) * (nodeCount - 1) * (1 - (replicationFactor / BigInt(4)))
    val finalCoordinationCost = operatorCount * operatorCost
    val totalCost = finalCompCost + finalNetworkCost + finalCoordinationCost
    println(s"Complexity: $complexity, Selected cart partition count: $bestPartitions")
    return (totalCost, bestPartitions.toInt)
  }

  def costOfAggregation(plan: LogicalPlan) : Int = {
    val dataSize = plan.stats.sizeInBytes
    val numKeys = plan.stats.rowCount.getOrElse(BigInt(1))
    val dataSizeMB = dataSize / (1024 * 1024)
    val executorMemoryMB = BigInt(10 * 1024)
    
    // Calculate dynamic initial parallelism
    val initialParallelism = calculateInitialParallelism(dataSizeMB, executorMemoryMB)
    val numPartitions = BigInt(sqlConf.numShufflePartitions)

    // Constants for saturation detection
    val BASE_PARTITIONS = BigInt(200)
    val complexity = getOperatorCount(plan)
    val adaptiveEpsilon = BigDecimal(1.0 / complexity.toDouble)

    // Variables to track previous values
    var prevCompCost = BigInt(0)
    var prevNetworkCost = BigInt(0)
    var prevCoordinationCost = BigInt(0)
    var prevScore = BigDecimal(0)
    var bestPartitions = 200 // Default value
    var bestScore = BigDecimal(0)
    var bestTotalCost = BigInt(0)

    val replicationFactor = BigInt(4) // Default replication factor

    // Find optimal partition count in parallelism range
    for (parallelism <- initialParallelism to BigDecimal(4.0) by BigDecimal(0.1)) {
      val partitions = if (parallelism > BigDecimal(1)) {
        BigInt(200)
      } else {
        (parallelism * BigDecimal(BASE_PARTITIONS)).toBigInt
      }

      // Computation cost: dataSize * log2(dataPerPartition)
      val dataPerPartition = dataSize / partitions
      val compCost = dataSize * log2(dataPerPartition)

      // Network cost: dataSize * (1 - replicationRatio)
      val networkCost = dataSize * (BigInt(1) - (replicationFactor / BigInt(4)))

      // Coordination cost: log2(dataSize) * avgMessageSize * partitions
      val avgMessageSize = BigInt(10 * 1024) // 10 KB
      val coordinationCost = log2(dataSize) * avgMessageSize * partitions

      // Calculate relative changes
      val compChange = if (prevCompCost > BigInt(0)) {
        BigDecimal(compCost - prevCompCost) / BigDecimal(prevCompCost)
      } else BigDecimal(0)

      val networkChange = if (prevNetworkCost > BigInt(0)) {
        BigDecimal(networkCost - prevNetworkCost) / BigDecimal(prevNetworkCost)
      } else BigDecimal(0)

      val coordinationChange = if (prevCoordinationCost > BigInt(0)) {
        BigDecimal(coordinationCost - prevCoordinationCost) / BigDecimal(prevCoordinationCost)
      } else BigDecimal(0)

      // Calculate score
      val score = BigDecimal(1) -
        (compChange.abs + networkChange.abs + coordinationChange.abs) / BigDecimal(3)

      // Update previous values
      prevCompCost = compCost
      prevNetworkCost = networkCost
      prevCoordinationCost = coordinationCost

      // Track best score and corresponding partition count
      bestPartitions = partitions.toInt

      // Check saturation
      val scoreImprovement = score - prevScore
      if (scoreImprovement.abs < adaptiveEpsilon) {
        println(s"Complexity: $complexity, Selected agg partition count: $parallelism")
        return bestPartitions
      }

      // Update prevScore at the end of iteration
      prevScore = score
    }

    // If no saturation detected, return the best partition count found
    println(s"Complexity: $complexity, Selected agg partition count: $bestPartitions")
    return bestPartitions
  }

  def costOfScan(plan: LogicalPlan) : Int = {
    val dataSize = plan.stats.sizeInBytes
    val dataSizeMB = dataSize / (1024 * 1024)
    val executorMemoryMB = BigInt(10 * 1024)
    
    // Calculate dynamic initial parallelism
    val initialParallelism = calculateInitialParallelism(dataSizeMB, executorMemoryMB)
    val numPartitions = BigInt(sqlConf.numShufflePartitions)

    // Constants for saturation detection
    val BASE_PARTITIONS = BigInt(200)
    val complexity = getOperatorCount(plan)
    val adaptiveEpsilon = BigDecimal(1.0 / complexity.toDouble)

    // Variables to track previous values
    var prevCompCost = BigInt(0)
    var prevNetworkCost = BigInt(0)
    var prevCoordinationCost = BigInt(0)
    var prevScore = BigDecimal(0)
    var bestPartitions = 200 // Default value
    var bestScore = BigDecimal(0)

    val replicationFactor = BigInt(4) // Default replication factor

    // Find optimal partition count in parallelism range
    for (parallelism <- initialParallelism to BigDecimal(4.0) by BigDecimal(0.1)) {
      val partitions = if (parallelism > BigDecimal(1)) {
        BigInt(200)
      } else {
        (parallelism * BigDecimal(BASE_PARTITIONS)).toBigInt
      }

      // Computation cost: dataSize / partitions (IO read cost)
      val compCost = dataSize / partitions

      // Network cost: dataSize * (1 - replicationRatio)
      val networkCost = dataSize * (BigInt(1) - (replicationFactor / BigInt(4)))

      // Coordination cost: log2(dataSize) * avgMessageSize * partitions
      val avgMessageSize = BigInt(10 * 1024) // 10 KB
      val coordinationCost = log2(dataSize) * avgMessageSize * partitions

      // Calculate relative changes
      val compChange = if (prevCompCost > BigInt(0)) {
        BigDecimal(compCost - prevCompCost) / BigDecimal(prevCompCost)
      } else BigDecimal(0)

      val networkChange = if (prevNetworkCost > BigInt(0)) {
        BigDecimal(networkCost - prevNetworkCost) / BigDecimal(prevNetworkCost)
      } else BigDecimal(0)

      val coordinationChange = if (prevCoordinationCost > BigInt(0)) {
        BigDecimal(coordinationCost - prevCoordinationCost) / BigDecimal(prevCoordinationCost)
      } else BigDecimal(0)

      // Calculate score
      val score = BigDecimal(1) -
        (compChange.abs + networkChange.abs + coordinationChange.abs) / BigDecimal(3)

      // Update previous values
      prevCompCost = compCost
      prevNetworkCost = networkCost
      prevCoordinationCost = coordinationCost

      // Track best score and corresponding partition count
      bestPartitions = partitions.toInt

      // Check saturation
      val scoreImprovement = score - prevScore
      if (scoreImprovement.abs < adaptiveEpsilon) {
        println(s"Complexity: $complexity, Selected scan partition count: $parallelism")
        return bestPartitions
      }

      // Update prevScore at the end of iteration
      prevScore = score
    }

    // If no saturation detected, return the best partition count found
    println(s"Complexity: $complexity, Selected scan partition count: $bestPartitions")
    return bestPartitions
  }

  def costOfJoin(plan: LogicalPlan) : Int = {
    val leftSize = plan.children(0).stats.sizeInBytes
    val rightSize = plan.children(1).stats.sizeInBytes
    val dataSizeMB = (leftSize + rightSize) / (1024 * 1024)
    val executorMemoryMB = BigInt(10 * 1024)
    
    // Calculate dynamic initial parallelism
    val initialParallelism = calculateInitialParallelism(dataSizeMB, executorMemoryMB)
    val numPartitions = BigInt(sqlConf.numShufflePartitions)

    // Constants for saturation detection
    val BASE_PARTITIONS = BigInt(200)
    val complexity = getOperatorCount(plan)
    val adaptiveEpsilon = BigDecimal(1.0 / complexity.toDouble)

    // Variables to track previous values
    var prevCompCost = BigInt(0)
    var prevNetworkCost = BigInt(0)
    var prevCoordinationCost = BigInt(0)
    var prevScore = BigDecimal(0)
    var bestPartitions = 200 // Default value
    var bestScore = BigDecimal(0)

    val replicationFactor = BigInt(4) // Default replication factor

    // Find optimal partition count in parallelism range
    for (parallelism <- initialParallelism to BigDecimal(4.0) by BigDecimal(0.1)) {
      val partitions = if (parallelism > BigDecimal(1)) {
        BigInt(200)
      } else {
        (parallelism * BigDecimal(BASE_PARTITIONS)).toBigInt
      }

      // Computation cost: (leftSize + rightSize) / partitions
      val compCost = (leftSize + rightSize) / partitions

      // Network cost: (leftSize + rightSize) * (1 - replicationRatio)
      val networkCost = (leftSize + rightSize) * (BigInt(1) - (replicationFactor / BigInt(4)))

      // Coordination cost: log2(leftSize + rightSize) * avgMessageSize * partitions
      val avgMessageSize = BigInt(10 * 1024) // 10 KB
      val coordinationCost = log2(leftSize + rightSize) * avgMessageSize * partitions

      // Calculate relative changes
      val compChange = if (prevCompCost > BigInt(0)) {
        BigDecimal(compCost - prevCompCost) / BigDecimal(prevCompCost)
      } else BigDecimal(0)

      val networkChange = if (prevNetworkCost > BigInt(0)) {
        BigDecimal(networkCost - prevNetworkCost) / BigDecimal(prevNetworkCost)
      } else BigDecimal(0)

      val coordinationChange = if (prevCoordinationCost > BigInt(0)) {
        BigDecimal(coordinationCost - prevCoordinationCost) / BigDecimal(prevCoordinationCost)
      } else BigDecimal(0)

      // Calculate score
      val score = BigDecimal(1) -
        (compChange.abs + networkChange.abs + coordinationChange.abs) / BigDecimal(3)

      // Update previous values
      prevCompCost = compCost
      prevNetworkCost = networkCost
      prevCoordinationCost = coordinationCost

      // Track best score and corresponding partition count
      bestPartitions = partitions.toInt

      // Check saturation
      val scoreImprovement = score - prevScore
      if (scoreImprovement.abs < adaptiveEpsilon) {
        println(s"Complexity: $complexity, Selected join partition count: $parallelism")
        return bestPartitions
      }

      // Update prevScore at the end of iteration
      prevScore = score
    }

    // If no saturation detected, return the best partition count found
    println(s"Complexity: $complexity, Selected join partition count: $bestPartitions")
    return bestPartitions
  }

  private def getOperatorCount(plan: LogicalPlan): BigInt = {
    BigInt(1) + plan.children.map(getOperatorCount).sum
  }
}
// scalastyle:on