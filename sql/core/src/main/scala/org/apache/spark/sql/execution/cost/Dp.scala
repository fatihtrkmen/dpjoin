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

import java.util.Locale

import org.apache.spark.internal.Logging
import org.apache.spark.sql.{SparkSession, Strategy}
import org.apache.spark.sql.catalyst.expressions.{PredicateHelper, RowOrdering}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide, JoinSelectionHelper}
import org.apache.spark.sql.catalyst.planning.{ExtractEquiJoinKeys, ExtractSingleColumnNullAwareAntiJoin}
import org.apache.spark.sql.catalyst.plans.{FullOuter, InnerLike, JoinType, LeftAnti}
import org.apache.spark.sql.catalyst.plans.logical.{HintInfo, Join, JoinHint, LogicalPlan}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.joins._

/**
 * Select the proper physical plan for join based on join strategy hints, the availability of
 * equi-join keys and the sizes of joining relations. Below are the existing join strategies,
 * their characteristics and their limitations.
 *
 * - Broadcast hash join (BHJ):
 *     Only supported for equi-joins, while the join keys do not need to be sortable.
 *     Supported for all join types except full outer joins.
 *     BHJ usually performs faster than the other join algorithms when the broadcast side is
 *     small. However, broadcasting tables is a network-intensive operation and it could cause
 *     OOM or perform badly in some cases, especially when the build/broadcast side is big.
 *
 * - Shuffle hash join:
 *     Only supported for equi-joins, while the join keys do not need to be sortable.
 *     Supported for all join types.
 *     Building hash map from table is a memory-intensive operation and it could cause OOM
 *     when the build side is big.
 *
 * - Shuffle sort merge join (SMJ):
 *     Only supported for equi-joins and the join keys have to be sortable.
 *     Supported for all join types.
 *
 * - Broadcast nested loop join (BNLJ):
 *     Supports both equi-joins and non-equi-joins.
 *     Supports all the join types, but the implementation is optimized for:
 *       1) broadcasting the left side in a right outer join;
 *       2) broadcasting the right side in a left outer, left semi, left anti or existence join;
 *       3) broadcasting either side in an inner-like join.
 *     For other cases, we need to scan the data multiple times, which can be rather slow.
 *
 * - Shuffle-and-replicate nested loop join (a.k.a. cartesian product join):
 *     Supports both equi-joins and non-equi-joins.
 *     Supports only inner like joins.
 */
class Dp(session : SparkSession) extends Strategy
  with PredicateHelper
  with JoinSelectionHelper
  with Logging{
  private val sqlConf = session.sqlContext.conf
  private val hintErrorHandler = sqlConf.hintErrorHandler
  private val costModel = new CostModel(sqlConf)

  private def log2(num : BigInt) : BigInt = {
    if (num <= 1) 0 else BigDecimal(math.log(num.doubleValue()) / math.log(2.0)).toBigInt
  }

  private def getOperatorCount(plan: LogicalPlan): BigInt = {
    BigInt(1) + plan.children.map(getOperatorCount).sum
  }

  private def checkHintBuildSide(
                                  onlyLookingAtHint: Boolean,
                                  buildSide: Option[BuildSide],
                                  joinType: JoinType,
                                  hint: JoinHint,
                                  isBroadcast: Boolean): Unit = {
    def invalidBuildSideInHint(hintInfo: HintInfo, buildSide: String): Unit = {
      hintErrorHandler.joinHintNotSupported(hintInfo,
        s"build $buildSide for ${joinType.sql.toLowerCase(Locale.ROOT)} join")
    }

    if (onlyLookingAtHint && buildSide.isEmpty) {
      if (isBroadcast) {
        // check broadcast hash join
        if (hintToBroadcastLeft(hint)) invalidBuildSideInHint(hint.leftHint.get, "left")
        if (hintToBroadcastRight(hint)) invalidBuildSideInHint(hint.rightHint.get, "right")
      } else {
        // check shuffle hash join
        if (hintToShuffleHashJoinLeft(hint)) invalidBuildSideInHint(hint.leftHint.get, "left")
        if (hintToShuffleHashJoinRight(hint)) invalidBuildSideInHint(hint.rightHint.get, "right")
      }
    }
  }

  def apply(plan: LogicalPlan): Seq[SparkPlan] = {
    plan match {
      case j @ ExtractEquiJoinKeys(joinType, leftKeys, rightKeys, nonEquiCond,
      _, left, right, hint) =>

        def createBroadcastHashJoin() = {
          val query = sqlConf.getConfString("query", "")
          val buildSide = getCostBasedBroadcastBuildSide(
            left, right, joinType, hint, false, sqlConf)

          checkHintBuildSide(false, buildSide, joinType, hint, true)

          buildSide.map {
            buildSide =>
              Seq(BroadcastHashJoinExec(
                leftKeys,
                rightKeys,
                joinType,
                buildSide,
                nonEquiCond,
                planLater(left),
                planLater(right)))
          }
        }

        def createShuffleHashJoin() = {
          val query = sqlConf.getConfString("query", "")
          val buildSide = getCostBasedShuffleHashJoinBuildSide(
            left, right, joinType, hint, false, sqlConf)
          buildSide.map {
            buildSide =>
              Seq(ShuffledHashJoinExec(
                leftKeys,
                rightKeys,
                joinType,
                buildSide,
                nonEquiCond,
                planLater(left),
                planLater(right)))
          }
        }

        def createSortMergeJoin() = {
          val query = sqlConf.getConfString("query", "")
          if (RowOrdering.isOrderable(leftKeys)) {
            Some(Seq(SortMergeJoinExec(
              leftKeys, rightKeys, joinType, nonEquiCond, planLater(left), planLater(right))))
          } else None
        }

        def createBroadcastNLJoin() = {
          val query = sqlConf.getConfString("query", "")
          val buildSide = getSmallerSide(left, right)
          Some(Seq(BroadcastNestedLoopJoinExec(
            planLater(left), planLater(right), buildSide, joinType, j.condition)))
        }

        def createCartesianProduct() = {
          val query = sqlConf.getConfString("query", "")
          if (joinType.isInstanceOf[InnerLike]) {
            Some(Seq(CartesianProductExec(planLater(left), planLater(right), j.condition)))
          } else None
        }

        def startJoin() = {
          // Get current query name from Spark session
          val query = sqlConf.getConfString("query", "")
          val runNumber = session.conf.get("runNumber", "1")

          // 1. Calculate costs of all strategies
          val (costBroadcastHash, partitionsBroadcastHash) = costModel.costOfBroadcastHashJoin(left, right)
          val (costShuffleHash, partitionsShuffleHash) = costModel.costOfShuffleHashJoin(left, right)
          val (costSortMerge, partitionsSortMerge) = costModel.costOfSortMerge(left, right)
          val (costBroadcastNL, partitionsBroadcastNL) = costModel.costOfBroadcastNL(left, right)
          val (costCartesian, partitionsCartesian) = costModel.costOfCartesian(left, right)

          // 2. Find the strategy with minimum cost
          val minCost = Seq(costBroadcastHash, costShuffleHash,
            costSortMerge, costBroadcastNL, costCartesian).min

          val useAdaptiveCost = if (sqlConf.adaptiveCostJoinEnable && minCost != -1) {
            true
          } else false

          // 3. Get optimal partition count for selected strategy
          val optimalPartitions = if (minCost == costBroadcastHash) {
            partitionsBroadcastHash
          } else if (minCost == costShuffleHash) {
            partitionsShuffleHash
          } else if (minCost == costSortMerge) {
            partitionsSortMerge
          } else if (minCost == costBroadcastNL) {
            partitionsBroadcastNL
          } else {
            partitionsCartesian
          }
          
          // Set optimal partition count to SQL conf
          if (optimalPartitions != sqlConf.numShufflePartitions) {
            session.conf.set("spark.sql.shuffle.partitions", optimalPartitions.toString)
          }

          // Collect all join information
          val leftSize = left.stats.sizeInBytes
          val rightSize = right.stats.sizeInBytes
          val leftRow = left.stats.rowCount.getOrElse(BigInt(0))
          val rightRow = right.stats.rowCount.getOrElse(BigInt(0))
          val smallerSize = if (leftSize < rightSize) leftSize else rightSize
          val biggerSize = if (leftSize > rightSize) leftSize else rightSize
          val smallerRow = if (leftRow < rightRow) leftRow else rightRow
          val biggerRow = if (leftRow > rightRow) leftRow else rightRow

          // Determine selected strategy
          val selectedStrategy = if (minCost == costBroadcastHash || !useAdaptiveCost) {
            "broadcasthash"
          } else if (minCost == costShuffleHash || !useAdaptiveCost) {
            "shufflehash"
          } else if (minCost == costSortMerge) {
            "sortmerge"
          } else if (minCost == costBroadcastNL || !useAdaptiveCost) {
            "broadcastnl"
          } else {
            "cartesian"
          }

          // Collect all information in a single map
          val joinInfo = Map(
            "runNumber" -> runNumber,
            "leftSize" -> leftSize,
            "rightSize" -> rightSize,
            "leftRow" -> leftRow,
            "rightRow" -> rightRow,
            "smallerSize" -> smallerSize,
            "biggerSize" -> biggerSize,
            "smallerRow" -> smallerRow,
            "biggerRow" -> biggerRow,
            "numPartitions" -> optimalPartitions,
            "costs" -> Map(
              "broadcasthash" -> costBroadcastHash,
              "shufflehash" -> costShuffleHash,
              "sortmerge" -> costSortMerge,
              "broadcastnl" -> costBroadcastNL,
              "cartesian" -> costCartesian
            ),
            "selectedStrategy" -> selectedStrategy,
            "minCost" -> minCost,
            "useAdaptiveCost" -> useAdaptiveCost
          )

          // Get existing join information
          val queryKey = s"${query}_${runNumber}"
          val currentJoins = session.conf.get(queryKey, "{}")

          // Add new join information
          val updatedJoins = try {
            val existingJoins = scala.util.parsing.json.JSON.parseFull(currentJoins) match {
              case Some(map) => map.asInstanceOf[Map[String, List[Map[String, Any]]]]
              case None => Map[String, List[Map[String, Any]]]()
            }
            val currentQueryJoins = existingJoins.getOrElse(queryKey, List.empty)
            existingJoins + (queryKey -> (currentQueryJoins :+ joinInfo))
          } catch {
            case e: Exception =>
              println(s"DEBUG: Error parsing existing joins: ${e.getMessage}")
              Map(queryKey -> List(joinInfo))
          }

          // Convert join information to standard JSON format
          val jsonString = s"""{"$queryKey": ${updatedJoins(queryKey).map { run =>
            val runCosts = run("costs").asInstanceOf[Map[String, Any]]
            s"""{
              "runNumber": ${run("runNumber")}, "biggerSize": ${run("biggerSize")},
              "selectedStrategy": "${run("selectedStrategy")}", "minCost": ${run("minCost")},
              "leftRow": ${run("leftRow")}, "smallerRow": ${run("smallerRow")},
              "biggerRow": ${run("biggerRow")},
              "rightRow": ${run("rightRow")}, "useAdaptiveCost": ${run("useAdaptiveCost")},
              "rightSize": ${run("rightSize")}, "leftSize": ${run("leftSize")},
              "smallerSize": ${run("smallerSize")}, "numPartitions": ${run("numPartitions")},
              "costs": {${runCosts.map { case (k, v) => s""""$k": $v""" }.mkString(",")}}
            }"""
          }.mkString("[", ",", "]")}
          }"""
          session.conf.set(queryKey, jsonString.replaceAll("\\s+", ""))

          // 3. Try strategies in order
          val broadcastHash = if (minCost == costBroadcastHash || !useAdaptiveCost) {
            createBroadcastHashJoin()
          } else None
          broadcastHash.orElse {
            if (minCost == costShuffleHash || !useAdaptiveCost) {
              createShuffleHashJoin()
            } else None
          }.orElse {
            createSortMergeJoin()
          }.orElse {
            if (costCartesian <= costBroadcastNL || !useAdaptiveCost) {
              createCartesianProduct()
            } else None
          }.getOrElse {
            val buildSide = getSmallerSide(left, right)
            Seq(BroadcastNestedLoopJoinExec(
              planLater(left), planLater(right), buildSide, joinType, j.condition))
          }
        }

        startJoin()

      case j @ ExtractSingleColumnNullAwareAntiJoin(leftKeys, rightKeys)
        if (sqlConf.adaptiveCostJoinEnable) =>
        Seq(BroadcastHashJoinExec(leftKeys, rightKeys, LeftAnti, BuildRight,
          None, planLater(j.left), planLater(j.right), isNullAwareAntiJoin = true))

      case Join(left, right, joinType, condition, hint) =>
        val desiredBuildSide = if (joinType.isInstanceOf[InnerLike] || joinType == FullOuter) {
          getSmallerSide(left, right)
        } else {
          if (canBuildBroadcastLeft(joinType)) BuildLeft else BuildRight
        }

        def createBroadcastNLJoin(buildLeft: Boolean, buildRight: Boolean) = {
          val query = sqlConf.getConfString("query", "")
          val maybeBuildSide = if (buildLeft && buildRight) {
            Some(desiredBuildSide)
          } else if (buildLeft) {
            Some(BuildLeft)
          } else if (buildRight) {
            Some(BuildRight)
          } else {
            None
          }

          maybeBuildSide.map { buildSide =>
            Seq(BroadcastNestedLoopJoinExec(
              planLater(left), planLater(right), buildSide, joinType, condition))
          }
        }

        def createCartesianProduct() = {
          val query = sqlConf.getConfString("query", "")
          if (joinType.isInstanceOf[InnerLike]) {
            Some(Seq(CartesianProductExec(planLater(left), planLater(right), condition)))
          } else {
            None
          }
        }

        def startJoin(): Seq[SparkPlan] = {
          val query = sqlConf.getConfString("query", "")
          val runNumber = session.conf.get("runNumber", "1")

          val (costCartesian, partitionsCartesian) = costModel.costOfCartesian(left, right)
          val (costBroadcastNL, partitionsBroadcastNL) = costModel.costOfBroadcastNL(left, right)
          val costs = Map(
            "broadcastnl" -> costBroadcastNL,
            "cartesian" -> costCartesian
          )
          
          val minCost = costs.values.min

          val selectedStrategy = costs.minBy(_._2)._1

          val useAdaptiveCost = sqlConf.adaptiveCostJoinEnable && minCost != -1

          // Get optimal partition count for selected strategy
          val optimalPartitions = if (minCost == costBroadcastNL) {
            partitionsBroadcastNL
          } else {
            partitionsCartesian
          }
          
          // Set optimal partition count to SQL conf
          if (optimalPartitions != sqlConf.numShufflePartitions) {
            session.conf.set("spark.sql.shuffle.partitions", optimalPartitions.toString)
          }

          val leftSize = left.stats.sizeInBytes
          val rightSize = right.stats.sizeInBytes
          val leftRow = left.stats.rowCount.getOrElse(BigInt(0))
          val rightRow = right.stats.rowCount.getOrElse(BigInt(0))

          val joinInfo = Map(
            "runNumber" -> runNumber,
            "leftSize" -> leftSize,
            "rightSize" -> rightSize,
            "leftRow" -> leftRow,
            "rightRow" -> rightRow,
            "smallerSize" -> leftSize.min(rightSize),
            "biggerSize" -> leftSize.max(rightSize),
            "smallerRow" -> leftRow.min(rightRow),
            "biggerRow" -> leftRow.max(rightRow),
            "numPartitions" -> optimalPartitions,
            "costs" -> costs,
            "selectedStrategy" -> selectedStrategy,
            "minCost" -> minCost,
            "useAdaptiveCost" -> useAdaptiveCost
          )

          val queryKey = s"${query}_${runNumber}"
          val currentJoins = session.conf.get(queryKey, "{}")

          val updatedJoins = try {
            val existingJoins = scala.util.parsing.json.JSON.parseFull(currentJoins) match {
              case Some(map) => map.asInstanceOf[Map[String, List[Map[String, Any]]]]
              case None => Map[String, List[Map[String, Any]]]()
            }
            val currentQueryJoins = existingJoins.getOrElse(queryKey, List.empty)
            existingJoins + (queryKey -> (currentQueryJoins :+ joinInfo))
          } catch {
            case _: Exception => Map(queryKey -> List(joinInfo))
          }

          val jsonString = s"""{"$queryKey": ${updatedJoins(queryKey).map { run =>
            val runCosts = run("costs").asInstanceOf[Map[String, Any]]
            s"""{
              "runNumber": ${run("runNumber")}, "biggerSize": ${run("biggerSize")},
              "selectedStrategy": "${run("selectedStrategy")}", "minCost": ${run("minCost")},
              "leftRow": ${run("leftRow")}, "smallerRow": ${run("smallerRow")},
              "biggerRow": ${run("biggerRow")},
              "rightRow": ${run("rightRow")}, "useAdaptiveCost": ${run("useAdaptiveCost")},
              "rightSize": ${run("rightSize")}, "leftSize": ${run("leftSize")},
              "smallerSize": ${run("smallerSize")}, "numPartitions": ${run("numPartitions")},
              "costs": {${runCosts.map { case (k, v) => s""""$k": $v""" }.mkString(",")}}
            }"""
          }.mkString("[", ",", "]")}
          }"""
          session.conf.set(queryKey, jsonString.replaceAll("\\s+", ""))

          val exec = if (!useAdaptiveCost) {
            createBroadcastNLJoin(
              canBroadcastBySize(left, sqlConf), canBroadcastBySize(right, sqlConf))
          } else if (minCost != -1 && selectedStrategy == "broadcastnl") {
            createBroadcastNLJoin(true, true)
          } else {
            None
          }
          exec.orElse(createCartesianProduct()).getOrElse {
            Seq(BroadcastNestedLoopJoinExec(
              planLater(left), planLater(right), desiredBuildSide, joinType, condition))
          }
        }

        startJoin()

      case _ => Nil
    }
  }
}
// scalastyle:on