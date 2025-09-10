// scalastyle:off
package org.apache.spark.sql.execution.cost

import java.io.{File, FileOutputStream, PrintWriter}

import org.apache.spark.Partition
import org.apache.spark.TaskContext
import org.apache.spark.HashPartitioner
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, BindReferences, Expression, JoinedRow, UnsafeProjection}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide}
import org.apache.spark.sql.catalyst.optimizer.InjectRuntimeFilter.{getBroadcastBuildSide, getCostBasedBroadcastBuildSide, hintToBroadcastLeft, hintToBroadcastRight, hintToShuffleHashJoinLeft,
  hintToShuffleHashJoinRight}
import org.apache.spark.sql.catalyst.plans.JoinType
import org.apache.spark.sql.catalyst.plans.logical.{HintInfo, JoinHint, LogicalPlan}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.{SparkSession, Strategy}
// import org.apache.spark.util.SizeEstimator

import java.util.Locale

class Helpers(session: SparkSession) extends Strategy{
  private val sqlConf = session.sqlContext.conf
  private val hintErrorHandler = sqlConf.hintErrorHandler

  def costOfBroadcastHashJoin(left: LogicalPlan, right: LogicalPlan): BigInt = {
    val leftSize = left.stats.sizeInBytes
    val rightSize = right.stats.sizeInBytes
    // if (leftSize > sqlConf.adaptiveMaxValidCost || rightSize > sqlConf.adaptiveMaxValidCost) {
    //  println(s"costOfBroadcastHashJoin left plan size: $leftSize, " +
    //    s"right plan size: $rightSize, exceeding max valid cost ${sqlConf.adaptiveMaxValidCost}")
    //  return -1
    // }
    val leftRow: BigInt = left.stats.rowCount.getOrElse(1)
    val rightRow: BigInt = right.stats.rowCount.getOrElse(1)
    val smaller = leftSize.min(rightSize)
    val numPartitions = sqlConf.numShufflePartitions
    val compCost = numPartitions * smaller + leftSize + rightSize
    val networkCost = smaller * (numPartitions - 1)
    //println(s"costOfBroadcastHashJoin left plan size: $leftSize, " +
    //  s"right plan size: $rightSize, " +
    //  s"w: ${sqlConf.adaptiveNetworkWeight}, " +
    //  s"left row: $leftRow, right row: $rightRow, numPartitions: $numPartitions, " +
    //  s"compCost: $compCost, networkCost: $networkCost, total: ${compCost + networkCost}")
    sqlConf.adaptiveNetworkWeight * networkCost + compCost
  }

  def costOfShuffleHashJoin(left: LogicalPlan, right: LogicalPlan) : BigInt = {
    val leftSize = left.stats.sizeInBytes
    val rightSize = right.stats.sizeInBytes
    //if (leftSize > sqlConf.adaptiveMaxValidCost || rightSize > sqlConf.adaptiveMaxValidCost) {
    //  println(s"costOfShuffleHashJoin left plan size: $leftSize, " +
    //    s"right plan size: $rightSize, exceeding max valid cost ${sqlConf.adaptiveMaxValidCost}")
    //  return -1
    // }
    val smaller = leftSize.min(rightSize)
    val numPartitions = sqlConf.numShufflePartitions
    val compCost = smaller + leftSize + rightSize
    val networkCost = (leftSize + rightSize) * (numPartitions - 1) / numPartitions
    // println(s"costOfShuffleHashJoin " +
    //  s"compCost: $compCost, networkCost: $networkCost, total: ${compCost + networkCost}")
    sqlConf.adaptiveNetworkWeight * networkCost + compCost
  }

  def costOfSortMerge(left: LogicalPlan, right: LogicalPlan) : BigInt = {
    val leftSize = left.stats.sizeInBytes
    val rightSize = right.stats.sizeInBytes
    if (leftSize > sqlConf.adaptiveMaxValidCost || rightSize > sqlConf.adaptiveMaxValidCost) {
      // println(s"costOfSortMerge left plan size: $leftSize, " +
      //   s"right plan size: $rightSize, exceeding max valid cost ${sqlConf.adaptiveMaxValidCost}")
      return -1
    }
    val leftRow: BigInt = left.stats.rowCount.getOrElse(1)
    val rightRow: BigInt = right.stats.rowCount.getOrElse(1)
    val numPartitions = sqlConf.numShufflePartitions
    val compCost = leftSize * log2(leftRow / numPartitions) +
      rightSize * log2(rightRow / numPartitions) + leftSize + rightSize
    val networkCost = (leftSize + rightSize) * (numPartitions - 1) / numPartitions
    // println(s"costOfSortMerge " +
    //   s"compCost: $compCost, networkCost: $networkCost, total: ${compCost + networkCost}")
    sqlConf.adaptiveNetworkWeight * networkCost + compCost
  }

  def costOfBroadcastNL(left: LogicalPlan, right: LogicalPlan) : BigInt = {
    val leftSize = left.stats.sizeInBytes
    val rightSize = right.stats.sizeInBytes
    if (leftSize > sqlConf.adaptiveMaxValidCost || rightSize > sqlConf.adaptiveMaxValidCost) {
      // println(s"costOfBroadcastNL left plan size: $leftSize, " +
      //   s"right plan size: $rightSize, exceeding max valid cost ${sqlConf.adaptiveMaxValidCost}")
      return -1
    }
    val leftRow: BigInt = left.stats.rowCount.getOrElse(1)
    val rightRow: BigInt = right.stats.rowCount.getOrElse(1)
    val smaller = leftSize.min(rightSize)
    val bigger = leftSize.max(rightSize)
    val rowOfBiggerSide = if (leftSize == bigger) leftRow else rightRow
    val numPartitions = sqlConf.numShufflePartitions
    val compCost = bigger + rowOfBiggerSide * smaller
    val networkCost = smaller * (numPartitions - 1)
    // println(s"costOfBroadcastNL " +
    //   s"compCost: $compCost, networkCost: $networkCost, total: ${compCost + networkCost}")
    sqlConf.adaptiveNetworkWeight * networkCost + compCost
  }

  def costOfCartesian(left: LogicalPlan, right: LogicalPlan) : BigInt = {
    val leftSize = left.stats.sizeInBytes
    val rightSize = right.stats.sizeInBytes
    if (leftSize > sqlConf.adaptiveMaxValidCost || rightSize > sqlConf.adaptiveMaxValidCost) {
      // println(s"costOfCartesian left plan size: $leftSize, " +
      //   s"right plan size: $rightSize, exceeding max valid cost ${sqlConf.adaptiveMaxValidCost}")
      return -1
    }
    val leftRow: BigInt = left.stats.rowCount.getOrElse(1)
    val rightRow: BigInt = right.stats.rowCount.getOrElse(1)
    val smaller = leftSize.min(rightSize)
    val bigger = leftSize.max(rightSize)
    val rowOfBiggerSide = if (leftSize == bigger) leftRow else rightRow
    val numPartitions = sqlConf.numShufflePartitions
    val compCost = bigger + rowOfBiggerSide * smaller / numPartitions
    val networkCost = (leftSize + rightSize) * (numPartitions - 1) / numPartitions
    // println(s"costOfCartesian " +
    //   s"compCost: $compCost, networkCost: $networkCost, total: ${compCost + networkCost}")
    sqlConf.adaptiveNetworkWeight * networkCost + compCost
  }

  def createBroadcastHashJoin2(
                                left: LogicalPlan,
                                right: LogicalPlan,
                                joinType: JoinType,
                                hint: JoinHint,
                                conf: SQLConf,
                                leftKeys: Seq[Expression],
                                rightKeys: Seq[Expression],
                                nonEquiCond: Option[Expression],
                                onlyLookingAtHint: Boolean,
                                useAdaptiveCost: Boolean = false,
                                numPartitionsBuild: Int = 2,
                                numPartitionsStream: Int = 20
                              ): Seq[SparkPlan] = {

    val buildSide = if (!useAdaptiveCost) {
      getBroadcastBuildSide(left, right, joinType, hint, onlyLookingAtHint, conf)
    } else {
      getCostBasedBroadcastBuildSide(left, right, joinType, hint, onlyLookingAtHint, conf)
    }

    checkHintBuildSide(onlyLookingAtHint, buildSide, joinType, hint, true)

    buildSide.map { side =>
      val (streamedExec, buildExec, streamedRDD, buildRDD, streamedKeys, buildKeys) = side match {
        case BuildLeft =>
          // Left side is build, so right is streamed
          val leftExec = session.sessionState.executePlan(left).executedPlan
          val rightExec = session.sessionState.executePlan(right).executedPlan

          // Dinamik partisyon sayısı hesaplama
          val partitionSizeBytes = 128 * 1024 * 1024 // Hedef partisyon boyutu: 128 MB
          val numPartitionsStream = Math.max(1, (right.stats.sizeInBytes / partitionSizeBytes).toInt)
          val numPartitionsBuild = Math.max(1, (left.stats.sizeInBytes / partitionSizeBytes).toInt)

          val rightRDD = createPartitionedRDD(numPartitionsStream, rightExec, rightKeys, rightExec.schema)
          val leftRDD = createPartitionedRDD(numPartitionsBuild, leftExec, leftKeys, leftExec.schema)

          (planLater(right), planLater(left), rightRDD, leftRDD, rightKeys, leftKeys)

        case BuildRight =>
          // Right side is build, so left is streamed
          val leftExec = session.sessionState.executePlan(left).executedPlan
          val rightExec = session.sessionState.executePlan(right).executedPlan

          // Dinamik partisyon sayısı hesaplama
          val partitionSizeBytes = 128 * 1024 * 1024 // Hedef partisyon boyutu: 128 MB
          val numPartitionsStream = Math.max(1, (left.stats.sizeInBytes / partitionSizeBytes).toInt)
          val numPartitionsBuild = Math.max(1, (right.stats.sizeInBytes / partitionSizeBytes).toInt)

          val leftRDD = createPartitionedRDD(numPartitionsStream, leftExec, leftKeys, leftExec.schema)
          val rightRDD = createPartitionedRDD(numPartitionsBuild, rightExec, rightKeys, rightExec.schema)

          (planLater(left), planLater(right), leftRDD, rightRDD, leftKeys, rightKeys)
      }



      val skewnessBuildSide = analyzeSkewness(buildRDD, skewnessThreshold = 2.0)
      val skewnessStreamSide = analyzeSkewness(streamedRDD, skewnessThreshold = 2.0)


      val buildOutputSchema = buildExec.output
      val leftExec = session.sessionState.executePlan(left).executedPlan
      val rightExec = session.sessionState.executePlan(right).executedPlan
      val combinedOutputSchema = leftExec.output ++ rightExec.output

      val buildRDDCollected = buildRDD.mapPartitions { iter =>
        val projection = UnsafeProjection.create(combinedOutputSchema, combinedOutputSchema)
        val boundKeys = buildKeys.map(k => BindReferences.bindReference(k, buildOutputSchema))

        iter.map { case (keySeq, row) =>
          // Projeksiyonu uygulayıp anahtarı değerlendiriyoruz
          val projectedRow = projection(row).asInstanceOf[InternalRow]
          val key = boundKeys.map(k => k.eval(projectedRow))
          (key, projectedRow)
        }
      }.collectAsMap()


      val broadcastedBuildRDD = session.sparkContext.broadcast(buildRDDCollected)

      val combinedSchema = streamedExec.output ++ buildExec.output
      // Broadcast edilmiş buildRDD ile streamedRDD'yi join etmek için mapPartitions kullanıyoruz
      val joinedRDD = streamedRDD.mapPartitions { iter =>
        // Projection nesnesini mapPartitions içerisinde oluşturuyoruz
        val projection = UnsafeProjection.create(combinedSchema, combinedSchema)

        iter.flatMap { case (keySeq, row) => // Tuple'dan keySeq ve row'u ayrıştırıyoruz
          val key = keySeq // Eğer keySeq zaten anahtar ise doğrudan kullanabiliriz

          // Broadcast edilen veriyi kullanarak join işlemini gerçekleştiriyoruz
          broadcastedBuildRDD.value.get(key).map { buildRow =>
            // Her bir eşleşme için projeksiyon uyguluyoruz
            projection(new JoinedRow(row, buildRow)).copy().asInstanceOf[InternalRow]
          }
        }
      }



      // buildSide'a göre dönüş
      side match {
        case BuildLeft =>
          // BuildLeft olduğunda, left taraf build (broadcast edilmiş) ve right streamed olarak geçiyor
          Seq(BroadcastHashJoinExec(
            leftKeys,
            rightKeys,
            joinType,
            side,
            nonEquiCond,
            buildExec,   // streamedExec (right)
            streamedExec     // buildExec (left)
          ))

        case BuildRight =>
          // BuildRight olduğunda, right taraf build (broadcast edilmiş) ve left streamed olarak geçiyor
          Seq(BroadcastHashJoinExec(
            leftKeys,
            rightKeys,
            joinType,
            side,
            nonEquiCond,
            streamedExec,    // streamedExec (left)
            buildExec   // buildExec (right)
          ))
      }
    }.getOrElse(Nil)
  }

  def calculateOptimalPartitionsWithMixedNodes2(
                                                 buildSize: Double,
                                                 // Broadcast edilen verinin boyutu (GB)
                                                 streamRowCount: Long,
                                                 // Stream tablosundaki satır sayısı
                                                 nodeMemory: Double,
                                                 // Her bir node'un toplam belleği (GB)
                                                 nodeCount: Int,
                                                 // Toplam node sayısı
                                                 executorMemory: Double,
                                                 // Her executor'ın kullandığı bellek (GB)
                                                 executorCount: Int,
                                                 // Toplam executor sayısı
                                                 executorCores: Int,
                                                 // Her executor'ın sahip olduğu core sayısı
                                                 ramBandwidth: Double,
                                                 // Aynı node içindeki RAM Bandwidth (GB/s)
                                                 networkBandwidth: Double
                                                 // Farklı node'lar arasındaki Network Bandwidth (GB/s)
                                               ): Int = {

    val maxExecutorsPerNode = Math.floor(nodeMemory /
      executorMemory).toInt
    val nodeAssignments = Array.fill(nodeCount)(0)
    var remainingExecutors = executorCount

    // Executor'ları node'lara dağıtma
    for (i <- 0 until nodeCount if remainingExecutors > 0) {
      val executorsOnNode = Math.min(maxExecutorsPerNode,
        remainingExecutors)
      nodeAssignments(i) = executorsOnNode
      remainingExecutors -= executorsOnNode
    }

    // 2. RAM ve Network Kullanımını Hesaplama
    val executorsOnSameNode = nodeAssignments.filter(_ > 1).sum // Aynı node'daki toplam executor
    val executorsOnDifferentNodes = executorCount - executorsOnSameNode

    val effectiveBandwidth = (
      executorsOnSameNode * ramBandwidth + executorsOnDifferentNodes *
        networkBandwidth
      ) / executorCount

    // 3. Partition Adaylarını Belirleme
    val candidatePartitions = Seq(10, 20, 50, 100, 200, 400, 800)

    // 4. Her Partition için Maliyet Hesabı
    val costs = candidatePartitions.map { partitions =>
      // Network Cost Hesabı
      val networkCost = buildSize / (effectiveBandwidth * executorCount)

      // Compute Cost Hesabı
      val computeCost = streamRowCount.toDouble / (partitions *
        executorCores)

      // Toplam Maliyet
      val totalCost = networkCost + computeCost

      (partitions, totalCost)
    }

    // 5. En Düşük Maliyeti Veren Partition'ı Seçme
    val (optimalPartition, _) = costs.minBy(_._2)
    optimalPartition
  }

  def calculateOptimalPartitionsWithMixedNodes(
                                                buildSize: Double, // Broadcast edilen verinin boyutu (GB)
                                                streamRowCount: BigInt, // Stream tablosundaki satır sayısı
                                                session: SparkSession // SparkSession üzerinden SparkContext'e erişim
                                              ): Int = {
    val sc = session.sparkContext
    val nodeCount = sc.getExecutorMemoryStatus.size // Toplam node sayısı
    val executorInfos = sc.statusTracker.getExecutorInfos

    // Executor core ve bellek bilgilerini dinamik olarak alma
    val executorCores = sc.getConf.getInt("spark.executor.cores", 1) // Varsayılan 1 core
    val executorMemory = sc.getConf.get("spark.executor.memory", "1g").stripSuffix("g").toDouble // Varsayılan 1 GB bellek

    val nodeMemory = executorMemory * executorInfos.groupBy(_.host).keys.size // Her bir node'un toplam belleği (GB)
    val ramBandwidth = sc.getConf.getInt("ramBandwidth", 50)
    val networkBandwidth = sc.getConf.getInt("networkBandwidth", 1)

    // Host başına executor sayısını hesaplama
    val executorsPerNode = executorInfos.groupBy(_.host).mapValues(_.length)

    // Aynı node'daki ve farklı node'daki executor'ları hesaplama
    val executorsOnSameNode = executorsPerNode.values.filter(_ > 1).sum
    val executorsOnDifferentNodes = executorInfos.length - executorsOnSameNode

    // RAM ve Network Kullanımını Hesaplama
    val bandwidthSameNode = executorsOnSameNode * ramBandwidth
    val bandwidthDiffNode = executorsOnDifferentNodes * networkBandwidth
    val effectiveBandwidth = (bandwidthSameNode + bandwidthDiffNode) / executorInfos.length

    // 3. Partition Adaylarını Belirleme
    val candidatePartitions = Seq(1, 2,4, 8, 10, 20, 40, 60, 80, 200)
    // 4. Her Partition için Maliyet Hesabı
    val costs = candidatePartitions.map { partitions =>
      // Network Cost Hesabı
      val networkCost = buildSize / (effectiveBandwidth * executorInfos.length)
      // Compute Cost Hesabı
      val computeCost = streamRowCount.toDouble / (partitions * executorCores)
      // Toplam Maliyet
      val totalCost = networkCost + computeCost
      (partitions, totalCost)
    }

    // 5. En Düşük Maliyeti Veren Partition'ı Seçme
    val (optimalPartition, _) = costs.minBy(_._2)

    // Parametreleri Tek Satırda Virgülle Ayırarak Dosyaya Yazma
    val fileName = sc.getConf.get("spark.output.fileName", "default_parameters.txt") // Varsayılan dosya adı
    val qName = session.conf.get("qName")
    val writer = new PrintWriter(new FileOutputStream(new File(fileName), true)) // Append mode
    try {
      val line = Seq(
        qName,
        buildSize,                 // Broadcast edilen verinin boyutu (GB)
        streamRowCount,            // Stream tablosundaki satır sayısı
        nodeCount,                 // Toplam node sayısı
        executorCores,             // Executor başına core sayısı
        executorMemory,            // Executor başına bellek (GB)
        nodeMemory,                // Her bir node'un toplam belleği (GB)
        ramBandwidth,              // RAM Bandwidth (GB/s)
        networkBandwidth,          // Network Bandwidth (GB/s)
        effectiveBandwidth,        // Toplam Bandwidth
        optimalPartition           // Hesaplanan optimal partition sayısı
      ).mkString(",")              // Virgülle ayır

      writer.append(line + "\n")   // Satır olarak dosyaya yaz
      writer.flush()
    } finally {
      writer.close()
    }

    optimalPartition
  }




  def createBroadcastHashJoin(
                               left: LogicalPlan,
                               right: LogicalPlan,
                               joinType: JoinType,
                               hint: JoinHint,
                               conf: SQLConf,
                               leftKeys: Seq[Expression],
                               rightKeys: Seq[Expression],
                               nonEquiCond: Option[Expression],
                               onlyLookingAtHint: Boolean,
                               useAdaptiveCost: Boolean = false,
                               partitionNum: Int = 20
  ): Seq[SparkPlan] = {

    val buildSide = if (!useAdaptiveCost) {
      getBroadcastBuildSide(left, right, joinType, hint,
        onlyLookingAtHint, conf)
    } else {
      getCostBasedBroadcastBuildSide(left, right, joinType, hint,
        onlyLookingAtHint, conf)
    }

    checkHintBuildSide(onlyLookingAtHint, buildSide, joinType, hint, true)

    var qNameOpt = session.conf.get("queryOptCnt").toInt

    buildSide.map { side =>
      val (streamedExec, buildExec, streamedRDD, buildRDD, streamedKeys,
      buildKeys) = side match {
        case BuildLeft =>

          // if(left.stats.sizeInBytes.toDouble < 1000) {
        //   return Nil
          // }

          if(qNameOpt > 5 || left.stats.sizeInBytes.toDouble < 2000) {
            return Nil
          }

          qNameOpt = qNameOpt + 1
          session.conf.set("queryOptCnt", qNameOpt)

          // Left side is build, so right is streamed
          val leftExec = session.sessionState.executePlan(left).executedPlan
          val rightExec = session.sessionState.executePlan(right).executedPlan

          val streamRowCount: BigInt = right.stats.rowCount.getOrElse(1)


          // Call the method to calculate optimal partitions for build and stream sides
          // val optimalPartitions = 16
          val optimalPartitions = calculateOptimalPartitionsWithMixedNodes(
              buildSize = left.stats.sizeInBytes.toDouble,
              streamRowCount = streamRowCount,
              session = session
            )

          val leftRDD = createPartitionedRDD2(optimalPartitions, leftExec,
            leftKeys, leftExec.schema)
          val rightRDD = rightExec.execute()

          val parentRDD = leftRDD.dependencies.head.rdd // İlk parent RDD'yi al
          val parentPreferredLocations = parentRDD.preferredLocations(parentRDD.partitions(0))
          println(s"Parent Preferred Locations: $parentPreferredLocations")


          (planLater(right), planLater(left), rightRDD, leftRDD,
            rightKeys, leftKeys)

        case BuildRight =>
          // if(right.stats.sizeInBytes.toDouble < 1000) {
        //   return Nil
          // }

          if(qNameOpt > 5 || right.stats.sizeInBytes.toDouble < 2000) {
            return Nil
          }

          qNameOpt = qNameOpt + 1
          session.conf.set("queryOptCnt", qNameOpt)

          // Right side is build, so left is streamed
          val leftExec = session.sessionState.executePlan(left).executedPlan
          val rightExec = session.sessionState.executePlan(right).executedPlan

          val streamRowCount: BigInt = right.stats.rowCount.getOrElse(1)

          // Call the method to calculate optimal partitions for build and stream sides
          // val optimalPartitions = 16
          val optimalPartitions =
            calculateOptimalPartitionsWithMixedNodes(
              buildSize = left.stats.sizeInBytes.toDouble,
              streamRowCount = streamRowCount,
              session = session
            )

          val rightRDD = createPartitionedRDD2(optimalPartitions,
            rightExec, rightKeys, rightExec.schema)
          val leftRDD = leftExec.execute()

          val parentRDD = leftRDD.dependencies.head.rdd // İlk parent RDD'yi al
          val parentPreferredLocations = parentRDD.preferredLocations(parentRDD.partitions(0))
          println(s"Parent Preferred Locations: $parentPreferredLocations")

          (planLater(left), planLater(right), leftRDD, rightRDD, leftKeys,
            rightKeys)
      }

      side match {
        case BuildLeft =>
          Seq(BroadcastHashJoinExec(
            leftKeys,
            rightKeys,
            joinType,
            side,
            nonEquiCond,
            buildExec,   // streamedExec (right)
            streamedExec     // buildExec (left)
          ))

        case BuildRight =>
          Seq(BroadcastHashJoinExec(
            leftKeys,
            rightKeys,
            joinType,
            side,
            nonEquiCond,
            streamedExec,    // streamedExec (left)
            buildExec   // buildExec (right)
          ))
      }
    }.getOrElse(Nil)
  }


  private def analyzeSkewness(rdd: RDD[_], skewnessThreshold: Double = 2.0): Boolean = {
    // Her partisyonun boyutunu hesapla
    val partitionDistribution = rdd.mapPartitionsWithIndex { (index, iter) =>
      Iterator((index, iter.size))
    }.collect()

    // Çarpıklık metriklerini hesapla
    val maxKeysInPartition = partitionDistribution.map(_._2).max
    val totalKeys = partitionDistribution.map(_._2).sum
    val averageKeysPerPartition = totalKeys.toDouble / partitionDistribution.length
    val skewnessRatio = maxKeysInPartition / averageKeysPerPartition

    // Çarpıklık tespit edilirse logla ve sonuç döndür
    if (skewnessRatio > skewnessThreshold) {
      logWarning(s"Skewness detected: Skewness Ratio = $skewnessRatio, Max Keys = $maxKeysInPartition, " +
        s"Avg Keys = $averageKeysPerPartition")
      true
    } else {
      logInfo(s"Skewness is within acceptable limits: Skewness Ratio = $skewnessRatio")
      false
    }
  }



  private def createProjection(schema: Seq[Attribute]) = UnsafeProjection.create(schema, schema)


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

  private def log2(num : BigInt) : BigInt = {
    if (num <= 1) 0 else BigDecimal(math.log(num.doubleValue()) / math.log(2.0)).toBigInt
  }

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = ???


  def createPartitionedRDD2(
                            numPartitions: Int,
                            execPlan: SparkPlan,
                            keys: Seq[org.apache.spark.sql.catalyst.expressions.Expression],
                            schema: org.apache.spark.sql.types.StructType
                          ): RDD[(Seq[Any], InternalRow)] = {
    execPlan.execute().mapPartitions { rows =>
      val projection = UnsafeProjection.create(execPlan.output, execPlan.output)
      val boundKeys = keys.map(k => BindReferences.bindReference(k, execPlan.output))

      rows.map { row =>
        val projectedRow = projection(row)
        val convertedRow = projectedRow.asInstanceOf[InternalRow]

        val originalKey = boundKeys.map(k => k.eval(convertedRow))
        val saltedKey = originalKey :+ scala.util.Random.nextInt(numPartitions) // Salt ekleniyor

        (saltedKey, convertedRow)
      }
    }.partitionBy(new HashPartitioner(numPartitions))
  }

  def createPartitionedRDD(
                            numPartitions: Int,
                            execPlan: SparkPlan,
                            keys: Seq[org.apache.spark.sql.catalyst.expressions.Expression],
                            schema: org.apache.spark.sql.types.StructType
                          ): RDD[(Seq[Any], InternalRow)] = {
    val rdd = execPlan.execute().mapPartitions { rows =>
      val projection = UnsafeProjection.create(execPlan.output, execPlan.output)
      val boundKeys = keys.map(k => BindReferences.bindReference(k, execPlan.output))

      rows.map { row =>
        val projectedRow = projection(row)
        val convertedRow = projectedRow.asInstanceOf[InternalRow]

        (boundKeys.map(k => k.eval(convertedRow)), convertedRow)
      }
    }

    // Partitioning işlemi
    val partitionedRDD = rdd.partitionBy(new HashPartitioner(numPartitions))

    // Preferred Locations için ayar
    val preferredLocations = new RDD[(Seq[Any], InternalRow)](partitionedRDD) {
      override def getPreferredLocations(split: Partition): Seq[String] = {
        getPreferredDataNodesForPartition(split.index, execPlan)
      }

      override def compute(split: Partition, context: TaskContext): Iterator[(Seq[Any], InternalRow)] = {
        partitionedRDD.iterator(split, context)
      }

      override protected def getPartitions: Array[Partition] = partitionedRDD.partitions
    }

    preferredLocations.count()
    preferredLocations
  }

  def getPreferredDataNodesForPartition(
                                         partitionIndex: Int,
                                         execPlan: SparkPlan
                                       ): Seq[String] = {
    // ExecPlan'in RDD'sini al
    val rdd = execPlan.execute()

    // Partition'ın preferred locations bilgilerini al
    val preferredLocations = rdd.preferredLocations(rdd.partitions(partitionIndex))

    val rddType = execPlan.execute().getClass.getSimpleName
    println(s"RDD Type: $rddType")

    // Eğer preferredLocations null veya boşsa, default bir değer döndür
    if (preferredLocations != null && preferredLocations.nonEmpty) {
      preferredLocations.distinct // Benzersiz düğüm isimlerini döndür
    } else {
      Seq.empty[String] // Hiçbir bilgi yoksa boş Seq döndür
    }
  }




}


