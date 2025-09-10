# DPJoin

**DPJoin** implements a **cost-based distributed join optimization method** on top of **Spark SQL**. It automatically selects the optimal join methods for logical joins when planning the physical execution for an optimized logical plan. DPJoin replaces the original Spark SQL `JoinSelection` rule.

The feature is enabled by setting the Spark configuration:

```bash
spark.sql.adaptive.cost.join.enabled = true
```

This project is a **fork of Apache Spark** (https://github.com/apache/spark) with extensions for distributed join optimization. It builds upon the open-source work by Liang Feng (https://github.com/liangfengsid/relJoin) and extends it for DPJoin.

---

## 📦 Requirements

- **Java 8+** or OpenJDK  
- **SBT (Scala Build Tool)**  
- **Spark 3.x** compatible with Hadoop v3.3.2  
- **YARN and HDFS** (for distributed execution)  
- **TPC-DS kit** (for generating benchmark datasets)  

---

## ⚙️ Setup

### 1. Hadoop and YARN

If you want to run DPJoin on a cluster using **YARN** with **HDFS**:

1. Install Hadoop and deploy a YARN cluster. See [Hadoop Installation Guide](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/ClusterSetup.html)  
2. Set the `HADOOP_HOME` environment variable to your Hadoop installation path:

```bash
export HADOOP_HOME=/path/to/hadoop
```

3. Start HDFS and YARN:

```bash
$HADOOP_HOME/sbin/start-all.sh
```

---

### 2. Compile DPJoin

Compile Spark with Hadoop and YARN support. Assume `$SPARK_HOME` points to the DPJoin project directory:

```bash
cd $SPARK_HOME
build/sbt -Pyarn -Dhadoop.version=3.3.2 package
```

Deploy the compiled project to each node in the YARN cluster (same path on all nodes).  
For more details, see the [Spark Deploying Guide](https://spark.apache.org/docs/latest/running-on-yarn.html).

---

### 3. Generate TPC-DS Dataset

The TPC-DS dataset generator is included as a **submodule**.

1. Update the submodule:

```bash
git submodule update --init --recursive
```

2. Compile the generator depending on your OS:

**Linux (Ubuntu/Debian):**
```bash
sudo apt-get install gcc make flex bison byacc git
cd tpcds-kit/tools
make OS=LINUX
```

**Mac OSX:**
```bash
xcode-select --install
cd tpcds-kit/tools
make OS=MACOS
```

3. Generate a **unit-scale TPC-DS dataset**:

```bash
cd $SPARK_HOME
mkdir -p ~/benchmark/tpcds/
tpcds-kit/tools/dsdgen -dir ~/benchmark/tpcds/ -DISTRIBUTIONS $SPARK_HOME/tpcds-kit/tools/tpcds.idx -scale 1 -verbose y -terminate n
```

4. Convert the dataset to **Parquet format** for Spark SQL:

```bash
build/sbt "sql/test:runMain org.apache.spark.sql.GenTPCDSDataFromFile --dsdgenDir /home/xxx/benchmark/tpcds --location /home/xxx/benchmark/tpcdsTable --scaleFactor 1"
```

5. If running on YARN, upload the dataset to HDFS:

```bash
$HADOOP_HOME/bin/hadoop fs -mkdir /benchmark
$HADOOP_HOME/bin/hadoop fs -put -d ~/benchmark/tpcdsTable/ /benchmark/
```

---

### 4. Run Benchmark

To execute TPC-DS queries with DPJoin:

```bash
$SPARK_HOME/bin/spark-submit run-example [SPARK_OPTIONS] org.apache.spark.examples.sql.TPCDSRun [DATASET_DIR] [COMMAND] [JOIN_STRATEGY] [RUN_TIMES]
```

- **COMMAND:** `execute` or `explain`  
- **JOIN_STRATEGY:** `ShuffleSortJoin`, `ShuffleHashJoin`,

### 📊 Results

You can find the benchmark results in the [`results`](./results) directory.  
This folder contains **JSON files** with the execution results for DPJoin.

- Each JSON file represents the output of a TPC-DS query run.
- Useful for analyzing query performance and join strategy comparison.

[Open results directory](./results)
