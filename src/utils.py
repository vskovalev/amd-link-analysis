import os 
import pyspark
import subprocess
from pathlib import Path
from pyspark.sql import DataFrame, SparkSession

from spark_config import RuntimeConfig

def get_runtime(*, mode: str) -> RuntimeConfig:
    graph_cache_dir = ".cache/arxiv_graph_cache"
    if mode == "docker":
        data_path = "hdfs://namenode:8020/user/arxiv/arxiv-metadata-oai-snapshot.json"

    else:
        data_path = "arxiv-metadata-oai-snapshot.json"

    spark_home = os.environ.get("SPARK_HOME")
    if not spark_home:
        spark_home = Path(pyspark.__file__).resolve().parent

    return RuntimeConfig(
        mode=mode,
        spark_home=str(spark_home),
        data_path=str(data_path),
        graph_cache_dir=str(graph_cache_dir),
    )

def java_version_string() -> str:
    result = subprocess.run(
        ["java", "-version"],
        capture_output=True,
        text=True
    )
    return (result.stderr or result.stdout).splitlines()[0]

def stop_spark() -> None: 
    spark = SparkSession.getActiveSession()
    if spark is not None:
        spark.stop()

def create_spark(
    app_name: str,
    *,
    runtime: RuntimeConfig,
    memory: str = "2g",
    local_cores: str = "[*]",) -> SparkSession:
    os.environ.setdefault("SPARK_HOME", runtime.spark_home)

    builder = SparkSession.builder.appName(app_name)

    if runtime.mode == "docker":
        os.environ.pop("SPARK_MASTER", None)
        builder = (
            builder.master("spark://spark-master:7077")
            .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
            .config("spark.driver.host", "jupyter")
            .config("spark.driver.bindAddress", "0.0.0.0")
            .config("spark.driver.memory", memory)
            .config("spark.executor.memory", "4g")
            .config("spark.executor.cores", "2")
            .config("spark.sql.shuffle.partitions", "128")
            .config("spark.sql.adaptive.enabled", "true")
            .config(
                "spark.pyspark.python", "/opt/conda/bin/python"
            )
            .config(
                "spark.pyspark.driver.python", "/opt/conda/bin/python"
            )
        )
    else:
        builder = builder.master(f"local{local_cores}").config(
            "spark.driver.memory", memory
        )
    return builder.getOrCreate()

def read_papers_json(
    *, 
    spark: SparkSession, 
    runtime: RuntimeConfig) -> DataFrame:
    return spark.read.json(runtime.data_path)