import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "imdb-data"
RESULTS_DIR = ROOT / "imdb-results"
FIGURES_DIR = ROOT / "figures"

SPARK_TOOLS = Path(os.environ.get("SPARK_TOOLS", r"D:\spark-tools"))
if "JAVA_HOME" not in os.environ and (SPARK_TOOLS / "jdk-21").exists():
    os.environ["JAVA_HOME"] = str(SPARK_TOOLS / "jdk-21")
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark import SparkConf
from pyspark.sql import SparkSession


def create_spark(app_name="IMDB ETL"):
    conf = (SparkConf()
            .set("spark.driver.memory", "12g")
            .set("spark.sql.shuffle.partitions", "64")
            .set("spark.sql.execution.arrow.pyspark.enabled", "true")
            .set("spark.ui.showConsoleProgress", "false"))
    if SPARK_TOOLS.exists():
        conf = conf.set("spark.local.dir", str(SPARK_TOOLS / "tmp"))
    spark = (SparkSession.builder
             .master("local[*]")
             .appName(app_name)
             .config(conf=conf)
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark
