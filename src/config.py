import os
from pathlib import Path
import findspark
from pyspark.sql import SparkSession

# Force Windows to recognize the Hadoop binaries and load the DLL
hadoop_dir = "C:\\hadoop"
os.environ["HADOOP_HOME"] = hadoop_dir
os.environ["PATH"] = f"{hadoop_dir}\\bin;" + os.environ.get("PATH", "")

findspark.init()

# Path definitions safe for Windows 10
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"

# Pointing to the 10,000-row development slice
RAW_DATA_PATH = DATA_DIR / "raw" / "sample_dev.csv"

def get_spark_session():
    """
    Initializes a local SparkSession with strict memory constraints.
    """
    spark = SparkSession.builder \
        .appName("SentimentTrendAPI") \
        .master("local[*]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.executor.memory", "2g") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    return spark





























