from pyspark.sql import SparkSession
import os
import sys

def get_spark():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    return SparkSession.builder \
        .appName("ETLPipeline") \
        .getOrCreate()
    
     