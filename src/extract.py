from pyspark.sql import SparkSession

spark = SparkSession.builder \
        .appName("Buffer") \
        .getOrCreate()

def read_csv(path):
    return spark.read.option("header", True).csv(path)


def read_txt(path):
    return spark.read.text(path)