from spark_session import get_spark

spark = get_spark()

def read_csv(path):

    return spark.read.option("header", True).csv(path)


def read_txt(path):
    return spark.read.text(path)