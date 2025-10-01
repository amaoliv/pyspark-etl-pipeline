import os
import sys
from pyspark.sql import SparkSession
import extract, buffer, transform 

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = SparkSession.builder \
        .appName("ETLPipeline") \
        .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

def etl_pipeline(clientes_path: str, vendas_path: str):
    try:
        # Extract raw data
        clientes_raw_df = extract.read_csv(clientes_path)
        vendas_raw_df = extract.read_txt(vendas_path)

        # Load to staging area, clean and validate data
        vendas_staging_df = buffer.stage_vendas(vendas_raw_df)
        clientes_staging_df = buffer.stage_clientes(clientes_raw_df)

        vendas_staging_df.show()
        clientes_staging_df.show()

        # Transform and deliver to target
        resumo_clientes = transform.generate_resumo_clientes()
     
        balanco_produtos = transform.generate_balanco_produtos()
            
    except Exception as e:
        return "Error in ETL pipeline: {e}"
    
    return []

if __name__ == "__main__":
    clientes =  "src/raw/clientes.csv"
    vendas =  "src/raw/vendas.txt"

    etl_pipeline(clientes, vendas)