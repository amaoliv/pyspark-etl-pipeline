from pyspark.sql.functions import col, substring, to_date

def stage_vendas(raw_df):
    df = raw_df.select(
                    substring(col("value"), 1, 5).cast("int").alias("venda_id"),
                    substring(col("value"), 6, 5).cast("int").alias("cliente_id"),
                    substring(col("value"), 11, 5).cast("int").alias("produto_id"),
                    
                    (substring(col("value"), 16, 8) /100)
                    .cast("decimal(8,2)")
                    .alias("valor"),
                    
                    to_date(substring(col("value"), 24, 8)
                        .cast("string"),"yyyyMMdd")
                        .alias("data_venda"))    
    
    df.write.parquet("/temp/output/staging/vendas.parquet", mode="overwrite")


def stage_clientes(raw_df):
    df = raw_df.select(
                    col("cliente_id").cast("int").alias("cliente_id"),
                    col("nome").cast("string").alias("nome_cliente"),
                    )   
    df.write.parquet("/temp/output/staging/clientes.parquet", mode="overwrite")
