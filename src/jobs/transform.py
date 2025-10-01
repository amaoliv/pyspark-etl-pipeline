from pyspark.sql.functions import col, when
from spark_session import get_spark 

spark = get_spark()

def generate_resumo_clientes():

    vendas_staging_df = spark.read.parquet("/temp/output/staging/vendas.parquet")
    clientes_staging_df = spark.read.parquet("/temp/output/staging/clientes.parquet")

    # Join vendas and clientes on cliente_id
    df = vendas_staging_df.join(clientes_staging_df, "cliente_id")
    
    # Aggregate to get total value and total number of sales per client
    df1 = df.groupBy("cliente_id").agg({"valor":"sum"}).withColumnRenamed("sum(valor)", "valor_total")
    df2 = df.groupBy("cliente_id").agg({"venda_id":"count"}).withColumnRenamed("count(venda_id)", "qtd_total_vendas")
    df_join = df1.join(df2, "cliente_id")

    # Calculate average ticket value per client
    df3 = df_join.withColumn("ticket_medio",
    when(
        col("qtd_total_vendas") > 0,
        (col("valor_total") / col("qtd_total_vendas")).cast("decimal(8,2)")
    ).otherwise(0)  )

    # Join with clientes to get client names and select final columns
    df_final = df3.join(df, "cliente_id").withColumnRenamed("nome_cliente", "nome") \
    .withColumnRenamed("qtd_total_vendas", "quantidade_vendas") \
    .withColumnRenamed("valor_total", "total_vendas").select("cliente_id", "nome", "total_vendas", "quantidade_vendas", "ticket_medio", "data_venda")
   
    df_final.write \
    .mode("overwrite") \
    .partitionBy("data_venda") \
    .parquet("/temp/output/target/resumo_clientes.parquet")
    
def generate_balanco_produtos():
    pass