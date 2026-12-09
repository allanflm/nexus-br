# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: landing → Delta
# MAGIC
# MAGIC Lê os JSON compactados que a coleta grava em `/Volumes/nexus/landing/raw/riot/<pasta>/` e grava em
# MAGIC `nexus.bronze.riot_<pasta>`, **sem transformar nada**: a Bronze é a cópia fiel do que chegou.
# MAGIC
# MAGIC - **O JSON inteiro numa coluna `VARIANT`** (`payload`): a Riot muda o formato a cada patch, e um campo novo
# MAGIC   não quebra a ingestão. Quem escolhe os campos é a Silver.
# MAGIC - **Auto Loader** (`cloudFiles`) com `availableNow`: processa só os arquivos novos e encerra.
# MAGIC - **Append-only**: a Bronze guarda tudo o que chegou. Quem deduplica é a Silver.
# MAGIC - Colunas adicionadas: `arquivo` (nome sem extensão: o id da partida ou o elo do ladder), `ingest_date`,
# MAGIC   `_source_file` e `_ingested_at`.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "nexus"
LANDING = f"/Volumes/{CATALOG}/landing/raw/riot"
CHECKPOINTS = f"/Volumes/{CATALOG}/bronze/checkpoints"
FOLDERS = ["league", "matches", "timelines"]

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.checkpoints")

# COMMAND ----------


def ingest(folder: str) -> int:
    """Leva os arquivos novos da landing para a tabela Bronze e devolve quantos entraram."""
    checkpoint = f"{CHECKPOINTS}/riot_{folder}"
    target = f"{CATALOG}.bronze.riot_{folder}"
    before = spark.table(target).count() if spark.catalog.tableExists(target) else 0

    query = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("wholetext", "true")  # um arquivo = um JSON = uma linha
        .option("cloudFiles.partitionColumns", "ingest_date")
        .load(f"{LANDING}/{folder}")
        .select(
            F.regexp_extract("_metadata.file_name", r"^(.+)\.json\.gz$", 1).alias("arquivo"),
            F.parse_json("value").alias("payload"),
            F.col("ingest_date").cast("date"),
            F.col("_metadata.file_path").alias("_source_file"),
            F.current_timestamp().alias("_ingested_at"),
        )
        .writeStream.option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(target)
    )
    query.awaitTermination()
    # No serverless o progresso do streaming pode vir sem numInputRows; contar a tabela é mais confiável
    return spark.table(target).count() - before


# COMMAND ----------

result = []
for folder in FOLDERS:
    new = ingest(folder)
    total = spark.table(f"{CATALOG}.bronze.riot_{folder}").count()
    result.append((f"riot_{folder}", new, total))
    print(f"riot_{folder:10} +{new:6}  (total {total})")

display(spark.createDataFrame(result, "tabela string, arquivos_novos long, total_bronze long"))
