# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: landing → Delta
# MAGIC
# MAGIC Lê os JSON compactados que as coletas gravam em `/Volumes/nexus/landing/raw/` e grava em `nexus.bronze`,
# MAGIC **sem transformar nada**: a Bronze é a cópia fiel do que chegou.
# MAGIC
# MAGIC | Landing | Bronze |
# MAGIC |---|---|
# MAGIC | `riot/league/` | `riot_league` |
# MAGIC | `riot/matches/` | `riot_matches` |
# MAGIC | `riot/timelines/` | `riot_timelines` |
# MAGIC | `ddragon/` | `ddragon` |
# MAGIC
# MAGIC - **O JSON inteiro numa coluna `VARIANT`** (`payload`): a Riot muda o formato a cada patch, e um campo novo
# MAGIC   não quebra a ingestão. Quem escolhe os campos é a Silver.
# MAGIC - **Auto Loader** (`cloudFiles`) com `availableNow`: processa só os arquivos novos e encerra.
# MAGIC - **Append-only**: a Bronze guarda tudo o que chegou. Quem deduplica é a Silver.
# MAGIC - Colunas adicionadas: `arquivo` (nome sem extensão: o id da partida, o elo do ladder ou `<versão>_<arquivo>`
# MAGIC   do Data Dragon), `ingest_date`, `_source_file` e `_ingested_at`.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "nexus"
LANDING = f"/Volumes/{CATALOG}/landing/raw"
CHECKPOINTS = f"/Volumes/{CATALOG}/bronze/checkpoints"
# tabela Bronze -> pasta na landing
SOURCES = {
    "riot_league": "riot/league",
    "riot_matches": "riot/matches",
    "riot_timelines": "riot/timelines",
    "ddragon": "ddragon",
}

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.checkpoints")

# COMMAND ----------


def ingest(table: str, folder: str) -> int:
    """Leva os arquivos novos da landing para a tabela Bronze e devolve quantos entraram."""
    checkpoint = f"{CHECKPOINTS}/{table}"
    target = f"{CATALOG}.bronze.{table}"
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
for table, folder in SOURCES.items():
    new = ingest(table, folder)
    total = spark.table(f"{CATALOG}.bronze.{table}").count()
    result.append((table, new, total))
    print(f"{table:15} +{new:6}  (total {total})")

display(spark.createDataFrame(result, "tabela string, arquivos_novos long, total_bronze long"))
