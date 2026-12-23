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
# MAGIC - **Arquivo corrompido não para a ingestão**: se o JSON não abre, `payload` fica nulo e o texto original vai
# MAGIC   para `_texto_invalido`. A Silver ignora essas linhas, e o resumo no fim mostra quantas são.
# MAGIC - Colunas adicionadas: `arquivo` (nome sem extensão: o id da partida, o elo do ladder ou `<versão>_<arquivo>`
# MAGIC   do Data Dragon), `ingest_date`, `_source_file`, `_ingested_at` e `_texto_invalido`.

# COMMAND ----------

import json

from pyspark.sql import functions as F

from logs import Log, numero
from tabelas import sql_colunas_novas, sql_documentar

dbutils.widgets.text("catalogo", "nexus")  # outro catálogo só para testar sem mexer em produção
CATALOG = dbutils.widgets.get("catalogo")
LANDING = f"/Volumes/{CATALOG}/landing/raw"
CHECKPOINTS = f"/Volumes/{CATALOG}/bronze/checkpoints"
# tabela Bronze -> (pasta na landing, comentário da tabela)
SOURCES = {
    "riot_league": ("riot/league", "Ladder da fila ranqueada solo/duo do BR1, um arquivo por elo e divisão."),
    "riot_matches": ("riot/matches", "Partidas da Riot API (match-v5), uma por arquivo."),
    "riot_timelines": ("riot/timelines", "Linha do tempo das partidas (match-v5 timeline), uma por arquivo."),
    "ddragon": ("ddragon", "Arquivos do Data Dragon em PT-BR: campeões, itens, runas e feitiços de cada versão."),
}
COLUMN_COMMENTS = {
    "arquivo": "Nome do arquivo sem extensão: id da partida, elo do ladder ou <versão>_<tipo> do Data Dragon.",
    "payload": "O JSON como chegou. Nulo quando o arquivo não é um JSON válido.",
    "ingest_date": "Dia da coleta (pasta ingest_date da landing).",
    "_source_file": "Caminho do arquivo na landing.",
    "_ingested_at": "Quando a linha entrou na Bronze.",
    "_texto_invalido": "Texto original do arquivo quando ele não é um JSON válido; nulo nos demais.",
}

# Colunas que entraram depois da primeira carga: tabela criada antes delas precisa ganhá-las
NEW_COLUMNS = {"_texto_invalido": "STRING"}
log = Log("🥉", "Bronze: landing → Delta", CATALOG)

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.checkpoints")

# COMMAND ----------


def ingest(table: str, folder: str) -> int:
    """Leva os arquivos novos da landing para a tabela Bronze e devolve quantos entraram."""
    checkpoint = f"{CHECKPOINTS}/{table}"
    target = f"{CATALOG}.bronze.{table}"
    before = 0
    if spark.catalog.tableExists(target):
        before = spark.table(target).count()
        # O mergeSchema só criaria a coluna quando chegasse arquivo novo, e sem ela a documentação falha
        for command in sql_colunas_novas(target, spark.table(target).columns, NEW_COLUMNS):
            spark.sql(command)

    query = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("wholetext", "true")  # um arquivo = um JSON = uma linha
        .option("cloudFiles.partitionColumns", "ingest_date")
        .load(f"{LANDING}/{folder}")
        .withColumn("payload", F.expr("try_parse_json(value)"))
        .select(
            F.regexp_extract("_metadata.file_name", r"^(.+)\.json\.gz$", 1).alias("arquivo"),
            "payload",
            F.col("ingest_date").cast("date"),
            F.col("_metadata.file_path").alias("_source_file"),
            F.current_timestamp().alias("_ingested_at"),
            F.when(F.col("payload").isNull(), F.col("value")).alias("_texto_invalido"),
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
log.secao("📥", "Carga dos arquivos novos")
for table, (folder, comment) in SOURCES.items():
    new = ingest(table, folder)
    target = f"{CATALOG}.bronze.{table}"
    for command in sql_documentar(target, comment, COLUMN_COMMENTS):
        spark.sql(command)
    stats = spark.table(target).agg(
        F.count("*").alias("total"),
        F.count_if(F.col("payload").isNull()).alias("invalidos"),
        F.count_distinct("arquivo").alias("arquivos"),
    )
    total, invalid, files = stats.first()
    result.append((table, new, total, files, invalid))
    log.ok(f"{table:15} {'+' + numero(new):>8} novos   total {numero(total)} ({numero(files)} arquivos distintos)")
    if invalid:
        log.aviso(f"{table}: {numero(invalid)} arquivos com JSON inválido, guardados em _texto_invalido")

log.fim(f"{numero(sum(row[1] for row in result))} arquivos novos na Bronze")

display(
    spark.createDataFrame(
        result, "tabela string, linhas_novas long, total_bronze long, arquivos_distintos long, invalidos long"
    )
)

# COMMAND ----------

# Célula só para a saída: o Databricks apaga os logs da célula que chama o exit
# Arquivo inválido não para o job, mas fica visível no resultado da tarefa
dbutils.notebook.exit(json.dumps({table: {"novas": new, "invalidos": invalid} for table, new, _, _, invalid in result}))
