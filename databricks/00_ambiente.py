# Databricks notebook source
# MAGIC %md
# MAGIC # Ambiente: catálogo, schemas e volume
# MAGIC
# MAGIC Cria tudo o que o pipeline usa no Unity Catalog. Roda no início de todo job e não muda nada
# MAGIC se já estiver criado, então quem clona o projeto num workspace novo só precisa publicar e rodar o job.
# MAGIC
# MAGIC | Schema | O que guarda |
# MAGIC |---|---|
# MAGIC | `landing` | Volume `raw`: os JSON como chegam da Riot API, do Data Dragon e do Leaguepedia |
# MAGIC | `bronze` | Cópia fiel da landing em Delta, com metadados de rastreabilidade |
# MAGIC | `silver` | Dados limpos: uma linha por partida, por participante, por compra de item |
# MAGIC | `gold` | Tabelas prontas para o site e para o ML |

# COMMAND ----------

dbutils.widgets.text("catalogo", "nexus")  # outro catálogo só para testar sem mexer em produção
CATALOG = dbutils.widgets.get("catalogo")
SCHEMAS = ["landing", "bronze", "silver", "gold"]

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
for schema in SCHEMAS:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.landing.raw")

# COMMAND ----------

# Confere o resultado: o job falha aqui se algo não foi criado
existing = {row.databaseName for row in spark.sql(f"SHOW SCHEMAS IN {CATALOG}").collect()}
missing = set(SCHEMAS) - existing
assert not missing, f"Schemas que não foram criados: {sorted(missing)}"
dbutils.fs.ls(f"/Volumes/{CATALOG}/landing/raw")
print(f"Catálogo {CATALOG} pronto: schemas {', '.join(SCHEMAS)} e volume landing.raw")
