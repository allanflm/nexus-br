# Databricks notebook source
# MAGIC %md
# MAGIC # Coleta: Data Dragon → landing
# MAGIC
# MAGIC O Data Dragon é o CDN público da Riot: sem chave e sem limite. Ele tem o que a Riot API não manda, ou seja,
# MAGIC os **nomes em português** e as **imagens** de campeões, itens, runas e feitiços.
# MAGIC
# MAGIC Baixa os arquivos das 3 versões mais recentes (cobrem ~6 semanas de patches), porque cada partida precisa dos
# MAGIC dados do patch em que foi jogada. Versão já baixada não é baixada de novo. As imagens não são copiadas:
# MAGIC a Silver guarda só a URL, e o site carrega direto do CDN.

# COMMAND ----------

import glob
import gzip
import json
import os
from datetime import UTC, datetime

import requests

from logs import Log

dbutils.widgets.text("catalogo", "nexus")  # outro catálogo só para testar sem mexer em produção
CATALOG = dbutils.widgets.get("catalogo")
ROOT = f"/Volumes/{CATALOG}/landing/raw/ddragon"
TODAY = datetime.now(UTC).date().isoformat()
CDN = "https://ddragon.leagueoflegends.com"
FILES = ["champion", "item", "runesReforged", "summoner"]
VERSIONS_TO_KEEP = 3
log = Log("🐉", "Coleta: Data Dragon → landing", CATALOG)

# COMMAND ----------


def get_json(url: str):
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    return response.json()


downloaded = {os.path.basename(path).split("_")[0] for path in glob.glob(f"{ROOT}/*/*.json.gz")}
latest = get_json(f"{CDN}/api/versions.json")[:VERSIONS_TO_KEEP]
new_versions = [version for version in latest if version not in downloaded]

log.secao("📥", f"Versões mais recentes: {', '.join(latest)}")
directory = f"{ROOT}/ingest_date={TODAY}"
os.makedirs(directory, exist_ok=True)
for version in new_versions:
    for name in FILES:
        payload = get_json(f"{CDN}/cdn/{version}/data/pt_BR/{name}.json")
        # O nome do arquivo leva a versão: 16.24.1_item.json.gz
        with open(f"{directory}/{version}_{name}.json.gz", "wb") as file:
            file.write(gzip.compress(json.dumps(payload).encode("utf-8")))
    log.ok(f"{version}: {len(FILES)} arquivos baixados")

if not new_versions:
    log.info("Nada para baixar: todas já estavam na landing")
log.fim(f"{len(new_versions)} versões novas")

# COMMAND ----------

# Célula só para a saída: o Databricks apaga os logs da célula que chama o exit
dbutils.notebook.exit(json.dumps({"versoes": latest, "baixadas": new_versions}))
