# Databricks notebook source
# MAGIC %md
# MAGIC # 🎮 Orquestrador: roda o Nexus BR inteiro
# MAGIC
# MAGIC Abra este notebook e clique em **Run all**. Ele roda os outros na ordem certa e mostra um quadro com o resultado.
# MAGIC
# MAGIC | Ordem | Notebook | O que faz | Se falhar |
# MAGIC |---|---|---|---|
# MAGIC | 1 | 🏗️ `00_ambiente` | Cria catálogo, schemas e volume | Para tudo |
# MAGIC | 2 | ⚔️ `01_coleta_riot` | Busca partidas novas na Riot API | Segue com as partidas já coletadas |
# MAGIC | 3 | 🐉 `01b_ddragon` | Busca nomes e imagens no Data Dragon | Segue com as versões já baixadas |
# MAGIC | 4 | 🥉 `02_bronze` | Leva a landing para Delta | Para tudo |
# MAGIC | 5 | 🥈 `03_silver` | Abre o JSON em tabelas limpas | Para tudo |
# MAGIC | 6 | 🥇 `04_gold` | Calcula as tabelas do site e do ML | Para tudo |
# MAGIC
# MAGIC **Sem chave da Riot?** Pode rodar mesmo assim. Com `coletar_riot` em `auto`, o orquestrador testa a chave antes: se
# MAGIC ela venceu ou não existe, pula só a coleta. Quando você trocar a chave, a coleta volta sozinha.
# MAGIC
# MAGIC **Parâmetros** (no topo da página):
# MAGIC - `catalogo`: `nexus` é produção; `nexus_dev` é para testar. A coleta da Riot só roda em `nexus`, porque sempre grava lá.
# MAGIC - `coletar_riot`: `auto` testa a chave e decide; `nao` pula sempre.
# MAGIC - `partidas_por_elo`: tamanho da coleta.
# MAGIC
# MAGIC Para ver o log completo de uma etapa, clique no link **Notebook job** que aparece durante a execução.

# COMMAND ----------

import json

from execucao import (
    Etapa,
    conclusao,
    painel_html,
    resumir_bronze,
    resumir_coleta,
    resumir_ddragon,
    resumir_tabelas,
    rodar,
)
from logs import Log
from riot_client import RiotClient

dbutils.widgets.text("catalogo", "nexus")
dbutils.widgets.dropdown("coletar_riot", "auto", ["auto", "nao"])
dbutils.widgets.text("partidas_por_elo", "10")

CATALOG = dbutils.widgets.get("catalogo")
COLETAR_RIOT = dbutils.widgets.get("coletar_riot")
PARAMETROS = {"catalogo": CATALOG, "partidas_por_elo": dbutils.widgets.get("partidas_por_elo")}

ETAPAS = [
    Etapa("🏗️", "Ambiente", "00_ambiente", lambda saida: f"{len(saida['schemas'])} schemas prontos", timeout_s=600),
    Etapa("⚔️", "Coleta da Riot", "01_coleta_riot", resumir_coleta, essencial=False, timeout_s=2400),
    Etapa("🐉", "Data Dragon", "01b_ddragon", resumir_ddragon, essencial=False, timeout_s=900),
    Etapa("🥉", "Bronze", "02_bronze", resumir_bronze),
    Etapa("🥈", "Silver", "03_silver", resumir_tabelas),
    Etapa("🥇", "Gold", "04_gold", resumir_tabelas),
]

log = Log("🎮", "Nexus BR: pipeline completo", CATALOG)

# COMMAND ----------

# MAGIC %md ## 🔑 Chave da Riot

# COMMAND ----------


def motivo_para_pular_a_riot() -> str:
    """Vazio se dá para coletar; senão, o motivo de não coletar."""
    if COLETAR_RIOT == "nao":
        return "coletar_riot está em 'nao'"
    if CATALOG != "nexus":
        return f"a coleta sempre grava em nexus, e esta execução usa {CATALOG}"
    try:
        chave = dbutils.secrets.get("nexus", "riot_api_key")
    except Exception:
        return "não achei o segredo riot_api_key no escopo nexus"
    try:
        funciona = RiotClient(chave).chave_funciona()
    except Exception as erro:
        return f"a Riot não respondeu ao teste da chave ({type(erro).__name__})"
    return "" if funciona else "a chave da Riot venceu ou não é válida"


log.secao("🔑", "Teste da chave da Riot")
motivo = motivo_para_pular_a_riot()
if motivo:
    log.aviso(f"Coleta da Riot desligada nesta execução: {motivo}")
    log.info("O resto roda com as partidas que já estão na landing")
else:
    log.ok("Chave válida: a coleta vai rodar")

# COMMAND ----------

# MAGIC %md ## 🚀 Execução

# COMMAND ----------

resultados = rodar(
    ETAPAS,
    executar=lambda etapa: dbutils.notebook.run(f"./{etapa.notebook}", etapa.timeout_s, PARAMETROS),
    pular={"01_coleta_riot": motivo} if motivo else {},
    log=log,
)
situacao, frase = conclusao(resultados)
log.fim(frase)

# COMMAND ----------

# MAGIC %md ## 📊 Resultado

# COMMAND ----------

displayHTML(painel_html(resultados, CATALOG))

# COMMAND ----------

# Falha aqui, depois do quadro, para o resultado continuar visível
if situacao == "falhou":
    raise RuntimeError(f"{frase}. Abra o link 'Notebook job' da etapa para ver o erro completo.")

dbutils.notebook.exit(json.dumps({r.etapa.notebook: r.situacao for r in resultados}))
