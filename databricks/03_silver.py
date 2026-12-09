# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: JSON da Riot → tabelas
# MAGIC
# MAGIC Lê `nexus.bronze.riot_*`, fica com a versão mais recente de cada arquivo e abre o JSON em tabelas com uma linha
# MAGIC por coisa. É a camada que o ML consome (por Delta Sharing), então cada tabela tem comentário.
# MAGIC
# MAGIC | Tabela | Uma linha por | Origem |
# MAGIC |---|---|---|
# MAGIC | `jogadores_elo` | jogador do ladder (o elo mais recente) | ladder |
# MAGIC | `participantes` | jogador em cada partida | partida |
# MAGIC | `partidas` | partida | partida |
# MAGIC | `banimentos` | campeão banido em uma partida | partida |
# MAGIC | `eventos_itens` | compra, venda, desfazer ou consumo de item | timeline |
# MAGIC | `habilidades` | ponto de habilidade | timeline |
# MAGIC | `estado_por_minuto` | jogador em cada minuto da partida | timeline |
# MAGIC
# MAGIC Recria as tabelas a cada execução: rodar de novo dá sempre o mesmo resultado. A validação no final interrompe o
# MAGIC job se faltar partida, participante ou timeline.

# COMMAND ----------

import json

CATALOG = "nexus"

# A Bronze é append-only: se um arquivo chegou mais de uma vez, vale o mais recente
for folder in ["league", "matches", "timelines"]:
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW ultimos_{folder} AS
        SELECT * FROM {CATALOG}.bronze.riot_{folder}
        QUALIFY row_number() OVER (PARTITION BY arquivo ORDER BY _ingested_at DESC) = 1
    """)

# COMMAND ----------

# MAGIC %md ## Ladder

# COMMAND ----------

# Mestre, Grão-Mestre e Desafiante vêm como {"tier": ..., "entries": [...]}; os outros elos, como uma lista de entradas
spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.silver.jogadores_elo
COMMENT 'Elo mais recente de cada jogador que apareceu no ladder coletado (fila ranqueada solo/duo do BR1).'
AS
SELECT
  e.value:puuid::string AS puuid,
  coalesce(e.value:tier::string, l.payload:tier::string) AS elo,
  e.value:rank::string AS divisao,
  e.value:leaguePoints::int AS pdl,
  e.value:wins::int AS vitorias,
  e.value:losses::int AS derrotas,
  l.ingest_date AS data_ladder
FROM ultimos_league AS l,
  LATERAL variant_explode(coalesce(l.payload:entries, l.payload)) AS e
QUALIFY row_number() OVER (PARTITION BY e.value:puuid::string ORDER BY l.ingest_date DESC) = 1
""")

# COMMAND ----------

# MAGIC %md ## Partidas e participantes

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.silver.participantes
COMMENT 'Um jogador em uma partida: campeão, rota, resultado, estatísticas finais, itens finais, runas e feitiços. elo só vem preenchido para quem estava no ladder coletado.'
AS
WITH p AS (
  SELECT m.arquivo AS match_id, x.value AS p
  FROM ultimos_matches AS m, LATERAL variant_explode(m.payload:info.participants) AS x
)
SELECT
  p.match_id,
  p:participantId::int AS participante_id,
  p:puuid::string AS puuid,
  p:teamId::int AS time_id,
  p:win::boolean AS vitoria,
  p:championId::int AS campeao_id,
  p:championName::string AS campeao,
  nullif(p:teamPosition::string, '') AS rota,
  p:champLevel::int AS nivel,
  p:kills::int AS abates,
  p:deaths::int AS mortes,
  p:assists::int AS assistencias,
  p:totalMinionsKilled::int + p:neutralMinionsKilled::int AS cs,
  p:goldEarned::int AS ouro,
  p:totalDamageDealtToChampions::int AS dano_campeoes,
  p:totalDamageTaken::int AS dano_recebido,
  p:visionScore::int AS placar_visao,
  p:summoner1Id::int AS feitico_1,
  p:summoner2Id::int AS feitico_2,
  filter(array(p:item0::int, p:item1::int, p:item2::int, p:item3::int, p:item4::int, p:item5::int), i -> i <> 0)
    AS itens_finais,
  p:item6::int AS amuleto,
  p:perks.styles[0].style::int AS arvore_primaria,
  p:perks.styles[0].selections[0].perk::int AS runa_principal,
  p:perks.styles[1].style::int AS arvore_secundaria,
  array(
    p:perks.styles[0].selections[0].perk::int, p:perks.styles[0].selections[1].perk::int,
    p:perks.styles[0].selections[2].perk::int, p:perks.styles[0].selections[3].perk::int,
    p:perks.styles[1].selections[0].perk::int, p:perks.styles[1].selections[1].perk::int
  ) AS runas,
  array(p:perks.statPerks.offense::int, p:perks.statPerks.flex::int, p:perks.statPerks.defense::int) AS fragmentos,
  j.elo,
  j.divisao
FROM p
LEFT JOIN {CATALOG}.silver.jogadores_elo AS j ON j.puuid = p:puuid::string
""")

# COMMAND ----------

# O elo da partida é o mais comum entre os participantes de elo conhecido (na prática, o jogador sorteado no ladder)
spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.silver.partidas
COMMENT 'Uma partida ranqueada solo/duo do BR1. patch é a versão curta (16.23). remake indica partida encerrada antes dos 3,5 minutos. elo é o mais comum entre os participantes com elo conhecido.'
AS
WITH elo AS (
  SELECT match_id, mode(elo) AS elo FROM {CATALOG}.silver.participantes WHERE elo IS NOT NULL GROUP BY match_id
)
SELECT
  m.arquivo AS match_id,
  m.payload:info.gameVersion::string AS versao_jogo,
  substring_index(m.payload:info.gameVersion::string, '.', 2) AS patch,
  timestamp_millis(m.payload:info.gameCreation::bigint) AS inicio,
  m.payload:info.gameDuration::int AS duracao_s,
  m.payload:info.queueId::int AS fila,
  CASE WHEN m.payload:info.teams[0].win::boolean
    THEN m.payload:info.teams[0].teamId::int ELSE m.payload:info.teams[1].teamId::int END AS time_vencedor,
  coalesce(m.payload:info.participants[0].gameEndedInEarlySurrender::boolean, false) AS remake,
  elo.elo,
  m.ingest_date AS data_coleta
FROM ultimos_matches AS m
LEFT JOIN elo ON elo.match_id = m.arquivo
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.silver.banimentos
COMMENT 'Campeões banidos em cada partida, por time. ordem é a vez do banimento (1 a 5 em cada time).'
AS
SELECT
  m.arquivo AS match_id,
  t.value:teamId::int AS time_id,
  b.value:pickTurn::int AS ordem,
  b.value:championId::int AS campeao_id
FROM ultimos_matches AS m,
  LATERAL variant_explode(m.payload:info.teams) AS t,
  LATERAL variant_explode(t.value:bans) AS b
WHERE b.value:championId::int > 0
""")

# COMMAND ----------

# MAGIC %md ## Timeline

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TEMP VIEW eventos AS
SELECT t.arquivo AS match_id, e.value AS ev
FROM ultimos_timelines AS t,
  LATERAL variant_explode(t.payload:info.frames) AS f,
  LATERAL variant_explode(f.value:events) AS e
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.silver.eventos_itens
COMMENT 'Eventos de item na ordem em que aconteceram. tipo: ITEM_PURCHASED (compra), ITEM_SOLD (venda), ITEM_UNDO (compra desfeita: item_id é o item devolvido) e ITEM_DESTROYED (consumido ou usado para montar outro item).'
AS
SELECT
  match_id,
  ev:participantId::int AS participante_id,
  ev:timestamp::bigint AS momento_ms,
  ev:type::string AS tipo,
  coalesce(ev:itemId::int, ev:beforeId::int) AS item_id
FROM eventos
WHERE ev:type::string IN ('ITEM_PURCHASED', 'ITEM_SOLD', 'ITEM_UNDO', 'ITEM_DESTROYED')
  AND ev:participantId::int BETWEEN 1 AND 10
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.silver.habilidades
COMMENT 'Cada ponto de habilidade distribuído. habilidade: 1 = Q, 2 = W, 3 = E, 4 = R.'
AS
SELECT
  match_id,
  ev:participantId::int AS participante_id,
  ev:timestamp::bigint AS momento_ms,
  ev:skillSlot::int AS habilidade,
  ev:levelUpType::string AS tipo
FROM eventos
WHERE ev:type::string = 'SKILL_LEVEL_UP'
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.silver.estado_por_minuto
COMMENT 'Foto de cada jogador a cada minuto: ouro, experiência, nível, farm, dano e posição no mapa.'
AS
SELECT
  t.arquivo AS match_id,
  cast(pf.key AS int) AS participante_id,
  f.pos AS minuto,
  pf.value:totalGold::int AS ouro_total,
  pf.value:currentGold::int AS ouro_atual,
  pf.value:xp::int AS xp,
  pf.value:level::int AS nivel,
  pf.value:minionsKilled::int + pf.value:jungleMinionsKilled::int AS cs,
  pf.value:damageStats.totalDamageDoneToChampions::int AS dano_campeoes,
  pf.value:position.x::int AS pos_x,
  pf.value:position.y::int AS pos_y
FROM ultimos_timelines AS t,
  LATERAL variant_explode(t.payload:info.frames) AS f,
  LATERAL variant_explode(f.value:participantFrames) AS pf
""")

# COMMAND ----------

# MAGIC %md ## Validação

# COMMAND ----------

TABLES = [
    "jogadores_elo",
    "participantes",
    "partidas",
    "banimentos",
    "eventos_itens",
    "habilidades",
    "estado_por_minuto",
]
counts = {table: spark.table(f"{CATALOG}.silver.{table}").count() for table in TABLES}
for table, count in counts.items():
    print(f"{table:18} {count:10}")


def scalar(query: str) -> int:
    return spark.sql(query).first()[0]


problems = []
checks = {
    "partidas sem 10 participantes": f"""
        SELECT count(*) FROM (SELECT match_id FROM {CATALOG}.silver.participantes GROUP BY match_id HAVING count(*) <> 10)
    """,
    "partidas sem timeline": f"""
        SELECT count(*) FROM {CATALOG}.silver.partidas AS p
        LEFT ANTI JOIN (SELECT DISTINCT match_id FROM {CATALOG}.silver.estado_por_minuto) AS t USING (match_id)
    """,
    "partidas sem patch ou início": f"""
        SELECT count(*) FROM {CATALOG}.silver.partidas WHERE patch IS NULL OR inicio IS NULL
    """,
    "participantes sem puuid ou campeão": f"""
        SELECT count(*) FROM {CATALOG}.silver.participantes WHERE puuid IS NULL OR campeao IS NULL
    """,
    "partidas fora da fila solo/duo": f"""
        SELECT count(*) FROM {CATALOG}.silver.partidas WHERE fila <> 420
    """,
}
for name, query in checks.items():
    if found := scalar(query):
        problems.append(f"{found} {name}")

assert counts["partidas"] > 0, "A Silver ficou sem partidas"
assert not problems, "Problemas na Silver: " + "; ".join(problems)

# O resumo fica visível no resultado da tarefa (databricks jobs get-run-output)
dbutils.notebook.exit(json.dumps(counts))
