# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: tabelas prontas para o site
# MAGIC
# MAGIC Lê a Silver e calcula o que cada página do site mostra. Tudo é por **patch**, **elo** e **rota**. `elo` é o elo
# MAGIC da partida, e toda linha também entra no grupo `TODOS`, que junta os elos (amostra maior). Remakes ficam de fora.
# MAGIC
# MAGIC | Tabela | Página | O que tem |
# MAGIC |---|---|---|
# MAGIC | `tier_list` | Início | partidas, taxa de vitória, de escolha e de banimento e o tier (S a D) de cada campeão |
# MAGIC | `builds` | Campeão | os 3 primeiros itens completos, na ordem de compra (as 5 builds mais usadas) |
# MAGIC | `botas` | Campeão | as botas mais usadas |
# MAGIC | `runas` | Campeão | as combinações de runas mais usadas |
# MAGIC | `feiticos` | Campeão | as duplas de feitiços mais usadas |
# MAGIC | `ordem_habilidades` | Campeão | a prioridade de evolução (Q > E > W) mais usada |
# MAGIC | `matchups` | Campeão | taxa de vitória contra cada adversário da mesma rota |
# MAGIC | `benchmark_elo` | Perfil (Coach) | percentis de farm, ouro, dano, visão e KDA por minuto em cada elo e rota |
# MAGIC | `campeoes`, `itens`, `dim_runas`, `dim_feiticos` | todas | nomes em PT-BR e URLs das imagens, do Data Dragon |
# MAGIC
# MAGIC Taxas com poucas partidas enganam, então: o tier só sai a partir de `MIN_PARTIDAS_TIER` partidas, e a
# MAGIC `taxa_vitoria_ajustada` puxa a taxa para 50% quando a amostra é pequena (como se o campeão tivesse 10 vitórias e
# MAGIC 10 derrotas a mais).

# COMMAND ----------

import json

CATALOG = "nexus"
MIN_PARTIDAS_TIER = 10  # menos que isso, o campeão aparece na tier list sem tier
TOP = 5  # quantas opções de build, runas etc. guardar por campeão

# Participantes de partidas válidas, cada um duas vezes: no elo da partida e no grupo TODOS
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW base AS
SELECT p.* EXCEPT (elo, divisao), m.patch, m.duracao_s, grupo.elo
FROM {CATALOG}.silver.participantes AS p
JOIN {CATALOG}.silver.partidas AS m USING (match_id)
LATERAL VIEW explode(array(m.elo, 'TODOS')) grupo AS elo
WHERE NOT m.remake AND p.rota IS NOT NULL AND m.elo IS NOT NULL
""")


def top_options(table: str, comment: str, option_sql: str, source: str = "base") -> None:
    """As TOP opções mais usadas por patch, elo, rota e campeão, com partidas e taxa de vitória."""
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.gold.{table} COMMENT '{comment}' AS
    WITH opcoes AS (
      SELECT patch, elo, rota, campeao_id, {option_sql}, count(*) AS partidas, sum(int(vitoria)) AS vitorias
      FROM {source}
      GROUP BY ALL
    )
    SELECT * FROM (
      SELECT *,
        round(vitorias / partidas, 4) AS taxa_vitoria,
        round(partidas / sum(partidas) OVER (PARTITION BY patch, elo, rota, campeao_id), 4) AS taxa_uso,
        row_number() OVER (PARTITION BY patch, elo, rota, campeao_id ORDER BY partidas DESC, vitorias DESC) AS posicao
      FROM opcoes
    )
    WHERE posicao <= {TOP}
    """)


# COMMAND ----------

# MAGIC %md ## Tier list

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.gold.tier_list
COMMENT 'Desempenho de cada campeão por patch, elo e rota. tier (S, A, B, C, D) só sai com pelo menos {MIN_PARTIDAS_TIER} partidas e compara campeões da mesma rota pela taxa de vitória ajustada.'
AS
WITH partidas_grupo AS (
  SELECT patch, elo, count(DISTINCT match_id) AS partidas_grupo FROM base GROUP BY ALL
),
bans AS (
  SELECT m.patch, grupo.elo, b.campeao_id, count(DISTINCT b.match_id) AS banimentos
  FROM {CATALOG}.silver.banimentos AS b
  JOIN {CATALOG}.silver.partidas AS m USING (match_id)
  LATERAL VIEW explode(array(m.elo, 'TODOS')) grupo AS elo
  WHERE NOT m.remake AND m.elo IS NOT NULL
  GROUP BY ALL
),
jogos AS (
  SELECT patch, elo, rota, campeao_id, count(*) AS partidas, sum(int(vitoria)) AS vitorias FROM base GROUP BY ALL
),
taxas AS (
  SELECT j.*,
    round(j.vitorias / j.partidas, 4) AS taxa_vitoria,
    round((j.vitorias + 10) / (j.partidas + 20), 4) AS taxa_vitoria_ajustada,
    round(j.partidas / g.partidas_grupo, 4) AS taxa_escolha,
    round(coalesce(b.banimentos, 0) / g.partidas_grupo, 4) AS taxa_banimento
  FROM jogos AS j
  JOIN partidas_grupo AS g USING (patch, elo)
  LEFT JOIN bans AS b USING (patch, elo, campeao_id)
),
ranking AS (
  SELECT patch, elo, rota, campeao_id,
    percent_rank() OVER (PARTITION BY patch, elo, rota ORDER BY taxa_vitoria_ajustada DESC) AS pr
  FROM taxas
  WHERE partidas >= {MIN_PARTIDAS_TIER}
)
SELECT t.*,
  CASE WHEN r.pr IS NULL THEN NULL
    WHEN r.pr <= 0.1 THEN 'S' WHEN r.pr <= 0.3 THEN 'A' WHEN r.pr <= 0.6 THEN 'B' WHEN r.pr <= 0.85 THEN 'C'
    ELSE 'D' END AS tier,
  c.nome AS campeao,
  c.imagem_url
FROM taxas AS t
LEFT JOIN ranking AS r USING (patch, elo, rota, campeao_id)
LEFT JOIN {CATALOG}.silver.campeoes AS c USING (patch, campeao_id)
""")

# COMMAND ----------

# MAGIC %md ## Página do campeão

# COMMAND ----------

# Build: os 3 primeiros itens completos (sem botas), na ordem da primeira compra. Só contam itens que ainda estavam no
# inventário no fim da partida, o que descarta compras desfeitas e itens vendidos.
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW nucleo_build AS
WITH compras AS (
  SELECT match_id, participante_id, item_id, min(momento_ms) AS primeira_compra
  FROM {CATALOG}.silver.eventos_itens
  WHERE tipo = 'ITEM_PURCHASED'
  GROUP BY ALL
)
SELECT b.patch, b.elo, b.rota, b.campeao_id, b.match_id, b.participante_id, b.vitoria,
  slice(transform(array_sort(collect_list(struct(c.primeira_compra, c.item_id))), x -> x.item_id), 1, 3) AS itens
FROM base AS b
JOIN compras AS c USING (match_id, participante_id)
JOIN {CATALOG}.silver.itens AS i ON i.patch = b.patch AND i.item_id = c.item_id
WHERE i.completo AND NOT i.botas AND array_contains(b.itens_finais, c.item_id)
GROUP BY ALL
HAVING count(*) >= 3
""")
top_options(
    "builds",
    "As builds mais usadas: os 3 primeiros itens completos (sem botas) na ordem de compra.",
    "itens",
    source="nucleo_build",
)

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW botas_final AS
SELECT b.*, i.item_id AS botas
FROM base AS b
JOIN {CATALOG}.silver.itens AS i ON i.patch = b.patch AND array_contains(b.itens_finais, i.item_id)
WHERE i.botas AND i.item_id <> 1001
""")
top_options(
    "botas", "As botas mais usadas (no inventário no fim da partida, sem contar a Bota básica).", "botas", "botas_final"
)

top_options(
    "runas",
    "As combinações de runas mais usadas: runa principal, as 6 runas na ordem do jogo e os 3 fragmentos.",
    "arvore_primaria, runa_principal, arvore_secundaria, runas, fragmentos",
)

top_options(
    "feiticos",
    "As duplas de feitiços mais usadas (a ordem das teclas não importa).",
    "array_sort(array(feitico_1, feitico_2)) AS feiticos",
)

# Prioridade: quantos pontos Q, W e E têm nos 9 primeiros pontos distribuídos; empate vai para quem foi evoluída primeiro
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW prioridade_habilidades AS
WITH pontos AS (
  SELECT match_id, participante_id, habilidade,
    row_number() OVER (PARTITION BY match_id, participante_id ORDER BY momento_ms) AS n
  FROM {CATALOG}.silver.habilidades
  WHERE tipo = 'NORMAL'
),
contagem AS (
  SELECT match_id, participante_id, habilidade, count(*) AS pontos, min(n) AS primeiro
  FROM pontos
  WHERE n <= 9 AND habilidade BETWEEN 1 AND 3
  GROUP BY ALL
),
ordem AS (
  SELECT match_id, participante_id,
    array_join(transform(array_sort(collect_list(struct(-pontos, primeiro, habilidade))),
      x -> element_at(array('Q', 'W', 'E'), x.habilidade)), ' > ') AS prioridade
  FROM contagem
  GROUP BY ALL
  HAVING count(*) = 3
)
SELECT b.*, o.prioridade FROM base AS b JOIN ordem AS o USING (match_id, participante_id)
""")
top_options(
    "ordem_habilidades",
    "A prioridade de evolução mais usada, pelos 9 primeiros pontos de habilidade (o R fica de fora).",
    "prioridade",
    "prioridade_habilidades",
)

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.gold.matchups
COMMENT 'Taxa de vitória de cada campeão contra cada adversário da mesma rota, no time oposto.'
AS
SELECT a.patch, a.elo, a.rota, a.campeao_id, o.campeao_id AS oponente_id,
  count(*) AS partidas, sum(int(a.vitoria)) AS vitorias, round(avg(int(a.vitoria)), 4) AS taxa_vitoria
FROM base AS a
JOIN base AS o ON o.match_id = a.match_id AND o.elo = a.elo AND o.rota = a.rota AND o.time_id <> a.time_id
GROUP BY ALL
""")

# COMMAND ----------

# MAGIC %md ## Coach

# COMMAND ----------

# Sem patch: o padrão de farm, ouro e visão de um elo muda pouco de um patch para o outro
spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.gold.benchmark_elo
COMMENT 'Percentis 25, 50 e 75 de métricas por minuto em cada elo e rota, para o Coach comparar um jogador com o padrão do elo dele.'
AS
WITH por_jogador AS (
  SELECT elo, rota, match_id,
    cs / (duracao_s / 60) AS cs_min,
    ouro / (duracao_s / 60) AS ouro_min,
    dano_campeoes / (duracao_s / 60) AS dano_min,
    placar_visao / (duracao_s / 60) AS visao_min,
    (abates + assistencias) / greatest(mortes, 1) AS kda
  FROM base
),
longo AS (
  SELECT elo, rota, match_id, metrica, valor
  FROM por_jogador
  LATERAL VIEW stack(5, 'cs_min', cs_min, 'ouro_min', ouro_min, 'dano_min', dano_min, 'visao_min', visao_min,
    'kda', kda) m AS metrica, valor
)
SELECT elo, rota, metrica, count(*) AS amostras,
  round(percentile_approx(valor, 0.25), 2) AS p25,
  round(percentile_approx(valor, 0.5), 2) AS p50,
  round(percentile_approx(valor, 0.75), 2) AS p75
FROM longo
GROUP BY ALL
""")

# COMMAND ----------

# MAGIC %md ## Dimensões (Data Dragon)

# COMMAND ----------

# Cópias da Silver: só a Gold vai para o Postgres, e o site precisa dos nomes e das imagens
for silver, gold in [
    ("campeoes", "campeoes"),
    ("itens", "itens"),
    ("runas", "dim_runas"),
    ("feiticos", "dim_feiticos"),
]:
    spark.sql(f"""
        CREATE OR REPLACE TABLE {CATALOG}.gold.{gold}
        COMMENT 'Cópia de silver.{silver}: nomes em PT-BR e URLs das imagens, por patch.'
        AS SELECT * FROM {CATALOG}.silver.{silver}
    """)

# COMMAND ----------

# MAGIC %md ## Validação

# COMMAND ----------

TABLES = [
    "tier_list",
    "builds",
    "botas",
    "runas",
    "feiticos",
    "ordem_habilidades",
    "matchups",
    "benchmark_elo",
    "campeoes",
    "itens",
    "dim_runas",
    "dim_feiticos",
]
counts = {table: spark.table(f"{CATALOG}.gold.{table}").count() for table in TABLES}
for table, count in counts.items():
    print(f"{table:18} {count:10}")


def scalar(query: str):
    return spark.sql(query).first()[0]


problems = [f"gold.{table} vazia" for table, count in counts.items() if count == 0]
if found := scalar(f"SELECT count(*) FROM {CATALOG}.gold.tier_list WHERE campeao IS NULL"):
    problems.append(f"{found} linhas da tier list sem nome de campeão (falta o Data Dragon do patch?)")
# Em cada rota, um time ganha e o outro perde: a taxa de vitória do grupo TODOS tem que ficar perto de 50%
win_rate = scalar(f"SELECT sum(vitorias) / sum(partidas) FROM {CATALOG}.gold.tier_list WHERE elo = 'TODOS'")
if not 0.45 <= win_rate <= 0.55:
    problems.append(f"taxa de vitória geral de {win_rate:.3f}, longe de 50%")

assert not problems, "Problemas na Gold: " + "; ".join(problems)

# O resumo fica visível no resultado da tarefa (databricks jobs get-run-output)
dbutils.notebook.exit(json.dumps(counts))
