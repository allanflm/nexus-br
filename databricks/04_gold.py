# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: tabelas prontas para o site e para o ML
# MAGIC
# MAGIC Lê a Silver e calcula o que cada página do site mostra. Tudo é por **patch**, **elo** e **rota**. `elo` é o elo
# MAGIC da partida, e toda linha também entra no grupo `TODOS`, que junta os elos (amostra maior). Só entram as partidas
# MAGIC com `partida_valida` (sem remake e com pelo menos 5 minutos).
# MAGIC
# MAGIC | Tabela | Para | O que tem |
# MAGIC |---|---|---|
# MAGIC | `tier_list` | Início | partidas, taxa de vitória, de escolha e de banimento e o tier (S a D) de cada campeão |
# MAGIC | `builds` | Campeão | os 3 primeiros itens completos, na ordem de compra (as 5 builds mais usadas) |
# MAGIC | `botas` | Campeão | as botas mais usadas |
# MAGIC | `runas` | Campeão | as combinações de runas mais usadas |
# MAGIC | `feiticos` | Campeão | as duplas de feitiços mais usadas |
# MAGIC | `ordem_habilidades` | Campeão | a prioridade de evolução (Q > E > W) mais usada |
# MAGIC | `matchups` | Campeão | taxa de vitória contra cada adversário da mesma rota |
# MAGIC | `benchmark_elo` | Perfil (Coach) | percentis de farm, ouro, dano, visão e KDA por minuto em cada elo e rota |
# MAGIC | `ml_jogador_partida` | ML | o que cada jogador tinha aos 10 e aos 15 minutos, contra o oponente de rota, e o resultado |
# MAGIC | `campeoes`, `itens`, `dim_runas`, `dim_feiticos` | todas | nomes em PT-BR e URLs das imagens, do Data Dragon |
# MAGIC
# MAGIC Taxas com poucas partidas enganam, então: o tier só sai a partir de `MIN_PARTIDAS_TIER` partidas, e a
# MAGIC `taxa_vitoria_ajustada` puxa a taxa para 50% quando a amostra é pequena (como se o campeão tivesse 10 vitórias e
# MAGIC 10 derrotas a mais).
# MAGIC
# MAGIC Como na Silver, toda tabela e toda coluna têm comentário e toda tabela tem chave primária conferida.

# COMMAND ----------

import json

from logs import Log, numero
from tabelas import criar_tabela, problemas

dbutils.widgets.text("catalogo", "nexus")  # outro catálogo só para testar sem mexer em produção
CATALOG = dbutils.widgets.get("catalogo")
SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"
MIN_PARTIDAS_TIER = 10  # menos que isso, o campeão aparece na tier list sem tier
TOP = 5  # quantas opções de build, runas etc. guardar por campeão
counts: dict[str, int] = {}
log = Log("🥇", "Gold: tabelas do site e do ML", CATALOG)


def criar(nome: str, consulta: str, descricao: str, colunas: dict[str, str], chave: list[str]) -> None:
    counts[nome] = criar_tabela(spark, f"{GOLD}.{nome}", consulta, descricao, colunas, chave)
    log.tabela(nome, counts[nome])


# Participantes de partidas válidas, cada um duas vezes: no elo da partida e no grupo TODOS
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW base AS
SELECT p.* EXCEPT (elo, divisao, pontos_elo), m.patch, m.duracao_s, grupo.elo
FROM {SILVER}.participantes AS p
JOIN {SILVER}.partidas AS m USING (match_id)
LATERAL VIEW explode(array(m.elo, 'TODOS')) grupo AS elo
WHERE m.partida_valida AND p.rota IS NOT NULL AND m.elo IS NOT NULL
""")

GRUPO = {
    "patch": "Patch curto, como 16.23.",
    "elo": "Elo da partida (IRON a CHALLENGER) ou TODOS, que junta todos os elos.",
    "rota": "Rota: TOP, JUNGLE, MIDDLE, BOTTOM ou UTILITY (suporte).",
    "campeao_id": "Id do campeão. Liga com campeoes.",
}
CONTAGEM = {
    "partidas": "Partidas válidas no grupo.",
    "vitorias": "Vitórias entre essas partidas.",
    "taxa_vitoria": "vitorias / partidas (0 a 1).",
}


def top_options(
    table: str, comment: str, option_sql: str, option_columns: dict[str, str], source: str = "base"
) -> None:
    """As TOP opções mais usadas por patch, elo, rota e campeão, com partidas e taxa de vitória."""
    criar(
        table,
        f"""
        WITH opcoes AS (
          SELECT patch, elo, rota, campeao_id, {option_sql}, count(*) AS partidas, sum(int(vitoria)) AS vitorias
          FROM {source}
          GROUP BY ALL
        )
        SELECT * FROM (
          SELECT *,
            round(vitorias / partidas, 4) AS taxa_vitoria,
            round(partidas / sum(partidas) OVER (PARTITION BY patch, elo, rota, campeao_id), 4) AS taxa_uso,
            row_number() OVER (
              PARTITION BY patch, elo, rota, campeao_id ORDER BY partidas DESC, vitorias DESC, {option_sql_order(option_columns)}
            ) AS posicao
          FROM opcoes
        )
        WHERE posicao <= {TOP}
        """,
        comment,
        GRUPO
        | option_columns
        | CONTAGEM
        | {
            "taxa_uso": "Fração das partidas do campeão no grupo que usou esta opção (0 a 1).",
            "posicao": f"Posição da opção entre as mais usadas do campeão no grupo (1 a {TOP}).",
        },
        ["patch", "elo", "rota", "campeao_id", "posicao"],
    )


def option_sql_order(option_columns: dict[str, str]) -> str:
    """Desempate final pelas próprias colunas da opção: duas execuções sempre escolhem as mesmas opções."""
    return ", ".join(f"to_json(struct({column}))" for column in option_columns)


# COMMAND ----------

# MAGIC %md ## Tier list

# COMMAND ----------

log.secao("🏆", "Tier list")

criar(
    "tier_list",
    f"""
    WITH partidas_grupo AS (
      SELECT patch, elo, count(DISTINCT match_id) AS partidas_grupo FROM base GROUP BY ALL
    ),
    bans AS (
      SELECT m.patch, grupo.elo, b.campeao_id, count(DISTINCT b.match_id) AS banimentos
      FROM {SILVER}.banimentos AS b
      JOIN {SILVER}.partidas AS m USING (match_id)
      LATERAL VIEW explode(array(m.elo, 'TODOS')) grupo AS elo
      WHERE m.partida_valida AND m.elo IS NOT NULL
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
    LEFT JOIN {SILVER}.campeoes AS c USING (patch, campeao_id)
    """,
    "Desempenho de cada campeão por patch, elo e rota.",
    GRUPO
    | CONTAGEM
    | {
        "taxa_vitoria_ajustada": "Taxa de vitória puxada para 50% quando há poucas partidas: (vitórias + 10) / "
        "(partidas + 20). É a que decide o tier.",
        "taxa_escolha": "Fração das partidas do patch e elo em que o campeão foi escolhido nesta rota (0 a 1).",
        "taxa_banimento": "Fração das partidas do patch e elo em que o campeão foi banido (0 a 1, qualquer rota).",
        "tier": f"S, A, B, C ou D: posição entre os campeões da mesma rota pela taxa ajustada (S = 10% melhores). "
        f"Nulo com menos de {MIN_PARTIDAS_TIER} partidas.",
        "campeao": "Nome do campeão em PT-BR.",
        "imagem_url": "URL do ícone do campeão.",
    },
    ["patch", "elo", "rota", "campeao_id"],
)

# COMMAND ----------

# MAGIC %md ## Página do campeão

# COMMAND ----------

log.secao("🛡️", "Página do campeão")

# Build: os 3 primeiros itens completos (sem botas), na ordem da primeira compra. Só contam itens que ainda estavam no
# inventário no fim da partida, o que descarta compras desfeitas e itens vendidos.
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW nucleo_build AS
WITH compras AS (
  SELECT match_id, participante_id, item_id, min(momento_ms) AS primeira_compra
  FROM {SILVER}.eventos_itens
  WHERE tipo = 'ITEM_PURCHASED'
  GROUP BY ALL
)
SELECT b.patch, b.elo, b.rota, b.campeao_id, b.match_id, b.participante_id, b.vitoria,
  slice(transform(array_sort(collect_list(struct(c.primeira_compra, c.item_id))), x -> x.item_id), 1, 3) AS itens
FROM base AS b
JOIN compras AS c USING (match_id, participante_id)
JOIN {SILVER}.itens AS i ON i.patch = b.patch AND i.item_id = c.item_id
WHERE i.completo AND NOT i.botas AND array_contains(b.itens_finais, c.item_id)
GROUP BY ALL
HAVING count(*) >= 3
""")
top_options(
    "builds",
    "As builds mais usadas: os 3 primeiros itens completos (sem botas) na ordem de compra.",
    "itens",
    {"itens": "Os 3 primeiros itens completos, na ordem da primeira compra. Liga com itens."},
    source="nucleo_build",
)

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW botas_final AS
SELECT b.*, i.item_id AS botas
FROM base AS b
JOIN {SILVER}.itens AS i ON i.patch = b.patch AND array_contains(b.itens_finais, i.item_id)
WHERE i.botas AND i.item_id <> 1001
""")
top_options(
    "botas",
    "As botas mais usadas (no inventário no fim da partida, sem contar a Bota básica).",
    "botas",
    {"botas": "Id das botas. Liga com itens."},
    "botas_final",
)

top_options(
    "runas",
    "As combinações de runas mais usadas.",
    "arvore_primaria, runa_principal, arvore_secundaria, runas, fragmentos",
    {
        "arvore_primaria": "Árvore primária. Liga com dim_runas.",
        "runa_principal": "Runa principal. Liga com dim_runas.",
        "arvore_secundaria": "Árvore secundária. Liga com dim_runas.",
        "runas": "As 6 runas na ordem do jogo.",
        "fragmentos": "Os 3 fragmentos (ataque, flexível, defesa).",
    },
)

top_options(
    "feiticos",
    "As duplas de feitiços mais usadas (a ordem das teclas não importa).",
    "array_sort(array(feitico_1, feitico_2)) AS feiticos",
    {"feiticos": "Os 2 feitiços, em ordem de id. Liga com dim_feiticos."},
)

# Prioridade: quantos pontos Q, W e E têm nos 9 primeiros pontos distribuídos; empate vai para quem foi evoluída primeiro
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW prioridade_habilidades AS
WITH pontos AS (
  SELECT match_id, participante_id, habilidade,
    row_number() OVER (PARTITION BY match_id, participante_id ORDER BY momento_ms, minuto, ordem_evento) AS n
  FROM {SILVER}.habilidades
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
    {"prioridade": "Ordem de prioridade das habilidades, como Q > E > W."},
    "prioridade_habilidades",
)

criar(
    "matchups",
    """
    SELECT a.patch, a.elo, a.rota, a.campeao_id, o.campeao_id AS oponente_id,
      count(*) AS partidas, sum(int(a.vitoria)) AS vitorias, round(avg(int(a.vitoria)), 4) AS taxa_vitoria,
      round((sum(int(a.vitoria)) + 10) / (count(*) + 20), 4) AS taxa_vitoria_ajustada
    FROM base AS a
    JOIN base AS o ON o.match_id = a.match_id AND o.elo = a.elo AND o.rota = a.rota AND o.time_id <> a.time_id
    GROUP BY ALL
    """,
    "Taxa de vitória de cada campeão contra cada adversário da mesma rota, no time oposto.",
    GRUPO
    | {"oponente_id": "Campeão adversário na mesma rota. Liga com campeoes."}
    | CONTAGEM
    | {
        "taxa_vitoria_ajustada": "Taxa de vitória puxada para 50% quando há poucas partidas: (vitórias + 10) / "
        "(partidas + 20)."
    },
    ["patch", "elo", "rota", "campeao_id", "oponente_id"],
)

# COMMAND ----------

# MAGIC %md ## Coach

# COMMAND ----------

log.secao("🎓", "Coach")

# Sem patch: o padrão de farm, ouro e visão de um elo muda pouco de um patch para o outro
criar(
    "benchmark_elo",
    """
    WITH por_jogador AS (
      SELECT elo, rota,
        cs / (duracao_s / 60) AS cs_min,
        ouro / (duracao_s / 60) AS ouro_min,
        dano_campeoes / (duracao_s / 60) AS dano_min,
        placar_visao / (duracao_s / 60) AS visao_min,
        (abates + assistencias) / greatest(mortes, 1) AS kda
      FROM base
    ),
    longo AS (
      SELECT elo, rota, metrica, valor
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
    """,
    "Percentis 25, 50 e 75 de métricas por minuto em cada elo e rota, para o Coach comparar um jogador com o padrão "
    "do elo dele.",
    {
        "elo": GRUPO["elo"],
        "rota": GRUPO["rota"],
        "metrica": "cs_min, ouro_min, dano_min (dano a campeões), visao_min (placar de visão) ou kda ((abates + "
        "assistências) / mortes, com no mínimo 1 morte).",
        "amostras": "Quantos jogadores em partidas válidas entraram no cálculo.",
        "p25": "Percentil 25: 1 em cada 4 jogadores fica abaixo deste valor.",
        "p50": "Mediana.",
        "p75": "Percentil 75: 1 em cada 4 jogadores fica acima deste valor.",
    },
    ["elo", "rota", "metrica"],
)

# COMMAND ----------

# MAGIC %md ## ML: o começo da partida
# MAGIC
# MAGIC Uma linha por jogador em cada partida válida, com **só o que se sabe até os 15 minutos** e o resultado
# MAGIC (`vitoria`). Serve de ponto de partida para modelos que preveem o resultado pelo começo da partida, sem vazar
# MAGIC estatística do fim. Quem precisar de outros recortes tem a Silver inteira: `estado_por_minuto`, `abates`,
# MAGIC `objetivos` e `eventos_itens` têm o momento de cada coisa.
# MAGIC
# MAGIC Os valores de um minuto ficam nulos se a partida acabou antes dele.

# COMMAND ----------

log.secao("🤖", "ML: o começo da partida")

criar(
    "ml_jogador_partida",
    f"""
    WITH validas AS (
      SELECT p.match_id, p.participante_id, p.puuid, p.time_id, p.rota, p.campeao_id, p.vitoria, p.pontos_elo,
        m.data_partida, m.inicio, m.patch, m.duracao_s, m.elo, m.pontos_elo_medio
      FROM {SILVER}.participantes AS p
      JOIN {SILVER}.partidas AS m USING (match_id)
      WHERE m.partida_valida
    ),
    minuto AS (
      SELECT e.match_id, e.participante_id,
        max(CASE WHEN e.minuto = 10 THEN e.ouro_total END) AS ouro_10,
        max(CASE WHEN e.minuto = 10 THEN e.xp END) AS xp_10,
        max(CASE WHEN e.minuto = 10 THEN e.cs END) AS cs_10,
        max(CASE WHEN e.minuto = 10 THEN e.dano_campeoes END) AS dano_campeoes_10,
        max(CASE WHEN e.minuto = 15 THEN e.ouro_total END) AS ouro_15,
        max(CASE WHEN e.minuto = 15 THEN e.xp END) AS xp_15,
        max(CASE WHEN e.minuto = 15 THEN e.cs END) AS cs_15,
        max(CASE WHEN e.minuto = 15 THEN e.dano_campeoes END) AS dano_campeoes_15
      FROM {SILVER}.estado_por_minuto AS e
      JOIN validas AS v USING (match_id, participante_id)
      -- o último frame cai no fim da partida: só vale se a partida durou o minuto inteiro
      WHERE e.minuto IN (10, 15) AND v.duracao_s >= e.minuto * 60
      GROUP BY ALL
    ),
    papeis AS (
      SELECT match_id, momento_ms, assassino_id AS participante_id, 'abate' AS papel FROM {SILVER}.abates
      UNION ALL
      SELECT match_id, momento_ms, vitima_id, 'morte' FROM {SILVER}.abates
      UNION ALL
      SELECT match_id, momento_ms, assistente, 'assistencia'
      FROM {SILVER}.abates LATERAL VIEW explode(assistentes) a AS assistente
    ),
    combate AS (
      SELECT match_id, participante_id,
        count_if(papel = 'abate' AND momento_ms < 600000) AS abates_10,
        count_if(papel = 'morte' AND momento_ms < 600000) AS mortes_10,
        count_if(papel = 'assistencia' AND momento_ms < 600000) AS assistencias_10,
        count_if(papel = 'abate' AND momento_ms < 900000) AS abates_15,
        count_if(papel = 'morte' AND momento_ms < 900000) AS mortes_15,
        count_if(papel = 'assistencia' AND momento_ms < 900000) AS assistencias_15
      FROM papeis
      GROUP BY ALL
    ),
    objetivos_time AS (
      SELECT match_id, time_id,
        count_if(objetivo = 'DRAGON') AS dragoes_15,
        count_if(objetivo IN ('RIFTHERALD', 'HORDE')) AS arautos_larvas_15,
        count_if(objetivo = 'TOWER_BUILDING') AS torres_15,
        count_if(objetivo = 'TURRET_PLATE') AS placas_15
      FROM {SILVER}.objetivos
      WHERE momento_ms < 900000 AND time_id IS NOT NULL
      GROUP BY ALL
    ),
    jogador AS (
      SELECT v.*,
        mi.* EXCEPT (match_id, participante_id),
        -- quem não participou de nenhum abate até o minuto tem 0, não nulo (se a partida chegou ao minuto)
        CASE WHEN v.duracao_s >= 600 THEN coalesce(c.abates_10, 0) END AS abates_10,
        CASE WHEN v.duracao_s >= 600 THEN coalesce(c.mortes_10, 0) END AS mortes_10,
        CASE WHEN v.duracao_s >= 600 THEN coalesce(c.assistencias_10, 0) END AS assistencias_10,
        CASE WHEN v.duracao_s >= 900 THEN coalesce(c.abates_15, 0) END AS abates_15,
        CASE WHEN v.duracao_s >= 900 THEN coalesce(c.mortes_15, 0) END AS mortes_15,
        CASE WHEN v.duracao_s >= 900 THEN coalesce(c.assistencias_15, 0) END AS assistencias_15
      FROM validas AS v
      LEFT JOIN minuto AS mi USING (match_id, participante_id)
      LEFT JOIN combate AS c USING (match_id, participante_id)
    ),
    -- O time inimigo é sempre 300 - time_id (100 <-> 200).
    -- o oponente de rota só conta quando é único (rota repetida no time não tem oponente definido)
    oponente AS (
      SELECT match_id, time_id, rota,
        any_value(campeao_id) AS campeao_id, any_value(ouro_10) AS ouro_10, any_value(xp_10) AS xp_10,
        any_value(cs_10) AS cs_10, any_value(ouro_15) AS ouro_15, any_value(xp_15) AS xp_15,
        any_value(cs_15) AS cs_15
      FROM jogador
      WHERE rota IS NOT NULL
      GROUP BY ALL
      HAVING count(*) = 1
    ),
    ouro_times AS (
      SELECT match_id, time_id, sum(ouro_10) AS ouro_10, sum(ouro_15) AS ouro_15
      FROM jogador
      GROUP BY ALL
    )
    SELECT
      j.match_id, j.participante_id, j.puuid, j.data_partida, j.inicio, j.patch, j.elo, j.pontos_elo_medio,
      j.pontos_elo AS pontos_elo_jogador, j.time_id, j.rota, j.campeao_id, o.campeao_id AS oponente_id,
      j.ouro_10, j.xp_10, j.cs_10, j.dano_campeoes_10, j.abates_10, j.mortes_10, j.assistencias_10,
      j.ouro_10 - o.ouro_10 AS dif_ouro_10,
      j.xp_10 - o.xp_10 AS dif_xp_10,
      j.cs_10 - o.cs_10 AS dif_cs_10,
      j.ouro_15, j.xp_15, j.cs_15, j.dano_campeoes_15, j.abates_15, j.mortes_15, j.assistencias_15,
      j.ouro_15 - o.ouro_15 AS dif_ouro_15,
      j.xp_15 - o.xp_15 AS dif_xp_15,
      j.cs_15 - o.cs_15 AS dif_cs_15,
      t.ouro_10 - ti.ouro_10 AS dif_ouro_time_10,
      t.ouro_15 - ti.ouro_15 AS dif_ouro_time_15,
      CASE WHEN j.duracao_s >= 900 THEN coalesce(ot.dragoes_15, 0) - coalesce(oi.dragoes_15, 0) END
        AS dif_dragoes_time_15,
      CASE WHEN j.duracao_s >= 900 THEN coalesce(ot.arautos_larvas_15, 0) - coalesce(oi.arautos_larvas_15, 0) END
        AS dif_arautos_larvas_time_15,
      CASE WHEN j.duracao_s >= 900 THEN coalesce(ot.torres_15, 0) - coalesce(oi.torres_15, 0) END
        AS dif_torres_time_15,
      CASE WHEN j.duracao_s >= 900 THEN coalesce(ot.placas_15, 0) - coalesce(oi.placas_15, 0) END
        AS dif_placas_time_15,
      j.duracao_s,
      j.vitoria
    FROM jogador AS j
    LEFT JOIN oponente AS o ON o.match_id = j.match_id AND o.rota = j.rota AND o.time_id = 300 - j.time_id
    LEFT JOIN ouro_times AS t ON t.match_id = j.match_id AND t.time_id = j.time_id
    LEFT JOIN ouro_times AS ti ON ti.match_id = j.match_id AND ti.time_id = 300 - j.time_id
    LEFT JOIN objetivos_time AS ot ON ot.match_id = j.match_id AND ot.time_id = j.time_id
    LEFT JOIN objetivos_time AS oi ON oi.match_id = j.match_id AND oi.time_id = 300 - j.time_id
    """,
    "Um jogador em uma partida válida, com só o que se sabe até os 15 minutos e o resultado (vitoria). Os valores "
    "de 10 e 15 minutos são nulos se a partida acabou antes. dif_ compara com o oponente da mesma rota (ou com o "
    "time inimigo, nas colunas _time_). duracao_s e vitoria são do fim da partida: são rótulos, não features. Para "
    "treino e teste, separe por data_partida, e por match_id (os 10 jogadores de uma partida não são independentes).",
    {
        "match_id": "Id da partida. Os 10 jogadores de uma partida devem ficar do mesmo lado na divisão treino/teste.",
        "participante_id": "Posição do jogador na partida, de 1 a 10.",
        "puuid": "Id global do jogador.",
        "data_partida": "Dia da partida no horário de Brasília. Use para separar treino e teste no tempo.",
        "inicio": "Início da partida (UTC).",
        "patch": "Patch curto, como 16.23.",
        "elo": "Elo mediano da partida (veja silver.partidas). Nulo se nenhum jogador estava no ladder.",
        "pontos_elo_medio": "Média de pontos_elo dos jogadores com elo conhecido.",
        "pontos_elo_jogador": "pontos_elo do próprio jogador, se ele estava no ladder (foto do dia da coleta).",
        "time_id": "Time: 100 ou 200.",
        "rota": "Rota atribuída pela Riot.",
        "campeao_id": "Campeão do jogador.",
        "oponente_id": "Campeão do oponente na mesma rota. Nulo se a rota não tem oponente único.",
        "ouro_10": "Ouro ganho até os 10 minutos.",
        "xp_10": "Experiência até os 10 minutos.",
        "cs_10": "Tropas e monstros abatidos até os 10 minutos.",
        "dano_campeoes_10": "Dano a campeões até os 10 minutos.",
        "abates_10": "Abates até os 10 minutos.",
        "mortes_10": "Mortes até os 10 minutos.",
        "assistencias_10": "Assistências até os 10 minutos.",
        "dif_ouro_10": "ouro_10 menos o do oponente de rota.",
        "dif_xp_10": "xp_10 menos a do oponente de rota.",
        "dif_cs_10": "cs_10 menos o do oponente de rota.",
        "ouro_15": "Ouro ganho até os 15 minutos.",
        "xp_15": "Experiência até os 15 minutos.",
        "cs_15": "Tropas e monstros abatidos até os 15 minutos.",
        "dano_campeoes_15": "Dano a campeões até os 15 minutos.",
        "abates_15": "Abates até os 15 minutos.",
        "mortes_15": "Mortes até os 15 minutos.",
        "assistencias_15": "Assistências até os 15 minutos.",
        "dif_ouro_15": "ouro_15 menos o do oponente de rota.",
        "dif_xp_15": "xp_15 menos a do oponente de rota.",
        "dif_cs_15": "cs_15 menos o do oponente de rota.",
        "dif_ouro_time_10": "Ouro do time menos o do time inimigo aos 10 minutos.",
        "dif_ouro_time_15": "Ouro do time menos o do time inimigo aos 15 minutos.",
        "dif_dragoes_time_15": "Dragões do time menos os do inimigo até os 15 minutos.",
        "dif_arautos_larvas_time_15": "Arautos e vastilarvas do time menos os do inimigo até os 15 minutos.",
        "dif_torres_time_15": "Torres derrubadas pelo time menos as do inimigo até os 15 minutos.",
        "dif_placas_time_15": "Placas de torre do time menos as do inimigo até os 15 minutos.",
        "duracao_s": "Duração da partida em segundos. Só se sabe no fim: não use como feature.",
        "vitoria": "Rótulo: o time do jogador venceu.",
    },
    ["match_id", "participante_id"],
)

# COMMAND ----------

# MAGIC %md ## Dimensões (Data Dragon)

# COMMAND ----------

log.secao("🐉", "Dimensões (Data Dragon)")

# Cópias da Silver: só a Gold vai para o Postgres, e o site precisa dos nomes e das imagens.
# Os comentários das colunas vêm da própria Silver.
for silver, gold, chave in [
    ("campeoes", "campeoes", ["patch", "campeao_id"]),
    ("itens", "itens", ["patch", "item_id"]),
    ("runas", "dim_runas", ["patch", "runa_id"]),
    ("feiticos", "dim_feiticos", ["patch", "feitico_id"]),
]:
    colunas = {
        row.col_name: row.comment
        for row in spark.sql(f"DESCRIBE TABLE {SILVER}.{silver}").collect()
        if row.col_name and not row.col_name.startswith("#")
    }
    criar(gold, f"SELECT * FROM {SILVER}.{silver}", f"Cópia de silver.{silver} para o site.", colunas, chave)

# COMMAND ----------

# MAGIC %md ## Validação

# COMMAND ----------

found = [f"gold.{table} vazia" for table, count in counts.items() if count == 0]
found += problemas(
    spark,
    {
        "linhas da tier list sem nome de campeão (falta o Data Dragon do patch?)": f"""
            SELECT count(*) FROM {GOLD}.tier_list WHERE campeao IS NULL""",
        "taxas fora de 0 a 1 na tier list": f"""
            SELECT count(*) FROM {GOLD}.tier_list
            WHERE NOT (taxa_vitoria BETWEEN 0 AND 1 AND taxa_escolha BETWEEN 0 AND 1 AND taxa_banimento BETWEEN 0 AND 1)""",
        "jogadores do ML com diferença de ouro sem oponente": f"""
            SELECT count(*) FROM {GOLD}.ml_jogador_partida WHERE dif_ouro_10 IS NOT NULL AND oponente_id IS NULL""",
        "partidas do ML sem 10 jogadores": f"""
            SELECT count(*) FROM (
              SELECT match_id FROM {GOLD}.ml_jogador_partida GROUP BY match_id HAVING count(*) <> 10)""",
    },
)
# Em cada rota, um time ganha e o outro perde: a taxa de vitória do grupo TODOS tem que ficar perto de 50%
win_rate = spark.sql(f"SELECT sum(vitorias) / sum(partidas) FROM {GOLD}.tier_list WHERE elo = 'TODOS'").first()[0]
if not 0.45 <= win_rate <= 0.55:
    found.append(f"taxa de vitória geral de {win_rate:.3f}, longe de 50%")

log.secao("🔎", "Validação")
log.info(f"Taxa de vitória geral: {win_rate:.1%}".replace(".", ","))
log.validar(found)
log.fim(f"{len(counts)} tabelas, {numero(sum(counts.values()))} linhas")

# COMMAND ----------

# Célula só para a saída: o Databricks apaga os logs da célula que chama o exit
# O resumo fica visível no resultado da tarefa (databricks jobs get-run-output)
dbutils.notebook.exit(json.dumps(counts))
