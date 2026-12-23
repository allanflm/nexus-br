# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: JSON da Riot → tabelas
# MAGIC
# MAGIC Lê `nexus.bronze.*`, fica com a versão mais recente de cada arquivo e abre o JSON em tabelas com uma linha
# MAGIC por coisa. É a camada que o ML consome (por Delta Sharing), então:
# MAGIC
# MAGIC - **toda tabela e toda coluna têm comentário** no Unity Catalog (o job falha se faltar algum);
# MAGIC - **toda tabela tem chave primária declarada**, conferida antes (sem nulo e sem repetição);
# MAGIC - os nomes das colunas seguem um padrão: `_id` para identificadores, `_s` e `_ms` para tempo, `taxa_` e `pct_`
# MAGIC   para proporções de 0 a 1;
# MAGIC - nada é descartado sem marcação: remakes, partidas com AFK e partidas curtas continuam nas tabelas, com
# MAGIC   `partida_valida` dizendo se elas entram nas estatísticas.
# MAGIC
# MAGIC | Tabela | Uma linha por | Chave | Origem |
# MAGIC |---|---|---|---|
# MAGIC | `jogadores_elo` | jogador do ladder (o elo mais recente) | `puuid` | ladder |
# MAGIC | `participantes` | jogador em cada partida | `match_id, participante_id` | partida |
# MAGIC | `partidas` | partida | `match_id` | partida |
# MAGIC | `times` | time em cada partida: objetivos e resultado | `match_id, time_id` | partida |
# MAGIC | `banimentos` | campeão banido em uma partida | `match_id, ordem` | partida |
# MAGIC | `eventos_itens` | compra, venda, desfazer ou consumo de item | `match_id, minuto, ordem_evento` | timeline |
# MAGIC | `habilidades` | ponto de habilidade | `match_id, minuto, ordem_evento` | timeline |
# MAGIC | `abates` | abate de campeão | `match_id, minuto, ordem_evento` | timeline |
# MAGIC | `objetivos` | dragão, barão, arauto, larva, torre, inibidor ou placa | `match_id, minuto, ordem_evento` | timeline |
# MAGIC | `estado_por_minuto` | jogador em cada minuto da partida | `match_id, participante_id, minuto` | timeline |
# MAGIC | `campeoes`, `itens`, `runas`, `feiticos` | item do jogo em cada patch | `patch` + id | Data Dragon |
# MAGIC
# MAGIC Recria as tabelas a cada execução: rodar de novo dá sempre o mesmo resultado. A validação no final interrompe o
# MAGIC job se a Silver ficar inconsistente (partida sem 10 jogadores, sem timeline, com dois vencedores...).

# COMMAND ----------

import json

from logs import Log, numero
from tabelas import criar_tabela, problemas, sql_elo_da_ordem, sql_ordem_elo, sql_pontos_elo

dbutils.widgets.text("catalogo", "nexus")  # outro catálogo só para testar sem mexer em produção
CATALOG = dbutils.widgets.get("catalogo")
SILVER = f"{CATALOG}.silver"
MIN_DURACAO_S = 300  # partidas mais curtas são remakes ou rendições com AFK nos primeiros minutos
counts: dict[str, int] = {}
log = Log("🥈", "Silver: JSON da Riot → tabelas", CATALOG)


def criar(nome: str, consulta: str, descricao: str, colunas: dict[str, str], chave: list[str]) -> None:
    counts[nome] = criar_tabela(spark, f"{SILVER}.{nome}", consulta, descricao, colunas, chave)
    log.tabela(nome, counts[nome])


# A Bronze é append-only: se um arquivo chegou mais de uma vez, vale o mais recente. Arquivo inválido fica de fora.
# O ladder tem o mesmo nome todo dia (MASTER, GOLD_II...): a data da coleta vem primeiro, porque arquivos de dias
# diferentes que entram no mesmo lote da Bronze ficam com o mesmo _ingested_at.
for folder in ["league", "matches", "timelines"]:
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW ultimos_{folder} AS
        SELECT * FROM {CATALOG}.bronze.riot_{folder}
        WHERE payload IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY arquivo ORDER BY ingest_date DESC, _ingested_at DESC, _source_file DESC) = 1
    """)

# Data Dragon: arquivo = <versão>_<tipo>. Cada patch (16.23) fica com a versão mais recente dele (16.23.1)
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW ddragon AS
    SELECT
      split_part(arquivo, '_', 1) AS versao,
      substring_index(split_part(arquivo, '_', 1), '.', 2) AS patch,
      split_part(arquivo, '_', 2) AS tipo,
      payload
    FROM {CATALOG}.bronze.ddragon
    WHERE payload IS NOT NULL
    QUALIFY row_number() OVER (
      PARTITION BY substring_index(split_part(arquivo, '_', 1), '.', 2), split_part(arquivo, '_', 2)
      ORDER BY split_part(arquivo, '_', 1) DESC, _ingested_at DESC
    ) = 1
""")

# Textos que se repetem nos comentários
MATCH_ID = "Id da partida na Riot, como BR1_3311571967."
PARTICIPANTE_ID = "Posição do jogador na partida, de 1 a 10 (1 a 5 no time 100, 6 a 10 no time 200)."
TIME_ID = "Time: 100 (azul, lado de baixo) ou 200 (vermelho, lado de cima)."
MINUTO_EVENTO = "Índice do frame da timeline em que o evento está (um frame por minuto). O momento exato é momento_ms."
ORDEM_EVENTO = "Ordem do evento dentro do frame. Com match_id e minuto, identifica o evento."
MOMENTO_MS = "Momento do evento em milissegundos desde o início da partida."
PATCH = "Patch curto, como 16.23. Liga com o patch de partidas."
VERSAO = "Versão completa do Data Dragon de onde o dado veio, como 16.23.1."

# COMMAND ----------

# MAGIC %md ## Ladder

# COMMAND ----------

log.secao("🏆", "Ladder")

# Mestre, Grão-Mestre e Desafiante vêm como {"tier": ..., "entries": [...]}; os outros elos, como uma lista de entradas.
# Um jogador pode aparecer em dois arquivos do mesmo dia (subiu de divisão no meio da coleta): vale o elo mais alto.
criar(
    "jogadores_elo",
    f"""
    WITH entradas AS (
      SELECT
        e.value:puuid::string AS puuid,
        coalesce(e.value:tier::string, l.payload:tier::string) AS elo,
        e.value:rank::string AS divisao,
        e.value:leaguePoints::int AS pdl,
        e.value:wins::int AS vitorias,
        e.value:losses::int AS derrotas,
        coalesce(e.value:hotStreak::boolean, false) AS sequencia_vitorias,
        coalesce(e.value:veteran::boolean, false) AS veterano,
        coalesce(e.value:freshBlood::boolean, false) AS novato,
        coalesce(e.value:inactive::boolean, false) AS inativo,
        l.ingest_date AS data_ladder
      FROM ultimos_league AS l,
        LATERAL variant_explode(coalesce(l.payload:entries, l.payload)) AS e
    )
    SELECT *, {sql_pontos_elo("elo", "divisao", "pdl")} AS pontos_elo
    FROM entradas
    WHERE puuid IS NOT NULL
    QUALIFY row_number() OVER (
      PARTITION BY puuid ORDER BY data_ladder DESC, {sql_pontos_elo("elo", "divisao", "pdl")} DESC
    ) = 1
    """,
    "Elo mais recente de cada jogador que apareceu no ladder coletado (fila ranqueada solo/duo do BR1). É uma foto "
    "do dia da coleta, não do dia de cada partida: para o ML, o elo pode ser posterior à partida.",
    {
        "puuid": "Id global e permanente do jogador na Riot.",
        "elo": "Elo: IRON, BRONZE, SILVER, GOLD, PLATINUM, EMERALD, DIAMOND, MASTER, GRANDMASTER ou CHALLENGER.",
        "divisao": "Divisão dentro do elo: IV (mais baixa) a I. Do Mestre para cima, sempre I.",
        "pdl": "Pontos de Liga na divisão (de 0 a 100 até o Diamante; sem teto do Mestre para cima).",
        "vitorias": "Vitórias na temporada ranqueada.",
        "derrotas": "Derrotas na temporada ranqueada.",
        "sequencia_vitorias": "A Riot marca o jogador como em sequência de vitórias.",
        "veterano": "Jogador com muitas partidas no mesmo elo.",
        "novato": "Jogador que acabou de chegar ao elo.",
        "inativo": "Jogador marcado como inativo pela Riot.",
        "data_ladder": "Dia da coleta do ladder de onde veio o elo.",
        "pontos_elo": "Elo numa escala contínua: Ferro IV com 0 PDL = 0, cada divisão vale 100 e Mestre com 0 PDL "
        "= 2800 (do Mestre para cima, 2800 + PDL). Use para comparar ou tirar média de elos.",
    },
    ["puuid"],
)

# COMMAND ----------

# MAGIC %md ## Partidas, participantes, times e banimentos

# COMMAND ----------

log.secao("🎮", "Partidas, participantes, times e banimentos")

# Campos de challenges podem faltar em partidas antigas ou curtas: viram nulo, não zero
criar(
    "participantes",
    f"""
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
      nullif(nullif(p:individualPosition::string, ''), 'Invalid') AS rota_individual,
      p:champLevel::int AS nivel,
      p:champExperience::int AS xp,
      p:timePlayed::int AS tempo_jogado_s,
      coalesce(p:wasAfk::boolean, false) AS afk,
      p:summonerLevel::int AS nivel_conta,
      p:kills::int AS abates,
      p:deaths::int AS mortes,
      p:assists::int AS assistencias,
      p:largestMultiKill::int AS maior_multiabate,
      p:largestKillingSpree::int AS maior_sequencia_abates,
      p:pentaKills::int AS pentakills,
      coalesce(p:firstBloodKill::boolean, false) AS primeiro_abate,
      coalesce(p:firstTowerKill::boolean, false) OR coalesce(p:firstTowerAssist::boolean, false) AS primeira_torre,
      p:challenges.soloKills::int AS abates_solo,
      p:challenges.killParticipation::double AS taxa_participacao_abates,
      p:totalMinionsKilled::int + p:neutralMinionsKilled::int AS cs,
      p:totalMinionsKilled::int AS cs_tropas,
      p:neutralMinionsKilled::int AS cs_selva,
      p:challenges.laneMinionsFirst10Minutes::int AS cs_tropas_10min,
      p:challenges.jungleCsBefore10Minutes::double AS cs_selva_10min,
      p:goldEarned::int AS ouro,
      p:goldSpent::int AS ouro_gasto,
      p:totalDamageDealtToChampions::int AS dano_campeoes,
      p:physicalDamageDealtToChampions::int AS dano_fisico_campeoes,
      p:magicDamageDealtToChampions::int AS dano_magico_campeoes,
      p:trueDamageDealtToChampions::int AS dano_verdadeiro_campeoes,
      p:challenges.teamDamagePercentage::double AS pct_dano_time,
      p:totalDamageTaken::int AS dano_recebido,
      p:damageSelfMitigated::int AS dano_mitigado,
      p:challenges.damageTakenOnTeamPercentage::double AS pct_dano_recebido_time,
      p:damageDealtToObjectives::int AS dano_objetivos,
      p:damageDealtToBuildings::int AS dano_estruturas,
      p:totalHeal::int AS cura,
      p:totalHealsOnTeammates::int AS cura_aliados,
      p:totalDamageShieldedOnTeammates::int AS escudo_aliados,
      p:timeCCingOthers::int AS tempo_controle_s,
      p:totalTimeSpentDead::int AS tempo_morto_s,
      p:turretTakedowns::int AS torres,
      p:inhibitorTakedowns::int AS inibidores,
      p:dragonKills::int AS dragoes,
      p:baronKills::int AS baroes,
      p:objectivesStolen::int AS objetivos_roubados,
      p:visionScore::int AS placar_visao,
      p:wardsPlaced::int AS sentinelas_colocadas,
      p:wardsKilled::int AS sentinelas_destruidas,
      p:detectorWardsPlaced::int AS sentinelas_controle,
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
      j.divisao,
      j.pontos_elo
    FROM p
    LEFT JOIN {SILVER}.jogadores_elo AS j ON j.puuid = p:puuid::string
    """,
    "Um jogador em uma partida: campeão, rota, resultado, estatísticas finais, itens finais, runas e feitiços. "
    "Todas as estatísticas são do fim da partida (para prever o resultado, use estado_por_minuto). elo, divisao e "
    "pontos_elo só vêm para quem estava no ladder coletado, e são do dia da coleta do ladder.",
    {
        "match_id": MATCH_ID,
        "participante_id": PARTICIPANTE_ID,
        "puuid": "Id global e permanente do jogador na Riot. Liga com jogadores_elo.",
        "time_id": TIME_ID,
        "vitoria": "O time do jogador venceu. É o rótulo natural para modelos de resultado.",
        "campeao_id": "Id numérico do campeão. Liga com campeoes.",
        "campeao": "Nome interno do campeão em inglês (MissFortune). O nome em PT-BR está em campeoes.",
        "rota": "Rota que a Riot atribuiu ao jogador: TOP, JUNGLE, MIDDLE, BOTTOM ou UTILITY (suporte). Nula em "
        "remakes.",
        "rota_individual": "Rota que a Riot deduziu do comportamento do jogador na partida; pode divergir de rota.",
        "nivel": "Nível do campeão no fim da partida (1 a 18).",
        "xp": "Experiência total do campeão no fim da partida.",
        "tempo_jogado_s": "Segundos que o jogador ficou na partida.",
        "afk": "A Riot marcou o jogador como ausente (wasAfk). Na prática, quase sempre o jogador ficou a partida inteira: "
        "é um sinal de inatividade em algum momento, não de abandono.",
        "nivel_conta": "Nível da conta do jogador (não do campeão).",
        "abates": "Abates de campeões.",
        "mortes": "Mortes.",
        "assistencias": "Assistências em abates de campeões.",
        "maior_multiabate": "Maior multiabate: 1 a 5 (5 = pentakill).",
        "maior_sequencia_abates": "Maior sequência de abates sem morrer.",
        "pentakills": "Quantos pentakills o jogador fez.",
        "primeiro_abate": "O jogador fez o primeiro abate da partida.",
        "primeira_torre": "O jogador derrubou ou ajudou a derrubar a primeira torre da partida.",
        "abates_solo": "Abates sem ajuda de aliados. Nulo quando a Riot não manda o dado.",
        "taxa_participacao_abates": "Fração dos abates do time em que o jogador participou (0 a 1).",
        "cs": "Tropas e monstros abatidos (cs_tropas + cs_selva).",
        "cs_tropas": "Tropas abatidas.",
        "cs_selva": "Monstros da selva abatidos.",
        "cs_tropas_10min": "Tropas abatidas nos 10 primeiros minutos.",
        "cs_selva_10min": "Monstros da selva abatidos nos 10 primeiros minutos.",
        "ouro": "Ouro ganho na partida.",
        "ouro_gasto": "Ouro gasto na partida.",
        "dano_campeoes": "Dano total causado a campeões inimigos.",
        "dano_fisico_campeoes": "Dano físico causado a campeões inimigos.",
        "dano_magico_campeoes": "Dano mágico causado a campeões inimigos.",
        "dano_verdadeiro_campeoes": "Dano verdadeiro causado a campeões inimigos.",
        "pct_dano_time": "Fração do dano a campeões do time que veio do jogador (0 a 1).",
        "dano_recebido": "Dano total recebido.",
        "dano_mitigado": "Dano evitado por resistências, escudos próprios e efeitos de redução.",
        "pct_dano_recebido_time": "Fração do dano recebido pelo time que caiu no jogador (0 a 1).",
        "dano_objetivos": "Dano causado a objetivos (torres, dragões, barão...).",
        "dano_estruturas": "Dano causado a torres, inibidores e nexus.",
        "cura": "Cura total feita pelo jogador (inclui nele mesmo).",
        "cura_aliados": "Cura feita em aliados.",
        "escudo_aliados": "Escudo dado a aliados.",
        "tempo_controle_s": "Segundos de controle de grupo (atordoar, enraizar...) aplicados em inimigos.",
        "tempo_morto_s": "Segundos que o jogador passou morto.",
        "torres": "Torres que o jogador derrubou ou ajudou a derrubar.",
        "inibidores": "Inibidores que o jogador derrubou ou ajudou a derrubar.",
        "dragoes": "Dragões que o jogador abateu (último golpe).",
        "baroes": "Barões que o jogador abateu (último golpe).",
        "objetivos_roubados": "Objetivos roubados do time inimigo.",
        "placar_visao": "Placar de visão da Riot.",
        "sentinelas_colocadas": "Sentinelas colocadas.",
        "sentinelas_destruidas": "Sentinelas inimigas destruídas.",
        "sentinelas_controle": "Sentinelas de controle colocadas.",
        "feitico_1": "Feitiço de invocador da tecla D. Liga com feiticos.",
        "feitico_2": "Feitiço de invocador da tecla F. Liga com feiticos.",
        "itens_finais": "Itens no inventário no fim da partida (até 6, sem os espaços vazios). Liga com itens.",
        "amuleto": "Amuleto (sentinela, lente ou visão aprimorada) no fim da partida.",
        "arvore_primaria": "Árvore de runas primária. Liga com runas.",
        "runa_principal": "Runa principal (a primeira da árvore primária). Liga com runas.",
        "arvore_secundaria": "Árvore de runas secundária. Liga com runas.",
        "runas": "As 6 runas na ordem do jogo: 4 da árvore primária e 2 da secundária.",
        "fragmentos": "Os 3 fragmentos (ataque, flexível, defesa). Não estão no Data Dragon.",
        "elo": "Elo do jogador no ladder coletado. Nulo se ele não estava no ladder.",
        "divisao": "Divisão do jogador no ladder coletado. Nula se ele não estava no ladder.",
        "pontos_elo": "Elo do jogador na escala contínua de jogadores_elo. Nulo se ele não estava no ladder.",
    },
    ["match_id", "participante_id"],
)

# COMMAND ----------

# Remake: alguém votou para encerrar nos primeiros minutos. A flag é por jogador, então olha os 10, não só o primeiro.
# O elo da partida é o mediano entre os jogadores de elo conhecido: mais estável que a moda, que no empate escolhe
# qualquer um. Abaixo do Mestre, quase sempre só o jogador sorteado no ladder tem elo conhecido.
criar(
    "partidas",
    f"""
    WITH jogadores AS (
      SELECT match_id,
        bool_or(afk) AS tem_afk,
        count(elo) AS jogadores_com_elo,
        percentile_disc(0.5) WITHIN GROUP (ORDER BY {sql_ordem_elo("elo")}) AS ordem_elo,
        round(avg(pontos_elo)) AS pontos_elo_medio
      FROM {SILVER}.participantes
      GROUP BY match_id
    ),
    m AS (
      SELECT
        m.arquivo AS match_id,
        m.payload:info.gameId::bigint AS jogo_id,
        m.payload:info.platformId::string AS plataforma,
        m.payload:info.queueId::int AS fila,
        m.payload:info.mapId::int AS mapa,
        m.payload:info.gameMode::string AS modo,
        m.payload:info.gameVersion::string AS versao_jogo,
        substring_index(m.payload:info.gameVersion::string, '.', 2) AS patch,
        timestamp_millis(coalesce(m.payload:info.gameStartTimestamp, m.payload:info.gameCreation)::bigint) AS inicio,
        timestamp_millis(m.payload:info.gameEndTimestamp::bigint) AS fim,
        m.payload:info.gameDuration::int AS duracao_s,
        CASE WHEN m.payload:info.teams[0].win::boolean
          THEN m.payload:info.teams[0].teamId::int ELSE m.payload:info.teams[1].teamId::int END AS time_vencedor,
        exists(cast(m.payload:info.participants AS array<variant>),
          x -> coalesce(x:gameEndedInEarlySurrender::boolean, false)) AS remake,
        exists(cast(m.payload:info.participants AS array<variant>),
          x -> coalesce(x:gameEndedInSurrender::boolean, false)) AS rendicao,
        m.ingest_date AS data_coleta
      FROM ultimos_matches AS m
    )
    SELECT m.*,
      to_date(from_utc_timestamp(m.inicio, 'America/Sao_Paulo')) AS data_partida,
      j.tem_afk,
      m.fila = 420 AND m.mapa = 11 AND NOT m.remake AND m.duracao_s >= {MIN_DURACAO_S} AS partida_valida,
      {sql_elo_da_ordem("j.ordem_elo")} AS elo,
      j.pontos_elo_medio,
      j.jogadores_com_elo
    FROM m
    LEFT JOIN jogadores AS j USING (match_id)
    """,
    "Uma partida ranqueada solo/duo do BR1. partida_valida marca as que entram nas estatísticas (sem remake e com "
    f"pelo menos {MIN_DURACAO_S // 60} minutos). Para separar treino e teste sem vazar o futuro, use data_partida ou "
    "inicio.",
    {
        "match_id": MATCH_ID,
        "jogo_id": "Id numérico do jogo (o número de match_id sem o prefixo do servidor).",
        "plataforma": "Servidor da partida (BR1).",
        "fila": "Fila da partida: 420 é a ranqueada solo/duo.",
        "mapa": "Mapa: 11 é Summoner's Rift.",
        "modo": "Modo de jogo da Riot (CLASSIC).",
        "versao_jogo": "Versão completa do jogo, como 16.23.735.1234.",
        "patch": "Patch curto, como 16.23. Liga com as tabelas do Data Dragon.",
        "inicio": "Início da partida (UTC).",
        "fim": "Fim da partida (UTC).",
        "duracao_s": "Duração da partida em segundos.",
        "time_vencedor": "Time vencedor: 100 ou 200.",
        "remake": "A partida foi encerrada por votação de remake nos primeiros minutos.",
        "rendicao": "A partida terminou por rendição (de qualquer time), não pela destruição do nexus.",
        "data_coleta": "Dia em que a partida foi coletada.",
        "data_partida": "Dia da partida no horário de Brasília.",
        "tem_afk": "Algum jogador da partida foi marcado como ausente (veja participantes.afk). Não tira a partida das "
        "estatísticas.",
        "partida_valida": f"Ranqueada solo/duo em Summoner's Rift, sem remake e com pelo menos {MIN_DURACAO_S} "
        "segundos. A Gold só usa as válidas.",
        "elo": "Elo mediano entre os jogadores com elo conhecido. Abaixo do Mestre, quase sempre é o elo do único "
        "jogador conhecido (o sorteado no ladder).",
        "pontos_elo_medio": "Média de pontos_elo dos jogadores com elo conhecido.",
        "jogadores_com_elo": "Quantos dos 10 jogadores estavam no ladder coletado (de 0 a 10).",
    },
    ["match_id"],
)

# COMMAND ----------

criar(
    "times",
    """
    WITH t AS (
      SELECT m.arquivo AS match_id, t.value AS t, m.payload:info.participants AS jogadores
      FROM ultimos_matches AS m, LATERAL variant_explode(m.payload:info.teams) AS t
    )
    SELECT
      match_id,
      t:teamId::int AS time_id,
      t:win::boolean AS vitoria,
      exists(cast(jogadores AS array<variant>),
        x -> x:teamId::int = t:teamId::int AND coalesce(x:teamEarlySurrendered::boolean, false)) AS pediu_remake,
      t:objectives.champion.kills::int AS abates,
      t:objectives.tower.kills::int AS torres,
      t:objectives.inhibitor.kills::int AS inibidores,
      t:objectives.dragon.kills::int AS dragoes,
      t:objectives.baron.kills::int AS baroes,
      t:objectives.riftHerald.kills::int AS arautos,
      t:objectives.horde.kills::int AS larvas,
      coalesce(t:objectives.voidGator.kills::int, 0) AS atakhan,
      t:objectives.champion.first::boolean AS primeiro_abate,
      t:objectives.tower.first::boolean AS primeira_torre,
      t:objectives.inhibitor.first::boolean AS primeiro_inibidor,
      t:objectives.dragon.first::boolean AS primeiro_dragao,
      t:objectives.baron.first::boolean AS primeiro_barao,
      t:objectives.riftHerald.first::boolean AS primeiro_arauto,
      t:objectives.horde.first::boolean AS primeira_larva
    FROM t
    """,
    "Um time em uma partida: resultado e objetivos conquistados no total da partida. Os momentos de cada objetivo "
    "estão em objetivos.",
    {
        "match_id": MATCH_ID,
        "time_id": TIME_ID,
        "vitoria": "O time venceu.",
        "pediu_remake": "Foi o time que votou pelo remake (teamEarlySurrendered da Riot).",
        "abates": "Abates de campeões do time.",
        "torres": "Torres derrubadas pelo time.",
        "inibidores": "Inibidores derrubados pelo time.",
        "dragoes": "Dragões abatidos pelo time (inclui o Ancião).",
        "baroes": "Barões abatidos pelo time.",
        "arautos": "Arautos abatidos pelo time.",
        "larvas": "Vastilarvas abatidas pelo time.",
        "atakhan": "Atakhan abatido pelo time (voidGator na API da Riot). 0 nos patches em que ele não existe.",
        "primeiro_abate": "O time fez o primeiro abate da partida.",
        "primeira_torre": "O time derrubou a primeira torre da partida.",
        "primeiro_inibidor": "O time derrubou o primeiro inibidor da partida.",
        "primeiro_dragao": "O time abateu o primeiro dragão da partida.",
        "primeiro_barao": "O time abateu o primeiro barão da partida.",
        "primeiro_arauto": "O time abateu o primeiro arauto da partida.",
        "primeira_larva": "O time abateu a primeira vastilarva da partida.",
    },
    ["match_id", "time_id"],
)

criar(
    "banimentos",
    """
    SELECT
      m.arquivo AS match_id,
      b.value:pickTurn::int AS ordem,
      t.value:teamId::int AS time_id,
      b.value:championId::int AS campeao_id
    FROM ultimos_matches AS m,
      LATERAL variant_explode(m.payload:info.teams) AS t,
      LATERAL variant_explode(t.value:bans) AS b
    WHERE b.value:championId::int > 0
    """,
    "Campeões banidos em cada partida. Banimento em branco fica de fora, então uma partida pode ter menos de 10. "
    "Os dois times podem banir o mesmo campeão.",
    {
        "match_id": MATCH_ID,
        "ordem": "Vez do banimento na partida, de 1 a 10 (1 a 5 do time 100, 6 a 10 do time 200).",
        "time_id": TIME_ID,
        "campeao_id": "Campeão banido. Liga com campeoes.",
    },
    ["match_id", "ordem"],
)

# COMMAND ----------

# MAGIC %md ## Timeline

# COMMAND ----------

log.secao("⏳", "Timeline")

# minuto e ordem_evento vêm da posição do frame e do evento no JSON: juntos com match_id, identificam o evento
spark.sql("""
CREATE OR REPLACE TEMP VIEW eventos AS
SELECT t.arquivo AS match_id, f.pos AS minuto, e.pos AS ordem_evento, e.value AS ev,
  e.value:timestamp::bigint AS momento_ms, e.value:type::string AS tipo
FROM ultimos_timelines AS t,
  LATERAL variant_explode(t.payload:info.frames) AS f,
  LATERAL variant_explode(f.value:events) AS e
""")

EVENTO = {"match_id": MATCH_ID, "minuto": MINUTO_EVENTO, "ordem_evento": ORDEM_EVENTO, "momento_ms": MOMENTO_MS}
CHAVE_EVENTO = ["match_id", "minuto", "ordem_evento"]

criar(
    "eventos_itens",
    """
    SELECT match_id, minuto, ordem_evento, momento_ms,
      ev:participantId::int AS participante_id,
      tipo,
      coalesce(ev:itemId::int, ev:beforeId::int) AS item_id,
      nullif(ev:afterId::int, 0) AS item_depois,
      ev:goldGain::int AS ouro_devolvido
    FROM eventos
    WHERE tipo IN ('ITEM_PURCHASED', 'ITEM_SOLD', 'ITEM_UNDO', 'ITEM_DESTROYED')
      AND ev:participantId::int BETWEEN 1 AND 10
    """,
    "Eventos de item na ordem em que aconteceram. Para reconstruir o inventário, aplique na ordem de momento_ms: "
    "compra soma, venda e consumo tiram, e desfazer devolve item_id e põe de volta item_depois.",
    EVENTO
    | {
        "participante_id": PARTICIPANTE_ID,
        "tipo": "ITEM_PURCHASED (compra), ITEM_SOLD (venda), ITEM_UNDO (compra ou venda desfeita) ou ITEM_DESTROYED "
        "(consumido ou usado para montar outro item).",
        "item_id": "Item do evento. Em ITEM_UNDO, o item que saiu do inventário ao desfazer. Liga com itens.",
        "item_depois": "Só em ITEM_UNDO: o item que voltou ao inventário (nulo se nenhum).",
        "ouro_devolvido": "Só em ITEM_UNDO: ouro devolvido ao desfazer.",
    },
    CHAVE_EVENTO,
)

criar(
    "habilidades",
    """
    SELECT match_id, minuto, ordem_evento, momento_ms,
      ev:participantId::int AS participante_id,
      ev:skillSlot::int AS habilidade,
      ev:levelUpType::string AS tipo
    FROM eventos
    WHERE tipo = 'SKILL_LEVEL_UP'
    """,
    "Cada ponto de habilidade distribuído, na ordem em que aconteceu.",
    EVENTO
    | {
        "participante_id": PARTICIPANTE_ID,
        "habilidade": "Habilidade evoluída: 1 = Q, 2 = W, 3 = E, 4 = R.",
        "tipo": "NORMAL (ponto escolhido pelo jogador) ou EVOLVE (evolução, como as do Kha'Zix).",
    },
    CHAVE_EVENTO,
)

criar(
    "abates",
    """
    SELECT match_id, minuto, ordem_evento, momento_ms,
      ev:killerId::int AS assassino_id,
      ev:victimId::int AS vitima_id,
      coalesce(cast(ev:assistingParticipantIds AS array<int>), array()) AS assistentes,
      ev:bounty::int AS recompensa,
      ev:shutdownBounty::int AS recompensa_encerramento,
      ev:killStreakLength::int AS sequencia_assassino,
      ev:position.x::int AS pos_x,
      ev:position.y::int AS pos_y
    FROM eventos
    WHERE tipo = 'CHAMPION_KILL'
    """,
    "Cada abate de campeão, com quem matou, quem morreu, quem ajudou e onde foi. O time de cada participante está "
    "em participantes.",
    EVENTO
    | {
        "assassino_id": "participante_id de quem matou. 0 quando foi torre, tropa ou monstro.",
        "vitima_id": "participante_id de quem morreu.",
        "assistentes": "participante_id de quem ajudou no abate (vazio se ninguém).",
        "recompensa": "Ouro da recompensa pelo abate.",
        "recompensa_encerramento": "Ouro extra por encerrar a sequência de abates da vítima.",
        "sequencia_assassino": "Sequência de abates de quem matou no momento do abate.",
        "pos_x": "Posição x no mapa (0 a ~15000, da base azul para a vermelha).",
        "pos_y": "Posição y no mapa (0 a ~15000).",
    },
    CHAVE_EVENTO,
)

# Em torres e placas, a Riot manda o time DONO da estrutura; aqui time_id é sempre quem conquistou.
# Monstro que morre sem um time levar (o arauto que some aos 20 minutos) vem com time 300: vira nulo.
criar(
    "objetivos",
    """
    SELECT match_id, minuto, ordem_evento, momento_ms,
      tipo,
      CASE tipo WHEN 'ELITE_MONSTER_KILL' THEN ev:monsterType::string
        WHEN 'BUILDING_KILL' THEN ev:buildingType::string ELSE 'TURRET_PLATE' END AS objetivo,
      nullif(coalesce(ev:monsterSubType::string, ev:towerType::string), '') AS subtipo,
      ev:laneType::string AS rota,
      nullif(CASE WHEN tipo = 'ELITE_MONSTER_KILL' THEN ev:killerTeamId::int ELSE 300 - ev:teamId::int END, 300)
        AS time_id,
      nullif(ev:killerId::int, 0) AS assassino_id,
      coalesce(cast(ev:assistingParticipantIds AS array<int>), array()) AS assistentes
    FROM eventos
    WHERE tipo IN ('ELITE_MONSTER_KILL', 'BUILDING_KILL', 'TURRET_PLATE_DESTROYED')
    """,
    "Cada objetivo conquistado na ordem em que aconteceu: monstros épicos, torres, inibidores e placas de torre.",
    EVENTO
    | {
        "tipo": "ELITE_MONSTER_KILL (monstro épico), BUILDING_KILL (torre ou inibidor) ou TURRET_PLATE_DESTROYED "
        "(placa de torre).",
        "objetivo": "Monstro (DRAGON, BARON_NASHOR, RIFTHERALD, HORDE = vastilarva e os que a Riot criar), estrutura "
        "(TOWER_BUILDING, INHIBITOR_BUILDING) ou TURRET_PLATE.",
        "subtipo": "Tipo do dragão (FIRE_DRAGON, ELDER_DRAGON...) ou da torre (OUTER_TURRET, NEXUS_TURRET...).",
        "rota": "Rota da estrutura: TOP_LANE, MID_LANE ou BOT_LANE. Nula nos monstros.",
        "time_id": "Time que conquistou o objetivo (100 ou 200). Nulo quando nenhum time levou, como o arauto que "
        "desaparece sozinho.",
        "assassino_id": "participante_id de quem deu o último golpe. Nulo quando foi uma tropa.",
        "assistentes": "participante_id de quem ajudou (vazio se ninguém).",
    },
    CHAVE_EVENTO,
)

criar(
    "estado_por_minuto",
    """
    SELECT
      t.arquivo AS match_id,
      cast(pf.key AS int) AS participante_id,
      f.pos AS minuto,
      f.value:timestamp::bigint AS momento_ms,
      pf.value:totalGold::int AS ouro_total,
      pf.value:currentGold::int AS ouro_atual,
      pf.value:xp::int AS xp,
      pf.value:level::int AS nivel,
      pf.value:minionsKilled::int + pf.value:jungleMinionsKilled::int AS cs,
      pf.value:minionsKilled::int AS cs_tropas,
      pf.value:jungleMinionsKilled::int AS cs_selva,
      pf.value:damageStats.totalDamageDoneToChampions::int AS dano_campeoes,
      pf.value:damageStats.totalDamageTaken::int AS dano_recebido,
      pf.value:timeEnemySpentControlled::int AS controle_aplicado_ms,
      pf.value:championStats.health::int AS vida,
      pf.value:championStats.healthMax::int AS vida_max,
      pf.value:position.x::int AS pos_x,
      pf.value:position.y::int AS pos_y
    FROM ultimos_timelines AS t,
      LATERAL variant_explode(t.payload:info.frames) AS f,
      LATERAL variant_explode(f.value:participantFrames) AS pf
    """,
    "Foto de cada jogador a cada minuto: ouro, experiência, nível, farm, dano e posição. Os valores são acumulados "
    "desde o início da partida. É a base para prever o resultado com o que se sabe até um minuto (sem vazar o fim).",
    {
        "match_id": MATCH_ID,
        "participante_id": PARTICIPANTE_ID,
        "minuto": "Minuto da foto (0 = início). O último frame é o fim da partida e pode cair antes do minuto cheio.",
        "momento_ms": "Momento exato da foto em milissegundos desde o início da partida.",
        "ouro_total": "Ouro ganho até o momento.",
        "ouro_atual": "Ouro não gasto no momento.",
        "xp": "Experiência acumulada.",
        "nivel": "Nível do campeão.",
        "cs": "Tropas e monstros abatidos até o momento.",
        "cs_tropas": "Tropas abatidas até o momento.",
        "cs_selva": "Monstros da selva abatidos até o momento.",
        "dano_campeoes": "Dano causado a campeões até o momento.",
        "dano_recebido": "Dano recebido até o momento.",
        "controle_aplicado_ms": "Milissegundos de controle de grupo aplicados em inimigos até o momento.",
        "vida": "Vida atual no momento da foto.",
        "vida_max": "Vida máxima no momento da foto.",
        "pos_x": "Posição x no mapa no momento da foto.",
        "pos_y": "Posição y no mapa no momento da foto.",
    },
    ["match_id", "participante_id", "minuto"],
)

# COMMAND ----------

# MAGIC %md ## Data Dragon

# COMMAND ----------

log.secao("🐉", "Data Dragon")

CDN = "https://ddragon.leagueoflegends.com/cdn"
DDRAGON = {"patch": PATCH, "versao": VERSAO}

criar(
    "campeoes",
    f"""
    SELECT
      d.patch,
      d.versao,
      c.value:key::int AS campeao_id,
      c.key AS chave,
      c.value:name::string AS nome,
      c.value:title::string AS titulo,
      cast(c.value:tags AS array<string>) AS classes,
      concat('{CDN}/', d.versao, '/img/champion/', c.value:image.full::string) AS imagem_url,
      concat('{CDN}/img/champion/splash/', c.key, '_0.jpg') AS splash_url
    FROM ddragon AS d, LATERAL variant_explode(d.payload:data) AS c
    WHERE d.tipo = 'champion'
    """,
    "Campeões de cada patch, do Data Dragon em PT-BR.",
    DDRAGON
    | {
        "campeao_id": "Id numérico do campeão. Liga com participantes e banimentos.",
        "chave": "Nome interno do campeão (MissFortune), igual a participantes.campeao.",
        "nome": "Nome em PT-BR.",
        "titulo": "Título do campeão em PT-BR (a Caçadora de Recompensas).",
        "classes": "Classes do campeão: Fighter, Tank, Mage, Assassin, Marksman e Support.",
        "imagem_url": "URL do ícone quadrado no CDN do Data Dragon.",
        "splash_url": "URL da arte principal (splash) no CDN do Data Dragon.",
    },
    ["patch", "campeao_id"],
)

# completo: item final de Summoner's Rift (mapa 11) que custa a partir de 2.000 de ouro, sem ser consumível
criar(
    "itens",
    f"""
    SELECT
      d.patch,
      d.versao,
      cast(i.key AS int) AS item_id,
      i.value:name::string AS nome,
      i.value:gold.total::int AS preco,
      cast(i.value:tags AS array<string>) AS tags,
      i.value:into IS NULL
        AND i.value:gold.total::int >= 2000
        AND coalesce(i.value:gold.purchasable::boolean, false)
        AND coalesce(i.value:maps['11']::boolean, false)
        AND NOT array_contains(coalesce(cast(i.value:tags AS array<string>), array()), 'Consumable') AS completo,
      array_contains(coalesce(cast(i.value:tags AS array<string>), array()), 'Boots') AS botas,
      concat('{CDN}/', d.versao, '/img/item/', i.value:image.full::string) AS imagem_url
    FROM ddragon AS d, LATERAL variant_explode(d.payload:data) AS i
    WHERE d.tipo = 'item'
    """,
    "Itens de cada patch, do Data Dragon em PT-BR.",
    DDRAGON
    | {
        "item_id": "Id do item. Liga com eventos_itens e participantes.itens_finais.",
        "nome": "Nome em PT-BR.",
        "preco": "Preço total em ouro (com os componentes).",
        "tags": "Tags da Riot: Boots, Damage, Consumable...",
        "completo": "Item final de Summoner's Rift: não evolui para outro, custa a partir de 2.000 de ouro e não é "
        "consumível.",
        "botas": "O item é uma bota.",
        "imagem_url": "URL do ícone no CDN do Data Dragon.",
    },
    ["patch", "item_id"],
)

# As árvores também entram, com linha nula; os fragmentos (5001, 5005...) não estão no Data Dragon
criar(
    "runas",
    f"""
    SELECT d.patch, d.versao, r.value:id::int AS runa_id, r.value:name::string AS nome,
      t.value:id::int AS arvore_id, t.value:name::string AS arvore, s.pos AS linha,
      concat('{CDN}/img/', r.value:icon::string) AS imagem_url
    FROM ddragon AS d,
      LATERAL variant_explode(d.payload) AS t,
      LATERAL variant_explode(t.value:slots) AS s,
      LATERAL variant_explode(s.value:runes) AS r
    WHERE d.tipo = 'runesReforged'
    UNION ALL
    SELECT d.patch, d.versao, t.value:id::int, t.value:name::string, t.value:id::int, t.value:name::string, NULL,
      concat('{CDN}/img/', t.value:icon::string)
    FROM ddragon AS d, LATERAL variant_explode(d.payload) AS t
    WHERE d.tipo = 'runesReforged'
    """,
    "Runas e árvores de runas de cada patch, do Data Dragon em PT-BR. Os fragmentos não estão no Data Dragon.",
    DDRAGON
    | {
        "runa_id": "Id da runa ou da árvore. Liga com runa_principal, runas, arvore_primaria e arvore_secundaria.",
        "nome": "Nome em PT-BR.",
        "arvore_id": "Árvore da runa (Precisão, Dominação...). Na linha da própria árvore, igual a runa_id.",
        "arvore": "Nome da árvore em PT-BR.",
        "linha": "Linha da runa na árvore: 0 é a runa principal. Nula na linha da própria árvore.",
        "imagem_url": "URL do ícone no CDN do Data Dragon.",
    },
    ["patch", "runa_id"],
)

criar(
    "feiticos",
    f"""
    SELECT d.patch, d.versao, f.value:key::int AS feitico_id, f.value:name::string AS nome,
      concat('{CDN}/', d.versao, '/img/spell/', f.value:image.full::string) AS imagem_url
    FROM ddragon AS d, LATERAL variant_explode(d.payload:data) AS f
    WHERE d.tipo = 'summoner'
    """,
    "Feitiços de invocador de cada patch, do Data Dragon em PT-BR.",
    DDRAGON
    | {
        "feitico_id": "Id do feitiço. Liga com feitico_1 e feitico_2 de participantes.",
        "nome": "Nome em PT-BR.",
        "imagem_url": "URL do ícone no CDN do Data Dragon.",
    },
    ["patch", "feitico_id"],
)

# COMMAND ----------

# MAGIC %md ## Validação
# MAGIC
# MAGIC As chaves já foram conferidas na criação de cada tabela. Aqui entram as regras entre tabelas.

# COMMAND ----------

found = problemas(
    spark,
    {
        "partidas sem 10 participantes": f"""
            SELECT count(*) FROM (
              SELECT match_id FROM {SILVER}.participantes GROUP BY match_id HAVING count(*) <> 10)""",
        "times sem 5 jogadores": f"""
            SELECT count(*) FROM (
              SELECT match_id FROM {SILVER}.participantes GROUP BY match_id, time_id HAVING count(*) <> 5)""",
        "partidas sem exatamente um time vencedor": f"""
            SELECT count(*) FROM (
              SELECT match_id FROM {SILVER}.times GROUP BY match_id HAVING count_if(vitoria) <> 1)""",
        "jogadores com vitória diferente do resultado do time": f"""
            SELECT count(*) FROM {SILVER}.participantes AS p
            JOIN {SILVER}.times AS t USING (match_id, time_id)
            WHERE p.vitoria <> t.vitoria""",
        "partidas sem timeline": f"""
            SELECT count(*) FROM {SILVER}.partidas
            LEFT ANTI JOIN (SELECT DISTINCT match_id FROM {SILVER}.estado_por_minuto) USING (match_id)""",
        "jogadores com puuid diferente entre partida e timeline": f"""
            SELECT count(*) FROM {SILVER}.participantes AS p
            JOIN (
              SELECT t.arquivo AS match_id, x.value:participantId::int AS participante_id,
                x.value:puuid::string AS puuid
              FROM ultimos_timelines AS t, LATERAL variant_explode(t.payload:info.participants) AS x
            ) AS tl USING (match_id, participante_id)
            WHERE p.puuid <> tl.puuid""",
        "partidas sem patch, início ou duração": f"""
            SELECT count(*) FROM {SILVER}.partidas WHERE patch IS NULL OR inicio IS NULL OR NOT duracao_s > 0""",
        "participantes sem puuid ou campeão": f"""
            SELECT count(*) FROM {SILVER}.participantes WHERE puuid IS NULL OR campeao_id IS NULL""",
        "participantes com estatística negativa": f"""
            SELECT count(*) FROM {SILVER}.participantes
            WHERE least(abates, mortes, assistencias, cs, ouro, dano_campeoes, placar_visao) < 0""",
        "partidas sem os dados do Data Dragon do patch": f"""
            SELECT count(*) FROM {SILVER}.partidas
            LEFT ANTI JOIN (SELECT DISTINCT patch FROM {SILVER}.campeoes) USING (patch)""",
        "partidas fora da fila solo/duo": f"SELECT count(*) FROM {SILVER}.partidas WHERE fila <> 420",
        "objetivos com time diferente de 100 e 200": f"""
            SELECT count(*) FROM {SILVER}.objetivos WHERE time_id NOT IN (100, 200)""",
    },
)

# Não param o job, mas mostram quanto da amostra fica de fora das estatísticas
avisos = spark.sql(f"""
    SELECT count_if(NOT partida_valida) AS invalidas, count_if(remake) AS remakes, count_if(tem_afk) AS com_afk,
      count_if(elo IS NULL) AS sem_elo
    FROM {SILVER}.partidas
""").first()
if counts["partidas"] == 0:
    found.append("nenhuma partida")

log.secao("🔎", "Validação")
log.info(f"{avisos.invalidas} partidas fora das estatísticas ({avisos.remakes} remakes)")
log.info(f"{avisos.com_afk} partidas com AFK, {avisos.sem_elo} sem elo conhecido")
log.validar(found)
log.fim(f"{len(counts)} tabelas, {numero(sum(counts.values()))} linhas")

# COMMAND ----------

# Célula só para a saída: o Databricks apaga os logs da célula que chama o exit
# O resumo fica visível no resultado da tarefa (databricks jobs get-run-output)
dbutils.notebook.exit(json.dumps(counts | {"avisos": avisos.asDict()}))
