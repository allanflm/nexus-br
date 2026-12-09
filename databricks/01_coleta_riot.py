# Databricks notebook source
# MAGIC %md
# MAGIC # Coleta: Riot API → landing
# MAGIC
# MAGIC Grava em `/Volumes/nexus/landing/raw/riot/` o JSON como a Riot devolve, compactado e sem transformar nada:
# MAGIC
# MAGIC | Pasta | O que é | Para que serve |
# MAGIC |---|---|---|
# MAGIC | `league/` | Uma página do ladder de cada elo, mais Mestre, Grão-Mestre e Desafiante inteiros | Saber o elo de cada jogador |
# MAGIC | `matches/` | Uma partida ranqueada solo/duo por arquivo | Campeões, itens finais, runas, resultado |
# MAGIC | `timelines/` | A linha do tempo da mesma partida | Ordem de compra dos itens e das habilidades (o ML precisa dela) |
# MAGIC
# MAGIC Tudo fica em pastas `ingest_date=AAAA-MM-DD`, o dia da coleta.
# MAGIC
# MAGIC **Amostragem:** em cada elo, sorteia jogadores do ladder e pega as partidas mais recentes deles que ainda não
# MAGIC foram coletadas, até chegar em `partidas_por_elo`. Muitos jogadores passam dias sem jogar ranqueada, então o
# MAGIC sorteio continua até bater a meta (ou desistir depois de tentar 3 jogadores por partida da meta).
# MAGIC Toda chamada passa pelo `riot_client`, que respeita o limite da chave.

# COMMAND ----------

import glob
import gzip
import json
import os
import random
import time
from datetime import UTC, datetime, timedelta

from riot_client import RiotClient

dbutils.widgets.text("partidas_por_elo", "10")
dbutils.widgets.text("partidas_por_jogador", "2")
dbutils.widgets.text("dias", "3")
dbutils.widgets.text("max_minutos", "20")

MATCHES_PER_TIER = int(dbutils.widgets.get("partidas_por_elo"))
MATCHES_PER_PLAYER = int(dbutils.widgets.get("partidas_por_jogador"))
LOOKBACK_DAYS = int(dbutils.widgets.get("dias"))
MAX_MINUTES = float(dbutils.widgets.get("max_minutos"))

# COMMAND ----------

ROOT = "/Volumes/nexus/landing/raw/riot"
TODAY = datetime.now(UTC).date().isoformat()
APEX_TIERS = ["MASTER", "GRANDMASTER", "CHALLENGER"]
TIERS = ["IRON", "BRONZE", "SILVER", "GOLD", "PLATINUM", "EMERALD", "DIAMOND"]
DIVISIONS = ["I", "II", "III", "IV"]

client = RiotClient(dbutils.secrets.get("nexus", "riot_api_key"))
started = time.monotonic()


def save(folder: str, name: str, payload) -> None:
    """Grava o JSON compactado de uma vez só (o volume não aceita escrita aos pedaços)."""
    directory = f"{ROOT}/{folder}/ingest_date={TODAY}"
    os.makedirs(directory, exist_ok=True)
    with open(f"{directory}/{name}.json.gz", "wb") as file:
        file.write(gzip.compress(json.dumps(payload).encode("utf-8")))


# COMMAND ----------

# MAGIC %md ## Ladder

# COMMAND ----------

players_by_tier: dict[str, list[str]] = {}

for tier in APEX_TIERS:
    league = client.apex_league(tier)
    save("league", tier, league)
    players_by_tier[tier] = [entry["puuid"] for entry in league["entries"]]

for tier in TIERS:
    players_by_tier[tier] = []
    for division in DIVISIONS:
        entries = client.league_entries(tier, division)
        save("league", f"{tier}_{division}", entries)
        players_by_tier[tier] += [entry["puuid"] for entry in entries]

for tier, players in players_by_tier.items():
    print(f"{tier:12} {len(players):5} jogadores no ladder")

# COMMAND ----------

# MAGIC %md ## Partidas e timelines

# COMMAND ----------

already_collected = {
    os.path.basename(path).removesuffix(".json.gz") for path in glob.glob(f"{ROOT}/matches/*/*.json.gz")
}
start_time = int((datetime.now(UTC) - timedelta(days=LOOKBACK_DAYS)).timestamp())
collected_by_tier = dict.fromkeys(players_by_tier, 0)
out_of_time = False

for tier, players in players_by_tier.items():
    for puuid in random.sample(players, min(3 * MATCHES_PER_TIER, len(players))):
        if collected_by_tier[tier] >= MATCHES_PER_TIER:
            break
        if time.monotonic() - started > MAX_MINUTES * 60:
            out_of_time = True
            break
        new_ids = [i for i in client.match_ids(puuid, start_time) if i not in already_collected]
        remaining = MATCHES_PER_TIER - collected_by_tier[tier]
        for match_id in new_ids[: min(MATCHES_PER_PLAYER, remaining)]:
            match = client.match(match_id)
            timeline = client.timeline(match_id)
            if match is None or timeline is None:
                continue
            # A timeline vai primeiro: se o job cair no meio, a partida sem timeline é coletada de novo amanhã
            save("timelines", match_id, timeline)
            save("matches", match_id, match)
            already_collected.add(match_id)
            collected_by_tier[tier] += 1
    if out_of_time:
        break

# COMMAND ----------

minutes = (time.monotonic() - started) / 60
total = sum(collected_by_tier.values())
for tier, count in collected_by_tier.items():
    print(f"{tier:12} {count:4} partidas novas")
print(
    f"\n{total} partidas novas em {minutes:.1f} min, {client.requests_made} chamadas à Riot, {client.throttled} respostas 429"
)
if out_of_time:
    print(f"Parou no limite de {MAX_MINUTES:.0f} minutos; o resto fica para a próxima execução.")

# Nenhuma partida nova em 10 elos quer dizer que algo deu errado (chave, filtro ou datas)
assert total > 0, "Nenhuma partida nova foi coletada"

# O resumo fica visível no resultado da tarefa (databricks jobs get-run-output)
summary = {
    "partidas": collected_by_tier,
    "minutos": round(minutes, 1),
    "chamadas": client.requests_made,
    "respostas_429": client.throttled,
}
dbutils.notebook.exit(json.dumps(summary))
