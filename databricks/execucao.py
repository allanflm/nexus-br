"""Lógica do orquestrador: roda as etapas em ordem, decide o que fazer com as falhas e monta o painel do resultado.

Fica fora do notebook para poder ser testada sem Databricks.
"""

import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from html import escape

from logs import Log, duracao, numero

SIMBOLO = {"ok": "✅", "aviso": "⚠️", "falhou": "❌", "pulada": "⏭️"}
SITUACAO = {"ok": "Concluída", "aviso": "Falhou, mas seguiu", "falhou": "Falhou", "pulada": "Não rodou"}
COR = {"ok": "#1a7f4b", "aviso": "#9a6700", "falhou": "#c0362c", "pulada": "#5b6470"}


@dataclass(frozen=True)
class Etapa:
    emoji: str
    nome: str
    notebook: str
    resumir: Callable[[dict], str]  # transforma o JSON que o notebook devolve numa frase
    essencial: bool = True  # se falhar, as próximas não rodam
    timeout_s: int = 1800


@dataclass(frozen=True)
class Resultado:
    etapa: Etapa
    situacao: str  # ok, aviso, falhou ou pulada
    detalhe: str
    segundos: float = 0.0


def resumir_coleta(saida: dict) -> str:
    return f"{numero(sum(saida['partidas'].values()))} partidas novas, {numero(saida['chamadas'])} chamadas à Riot"


def resumir_ddragon(saida: dict) -> str:
    if saida["baixadas"]:
        return f"Versões baixadas: {', '.join(saida['baixadas'])}"
    return f"Nada novo: a versão {saida['versoes'][0]} já estava na landing"


def resumir_bronze(saida: dict) -> str:
    novas = sum(tabela["novas"] for tabela in saida.values())
    invalidos = sum(tabela["invalidos"] for tabela in saida.values())
    return f"{numero(novas)} arquivos novos, {numero(invalidos)} inválidos no total"


def resumir_tabelas(saida: dict) -> str:
    contagens = [valor for valor in saida.values() if isinstance(valor, int)]
    return f"{len(contagens)} tabelas, {numero(sum(contagens))} linhas"


def _detalhe(etapa: Etapa, saida: str | None) -> str:
    """O resumo é só informativo: uma saída inesperada não pode derrubar uma etapa que deu certo."""
    try:
        return etapa.resumir(json.loads(saida or ""))
    except (AttributeError, IndexError, KeyError, TypeError, ValueError):
        return "Concluída, sem resumo"


def rodar(
    etapas: list[Etapa],
    executar: Callable[[Etapa], str | None],
    pular: dict[str, str],
    log: Log,
    relogio: Callable[[], float] = time.monotonic,
) -> list[Resultado]:
    """Roda as etapas em ordem. `pular` leva o nome do notebook ao motivo de ele não rodar.

    Falha em etapa essencial impede as próximas; nas outras vira aviso, e o pipeline segue com o que já tem.
    """
    resultados: list[Resultado] = []
    bloqueio = ""
    for posicao, etapa in enumerate(etapas, start=1):
        log.secao(etapa.emoji, f"[{posicao}/{len(etapas)}] {etapa.nome}")
        if motivo := bloqueio or pular.get(etapa.notebook, ""):
            print(f"   ⏭️ Não rodou: {motivo}")
            resultados.append(Resultado(etapa, "pulada", motivo))
            continue

        inicio = relogio()
        try:
            saida = executar(etapa)
        except Exception as erro:
            segundos = relogio() - inicio
            linhas = str(erro).strip().splitlines()
            detalhe = (linhas[0] if linhas else type(erro).__name__)[:300]
            if etapa.essencial:
                log.erro(f"{detalhe}   ⏱️ {duracao(segundos)}")
                bloqueio = f"{etapa.nome} falhou"
            else:
                log.aviso(f"{detalhe}   ⏱️ {duracao(segundos)}")
                log.info("Etapa não essencial: segue com o que já está na landing")
            resultados.append(Resultado(etapa, "falhou" if etapa.essencial else "aviso", detalhe, segundos))
            continue

        segundos = relogio() - inicio
        detalhe = _detalhe(etapa, saida)
        log.ok(f"{detalhe}   ⏱️ {duracao(segundos)}")
        resultados.append(Resultado(etapa, "ok", detalhe, segundos))
    return resultados


def conclusao(resultados: list[Resultado]) -> tuple[str, str]:
    """(situação geral, frase que resume a execução)."""
    if falhas := [r.etapa.nome for r in resultados if r.situacao == "falhou"]:
        return "falhou", f"Pipeline parou em: {', '.join(falhas)}"
    if parciais := [r.etapa.nome for r in resultados if r.situacao != "ok"]:
        return "aviso", f"Pipeline concluído, sem: {', '.join(parciais)}"
    return "ok", "Pipeline concluído"


def painel_html(resultados: list[Resultado], catalogo: str) -> str:
    """Quadro com o resultado de cada etapa. As cores são fixas para ler igual no tema claro e no escuro."""
    geral, frase = conclusao(resultados)
    celula = "padding:10px 14px;border-top:1px solid #dfe3e8;text-align:left;vertical-align:top"
    linhas = "".join(
        f"<tr><td style='{celula};white-space:nowrap'>{r.etapa.emoji} {escape(r.etapa.nome)}</td>"
        f"<td style='{celula};white-space:nowrap;color:{COR[r.situacao]};font-weight:600'>"
        f"{SIMBOLO[r.situacao]} {SITUACAO[r.situacao]}</td>"
        f"<td style='{celula}'>{escape(r.detalhe)}</td>"
        f"<td style='{celula};white-space:nowrap;text-align:right'>"
        f"{duracao(r.segundos) if r.situacao != 'pulada' else '–'}</td></tr>"
        for r in resultados
    )
    titulos = "".join(
        f"<th style='padding:8px 14px;text-align:{lado};font-weight:600;color:#5b6470'>{titulo}</th>"
        for titulo, lado in [("Etapa", "left"), ("Situação", "left"), ("Resultado", "left"), ("Tempo", "right")]
    )
    total = duracao(sum(r.segundos for r in resultados))
    return (
        "<div style='font-family:system-ui,sans-serif;font-size:14px;color:#1f2933;background:#fff;"
        "border:1px solid #dfe3e8;border-radius:8px;max-width:960px;overflow-x:auto'>"
        f"<div style='padding:14px;font-size:17px;font-weight:600;color:{COR[geral]}'>{SIMBOLO[geral]} {escape(frase)}</div>"
        f"<div style='padding:0 14px 12px;color:#5b6470'>Catálogo {escape(catalogo)}, {total} no total</div>"
        f"<table style='border-collapse:collapse;width:100%'><thead><tr>{titulos}</tr></thead>"
        f"<tbody>{linhas}</tbody></table></div>"
    )
