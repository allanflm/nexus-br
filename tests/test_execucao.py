import json
from pathlib import Path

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

ETAPAS = [
    Etapa("⚔️", "Coleta", "coleta", resumir_coleta, essencial=False),
    Etapa("🥉", "Bronze", "bronze", resumir_bronze),
    Etapa("🥈", "Silver", "silver", resumir_tabelas),
]
SAIDAS = {
    "coleta": {"partidas": {"GOLD": 10, "IRON": 5}, "chamadas": 1200},
    "bronze": {"riot_matches": {"novas": 15, "invalidos": 0}, "ddragon": {"novas": 4, "invalidos": 1}},
    "silver": {"partidas": 1000, "times": 2000, "avisos": {"remakes": 3}},
}


def executar_com(falhas=()):
    chamadas = []

    def executar(etapa):
        chamadas.append(etapa.notebook)
        if etapa.notebook in falhas:
            raise RuntimeError("<b>quebrou</b>\nstack trace")
        return json.dumps(SAIDAS[etapa.notebook])

    return executar, chamadas


def rodar_com(falhas=(), pular=None):
    executar, chamadas = executar_com(falhas)
    resultados = rodar(ETAPAS, executar, pular or {}, Log("🎮", "Teste", "nexus_dev"))
    return resultados, chamadas


def test_tudo_certo_roda_em_ordem_e_resume():
    resultados, chamadas = rodar_com()
    assert chamadas == ["coleta", "bronze", "silver"]
    assert [r.detalhe for r in resultados] == [
        "15 partidas novas, 1.200 chamadas à Riot",
        "19 arquivos novos, 1 inválidos no total",
        "2 tabelas, 3.000 linhas",
    ]
    assert conclusao(resultados) == ("ok", "Pipeline concluído")


def test_sem_chave_pula_so_a_coleta():
    resultados, chamadas = rodar_com(pular={"coleta": "a chave venceu"})
    assert chamadas == ["bronze", "silver"]
    assert [r.situacao for r in resultados] == ["pulada", "ok", "ok"]
    assert conclusao(resultados) == ("aviso", "Pipeline concluído, sem: Coleta")


def test_falha_nao_essencial_segue():
    resultados, chamadas = rodar_com(falhas=["coleta"])
    assert chamadas == ["coleta", "bronze", "silver"]
    assert [r.situacao for r in resultados] == ["aviso", "ok", "ok"]


def test_falha_essencial_impede_as_proximas():
    resultados, chamadas = rodar_com(falhas=["bronze"])
    assert chamadas == ["coleta", "bronze"]
    assert [r.situacao for r in resultados] == ["ok", "falhou", "pulada"]
    assert resultados[2].detalhe == "Bronze falhou"
    assert conclusao(resultados) == ("falhou", "Pipeline parou em: Bronze")


def test_saida_inesperada_nao_derruba_a_etapa():
    for saida in [None, "não é json", "[]", "{}"]:
        resultado = rodar(ETAPAS[:1], lambda etapa, s=saida: s, {}, Log("🎮", "Teste", "x"))[0]
        assert (resultado.situacao, resultado.detalhe) == ("ok", "Concluída, sem resumo")


def test_painel_escapa_o_texto_do_erro():
    resultados, _ = rodar_com(falhas=["bronze"])
    html = painel_html(resultados, "nexus_dev")
    assert "&lt;b&gt;quebrou&lt;/b&gt;" in html and "stack trace" not in html
    assert "Pipeline parou em: Bronze" in html


def test_resumo_do_ddragon():
    assert resumir_ddragon({"versoes": ["16.24.1"], "baixadas": []}).startswith("Nada novo")
    assert resumir_ddragon({"versoes": ["16.24.1"], "baixadas": ["16.24.1"]}) == "Versões baixadas: 16.24.1"


def test_orquestrador_aponta_para_notebooks_que_existem():
    pasta = Path(__file__).parent.parent / "databricks"
    codigo = (pasta / "orquestrador.py").read_text(encoding="utf-8")
    notebooks = [p.stem for p in pasta.glob("0*.py")]
    assert len(notebooks) == 6
    for notebook in notebooks:
        assert f'"{notebook}"' in codigo


def test_exit_fica_numa_celula_sem_log():
    """O Databricks apaga os prints da célula que chama o exit."""
    pasta = Path(__file__).parent.parent / "databricks"
    for notebook in [*pasta.glob("0*.py"), pasta / "orquestrador.py"]:
        ultima = notebook.read_text(encoding="utf-8").split("# COMMAND ----------")[-1]
        assert "dbutils.notebook.exit(" in ultima, notebook.name
        assert "log." not in ultima and "print(" not in ultima, notebook.name
