import pytest

from logs import Log, duracao, numero


def test_numero_com_ponto_no_milhar():
    assert numero(1234567) == "1.234.567"
    assert numero(42) == "42"


def test_duracao_em_segundos_e_minutos():
    assert duracao(4.21) == "4,2 s"
    assert duracao(59.97) == "1 min 00 s"
    assert duracao(185) == "3 min 05 s"


def test_tabela_mostra_linhas_tempo_e_avisa_quando_vazia(capsys):
    horas = iter([0.0, 2.5, 3.5])
    log = Log("🥈", "Silver", "nexus_dev", relogio=lambda: next(horas))
    log.tabela("partidas", 1388)
    log.tabela("times", 0)
    saida = capsys.readouterr().out
    assert "Catálogo: nexus_dev" in saida
    assert "✅ partidas" in saida and "1.388 linhas" in saida and "2,5 s" in saida
    assert "⚠️ times" in saida and "1,0 s" in saida


def test_validar_mostra_todos_os_problemas_e_interrompe(capsys):
    log = Log("🥈", "Silver", "nexus")
    log.validar([])
    with pytest.raises(AssertionError, match="2 partidas sem timeline; tabela vazia"):
        log.validar(["2 partidas sem timeline", "tabela vazia"])
    assert capsys.readouterr().out.count("❌") == 2
