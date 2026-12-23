import pytest

from tabelas import (
    colunas_sem_documentacao,
    criar_tabela,
    problemas,
    sql_chave_primaria,
    sql_colunas_novas,
    sql_documentar,
    sql_texto,
)


class FakeRow(tuple):
    pass


class FakeResult:
    def __init__(self, value):
        self.value = value

    def first(self):
        return FakeRow([self.value])


class FakeTable:
    def __init__(self, columns: list[str], rows: int):
        self.columns = columns
        self.rows = rows

    def count(self) -> int:
        return self.rows


class FakeSpark:
    """Guarda os comandos e responde as consultas de contagem com o valor configurado."""

    def __init__(self, columns: list[str], repeated: int = 0, rows: int = 7):
        self.commands: list[str] = []
        self.table_ = FakeTable(columns, rows)
        self.repeated = repeated

    def sql(self, command: str):
        self.commands.append(command)
        return FakeResult(self.repeated)

    def table(self, name: str):
        return self.table_


def test_texto_escapa_aspas_e_barras():
    assert sql_texto("Summoner's Rift") == "'Summoner\\'s Rift'"
    assert sql_texto("a\\b") == "'a\\\\b'"


def test_documentar_comenta_todas_as_colunas_num_comando_so():
    commands = sql_documentar("c.s.t", "Tabela", {"a": "coluna a", "b": "d'água"})
    assert commands == [
        "COMMENT ON TABLE c.s.t IS 'Tabela'",
        "ALTER TABLE c.s.t ALTER COLUMN `a` COMMENT 'coluna a', `b` COMMENT 'd\\'água'",
    ]


def test_colunas_novas_cria_so_as_que_faltam():
    esperadas = {"a": "STRING", "b": "INT", "c": "DATE"}
    assert sql_colunas_novas("c.s.t", ["a"], esperadas) == ["ALTER TABLE c.s.t ADD COLUMNS (`b` INT, `c` DATE)"]
    assert sql_colunas_novas("c.s.t", ["a", "b", "c"], esperadas) == []


def test_chave_primaria_tem_nome_por_schema_e_rely():
    commands = sql_chave_primaria("nexus.silver.runas", ["patch", "runa_id"])
    assert commands[:2] == [
        "ALTER TABLE nexus.silver.runas ALTER COLUMN patch SET NOT NULL",
        "ALTER TABLE nexus.silver.runas ALTER COLUMN runa_id SET NOT NULL",
    ]
    assert commands[2] == (
        "ALTER TABLE nexus.silver.runas ADD CONSTRAINT pk_silver_runas PRIMARY KEY (patch, runa_id) RELY"
    )


def test_colunas_sem_documentacao_nos_dois_sentidos():
    assert colunas_sem_documentacao(["a", "b"], ["b", "c"]) == (["a"], ["c"])
    assert colunas_sem_documentacao(["a"], ["a"]) == ([], [])


def test_criar_tabela_documenta_e_declara_a_chave():
    spark = FakeSpark(["id", "nome"])
    rows = criar_tabela(spark, "c.s.t", "SELECT 1", "Tabela", {"id": "Id", "nome": "Nome"}, ["id"])
    assert rows == 7
    assert spark.commands[0] == "CREATE OR REPLACE TABLE c.s.t AS SELECT 1"
    assert any("PRIMARY KEY (id) RELY" in command for command in spark.commands)


def test_criar_tabela_falha_com_coluna_sem_comentario():
    spark = FakeSpark(["id", "nome"])
    with pytest.raises(ValueError, match=r"sem comentário \['nome'\]"):
        criar_tabela(spark, "c.s.t", "SELECT 1", "Tabela", {"id": "Id"}, ["id"])


def test_criar_tabela_falha_com_chave_repetida_e_nao_declara_a_chave():
    spark = FakeSpark(["id"], repeated=3)
    with pytest.raises(ValueError, match="3 linhas com a chave"):
        criar_tabela(spark, "c.s.t", "SELECT 1", "Tabela", {"id": "Id"}, ["id"])
    assert not any("PRIMARY KEY" in command for command in spark.commands)


def test_problemas_lista_so_as_checagens_que_acharam_algo():
    assert problemas(FakeSpark([], repeated=2), {"partidas sem timeline": "SELECT 2"}) == ["2 partidas sem timeline"]
    assert problemas(FakeSpark([], repeated=0), {"partidas sem timeline": "SELECT 0"}) == []
