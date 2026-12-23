"""Ajudantes da Silver e da Gold: cria cada tabela já documentada e com a chave conferida.

Quem consome os dados (o site e o ML, por Delta Sharing) só vê o Unity Catalog. Por isso toda tabela sai daqui
com comentário na tabela e em **todas** as colunas, e com a chave primária declarada. Antes de declarar a chave,
o código confere que ela não tem nulos nem repetições: a chave nunca mente.
"""

from collections.abc import Iterable, Mapping, Sequence

# Ordem dos elos na fila ranqueada. Até o Diamante, cada elo tem 4 divisões de 100 PDL; do Mestre para cima,
# não há divisão e o PDL acumula (Grão-Mestre e Desafiante são só os PDL mais altos do Mestre).
ELOS = ["IRON", "BRONZE", "SILVER", "GOLD", "PLATINUM", "EMERALD", "DIAMOND", "MASTER", "GRANDMASTER", "CHALLENGER"]
DIVISOES = ["IV", "III", "II", "I"]
PONTOS_MESTRE = 2800  # 7 elos x 4 divisões x 100 PDL


def sql_texto(valor: str) -> str:
    """Literal de texto do Spark SQL, com aspas e barras escapadas."""
    return "'" + valor.replace("\\", "\\\\").replace("'", "\\'") + "'"


def sql_pontos_elo(elo: str, divisao: str, pdl: str) -> str:
    """Expressão SQL que põe todo jogador numa escala só: Ferro IV com 0 PDL vale 0, Mestre com 0 PDL vale 2800.

    Serve para comparar e tirar média de elos, o que o nome do elo não permite.
    """
    elos_abaixo = ", ".join(sql_texto(e) for e in ELOS[:7])
    divisoes = ", ".join(sql_texto(d) for d in DIVISOES)
    return f"""CASE
      WHEN {elo} IN ('MASTER', 'GRANDMASTER', 'CHALLENGER') THEN {PONTOS_MESTRE} + {pdl}
      ELSE (array_position(array({elos_abaixo}), {elo}) - 1) * 400
        + (array_position(array({divisoes}), {divisao}) - 1) * 100 + {pdl}
    END"""


def sql_ordem_elo(elo: str) -> str:
    """Posição do elo de 0 (Ferro) a 9 (Desafiante)."""
    return f"array_position(array({', '.join(sql_texto(e) for e in ELOS)}), {elo}) - 1"


def sql_elo_da_ordem(ordem: str) -> str:
    """O contrário de sql_ordem_elo: o nome do elo a partir da posição."""
    return f"element_at(array({', '.join(sql_texto(e) for e in ELOS)}), int({ordem}) + 1)"


def colunas_sem_documentacao(existentes: Iterable[str], documentadas: Iterable[str]) -> tuple[list[str], list[str]]:
    """Devolve (colunas da tabela sem comentário, comentários de colunas que a tabela não tem)."""
    existentes, documentadas = set(existentes), set(documentadas)
    return sorted(existentes - documentadas), sorted(documentadas - existentes)


def sql_documentar(tabela: str, descricao: str, colunas: Mapping[str, str]) -> list[str]:
    """Comandos que põem o comentário na tabela e em todas as colunas (um ALTER só para as colunas)."""
    comentarios = ", ".join(f"`{coluna}` COMMENT {sql_texto(texto)}" for coluna, texto in colunas.items())
    return [
        f"COMMENT ON TABLE {tabela} IS {sql_texto(descricao)}",
        f"ALTER TABLE {tabela} ALTER COLUMN {comentarios}",
    ]


def sql_colunas_novas(tabela: str, existentes: Iterable[str], esperadas: Mapping[str, str]) -> list[str]:
    """Comando que cria as colunas de `esperadas` (nome -> tipo) que a tabela ainda não tem; vazio se não falta nada."""
    existentes = set(existentes)
    novas = ", ".join(f"`{coluna}` {tipo}" for coluna, tipo in esperadas.items() if coluna not in existentes)
    return [f"ALTER TABLE {tabela} ADD COLUMNS ({novas})"] if novas else []


def sql_chave_repetida(tabela: str, chave: Sequence[str]) -> str:
    """Consulta que conta as linhas com a chave nula ou repetida (o certo é 0)."""
    colunas = ", ".join(chave)
    nula = " OR ".join(f"{coluna} IS NULL" for coluna in chave)
    return f"""
        SELECT coalesce(sum(n), 0) FROM (
          SELECT count(*) AS n FROM {tabela} GROUP BY {colunas} HAVING count(*) > 1 OR bool_or({nula})
        )"""


def sql_chave_primaria(tabela: str, chave: Sequence[str]) -> list[str]:
    """Comandos que declaram a chave primária. RELY deixa o otimizador confiar nela: só use depois de conferir."""
    nome = "pk_" + "_".join(tabela.split(".")[-2:])  # pk_silver_runas: o nome não se repete entre schemas
    comandos = [f"ALTER TABLE {tabela} ALTER COLUMN {coluna} SET NOT NULL" for coluna in chave]
    comandos.append(f"ALTER TABLE {tabela} ADD CONSTRAINT {nome} PRIMARY KEY ({', '.join(chave)}) RELY")
    return comandos


def criar_tabela(
    spark,
    tabela: str,
    consulta: str,
    descricao: str,
    colunas: Mapping[str, str],
    chave: Sequence[str],
) -> int:
    """Recria a tabela a partir da consulta, documenta, confere e declara a chave. Devolve o número de linhas.

    Falha se uma coluna ficou sem comentário ou se a chave tem nulo ou repetição. A tabela já foi recriada nesse
    ponto, mas o job para ali, as camadas seguintes não rodam e o problema aparece na hora, não no modelo do ML.
    """
    spark.sql(f"CREATE OR REPLACE TABLE {tabela} AS {consulta}")

    sem_comentario, sobrando = colunas_sem_documentacao(spark.table(tabela).columns, colunas)
    if sem_comentario or sobrando:
        raise ValueError(f"{tabela}: colunas sem comentário {sem_comentario}; comentários sem coluna {sobrando}")

    repetidas = spark.sql(sql_chave_repetida(tabela, chave)).first()[0]
    if repetidas:
        raise ValueError(f"{tabela}: {repetidas} linhas com a chave ({', '.join(chave)}) nula ou repetida")

    for comando in sql_documentar(tabela, descricao, colunas) + sql_chave_primaria(tabela, chave):
        spark.sql(comando)
    return spark.table(tabela).count()


def problemas(spark, checagens: Mapping[str, str]) -> list[str]:
    """Roda cada consulta (que conta linhas com problema) e devolve a descrição das que deram mais que zero."""
    encontrados = []
    for nome, consulta in checagens.items():
        if quantidade := spark.sql(consulta).first()[0]:
            encontrados.append(f"{quantidade} {nome}")
    return encontrados
