"""Logs dos notebooks: todos com a mesma cara, para bater o olho e saber o que aconteceu.

✅ deu certo   ⚠️ atenção, mas segue   ❌ falhou   ⏭️ não rodou   ℹ️ informação
"""

import time
from collections.abc import Callable
from datetime import datetime, timedelta, timezone

LINHA = "━" * 64
BRASILIA = timezone(timedelta(hours=-3))  # sem horário de verão desde 2019


def numero(valor: int) -> str:
    """Inteiro com ponto no milhar: 1234567 vira 1.234.567."""
    return f"{valor:,}".replace(",", ".")


def duracao(segundos: float) -> str:
    """Tempo curto de ler: 4,2 s ou 3 min 05 s."""
    if segundos < 59.95:
        return f"{segundos:.1f} s".replace(".", ",")
    minutos, resto = divmod(round(segundos), 60)
    return f"{minutos} min {resto:02d} s"


class Log:
    """Log de um notebook. Mostra o cabeçalho ao ser criado e marca o tempo de cada tabela e do total."""

    def __init__(self, emoji: str, titulo: str, catalogo: str, relogio: Callable[[], float] = time.monotonic):
        self.titulo = titulo
        self.relogio = relogio
        self.inicio = self.marca = relogio()
        agora = datetime.now(BRASILIA).strftime("%d/%m/%Y %H:%M")
        print(f"{LINHA}\n{emoji}  {titulo}\n📦 Catálogo: {catalogo}   🕒 {agora} (Brasília)\n{LINHA}")

    def secao(self, emoji: str, texto: str) -> None:
        self.marca = self.relogio()
        print(f"\n{emoji}  {texto}")

    def ok(self, texto: str) -> None:
        print(f"   ✅ {texto}")

    def info(self, texto: str) -> None:
        print(f"   ℹ️ {texto}")

    def aviso(self, texto: str) -> None:
        print(f"   ⚠️ {texto}")

    def erro(self, texto: str) -> None:
        print(f"   ❌ {texto}")

    def tabela(self, nome: str, linhas: int) -> None:
        """Uma tabela pronta: nome, linhas e o tempo desde a tabela anterior. Tabela vazia aparece como aviso."""
        agora = self.relogio()
        tempo, self.marca = duracao(agora - self.marca), agora
        print(f"   {'✅' if linhas else '⚠️'} {nome:20} {numero(linhas):>11} linhas   ⏱️ {tempo}")

    def validar(self, problemas: list[str]) -> None:
        """Mostra o resultado da validação e interrompe o notebook se achou algum problema."""
        for problema in problemas:
            self.erro(problema)
        if problemas:
            raise AssertionError(f"Problemas em {self.titulo}: " + "; ".join(problemas))
        self.ok("Nenhum problema encontrado")

    def fim(self, texto: str) -> None:
        print(f"\n{LINHA}\n🏁  {texto}   ⏱️ {duracao(self.relogio() - self.inicio)}\n{LINHA}")
