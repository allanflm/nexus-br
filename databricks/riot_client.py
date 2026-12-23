"""Cliente da Riot API com controle de limite.

Todo acesso à Riot passa por aqui. A chave tem dois limites ao mesmo tempo (a de desenvolvimento e a
pessoal: 20 chamadas por segundo e 100 a cada 2 minutos). O cliente espera antes de estourar qualquer
um deles e, se mesmo assim a Riot responder 429, respeita o Retry-After.
"""

import time
from collections import deque
from collections.abc import Callable

import requests

# (chamadas, janela em segundos): os limites das chaves de desenvolvimento e pessoal
DEV_KEY_LIMITS = [(20, 1.0), (100, 120.0)]

PLATFORM = "https://br1.api.riotgames.com"  # ladder: servidor BR
REGION = "https://americas.api.riotgames.com"  # partidas: o BR fica na região americas


class RateLimiter:
    """Janelas deslizantes: só libera uma chamada se ela couber em todas as janelas."""

    def __init__(
        self,
        limits: list[tuple[int, float]],
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.limits = limits
        self.clock = clock
        self.sleep = sleep
        self.calls: list[deque[float]] = [deque() for _ in limits]

    def acquire(self) -> None:
        while True:
            now = self.clock()
            wait = 0.0
            for (max_calls, window), calls in zip(self.limits, self.calls, strict=True):
                while calls and calls[0] <= now - window:
                    calls.popleft()
                if len(calls) >= max_calls:
                    wait = max(wait, calls[0] + window - now)
            if wait <= 0:
                for calls in self.calls:
                    calls.append(now)
                return
            self.sleep(wait)


class RiotClient:
    def __init__(
        self,
        api_key: str,
        limiter: RateLimiter | None = None,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
        max_retries: int = 5,
    ):
        self.limiter = limiter or RateLimiter(DEV_KEY_LIMITS)
        self.session = session or requests.Session()
        self.session.headers["X-Riot-Token"] = api_key
        self.sleep = sleep
        self.max_retries = max_retries
        self.requests_made = 0
        self.throttled = 0  # quantas vezes a Riot respondeu 429 mesmo com o limitador

    def get(self, url: str, params: dict | None = None):
        """Faz o GET e devolve o JSON. Devolve None se o recurso não existe (404)."""
        for attempt in range(self.max_retries + 1):
            self.limiter.acquire()
            response = self.session.get(url, params=params, timeout=30)
            self.requests_made += 1

            if response.status_code == 429:
                self.throttled += 1
                self.sleep(float(response.headers.get("Retry-After", 10)))
                continue
            if response.status_code >= 500 and attempt < self.max_retries:
                self.sleep(2**attempt)  # instabilidade da Riot: tenta de novo, esperando cada vez mais
                continue
            if response.status_code == 404:
                return None
            response.raise_for_status()
            return response.json()

        raise RuntimeError(f"A Riot continuou recusando depois de {self.max_retries} tentativas: {url}")

    def chave_funciona(self) -> bool:
        """Testa a chave com uma chamada leve. False se a Riot recusar (vencida ou inválida)."""
        self.limiter.acquire()
        response = self.session.get(f"{PLATFORM}/lol/status/v4/platform-data", timeout=30)
        self.requests_made += 1
        if response.status_code in (401, 403):
            return False
        response.raise_for_status()
        return True

    # Ladder (servidor BR1)

    def apex_league(self, tier: str) -> dict:
        """Liga inteira de MASTER, GRANDMASTER ou CHALLENGER na fila ranqueada solo/duo."""
        return self.get(f"{PLATFORM}/lol/league/v4/{tier.lower()}leagues/by-queue/RANKED_SOLO_5x5")

    def league_entries(self, tier: str, division: str, page: int = 1) -> list[dict]:
        """Uma página (até 205 jogadores) de um elo abaixo do Mestre, como GOLD II."""
        url = f"{PLATFORM}/lol/league-exp/v4/entries/RANKED_SOLO_5x5/{tier}/{division}"
        return self.get(url, params={"page": page})

    # Partidas (região americas)

    def match_ids(self, puuid: str, start_time: int, count: int = 20) -> list[str]:
        """Ids das ranqueadas solo/duo (fila 420) do jogador desde start_time (epoch em segundos)."""
        url = f"{REGION}/lol/match/v5/matches/by-puuid/{puuid}/ids"
        return self.get(url, params={"queue": 420, "startTime": start_time, "count": count}) or []

    def match(self, match_id: str) -> dict | None:
        return self.get(f"{REGION}/lol/match/v5/matches/{match_id}")

    def timeline(self, match_id: str) -> dict | None:
        return self.get(f"{REGION}/lol/match/v5/matches/{match_id}/timeline")
