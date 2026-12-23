import pytest

from riot_client import RateLimiter, RiotClient


class FakeClock:
    """Relógio de mentira: dormir só avança o tempo."""

    def __init__(self):
        self.now = 0.0
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


class FakeResponse:
    def __init__(self, status_code: int, body=None, headers: dict | None = None):
        self.status_code = status_code
        self.body = body
        self.headers = headers or {}

    def json(self):
        return self.body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeSession:
    def __init__(self, responses: list[FakeResponse]):
        self.responses = responses
        self.headers: dict = {}
        self.urls: list[str] = []

    def get(self, url, params=None, timeout=None):
        self.urls.append(url)
        return self.responses.pop(0)


def make_client(responses, clock=None):
    clock = clock or FakeClock()
    limiter = RateLimiter([(1000, 1.0)], clock=clock, sleep=clock.sleep)
    session = FakeSession(responses)
    return RiotClient("chave", limiter=limiter, session=session, sleep=clock.sleep), session, clock


def test_limitador_libera_ate_o_limite_sem_esperar():
    clock = FakeClock()
    limiter = RateLimiter([(20, 1.0)], clock=clock, sleep=clock.sleep)
    for _ in range(20):
        limiter.acquire()
    assert clock.slept == []


def test_limitador_espera_a_janela_abrir():
    clock = FakeClock()
    limiter = RateLimiter([(20, 1.0)], clock=clock, sleep=clock.sleep)
    for _ in range(21):
        limiter.acquire()
    assert clock.slept == [1.0]


def test_limitador_respeita_a_janela_mais_restritiva():
    """Com a chave de desenvolvimento, a 101ª chamada espera os 2 minutos da primeira passarem."""
    clock = FakeClock()
    limiter = RateLimiter([(20, 1.0), (100, 120.0)], clock=clock, sleep=clock.sleep)
    for _ in range(101):
        limiter.acquire()
    assert clock.now == pytest.approx(120.0)
    assert clock.now < 121  # não espera mais do que o necessário


def test_429_espera_o_retry_after_e_tenta_de_novo():
    client, session, clock = make_client(
        [FakeResponse(429, headers={"Retry-After": "7"}), FakeResponse(200, {"ok": True})]
    )
    assert client.get("https://exemplo") == {"ok": True}
    assert clock.slept == [7.0]
    assert client.throttled == 1
    assert client.requests_made == 2


def test_erro_5xx_tenta_de_novo_com_espera_crescente():
    client, _, clock = make_client([FakeResponse(503), FakeResponse(502), FakeResponse(200, [1])])
    assert client.get("https://exemplo") == [1]
    assert clock.slept == [1, 2]


def test_404_devolve_none():
    client, _, _ = make_client([FakeResponse(404)])
    assert client.get("https://exemplo") is None


def test_desiste_depois_do_limite_de_tentativas():
    client, _, _ = make_client([FakeResponse(429) for _ in range(6)])
    with pytest.raises(RuntimeError, match="continuou recusando"):
        client.get("https://exemplo")


def test_erro_do_cliente_nao_e_repetido():
    client, session, _ = make_client([FakeResponse(403)])
    with pytest.raises(RuntimeError, match="403"):
        client.get("https://exemplo")
    assert len(session.urls) == 1


def test_match_ids_filtra_solo_duo():
    client, session, _ = make_client([FakeResponse(200, ["BR1_1"])])
    assert client.match_ids("abc", start_time=100) == ["BR1_1"]
    assert session.urls == ["https://americas.api.riotgames.com/lol/match/v5/matches/by-puuid/abc/ids"]


@pytest.mark.parametrize(("status", "funciona"), [(200, True), (401, False), (403, False)])
def test_chave_funciona(status, funciona):
    client, session, _ = make_client([FakeResponse(status, {})])
    assert client.chave_funciona() is funciona
    assert session.urls[0].endswith("/lol/status/v4/platform-data")


def test_chave_funciona_nao_confunde_riot_fora_do_ar_com_chave_vencida():
    client, _, _ = make_client([FakeResponse(503)])
    with pytest.raises(RuntimeError, match="503"):
        client.chave_funciona()
