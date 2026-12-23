# Nexus BR

Site de League of Legends para o servidor BR, de ponta a ponta: Riot API, Data Dragon e Leaguepedia → Databricks (Bronze, Silver, Gold, job diário) → Postgres (Neon) → site em Next.js na Vercel. Documentação, interface, comentários e commits em português (pt-BR).

A arquitetura segue a do projeto `allanflm/cinestream-data-platform`: quando houver dúvida de padrão, siga o que ele faz.

## Fluxo de trabalho

- Nada vai direto para a `main`: crie uma branch (`feat/`, `fix/`, `chore/` ou `docs/`) e abra um pull request.
- Um passo por PR, com o porquê no corpo da mensagem. O merge é sempre feito pelo Allan.

## Comandos

```powershell
python -m venv .venv; .\.venv\Scripts\pip install -r requirements.txt   # uma vez
.\.venv\Scripts\pre-commit install                                      # uma vez por clone
.\.venv\Scripts\pre-commit run --all-files                              # todos os checks locais
```

## Skills

As skills ficam em `.claude/skills/`, copiadas das origens no commit registrado em `skills-lock.json`. São código de terceiros: antes de adicionar ou atualizar uma, leia o `SKILL.md` e os scripts dela.

- `frontend-design` e `ui-ux-pro-max`: ao criar ou mudar o visual de uma página.
- `unslop`: para tirar a cara de "feito por IA" de uma tela (gradientes, brilhos, emojis, rótulos em caixa alta). Audita, propõe uma direção e corrige em nove passes. Os scripts dela (captura de página e vídeo do antes e depois) precisam de Playwright e ffmpeg.
- `motion-design`: em toda animação ou transição (duração, curva, ordem de entrada). Só texto, sem scripts. Quando conflitar com a `unslop`, vale a `unslop`: animação só com propósito, nada pulsando à toa, e sempre com alternativa para `prefers-reduced-motion`. Ignore a sugestão de instalar o Creator MCP da LottieFiles.
- `vercel-react-best-practices` e `vercel-composition-patterns`: ao escrever ou revisar React.
- `web-design-guidelines`: para revisar a interface antes de abrir o PR.
- `dataviz` (global): em todo gráfico.

## Dados

- O repositório é público: nunca versione tokens. A chave da Riot e a URL do Postgres ficam em segredos do Databricks (escopo `nexus`) e em variáveis de ambiente da Vercel.
- Use o perfil `nexus` da CLI do Databricks. Os outros perfis da máquina são de outros projetos; não os use.
- Respeite o limite da chave da Riot: todo acesso passa pelo cliente com controle de limite.
- Dados do Leaguepedia são CC-BY-SA: mantenha o crédito no site.
- Toda tabela da Silver e da Gold é criada por `criar_tabela` (`databricks/tabelas.py`), com comentário em todas as colunas e chave primária. Tem uma pessoa de ML consumindo esses dados por Delta Sharing: nada de coluna sem comentário, linha descartada sem marcação ou estatística do fim da partida misturada com features do começo.
- Os notebooks escrevem log pela classe `Log` (`databricks/logs.py`), não com `print`. Notebook novo do pipeline entra também em `databricks/orquestrador.py`, que o Allan roda à mão numa pasta Git do Databricks, e termina com `dbutils.notebook.exit` devolvendo um JSON, numa célula só dele (o Databricks apaga os logs da célula que chama o exit).
- Para testar uma mudança nos notebooks sem mexer em produção, rode com o parâmetro `catalogo=nexus_dev`.
