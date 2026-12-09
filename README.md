# Nexus BR

Plataforma de dados de ponta a ponta para **League of Legends no servidor brasileiro**: partidas reais coletadas da Riot API passam pelo Databricks e viram um site em português com meta por elo, builds, wiki para iniciantes, CBLOL e um coach com IA.

**Site:** https://nexus-br-lol.vercel.app/ (em construção)

> Projeto em construção. O progresso está abaixo e cada passo entra por pull request.

## O que o site vai oferecer

| Página | Conteúdo |
|---|---|
| Início | Busca de invocador e tier list do BR1 por elo e rota |
| Campeão | Build, runas, ordem de habilidades, matchups e wiki em PT-BR |
| Perfil | Histórico de partidas e o **Coach**, que compara o jogador com o benchmark do elo dele |
| CBLOL | Tabela, partidas, times e jogadores |

## Arquitetura

<p align="center">
  <img src="docs/fluxo.svg" width="880" alt="Fluxo dos dados: Riot API, Data Dragon e Leaguepedia entram no Databricks (Bronze, Silver e Gold, em job diário), seguem para o Postgres no Neon e chegam ao site na Vercel">
</p>

```
Riot API, Data Dragon, Leaguepedia
  → Databricks (landing → Bronze → Silver → Gold, job diário)
  → Postgres (Neon)
  → site em Next.js (Vercel)
```

## Rodar no seu workspace Databricks

O pipeline sobe do zero em qualquer workspace, inclusive no [Free Edition](https://www.databricks.com/learn/free-edition). Para só **ler** os dados, sem rodar nada, veja [Acesso aos dados por Delta Sharing](#acesso-aos-dados-por-delta-sharing).

1. Instale a [CLI do Databricks](https://docs.databricks.com/aws/en/dev-tools/cli/install) e crie um perfil chamado `nexus` apontando para o seu workspace:
   ```powershell
   databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile nexus
   ```
2. Crie o escopo de segredos com a **sua** chave da Riot, gerada em [developer.riotgames.com](https://developer.riotgames.com/). A chave de desenvolvimento vence a cada 24 horas; troque o segredo quando ela vencer.
   ```powershell
   databricks secrets create-scope nexus --profile nexus
   databricks secrets put-secret nexus riot_api_key --profile nexus
   ```
3. Publique e rode o job. A primeira tarefa cria o catálogo `nexus`, os schemas `landing`, `bronze`, `silver` e `gold` e o volume `landing.raw`:
   ```powershell
   databricks bundle deploy
   databricks bundle run pipeline
   ```

Num fork ou numa branch, publique com `--var git_url=<url do fork>` e `--var git_branch=<branch>` para o job ler o seu código.

## Acesso aos dados por Delta Sharing

Quem trabalha com os dados (o ML, por exemplo) lê a Silver e a Gold de produção pelo Delta Sharing: somente leitura, sempre atualizadas e sem acesso ao workspace, aos segredos ou à cota de computação dele. As tabelas e colunas têm comentário em português.

O share `nexus_ml` já existe com os schemas `nexus.silver` e `nexus.gold`. Tabela nova nesses schemas entra no compartilhamento sozinha.

1. **Quem vai receber** roda no SQL Editor do próprio workspace Databricks (o Free Edition serve) e manda o resultado:
   ```sql
   SELECT CURRENT_METASTORE();  -- algo como aws:us-east-2:1234abcd-...
   ```
2. **Quem administra o Nexus** cria o destinatário com esse identificador e dá acesso ao share:
   ```powershell
   databricks recipients create --profile nexus --json '{"name": "<nome>", "authentication_type": "DATABRICKS", "data_recipient_global_metastore_id": "<identificador>"}'
   databricks shares update-permissions nexus_ml --profile nexus --json '{"changes": [{"principal": "<nome>", "add": ["SELECT"]}]}'
   ```
3. **Quem recebe** abre *Catalog → Delta Sharing → Shared with me*, escolhe o provedor e cria um catálogo a partir do share `nexus_ml`. As tabelas aparecem como `<catálogo>.silver.*` e `<catálogo>.gold.*`.

Para tirar o acesso: `databricks recipients delete <nome> --profile nexus`.

## Progresso

- [x] Protótipo navegável (local, fora do repositório)
- [x] Fundação: CI, pre-commit e skills
- [x] Ambiente Databricks: perfil, catálogo, volume e segredos
- [x] Coleta: cliente da Riot API com controle de limite, ladder e partidas
- [ ] Bronze, Silver, Gold e exportação para o Postgres
- [ ] Site v1: tier list, página de campeão e wiki
- [ ] Perfil sob demanda e Coach com IA
- [ ] CBLOL

## Aviso legal

Nexus BR não é endossado pela Riot Games e não reflete as opiniões da Riot Games nem de ninguém oficialmente envolvido na produção ou gestão de League of Legends. League of Legends e Riot Games são marcas registradas da Riot Games, Inc.
