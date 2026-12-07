# Nexus BR

Plataforma de dados de ponta a ponta para **League of Legends no servidor brasileiro**: partidas reais coletadas da Riot API passam pelo Databricks e viram um site em português com meta por elo, builds, wiki para iniciantes, CBLOL e um coach com IA.

**Site:** https://web-six-delta-93.vercel.app/ (em construção)

> Projeto em construção. O progresso está abaixo e cada passo entra por pull request.

## O que o site vai oferecer

| Página | Conteúdo |
|---|---|
| Início | Busca de invocador e tier list do BR1 por elo e rota |
| Campeão | Build, runas, ordem de habilidades, matchups e wiki em PT-BR |
| Perfil | Histórico de partidas e o **Coach**, que compara o jogador com o benchmark do elo dele |
| CBLOL | Tabela, partidas, times e jogadores |

## Arquitetura

```
Riot API, Data Dragon, Leaguepedia
  → Databricks (landing → Bronze → Silver → Gold, job diário)
  → Postgres (Neon)
  → site em Next.js (Vercel)
```

## Progresso

- [x] Protótipo navegável (`prototype/index.html`)
- [x] Fundação: CI, pre-commit e skills
- [ ] Ambiente Databricks: perfil, catálogo, volume e segredos
- [ ] Coleta: cliente da Riot API com controle de limite, ladder e partidas
- [ ] Bronze, Silver, Gold e exportação para o Postgres
- [ ] Site v1: tier list, página de campeão e wiki
- [ ] Perfil sob demanda e Coach com IA
- [ ] CBLOL

## Aviso legal

Nexus BR não é endossado pela Riot Games e não reflete as opiniões da Riot Games nem de ninguém oficialmente envolvido na produção ou gestão de League of Legends. League of Legends e Riot Games são marcas registradas da Riot Games, Inc.
