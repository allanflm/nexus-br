# Nexus BR

Site de League of Legends para o servidor BR, de ponta a ponta: Riot API, Data Dragon e Leaguepedia → Databricks (Bronze, Silver, Gold, job diário) → Postgres (Neon) → site em Next.js na Vercel. Documentação, interface, comentários e commits em português (pt-BR).

A arquitetura segue a do projeto `allanflm/cinestream-data-platform`: quando houver dúvida de padrão, siga o que ele faz.

## Fluxo de trabalho

- Nada vai direto para a `main`: crie uma branch (`feat/`, `fix/`, `chore/` ou `docs/`) e abra um pull request.
- Um passo por PR, com o porquê no corpo da mensagem. O merge é sempre feito pelo Allan.

## Dados

- O repositório é público: nunca versione tokens. A chave da Riot e a URL do Postgres ficam em segredos do Databricks (escopo `nexus`) e em variáveis de ambiente da Vercel.
- Use o perfil `nexus` da CLI do Databricks. Os outros perfis da máquina são de outros projetos; não os use.
- Respeite o limite da chave da Riot: todo acesso passa pelo cliente com controle de limite.
- Dados do Leaguepedia são CC-BY-SA: mantenha o crédito no site.
