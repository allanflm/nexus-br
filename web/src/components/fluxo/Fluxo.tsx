import type { CSSProperties } from "react";
import styles from "./fluxo.module.css";

type Etapa = {
  emoji: string;
  rotulo?: string;
  nome: string;
  descricao: string;
  selo?: { texto: string; tom: "verde" | "ambar" | "cinza" | "roxo" };
};

// Ciclo de 10 s: cada etapa acende quando o "pacote" de dados chega nela.
const fontes: Etapa[] = [
  {
    emoji: "🎮",
    rotulo: "Fonte 01",
    nome: "Riot API",
    descricao: "Partidas e ladder do BR1",
  },
  {
    emoji: "🐉",
    rotulo: "Fonte 02",
    nome: "Data Dragon",
    descricao: "Campeões, itens e runas",
  },
  {
    emoji: "🏆",
    rotulo: "Fonte 03",
    nome: "Leaguepedia",
    descricao: "CBLOL · CC-BY-SA",
  },
];

const coleta: Etapa = {
  emoji: "🐍",
  nome: "Coleta em Python",
  descricao: "Cliente da Riot API com controle de limite",
  selo: { texto: "⏳ rate limit", tom: "ambar" },
};

const camadas: Etapa[] = [
  {
    emoji: "📥",
    nome: "Landing",
    descricao: "JSON da API, do jeito que veio",
    selo: { texto: "📁 arquivos", tom: "cinza" },
  },
  {
    emoji: "🥉",
    nome: "Bronze",
    descricao: "Dado bruto em tabelas Delta",
    selo: { texto: "✓ Delta", tom: "verde" },
  },
  {
    emoji: "🥈",
    nome: "Silver",
    descricao: "Limpo, tipado e sem duplicatas",
    selo: { texto: "✓ validado", tom: "verde" },
  },
  {
    emoji: "🥇",
    nome: "Gold",
    descricao: "Win rate por elo e rota",
    selo: { texto: "📈 métricas", tom: "verde" },
  },
];

const postgres: Etapa = {
  emoji: "🐘",
  nome: "Postgres (Neon)",
  descricao: "Tabelas prontas para o site consultar",
};

const site: Etapa = {
  emoji: "🌐",
  nome: "Site em Next.js na Vercel",
  descricao: "Tier list por elo, builds, campeões, wiki e CBLOL",
  selo: { texto: "nexus-br-lol.vercel.app", tom: "roxo" },
};

function atraso(segundos: number) {
  return { "--atraso": `${segundos}s` } as CSSProperties;
}

function Cartao({
  etapa,
  acende,
  vertical = false,
}: {
  etapa: Etapa;
  acende: number;
  vertical?: boolean;
}) {
  return (
    <div
      className={
        vertical ? `${styles.cartao} ${styles.vertical}` : styles.cartao
      }
      style={atraso(acende)}
    >
      <span className={styles.emoji} aria-hidden="true">
        {etapa.emoji}
      </span>
      <div>
        {etapa.rotulo && <p className={styles.rotulo}>{etapa.rotulo}</p>}
        <h3 className={styles.nome}>{etapa.nome}</h3>
        <p className={styles.descricao}>{etapa.descricao}</p>
        {etapa.selo && (
          <span className={`${styles.selo} ${styles[etapa.selo.tom]}`}>
            {etapa.selo.texto}
          </span>
        )}
      </div>
    </div>
  );
}

function Conector({
  parte,
  horizontal = false,
}: {
  parte: number;
  horizontal?: boolean;
}) {
  return (
    <div
      className={horizontal ? styles.conectorH : styles.conector}
      aria-hidden="true"
    >
      <span className={styles.pacote} style={atraso(parte)} />
    </div>
  );
}

export function Fluxo() {
  return (
    <figure className={styles.fluxo} aria-label="Fluxo de dados do Nexus BR">
      <div className={styles.fontes}>
        {fontes.map((fonte) => (
          <Cartao key={fonte.nome} etapa={fonte} acende={0} />
        ))}
      </div>
      <Conector parte={0.2} />
      <div className={styles.estreito}>
        <Cartao etapa={coleta} acende={1.1} />
      </div>
      <Conector parte={1.5} />
      <section className={styles.databricks}>
        <h2 className={styles.faixa}>
          🧱 Databricks · arquitetura medallion · job diário
        </h2>
        <div className={styles.camadas}>
          {camadas.map((camada, i) => (
            <div key={camada.nome} className={styles.passo}>
              {i > 0 && <Conector parte={1.6 + i * 1.2} horizontal />}
              <Cartao etapa={camada} acende={2.4 + i * 1.2} vertical />
            </div>
          ))}
        </div>
      </section>
      <Conector parte={6.4} />
      <div className={styles.estreito}>
        <Cartao etapa={postgres} acende={7.2} />
      </div>
      <Conector parte={7.6} />
      <div className={styles.largo}>
        <Cartao etapa={site} acende={8.4} />
      </div>
    </figure>
  );
}
