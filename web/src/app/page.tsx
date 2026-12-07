import { Fluxo } from "@/components/fluxo/Fluxo";
import styles from "./page.module.css";

export default function Home() {
  return (
    <main className={styles.pagina}>
      <header className={styles.topo}>
        <span className={styles.marca}>Nexus BR</span>
        <p className={styles.contexto}>
          Site em construção
          <span>League of Legends · servidor BR1</span>
        </p>
      </header>

      <h1 className={styles.titulo}>Do dado bruto ao site</h1>
      <p className={styles.intro}>
        Partidas reais da Riot API passam pelo Databricks e viram meta por elo,
        builds e CBLOL em português. É assim que o dado chega até aqui:
      </p>

      <Fluxo />

      <footer className={styles.rodape}>
        <p>
          Dados do CBLOL: Leaguepedia, sob a licença CC-BY-SA. Código no{" "}
          <a href="https://github.com/allanflm/nexus-br">GitHub</a>.
        </p>
        <p>
          Nexus BR não é endossado pela Riot Games e não reflete as opiniões da
          Riot Games nem de ninguém oficialmente envolvido na produção ou gestão
          de League of Legends. League of Legends e Riot Games são marcas
          registradas da Riot Games, Inc.
        </p>
      </footer>
    </main>
  );
}
