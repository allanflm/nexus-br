import type { Metadata } from "next";

export const metadata: Metadata = {
  title: "Nexus BR",
  description:
    "Meta, builds e CBLOL de League of Legends no servidor brasileiro.",
};

export default function RootLayout({ children }: LayoutProps<"/">) {
  return (
    <html lang="pt-BR">
      <body>{children}</body>
    </html>
  );
}
