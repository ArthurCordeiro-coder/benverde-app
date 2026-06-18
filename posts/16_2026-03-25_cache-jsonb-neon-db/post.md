# Post 16 — Commit: 32f8c49a8126761d154b573e40b4c10bce86672b
**Data:** 2026-03-25
**Score:** Hook: 4/5 | Visual: 4/5 | Técnico: 5/5 | Valor: 4/5 | CTA: 4/5 | **TOTAL: 21/25**

---

"É só um cache, deixa em arquivo local mesmo." — eu, antes de o Streamlit Cloud apagar tudo a cada deploy. 🫠

No benverde-app, o cache de estoque e de pedidos vivia em JSON local. Em ambiente serverless isso é uma armadilha: o disco é efêmero. Reiniciou o container? Cache zerado. Múltiplas réplicas? Cada uma com sua versão. Caos.

A solução foi mover o cache pra dentro do próprio Neon PostgreSQL. E o segredo de fazer isso sem dor de cabeça foi como modelei a tabela:

🗄️ **Estrutura genérica de cache**: cada tabela (`cache_estoque`, `cache_pedidos`, `pedidos_importados`) ganha 3 colunas — `key TEXT`, `payload JSONB` e `updated_at TIMESTAMPTZ DEFAULT now()`.

🧬 **JSONB é o detalhe que muda o jogo**: eu guardo o objeto inteiro como JSON dentro do Postgres, mantendo a flexibilidade do arquivo, mas com transação, query e durabilidade do banco. O melhor dos dois mundos.

⏱️ O `updated_at` automático me dá, de graça, a idade de cada cache — base pra futura invalidação por tempo.

🔧 E o ponto fino de migração: usei `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` pra evoluir tabelas que já existiam sem derrubar nada em produção.

A virada de chave foi entender que JSONB não é "trair o relacional". É admitir que parte do meu dado é semiestruturado, e o Postgres lida com isso lindamente.

JSONB no Postgres: solução elegante ou desculpa pra não modelar o schema direito? Quero ouvir os dois lados. 👇

#PostgreSQL #JSONB #NeonDB #Serverless #Streamlit #BackEnd
