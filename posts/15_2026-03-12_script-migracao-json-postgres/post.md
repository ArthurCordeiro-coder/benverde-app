# Post 15 — Commit: 80b0837ff6a28a14ffe9708314d292c8ea306570
**Data:** 2026-03-12
**Score:** Hook: 5/5 | Visual: 4/5 | Técnico: 5/5 | Valor: 5/5 | CTA: 4/5 | **TOTAL: 23/25**

---

Meu "banco de dados" era uma pasta cheia de arquivos .json. Funcionava. Até parar de funcionar. 📁

Quando o benverde-app cresceu, os JSON viraram um gargalo: sem concorrência segura, sem queries, sem backup decente. Hora de ir pra um PostgreSQL de verdade na nuvem (Neon DB).

O medo de todo mundo nessa hora: "vou ter que recriar tabela por tabela e digitar os tipos de cada coluna na mão?"

Não. Escrevi um único script de migração (~200 linhas) que faz o trabalho pesado sozinho:

🔍 **Inferência de tipo**: ele lê os valores do JSON e decide o tipo PostgreSQL. `bool` vira `BOOLEAN`, `int` vira `BIGINT`, `dict`/`list` vira `JSONB`, e por aí vai.

🤝 **Consolidação inteligente**: se a mesma coluna aparece como número num registro e texto em outro, ele resolve o conflito com uma hierarquia de fallback (cai pra `JSONB` ou `TEXT` em vez de explodir).

🧱 **Normalização de nomes**: "Loja Nome" vira `loja_nome` automaticamente, sem coluna com caractere quebrado.

⚙️ `CREATE TABLE IF NOT EXISTS` + INSERT em lote, tudo dentro de transação com rollback por arquivo. Se um JSON falha, os outros migram mesmo assim.

Resultado: um mapa `{tabela: arquivo.json}` e o legado inteiro sobe pra cloud com `python migrar_json_para_postgres.py`.

Migrar legado não precisa ser um projeto de 3 meses. Às vezes é um script bem pensado e uma tarde de trabalho.

⚠️ Aviso de quem aprendeu: NUNCA deixe credencial de banco hardcoded no script. Mova tudo pra variáveis de ambiente / secrets. Faça o que eu digo, não o que o primeiro rascunho fez. 😅

Você migraria com script artesanal assim ou usaria uma ferramenta de ETL pronta? Por quê? 👇

#Python #PostgreSQL #NeonDB #DataEngineering #Cloud #Migração
