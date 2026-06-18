# Post 9 — Commit: d827ff386ecff370baa01715083143bfd1b9a4b4
**Data:** 2026-03-10
**Score:** Hook: 5/5 | Visual: 4/5 | Técnico: 5/5 | Valor: 5/5 | CTA: 4/5 | **TOTAL: 23/25**

---

"BANANA MAÇA", "BANANA MAÇÃ", "BANANA MACA CX", "BANANA DA TERRA KG"...

Pra um humano, é tudo a mesma fruta. Pro meu código, eram 4 produtos diferentes — e isso quebrava o estoque inteiro.

🍌 O contexto:
No benverde-app, o usuário sobe o PDF da nota fiscal (NF-e/Semar) e o sistema extrai os produtos automaticamente com pdfplumber. Genial... até bater na realidade.

😤 A dor:
PDFs são caóticos. O mesmo produto vinha escrito de N formas:
- com acento, sem acento ("maçã" vs "maca")
- com sufixo de embalagem ("CX", "KG", "CAIXA", "EXTRA")
- com espaços extras e maiúsculas inconsistentes

O sistema não casava esses nomes com as variedades cadastradas no selectbox. Resultado: produto entrava errado, ou nem entrava.

🔧 A solução em camadas (defesa em profundidade):
Construí uma função `normalizar_produto()` com 3 estratégias em cascata:

1️⃣ **Limpeza** — `unicodedata.normalize('NFD')` pra remover acentos de forma robusta (não na base de gambiarra com `.replace`), lowercase e strip.

2️⃣ **Lookup direto** — um dicionário `VARIACOES_BANANA` mapeando as formas mais comuns ("banana maca cx" → "BANANA MAÇÃ").

3️⃣ **Busca por palavra-chave** — se o lookup falhar, varro keywords ("da terra", "prata", "nanica", até "caturra" e "d'agua" que são apelidos regionais!). Isso captura variações que eu nunca poderia listar uma a uma.

4️⃣ **Fallback seguro** — se nada casar, devolve o nome em maiúsculas sem quebrar o fluxo.

✅ O resultado:
A bagunça do PDF vira dado limpo e padronizado, pronto pra entrar no estoque. O funcionário não precisa mais corrigir nome de produto na mão.

A lição: dados do mundo real são sujos. Software bom não exige entrada perfeita — ele abraça o caos e normaliza.

Pergunta pra galera de dados: vocês resolveriam isso com dicionário/keywords como eu, ou já partiriam pra fuzzy matching (Levenshtein)? Onde vale a pena a complexidade extra? 👇

#Python #DataEngineering #pdfplumber #Unicode #ETL #DataCleaning
