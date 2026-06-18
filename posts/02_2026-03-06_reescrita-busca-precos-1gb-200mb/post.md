# Post 2 — Commit: add3aec6f42a27fc9e198fcf2c35caf31d26af20
**Data:** 2026-03-06
**Score:** Hook: 5/5 | Visual: 4/5 | Técnico: 5/5 | Valor: 5/5 | CTA: 4/5 | **TOTAL: 23/25**

---

1.2 GB de RAM para buscar o preço do tomate. Eu tinha um problema. 🍅

Esse foi o número que travou meu deploy no Streamlit Cloud (que dá ~1GB por container). A solução fácil seria pagar mais. A solução certa foi reescrever a função do zero.

📑 CARROSSEL — ANTES vs DEPOIS

➡️ SLIDE 1 — ANTES
• Um Playwright (navegador completo) aberto para CADA fornecedor
• ThreadPoolExecutor disparando vários browsers em paralelo
• Pico de memória: ~1.2 GB → crash garantido no container

➡️ SLIDE 2 — A VIRADA DE CHAVE
A pergunta que mudou tudo: "eu PRECISO de um navegador para todo site?"
Resposta: não.
Muitos preços vêm direto da API (token JWT capturado via cookie) ou de HTML simples. Browser pesado só quando NÃO tem outro jeito.

➡️ SLIDE 3 — DEPOIS
• requests + BeautifulSoup como caminho principal (leve, rápido)
• Playwright virou FALLBACK, só quando o site exige JavaScript
• Processamento sequencial, sem threads de browser
• Pico de memória: ~200 MB

➡️ SLIDE 4 — RESULTADO
1.2 GB → 200 MB. Uma redução de ~83%. O mesmo trabalho, rodando estável num container que antes nem subia.

A real: a melhor otimização não foi um truque de código. Foi escolher a ferramenta mais leve para cada caso e tratar o navegador como último recurso, não como padrão.

Stack: Python, Playwright, BeautifulSoup4, requests, Streamlit Cloud.

Pergunta pra galera de scraping: vocês começam com requests/BS4 e só sobem pro Playwright quando trava, ou já vão direto de navegador headless por garantia? 👇

(Link do app no 1º comentário)

#Python #WebScraping #BeautifulSoup #Playwright #Streamlit #DevBR
