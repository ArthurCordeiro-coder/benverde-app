# Post 13 — Commit: 23fbe40ad1be79deec2edb7bd9bd69646a3999f0
**Data:** 2026-03-11
**Score:** Hook: 5/5 | Visual: 4/5 | Técnico: 4/5 | Valor: 4/5 | CTA: 4/5 | **TOTAL: 21/25**

---

"Tá lindo no meu monitor."

Foi o que eu pensei. Aí abri a mesma tabela de preços num celular com tema escuro e... texto cinza sobre fundo cinza. Ninguém conseguia ler.

A funcionalidade mais importante da distribuidora (a busca de preços dos concorrentes) estava ilegível na metade dos dispositivos. 🌑

O problema do dark mode não é "trocar o fundo pra preto". É contraste real, linha a linha.

O que eu construí numa página dedicada no benverde-app:

🎨 Dois dicionários de tema (`DARK` e `LIGHT`) controlando TUDO via CSS — fundo, bordas, cor de texto, gradiente radial. Um toggle ☀️/🌙 troca o tema inteiro com 1 clique.

📊 Zebra rows (linhas alternadas) pra olho não se perder em tabela longa. E uma cor especial só pra destacar a linha da BANANA, o produto-chave do negócio.

🟢🟠 Cor semântica no preço: abaixo da referência fica verde, acima fica laranja. O gestor bate o olho e já sabe se está caro.

📥 Exportação da tabela em PNG e PDF renderizada com Matplotlib, respeitando as mesmas cores do tema.

A lição: acessibilidade visual não é enfeite. Quando o dado não é legível, ele simplesmente não existe pra quem precisa decidir.

Stack: Python + Streamlit + CSS injetado + Plotly + Matplotlib.

E você: dark mode no seu produto é decisão de design pensada ou só um `background: #000` jogado às pressas? 👇

#Python #Streamlit #FrontEnd #UX #DataViz #DesenvolvimentoDeSoftware
