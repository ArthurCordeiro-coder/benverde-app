# Post 1 — Commit: 0d0c270395ceec9f8a9775d69c2bf2f0fea9351d
**Data:** 2026-03-05
**Score:** Hook: 5/5 | Visual: 4/5 | Técnico: 5/5 | Valor: 5/5 | CTA: 4/5 | **TOTAL: 23/25**

---

O servidor caía. Toda. Santa. Vez. 💥

Meu robô de busca de preços abria 5 navegadores Chrome ao mesmo tempo para raspar os sites dos fornecedores. Na teoria, paralelismo = velocidade. Na prática? Crash por estouro de memória antes de capturar o primeiro preço.

🎬 ROTEIRO (vídeo de 40s):

[0-10s] Tela do app rodando a busca → barra de progresso → tela congela → "Memory limit exceeded". Frustração real.

[10-25s] Corte para o código. Duas mudanças cirúrgicas:
▪️ Troquei o ThreadPoolExecutor (5 browsers simultâneos) por um loop sequencial → UM navegador por vez, RAM sob controle.
▪️ Adicionei um filtro bobo, mas decisivo: ignorar tokens de autenticação com menos de 10 caracteres. O site mandava um "Bearer " vazio que envenenava toda a captura seguinte.

[25-40s] App rodando do início ao fim, lojas processando uma a uma, CSV de preços gerado. Sem crash.

A lição que levei: nem sempre o problema é "preciso de mais máquina". Às vezes é só pedir uma coisa de cada vez.

Stack: Python + Playwright + CDP (Chrome DevTools Protocol) para interceptar os tokens das requisições.

E você: já trocou paralelismo por execução sequencial e o sistema ficou MAIS confiável? Ou ainda acredita que thread sempre resolve? 👇

(Link do projeto no 1º comentário)

#Python #WebScraping #Playwright #DevBR #Backend
