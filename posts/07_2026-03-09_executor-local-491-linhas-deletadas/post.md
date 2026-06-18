# Post 7 — Commit: 3e7b67a2b4a82bd16bfa9595beb70898342bdae0
**Data:** 2026-03-09
**Score:** Hook: 5/5 | Visual: 4/5 | Técnico: 5/5 | Valor: 5/5 | CTA: 4/5 | **TOTAL: 23/25**

---

Deletei 491 linhas de código e o sistema ficou melhor.

Sim, você leu certo.

🧩 O contexto:
No benverde-app (sistema de gestão pra uma distribuidora de hortifruti) eu tinha uma feature de busca automática de preços. Ela abria um navegador via Playwright, raspava sites de concorrentes e montava uma planilha de comparação.

Funcionava lindamente... na minha máquina.

😤 A dor:
O app roda no Streamlit Cloud. E containers de nuvem têm uma característica cruel: são efêmeros e enxutos. Pra rodar Chromium headless ali, eu precisava arrastar um caminhão de dependências de sistema:

libnss3, libatk1.0-0, libcups2, libgbm1, libasound2... 14 pacotes só pra o navegador respirar.

Resultado? Build lento, instável e que quebrava a cada atualização do ambiente. Eu estava forçando um martelo a virar chave de fenda.

🔧 A decisão arquitetural:
Em vez de insistir em fazer scraping pesado num lugar que não foi feito pra isso, eu separei as responsabilidades:

→ A NUVEM cuida do que ela faz bem: servir a interface, ler os dados, gerar gráficos.
→ A MÁQUINA LOCAL cuida do trabalho pesado: rodar o Selenium, fazer a busca e dar git push do CSV pronto.

Criei o `rodar_busca.py` (executa a busca local + commit + push automático) e um `rodar_busca.bat` pra leiga nenhuma rodar com um duplo-clique.

✅ O resultado:
- requirements.txt mais leve (saiu Playwright, kaleido, choreographer)
- packages.txt zerado (adeus, 14 libs de Chromium)
- Build da nuvem rápido e estável
- A busca continua acontecendo, só que no lugar certo

A lição que ficou: nem todo problema se resolve adicionando código. Às vezes a melhor arquitetura é reconhecer a limitação da plataforma e mover a complexidade pra onde ela pertence.

E você? Já apagou centenas de linhas e sentiu que entregou MAIS valor do que escrevendo?

Me conta um "delete épico" que melhorou seu sistema 👇

#Python #Selenium #Streamlit #Arquitetura #DevTips #WebScraping
