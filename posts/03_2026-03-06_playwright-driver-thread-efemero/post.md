# Post 3 — Commit: 44b4354169262b3ffcea1ffd022ebaa436b1e13a
**Data:** 2026-03-06
**Score:** Hook: 5/5 | Visual: 4/5 | Técnico: 5/5 | Valor: 4/5 | CTA: 4/5 | **TOTAL: 22/25**

---

"Funcionava na minha máquina, quebrava no Streamlit." O clássico. 😅

O motivo dessa vez foi sorrateiro: o Playwright é thread-bound — ele "amarra" o navegador à thread que o criou. E o Streamlit, entre uma fase da minha busca e outra, troca de thread por baixo dos panos. Resultado: eu guardava um driver de navegador no session_state e, na fase seguinte, ele já estava inválido. Erros aleatórios, impossíveis de reproduzir local.

📑 CARROSSEL — PASSO A PASSO DA CORREÇÃO

SLIDE 1 — O ANTIPADRÃO
Eu criava UM driver Playwright persistente, guardava em `st.session_state["busca_driver_ala"]` e reutilizava entre as fases. Parecia eficiente. Era uma bomba-relógio.

SLIDE 2 — POR QUE QUEBRAVA
Streamlit reexecuta o script e pode mudar de thread. Driver criado na thread A + usado na thread B = comportamento indefinido. O bug não aparecia no meu PC porque lá a thread não mudava.

SLIDE 3 — A NOVA ARQUITETURA (padrão v3)
• Zero driver persistente no estado
• Caminho principal: requests + BeautifulSoup (sem browser)
• Quando o site exige JS: Playwright EFÊMERO — nasce, raspa, morre, tudo na mesma thread
• Menos código, menos estado, menos bug

SLIDE 4 — O QUE FICOU
Removi toda a lógica de "preciso criar o driver?" e a passagem do driver entre funções. A função ficou mais curta E mais robusta ao mesmo tempo.

Lição que carrego: estado compartilhado de longa vida é onde os bugs se escondem. Em ambiente que reinicia/troca de thread (como Streamlit), recurso efêmero > recurso persistente.

Stack: Python, Streamlit, Playwright, requests, BeautifulSoup.

Dev que já apanhou de framework reativo: qual foi o bug mais difícil que você teve por causa de estado compartilhado entre reexecuções? 👇

(Link no 1º comentário)

#Python #Streamlit #Playwright #WebScraping #DevBR #CleanCode
