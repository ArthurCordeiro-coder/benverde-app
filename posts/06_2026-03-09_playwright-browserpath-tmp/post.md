# Post 6 — Commit: 298a0f300bf4a7c1d985613a1f4e8ffb003527d9
**Data:** 2026-03-09
**Score:** Hook: 5/5 | Visual: 4/5 | Técnico: 5/5 | Valor: 4/5 | CTA: 4/5 | **TOTAL: 22/25**

---

"Read-only file system." Três palavras que destruíram meu deploy. 🔒

Meu app precisa de um navegador (Playwright/Chromium) para raspar preços. Só que ele tenta baixar o Chromium na pasta home do processo — e no Streamlit Cloud essa pasta é SOMENTE LEITURA. O download falhava, o browser não existia, a feature inteira morria em produção. Local: perfeito. Nuvem: 💀

📑 CARROSSEL — O TRUQUE DO /tmp

SLIDE 1 — O PROBLEMA
Container sem filesystem persistente + Playwright querendo escrever onde não pode = browser nunca instala.

SLIDE 2 — A DESCOBERTA
O Playwright respeita a variável de ambiente `PLAYWRIGHT_BROWSERS_PATH`. E todo container Linux tem UMA pasta sempre gravável: `/tmp`.

SLIDE 3 — A ORDEM IMPORTA (o pulo do gato)
```
os.environ.setdefault("PLAYWRIGHT_BROWSERS_PATH", "/tmp/ms-playwright")
```
Isso precisa rodar ANTES de qualquer import do Playwright. Se você importar primeiro e setar depois, já era — ele já decidiu onde procurar. Detalhe que custa horas de depuração.

SLIDE 4 — DOWNLOAD ÚNICO
Envolvi o "playwright install chromium" num `@st.cache_resource`. Assim o Chromium baixa UMA vez por instância, não a cada interação do usuário. Mesmo path no download e no runtime → o browser sempre se encontra.

Lição: rodar em container te obriga a entender o ambiente, não só o código. /tmp, variáveis de ambiente e ordem de import deixaram de ser detalhe e viraram a diferença entre "funciona" e "não sobe".

Stack: Python, Playwright/Chromium, Streamlit Cloud, packages.txt (libs de sistema: libxshmfence1, libglu1-mesa).

DevOps e quem faz deploy em PaaS: qual foi seu maior perrengue com filesystem efêmero ou path read-only em container? 👇

(Link do app no 1º comentário)

#Python #Playwright #Streamlit #DevOps #Containers #DevBR
