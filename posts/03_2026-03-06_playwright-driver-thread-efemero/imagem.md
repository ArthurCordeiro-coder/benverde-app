# Instruções de Imagem — Post 3
**Commit:** 44b4354169262b3ffcea1ffd022ebaa436b1e13a | 2026-03-06

---

## Screenshots a Capturar do App

1. Screenshot do diff destacando a remoção das linhas `"busca_driver_ala"` do dicionário de init do session_state.
2. Diagrama simples de threads: Thread A cria o driver → Streamlit muda para Thread B → ícone de erro (driver inválido).
3. Diagrama do novo fluxo: requests/BS4 primeiro → "site exige JS?" → Playwright efêmero (nasce → raspa → morre) na mesma thread.
4. Screenshot do comentário no código explicando "O Playwright é thread-bound e o Streamlit muda de thread entre fases".

---

## Prompt para Geração de Imagem com IA

**Estilo sugerido:** Midjourney / DALL-E 3

```
Technical diagram illustrating a thread-binding bug. Two vertical lanes labeled "Thread A" and "Thread B". In Thread A, a browser driver icon is created and chained. An arrow shows Streamlit jumping to Thread B, where the same driver appears cracked with a red error glyph. Below, a separate clean flow: a feather (BeautifulSoup) as primary path, then an ephemeral browser that spawns and vanishes in a puff. Flat vector, dark background, teal and red accents, modern developer infographic, 16:9.
```
