# Post 10 — Commit: 067ecfa7e86eb8a9d9495c2415760c57d44d1f90
**Data:** 2026-03-10
**Score:** Hook: 4/5 | Visual: 5/5 | Técnico: 4/5 | Valor: 4/5 | CTA: 4/5 | **TOTAL: 21/25**

---

Minha home era um vidro fosco elegante. Minhas páginas internas pareciam um formulário de 2010.

A inconsistência visual matava a credibilidade do sistema inteiro.

🎨 O problema:
Cada página do benverde-app tinha nascido em um momento diferente. A home já tinha o glass-morphism (aquele efeito de vidro translúcido com blur). Mas as páginas de Registro de Estoque e Caixas ainda usavam cards brancos, headers laranja sólidos e variáveis de cor hardcoded espalhadas no CSS.

Era como entrar numa loja linda e ir pro estoque nos fundos. Quebrava a experiência.

🔧 A solução — um Design System de verdade:
Em vez de copiar/colar CSS de página em página (o caminho do inferno), centralizei tudo em CSS variables no `:root`:

→ `--app-bg`: o gradiente radial verde profundo (#1a4731 → #060e09)
→ `--glass-bg` / `--glass-border`: a receita do vidro translúcido
→ `--texto` / `--texto-suave`: hierarquia de texto consistente
→ `--warning` / `--danger`: cores semânticas pros botões NF-e e Salvar

Com `backdrop-filter: blur(14px)` nos headers e painéis, toda página ganhou o mesmo DNA visual. Trocar uma cor agora é editar UMA linha — não 40.

✅ O resultado:
- Estoque, Caixas e Home agora falam a mesma língua visual
- Dark mode robusto, porque o texto sempre referencia a variável certa
- Manutenção do CSS de horas pra minutos
- Bônus: adicionei testes no data_pipeline pra garantir que o refactor não quebrou a lógica

A lição: design system não é luxo de empresa grande. É a diferença entre um produto e uma colcha de retalhos.

Pergunta pros front-devs: CSS variables puras (meu caso) ou vocês já pulariam direto pra Tailwind/styled-components num projeto Streamlit? 👇

#FrontEnd #CSS #DesignSystem #Streamlit #UIUX #GlassMorphism
