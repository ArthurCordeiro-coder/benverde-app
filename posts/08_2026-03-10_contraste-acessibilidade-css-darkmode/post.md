# Post 8 — Commit: d3a3634cb9447103e64c41f517af3601ef0c642d
**Data:** 2026-03-10
**Score:** Hook: 4/5 | Visual: 4/5 | Técnico: 4/5 | Valor: 4/5 | CTA: 4/5 | **TOTAL: 20/25**

---

"Tá funcionando, mas eu não consigo LER o que digito."

Foi o feedback que recebi de quem usa o benverde-app no dia a dia. E é o tipo de bug que não aparece em nenhum teste automatizado.

👁️ O problema:
No dark mode, os campos de input do sistema estavam com texto cinza-fantasma sobre fundo translúcido. O funcionário registrava entrada de estoque digitando quantidades de banana... e mal enxergava o número que tinha acabado de digitar.

Acessibilidade não é "feature bonita". É a diferença entre um sistema que ajuda e um que atrapalha.

🔧 O detalhe técnico que poucos conhecem:
O Streamlit renderiza componentes via BaseWeb (a lib de UI do Uber). Os inputs ficam dentro de wrappers tipo `div[data-baseweb="input"]`. Estilizar só o `.stNumberInput` não bastava — o texto continuava apagado.

A virada veio com três ajustes cirúrgicos no CSS:

→ `color` + `-webkit-text-fill-color` juntos (o WebKit ignora o `color` sozinho em alguns inputs!)
→ `caret-color` pra o cursor ficar visível ao digitar
→ `font-weight: 600` pra dar peso e contraste real ao texto

E pros radio buttons, forcei `opacity: 1` — eles vinham com transparência herdada que sumia no fundo escuro.

✅ O resultado:
Inputs, number fields e radio buttons legíveis em dark mode, em todas as páginas de Estoque e Caixas. Zero mudança de comportamento, 100% de ganho em usabilidade.

A lição: contraste é design, mas também é respeito por quem usa o seu software 8 horas por dia.

Curiosidade técnica: você sabia que `-webkit-text-fill-color` sobrepõe o `color` em inputs? Quem já caiu nessa armadilha do WebKit? 👇

#CSS #Acessibilidade #Streamlit #UXEngineering #FrontEnd #DarkMode
