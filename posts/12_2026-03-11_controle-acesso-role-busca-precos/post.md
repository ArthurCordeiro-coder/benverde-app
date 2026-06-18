# Post 12 — Commit: f8bbc5371ddf544c20ff8c454bd5033d52dd37ca
**Data:** 2026-03-11
**Score:** Hook: 4/5 | Visual: 4/5 | Técnico: 4/5 | Valor: 5/5 | CTA: 4/5 | **TOTAL: 21/25**

---

Nem todo usuário do sistema deveria ver tudo. E o admin precisava aprovar cada novo cadastro — mas o painel de aprovações sumia da tela dele.

Controle de acesso parece simples até você ter que implementar de verdade.

🔐 O contexto:
O benverde-app é usado por pessoas com papéis diferentes: quem registra estoque, quem cuida do caixa, e quem só precisa consultar a busca de preços. Dar a todos o painel completo é confuso — e arriscado.

🔧 O que entrou nesse commit:
1️⃣ **Controle por funcionalidade (role)**: adicionei o campo `funcionalidade` no cadastro do usuário, que percorre todo o fluxo — registro, aprovação e login. Com `setdefault("administracao geral")` garanti retrocompatibilidade: usuários antigos não quebram, ganham o papel padrão automaticamente.

2️⃣ **Painel de aprovações sempre visível pro admin**: o bug era que a lista de cadastros pendentes desaparecia da visão do administrador. Corrigido — agora o admin sempre vê quem está esperando aprovação, sem caçar menu.

3️⃣ **Nova página "Busca de Preços" (305 linhas)**: dedicada a quem tem esse papel. Veio completa:
→ UI Liquid Glass com tema claro/escuro alternável (dois dicionários de tema, `_TEMA_DARK` e `_TEMA_LIGHT`)
→ Gráficos Plotly interativos com fundo transparente que respeita o tema
→ Exportação em PDF e PNG (matplotlib no backend "Agg", headless-safe)
→ Destaque visual nas linhas de banana (o produto-chave do negócio)

✅ O valor real:
Cada pessoa vê só o que faz sentido pro seu trabalho. O admin tem controle total sobre quem entra. E quem só consulta preços tem uma página linda e focada, sem ruído.

A lição: controle de acesso bem-feito é invisível pro usuário e tranquilizador pro dono do sistema. Ninguém elogia, mas todo mundo sentiria falta.

Pros que já fizeram autenticação caseira: vocês modelam roles como um campo simples (meu caso) ou já partem pra um RBAC completo com permissões granulares desde o dia 1? Onde está o equilíbrio? 👇

#Python #Streamlit #Autenticação #RBAC #Plotly #SegurançaDeSoftware
