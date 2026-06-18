# Post 14 — Commit: 9057a92aac6e8b1c03db2e96c922e72d8653342f
**Data:** 2026-03-11
**Score:** Hook: 5/5 | Visual: 4/5 | Técnico: 5/5 | Valor: 4/5 | CTA: 4/5 | **TOTAL: 22/25**

---

Adicionei UMA coluna nova no sistema. E quebrei o login de todos os usuários que já existiam. 💥

Esse é o pesadelo silencioso de quem evolui um sistema em produção: o dado novo que você inventou hoje não existe nos registros de ontem.

Contexto: o benverde-app precisava de controle de acesso por funcionalidade. Cada usuário passaria a ter um campo `funcionalidade` (ex: só busca de preços, ou administração geral) pra ver só a tela dele.

Fácil? Era só adicionar o campo no cadastro. O problema: dezenas de usuários antigos não tinham esse campo. Qualquer código que lesse `user["funcionalidade"]` ia estourar com `KeyError` no rosto deles.

A correção é pequena, mas é a diferença entre um deploy tranquilo e um suporte às 2h da manhã:

🛡️ No `get_user`, em vez de assumir que o campo existe, eu uso `setdefault("funcionalidade", "administracao geral")`. Usuário legado lê o sistema como se sempre tivesse tido o campo.

🔄 No fluxo de aprovação, o valor é herdado com `.get(..., "administracao geral")` como fallback.

➕ E o registro passou a aceitar a funcionalidade como parâmetro com valor padrão, sem quebrar nenhuma chamada antiga.

A regra que levo pra vida: toda migração de schema precisa de uma resposta pra "e os dados que já existem?". Default seguro > campo obrigatório.

Como vocês lidam com retrocompatibilidade de dados: default no código, migration que preenche tudo, ou versionamento de schema? 👇

#Python #BackEnd #Database #SoftwareEngineering #BoasPraticas
