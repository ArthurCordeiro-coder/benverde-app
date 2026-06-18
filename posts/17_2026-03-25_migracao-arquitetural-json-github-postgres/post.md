# Post 17 — Commit: 7ac4cd132cd54fd31f2feda1942681bbe1682ce3
**Data:** 2026-03-25
**Score:** Hook: 5/5 | Visual: 5/5 | Técnico: 5/5 | Valor: 5/5 | CTA: 4/5 | **TOTAL: 24/25**

---

Confissão: durante meses, meu banco de dados de produção foi... o GitHub. 😳

Cada usuário cadastrado, cada caixa registrada, cada cache — tudo virava arquivo .json e era empurrado pro repositório via commit automático. Funcionou no MVP. Mas era uma bomba-relógio:

🔴 Dois registros ao mesmo tempo = um sobrescrevia o outro.
🔴 Zero garantia transacional.
🔴 Senha hash e dado de negócio versionados num repo Git.

Esse commit foi a cirurgia: 722 linhas trocando a persistência inteira de JSON-no-GitHub por PostgreSQL na Neon.

🎬 ROTEIRO DE VÍDEO — 50s

[0-8s] Tela: pasta cheia de .json + um "git push" toda vez que alguém salva.
Narração: "Esse era meu banco de dados. Sim, eu sei."

[8-20s] Mostro o `auth.py` ANTES: funções `_load_json` / `_save_json` lendo arquivo e dando push no GitHub.
Narração: "Login lia um arquivo. Salvar usuário fazia um commit. Concorrência? Não existia."

[20-35s] Corte pro `db.py` NOVO: módulo central com `get_connection()` (context manager com commit/rollback), pool de config lido de `st.secrets`, e `_ensure_tables()` criando o schema sozinho no primeiro boot.
Narração: "Centralizei tudo num módulo. Conexão segura, transação com rollback, e o schema se cria sozinho."

[35-45s] `auth.py` DEPOIS: o mesmo `carregar_users` agora roda um `SELECT`; salvar roda `INSERT` dentro de transação. Estoque e caixas idem.
Narração: "Mesma interface por fora. Por dentro, SQL real."

[45-50s] Tela final: app rodando no Streamlit Cloud, dados persistentes.
Narração: "De arquivo no Git pra banco na nuvem. Agora sim dá pra escalar."

A lição: dá pra começar simples (JSON serviu MUITO no início), mas saiba a hora de pagar a dívida técnica antes que ela cobre juros com perda de dados.

Você já usou algo "errado" como banco no MVP (planilha, JSON, arquivo de texto)? Conta aí o seu crime. 👇

#Python #PostgreSQL #NeonDB #Streamlit #Arquitetura #DívidaTécnica #BackEnd
