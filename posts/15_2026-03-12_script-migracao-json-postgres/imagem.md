# Instruções de Imagem — Post 15
**Commit:** 80b0837ff6a28a14ffe9708314d292c8ea306570 | 2026-03-12

---

## Screenshots a Capturar do App

1. Print do terminal rodando o script com os logs `[OK] Migrado: users.json -> tabela 'users' (N registros)`.
2. Print do dicionário `ARQUIVOS_JSON` (mapa tabela → arquivo) — **com credenciais ocultas/borradas**.
3. Print do console do Neon DB mostrando as tabelas criadas após a migração.
4. Diagrama "Antes (pasta de .json) → Script → Depois (tabelas no PostgreSQL)".

> ⚠️ **ATENÇÃO DE SEGURANÇA:** O arquivo `migrar_json_para_postgres.py` contém credenciais reais do Neon DB hardcoded no histórico do Git (commit 80b0837). Rotacione/revogue a senha no painel do Neon imediatamente e remova o segredo do histórico do repositório antes de publicar qualquer screenshot desse arquivo.

---

## Prompt para Geração de Imagem com IA

**Estilo sugerido:** Midjourney / DALL-E 3

```
A clean technical diagram illustrating data migration: on the left a folder icon overflowing with messy JSON file icons, a central glowing Python script gear pipeline labeled "type inference", flowing into the right side showing organized PostgreSQL database tables with a cloud badge. Emerald-green and dark-navy palette, isometric flat illustration, subtle grid background, professional developer style, 16:9.
```
