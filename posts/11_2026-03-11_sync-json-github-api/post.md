# Post 11 — Commit: 3d898e5fb7996ed97d3bb368497e52d8ddb27def
**Data:** 2026-03-11
**Score:** Hook: 5/5 | Visual: 4/5 | Técnico: 5/5 | Valor: 5/5 | CTA: 5/5 | **TOTAL: 24/25**

---

O cliente registrava o estoque do dia. O Streamlit Cloud reiniciava à noite. De manhã, os dados tinham SUMIDO.

Esse era o bug que tirava meu sono. E a causa era arquitetural.

💥 A dor:
O Streamlit Cloud roda em container efêmero. Tradução: não existe disco permanente. Tudo que você salva em arquivo vive na RAM do container — e quando ele reinicia (deploy, inatividade, manutenção da plataforma), a memória é zerada.

Meus JSONs de estoque, caixas, metas e usuários simplesmente evaporavam. Imagina explicar pro cliente que o registro de ontem "não existe mais".

🔧 A solução — usar o próprio Git como banco de dados:
Criei o módulo `github_sync.py` (187 linhas) que persiste os JSONs via **GitHub Contents API**. Toda vez que o app salva um dado, ele também faz um PUT do arquivo pro repositório.

Os detalhes que fazem funcionar de verdade:
→ **Controle de SHA**: a Contents API exige o SHA do arquivo atual pra atualizar. Eu cacheio o SHA e, em caso de conflito 409, faço refetch e retento automaticamente.
→ **Thread lock**: um `threading.Lock` evita corrida quando dois saves disparam juntos.
→ **No-op silencioso**: se o token não estiver configurado (rodando local), a função simplesmente não faz nada — sem quebrar nada.
→ Integrei o `push_file()` no auth.py, data_processor.py e na página de estoque, logo após cada save.

✅ O resultado:
O container pode reiniciar quando quiser. Os dados sobrevivem no GitHub e voltam no próximo boot. Persistência grátis, versionada e auditável — cada save vira um commit.

A lição: limitação de plataforma não é beco sem saída. Às vezes a infra que você já tem (um repo Git) vira a solução mais elegante.

Agora o debate que eu QUERO ouvir: usar a GitHub API como camada de persistência é engenhoso ou é gambiarra? Em que ponto você migraria pra um SQLite no S3, um Supabase, um Postgres de verdade? 👇

(trecho do código no 1º comentário 👇)

#Python #Streamlit #GitHubAPI #Arquitetura #BackEnd #CloudEngineering
