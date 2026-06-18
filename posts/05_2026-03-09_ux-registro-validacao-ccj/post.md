# Post 5 — Commit: 9571f8ac2976dd2f5ec09f002cfe116d62cecfc1
**Data:** 2026-03-09
**Score:** Hook: 4/5 | Visual: 4/5 | Técnico: 4/5 | Valor: 5/5 | CTA: 4/5 | **TOTAL: 21/25**

---

A funcionária me ligou: "ative o botão de apagar, eu errei e tive que refazer o dia inteiro." 📞

Esse telefonema vale mais que qualquer requisito de produto. Software de gestão não vive no figma — vive na correria da banca de hortifruti, com pressa e dedo gordo. Esse commit foi 100% sobre ESSA realidade.

📑 CARROSSEL — UX QUE NASCEU DO CHÃO DE LOJA

SLIDE 1 — APAGAR SEM REFAZER TUDO
Adicionei um botão de deletar linha direto nos registros do dia. Errou um lançamento? Apaga aquele, não o turno inteiro.

SLIDE 2 — O BUG SILENCIOSO DO "REMOVER SELECIONADAS"
O botão lia a seleção de um dicionário auxiliar desatualizado. Reescrevi para ler direto do session_state do Streamlit (as próprias checkboxes) e limpar as chaves obsoletas. Agora remove exatamente o que foi marcado.

SLIDE 3 — TRAVA INTELIGENTE
Quando o tipo é "entrada", a coluna Loja trava automática em "Entrada". Menos campo pra preencher = menos erro humano.

SLIDE 4 — VALIDAÇÃO QUE PROTEGE O DADO (Caixas CCJ)
Quebrei as caixas CCJ em 3 sub-categorias: banca, mercadoria e retirada. E criei uma regra: a soma das três NÃO pode passar do total de CCJ. Se passar, o registro é barrado com mensagem clara. Dado impossível nem entra no sistema.

A lição: a melhor feature muitas vezes é remover um atrito ou impedir um erro — não adicionar tela bonita. UX em ferramenta interna é eficiência operacional.

Stack: Python, Streamlit (session_state, st.form, validação no submit).

Quem faz ferramenta interna: vocês validam dado no front, no submit, ou só no backend? Onde fica a melhor barreira contra "dado impossível"? 👇

(Link no 1º comentário)

#Python #Streamlit #UX #ProductThinking #DevBR #FerramentasInternas
