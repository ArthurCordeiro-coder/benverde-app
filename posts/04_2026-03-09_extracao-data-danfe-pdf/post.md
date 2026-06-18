# Post 4 — Commit: e9c3ce68642ef8f843245ffd502c0551398c81af
**Data:** 2026-03-09
**Score:** Hook: 5/5 | Visual: 4/5 | Técnico: 4/5 | Valor: 5/5 | CTA: 4/5 | **TOTAL: 22/25**

---

Meu sistema confiava no nome do arquivo para saber a data da nota. Erro de novato. 📅

Funcionários renomeiam PDF. Sistema de origem exporta com data errada. WhatsApp baixa como "documento-2.pdf". E aí o meu controle de estoque registrava a entrada de mercadoria no dia errado — bagunçando relatório e metas.

🎬 ROTEIRO (vídeo de 35s):

[0-12s] Mostro um PDF de DANFE (nota fiscal) salvo com nome aleatório. Pergunta na tela: "qual a data real dessa entrada?". O nome do arquivo não ajuda.

[12-25s] Corte pro código. A virada: parar de adivinhar pelo nome e LER a data de dentro do documento. Criei uma função que abre o PDF e usa um regex para achar o campo oficial "DATA DA SAÍDA" do DANFE, capturando o DD/MM/AAAA logo após o rótulo.

[25-35s] E o detalhe que dá tranquilidade: se a nota não tiver o campo (PDF estranho, layout diferente), o sistema NÃO quebra — ele cai de volta no método antigo (data pelo nome do arquivo). Fonte confiável primeiro, fallback elegante depois.

Por que isso importa: dado de entrada confiável é a base de TUDO. Um relatório de estoque só vale se a data estiver certa. Resolvi na fonte, não no remendo.

Stack: Python, pdfplumber (extração de texto do PDF), regex, Streamlit.

Pergunta pro pessoal que processa documento: vocês confiam mais no conteúdo do arquivo ou nos metadados/nome? Já se queimaram confiando no nome? 👇

(Link do projeto no 1º comentário)

#Python #regex #pdfplumber #DataEngineering #Streamlit #DevBR
