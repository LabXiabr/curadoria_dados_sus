# MED_BASE — evidências e observações para aprendizado supervisionado

V2 concluída: 128/128 blocos disponíveis, 82.313.878 registros PA 06, 15.341.792 candidatos exatos, 152.616 na janela, 43.537.043 formatos em revisão, 23.281.785 APAC sem CNSPCN, 574 conflitos, 4 exatos de arquivo com CMP divergente, 64 não APAC. Total de referências únicas de 15 caracteres: 59.031.455. Delas, 15.494.412 traduzíveis pela regra histórica, 43.536.500 com caracteres de controle/espaço/substituição, 543 repetidas. Os candidatos são hipóteses, não ouro homologado. Escopo 202401–202608 observado, 12 PA ausentes (202609–202611), 1.286 arquivos inventariados. Fonte primária AM para todos os candidatos exatos e janela.

A ETL PostgreSQL histórica usa dbview e iconv CP861→UTF-8, além de substituições textuais. O diagnóstico agregado não prova se os caracteres são legítimos ou resultado da ETL. MED_BASE informa codepoints individuais com contagem de tokens distintos por bloco e de linhas PA que contêm o caractere. As contagens por codepoint não são aditivas. Não liberar automaticamente controles Unicode nem substituir por dígitos. Comparar amostras de DBF original, sem divulgar valores; validar estabilidade e colisões globais antes de promover referências.

## Execução
ops/sia-pa-med-base.py, sobre as mesmas fontes e V2 já concluída. Novo run-id, 2 workers, 8 GB cada, autoteste com Parquet sintético. Confere igualdade do inventário e de todas as contagens V2 em cada bloco. Sem escrita na origem. Checkpoints por UF/competência e diretório atômico. A conferência de integridade usa contagens e tamanho, não hash integral dos Parquets.

## Saídas privadas
Em state/identity/<run-id>/private/<UF_AAAAMM>/:
- referencias.parquet: chave PA_DOCORIG + AUTORIZ + PA_CMP no bloco, n_PA, situação, temporalidade, formato, ref_fonte (SHA-256 namespaceado do pseudônimo textual comparado), candidato D1/D2 ou quarentena. ref_fonte não é CNS, nem person_id, nem anonimização; não publicar.
- evidencias.parquet: subsistema, competência de arquivo em índice mensal, AP_CMP, autorização e token de origem observado. Preserva conflitos e nulos; evidências da janela podem repetir entre blocos.
- eventos_pa.parquet: observações PA do grupo, uma por linha física; diagnóstico completo disponível, sexo, idade, raça/cor, município, CNES, gestor, CBO, procedimento, quantidades e valores, demais campos selecionados. Identificação técnica arquivo/linha restrita à versão de snapshot congelada.
- eventos_apac.parquet: registros AM da competência do arquivo e autorizações elegíveis, sem multiplicar PA; inclui início/fim de APAC, peso, altura, transplante e gestação quando disponíveis.
- complete.json: metadados de checkpoint.

Não importar identificadores Erlen, legado 99, ou modelos anteriores. Dados clínicos, autorizações, hashes e pontes são privados; exportar apenas qc.json, plan.tsv e log agregado para análise restrita. Não tar a pasta private. Campos opcionais ausentes ficam nulos e são inventariados.

## Próximo passo
Após conferir codepoints e consistência longitudinal, promover somente referências homologadas e construir níveis registro → autorização/episódio → trajetória. Acrescentar dimensões temporais SIGTAP (medicamento/apresentação), CNES e território, estimar fluxos observados e padrões de renovação. Separar rótulos da evidência de entrada: mascarar autorizações inteiras e, em teste open-set, pessoas inteiras. Calibrar precisão e recall e validar agrupamentos; não permitir vazamento de rótulos por referência, ID ou autorização entre FIT/TEST. MED_BASE não treina modelos, não cria PID final e não implica homologação de fontes FTP.
