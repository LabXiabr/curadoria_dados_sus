# suslabx — recomeçar identificação a partir da PA e APAC nativas

Status: novo percurso; substitui a proposta de importar o inventário INV2. Erlen PID é referência metodológica e repositório histórico, não fonte de IDs, modelos treinados ou rótulos antigos. Não importar nu_usuario, G/S/U históricos nem legado 99. Preservar a Bronze imutável. Não usar microdatasus.

## Ordem obrigatória

1. Medicamentos: PA procedimento de dez dígitos prefixo 06; AM fonte primária.
2. Quimioterapia: 030402–030408; AQ primária.
3. Radioterapia: 030401 e 030409; AR primária.
4. Somente depois ampliar outros grupos e estudar SIH RD, SIH SP e SIM DO.

Todas as linhas PA do grupo entram no denominador; somente PA_DOCORIG P/S com AUTORIZ e PA_CMP válidos são elegíveis ao cruzamento APAC. BPA-C é agregado; BPA-I não é APAC. Somar todos os arquivos físicos a/b/c/d e demais sufixos do mesmo UF/AAMM sem duplicar a mesma fonte. Usar UF e competência de arquivo (metadados); guardar PA_CMP e AP_CMP separadamente, sem confundir faturamento e atendimento. Considerar AM/AQ/AN/AR e demais famílias APAC com AP_AUTORIZ, AP_CNSPCN e AP_CMP nativos. Não usar nu_cnspcn de PA enriquecida em PostgreSQL/Silver.

## Camadas da resolução

- D0: inventário, cobertura oficial e CQ de fontes. Comparar arquivos e totais com manifesto FTP/TabNet; identificar ausência de fonte.
- D1: mesma UF, autorização e AAMM do arquivo, PA_CMP=AP_CMP, referência nativa única. Padrão-ouro operacional condicionado à completude, ausência de conflito e validação da normalização.
- D2: para remanescentes, mesma UF/autorização, arquivos ±3 meses de calendário, PA_CMP/AP_CMP compatíveis; rejeitar conflitos em toda a janela observada. Registrar mês de origem, família, distância, cobertura de janela e regra. Não usar a janela para redefinir relação factual APAC.
- D3: regras de episódios e padrões clínico-temporais; validar agrupamentos por mascaramento de autorizações completas. Identificadores novos opacos, namespaces e aliases estáveis. Nunca usar prefixo legado 99. Não forçar atribuição sem evidência.
- D4: treinar novamente recuperação de candidatos e decisão de vínculo no suslabx, com separação por pessoa, autorização, período e UF; teste temporal/open-set, precisão mínima 99% demonstrada por IC, medir recall, cobertura e falsos positivos. Não reutilizar os modelos ML2A/ML2R reprovados. Incluir nascimento presumido como intervalo/atributo, não data real. Não misturar evidência de fonte com atribuição sintética.

Normalização: preservar AP_CNSPCN bruto. Começar por decimal de 15 caracteres não degenerado; segregar formatos não estritos (incluindo prefixo 99 de fonte, sem chamá-lo de legado). Antes de incorporar tradução histórica de caracteres, auditar correspondência raw→normalizado global, colisões e dados mascarados; não substituir indiscriminadamente caracteres por 5. Bloquear conflitos de referência.

## Primeiro executor e painel

ops/sia-pa-identity-probe.py é diagnóstico, não atribuição. Entrada explícita: /dados/abertos/suslabx/staging/psql_snapshot/sia/200801_ ou Bronze nativa equivalente. Espera caminhos subsistema/uf=UF/competencia=AAAAMM/.../DBC.parquet. Deduplica por chave de origem rejeitando colisões de nome; não usa dados enriquecidos da Silver. Usa DuckDB Python, 1 thread/worker, até 4 workers, memória configurável por worker. Autoteste SQL antes de rodar; read-only em relação aos Parquets. Inspeciona campos por arquivo; rejeita PA sem campos essenciais; conta APAC sem campos nativos. Se não houver inventário oficial homologado, resultados são CANDIDATO_EXATO/CANDIDATO_JANELA, nunca ouro validado. Não cria correspondências individuais. O manifesto usa caminho relativo, tamanho e mtime como impressão operacional, não hash de conteúdo. Executar somente sobre fontes congeladas.

Saídas privadas em state/identity/<run-id>/: manifest.json, plan.tsv, checkpoints UF×competência, qc.json agregado atualizado atomicamente. Retomar com os mesmos argumentos e fontes. O painel autônomo dashboard/identity/index.html carrega localmente qc.json. Indicadores: PA total do grupo, APAC elegíveis, candidatos exatos e ±3, conflitos, sem candidato, cobertura dos meses da fonte primária, blocos PA ausentes. Não confundir candidatos com recuperações confirmadas; atribuições são zero nesta etapa. Implantar como braço do painel suslabx após confirmar webroot e aprovar divulgação agregada. Não alterar Apache default-deny nem expor state/staging/work/logs. Não há publicação automática.

## Após o piloto

Homologar D0, então materializar ponte restrita dim_pessoa_erlen / bridge_pessoa_registro por id_registro_fonte (fonte física versionada e posição estável), preservando o grão PA. Registrar fontes, versão, método e confiança. A dimensão e ponte não terão IDs legados. Validar contagens por UF/competência, cobertura incremental, estabilidade de IDs e ausência de colisões. OMOP PERSON recebe surrogate estável da nova identidade; eventos sem evidência suficiente permanecem disponíveis na Silver, não vinculados arbitrariamente.

A futura vinculação SIH RD → SP deve respeitar o relacionamento AIH e grão de procedimentos; SIM DO exige validação independente e tratamento de cobertura/erro. Não expandir vínculo probabilístico sem evidência de alta confiança.
