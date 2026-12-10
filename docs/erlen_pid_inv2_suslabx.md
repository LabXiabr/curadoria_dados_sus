# suslabx — contrato proposto de integração Erlen PID INV2

Status: preparação, sem exportação ou implantação. Nome canônico do projeto: suslabx (dados.labx.ia.br); não utilizar suslake em novas estruturas. Preservar referências históricas e não renomear caminhos existentes sem inventário.

## Snapshot de origem

Erlen PID ouro_20261130_n2/inv2, competências 200801–202611, 566.340.445 registros e 17.338.167 identificadores distintos, zero nulos. São registros de coortes SABEIS, não a população inteira do SUS, e podem existir eventos representados em várias coortes. Classe de referência CNS (original/C/M): 561.239.183 registros; sintéticos G/S/U e legado 99: 5.100.887; OUTRO: 375. ML2A e ML2R não autorizaram novas imputações.

## Camadas e contrato

- Raw e bronze: preservar fonte original e AP_CNSPCN quando existente; não substituir pelo PID.
- Silver restrita: dimensão de usuário, ponte usuário–coorte, ponte de identificadores históricos, atributos de nascimento presumido e proveniência. Origem PostgreSQL: esquema ei_ouro_20261130_n2_inv2; tb_usuario_sus, tr_usuario_sus_coorte, tr_usuario_sus_identificador, mensal_coorte, vw_usuario_sus_nascimento_ouro. Extrair com snapshot consistente, Parquet, catálogo e SHA-256; usar DuckDB para validação.
- Gold restrita: OMOP PERSON e eventos vinculados por chave estável, sem converter sintéticos em CNS. Criar registro persistente de correspondência da chave (classe, nu_usuario) para person_id bigint; não usar row_number recalculado. Tratar mudanças posteriores mediante tabela de aliases, sem perder proveniência.
- Gold aberta: exclusivamente agregados aprovados após controle de divulgação; não disponibilizar IDs pseudonimizados, trajetórias individuais ou crosswalk no índice HTTP público.

## Critérios de aceite

1. Reconciliar 566340445 registros e 17338167 chaves no snapshot e conferir zero nulos e 375 OUTRO; não contar linhas de coortes como eventos únicos sem deduplicação documentada.
2. Validar cardinalidade das pontes, unicidade da chave e preservação das contagens por subsistema e competência.
3. Manter original/C/M/G/S/U/99/OUTRO, origem e execução da atribuição, confiança quando validada e flag de janela incompleta.
4. Nascimento presumido não é data observada; guardar intervalo, método e conflito. Na OMOP não inventar dia/mês ou atribuir ano sem evidência.
5. Exportar atomicamente para área privada com manifesto de esquema, versões de ferramentas, fonte, hash, contagens, critérios de acesso e execução; testar leitura DuckDB antes de promover.
6. Realizar conferência AUTORIZ por subsistema; o inventário não mede diretamente a ausência do AP_CNSPCN original. Não alterar produção Erlen no processo de integração.
7. Planejar atualização incremental e versionamento de IDs; não extrapolar desempenho dos pilotos a todas as UF.

Caminhos físicos, URLs de objetos, credenciais e políticas de acesso serão verificados na implantação; este documento não afirma que arquivos Parquet já existem. Referência metodológica: repositório privado LabXiabr/erlen_pid, ciclo INV2 2026-12-09. Nenhuma informação individual integra este documento público.
