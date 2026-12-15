# MED_TRAJ V2 — GO e SP

## Motivação

MED_TRAJ V1 (med_traj_20261211, commit ad83e233) completou 234 checkpoints, 12.808.506 pares, 1.551.930 pares de treino, 44 atributos. Aprovou experimentalmente ML em PR/SC, não em GO/SP. Nenhum PID atribuído.

| UF | CAL episódios | TEST episódios | ML precisão TEST | Recall conhecidos | IC95% inferior grupos corretos | IC95% superior sem âncora aceitos |
|---|---:|---:|---:|---:|---:|---:|
| GO | 193 | 557 | 99,095% | 72,039% | 94,276% | 4,497% |
| SP | 20000 | 20000 | 99,130% | 48,697% | 98,854% | 1,115% |

V1 classificou 807.210 episódios/2.761.697 registros GO e 5.875.899 episódios/20.510.225 registros SP como SEM_REFERENCIA. A supressão exata em GO se concentrou a partir de 202411. Em SP, diminuiu particularmente a partir de 202509. Não diminuir os critérios de aprovação.

## Implementação

`ops/suslabx_med_trajetoria_v2.py` (commit 4351ff1d4323a38fe66225cb8912c5148178903c, blob c1fb3d03d61eb51a7979dd5259fa9a7dfd29f8e8). Reaproveita SQL de consolidação, 44 atributos, blocagem, perfil e métricas da V1, com alterações explícitas. Exige 208 blocos PA/AM observados em GO/SP 201801–202608 e run V1 completo para a triagem REAL. Não presume completude FTP oficial. Nenhum ID histórico Erlen, modelo antigo ou legado 99 importado. Falta validar a disponibilidade do histórico no servidor.

Referência para aprendizado: AM no mesmo mês de arquivo, mesma autorização, PA_CMP=AP_CMP; demais APAC do mês participam da detecção de conflito. Valor textual de 15 caracteres, alfabeto permitido por registro (incluindo DEL), sem substituição ou conversão destrutiva; mesmo namespace de hash de fonte da MED_BASE. Não usar +/-3 meses futuros para formar âncoras de treinamento. O processamento REAL exige a interseção de SEM_REFERENCIA da V1 (que já examinou a janela) e a nova triagem. O snapshot contemporâneo não representa versões históricas efetivamente disponíveis à época: avaliação pseudo-prospectiva pela competência de arquivo.

Cada período de âncoras usa 36 meses de dados e auditoria própria nos dois estados. Períodos-alvo são consolidados separadamente e não admitem autorizações iniciadas antes do período (dentro da janela de 201801 em diante). Auditoria dos rótulos-alvo restrita ao seu período. Não é prova externa de identidade. Os perfis de âncora não usam informação posterior ao corte. As autorizações podem estar censuradas no fim da janela. Divisão por hash do token-alvo: FIT 0–39; GATE 40–59; CAL 60–79; TEST/LATE 80–99. Os dicionários históricos incluem concorrentes de outros subconjuntos, sem expor token ou autorização como atributo; portanto a separação é dos alvos supervisionados, não de todos os concorrentes negativos. Mascarar 20% dos tokens-alvo com âncora, além da ausência natural, para simular open-set.

| Split | Corte âncora | Alvos |
|---|---|---|
| FIT_A | 202012 | 202101–202106 |
| FIT_B | 202112 | 202201–202206 |
| GATE/CAL | 202306 | 202307–202312 |
| GATE_GAP/CAL_GAP | 202206 | 202307–202312 |
| TEST GO | 202312 | 202401–202410 |
| TEST_GAP GO | 202212 | 202401–202410 |
| TEST SP | 202412 | 202501–202508 |
| TEST_GAP SP | 202312 | 202501–202508 |
| LATE/REAL GO | 202410 | 202411–202608 |
| LATE/REAL SP | 202508 | 202509–202608 |

Classificador HistGradientBoosting por UF treinado em FIT_A/B. Rejeitor por UF aprende sobre primeiro candidato, pontuação, margem e seus 44 atributos em GATE/GATE_GAP. CAL escolhe limiar e vencedor entre regra, ranking e rejeitor. Exigir no mínimo 400 grupos aceitos e 400 grupos sem âncora, IC95% Wilson inferior de grupos integralmente corretos >= 99%, IC95% superior de grupos sem âncora aceitos <= 1%, precisão por episódio >= 99%. CAL e CAL_GAP precisam passar. Limiar congelado, sem troca pelo TEST. Aprovação histórica requer TEST e TEST_GAP; aprovação recente requer também LATE. Insuficiência de evidência tardia impede aprovação recente, não implica baixa precisão real. Scores são escores de decisão, não probabilidades calibradas de identidade. Nenhuma atribuição automática.

## Execução e limites

2 workers de 8 GB, um thread por conexão, retomada OOM serial 16 GB. 921 checkpoints esperados para 16 períodos, 16 shards de episódio e 8 de auditoria. Manifesto inclui estatísticas dos arquivos, hash do código, parâmetros, versões das bibliotecas; não inclui hash integral dos Parquets. Falha se faltar bloco PA/AM. Autoteste V1 e novo fixture nativo antes de varrer a fonte; validação integral no DuckDB do bureta ainda pendente. Limites padrão de 30 mil episódios por UF/split supervisionado, 40 mil REAL por UF, frequência máxima de chave 128 e 96 candidatos; estes limites não alteram os critérios de aprovação. Não extrapolar os resultados amostrais sem estimar incerteza e representatividade.

Resultados agregados em reports/; Parquets e scores individualizados apenas em state/identity/<run>/private. Não publicar tokens, autorizações ou arquivos clínicos. Enriquecimento formal CNES/SIGTAP/território e agrupamento entre pessoas totalmente sem âncora ainda pendentes.
