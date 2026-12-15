# MED_TRAJ V3 — GO/SP, 2026-12-15

## Motivação

V2 finalizada, 208 competências (201801–202608), 921 checkpoints; 48.179.911 pares. Nenhuma aprovação integral ou PID atribuído. Nos conjuntos TEST, a referência correta esteve entre os candidatos retidos em 18.476/18.807 episódios conhecidos GO (98,24%) e 18.230/19.535 SP (93,32%). Em REAL, 29.766/40.000 GO e 28.244/40.000 SP tinham mais de 96 candidatos. ML_GATE perdeu recuperação em TEST_GAP. Fonte: relatórios agregados do run med_traj_v2_go_sp_20261213. V3 não reduz os critérios de aprovação.

## Executor congelado

`ops/suslabx_med_trajetoria_v3.py`, commit 0f3cb5717bf00d31174e95f8dcf293b9a12608cb, blob ca5bfbf5eb9051f24a8b7b042093a36f80ed986d. Importa o módulo V2 de commit 4351ff1d4323a38fe66225cb8912c5148178903c (blob c1fb3d03d61eb51a7979dd5259fa9a7dfd29f8e8). Run padrão med_traj_v3_go_sp_20261215. Código e parâmetros imutáveis no manifesto. Não reexecuta consolidação mensal, episódios ou auditorias. Valida metadados, digest dos checkpoints e tamanho/mtime dos arquivos de origem antes do processamento, antes do teste e ao final. Não calcula hashes integrais dos Parquets. 16 períodos reaproveitados, 68 novos checkpoints. Sem modificações nas fontes; sem atribuição automática.

## Reserva do teste

Extrai localmente os tokens-alvo não nulos de todos os 16 arquivos targets da V1 e 20 da V2, incluindo as avaliações anteriores. Em TEST (GO 202401–202410; SP 202501–202508) e LATE (GO 202411–202608; SP 202509–202608), amostra determinística por token entre as referências coerentes não utilizadas como alvo rotulado anteriormente. Limite de 16 mil tokens por UF/período, até 2 episódios por token. TEST e TEST_GAP usam exatamente a mesma amostra. TEST e LATE podem compartilhar pessoas. Reserva antes de qualquer treinamento; exclui união dos tokens reservados de todos os alvos e dicionários de candidatos de desenvolvimento. Verifica anti-join com V1/V2 e disjunção exata dos alvos FIT, GATE, CAL e reserva. Não é validação externa: mesma fonte e períodos, e o conjunto residual pode diferir da população completa (por exemplo, menor frequência de episódios). Pessoas anteriormente presentes apenas como concorrentes históricos podem estar na reserva. Não usa a performance observada anteriormente para mudar a amostra.

FIT: alvos 202101–202106, 202201–202206 e 202307–202312; inclui histórico defasado para B e C, até 18 meses de defasagem de corte em C_LONG. GATE/CAL: outros alvos de 202307–202312. GATE incorpora cenários normal, GAP e LONG; CAL normal e GAP. Divisão de desenvolvimento por hash do token, FIT 0–49, GATE 50–69, CAL 70–99. Mascaramento de 20% dos tokens-alvo na busca, além dos naturalmente sem âncora. REAL reutiliza os mesmos EIDs amostrados pela V2, sem rótulo verdadeiro.

## Engenharia de atributos e candidatos

Mantém as cinco rotas de blocagem anteriores; acrescenta oito combinações clínicas (município ou CNES com regime/dose, município/CNES com medicamento e CID, fluxo com CID, regime com padrão de quantidade). Frequência máxima por chave ampla 48, composta 64. Prefiltro fixo de compatibilidade do intervalo estimado de nascimento (distância <= 6 meses), seguido de três níveis de especificidade; conserva o primeiro nível não vazio. Não implica prova de unicidade no universo real. Mede presença da referência antes do filtro, depois e após retenção. Mantém o teto de 96 candidatos e rejeita listas truncadas. A seleção pode reduzir recall e deve ser avaliada empiricamente; não considerar o candidato correto excluído pelo filtro como acerto.

44 atributos V2 + 34 atributos V3: especificidade e tamanho da busca, semelhanças com o último episódio, últimas quatro autorizações, recência de tratamentos concordantes, intervalos de renovação, duração, quantidade aprovada, peso/altura, mudanças de regime, prefixo de seis dígitos do código SIGTAP e categoria CID-10 de três caracteres. Os prefixos não são classes ATC ou dimensões oficiais enriquecidas. Quantidade aprovada não equivale à posologia individual. Não inclui nova integração de dimensões CNES, SIGTAP ou território; nem sequenciamento mensal completo.

Um HistGradientBoosting por UF com todos os pares positivos, priorização de até seis negativos difíceis por episódio mais amostra aleatória, limite de 260 mil negativos por cenário; maior peso para intervalos de mais de 12 meses. Rejeitor por UF usa score, margem, concorrência e atributos do melhor candidato (83 atributos), treinado em GATE/GATE_GAP/GATE_LONG com ponderação por token. Comparador determinístico mantém exigência de três rotas amplas, além das regras anteriores, mas opera na nova blocagem. Scores não representam probabilidades calibradas de identidade.

## Regra de aprovação

CAL e CAL_GAP devem passar: >=400 grupos aceitos, >=400 grupos sem âncora, limite inferior Wilson IC95% de grupos integralmente corretos >=99%, limite superior de grupos sem âncora erroneamente aceitos <=1%, precisão por episódio >=99%. Entre os métodos que passam, escolhe o de maior número de acertos nas duas calibrações, sem consultar TEST. Congela método/limiar/margem em checkpoint freeze. Só depois gera pares e pontua TEST, TEST_GAP, LATE e REAL. Aprovação histórica requer TEST e TEST_GAP; recente requer também LATE. Se não houver método aprovado em CAL, todos os resultados são diagnósticos. Relatórios por tipo de desconhecido e intervalo observado do melhor candidato são diagnósticos, não novas regras de seleção. GO LATE pode continuar sem potência estatística; não substituir por amostra já examinada ou flexibilizar IC. Nenhum PID atribuído.

## Operação

`--plan-only` verifica os insumos e calcula os checkpoints. `--self-test` executa o fixture sintético da nova blocagem e dos atributos. 2 workers, 8 GB por conexão, retry serial 16 GB em OOM DuckDB. Treinamento e pontuação sequenciais. Autoteste SQL e execução no servidor ainda não verificados no momento do commit. Apenas reports/ e log devem ser compartilhados; os Parquets intermediários e os modelos ficam privados.
