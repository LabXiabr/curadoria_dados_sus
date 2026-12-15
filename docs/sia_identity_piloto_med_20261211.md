# Piloto medicamento — 2026-12-11

Relatório agregado med_piloto_20261210, V1. 128/128 blocos disponíveis; 12 PA ausentes (202609–202611, GO/PR/SC/SP). Escopo local não homologado, 0 IDs atribuídos. Contabilidade das 128 partições: 82313878 registros PA do grupo 06, dos quais 59031455 referência única em formato não estrito, 23281785 APAC sem CNSPCN, 574 conflitos e 64 não APAC. Todos os candidatos decimais estritos rejeitados. O resultado não demonstra ausência de referência para os 59031455.

| UF | PA | Não estrito | Sem CNSPCN | Conflitos |
|---|---:|---:|---:|---:|
| GO | 3891948 | 1129862 | 2761697 | 389 |
| PR | 15856983 | 15856983 | 0 | 0 |
| SC | 6839149 | 6839149 | 0 | 0 |
| SP | 55725798 | 35205461 | 20520088 | 185 |

## Correção V2

A exigência de decimal no valor bruto da V1 foi excessiva. CNSPCN é pseudônimo opaco da fonte. O novo executor ops/sia-pa-identity-probe-v2.py compara valores textuais sem conversão para inteiro, sem importar IDs Erlen nem aplicar tradução destrutiva. Perfil separado por comprimento, tipo Parquet, decimal, zero inicial, caracteres, traduzibilidade pela ETL histórica e prefixo 99 de fonte em revisão (distinto de legado sintético 99). Formatos textuais plausíveis de 15 caracteres são candidatos, não identidades aprovadas. A referência nativa original permanece intacta. Conflitos em qualquer mês observado bloqueiam candidato. PA_CMP/AP_CMP são verificados separadamente da competência de arquivo; candidatos de mesmo arquivo com CMP divergente ficam em revisão. Perfil informa mês exato/janela e presença da família primária. Para não interpretar arquivos faltantes como supressão real, falta conciliar inventário com FTP oficial e validar placeholders, estabilidade da representação, unicidade e coerência longitudinal.

V2 tem run-id próprio; não misturar checkpoints V1. Dois workers de 8GB, um thread por worker; carga incremental por família/mês e min/max no lugar de distinct global por autorização. Autoteste deve passar antes da varredura. Painel aceita V1 e V2. Nenhuma atribuição ou alteração na Bronze. Não publicar relatórios com identificadores individuais. Próxima ação: rodar V2 no mesmo escopo, comparar com V1 e homologar D0/D1 antes de expandir.
