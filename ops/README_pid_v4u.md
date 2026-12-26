# V4U – consolidação AM GO/SP

Escopo exclusivamente experimental. A execução não atribui PID, não
altera os Parquets anteriores nem acessa PostgreSQL. A reserva 90–99 é
inventariada por contagens e excluída dos novos candidatos de
desenvolvimento. O inventário não basta para certificar independência;
nenhum resultado será rotulado como homologado.

## Frentes

1. Reproduzir os seletores V4T publicados com os modelos e escores
   congelados, registrar os candidatos a reserva estrita e sua
   suficiência por janela/estrato. Apenas contagens, sem abrir
   a reserva. Não somar janelas que podem conter a mesma pessoa.
2. Reavaliar a V4S, usando seus Parquets e escores SVD; o replay
   do seletor V4L recupera o ref privado necessário para comparar
   VETO exatamente. Os erros removidos e vínculos corretos
   sacrificados são contabilizados separadamente.
3. Três rejectores HGB em composição com dez escores congelados,
   ponderação reforçada dos desconhecidos naturais/mascarados,
   cinco folds agrupados; seleção somente OOF. A avaliação não é
   totalmente aninhada e os resultados continuam DEV. Novos alvos
   de 0–89 são pré-selecionados sem repetir pessoas já avaliadas,
   com blocos mistos para reduzir leituras do dicionário; o
   bloqueio de 90–99 altera o dicionário, portanto EXPANDED_DEV
   não deve ser misturado à V4S.
4. Agrupar episódios com restrições de sexo, território, CNES,
   compatibilidade etária, medicamento, CID, tempo e complete-link.
   Amostra de células completas da população CNS auditada não
   reservada; exclui células grandes e registros sem atributos
   de bloqueio. Não representa toda a população sem CNS. Relatar
   precisão e recall de pares, pureza, fragmentação, B-cubed.
5. Contagens por PCDT proxy CID, por cenário e por política;
   métricas estratificadas e limites simultâneos, sem liberação
   automática de coorte. AQ/AR não avaliados.

## Execução

O lançador usa 10 threads ML, uma SQL, 22 GB DuckDB, 26 GiB RSS
e NVMe temporário com reserva de 120 GB. Orçamento **por invocação**
100 minutos GO e 420 SP por padrão; pode ser aumentado no restart
usando V4U_GO_MIN e V4U_SP_MIN. O resto dos parâmetros é congelado
no manifesto. É limite cooperativo entre blocos/folds, não cronômetro
rígido. O tamanho efetivo dependerá de elegibilidade e tempo.
Reexecute o mesmo lançador para retomar. Não execute em concorrência
com V4S/T/U. O script exige as mesmas versões e arquivos locais dos
runs anteriores.

## Artefatos

- status.json, metricas.tsv, seletores.tsv, pcdt.tsv, trajetorias.tsv;
- amostragem.tsv, reserva.tsv, veto.tsv, ranking.tsv, execucoes.tsv,
  politicas.json, manifesto público e resumo.
- O pacote agrega GO/SP com os caminhos preservados, até 9,5 MB
  comprimidos; quando necessário, resumir TSVs, priorizar linhas
  pooled e estratos com maior denominador. EXPORT_MANIFEST.json
  registra hashes, tamanho e cobertura; TSVs completos ficam no servidor.
- Nunca copiar private/, joblib, referências individuais, credenciais
  ou dados clínicos do servidor. O arquivo tar é agregado para análise
  da metodologia, não para reexecutar o linkage fora da bureta.

Execução sintética local verificou stack, cinco folds, retomada,
VETO, fragmentação e exportação. Não houve execução sobre os dados
da bureta nesta etapa. Os testes DuckDB e de compatibilidade com
os Parquets locais ocorrem durante a inicialização/execução real.
