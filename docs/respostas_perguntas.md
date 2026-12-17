# Perguntas para fixar — respostas

Tente responder sozinho antes de ler. Respostas curtas, no nível que a prova cobra.

## Domínio 1 — Plataforma e compute

**O que é o transaction log (`_delta_log`)?**
É a pasta, ao lado dos arquivos Parquet, com um JSON por commit (e checkpoints Parquet periódicos).
Cada commit lista os arquivos adicionados e removidos e as métricas da operação. Ele é a fonte da
verdade da tabela: dá ACID (escritas atômicas, leitores sempre veem uma versão consistente),
histórico (`DESCRIBE HISTORY`) e time travel.

**Diferença entre time travel e `RESTORE`?**
Time travel (`VERSION AS OF` / `TIMESTAMP AS OF`) só **lê** uma versão antiga e não muda a tabela.
`RESTORE` **grava um commit novo** que devolve a tabela ao estado de uma versão anterior. O histórico
continua todo lá (o RESTORE vira mais uma versão). Os dois dependem de os arquivos antigos ainda
existirem (não removidos por `VACUUM`).

**Por que o namespace tem três níveis?**
`catálogo.schema.objeto`. O catálogo é a camada a mais do Unity Catalog: separa ambientes
(dev/prod), unidades de negócio ou domínios dentro do mesmo metastore, e é o topo da herança de
permissões (um GRANT no catálogo desce para schemas e tabelas).

**Job noturno de ETL: all-purpose ou job compute?**
Job compute (ou serverless para jobs). O DBU é mais barato, o cluster nasce e morre com a execução
e fica isolado de outros usuários. All-purpose é para desenvolvimento interativo.

**O que muda no custo com o auto-termination?**
O cluster all-purpose desliga sozinho depois de N minutos ocioso, então você deixa de pagar por
tempo parado. Job compute já termina no fim do job; serverless não tem esse ajuste.

## Domínio 2 — Ingestão

**Por que a tabela pode ser criada sem colunas (COPY INTO)?**
Com `FORMAT_OPTIONS ('mergeSchema' = 'true')` e `COPY_OPTIONS ('mergeSchema' = 'true')`, o
`COPY INTO` infere o schema dos arquivos e o aplica na tabela vazia na primeira carga (e evolui
nas seguintes).

**Quando COPY INTO deixa de ser a melhor escolha?**
Quando há muitos arquivos (milhões) ou chegada contínua, quando você quer streaming ou quando o
schema muda com frequência e você precisa de opções como `rescue`. Aí é Auto Loader, que escala
melhor (file notification, schema location, modos de evolução).

## Domínio 3 — Transformação

**O que acontece em cada modo de violação?**
* `EXPECT (...)` sem `ON VIOLATION` (warn): **mantém** a linha e registra a violação nas métricas.
* `ON VIOLATION DROP ROW`: **descarta** a linha inválida e registra a métrica.
* `ON VIOLATION FAIL UPDATE`: **falha** a atualização do pipeline na primeira linha inválida (o
  fluxo não grava nada daquela atualização).

**Por que agregação completa fica melhor em materialized view do que em streaming table?**
A streaming table processa cada linha uma vez, em append: ela não reprocessa linhas antigas,
então um total por mês ficaria errado quando chegam dados novos para meses já agregados (ou
precisaria de watermark e estado). A materialized view recalcula o resultado (incrementalmente
quando possível) e fica sempre correta em relação à origem.

## Domínio 4 — Lakeflow Jobs

**Retry vs timeout?**
Retry é **quantas vezes tentar de novo** depois de uma falha (com intervalo mínimo entre tentativas).
Timeout é a **duração máxima** de uma task: passou do limite, ela é interrompida com status
*Timed Out* (e só tenta de novo se "retry on timeout" estiver ligado).

**Por que gatilho baseado em dados evita jobs vazios?**
Chegada de arquivo e atualização de tabela só disparam quando existe dado novo. Um cron roda no
horário mesmo sem nada para processar e gasta compute à toa (ou roda antes de o dado chegar).

## Domínio 5 — CI/CD

**`mode: development` vs `mode: production`?**
* development: prefixa os recursos com `[dev <usuário>]`, pausa agendamentos e gatilhos, liga o
  modo development dos pipelines e deixa cada desenvolvedor ter a sua cópia.
* production: sem prefixo, agendamentos ativos, valida a configuração (por exemplo, exige
  `run_as`/service principal ou `root_path` explícito) para garantir uma única cópia.

**Onde ficam os valores específicos de cada ambiente?**
Em `variables` com `default`, sobrescritos em `targets.<alvo>.variables`, ou na hora do comando com
`--var="nome=valor"` ou variável de ambiente `BUNDLE_VAR_<nome>`.

**Por que segredo nunca vai escrito no `databricks.yml`?**
O arquivo é versionado no Git: qualquer um com acesso ao repositório (e ao histórico, para sempre)
veria o segredo. O valor vem do ambiente (secret do CI, `BUNDLE_VAR_...`) ou de um secret scope do
Databricks lido em tempo de execução.

## Domínio 7 — Governança

**O que acontece com os arquivos no `DROP`?**
* Gerenciada: o Unity Catalog apaga os dados também (após o período de retenção, 7 dias, durante
  o qual `UNDROP TABLE` recupera a tabela).
* Externa: só os metadados somem; os arquivos continuam na external location.

**Por que ligar a política ABAC no nível mais alto possível?**
Porque ela vale para tudo que está abaixo, inclusive tabelas criadas depois: uma regra central,
fácil de auditar, em vez de máscaras tabela por tabela que alguém pode esquecer de aplicar.
