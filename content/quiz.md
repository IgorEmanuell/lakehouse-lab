Q d=1
Onde ficam armazenados os arquivos de dados de uma tabela Delta gerenciada do Unity Catalog em um workspace com compute clássico?
- [ ] No control plane da Databricks
- [x] No armazenamento em nuvem (managed storage) configurado para o metastore, catálogo ou schema
- [ ] No disco local dos workers do cluster
- [ ] No DBFS root, obrigatoriamente
> Dados ficam no armazenamento em nuvem do cliente (managed storage location do UC). O control plane guarda metadados e serviços, não os dados.

Q d=1
O que garante as propriedades ACID de uma tabela Delta Lake?
- [ ] O formato Parquet dos arquivos de dados
- [x] O log de transações em _delta_log
- [ ] O Hive metastore
- [ ] O cache do disco local
> O _delta_log registra cada commit de forma atômica; leitores usam o log para ver um snapshot consistente. Parquet sozinho não tem transações.

Q d=1
Qual é o namespace usado para referenciar uma tabela no Unity Catalog?
- [ ] banco.tabela
- [x] catalogo.schema.tabela
- [ ] metastore.catalogo.schema.tabela
- [ ] workspace.schema.tabela
> UC usa três níveis: catálogo, schema e objeto. O metastore fica acima, mas não faz parte do nome.

Q d=1
Uma equipe roda um job de ETL todas as noites. Qual compute oferece o melhor custo para essa carga?
- [ ] Um cluster all-purpose compartilhado ligado 24 horas
- [x] Job compute ou serverless para jobs
- [ ] Um SQL warehouse Pro
- [ ] O cluster pessoal do desenvolvedor
> Jobs agendados devem usar job compute (criado e encerrado com o job) ou serverless. All-purpose custa mais por DBU e fica ocioso.

Q d=1
Analistas precisam rodar consultas SQL e dashboards com início rápido e sem gerenciar infraestrutura. Qual opção é a mais adequada?
- [ ] Cluster all-purpose com Photon
- [ ] Job compute
- [x] SQL warehouse serverless
- [ ] Cluster single node
> SQL warehouses são feitos para SQL/BI; o serverless inicia em segundos e escala automaticamente.

Q d=1
Qual é uma limitação do compute serverless para notebooks e jobs?
- [ ] Não suporta Unity Catalog
- [ ] Não suporta Python
- [x] Não permite init scripts nem acesso a APIs RDD/SparkContext de baixo nível
- [ ] Não lê tabelas Delta
> Serverless exige UC e suporta Python/SQL, mas não permite init scripts, RDD APIs nem configurações Spark arbitrárias.

Q d=1
Qual configuração de cluster reduz custos desligando o cluster quando ninguém o usa?
- [ ] Autoscaling
- [x] Auto termination
- [ ] Spot instances
- [ ] Photon
> Auto termination encerra o cluster após N minutos de inatividade. Autoscaling ajusta o número de workers, mas não desliga.

Q d=1
Qual access mode permite que vários usuários compartilhem um cluster clássico com isolamento e Unity Catalog?
- [x] Standard (antigo shared)
- [ ] Dedicated (antigo single user)
- [ ] No isolation shared
- [ ] Custom
> O modo Standard isola usuários e funciona com UC. Dedicated é para um usuário ou grupo.

Q d=1
O que um pool de instâncias oferece?
- [ ] Limita quem pode criar clusters
- [x] Instâncias ociosas pré-aquecidas que reduzem o tempo de início de clusters
- [ ] Execução de consultas SQL serverless
- [ ] Versionamento do Databricks Runtime
> Pools mantêm VMs prontas para acelerar o início e o autoscaling. Quem limita criação de clusters são as cluster policies.

Q d=1
Por que usar uma versão LTS do Databricks Runtime em produção?
- [ ] Ela tem Photon desligado
- [x] Recebe suporte e correções por mais tempo, trazendo estabilidade
- [ ] É a única compatível com Delta
- [ ] É mais barata por DBU
> LTS (Long Term Support) tem ciclo de suporte longo, ideal para cargas estáveis.

Q d=2
Um engenheiro roda o mesmo comando COPY INTO duas vezes seguidas, sem arquivos novos. O que acontece na segunda execução?
- [ ] Os dados são duplicados
- [ ] O comando falha porque a tabela já tem dados
- [x] Nenhuma linha é carregada, pois os arquivos já foram processados
- [ ] A tabela é sobrescrita
> COPY INTO é idempotente: guarda os arquivos já carregados e os ignora, a menos que force = true.

Q d=2
Qual opção é obrigatória ao usar Auto Loader com inferência de schema?
- [ ] cloudFiles.maxFilesPerTrigger
- [x] cloudFiles.schemaLocation
- [ ] cloudFiles.useNotifications
- [ ] cloudFiles.partitionColumns
> Sem um schema informado, o Auto Loader precisa de cloudFiles.schemaLocation para guardar o schema inferido e sua evolução.

Q d=2
Com Auto Loader em JSON e as opções padrão, que tipo as colunas inferidas recebem?
- [ ] Os tipos exatos detectados (INT, DOUBLE...)
- [x] STRING
- [ ] BINARY
- [ ] VARIANT
> Para JSON e CSV, o Auto Loader infere tudo como string por padrão para evitar problemas de tipo. Use cloudFiles.inferColumnTypes = true para inferir tipos.

Q d=2
Um stream Auto Loader com schemaEvolutionMode padrão encontra uma coluna nova. O que acontece?
- [ ] A coluna é ignorada silenciosamente
- [ ] A coluna vai para _rescued_data e o stream continua
- [x] O stream falha, o novo schema é salvo e, ao reiniciar, a coluna é incluída
- [ ] O stream converte a tabela para schema-less
> addNewColumns (padrão) para o stream com UNKNOWN_FIELD_EXCEPTION, atualiza o schema no schemaLocation e na reinicialização já considera a nova coluna.

Q d=2
Qual modo de evolução de schema do Auto Loader nunca altera o schema e manda dados inesperados para _rescued_data?
- [ ] addNewColumns
- [x] rescue
- [ ] failOnNewColumns
- [ ] none
> rescue mantém o schema fixo e guarda colunas novas e valores com tipo errado em _rescued_data.

Q d=2
Um job deve processar todos os arquivos novos disponíveis e então parar, rodando a cada hora. Qual trigger usar?
- [ ] processingTime = "1 hour"
- [x] availableNow = True
- [ ] continuous = "1 second"
- [ ] Nenhum trigger
> availableNow processa tudo o que existe (em vários micro-batches) e encerra, ideal para jobs agendados incrementais.

Q d=2
Qual é a principal vantagem do modo file notification do Auto Loader sobre directory listing?
- [ ] Não precisa de checkpoint
- [x] Escala melhor para diretórios com milhões de arquivos, usando eventos da nuvem
- [ ] Permite ler arquivos atualizados no lugar
- [ ] Dispensa o schemaLocation
> File notification usa filas de eventos (SNS/SQS, Event Grid…) em vez de listar diretórios grandes repetidamente.

Q d=2
Ao ler CSV com spark.read, qual combinação de opções lê a primeira linha como cabeçalho e infere os tipos?
- [ ] .option("headers", True).option("schema", "infer")
- [x] .option("header", "true").option("inferSchema", "true")
- [ ] .option("firstRow", "header").option("types", "auto")
- [ ] .schema("infer").header(True)
> As opções corretas são header e inferSchema.

Q d=2
Um arquivo JSON contém um único array formatado em várias linhas. Como lê-lo corretamente?
- [ ] spark.read.text(path)
- [x] spark.read.option("multiLine", "true").json(path)
- [ ] spark.read.option("mode", "FAILFAST").json(path)
- [ ] spark.read.json(path) já lê corretamente
> Sem multiLine, o Spark espera um objeto por linha e o conteúdo vai para _corrupt_record.

Q d=2
Qual modo de leitura coloca linhas malformadas na coluna _corrupt_record sem falhar?
- [x] PERMISSIVE
- [ ] DROPMALFORMED
- [ ] FAILFAST
- [ ] IGNORE
> PERMISSIVE (padrão) mantém a linha com NULLs e guarda o texto bruto em _corrupt_record. DROPMALFORMED descarta e FAILFAST falha.

Q d=2
Como obter o caminho do arquivo de origem de cada linha ao ler arquivos no Databricks?
- [ ] input_file_name() é a única forma
- [x] Selecionando _metadata.file_path
- [ ] Usando a coluna _source
- [ ] Lendo o _delta_log
> A coluna oculta _metadata traz file_path, file_name, file_size e file_modification_time. Ela só aparece quando selecionada explicitamente.

Q d=2
Uma empresa quer ingerir dados do Salesforce com o mínimo de código e manutenção. O que usar?
- [ ] Um notebook com requests chamando a API a cada hora
- [x] Um conector gerenciado do Lakeflow Connect
- [ ] COPY INTO apontando para o Salesforce
- [ ] Auto Loader
> Lakeflow Connect tem conectores gerenciados para SaaS como Salesforce, com ingestão incremental e evolução de schema cuidadas pela plataforma.

Q d=2
Ao ler um banco via JDBC, quais opções paralelizam a leitura?
- [ ] fetchsize e batchsize
- [x] partitionColumn, lowerBound, upperBound e numPartitions
- [ ] numPartitions apenas
- [ ] dbtable e query juntas
> As quatro juntas dividem a faixa da coluna de partição em consultas paralelas.

Q d=2
Por que usar dbutils.secrets.get para a senha de um JDBC em vez de escrevê-la no código?
- [ ] Porque é mais rápido
- [x] Para não expor a credencial; o valor também aparece como [REDACTED] nas saídas
- [ ] Porque JDBC não aceita senha em texto
- [ ] Porque secrets criptografam a conexão de rede
> Secrets mantêm credenciais fora do código e do Git, e o Databricks redige o valor nas saídas do notebook.

Q d=2
Uma área quer consultar ocasionalmente uma tabela de um PostgreSQL sem copiar dados para o lakehouse. Qual recurso atende?
- [ ] COPY INTO
- [x] Lakehouse Federation (foreign catalog)
- [ ] Auto Loader
- [ ] Delta Sharing
> Federation expõe o banco externo como catálogo no UC e consulta os dados no lugar.

Q d=2
Uma coluna STRING contém JSON. Como extrair o campo aninhado cliente.nome em SQL no Databricks?
- [ ] SELECT raw.cliente.nome
- [x] SELECT raw:cliente.nome
- [ ] SELECT raw->cliente->nome
- [ ] SELECT json(raw).cliente.nome
> A sintaxe col:campo.subcampo navega em JSON armazenado como string (e em VARIANT). Ponto é para STRUCT.

Q d=2
Qual função transforma um array em várias linhas, mantendo linhas cujo array é vazio ou nulo?
- [ ] explode
- [x] explode_outer
- [ ] flatten
- [ ] inline
> explode remove linhas com array vazio/nulo; explode_outer as mantém com NULL.

Q d=2
Qual é a diferença entre STREAM(tabela) e ler a mesma tabela sem STREAM em um pipeline declarativo?
- [ ] Nenhuma
- [x] STREAM lê apenas dados novos de forma incremental; sem STREAM, lê a tabela inteira em lote
- [ ] STREAM só funciona com Kafka
- [ ] Sem STREAM a leitura é incremental
> STREAM() cria uma leitura em streaming (append-only incremental). A leitura sem ela é batch completa.

Q d=2
Um stream lê uma tabela Delta que recebe UPDATEs ocasionais. O stream falha. Qual opção ignora esses commits?
- [ ] ignoreDeletes
- [x] skipChangeCommits
- [ ] mergeSchema
- [ ] readChangeFeed
> skipChangeCommits ignora commits que alteram ou removem dados existentes, processando só appends.

Q d=2
Que informação o checkpoint de um stream guarda?
- [ ] Uma cópia completa dos dados de saída
- [x] Offsets/arquivos já processados e estado, permitindo retomar com exactly-once
- [ ] Apenas o schema da tabela de destino
- [ ] Logs do driver
> O checkpoint mantém offsets, commits e estado das agregações, para retomar exatamente de onde parou.

Q d=2
Em qual situação COPY INTO é preferível ao Auto Loader?
- [ ] Ingestão contínua de milhões de arquivos por dia
- [x] Cargas incrementais em SQL de alguns milhares de arquivos, sem precisar de streaming
- [ ] Quando a evolução de schema é frequente e complexa
- [ ] Quando se precisa de file notification
> COPY INTO é simples, em SQL e idempotente, bom para volumes moderados. Auto Loader escala melhor e tem evolução de schema mais rica.

Q d=3
Qual é o papel da camada silver na arquitetura medallion?
- [ ] Guardar os dados exatamente como chegaram
- [x] Guardar dados limpos, tipados, validados e deduplicados
- [ ] Guardar apenas agregados para dashboards
- [ ] Guardar backups do bronze
> Bronze é bruto, silver é limpo e conformado, gold é agregado para consumo.

Q d=3
Qual join retorna apenas as linhas da tabela da esquerda que NÃO têm correspondência na direita?
- [ ] left_semi
- [x] left_anti
- [ ] left_outer
- [ ] cross
> left_anti retorna linhas sem par. left_semi retorna as que têm par, sem trazer colunas da direita.

Q d=3
Qual join retorna linhas da esquerda que têm correspondência, sem duplicá-las nem trazer colunas da direita?
- [x] left_semi
- [ ] inner
- [ ] left_anti
- [ ] full
> left_semi funciona como um filtro EXISTS.

Q d=3
Uma tabela de dimensão de 2 MB é unida a uma tabela de fatos de 500 GB. Como evitar o shuffle da tabela grande?
- [ ] Aumentar spark.sql.shuffle.partitions
- [x] Usar broadcast join da dimensão
- [ ] Fazer um full outer join
- [ ] Reparticionar a tabela de fatos por 1
> Broadcast envia a tabela pequena para todos os executores, evitando shuffle da grande. Abaixo de 10 MB isso já é automático.

Q d=3
Como manter apenas o registro mais recente por id_cliente?
- [ ] dropDuplicates() sem argumentos
- [x] ROW_NUMBER() OVER (PARTITION BY id_cliente ORDER BY data DESC) e filtrar = 1
- [ ] DISTINCT id_cliente
- [ ] GROUP BY id_cliente com first() sem ordenação
> ROW_NUMBER com ordenação garante qual linha fica. dropDuplicates mantém uma linha arbitrária.

Q d=3
Qual é o resultado de rank() e dense_rank() para valores 100, 100, 90?
- [ ] rank: 1,2,3; dense_rank: 1,1,2
- [x] rank: 1,1,3; dense_rank: 1,1,2
- [ ] rank: 1,1,2; dense_rank: 1,1,3
- [ ] Ambos 1,2,3
> rank pula posições após empate; dense_rank não pula.

Q d=3
Um DataFrame tem as transformações filter e withColumn. Quando o Spark executa o processamento?
- [ ] Imediatamente, em cada transformação
- [x] Só quando uma ação é chamada (count, collect, write, display)
- [ ] Ao criar a SparkSession
- [ ] Ao final do notebook
> Transformações são lazy; ações disparam a execução do plano.

Q d=3
Um MERGE falha com erro de várias linhas da origem casando com a mesma linha do destino. Como resolver?
- [ ] Trocar MERGE por INSERT OVERWRITE
- [x] Deduplicar a origem para ter no máximo uma linha por chave
- [ ] Usar WHEN NOT MATCHED BY SOURCE
- [ ] Ativar mergeSchema
> O MERGE exige no máximo uma linha da origem por linha do destino nas cláusulas MATCHED.

Q d=3
Qual cláusula do MERGE remove do destino as linhas que não existem mais na origem?
- [ ] WHEN MATCHED THEN DELETE
- [x] WHEN NOT MATCHED BY SOURCE THEN DELETE
- [ ] WHEN NOT MATCHED THEN DELETE
- [ ] DELETE WHERE NOT EXISTS
> NOT MATCHED BY SOURCE trata linhas do destino sem correspondência na origem.

Q d=3
Um append em uma tabela Delta falha porque o DataFrame tem uma coluna a mais. Qual opção permite adicionar a coluna?
- [ ] overwriteSchema = true com mode append
- [x] mergeSchema = true
- [ ] inferSchema = true
- [ ] ignoreChanges = true
> Schema enforcement bloqueia colunas novas; mergeSchema habilita schema evolution e adiciona a coluna.

Q d=3
Como consultar a tabela como estava na versão 5?
- [ ] SELECT * FROM t@history(5)
- [x] SELECT * FROM t VERSION AS OF 5
- [ ] RESTORE t TO 5 e depois SELECT
- [ ] SELECT * FROM t WHERE _version = 5
> Time travel usa VERSION AS OF ou TIMESTAMP AS OF (ou t@v5). RESTORE altera a tabela, não só consulta.

Q d=3
Depois de VACUUM com retenção padrão, uma consulta VERSION AS OF de 30 dias atrás falha. Por quê?
- [ ] VACUUM apaga o _delta_log
- [x] Os arquivos de dados daquela versão foram removidos, pois eram mais antigos que a retenção de 7 dias
- [ ] Time travel só funciona por 24 horas
- [ ] VACUUM converte a tabela para Parquet
> VACUUM remove arquivos não referenciados mais antigos que a retenção, impossibilitando o time travel para essas versões.

Q d=3
Qual comando desfaz um DELETE acidental voltando a tabela para uma versão anterior?
- [ ] ROLLBACK TABLE t
- [x] RESTORE TABLE t TO VERSION AS OF n
- [ ] UNDROP TABLE t
- [ ] VACUUM t
> RESTORE cria um novo commit com o estado da versão escolhida. UNDROP recupera tabela removida com DROP.

Q d=3
Qual objeto guarda resultados pré-calculados que são atualizados pelo Databricks, ideal para agregações caras consultadas com frequência?
- [ ] View
- [ ] Temp view
- [x] Materialized view
- [ ] CTE
> Materialized views armazenam o resultado e são atualizadas (incrementalmente quando possível). Views comuns recalculam a cada consulta.

Q d=3
Qual é a diferença entre uma view e uma temp view?
- [ ] Temp views guardam dados
- [x] Temp views existem só na sessão atual e não são registradas no catálogo
- [ ] Views só funcionam em SQL warehouses
- [ ] Não há diferença
> A temp view some ao fim da sessão; a view é objeto persistente do catálogo.

Q d=3
Em um pipeline declarativo, qual expectation descarta as linhas inválidas e continua?
- [ ] EXPECT (cond)
- [x] EXPECT (cond) ON VIOLATION DROP ROW
- [ ] EXPECT (cond) ON VIOLATION FAIL UPDATE
- [ ] CONSTRAINT CHECK (cond)
> DROP ROW descarta e registra métricas; sem ação, a linha é mantida (warn); FAIL UPDATE interrompe.

Q d=3
Qual decorator Python faz a atualização do pipeline falhar quando um registro viola a regra?
- [ ] @dp.expect
- [ ] @dp.expect_or_drop
- [x] @dp.expect_or_fail
- [ ] @dp.expect_all
> expect_or_fail interrompe a atualização no primeiro registro inválido.

Q d=3
Quando usar streaming table em vez de materialized view em um pipeline declarativo?
- [x] Para ingestão incremental de fontes append-only, como arquivos com Auto Loader
- [ ] Para joins com dimensões que mudam
- [ ] Para agregações que precisam ser recalculadas por completo
- [ ] Nunca, MVs substituem streaming tables
> Streaming tables processam cada linha uma vez (append). MVs recalculam resultados e lidam bem com mudanças nas fontes.

Q d=3
Qual comando aplica um feed de CDC com deletes e ordem fora de sequência, mantendo histórico SCD tipo 2?
- [ ] MERGE INTO com WHEN MATCHED
- [x] AUTO CDC (APPLY CHANGES) com STORED AS SCD TYPE 2
- [ ] COPY INTO com mergeSchema
- [ ] INSERT OVERWRITE
> AUTO CDC usa KEYS e SEQUENCE BY para ordenar eventos e mantém __START_AT/__END_AT no tipo 2.

Q d=3
Em AUTO CDC, para que serve SEQUENCE BY?
- [ ] Define a chave primária
- [x] Define a ordem lógica dos eventos para tratar eventos fora de ordem
- [ ] Define a partição da tabela
- [ ] Define o intervalo do trigger
> SEQUENCE BY indica qual coluna ordena as mudanças; eventos mais antigos que o estado atual são ignorados.

Q d=3
Qual é a diferença entre development mode e production mode em pipelines declarativos?
- [ ] Production mode não grava dados
- [x] Development reutiliza o cluster e desativa retries automáticos; production reinicia em falhas e encerra o cluster ao fim
- [ ] Development não aplica expectations
- [ ] São iguais, só muda o nome
> Development acelera iterações; production prioriza resiliência com retries.

Q d=3
Qual configuração define o número de partições após um shuffle em joins e agregações?
- [ ] spark.sql.files.maxPartitionBytes
- [x] spark.sql.shuffle.partitions
- [ ] spark.default.parallelism.files
- [ ] spark.sql.autoBroadcastJoinThreshold
> O padrão é 200; com AQE o Spark ainda junta partições pequenas automaticamente.

Q d=3
Por que funções nativas do Spark são preferíveis a UDFs Python comuns?
- [ ] UDFs Python não funcionam no Databricks
- [x] UDFs Python serializam dados linha a linha entre JVM e Python, ficando mais lentas, e são opacas ao otimizador
- [ ] Funções nativas aceitam mais tipos
- [ ] UDFs Python não aceitam colunas nulas
> Funções nativas rodam no motor otimizado (e no Photon). Se precisar de Python, prefira pandas UDF (vetorizada).

Q d=3
O que faz GROUP BY ALL?
- [ ] Agrupa por todas as colunas da tabela
- [x] Agrupa por todas as expressões do SELECT que não são agregações
- [ ] Gera subtotais como ROLLUP
- [ ] Remove duplicatas
> GROUP BY ALL infere as colunas de agrupamento a partir do SELECT.

Q d=4
Uma tarefa de limpeza deve rodar sempre ao final, mesmo que tarefas anteriores falhem. Qual run_if usar?
- [ ] ALL_SUCCESS
- [ ] NONE_FAILED
- [x] ALL_DONE
- [ ] AT_LEAST_ONE_SUCCESS
> ALL_DONE executa quando todas as dependências terminam, independentemente do resultado.

Q d=4
Uma tarefa de alerta deve rodar somente se alguma tarefa anterior falhar. Qual run_if?
- [ ] ALL_DONE
- [x] AT_LEAST_ONE_FAILED
- [ ] NONE_FAILED
- [ ] ALL_SUCCESS
> AT_LEAST_ONE_FAILED dispara quando pelo menos uma dependência falhou.

Q d=4
Como uma tarefa de notebook passa um valor calculado para uma tarefa seguinte no mesmo job?
- [ ] Gravando em uma variável global Python
- [x] dbutils.jobs.taskValues.set na primeira e taskValues.get (ou {{tasks.x.values.chave}}) na segunda
- [ ] dbutils.widgets.set
- [ ] spark.conf.set
> Task values são o mecanismo para compartilhar valores entre tarefas de um job.

Q d=4
O que acontece ao chamar dbutils.jobs.taskValues.get fora de um job sem informar debugValue?
- [ ] Retorna None
- [x] Lança um TypeError pedindo debugValue
- [ ] Retorna o último valor salvo
- [ ] Executa o job
> Fora de um job, o get exige debugValue para testes interativos.

Q d=4
Qual tipo de tarefa permite executar ramos diferentes conforme o número de linhas carregadas?
- [ ] For each
- [x] If/else condition
- [ ] Run job
- [ ] Pipeline
> A tarefa If/else compara valores (ex.: {{tasks.ingestao.values.linhas}} > 100) e libera o ramo true ou false.

Q d=4
Um job precisa processar a mesma lógica para cada país de uma lista. Qual recurso usar?
- [ ] Criar uma tarefa por país manualmente
- [x] Tarefa For each com a lista como entrada e {{input}} no parâmetro
- [ ] Um trigger contínuo
- [ ] dbutils.notebook.exit
> For each executa a tarefa aninhada para cada item, com concorrência configurável.

Q d=4
Um job de 6 tarefas falhou na tarefa 5. Como reexecutar apenas o necessário?
- [ ] Run now com todas as tarefas
- [x] Repair run, que reexecuta as tarefas com falha e suas dependentes
- [ ] Clonar o job
- [ ] Aumentar retries e rodar de novo
> Repair run reaproveita tarefas que tiveram sucesso, economizando tempo e custo.

Q d=4
Arquivos chegam em um volume em horários imprevisíveis e precisam ser processados logo. Qual gatilho do job usar?
- [ ] Scheduled a cada minuto
- [x] File arrival
- [ ] Continuous
- [ ] Manual
> File arrival dispara o job quando novos arquivos aparecem no local monitorado.

Q d=4
O que significa a expressão Quartz 0 30 2 * * ? em um agendamento?
- [ ] A cada 30 minutos, das 2h às 3h
- [x] Todos os dias às 02:30
- [ ] Dia 30 de cada mês às 2h
- [ ] A cada 2 horas e 30 minutos
> Campos Quartz: segundos minutos horas dia-do-mês mês dia-da-semana. 0 30 2 = 02:30:00.

Q d=4
Como um parâmetro de job chega a uma tarefa de notebook?
- [ ] Como variável de ambiente
- [x] Como widget, lido com dbutils.widgets.get("nome")
- [ ] Via spark.conf
- [ ] Como argumento de sys.argv
> Parâmetros de job/tarefa são expostos como widgets no notebook.

Q d=4
Qual referência dinâmica devolve o valor de um parâmetro de job chamado ambiente?
- [ ] ${job.ambiente}
- [x] {{job.parameters.ambiente}}
- [ ] {{params.ambiente}}
- [ ] $ambiente
> A sintaxe de valores dinâmicos usa chaves duplas: {{job.parameters.nome}}.

Q d=4
Qual é a diferença entre %run e dbutils.notebook.run?
- [ ] Nenhuma
- [x] %run executa no mesmo contexto (variáveis ficam disponíveis); notebook.run executa em contexto separado e retorna o exit
- [ ] notebook.run executa no mesmo contexto
- [ ] %run aceita timeout e parâmetros complexos
> %run inclui o notebook; dbutils.notebook.run cria uma execução isolada que retorna o valor de dbutils.notebook.exit.

Q d=4
Quando retries em uma tarefa ajudam?
- [ ] Erros de sintaxe no código
- [x] Falhas transitórias, como problemas momentâneos de rede ou de cluster
- [ ] Erros de permissão
- [ ] Schema incompatível
> Retries resolvem falhas intermitentes; erros determinísticos voltam a falhar.

Q d=4
Em produção, como um job deve ser executado do ponto de vista de identidade?
- [ ] Como o usuário que criou o job
- [x] Como um service principal (run as)
- [ ] Como admin do workspace
- [ ] Sem identidade
> Service principals desacoplam o job de pessoas e seguem o princípio de menor privilégio.

Q d=4
Qual tipo de tarefa orquestra um pipeline declarativo dentro de um job?
- [ ] Notebook com %run
- [x] Pipeline task
- [ ] SQL task
- [ ] Condition task
> A tarefa Pipeline dispara uma atualização do pipeline (com opção de full refresh).

Q d=4
Duas tarefas dependem de um ramo de condição que não foi escolhido. Qual estado elas recebem?
- [ ] Failed
- [x] Excluded
- [ ] Upstream failed
- [ ] Succeeded
> Tarefas do ramo não escolhido ficam Excluded, o que não é falha.

Q d=4
Qual opção controla quantas execuções do mesmo job podem rodar ao mesmo tempo?
- [ ] Retries
- [x] Max concurrent runs
- [ ] Timeout
- [ ] Queue size
> Max concurrent runs (padrão 1) limita execuções simultâneas; com fila habilitada, as excedentes esperam.

Q d=5
Onde é feito o merge de um pull request ao usar Git folders?
- [ ] Na interface do Git folder do Databricks
- [x] No provedor Git (GitHub, GitLab, Azure DevOps...)
- [ ] Com databricks bundle deploy
- [ ] No catálogo do Unity Catalog
> Git folders fazem clone, branch, commit, push e pull; revisões e merges de PR ficam no provedor Git.

Q d=5
Qual comando valida a configuração de um bundle para o target prod?
- [ ] databricks bundle check prod
- [x] databricks bundle validate -t prod
- [ ] databricks bundle deploy --dry-run
- [ ] databricks validate bundle prod
> bundle validate verifica sintaxe, variáveis e recursos para o target informado.

Q d=5
O que mode: development faz em um target de bundle?
- [x] Prefixa os recursos com [dev usuario], pausa agendamentos e permite deploys isolados por pessoa
- [ ] Impede o deploy
- [ ] Ativa run_as service principal
- [ ] Remove todas as variáveis
> Development mode isola o deploy de cada desenvolvedor e evita execuções agendadas acidentais.

Q d=5
Como sobrescrever a variável catalogo de um bundle na linha de comando?
- [ ] --set catalogo=prod
- [x] --var="catalogo=prod"
- [ ] -v catalogo:prod
- [ ] --variable catalogo prod
> A CLI aceita --var="nome=valor", que tem precedência sobre valores do target e default.

Q d=5
No databricks.yml, como referenciar a variável catalogo dentro de um recurso?
- [ ] {{catalogo}}
- [x] ${var.catalogo}
- [ ] $catalogo
- [ ] {{var.catalogo}}
> Bundles usam ${var.nome}. Chaves duplas {{ }} são valores dinâmicos de jobs.

Q d=5
Qual é a ordem de precedência de variáveis de bundle, da maior para a menor?
- [ ] default, target, --var
- [x] --var na CLI, variável de ambiente BUNDLE_VAR_, valor no target, default
- [ ] target, default, --var
- [ ] Variável de ambiente, --var, default
> A linha de comando vence; depois variáveis de ambiente, overrides do target e por fim o default.

Q d=5
Qual comando implanta os recursos de um bundle no ambiente de produção?
- [ ] databricks bundle run -t prod
- [x] databricks bundle deploy -t prod
- [ ] databricks jobs create -t prod
- [ ] databricks bundle sync prod
> deploy envia arquivos e cria/atualiza recursos; run executa um recurso já implantado.

Q d=5
Qual identidade usar em um pipeline de CI/CD que faz deploy de bundles?
- [ ] O token pessoal do líder técnico
- [x] Um service principal com OAuth M2M
- [ ] O usuário admin do workspace
- [ ] Nenhuma, o deploy é anônimo
> Service principals com OAuth machine-to-machine são o padrão seguro para automação.

Q d=5
Para que serve a seção targets em databricks.yml?
- [ ] Listar as tabelas de destino
- [x] Definir ambientes (dev, staging, prod) com hosts, modos e overrides próprios
- [ ] Definir os notebooks de teste
- [ ] Configurar o Git remoto
> Cada target sobrescreve configurações como workspace, variáveis e modo.

Q d=5
Qual comando remove do workspace os recursos criados por um bundle?
- [ ] databricks bundle delete
- [x] databricks bundle destroy
- [ ] databricks bundle clean
- [ ] databricks workspace rm
> bundle destroy remove jobs, pipelines e arquivos implantados pelo bundle.

Q d=5
Qual é a ação correta para trazer para seu Git folder as mudanças que colegas enviaram para a branch remota?
- [ ] Push
- [x] Pull
- [ ] Commit
- [ ] Reset
> Pull busca e integra mudanças remotas na sua branch local.

Q d=5
Qual método de autenticação da CLI é recomendado para pessoas em vez de tokens pessoais?
- [ ] Senha do workspace
- [x] OAuth U2M com databricks auth login
- [ ] Chave SSH
- [ ] Cookie do navegador
> OAuth user-to-machine gera tokens de curta duração; PATs são legados.

Q d=6
Na Spark UI, uma task de um stage leva 20 minutos enquanto a mediana é 10 segundos. Qual é o problema mais provável?
- [ ] Falta de memória no driver
- [x] Data skew (distribuição desigual de dados entre partições)
- [ ] Excesso de broadcast
- [ ] Cluster pequeno demais para todas as tasks
> Max muito acima da mediana indica uma partição muito maior que as outras.

Q d=6
A Spark UI mostra muito spill (memory e disk) em um stage. O que isso significa?
- [ ] Dados foram perdidos
- [x] As partições não cabiam na memória do executor e foram despejadas em disco, deixando o processamento mais lento
- [ ] O broadcast funcionou
- [ ] O cache está ativo
> Spill indica partições grandes demais; aumente partições, reduza dados antes ou use instâncias com mais memória.

Q d=6
Qual recurso do Spark lida automaticamente com skew em joins e junta partições pequenas após shuffle?
- [ ] Photon
- [x] Adaptive Query Execution (AQE)
- [ ] Delta caching
- [ ] Dynamic file pruning
> AQE reotimiza o plano em tempo de execução, incluindo skew join e coalesce de partições.

Q d=6
Qual é a recomendação atual para organizar dados de uma tabela grande consultada por filtros em diferentes colunas ao longo do tempo?
- [ ] Particionar por todas as colunas filtradas
- [x] Liquid clustering
- [ ] ZORDER em todas as colunas
- [ ] Não organizar
> Liquid clustering é flexível, permite trocar chaves sem reescrever a tabela e substitui partições/ZORDER na maioria dos casos.

Q d=6
Como mudar as chaves de liquid clustering de uma tabela existente?
- [ ] Recriar a tabela com CTAS
- [x] ALTER TABLE t CLUSTER BY (nova_coluna)
- [ ] OPTIMIZE t ZORDER BY (nova_coluna)
- [ ] ALTER TABLE t PARTITION BY (nova_coluna)
> As chaves de clustering podem ser alteradas com ALTER TABLE; novos OPTIMIZE aplicam a nova organização.

Q d=6
O que é predictive optimization?
- [ ] Um recurso que prevê falhas de jobs
- [x] Manutenção automática (OPTIMIZE, VACUUM, ANALYZE) de tabelas gerenciadas do Unity Catalog
- [ ] Um cache de consultas SQL
- [ ] Autoscaling de clusters
> Em tabelas managed do UC, o Databricks decide e executa a manutenção quando é vantajoso.

Q d=6
Um notebook falha com OutOfMemoryError no driver ao chamar toPandas() em uma tabela de 200 GB. Qual é a causa?
- [ ] Poucos executores
- [x] Trazer todos os dados para o driver
- [ ] Shuffle partitions baixo
- [ ] Liquid clustering desativado
> collect() e toPandas() materializam tudo no driver; processe de forma distribuída ou limite os dados.

Q d=6
Um cluster não inicia e o log indica falha no init script. O que verificar primeiro?
- [ ] O Unity Catalog
- [x] O conteúdo e os logs do init script
- [ ] As permissões da tabela
- [ ] O número de shuffle partitions
> Falhas de init script impedem o início do cluster; os logs do script mostram o comando que falhou.

Q d=6
Um job começa a falhar com ModuleNotFoundError após uma mudança de ambiente. Qual correção é adequada?
- [ ] Aumentar a memória do driver
- [x] Declarar a biblioteca com versão fixa nas dependências do job/ambiente ou com %pip install
- [ ] Rodar OPTIMIZE
- [ ] Aumentar retries
> Bibliotecas ausentes ou conflitantes se resolvem declarando dependências com versões fixadas.

Q d=6
Em que situação particionar uma tabela Delta ainda faz sentido?
- [ ] Sempre que houver filtro por id
- [x] Tabelas muito grandes (≥1 TB) com coluna de baixa cardinalidade usada em filtros, como data
- [ ] Tabelas pequenas consultadas com frequência
- [ ] Quando se usa liquid clustering
> Particionar por alta cardinalidade gera arquivos minúsculos. Liquid clustering não combina com particionamento.

Q d=6
Onde acompanhar a tendência de duração das execuções de um job e identificar falhas recorrentes?
- [ ] No Catalog Explorer
- [x] No histórico de execuções do job (lista e matriz de runs)
- [ ] No _delta_log
- [ ] No Spark UI do driver
> A UI de Jobs mostra durações e estados por execução e por tarefa, revelando tendências.

Q d=6
Onde ficam as métricas de qualidade (expectations) de um pipeline declarativo?
- [ ] Na tabela de destino como coluna extra
- [x] No event log do pipeline, em details:flow_progress.data_quality
- [ ] No Spark UI
- [ ] No Git folder
> O event log registra métricas de cada fluxo, incluindo linhas aprovadas e reprovadas por expectation.

Q d=6
O que OPTIMIZE faz em uma tabela Delta?
- [ ] Remove versões antigas
- [x] Compacta arquivos pequenos em arquivos maiores (e aplica clustering)
- [ ] Atualiza estatísticas de permissões
- [ ] Converte para Parquet
> OPTIMIZE reescreve muitos arquivos pequenos em poucos maiores; VACUUM é quem remove arquivos antigos.

Q d=7
O que acontece com os arquivos de dados ao executar DROP TABLE em uma tabela externa?
- [ ] São apagados imediatamente
- [x] Permanecem no local externo; só os metadados são removidos
- [ ] São movidos para a lixeira por 7 dias
- [ ] São convertidos em volume
> Para tabelas externas o UC não gerencia o ciclo de vida dos arquivos.

Q d=7
O que acontece ao executar DROP TABLE em uma tabela gerenciada do Unity Catalog?
- [ ] Nada, tabelas gerenciadas não podem ser removidas
- [x] Metadados e dados são removidos, com possibilidade de UNDROP por um período (7 dias)
- [ ] Só os metadados são removidos
- [ ] Os dados vão para o bronze
> O UC gerencia os dados de tabelas managed; UNDROP recupera dentro da janela de retenção.

Q d=7
Quais privilégios mínimos um grupo precisa para ler main.vendas.pedidos?
- [ ] SELECT na tabela
- [x] USE CATALOG em main, USE SCHEMA em main.vendas e SELECT na tabela
- [ ] ALL PRIVILEGES no catálogo
- [ ] READ FILES na tabela
> Sem USE CATALOG e USE SCHEMA o SELECT na tabela não é suficiente.

Q d=7
Um admin concede SELECT no catálogo main a um grupo. Qual o efeito?
- [ ] Nenhum, SELECT só vale em tabelas
- [x] O grupo pode ler todas as tabelas atuais e futuras de todos os schemas do catálogo (com USE CATALOG/USE SCHEMA)
- [ ] O grupo pode ler apenas tabelas criadas depois do GRANT
- [ ] O grupo vira owner do catálogo
> Privilégios são herdados para baixo na hierarquia.

Q d=7
Como impedir explicitamente que um grupo leia uma tabela no Unity Catalog?
- [ ] DENY SELECT ON TABLE t TO grupo
- [x] Não conceder (ou revogar com REVOKE) o privilégio; o UC nega por padrão e não tem DENY
- [ ] ALTER TABLE t SET PRIVATE
- [ ] GRANT NONE ON TABLE t
> UC não suporta DENY; DENY existia nas table ACLs legadas do Hive metastore.

Q d=7
Qual recurso permite que cada usuário veja apenas as linhas da sua região em uma mesma tabela?
- [ ] Column mask
- [x] Row filter
- [ ] Volume
- [ ] Delta Sharing
> Row filters aplicam uma função booleana por linha conforme o usuário ou grupo.

Q d=7
Qual recurso exibe um e-mail mascarado para quem não é do grupo admins?
- [x] Column mask
- [ ] Row filter
- [ ] Tag governada sem política
- [ ] VACUUM
> Column masks substituem o valor da coluna em tempo de consulta.

Q d=7
Em uma função de row filter, qual função verifica se o usuário pertence a um grupo da conta?
- [ ] current_group()
- [x] is_account_group_member('grupo')
- [ ] has_role('grupo')
- [ ] user_in('grupo')
> is_account_group_member verifica grupos da conta (recomendado); is_member verifica grupos do workspace.

Q d=7
Uma empresa tem centenas de tabelas com colunas de CPF. Qual abordagem escala melhor para mascará-las?
- [ ] Criar uma view dinâmica por tabela
- [x] Tags governadas nas colunas e uma política ABAC de column mask no catálogo ou schema
- [ ] Remover as colunas
- [ ] Um GRANT por coluna
> ABAC aplica a política a qualquer coluna com a tag, inclusive em tabelas novas.

Q d=7
O que é uma external location no Unity Catalog?
- [ ] Um volume gerenciado
- [x] Um caminho de armazenamento em nuvem associado a uma storage credential, com privilégios próprios
- [ ] Um catálogo de outro workspace
- [ ] Um repositório Git
> External locations combinam caminho e credencial e controlam quem pode ler, gravar e criar tabelas externas ali.

Q d=7
Para que servem volumes no Unity Catalog?
- [ ] Guardar apenas tabelas Delta
- [x] Governar acesso a arquivos não tabulares (CSV, JSON, imagens...) com privilégios READ/WRITE VOLUME
- [ ] Substituir schemas
- [ ] Armazenar checkpoints de streaming obrigatoriamente
> Volumes são objetos do UC para arquivos, acessados por /Volumes/catalogo/schema/volume.

Q d=7
Qual privilégio permite que um usuário grave arquivos em um volume?
- [ ] MODIFY
- [x] WRITE VOLUME
- [ ] CREATE VOLUME
- [ ] WRITE FILES
> WRITE VOLUME grava; READ VOLUME lê. WRITE FILES é privilégio de external location.

Q d=7
Quem pode conceder privilégios sobre uma tabela?
- [ ] Qualquer usuário com SELECT
- [x] O owner do objeto (ou de um objeto acima na hierarquia), quem tem MANAGE, ou admins do metastore
- [ ] Apenas o criador do workspace
- [ ] Ninguém, apenas a conta Databricks
> Owners e quem tem MANAGE podem conceder; ownership pode ser transferido com ALTER ... OWNER TO.

Q d=7
Qual tabela de sistema ajuda a auditar quem acessou dados?
- [ ] system.billing.usage
- [x] system.access.audit
- [ ] system.lakeflow.jobs
- [ ] information_schema.tables
> system.access.audit registra eventos de acesso e ações no workspace e no UC.

Q d=7
Qual é a vantagem de row filters e column masks em relação a views dinâmicas?
- [ ] Funcionam sem Unity Catalog
- [x] A proteção fica na própria tabela, então qualquer consulta a ela já é filtrada, sem depender de uma view
- [ ] São mais rápidas que qualquer consulta
- [ ] Permitem DENY
> Com filtros e máscaras na tabela, não é preciso controlar o acesso à tabela base separadamente.

Q d=2
Qual instrução cria uma tabela Delta sem schema para receber dados com COPY INTO?
- [ ] CREATE TABLE t USING CSV
- [x] CREATE TABLE IF NOT EXISTS t
- [ ] CREATE EMPTY TABLE t
- [ ] CREATE TABLE t LIKE files
> Uma tabela criada sem colunas tem schema vazio; a primeira carga precisa de mergeSchema = true.

Q d=3
Em PySpark, como escrever uma condição com vários casos em uma nova coluna?
- [ ] F.if(...).else(...)
- [x] F.when(cond, valor).when(cond2, valor2).otherwise(padrao)
- [ ] F.case(cond).then(valor)
- [ ] F.switch(col, dict)
> when/otherwise é o equivalente ao CASE WHEN do SQL.

Q d=3
Qual é a diferença entre count(*) e count(coluna)?
- [ ] Nenhuma
- [x] count(*) conta todas as linhas; count(coluna) ignora valores nulos
- [ ] count(coluna) conta valores distintos
- [ ] count(*) ignora nulos
> count(col) desconsidera NULL; para distintos use count(DISTINCT col).

Q d=3
O que faz INSERT OVERWRITE em uma tabela Delta?
- [ ] Adiciona linhas
- [x] Substitui os dados da tabela pelo resultado da consulta, mantendo o schema e o histórico
- [ ] Recria a tabela com novo schema
- [ ] Apaga o histórico
> INSERT OVERWRITE troca os dados; o schema precisa ser compatível e o histórico continua disponível.

Q d=3
Qual afirmação sobre CREATE OR REPLACE TABLE ... AS SELECT é correta?
- [ ] Apaga o histórico da tabela
- [x] Substitui dados e schema em uma nova versão, mantendo o histórico (time travel)
- [ ] Só funciona se a tabela não existir
- [ ] Equivale a DROP + CREATE
> REPLACE gera um novo commit; DROP + CREATE perderia o histórico.

Q d=2
Um stream com agregação usa outputMode append e falha. O que falta?
- [ ] Um checkpoint
- [x] Um watermark (withWatermark) para que o Spark saiba quando uma janela está finalizada
- [ ] O trigger availableNow
- [ ] mergeSchema
> Em append, linhas agregadas só podem ser emitidas quando finalizadas, o que exige watermark.

Q d=6
O plano de execução (explain) mostra Exchange hashpartitioning. O que isso indica?
- [ ] Um broadcast
- [x] Um shuffle de dados entre executores
- [ ] Uma leitura de cache
- [ ] Um filtro aplicado na fonte
> Exchange é o operador de shuffle; reduzir shuffles costuma melhorar o desempenho.

Q d=4
Qual opção avisa a equipe quando uma execução do job demora mais que o esperado?
- [ ] Max retries
- [x] Duration warning threshold com notificação
- [ ] Timeout zero
- [ ] Max concurrent runs
> O limite de alerta de duração dispara notificações sem interromper o job; o timeout, por sua vez, cancela a execução.

Q d=1
Qual afirmação sobre o lakehouse do Databricks é correta?
- [ ] Os dados ficam em formato proprietário fechado
- [x] Os dados ficam em formatos abertos (como Delta/Parquet) no armazenamento em nuvem, com governança e transações por cima
- [ ] Exige copiar os dados para um data warehouse separado
- [ ] Não suporta streaming
> O lakehouse une a flexibilidade do data lake com recursos de warehouse sobre formatos abertos.

Q d=5
Um desenvolvedor quer testar mudanças de um bundle sem afetar os colegas. O que fazer?
- [ ] Deploy direto em prod
- [x] Deploy no target com mode: development
- [ ] Editar os jobs de produção na interface
- [ ] Desativar o Git folder
> No modo development cada pessoa recebe recursos prefixados e isolados.

Q d=7
Qual comando mostra os privilégios concedidos em uma tabela?
- [ ] DESCRIBE GRANTS t
- [x] SHOW GRANTS ON TABLE t
- [ ] SHOW PRIVILEGES t
- [ ] LIST GRANTS t
> SHOW GRANTS ON <objeto> lista principal, privilégio e objeto.

F d=1 | O que é o _delta_log? | Pasta com o log de transações (JSON e checkpoints) que garante ACID, histórico e time travel da tabela Delta.
F d=1 | Control plane x compute plane | Control plane: UI, notebooks, jobs e UC na conta Databricks. Compute plane: onde o Spark processa (serverless na Databricks; clássico na sua nuvem).
F d=1 | Job compute x all-purpose | Job compute nasce e morre com o job (mais barato); all-purpose é interativo e compartilhado.
F d=1 | Quando usar SQL warehouse? | Consultas SQL, dashboards e BI. Serverless inicia rápido e escala.
F d=1 | Limitações do serverless | Sem init scripts, sem RDD/SparkContext completo, configs Spark limitadas; exige UC.
F d=2 | COPY INTO é idempotente? | Sim: ignora arquivos já carregados (a menos que force = true).
F d=2 | Opção obrigatória do Auto Loader com inferência | cloudFiles.schemaLocation
F d=2 | Tipo padrão inferido pelo Auto Loader em JSON/CSV | STRING (use cloudFiles.inferColumnTypes = true para tipos)
F d=2 | schemaEvolutionMode addNewColumns | Falha ao achar coluna nova, salva o schema; ao reiniciar inclui a coluna.
F d=2 | schemaEvolutionMode rescue | Schema nunca muda; novidades vão para _rescued_data.
F d=2 | trigger(availableNow=True) | Processa tudo que está disponível e para. Ideal para jobs agendados.
F d=2 | Output modes | append (linhas novas), complete (resultado inteiro, só com agregação), update (só alteradas).
F d=2 | Append com agregação exige... | Watermark (withWatermark).
F d=2 | Coluna com o arquivo de origem | _metadata.file_path / _metadata.file_name
F d=2 | Modos de leitura | PERMISSIVE (_corrupt_record), DROPMALFORMED, FAILFAST
F d=2 | JDBC em paralelo | partitionColumn + lowerBound + upperBound + numPartitions
F d=2 | Lakehouse Federation | Consulta bancos externos sem copiar (foreign catalogs).
F d=2 | JSON em string | col:campo.sub, col:arr[0], ::tipo para cast
F d=2 | explode x explode_outer | explode remove linhas com array vazio/nulo; explode_outer mantém.
F d=2 | skipChangeCommits | Ignora commits de UPDATE/DELETE ao ler Delta como stream.
F d=3 | Medallion | Bronze: bruto. Silver: limpo/tipado/deduplicado. Gold: agregado para negócio.
F d=3 | left_semi x left_anti | semi: linhas da esquerda com par. anti: linhas da esquerda sem par.
F d=3 | Broadcast join automático | Tabelas abaixo de spark.sql.autoBroadcastJoinThreshold (10 MB).
F d=3 | rank x dense_rank x row_number | 100,100,90 → rank 1,1,3; dense_rank 1,1,2; row_number 1,2,3.
F d=3 | MERGE com várias linhas da origem por chave | Falha: deduplique a origem.
F d=3 | Remover do destino o que sumiu da origem | WHEN NOT MATCHED BY SOURCE THEN DELETE
F d=3 | mergeSchema x overwriteSchema | mergeSchema adiciona colunas; overwriteSchema (com overwrite) troca o schema.
F d=3 | Retenção padrão do VACUUM | 7 dias (168 horas).
F d=3 | RESTORE x UNDROP | RESTORE volta versão de tabela existente; UNDROP recupera tabela removida.
F d=3 | View x temp view x MV | View: consulta salva. Temp view: só na sessão. MV: resultado armazenado e atualizado.
F d=3 | Expectations | EXPECT (warn), ON VIOLATION DROP ROW, ON VIOLATION FAIL UPDATE.
F d=3 | ST x MV no pipeline | ST: append incremental (ingestão). MV: recalcula resultado (joins/agregações).
F d=3 | AUTO CDC | KEYS + SEQUENCE BY + APPLY AS DELETE WHEN + STORED AS SCD TYPE 1/2.
F d=3 | SCD tipo 2 no AUTO CDC | Colunas __START_AT e __END_AT guardam o histórico.
F d=3 | Development x production (pipelines) | Dev: reutiliza cluster, sem retries. Prod: retries e desliga cluster.
F d=3 | spark.sql.shuffle.partitions | Partições após shuffle (padrão 200). AQE junta as pequenas.
F d=3 | GROUP BY ALL | Agrupa por todas as expressões não agregadas do SELECT.
F d=4 | run_if ALL_DONE | Roda quando todas as dependências terminam, com ou sem falha.
F d=4 | run_if AT_LEAST_ONE_FAILED | Roda se alguma dependência falhou (alertas).
F d=4 | Task values | dbutils.jobs.taskValues.set / get; referência {{tasks.x.values.chave}}.
F d=4 | Parâmetro de job no notebook | dbutils.widgets.get("nome"); referência {{job.parameters.nome}}.
F d=4 | Repair run | Reexecuta só tarefas com falha e dependentes.
F d=4 | Gatilho para arquivos imprevisíveis | File arrival.
F d=4 | Quartz 0 0 6 * * ? | Todo dia às 06:00.
F d=4 | %run x dbutils.notebook.run | %run: mesmo contexto. notebook.run: execução separada que devolve o exit.
F d=4 | Ramo não escolhido da condição | Tarefas ficam Excluded.
F d=5 | Onde fazer merge de PR | No provedor Git, não no Databricks.
F d=5 | bundle validate / deploy / run / destroy | Valida config; implanta recursos; executa recurso; remove tudo.
F d=5 | mode: development | Prefixo [dev usuario], agendamentos pausados.
F d=5 | Referência a variável no bundle | ${var.nome}
F d=5 | Precedência de variáveis | --var > BUNDLE_VAR_nome > target > default
F d=5 | Identidade para CI/CD | Service principal com OAuth M2M.
F d=6 | Skew na Spark UI | Uma task muito mais lenta que a mediana.
F d=6 | Spill | Partição não coube na memória e foi para disco.
F d=6 | AQE | Reotimiza em execução: skew join, coalesce de partições, troca de estratégia de join.
F d=6 | Liquid clustering | CLUSTER BY (cols); chaves mudam com ALTER TABLE; substitui partição e ZORDER.
F d=6 | Predictive optimization | OPTIMIZE/VACUUM/ANALYZE automáticos em tabelas managed do UC.
F d=6 | Driver OOM | collect()/toPandas() de muitos dados.
F d=6 | Quando particionar | Tabelas ≥ 1 TB com coluna de baixa cardinalidade (ex.: data).
F d=7 | DROP em managed x external | Managed: apaga dados (UNDROP por 7 dias). External: arquivos ficam.
F d=7 | Privilégios para ler uma tabela | USE CATALOG + USE SCHEMA + SELECT.
F d=7 | DENY no Unity Catalog | Não existe: tudo é negado por padrão; use REVOKE.
F d=7 | Row filter x column mask | Filter: quais linhas. Mask: valor da coluna.
F d=7 | is_account_group_member | Verifica grupo da conta (recomendado sobre is_member).
F d=7 | ABAC | Tags governadas + políticas no catálogo/schema aplicadas a todos os objetos com a tag.
F d=7 | READ VOLUME / WRITE VOLUME | Privilégios para ler e gravar arquivos em volumes.
F d=7 | system.access.audit | Tabela de sistema para auditoria de acessos.
