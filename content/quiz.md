Q d=1
Onde ficam armazenados os arquivos de dados de uma tabela Delta gerenciada do Unity Catalog em um workspace com compute clássico?
- [ ] No control plane da Databricks
- [x] No armazenamento em nuvem (managed storage) configurado para o metastore, catálogo ou schema
- [ ] No disco local dos workers do cluster
- [ ] No DBFS root, obrigatoriamente
> Os arquivos de dados ficam no armazenamento em nuvem da própria empresa (o *managed storage*, um local de armazenamento como S3, ADLS ou GCS, configurado no metastore, no catálogo ou no schema). O *control plane* (plano de controle, a parte que a Databricks opera: interface, notebooks, agendamentos) guarda só metadados, a "ficha" das tabelas, e não os dados. O disco local dos workers (as máquinas do cluster) é temporário e some quando o cluster desliga, e o DBFS root não é obrigatório.

Q d=1
O que garante as propriedades ACID de uma tabela Delta Lake?
- [ ] O formato Parquet dos arquivos de dados
- [x] O log de transações em _delta_log
- [ ] O Hive metastore
- [ ] O cache do disco local
> ACID é o conjunto de garantias de uma transação confiável: ou tudo é gravado ou nada é (atomicidade), e quem lê nunca vê uma gravação pela metade. No Delta, quem garante isso é o log de transações na pasta `_delta_log`: cada mudança vira um *commit* (registro numerado) gravado de forma atômica, e quem lê usa o log para enxergar uma versão completa e consistente. Os arquivos Parquet sozinhos são só dados, sem controle de transações; o Hive metastore guarda nomes e locais, e o cache local só acelera leituras.

Q d=1
Qual é o namespace usado para referenciar uma tabela no Unity Catalog?
- [ ] banco.tabela
- [x] catalogo.schema.tabela
- [ ] metastore.catalogo.schema.tabela
- [ ] workspace.schema.tabela
> O Unity Catalog (UC, a camada de governança do Databricks) usa um endereço de três níveis: `catalogo.schema.tabela`, como "cidade.bairro.rua". O metastore é o contêiner de mais alto nível, um por região, mas não faz parte do nome. `banco.tabela` é o formato antigo de dois níveis do Hive metastore.

Q d=1
Uma equipe roda um job de ETL todas as noites. Qual compute oferece o melhor custo para essa carga?
- [ ] Um cluster all-purpose compartilhado ligado 24 horas
- [x] Job compute ou serverless para jobs
- [ ] Um SQL warehouse Pro
- [ ] O cluster pessoal do desenvolvedor
> Para cargas agendadas, use *job compute* (um cluster criado para o job e desligado ao fim) ou *serverless* (computação gerenciada pela Databricks, que liga sob demanda). Você só paga enquanto o job roda. Um cluster *all-purpose* (interativo, para uso em notebooks) custa mais por DBU (a unidade de cobrança da Databricks) e, ligado 24 horas, passa a maior parte do tempo ocioso. O SQL warehouse é otimizado para consultas SQL e BI interativo, não para um ETL agendado em Python.

Q d=1
Analistas precisam rodar consultas SQL e dashboards com início rápido e sem gerenciar infraestrutura. Qual opção é a mais adequada?
- [ ] Cluster all-purpose com Photon
- [ ] Job compute
- [x] SQL warehouse serverless
- [ ] Cluster single node
> Um SQL warehouse é um recurso de computação feito para consultas SQL e ferramentas de BI (painéis e relatórios). Na versão *serverless*, a Databricks gerencia as máquinas: ele liga em segundos e cresce ou encolhe sozinho conforme a demanda. Um cluster all-purpose exige configuração e demora minutos para ligar; job compute é para jobs agendados; um cluster single node (de uma máquina só) é para testes pequenos.

Q d=1
Qual é uma limitação do compute serverless para notebooks e jobs?
- [ ] Não suporta Unity Catalog
- [ ] Não suporta Python
- [x] Não permite init scripts nem acesso a APIs RDD/SparkContext de baixo nível
- [ ] Não lê tabelas Delta
> O compute serverless exige Unity Catalog e suporta Python e SQL normalmente, inclusive tabelas Delta. A limitação está no acesso de baixo nível: não permite *init scripts* (scripts que rodam ao ligar a máquina para instalar coisas), não dá acesso às APIs de RDD (a estrutura de dados de baixo nível do Spark, anterior ao DataFrame) nem ao `SparkContext` (a porta de entrada antiga do Spark) e só aceita algumas configurações do Spark.

Q d=1
Qual configuração de cluster reduz custos desligando o cluster quando ninguém o usa?
- [ ] Autoscaling
- [x] Auto termination
- [ ] Spot instances
- [ ] Photon
> *Auto termination* (encerramento automático) desliga o cluster depois de N minutos sem uso, e você deixa de pagar por ele. *Autoscaling* ajusta o número de *workers* (as máquinas de trabalho) conforme a carga, mas não desliga o cluster. *Spot instances* são máquinas mais baratas que a nuvem pode retomar a qualquer momento, e o Photon é um motor de execução mais rápido; nenhum dos dois desliga nada.

Q d=1
Qual access mode permite que vários usuários compartilhem um cluster clássico com isolamento e Unity Catalog?
- [x] Standard (antigo shared)
- [ ] Dedicated (antigo single user)
- [ ] No isolation shared
- [ ] Custom
> O *access mode* define como o cluster isola os usuários. O modo **Standard** (antes chamado *shared*) deixa várias pessoas usarem o mesmo cluster, isolando o código de cada uma, e funciona com o Unity Catalog. O modo **Dedicated** (antes *single user*) atende uma pessoa ou um grupo. *No isolation shared* não isola os usuários e não funciona com o UC.

Q d=1
O que um pool de instâncias oferece?
- [ ] Limita quem pode criar clusters
- [x] Instâncias ociosas pré-aquecidas que reduzem o tempo de início de clusters
- [ ] Execução de consultas SQL serverless
- [ ] Versionamento do Databricks Runtime
> Um *pool* (reserva) mantém máquinas virtuais (VMs) já ligadas e ociosas. Quando um cluster precisa ligar ou crescer, ele pega máquinas do pool em vez de pedir novas à nuvem, o que reduz o tempo de início. Quem limita quem pode criar clusters, e com que configurações, são as *cluster policies* (políticas de cluster).

Q d=1
Por que usar uma versão LTS do Databricks Runtime em produção?
- [ ] Ela tem Photon desligado
- [x] Recebe suporte e correções por mais tempo, trazendo estabilidade
- [ ] É a única compatível com Delta
- [ ] É mais barata por DBU
> LTS quer dizer *Long Term Support* (suporte de longo prazo): a versão do Databricks Runtime (o pacote com Spark, Delta e bibliotecas) recebe correções por mais tempo. Isso traz estabilidade para produção, porque você não precisa trocar de versão com frequência. LTS não muda o preço nem desliga o Photon, e o Delta funciona em todas as versões atuais.

Q d=2
Um engenheiro roda o mesmo comando COPY INTO duas vezes seguidas, sem arquivos novos. O que acontece na segunda execução?
- [ ] Os dados são duplicados
- [ ] O comando falha porque a tabela já tem dados
- [x] Nenhuma linha é carregada, pois os arquivos já foram processados
- [ ] A tabela é sobrescrita
> `COPY INTO` é **idempotente**: rodar uma ou várias vezes dá o mesmo resultado. Ele guarda quais arquivos já carregou e os ignora nas próximas execuções; sem arquivos novos, carrega 0 linhas, sem falhar e sem duplicar. Só com a opção `force = true` ele recarregaria tudo.

Q d=2
Qual opção é obrigatória ao usar Auto Loader com inferência de schema?
- [ ] cloudFiles.maxFilesPerTrigger
- [x] cloudFiles.schemaLocation
- [ ] cloudFiles.useNotifications
- [ ] cloudFiles.partitionColumns
> Quando o Auto Loader (o leitor incremental de arquivos do Databricks) precisa descobrir o schema sozinho, ele exige `cloudFiles.schemaLocation`: uma pasta onde guarda o schema descoberto e as mudanças dele ao longo do tempo. As outras opções existem, mas são opcionais: `maxFilesPerTrigger` limita arquivos por lote, `useNotifications` liga o modo de notificação e `partitionColumns` indica colunas de partição.

Q d=2
Com Auto Loader em JSON e as opções padrão, que tipo as colunas inferidas recebem?
- [ ] Os tipos exatos detectados (INT, DOUBLE...)
- [x] STRING
- [ ] BINARY
- [ ] VARIANT
> Para formatos de texto sem tipos, como JSON e CSV, o Auto Loader, por padrão, trata todas as colunas como STRING (texto). Assim, um valor que mude de formato (um número que às vezes vem como texto) não quebra a ingestão. Para que ele descubra os tipos (inteiro, decimal, data), use a opção `cloudFiles.inferColumnTypes = true`.

Q d=2
Um stream Auto Loader com schemaEvolutionMode padrão encontra uma coluna nova. O que acontece?
- [ ] A coluna é ignorada silenciosamente
- [ ] A coluna vai para _rescued_data e o stream continua
- [x] O stream falha, o novo schema é salvo e, ao reiniciar, a coluna é incluída
- [ ] O stream converte a tabela para schema-less
> O modo padrão, `addNewColumns`, faz assim: ao achar uma coluna nova, o stream **para** com o erro `UNKNOWN_FIELD_EXCEPTION`, mas antes grava o schema atualizado na pasta `schemaLocation`. Quando o stream é reiniciado (num job, configure novas tentativas automáticas), a coluna já entra. Mandar novidades para `_rescued_data` sem mudar o schema é o comportamento do modo `rescue`.

Q d=2
Qual modo de evolução de schema do Auto Loader nunca altera o schema e manda dados inesperados para _rescued_data?
- [ ] addNewColumns
- [x] rescue
- [ ] failOnNewColumns
- [ ] none
> No modo `rescue`, o schema **nunca muda** e o stream não falha. Colunas novas e valores com tipo errado vão para a coluna `_rescued_data` (dados resgatados), em formato JSON, para você analisar depois. `addNewColumns` muda o schema; `failOnNewColumns` falha e não atualiza o schema; `none` ignora as colunas novas, sem resgatá-las.

Q d=2
Um job deve processar todos os arquivos novos disponíveis e então parar, rodando a cada hora. Qual trigger usar?
- [ ] processingTime = "1 hour"
- [x] availableNow = True
- [ ] continuous = "1 second"
- [ ] Nenhum trigger
> `availableNow = True` processa tudo o que estiver disponível no momento (em vários micro-lotes, se preciso) e **encerra** o stream. Um job de hora em hora liga, processa o novo e desliga. `processingTime = "1 hour"` manteria o stream e o cluster ligados o tempo todo, disparando a cada hora; `continuous` é para baixa latência e nunca para; sem trigger, o stream também fica rodando.

Q d=2
Qual é a principal vantagem do modo file notification do Auto Loader sobre directory listing?
- [ ] Não precisa de checkpoint
- [x] Escala melhor para diretórios com milhões de arquivos, usando eventos da nuvem
- [ ] Permite ler arquivos atualizados no lugar
- [ ] Dispensa o schemaLocation
> No modo *directory listing* (padrão), o Auto Loader lista a pasta a cada execução para achar arquivos novos, o que fica lento com milhões de arquivos. No modo *file notification*, ele assina os eventos da nuvem (filas como AWS SNS/SQS ou Azure Event Grid), que avisam quando um arquivo chega, sem listar a pasta. O checkpoint e o `schemaLocation` continuam necessários nos dois modos.

Q d=2
Ao ler CSV com spark.read, qual combinação de opções lê a primeira linha como cabeçalho e infere os tipos?
- [ ] .option("headers", True).option("schema", "infer")
- [x] .option("header", "true").option("inferSchema", "true")
- [ ] .option("firstRow", "header").option("types", "auto")
- [ ] .schema("infer").header(True)
> As opções corretas são `header` (a primeira linha traz os nomes das colunas) e `inferSchema` (o Spark lê os dados e adivinha os tipos). Os valores podem ser o texto `"true"` ou `True`. As outras alternativas usam nomes de opções que não existem (`headers`, `firstRow`, `types`) ou métodos que não existem no leitor.

Q d=2
Um arquivo JSON contém um único array formatado em várias linhas. Como lê-lo corretamente?
- [ ] spark.read.text(path)
- [x] spark.read.option("multiLine", "true").json(path)
- [ ] spark.read.option("mode", "FAILFAST").json(path)
- [ ] spark.read.json(path) já lê corretamente
> Por padrão, o leitor de JSON espera **um objeto JSON por linha** do arquivo (o formato JSON Lines). Um arquivo com um único array formatado em várias linhas não segue isso, e o conteúdo iria para a coluna `_corrupt_record` (registro corrompido). A opção `multiLine` manda ler cada arquivo como um documento JSON inteiro. `mode FAILFAST` só faria falhar mais cedo, e `read.text` leria o texto bruto, sem interpretar o JSON.

Q d=2
Qual modo de leitura coloca linhas malformadas na coluna _corrupt_record sem falhar?
- [x] PERMISSIVE
- [ ] DROPMALFORMED
- [ ] FAILFAST
- [ ] IGNORE
> `PERMISSIVE` é o modo padrão: quando uma linha está malformada, ele a mantém, coloca NULL (vazio) nos campos que não conseguiu ler e guarda o texto original na coluna `_corrupt_record`, sem interromper a leitura. `DROPMALFORMED` descarta a linha ruim, `FAILFAST` interrompe a leitura no primeiro erro, e `IGNORE` não existe.

Q d=2
Como obter o caminho do arquivo de origem de cada linha ao ler arquivos no Databricks?
- [ ] input_file_name() é a única forma
- [x] Selecionando _metadata.file_path
- [ ] Usando a coluna _source
- [ ] Lendo o _delta_log
> `_metadata` é uma coluna oculta que o Databricks oferece ao ler arquivos. Ela é uma *struct* (uma coluna com campos dentro) com `file_path` (caminho), `file_name` (nome), `file_size` (tamanho) e `file_modification_time` (data de modificação). Ela só aparece quando você a pede, por exemplo `SELECT *, _metadata.file_path`. `input_file_name()` existe, mas não é a única forma (e está sendo descontinuada); `_source` não existe.

Q d=2
Uma empresa quer ingerir dados do Salesforce com o mínimo de código e manutenção. O que usar?
- [ ] Um notebook com requests chamando a API a cada hora
- [x] Um conector gerenciado do Lakeflow Connect
- [ ] COPY INTO apontando para o Salesforce
- [ ] Auto Loader
> O Lakeflow Connect oferece conectores **gerenciados** para sistemas SaaS (software usado pela internet, como o Salesforce) e bancos de dados. A plataforma cuida da autenticação, da ingestão incremental (só o que mudou) e das mudanças de schema. Um notebook chamando a API exige código e manutenção; `COPY INTO` e Auto Loader leem **arquivos**, não se conectam ao Salesforce.

Q d=2
Ao ler um banco via JDBC, quais opções paralelizam a leitura?
- [ ] fetchsize e batchsize
- [x] partitionColumn, lowerBound, upperBound e numPartitions
- [ ] numPartitions apenas
- [ ] dbtable e query juntas
> JDBC é o padrão de conexão com bancos de dados. Sem opções extras, o Spark lê a tabela inteira por uma única conexão. Com `partitionColumn` (uma coluna numérica ou de data), `lowerBound` e `upperBound` (o menor e o maior valor dessa coluna) e `numPartitions` (em quantos pedaços dividir), ele divide a faixa de valores e faz várias consultas em paralelo. `numPartitions` sozinho não basta; `fetchsize` e `batchsize` só ajustam quantas linhas viajam por vez.

Q d=2
Por que usar dbutils.secrets.get para a senha de um JDBC em vez de escrevê-la no código?
- [ ] Porque é mais rápido
- [x] Para não expor a credencial; o valor também aparece como [REDACTED] nas saídas
- [ ] Porque JDBC não aceita senha em texto
- [ ] Porque secrets criptografam a conexão de rede
> `dbutils.secrets.get` busca a senha num *secret scope* (um cofre de segredos), e o código só guarda o nome do segredo. Assim a credencial não fica no notebook nem no Git, e o Databricks troca o valor por `[REDACTED]` (ocultado) se ele aparecer na saída. Não tem a ver com velocidade nem com a criptografia da conexão, que é outra configuração.

Q d=2
Uma área quer consultar ocasionalmente uma tabela de um PostgreSQL sem copiar dados para o lakehouse. Qual recurso atende?
- [ ] COPY INTO
- [x] Lakehouse Federation (foreign catalog)
- [ ] Auto Loader
- [ ] Delta Sharing
> O Lakehouse Federation cria um *foreign catalog* (catálogo externo) no Unity Catalog que aponta para o banco de dados externo. As consultas são enviadas ao PostgreSQL e os dados são lidos lá mesmo, sem cópia, com as permissões do UC. `COPY INTO` e Auto Loader copiam arquivos para o lakehouse; o Delta Sharing é para compartilhar dados **com** outras organizações.

Q d=2
Uma coluna STRING contém JSON. Como extrair o campo aninhado cliente.nome em SQL no Databricks?
- [ ] SELECT raw.cliente.nome
- [x] SELECT raw:cliente.nome
- [ ] SELECT raw->cliente->nome
- [ ] SELECT json(raw).cliente.nome
> No Databricks, os **dois-pontos** entram num texto que contém JSON: `raw:cliente.nome` lê o campo `nome` dentro de `cliente`. Isso também vale para o tipo VARIANT, feito para dados semiestruturados. O **ponto** (`raw.cliente.nome`) só funciona quando a coluna já é uma STRUCT (uma coluna com campos de verdade), e não num texto. A seta `->` e a função `json()` não existem com esse uso.

Q d=2
Qual função transforma um array em várias linhas, mantendo linhas cujo array é vazio ou nulo?
- [ ] explode
- [x] explode_outer
- [ ] flatten
- [ ] inline
> Um *array* é uma lista dentro de uma célula. `explode` cria uma linha por elemento da lista, mas faz sumir as linhas cujo array está vazio ou nulo. `explode_outer` faz o mesmo, mas mantém essas linhas, com NULL no lugar do elemento. `flatten` junta uma lista de listas numa lista só, sem criar linhas; `inline` explode arrays de structs em colunas, e também descarta os vazios.

Q d=2
Qual é a diferença entre STREAM(tabela) e ler a mesma tabela sem STREAM em um pipeline declarativo?
- [ ] Nenhuma
- [x] STREAM lê apenas dados novos de forma incremental; sem STREAM, lê a tabela inteira em lote
- [ ] STREAM só funciona com Kafka
- [ ] Sem STREAM a leitura é incremental
> Num pipeline declarativo (Lakeflow Spark Declarative Pipelines), `STREAM(tabela)` lê a tabela como **fluxo**: a cada atualização, pega só as linhas novas desde a última vez. Sem `STREAM`, a leitura é em **lote** e lê a tabela inteira toda vez. `STREAM` funciona com qualquer fonte que permita leitura em fluxo, não só Kafka.

Q d=2
Um stream lê uma tabela Delta que recebe UPDATEs ocasionais. O stream falha. Qual opção ignora esses commits?
- [ ] ignoreDeletes
- [x] skipChangeCommits
- [ ] mergeSchema
- [ ] readChangeFeed
> Um stream que lê uma tabela Delta espera que ela só receba linhas novas (*append*). Quando um UPDATE ou DELETE muda linhas antigas, o stream falha, porque não sabe o que fazer com a mudança. `skipChangeCommits` manda ignorar esses commits de alteração e seguir processando só as inserções. `ignoreDeletes` só tolera exclusões de partição inteira; `readChangeFeed` lê o feed de mudanças, uma outra técnica.

Q d=2
Que informação o checkpoint de um stream guarda?
- [ ] Uma cópia completa dos dados de saída
- [x] Offsets/arquivos já processados e estado, permitindo retomar com exactly-once
- [ ] Apenas o schema da tabela de destino
- [ ] Logs do driver
> O *checkpoint* é a "memória" do stream, guardada numa pasta. Ele registra os *offsets* (até onde cada fonte foi lida, ou quais arquivos já foram processados), os commits de saída e o **estado** de agregações em andamento. Com ele, o stream retoma exatamente de onde parou, sem perder nem repetir dados (*exactly-once*, exatamente uma vez). Ele não guarda cópia dos dados de saída.

Q d=2
Em qual situação COPY INTO é preferível ao Auto Loader?
- [ ] Ingestão contínua de milhões de arquivos por dia
- [x] Cargas incrementais em SQL de alguns milhares de arquivos, sem precisar de streaming
- [ ] Quando a evolução de schema é frequente e complexa
- [ ] Quando se precisa de file notification
> `COPY INTO` é um comando SQL simples e idempotente (não duplica ao rodar de novo), bom para cargas periódicas de até alguns milhares de arquivos. O Auto Loader é mais indicado para volumes grandes e contínuos (milhões de arquivos), evolução de schema complexa e o modo *file notification* (avisos de chegada de arquivo vindos da nuvem).

Q d=3
Qual é o papel da camada silver na arquitetura medallion?
- [ ] Guardar os dados exatamente como chegaram
- [x] Guardar dados limpos, tipados, validados e deduplicados
- [ ] Guardar apenas agregados para dashboards
- [ ] Guardar backups do bronze
> A arquitetura *medallion* (medalhão) organiza os dados em camadas. **Bronze**: dados brutos, exatamente como chegaram. **Silver**: dados limpos, com tipos corretos, validados e sem duplicatas. **Gold**: dados agregados e prontos para o negócio, como os usados em painéis. Guardar os dados como chegaram é papel da bronze, e agregados para painéis são papel da gold.

Q d=3
Qual join retorna apenas as linhas da tabela da esquerda que NÃO têm correspondência na direita?
- [ ] left_semi
- [x] left_anti
- [ ] left_outer
- [ ] cross
> Num join, a tabela "da esquerda" é a principal e a "da direita" é a comparada. `left_anti` devolve só as linhas da esquerda **sem** par na direita (como um `NOT EXISTS`). `left_semi` devolve as que **têm** par; `left_outer` devolve todas da esquerda, com nulos quando não há par; `cross` combina todas as linhas com todas.

Q d=3
Qual join retorna linhas da esquerda que têm correspondência, sem duplicá-las nem trazer colunas da direita?
- [x] left_semi
- [ ] inner
- [ ] left_anti
- [ ] full
> `left_semi` funciona como um filtro `EXISTS` ("existe correspondência?"): devolve cada linha da esquerda que tem pelo menos um par na direita, uma única vez, e só com as colunas da esquerda. Um `inner` join repetiria a linha para cada par e traria colunas das duas tabelas; `left_anti` faz o contrário; `full` traz tudo dos dois lados.

Q d=3
Uma tabela de dimensão de 2 MB é unida a uma tabela de fatos de 500 GB. Como evitar o shuffle da tabela grande?
- [ ] Aumentar spark.sql.shuffle.partitions
- [x] Usar broadcast join da dimensão
- [ ] Fazer um full outer join
- [ ] Reparticionar a tabela de fatos por 1
> No *broadcast join*, uma cópia inteira da tabela pequena (aqui, 2 MB) vai para cada executor (máquina de trabalho), e a tabela grande não precisa trocar de máquina, sem *shuffle* (embaralhamento pela rede). Abaixo de 10 MB (o limite `spark.sql.autoBroadcastJoinThreshold`), o Spark já faz isso sozinho. Aumentar as partições de shuffle não evita o shuffle, e reparticionar 500 GB em 1 partição seria desastroso.

Q d=3
Como manter apenas o registro mais recente por id_cliente?
- [ ] dropDuplicates() sem argumentos
- [x] ROW_NUMBER() OVER (PARTITION BY id_cliente ORDER BY data DESC) e filtrar = 1
- [ ] DISTINCT id_cliente
- [ ] GROUP BY id_cliente com first() sem ordenação
> `ROW_NUMBER() OVER (PARTITION BY id_cliente ORDER BY data DESC)` numera 1, 2, 3... as linhas de cada cliente, da mais recente para a mais antiga. Filtrando o número 1, fica a mais recente, com critério garantido. `dropDuplicates()` sem argumentos só remove linhas totalmente iguais, e com colunas mantém uma linha qualquer; `first()` sem ordenação também pega uma linha qualquer; `DISTINCT id_cliente` perde as outras colunas.

Q d=3
Qual é o resultado de rank() e dense_rank() para valores 100, 100, 90?
- [ ] rank: 1,2,3; dense_rank: 1,1,2
- [x] rank: 1,1,3; dense_rank: 1,1,2
- [ ] rank: 1,1,2; dense_rank: 1,1,3
- [ ] Ambos 1,2,3
> Com os valores 100, 100 e 90, o empate divide a primeira posição. `rank` **pula** a posição seguinte depois de um empate: 1, 1, 3. `dense_rank` **não pula**: 1, 1, 2. Para comparação, `row_number` daria 1, 2, 3, desempatando sem critério.

Q d=3
Um DataFrame tem as transformações filter e withColumn. Quando o Spark executa o processamento?
- [ ] Imediatamente, em cada transformação
- [x] Só quando uma ação é chamada (count, collect, write, display)
- [ ] Ao criar a SparkSession
- [ ] Ao final do notebook
> No Spark, **transformações** (como `filter` e `withColumn`) são *lazy* (preguiçosas): só anotam o que fazer num plano. O processamento só acontece quando uma **ação** pede um resultado: `count` (contar), `collect` (trazer as linhas), `write` (gravar) ou `display` (mostrar). Isso permite ao otimizador olhar o plano inteiro antes de executar.

Q d=3
Um MERGE falha com erro de várias linhas da origem casando com a mesma linha do destino. Como resolver?
- [ ] Trocar MERGE por INSERT OVERWRITE
- [x] Deduplicar a origem para ter no máximo uma linha por chave
- [ ] Usar WHEN NOT MATCHED BY SOURCE
- [ ] Ativar mergeSchema
> O MERGE compara cada linha da origem com o destino pela chave. Se duas linhas da origem casam com a mesma linha do destino, ele não sabe qual aplicar e falha. A solução é **deduplicar a origem** antes, deixando no máximo uma linha por chave (por exemplo, com `ROW_NUMBER` e ficando com a mais recente). `NOT MATCHED BY SOURCE` trata outra situação, e `mergeSchema` é sobre colunas novas.

Q d=3
Qual cláusula do MERGE remove do destino as linhas que não existem mais na origem?
- [ ] WHEN MATCHED THEN DELETE
- [x] WHEN NOT MATCHED BY SOURCE THEN DELETE
- [ ] WHEN NOT MATCHED THEN DELETE
- [ ] DELETE WHERE NOT EXISTS
> `WHEN NOT MATCHED BY SOURCE` trata as linhas do **destino** que não têm correspondência na **origem**, e `THEN DELETE` as apaga. `WHEN MATCHED THEN DELETE` apagaria as que existem nos dois lados; `WHEN NOT MATCHED` (sem BY SOURCE) trata as linhas novas da origem e só permite INSERT.

Q d=3
Um append em uma tabela Delta falha porque o DataFrame tem uma coluna a mais. Qual opção permite adicionar a coluna?
- [ ] overwriteSchema = true com mode append
- [x] mergeSchema = true
- [ ] inferSchema = true
- [ ] ignoreChanges = true
> O Delta aplica *schema enforcement* (o schema é imposto): ele recusa gravações com colunas que a tabela não tem, para proteger a tabela. A opção `mergeSchema = true` autoriza a *schema evolution* (evolução do schema) e acrescenta a coluna nova. `overwriteSchema` troca o schema inteiro e só funciona com o modo overwrite; `inferSchema` é de leitura de CSV; `ignoreChanges` é de streaming.

Q d=3
Como consultar a tabela como estava na versão 5?
- [ ] SELECT * FROM t@history(5)
- [x] SELECT * FROM t VERSION AS OF 5
- [ ] RESTORE t TO 5 e depois SELECT
- [ ] SELECT * FROM t WHERE _version = 5
> O *time travel* (viagem no tempo) do Delta lê a tabela como estava no passado: `VERSION AS OF 5` (pela versão), `TIMESTAMP AS OF '...'` (por data e hora) ou o atalho `t@v5`. Isso só **consulta**. `RESTORE` **altera** a tabela, voltando-a à versão escolhida, o que é mais do que a pergunta pede. `@history(5)` e a coluna `_version` não existem.

Q d=3
Depois de VACUUM com retenção padrão, uma consulta VERSION AS OF de 30 dias atrás falha. Por quê?
- [ ] VACUUM apaga o _delta_log
- [x] Os arquivos de dados daquela versão foram removidos, pois eram mais antigos que a retenção de 7 dias
- [ ] Time travel só funciona por 24 horas
- [ ] VACUUM converte a tabela para Parquet
> `VACUUM` apaga os arquivos de dados que não fazem mais parte da versão atual e que são mais antigos que a retenção (7 dias por padrão). As versões antigas dependem desses arquivos; sem eles, o time travel para 30 dias atrás falha. O `_delta_log` continua lá, mas os dados a que ele aponta sumiram. O time travel não tem limite fixo de 24 horas, e a tabela continua Delta.

Q d=3
Qual comando desfaz um DELETE acidental voltando a tabela para uma versão anterior?
- [ ] ROLLBACK TABLE t
- [x] RESTORE TABLE t TO VERSION AS OF n
- [ ] UNDROP TABLE t
- [ ] VACUUM t
> `RESTORE TABLE t TO VERSION AS OF n` volta a tabela ao conteúdo da versão `n`, criando um **novo** commit; o histórico continua inteiro, e até o restore pode ser desfeito. `UNDROP` serve para outra coisa: recuperar uma tabela apagada com `DROP`. `ROLLBACK TABLE` não existe, e `VACUUM` apaga arquivos antigos.

Q d=3
Qual objeto guarda resultados pré-calculados que são atualizados pelo Databricks, ideal para agregações caras consultadas com frequência?
- [ ] View
- [ ] Temp view
- [x] Materialized view
- [ ] CTE
> Uma *materialized view* (MV, visão materializada) guarda o resultado de uma consulta e o Databricks o atualiza, de forma incremental quando possível. Consultas a ela leem o resultado pronto, o que é ótimo para agregações caras. Uma view comum é só uma consulta salva, recalculada a cada uso; uma temp view também, e só dura a sessão; uma CTE só existe dentro de uma consulta.

Q d=3
Qual é a diferença entre uma view e uma temp view?
- [ ] Temp views guardam dados
- [x] Temp views existem só na sessão atual e não são registradas no catálogo
- [ ] Views só funcionam em SQL warehouses
- [ ] Não há diferença
> Uma **view** é uma consulta salva no catálogo, que todos com permissão podem usar e que continua existindo. Uma **temp view** (view temporária) existe só na sessão atual (o seu notebook conectado) e não fica registrada no catálogo. Nenhuma das duas guarda dados: ambas recalculam a consulta a cada uso.

Q d=3
Em um pipeline declarativo, qual expectation descarta as linhas inválidas e continua?
- [ ] EXPECT (cond)
- [x] EXPECT (cond) ON VIOLATION DROP ROW
- [ ] EXPECT (cond) ON VIOLATION FAIL UPDATE
- [ ] CONSTRAINT CHECK (cond)
> Uma *expectation* é uma regra de qualidade num pipeline declarativo. `EXPECT (cond) ON VIOLATION DROP ROW` descarta as linhas que violam a regra, registra a contagem nas métricas e segue. `EXPECT (cond)` sozinha só avisa (mantém a linha e registra); `ON VIOLATION FAIL UPDATE` interrompe a atualização; `CONSTRAINT CHECK` é a restrição de tabela Delta, que faz a gravação falhar.

Q d=3
Qual decorator Python faz a atualização do pipeline falhar quando um registro viola a regra?
- [ ] @dp.expect
- [ ] @dp.expect_or_drop
- [x] @dp.expect_or_fail
- [ ] @dp.expect_all
> Em Python, as expectations são *decorators* (linhas com `@` acima da função que define a tabela). `@dp.expect_or_fail` faz a atualização falhar quando um registro viola a regra. `@dp.expect` só avisa e mantém a linha; `@dp.expect_or_drop` descarta a linha; `@dp.expect_all` aplica várias regras de uma vez, no modo de aviso.

Q d=3
Quando usar streaming table em vez de materialized view em um pipeline declarativo?
- [x] Para ingestão incremental de fontes append-only, como arquivos com Auto Loader
- [ ] Para joins com dimensões que mudam
- [ ] Para agregações que precisam ser recalculadas por completo
- [ ] Nunca, MVs substituem streaming tables
> Uma *streaming table* processa cada linha nova uma única vez e acrescenta ao resultado: ideal para ingestão incremental de fontes que só recebem dados novos (*append-only*), como arquivos lidos pelo Auto Loader. Uma *materialized view* recalcula o resultado e lida bem com fontes que mudam, por isso é a escolha para joins com dimensões que mudam e agregações completas.

Q d=3
Qual comando aplica um feed de CDC com deletes e ordem fora de sequência, mantendo histórico SCD tipo 2?
- [ ] MERGE INTO com WHEN MATCHED
- [x] AUTO CDC (APPLY CHANGES) com STORED AS SCD TYPE 2
- [ ] COPY INTO com mergeSchema
- [ ] INSERT OVERWRITE
> CDC (*change data capture*) é um fluxo de mudanças vindo de um sistema de origem: inserções, atualizações e exclusões. SCD tipo 2 (*slowly changing dimension*) guarda o histórico de cada registro, com uma linha por versão. `AUTO CDC` (antes chamado `APPLY CHANGES`) usa `KEYS` (a chave do registro) e `SEQUENCE BY` (a coluna que ordena os eventos), trata exclusões e eventos fora de ordem, e com `STORED AS SCD TYPE 2` mantém as colunas `__START_AT` e `__END_AT` (início e fim de validade de cada versão). Um MERGE comum exigiria escrever toda essa lógica à mão.

Q d=3
Em AUTO CDC, para que serve SEQUENCE BY?
- [ ] Define a chave primária
- [x] Define a ordem lógica dos eventos para tratar eventos fora de ordem
- [ ] Define a partição da tabela
- [ ] Define o intervalo do trigger
> `SEQUENCE BY` diz qual coluna (por exemplo, a data e hora do evento) define a ordem lógica das mudanças. Assim, se um evento antigo chegar depois de um mais novo, o `AUTO CDC` percebe e não deixa o antigo sobrescrever o estado atual. A chave primária é definida por `KEYS`, não por `SEQUENCE BY`.

Q d=3
Qual é a diferença entre development mode e production mode em pipelines declarativos?
- [ ] Production mode não grava dados
- [x] Development reutiliza o cluster e desativa retries automáticos; production reinicia em falhas e encerra o cluster ao fim
- [ ] Development não aplica expectations
- [ ] São iguais, só muda o nome
> No modo **development**, o pipeline reaproveita o cluster entre execuções (para você testar mais rápido) e não tenta de novo automaticamente quando falha, para você ver o erro logo. No modo **production**, ele tenta de novo em falhas (para se recuperar de problemas passageiros) e desliga o cluster ao terminar, economizando. Os dois gravam dados e aplicam expectations.

Q d=3
Qual configuração define o número de partições após um shuffle em joins e agregações?
- [ ] spark.sql.files.maxPartitionBytes
- [x] spark.sql.shuffle.partitions
- [ ] spark.default.parallelism.files
- [ ] spark.sql.autoBroadcastJoinThreshold
> Depois de um *shuffle* (troca de dados entre máquinas, que acontece em joins e agregações), o resultado é dividido em `spark.sql.shuffle.partitions` partições, 200 por padrão. Com o AQE (*Adaptive Query Execution*, execução adaptativa) ligado, o Spark ainda junta sozinho as partições pequenas demais. `maxPartitionBytes` vale para a leitura de arquivos, e `autoBroadcastJoinThreshold` é o limite do broadcast.

Q d=3
Por que funções nativas do Spark são preferíveis a UDFs Python comuns?
- [ ] UDFs Python não funcionam no Databricks
- [x] UDFs Python serializam dados linha a linha entre JVM e Python, ficando mais lentas, e são opacas ao otimizador
- [ ] Funções nativas aceitam mais tipos
- [ ] UDFs Python não aceitam colunas nulas
> Uma UDF Python (função escrita em Python pelo usuário) faz cada linha viajar do motor do Spark, que roda na JVM (a plataforma Java), para o Python e de volta: essa conversão (serialização) é lenta. Além disso, a UDF é uma "caixa-preta" que o otimizador não consegue melhorar. Funções nativas rodam dentro do motor otimizado e podem ser aceleradas pelo Photon (o motor de execução acelerado do Databricks, escrito para processar muitas linhas de uma vez). Se precisar mesmo de Python, prefira a *pandas UDF*, que processa lotes de linhas de uma vez (vetorizada).

Q d=3
O que faz GROUP BY ALL?
- [ ] Agrupa por todas as colunas da tabela
- [x] Agrupa por todas as expressões do SELECT que não são agregações
- [ ] Gera subtotais como ROLLUP
- [ ] Remove duplicatas
> `GROUP BY ALL` olha o SELECT e agrupa por todas as expressões que **não** são agregações (como `sum` ou `count`). Em `SELECT estado, cidade, sum(valor) ... GROUP BY ALL`, o agrupamento é por `estado` e `cidade`. Ele não usa todas as colunas da tabela, não gera subtotais como o ROLLUP e não remove duplicatas por si só.

Q d=4
Uma tarefa de limpeza deve rodar sempre ao final, mesmo que tarefas anteriores falhem. Qual run_if usar?
- [ ] ALL_SUCCESS
- [ ] NONE_FAILED
- [x] ALL_DONE
- [ ] AT_LEAST_ONE_SUCCESS
> O `run_if` decide se uma tarefa roda, olhando o resultado das tarefas de que ela depende. `ALL_DONE` roda quando todas terminam, **com ou sem falha**, como o "faça de qualquer jeito" no fim de um programa: perfeito para limpeza. `ALL_SUCCESS` (o padrão) exige que todas deem certo; `NONE_FAILED` não roda se alguma falhou; `AT_LEAST_ONE_SUCCESS` exige ao menos um sucesso.

Q d=4
Uma tarefa de alerta deve rodar somente se alguma tarefa anterior falhar. Qual run_if?
- [ ] ALL_DONE
- [x] AT_LEAST_ONE_FAILED
- [ ] NONE_FAILED
- [ ] ALL_SUCCESS
> `AT_LEAST_ONE_FAILED` ("pelo menos uma falhou") faz a tarefa rodar só quando alguma dependência falhou, o que é ideal para alertas. `ALL_DONE` rodaria sempre, mesmo sem falha; `NONE_FAILED` e `ALL_SUCCESS` rodam justamente quando nada falhou.

Q d=4
Como uma tarefa de notebook passa um valor calculado para uma tarefa seguinte no mesmo job?
- [ ] Gravando em uma variável global Python
- [x] dbutils.jobs.taskValues.set na primeira e taskValues.get (ou {{tasks.x.values.chave}}) na segunda
- [ ] dbutils.widgets.set
- [ ] spark.conf.set
> Cada tarefa de um job roda em processo separado, então uma variável Python de uma tarefa não existe na outra. O mecanismo próprio são os *task values* (valores de tarefa): `dbutils.jobs.taskValues.set(key=..., value=...)` publica na primeira tarefa; a seguinte lê com `taskValues.get(taskKey=..., key=...)` ou com a referência `{{tasks.x.values.chave}}`, que o Databricks troca pelo valor na hora. Widgets e `spark.conf` não passam valores entre tarefas.

Q d=4
O que acontece ao chamar dbutils.jobs.taskValues.get fora de um job sem informar debugValue?
- [ ] Retorna None
- [x] Lança um TypeError pedindo debugValue
- [ ] Retorna o último valor salvo
- [ ] Executa o job
> Fora de um job (quando você roda o notebook à mão), não existe tarefa anterior que tenha publicado o valor. Por isso o `get` exige o parâmetro `debugValue` (valor de depuração), devolvido nesse caso; sem ele, a chamada lança um `TypeError` (um tipo de erro do Python). Assim o mesmo código funciona no teste interativo e no job.

Q d=4
Qual tipo de tarefa permite executar ramos diferentes conforme o número de linhas carregadas?
- [ ] For each
- [x] If/else condition
- [ ] Run job
- [ ] Pipeline
> A tarefa **If/else condition** compara dois valores, como `{{tasks.ingestao.values.linhas}} > 100` (uma referência que o Databricks troca pelo número publicado pela tarefa `ingestao`), e libera só o ramo `true` (verdadeiro) ou `false` (falso). **For each** repete uma tarefa para cada item de uma lista; **Run job** chama outro job; **Pipeline** roda um pipeline declarativo.

Q d=4
Um job precisa processar a mesma lógica para cada país de uma lista. Qual recurso usar?
- [ ] Criar uma tarefa por país manualmente
- [x] Tarefa For each com a lista como entrada e {{input}} no parâmetro
- [ ] Um trigger contínuo
- [ ] dbutils.notebook.exit
> A tarefa **For each** ("para cada") recebe uma lista de entrada e roda a tarefa de dentro uma vez por item, com um limite configurável de execuções simultâneas. O item atual chega pela referência `{{input}}`, que você passa como parâmetro. Criar uma tarefa por país à mão não escala; um trigger contínuo é sobre **quando** o job roda; `dbutils.notebook.exit` só encerra um notebook devolvendo um valor.

Q d=4
Um job de 6 tarefas falhou na tarefa 5. Como reexecutar apenas o necessário?
- [ ] Run now com todas as tarefas
- [x] Repair run, que reexecuta as tarefas com falha e suas dependentes
- [ ] Clonar o job
- [ ] Aumentar retries e rodar de novo
> *Repair run* (reparar execução) reexecuta só as tarefas que falharam e as que dependem delas, aproveitando os resultados das tarefas que já deram certo. Economiza tempo e dinheiro. *Run now* refaria tudo; aumentar *retries* (novas tentativas) não ajuda se o erro não for passageiro; clonar o job não reexecuta nada.

Q d=4
Arquivos chegam em um volume em horários imprevisíveis e precisam ser processados logo. Qual gatilho do job usar?
- [ ] Scheduled a cada minuto
- [x] File arrival
- [ ] Continuous
- [ ] Manual
> O gatilho **File arrival** (chegada de arquivo) monitora um local, como um volume, e dispara o job quando novos arquivos aparecem. Um agendamento a cada minuto rodaria à toa quase sempre; **Continuous** mantém o job rodando sem parar; **Manual** depende de alguém clicar.

Q d=4
O que significa a expressão Quartz 0 30 2 * * ? em um agendamento?
- [ ] A cada 30 minutos, das 2h às 3h
- [x] Todos os dias às 02:30
- [ ] Dia 30 de cada mês às 2h
- [ ] A cada 2 horas e 30 minutos
> O Quartz (o formato de agendamento do Databricks) tem seis campos: segundos, minutos, horas, dia do mês, mês e dia da semana. Em `0 30 2 * * ?`: segundo 0, minuto 30, hora 2, qualquer dia do mês (asterisco), qualquer mês (asterisco) e "sem valor específico" para o dia da semana (`?`). Ou seja, todos os dias às 02:30:00.

Q d=4
Como um parâmetro de job chega a uma tarefa de notebook?
- [ ] Como variável de ambiente
- [x] Como widget, lido com dbutils.widgets.get("nome")
- [ ] Via spark.conf
- [ ] Como argumento de sys.argv
> Os parâmetros de job e de tarefa chegam ao notebook como *widgets* (campos de parâmetro do notebook), e você os lê com `dbutils.widgets.get("nome")`, que devolve o valor como texto. Variáveis de ambiente, `spark.conf` e `sys.argv` (os argumentos de linha de comando de um script Python) não são o caminho usado em tarefas de notebook.

Q d=4
Qual referência dinâmica devolve o valor de um parâmetro de job chamado ambiente?
- [ ] ${job.ambiente}
- [x] {{job.parameters.ambiente}}
- [ ] {{params.ambiente}}
- [ ] $ambiente
> As referências dinâmicas de jobs usam chaves duplas e são trocadas pelo valor real na hora da execução. Para parâmetros de job, a forma é `{{job.parameters.nome}}`; aqui, `{{job.parameters.ambiente}}`. `${...}` é a sintaxe de variáveis de bundle, resolvida na implantação; `{{params.ambiente}}` e `$ambiente` não existem.

Q d=4
Qual é a diferença entre %run e dbutils.notebook.run?
- [ ] Nenhuma
- [x] %run executa no mesmo contexto (variáveis ficam disponíveis); notebook.run executa em contexto separado e retorna o exit
- [ ] notebook.run executa no mesmo contexto
- [ ] %run aceita timeout e parâmetros complexos
> `%run ./outro` executa o outro notebook **dentro** do seu, no mesmo contexto: as variáveis e funções definidas lá ficam disponíveis aqui, como se você tivesse colado o código. `dbutils.notebook.run("./outro", ...)` cria uma execução **separada**, aceita parâmetros e tempo limite, e devolve só o valor passado em `dbutils.notebook.exit(...)`; as variáveis do outro não aparecem no seu.

Q d=4
Quando retries em uma tarefa ajudam?
- [ ] Erros de sintaxe no código
- [x] Falhas transitórias, como problemas momentâneos de rede ou de cluster
- [ ] Erros de permissão
- [ ] Schema incompatível
> *Retries* (novas tentativas) ajudam em falhas **passageiras**, como uma instabilidade de rede ou uma máquina da nuvem que demorou a responder: tentar de novo costuma funcionar. Erros **determinísticos**, que acontecem sempre do mesmo jeito (erro de sintaxe, falta de permissão, schema incompatível), voltam a falhar em toda tentativa e precisam de correção.

Q d=4
Em produção, como um job deve ser executado do ponto de vista de identidade?
- [ ] Como o usuário que criou o job
- [x] Como um service principal (run as)
- [ ] Como admin do workspace
- [ ] Sem identidade
> Um *service principal* é uma identidade de máquina, não de pessoa. Rodar o job "como" ele (*run as*) faz o job não depender de alguém: se a pessoa sair da empresa ou perder acesso, o job continua. E permite dar só as permissões necessárias (princípio do menor privilégio). Rodar como o criador ou como admin liga o job a uma pessoa ou dá poder demais.

Q d=4
Qual tipo de tarefa orquestra um pipeline declarativo dentro de um job?
- [ ] Notebook com %run
- [x] Pipeline task
- [ ] SQL task
- [ ] Condition task
> A **Pipeline task** (tarefa de pipeline) dispara uma atualização de um pipeline declarativo dentro de um job, com a opção de *full refresh* (reprocessar tudo do zero). Assim, o pipeline entra na sequência de tarefas e nas dependências do job. Um notebook com `%run`, uma SQL task ou uma Condition task não atualizam um pipeline.

Q d=4
Duas tarefas dependem de um ramo de condição que não foi escolhido. Qual estado elas recebem?
- [ ] Failed
- [x] Excluded
- [ ] Upstream failed
- [ ] Succeeded
> Quando uma tarefa If/else escolhe um ramo, as tarefas do outro ramo não rodam e ficam com o estado **Excluded** (excluído). Isso não é falha: o job pode terminar com sucesso. Por isso, uma tarefa depois de um if/else costuma usar `run_if: NONE_FAILED` (nenhuma falhou), que aceita dependências excluídas.

Q d=4
Qual opção controla quantas execuções do mesmo job podem rodar ao mesmo tempo?
- [ ] Retries
- [x] Max concurrent runs
- [ ] Timeout
- [ ] Queue size
> *Max concurrent runs* (máximo de execuções simultâneas) limita quantas execuções do mesmo job podem rodar ao mesmo tempo; o padrão é 1. Se outra execução for disparada enquanto uma roda, ela é pulada ou, com a fila (*queue*) habilitada, espera a vez. *Retries* são novas tentativas, e *timeout* é o tempo máximo de uma execução.

Q d=5
Onde é feito o merge de um pull request ao usar Git folders?
- [ ] Na interface do Git folder do Databricks
- [x] No provedor Git (GitHub, GitLab, Azure DevOps...)
- [ ] Com databricks bundle deploy
- [ ] No catálogo do Unity Catalog
> Git folders (pastas Git do Databricks) permitem clonar um repositório, criar *branches* (ramos de trabalho), fazer *commit* (salvar uma mudança), *push* (enviar) e *pull* (receber). A revisão e o *merge* (juntar a mudança ao ramo principal) de um *pull request* (pedido de revisão) acontecem no provedor Git, como GitHub, GitLab ou Azure DevOps, e não no Databricks.

Q d=5
Qual comando valida a configuração de um bundle para o target prod?
- [ ] databricks bundle check prod
- [x] databricks bundle validate -t prod
- [ ] databricks bundle deploy --dry-run
- [ ] databricks validate bundle prod
> `databricks bundle validate -t prod` confere a configuração do bundle para o alvo (*target*) `prod`: sintaxe do arquivo, variáveis e recursos, sem implantar nada. `-t` escolhe o alvo. As outras alternativas usam comandos ou opções que não existem na CLI.

Q d=5
O que mode: development faz em um target de bundle?
- [x] Prefixa os recursos com [dev usuario], pausa agendamentos e permite deploys isolados por pessoa
- [ ] Impede o deploy
- [ ] Ativa run_as service principal
- [ ] Remove todas as variáveis
> Em `mode: development`, cada implantação ganha o prefixo `[dev seu_usuario]` nos nomes dos recursos e os agendamentos ficam pausados. Assim, cada desenvolvedor tem a sua cópia isolada e nenhum job de teste roda sozinho por engano. Esse modo não impede o deploy e não ativa um service principal.

Q d=5
Como sobrescrever a variável catalogo de um bundle na linha de comando?
- [ ] --set catalogo=prod
- [x] --var="catalogo=prod"
- [ ] -v catalogo:prod
- [ ] --variable catalogo prod
> A CLI do Databricks aceita `--var="nome=valor"` para definir uma variável do bundle só naquela execução. Esse valor tem a maior precedência: vence o valor definido no alvo e o `default` (padrão). As outras opções (`--set`, `-v`, `--variable`) não existem para isso.

Q d=5
No databricks.yml, como referenciar a variável catalogo dentro de um recurso?
- [ ] {{catalogo}}
- [x] ${var.catalogo}
- [ ] $catalogo
- [ ] {{var.catalogo}}
> Dentro do `databricks.yml`, uma variável do bundle é referenciada com `${var.nome}`, aqui `${var.catalogo}`, e o valor é trocado na implantação. As chaves duplas `{{ }}` são outra coisa: referências dinâmicas de jobs, trocadas na hora em que o job roda.

Q d=5
Qual é a ordem de precedência de variáveis de bundle, da maior para a menor?
- [ ] default, target, --var
- [x] --var na CLI, variável de ambiente BUNDLE_VAR_, valor no target, default
- [ ] target, default, --var
- [ ] Variável de ambiente, --var, default
> Do mais forte para o mais fraco: a opção `--var` na linha de comando; a variável de ambiente `BUNDLE_VAR_nome` (um valor configurado no sistema, comum em CI/CD); o valor definido dentro do alvo (*target*); e por fim o `default` declarado na variável. Quanto mais "perto" da execução, mais forte.

Q d=5
Qual comando implanta os recursos de um bundle no ambiente de produção?
- [ ] databricks bundle run -t prod
- [x] databricks bundle deploy -t prod
- [ ] databricks jobs create -t prod
- [ ] databricks bundle sync prod
> `databricks bundle deploy -t prod` implanta: envia os arquivos e cria ou atualiza os jobs e pipelines no alvo `prod`. `bundle run` **executa** um recurso que já foi implantado; `jobs create` cria um job avulso, fora do bundle; `bundle sync` só sincroniza arquivos.

Q d=5
Qual identidade usar em um pipeline de CI/CD que faz deploy de bundles?
- [ ] O token pessoal do líder técnico
- [x] Um service principal com OAuth M2M
- [ ] O usuário admin do workspace
- [ ] Nenhuma, o deploy é anônimo
> CI/CD é a automação que testa e entrega o código a cada mudança. Ela deve usar um *service principal* (identidade de máquina) com **OAuth M2M** (*machine-to-machine*, máquina para máquina), que gera tokens de curta duração sem envolver uma pessoa. O token pessoal de alguém ligaria a automação a essa pessoa e ao poder dela; usar o admin dá permissões demais.

Q d=5
Para que serve a seção targets em databricks.yml?
- [ ] Listar as tabelas de destino
- [x] Definir ambientes (dev, staging, prod) com hosts, modos e overrides próprios
- [ ] Definir os notebooks de teste
- [ ] Configurar o Git remoto
> Em `databricks.yml`, `targets` (alvos) define os ambientes para onde o bundle pode ser implantado, como dev, staging e prod. Cada alvo pode ter o seu workspace (host), modo (`development` ou `production`), variáveis e ajustes próprios. Não lista tabelas, não define testes e não configura o Git.

Q d=5
Qual comando remove do workspace os recursos criados por um bundle?
- [ ] databricks bundle delete
- [x] databricks bundle destroy
- [ ] databricks bundle clean
- [ ] databricks workspace rm
> `databricks bundle destroy` remove do workspace os jobs, pipelines e arquivos que o bundle implantou. Os comandos `bundle delete` e `bundle clean` não existem, e `workspace rm` apaga arquivos do workspace, mas não os jobs e pipelines.

Q d=5
Qual é a ação correta para trazer para seu Git folder as mudanças que colegas enviaram para a branch remota?
- [ ] Push
- [x] Pull
- [ ] Commit
- [ ] Reset
> *Pull* (puxar) busca as mudanças que os colegas enviaram para a branch remota e as integra à sua cópia local. *Push* (empurrar) faz o contrário, enviando as suas; *Commit* salva uma mudança localmente; *Reset* descarta ou desfaz mudanças locais.

Q d=5
Qual método de autenticação da CLI é recomendado para pessoas em vez de tokens pessoais?
- [ ] Senha do workspace
- [x] OAuth U2M com databricks auth login
- [ ] Chave SSH
- [ ] Cookie do navegador
> O recomendado para pessoas é o **OAuth U2M** (*user-to-machine*, usuário para máquina), com `databricks auth login`: você entra pelo navegador e a CLI recebe tokens de curta duração, renovados automaticamente. Os PATs (*personal access tokens*, tokens pessoais de longa duração) são considerados legados, porque um token que vaza continua valendo por muito tempo.

Q d=6
Na Spark UI, uma task de um stage leva 20 minutos enquanto a mediana é 10 segundos. Qual é o problema mais provável?
- [ ] Falta de memória no driver
- [x] Data skew (distribuição desigual de dados entre partições)
- [ ] Excesso de broadcast
- [ ] Cluster pequeno demais para todas as tasks
> Uma *task* (tarefa) processa uma partição (um pedaço dos dados). Se a mais lenta leva 20 minutos e a mediana (a do meio) leva 10 segundos, uma partição tem muito mais dados que as outras: é o *data skew* (desbalanceamento), em geral porque uma chave concentra muitas linhas. Falta de memória no driver derrubaria o job; um cluster pequeno deixaria **todas** as tasks lentas, não só uma.

Q d=6
A Spark UI mostra muito spill (memory e disk) em um stage. O que isso significa?
- [ ] Dados foram perdidos
- [x] As partições não cabiam na memória do executor e foram despejadas em disco, deixando o processamento mais lento
- [ ] O broadcast funcionou
- [ ] O cache está ativo
> *Spill* (derramamento) é quando uma partição não cabe na memória do executor e o Spark grava parte dela no disco para continuar. Nenhum dado é perdido, mas o disco é bem mais lento, então o processamento atrasa. Soluções: aumentar o número de partições (pedaços menores), reduzir os dados antes (filtrar, selecionar colunas) ou usar máquinas com mais memória.

Q d=6
Qual recurso do Spark lida automaticamente com skew em joins e junta partições pequenas após shuffle?
- [ ] Photon
- [x] Adaptive Query Execution (AQE)
- [ ] Delta caching
- [ ] Dynamic file pruning
> O AQE (*Adaptive Query Execution*, execução adaptativa) reotimiza o plano **durante** a execução, usando o tamanho real dos dados: divide partições gigantes em joins com *skew*, junta partições pequenas demais depois de um *shuffle* e pode trocar a estratégia de join. O Photon é um motor mais rápido, mas não replaneja; *Delta caching* acelera leituras; *dynamic file pruning* pula arquivos.

Q d=6
Qual é a recomendação atual para organizar dados de uma tabela grande consultada por filtros em diferentes colunas ao longo do tempo?
- [ ] Particionar por todas as colunas filtradas
- [x] Liquid clustering
- [ ] ZORDER em todas as colunas
- [ ] Não organizar
> *Liquid clustering* guarda juntas as linhas com valores parecidos nas colunas escolhidas, para que filtros leiam menos arquivos. Ele é flexível: dá para trocar as colunas sem reescrever a tabela, e é a recomendação atual em vez de partições e ZORDER na maioria dos casos. Particionar por muitas colunas gera arquivos minúsculos demais, e o ZORDER não é incremental: cada execução reescreve grande parte dos dados.

Q d=6
Como mudar as chaves de liquid clustering de uma tabela existente?
- [ ] Recriar a tabela com CTAS
- [x] ALTER TABLE t CLUSTER BY (nova_coluna)
- [ ] OPTIMIZE t ZORDER BY (nova_coluna)
- [ ] ALTER TABLE t PARTITION BY (nova_coluna)
> Para trocar as colunas de liquid clustering, use `ALTER TABLE t CLUSTER BY (nova_coluna)`. A mudança é rápida e não reescreve os dados antigos na hora; os próximos `OPTIMIZE` organizam os dados segundo as colunas novas. Recriar a tabela não é necessário; ZORDER e partições são as técnicas antigas e não combinam com liquid clustering.

Q d=6
O que é predictive optimization?
- [ ] Um recurso que prevê falhas de jobs
- [x] Manutenção automática (OPTIMIZE, VACUUM, ANALYZE) de tabelas gerenciadas do Unity Catalog
- [ ] Um cache de consultas SQL
- [ ] Autoscaling de clusters
> *Predictive optimization* é a manutenção automática de tabelas **managed** (gerenciadas) do Unity Catalog: o Databricks decide quando vale a pena rodar `OPTIMIZE` (compactar arquivos), `VACUUM` (apagar arquivos antigos) e `ANALYZE` (atualizar estatísticas) e executa sozinho. Não prevê falhas de jobs, não é cache e não mexe no tamanho dos clusters.

Q d=6
Um notebook falha com OutOfMemoryError no driver ao chamar toPandas() em uma tabela de 200 GB. Qual é a causa?
- [ ] Poucos executores
- [x] Trazer todos os dados para o driver
- [ ] Shuffle partitions baixo
- [ ] Liquid clustering desativado
> `toPandas()` e `collect()` trazem **todos** os dados para o *driver* (o computador que coordena o trabalho e roda o notebook). 200 GB não cabem na memória de uma máquina, e ocorre o OOM (*out of memory*, falta de memória). Mais executores não ajudam, porque o gargalo é o driver. Processe de forma distribuída (agregue ou filtre antes) e traga só o resultado pequeno, ou use `limit`.

Q d=6
Um cluster não inicia e o log indica falha no init script. O que verificar primeiro?
- [ ] O Unity Catalog
- [x] O conteúdo e os logs do init script
- [ ] As permissões da tabela
- [ ] O número de shuffle partitions
> Um *init script* é um script que roda em cada máquina quando o cluster liga, por exemplo para instalar pacotes. Se ele falhar, o cluster não chega a iniciar. Por isso o primeiro passo é olhar o conteúdo do script e os logs dele, que mostram o comando que falhou. Permissões de tabela, Unity Catalog e partições de shuffle só importam depois que o cluster está de pé.

Q d=6
Um job começa a falhar com ModuleNotFoundError após uma mudança de ambiente. Qual correção é adequada?
- [ ] Aumentar a memória do driver
- [x] Declarar a biblioteca com versão fixa nas dependências do job/ambiente ou com %pip install
- [ ] Rodar OPTIMIZE
- [ ] Aumentar retries
> `ModuleNotFoundError` quer dizer que o Python não encontrou uma biblioteca. A correção é declarar a biblioteca, com **versão fixa** (como `pacote==1.2.3`), nas dependências do job ou do ambiente, ou instalá-la com `%pip install` no notebook. Fixar a versão evita que uma atualização da biblioteca quebre o código. Memória, OPTIMIZE e retries não resolvem uma biblioteca ausente.

Q d=6
Em que situação particionar uma tabela Delta ainda faz sentido?
- [ ] Sempre que houver filtro por id
- [x] Tabelas muito grandes (≥1 TB) com coluna de baixa cardinalidade usada em filtros, como data
- [ ] Tabelas pequenas consultadas com frequência
- [ ] Quando se usa liquid clustering
> Particionar divide a tabela em pastas por valor de uma coluna. Isso só compensa em tabelas muito grandes (a partir de cerca de 1 TB) e com uma coluna de **baixa cardinalidade** (poucos valores distintos, como uma data), muito usada em filtros. Particionar por colunas com muitos valores, como um id, gera milhares de arquivos minúsculos. Tabelas pequenas não se beneficiam, e liquid clustering não combina com partições.

Q d=6
Onde acompanhar a tendência de duração das execuções de um job e identificar falhas recorrentes?
- [ ] No Catalog Explorer
- [x] No histórico de execuções do job (lista e matriz de runs)
- [ ] No _delta_log
- [ ] No Spark UI do driver
> A página do job mostra o histórico de execuções em lista e em matriz (uma grade com cada execução e cada tarefa), com duração e estado. Ali dá para ver se o job está ficando mais lento e quais tarefas falham com frequência. O Catalog Explorer mostra tabelas, o `_delta_log` é o histórico de uma tabela, e a Spark UI mostra os detalhes de uma execução só.

Q d=6
Onde ficam as métricas de qualidade (expectations) de um pipeline declarativo?
- [ ] Na tabela de destino como coluna extra
- [x] No event log do pipeline, em details:flow_progress.data_quality
- [ ] No Spark UI
- [ ] No Git folder
> O *event log* (registro de eventos) de um pipeline declarativo guarda tudo o que acontece em cada atualização. As métricas de qualidade ficam no campo `details:flow_progress.data_quality`, com quantas linhas passaram e quantas falharam em cada expectation. Elas não viram coluna da tabela e não aparecem na Spark UI nem no Git folder.

Q d=6
O que OPTIMIZE faz em uma tabela Delta?
- [ ] Remove versões antigas
- [x] Compacta arquivos pequenos em arquivos maiores (e aplica clustering)
- [ ] Atualiza estatísticas de permissões
- [ ] Converte para Parquet
> `OPTIMIZE` reescreve muitos arquivos pequenos em poucos arquivos maiores (compactação), o que acelera as leituras, e aplica a organização de clustering quando a tabela tem liquid clustering. Quem remove versões e arquivos antigos é o `VACUUM`. A tabela continua Delta.

Q d=7
O que acontece com os arquivos de dados ao executar DROP TABLE em uma tabela externa?
- [ ] São apagados imediatamente
- [x] Permanecem no local externo; só os metadados são removidos
- [ ] São movidos para a lixeira por 7 dias
- [ ] São convertidos em volume
> Numa tabela **external** (externa), os arquivos ficam num local que você indicou, e o Unity Catalog não cuida do ciclo de vida deles. O `DROP TABLE` remove só os metadados (a "ficha" da tabela no catálogo); os arquivos continuam no local externo e podem ser registrados de novo. Não há lixeira de 7 dias para eles.

Q d=7
O que acontece ao executar DROP TABLE em uma tabela gerenciada do Unity Catalog?
- [ ] Nada, tabelas gerenciadas não podem ser removidas
- [x] Metadados e dados são removidos, com possibilidade de UNDROP por um período (7 dias)
- [ ] Só os metadados são removidos
- [ ] Os dados vão para o bronze
> Numa tabela **managed** (gerenciada), o Unity Catalog cuida dos arquivos. O `DROP TABLE` remove os metadados e os dados, mas por um período (7 dias) ainda é possível recuperá-la com `UNDROP TABLE`. Tabelas managed podem ser removidas normalmente, e nada vai para a camada bronze.

Q d=7
Quais privilégios mínimos um grupo precisa para ler main.vendas.pedidos?
- [ ] SELECT na tabela
- [x] USE CATALOG em main, USE SCHEMA em main.vendas e SELECT na tabela
- [ ] ALL PRIVILEGES no catálogo
- [ ] READ FILES na tabela
> No Unity Catalog, ler uma tabela exige três permissões, uma em cada nível: `USE CATALOG` no catálogo `main` (entrar no prédio), `USE SCHEMA` no schema `main.vendas` (chegar ao andar) e `SELECT` na tabela (abrir a sala). Só o `SELECT` não basta, porque o grupo não consegue chegar à tabela. `ALL PRIVILEGES` dá poder demais, e `READ FILES` é privilégio de external location, não de tabela.

Q d=7
Um admin concede SELECT no catálogo main a um grupo. Qual o efeito?
- [ ] Nenhum, SELECT só vale em tabelas
- [x] O grupo pode ler todas as tabelas atuais e futuras de todos os schemas do catálogo (com USE CATALOG/USE SCHEMA)
- [ ] O grupo pode ler apenas tabelas criadas depois do GRANT
- [ ] O grupo vira owner do catálogo
> No Unity Catalog, privilégios são **herdados para baixo**: um `SELECT` concedido no catálogo vale para todas as tabelas de todos os schemas dele, as atuais e as que forem criadas depois. O grupo ainda precisa de `USE CATALOG` e `USE SCHEMA` para chegar até elas. O GRANT não transfere a posse (*ownership*) do catálogo.

Q d=7
Como impedir explicitamente que um grupo leia uma tabela no Unity Catalog?
- [ ] DENY SELECT ON TABLE t TO grupo
- [x] Não conceder (ou revogar com REVOKE) o privilégio; o UC nega por padrão e não tem DENY
- [ ] ALTER TABLE t SET PRIVATE
- [ ] GRANT NONE ON TABLE t
> O Unity Catalog nega tudo por padrão: quem não recebeu um privilégio não tem acesso. Por isso ele não tem `DENY` (negar explicitamente). Para impedir a leitura, basta não conceder o privilégio ou retirá-lo com `REVOKE`. O `DENY` existia no controle de acesso antigo do Hive metastore (as *table ACLs*). As outras alternativas usam comandos que não existem.

Q d=7
Qual recurso permite que cada usuário veja apenas as linhas da sua região em uma mesma tabela?
- [ ] Column mask
- [x] Row filter
- [ ] Volume
- [ ] Delta Sharing
> Um **row filter** (filtro de linhas) é uma função que devolve verdadeiro ou falso para cada linha, de acordo com o usuário ou o grupo de quem consulta; só as linhas com verdadeiro aparecem. Assim cada pessoa vê só a sua região na mesma tabela. Uma **column mask** troca o **valor** de uma coluna, mas não esconde linhas.

Q d=7
Qual recurso exibe um e-mail mascarado para quem não é do grupo admins?
- [x] Column mask
- [ ] Row filter
- [ ] Tag governada sem política
- [ ] VACUUM
> Uma **column mask** (máscara de coluna) é uma função que troca o valor da coluna na hora da consulta, conforme quem consulta: admins veem o e-mail completo, os outros veem uma versão mascarada. Um row filter esconde linhas, não mascara valores; uma tag sozinha só classifica a coluna e não protege nada.

Q d=7
Em uma função de row filter, qual função verifica se o usuário pertence a um grupo da conta?
- [ ] current_group()
- [x] is_account_group_member('grupo')
- [ ] has_role('grupo')
- [ ] user_in('grupo')
> `is_account_group_member('grupo')` devolve verdadeiro se o usuário pertence a esse grupo da **conta** Databricks (o nível que reúne todos os workspaces), e é o recomendado. Existe também `is_member`, que verifica grupos do **workspace** (o ambiente de trabalho individual), mais antigo. `current_group`, `has_role` e `user_in` não existem.

Q d=7
Uma empresa tem centenas de tabelas com colunas de CPF. Qual abordagem escala melhor para mascará-las?
- [ ] Criar uma view dinâmica por tabela
- [x] Tags governadas nas colunas e uma política ABAC de column mask no catálogo ou schema
- [ ] Remover as colunas
- [ ] Um GRANT por coluna
> ABAC (*attribute-based access control*, controle de acesso por atributos) funciona assim: você marca as colunas com **tags governadas** (etiquetas controladas, como `pii = cpf`) e cria uma política de column mask no catálogo ou no schema que vale para toda coluna com aquela tag. A política se aplica sozinha a centenas de tabelas, inclusive às criadas no futuro. Uma view por tabela ou um GRANT por coluna não escalam, e remover a coluna perde o dado.

Q d=7
O que é uma external location no Unity Catalog?
- [ ] Um volume gerenciado
- [x] Um caminho de armazenamento em nuvem associado a uma storage credential, com privilégios próprios
- [ ] Um catálogo de outro workspace
- [ ] Um repositório Git
> Uma *external location* (local externo) liga um caminho de armazenamento em nuvem (como um *bucket* S3, uma "pasta raiz" de arquivos na nuvem da AWS) a uma *storage credential* (a credencial que dá acesso a ele) e tem privilégios próprios. Ela controla quem pode ler, gravar e criar tabelas externas naquele caminho. Não é um volume, um catálogo de outro workspace nem um repositório Git.

Q d=7
Para que servem volumes no Unity Catalog?
- [ ] Guardar apenas tabelas Delta
- [x] Governar acesso a arquivos não tabulares (CSV, JSON, imagens...) com privilégios READ/WRITE VOLUME
- [ ] Substituir schemas
- [ ] Armazenar checkpoints de streaming obrigatoriamente
> Volumes são objetos do Unity Catalog para **arquivos** que não são tabelas (CSV, JSON, imagens, PDFs), acessados pelo caminho `/Volumes/catalogo/schema/volume`. O acesso é controlado pelos privilégios `READ VOLUME` (ler) e `WRITE VOLUME` (gravar). Tabelas Delta ficam em tabelas, não em volumes; volumes não substituem schemas (eles ficam dentro de um schema); e checkpoints podem ficar neles, mas não obrigatoriamente.

Q d=7
Qual privilégio permite que um usuário grave arquivos em um volume?
- [ ] MODIFY
- [x] WRITE VOLUME
- [ ] CREATE VOLUME
- [ ] WRITE FILES
> `WRITE VOLUME` permite gravar arquivos num volume, e `READ VOLUME` permite ler. `MODIFY` é o privilégio de alterar dados de **tabelas**; `CREATE VOLUME` permite criar volumes num schema, não gravar neles; `WRITE FILES` é privilégio de **external location**.

Q d=7
Quem pode conceder privilégios sobre uma tabela?
- [ ] Qualquer usuário com SELECT
- [x] O owner do objeto (ou de um objeto acima na hierarquia), quem tem MANAGE, ou admins do metastore
- [ ] Apenas o criador do workspace
- [ ] Ninguém, apenas a conta Databricks
> Pode conceder privilégios sobre uma tabela: o *owner* (dono) da tabela ou de um objeto acima dela na hierarquia (o schema ou o catálogo), quem tem o privilégio `MANAGE` e os admins do metastore. Ter `SELECT` só permite ler. A posse pode ser transferida com `ALTER ... OWNER TO`.

Q d=7
Qual tabela de sistema ajuda a auditar quem acessou dados?
- [ ] system.billing.usage
- [x] system.access.audit
- [ ] system.lakeflow.jobs
- [ ] information_schema.tables
> As *system tables* (tabelas de sistema) ficam no catálogo `system`. `system.access.audit` registra os eventos de auditoria: quem fez o quê, quando e em qual objeto, no workspace e no Unity Catalog. `system.billing.usage` registra o consumo (custos); `system.lakeflow.jobs` traz dados de jobs; `information_schema.tables` lista tabelas, sem registrar acessos.

Q d=7
Qual é a vantagem de row filters e column masks em relação a views dinâmicas?
- [ ] Funcionam sem Unity Catalog
- [x] A proteção fica na própria tabela, então qualquer consulta a ela já é filtrada, sem depender de uma view
- [ ] São mais rápidas que qualquer consulta
- [ ] Permitem DENY
> Uma *view dinâmica* é uma view que filtra ou mascara dados conforme o usuário; ela só protege quem consulta **a view**, então é preciso bloquear o acesso à tabela original separadamente. Com row filters e column masks, a proteção fica na **própria tabela**: qualquer consulta a ela, de qualquer ferramenta, já sai filtrada. Ambos exigem Unity Catalog, e nenhum cria `DENY`.

Q d=2
Qual instrução cria uma tabela Delta sem schema para receber dados com COPY INTO?
- [ ] CREATE TABLE t USING CSV
- [x] CREATE TABLE IF NOT EXISTS t
- [ ] CREATE EMPTY TABLE t
- [ ] CREATE TABLE t LIKE files
> `CREATE TABLE IF NOT EXISTS t`, sem lista de colunas, cria uma tabela Delta vazia e sem schema. Na primeira carga com `COPY INTO`, é preciso `COPY_OPTIONS ('mergeSchema' = 'true')` para a tabela receber as colunas dos arquivos. `USING CSV` criaria uma tabela que não é Delta, e `CREATE EMPTY TABLE` e `LIKE files` não existem.

Q d=3
Em PySpark, como escrever uma condição com vários casos em uma nova coluna?
- [ ] F.if(...).else(...)
- [x] F.when(cond, valor).when(cond2, valor2).otherwise(padrao)
- [ ] F.case(cond).then(valor)
- [ ] F.switch(col, dict)
> `F.when(cond, valor)` quer dizer "quando a condição for verdadeira, use este valor". Vários `.when(...)` podem ser encadeados e são testados em ordem, e `.otherwise(padrao)` define o valor para o resto (sem ele, fica nulo). É o equivalente ao `CASE WHEN ... ELSE ... END` do SQL. As funções `F.if`, `F.case` e `F.switch` não existem no PySpark.

Q d=3
Qual é a diferença entre count(*) e count(coluna)?
- [ ] Nenhuma
- [x] count(*) conta todas as linhas; count(coluna) ignora valores nulos
- [ ] count(coluna) conta valores distintos
- [ ] count(*) ignora nulos
> `count(*)` conta todas as linhas, inclusive as que têm valores nulos. `count(coluna)` conta só as linhas em que aquela coluna **não** é nula (NULL, valor ausente). Para contar valores **diferentes**, use `count(DISTINCT coluna)`.

Q d=3
O que faz INSERT OVERWRITE em uma tabela Delta?
- [ ] Adiciona linhas
- [x] Substitui os dados da tabela pelo resultado da consulta, mantendo o schema e o histórico
- [ ] Recria a tabela com novo schema
- [ ] Apaga o histórico
> `INSERT OVERWRITE` troca **todos** os dados da tabela pelo resultado da consulta. O schema da tabela continua o mesmo (a consulta precisa ser compatível com ele), e a troca vira uma nova versão: o histórico e o time travel continuam disponíveis. Para acrescentar linhas, use `INSERT INTO`; para trocar o schema, `CREATE OR REPLACE TABLE`.

Q d=3
Qual afirmação sobre CREATE OR REPLACE TABLE ... AS SELECT é correta?
- [ ] Apaga o histórico da tabela
- [x] Substitui dados e schema em uma nova versão, mantendo o histórico (time travel)
- [ ] Só funciona se a tabela não existir
- [ ] Equivale a DROP + CREATE
> `CREATE OR REPLACE TABLE ... AS SELECT` (CTAS) substitui dados **e** schema numa única operação, que vira uma nova versão da tabela: o histórico continua e o time travel volta às versões anteriores. Ele funciona tanto se a tabela existe quanto se não existe. Fazer `DROP` seguido de `CREATE` perderia o histórico e deixaria a tabela inexistente por um momento.

Q d=2
Um stream com agregação usa outputMode append e falha. O que falta?
- [ ] Um checkpoint
- [x] Um watermark (withWatermark) para que o Spark saiba quando uma janela está finalizada
- [ ] O trigger availableNow
- [ ] mergeSchema
> Num stream com agregação, o modo `append` só grava uma linha quando ela é **final** e não vai mais mudar. Para saber quando um grupo (por exemplo, uma janela de tempo) está fechado, o Spark precisa de um *watermark* (marca d'água), definido com `withWatermark`, que diz quanto atraso tolerar. Sem ele, a consulta é recusada. Checkpoint, trigger e mergeSchema não resolvem isso.

Q d=6
O plano de execução (explain) mostra Exchange hashpartitioning. O que isso indica?
- [ ] Um broadcast
- [x] Um shuffle de dados entre executores
- [ ] Uma leitura de cache
- [ ] Um filtro aplicado na fonte
> No plano de execução, `Exchange` é o operador de *shuffle*: as linhas trocam de máquina para que as de mesma chave fiquem juntas. `hashpartitioning` diz que essa distribuição é feita por um cálculo (*hash*) sobre a chave. Como o shuffle é caro (move dados pela rede), reduzir o número de shuffles costuma melhorar o desempenho. Um broadcast aparece como `BroadcastExchange` ou `BroadcastHashJoin`.

Q d=4
Qual opção avisa a equipe quando uma execução do job demora mais que o esperado?
- [ ] Max retries
- [x] Duration warning threshold com notificação
- [ ] Timeout zero
- [ ] Max concurrent runs
> O *duration warning threshold* (limite de alerta de duração) envia uma notificação quando uma execução passa do tempo esperado, **sem** interromper o job. O *timeout*, ao contrário, cancela a execução ao atingir o limite. *Max retries* trata falhas, e *max concurrent runs* limita execuções simultâneas.

Q d=1
Qual afirmação sobre o lakehouse do Databricks é correta?
- [ ] Os dados ficam em formato proprietário fechado
- [x] Os dados ficam em formatos abertos (como Delta/Parquet) no armazenamento em nuvem, com governança e transações por cima
- [ ] Exige copiar os dados para um data warehouse separado
- [ ] Não suporta streaming
> O lakehouse une a flexibilidade e o baixo custo de um *data lake* (dados em arquivos na nuvem) com recursos de *data warehouse* (transações, governança, desempenho em SQL). Os dados ficam em formatos abertos, como Delta e Parquet, no armazenamento em nuvem da empresa, e não num formato fechado. Não é preciso copiar para outro warehouse, e o lakehouse suporta streaming.

Q d=5
Um desenvolvedor quer testar mudanças de um bundle sem afetar os colegas. O que fazer?
- [ ] Deploy direto em prod
- [x] Deploy no target com mode: development
- [ ] Editar os jobs de produção na interface
- [ ] Desativar o Git folder
> Implantar num alvo com `mode: development` dá a cada pessoa a sua cópia dos recursos, com o prefixo `[dev seu_usuario]` e agendamentos pausados, sem afetar os colegas nem a produção. Implantar direto em prod ou editar jobs de produção pela interface coloca o ambiente real em risco.

Q d=7
Qual comando mostra os privilégios concedidos em uma tabela?
- [ ] DESCRIBE GRANTS t
- [x] SHOW GRANTS ON TABLE t
- [ ] SHOW PRIVILEGES t
- [ ] LIST GRANTS t
> `SHOW GRANTS ON TABLE t` lista os privilégios concedidos na tabela: o *principal* (o usuário, grupo ou service principal que recebeu), o privilégio e o objeto. A forma geral é `SHOW GRANTS ON <tipo> <nome>`. `DESCRIBE GRANTS`, `SHOW PRIVILEGES` e `LIST GRANTS` não existem com esse uso.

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
