# @game id=g1-01 domain=1 type=blanks level=1 title="Sua primeira leitura de tabela"
## Desafio
Leia a tabela de vendas da padaria, mostre o **schema** e conte quantas vendas existem.
## Código
```python
vendas = spark.[[table]]("samples.bakehouse.sales_transactions")
vendas.[[printSchema]]()
print("Total de vendas:", vendas.[[count]]())
```
## Peças
read, collect, schema, show, size, len
## Dica
`spark.table` lê uma tabela do catálogo. `printSchema()` mostra o contrato de colunas. `count()` é uma ação que conta linhas.
## Explicação
`spark.table("catalogo.schema.tabela")` devolve um DataFrame **sem ler os dados ainda** (lazy). `printSchema()` só consulta metadados. Já `count()` é uma **ação**: é ela que dispara o processamento no cluster.

# @game id=g1-02 domain=1 type=blanks level=1 title="Filtrar e escolher colunas"
## Desafio
Mostre só o produto e a quantidade das vendas com **3 ou mais unidades**.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
grandes = vendas.[[filter|where]](F.[[col]]("quantity") >= 3).[[select]]("product", "quantity")
display(grandes.limit(5))
```
## Peças
groupBy, having, column, pick, take
## Dica
`filter` (ou `where`) escolhe linhas; `select` escolhe colunas. `F.col("nome")` aponta para uma coluna.
## Explicação
`filter` e `where` são sinônimos no PySpark. Repare que o filtro vem antes do `select`, mas o Catalyst otimiza do mesmo jeito em qualquer ordem válida.

# @game id=g1-03 domain=1 type=order level=1 title="Monte uma agregação"
## Desafio
Monte o código que calcula o **faturamento por produto**, do maior para o menor.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
fat = vendas.groupBy("product").agg(F.sum("totalPrice").alias("faturamento"))
display(fat.orderBy(F.desc("faturamento")).limit(5))
```
## Peças
```python
fat = vendas.agg(F.sum("totalPrice")).groupBy("product")
```
## Dica
Primeiro o import, depois a leitura, depois agrupar e agregar, por fim ordenar e mostrar.
## Explicação
`groupBy(...).agg(...)` é a dupla que equivale ao `GROUP BY` do SQL. Agregar antes de agrupar não faz sentido: `agg` sozinho resume a tabela inteira numa linha.

# @game id=g1-04 domain=1 type=write level=1 title="SQL dentro do Python"
## Desafio
Rode uma consulta SQL a partir do Python e guarde o resultado num DataFrame chamado `df`.
## Código
```python
df = [[spark.sql]]("SELECT paymentMethod, count(*) AS vendas FROM samples.bakehouse.sales_transactions GROUP BY paymentMethod")
display(df)
```
## Aceita
- spark.sql
## Dica
É um método da SparkSession com o nome da linguagem.
## Explicação
`spark.sql("...")` devolve um DataFrame comum. Dá para misturar à vontade: consultar em SQL e continuar transformando em PySpark.

# @game id=g1-05 domain=1 type=blanks level=2 title="Transformação ou ação?"
## Desafio
Complete para que **nada** seja processado até a última linha. Use transformações nas duas primeiras e uma ação no fim.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
pix = vendas.[[filter]](F.col("paymentMethod") == "pix")
pix_caro = pix.[[withColumn]]("caro", F.col("totalPrice") > 50)
print(pix_caro.[[count]]())
```
## Peças
collect, show, first
## Dica
Transformações devolvem outro DataFrame; ações devolvem um resultado (número, linhas) e disparam o trabalho.
## Explicação
`filter` e `withColumn` só montam o plano. `count()` é a ação. Se você colocasse `collect()` no meio, o Spark processaria tudo antes da hora e traria os dados para o driver.

# @game id=g1-06 domain=1 type=write level=2 title="Endereço completo"
## Desafio
Complete a consulta com o **nome completo de três níveis** da tabela de clientes da padaria (catálogo `samples`, schema `bakehouse`, tabela `sales_customers`).
## Código
```sql
SELECT city, count(*) AS clientes
FROM [[samples.bakehouse.sales_customers]]
GROUP BY city
ORDER BY clientes DESC
```
## Dica
Formato: catalogo.schema.tabela
## Explicação
Em código de produção, escreva sempre o nome completo. Assim, o resultado não depende do catálogo e do schema atuais da sessão.

# @game id=g1-07 domain=1 type=blanks level=2 title="Ver o plano de execução"
## Desafio
Veja o plano que o Spark montou para uma agregação e encontre o shuffle.
## Código
```python
vendas = spark.table("samples.bakehouse.sales_transactions")
por_loja = vendas.[[groupBy]]("franchiseID").[[count]]()
por_loja.[[explain]]()
```
## Peças
plan, describe, orderBy, show
## Dica
O método que imprime o plano físico tem o nome de "explicar" em inglês.
## Explicação
No plano, a linha `Exchange hashpartitioning` é o **shuffle**: as linhas de cada `franchiseID` precisam se encontrar na mesma partição para serem contadas.

# @game id=g1-08 domain=1 type=blanks level=3 title="Voltar no tempo com Delta"
## Desafio
Crie uma tabela, altere um preço por engano e consulte a **versão anterior** ao erro.
## Código
```sql
CREATE OR REPLACE TABLE main.default.precos (id INT, produto STRING, preco DOUBLE);
INSERT INTO main.default.precos VALUES (1, 'Croissant', 9.5), (2, 'Baguete', 8.0);
UPDATE main.default.precos SET preco = 0 WHERE id = 1;
SELECT * FROM main.default.precos [[VERSION]] AS OF [[1]]
```
## Peças
HISTORY, TIME, 0, 2, DATE
## Dica
Versão 0 = CREATE, versão 1 = INSERT, versão 2 = UPDATE.
## Explicação
Cada operação vira um commit no `_delta_log`. A versão 1 é o estado logo depois do INSERT, antes do UPDATE errado. Para desfazer de vez: `RESTORE TABLE main.default.precos TO VERSION AS OF 1`.

# @game id=g2-01 domain=2 type=blanks level=1 title="Ler um CSV do jeito certo"
## Desafio
Leia o CSV de clientes usando a primeira linha como **cabeçalho** e deixando o Spark **inferir os tipos**.
## Código
```python
clientes = (spark.read
    .format("[[csv]]")
    .option("[[header]]", "true")
    .option("[[inferSchema]]", "true")
    .load("/Volumes/main/default/raw/clientes/clientes.csv"))
clientes.printSchema()
```
## Peças
json, parquet, multiLine, sep, schema
## Dica
Sem cabeçalho as colunas viram `_c0`, `_c1`. Sem inferir os tipos, tudo vira string.
## Explicação
Em produção, troque `inferSchema` por um schema explícito: é mais rápido (lê uma vez só) e não muda sozinho de um dia para o outro.

# @game id=g2-02 domain=2 type=blanks level=2 title="CSV com ponto e vírgula"
## Desafio
O arquivo de produtos usa `;` como separador. Leia com **schema explícito**.
## Código
```python
schema = "id_produto INT, nome STRING, categoria STRING, preco DOUBLE"
produtos = spark.read.csv("/Volumes/main/default/raw/produtos", [[schema]]=schema, [[sep]]=";", header=True)
display(produtos.limit(4))
```
## Peças
delimiter_char, inferSchema, format, mode
## Dica
Os nomes dos parâmetros são o "contrato" e o "separador", em inglês e abreviado.
## Explicação
Passar o schema como string DDL é a forma mais legível. `sep` (ou `delimiter`) define o separador de campos.

# @game id=g2-03 domain=2 type=write level=1 title="Consultar arquivos com SQL"
## Desafio
Complete com a **função SQL** recomendada para ler arquivos de uma pasta.
## Código
```sql
SELECT id_pedido, status, valor_total
FROM [[read_files]]('/Volumes/main/default/raw/pedidos', format => 'json')
LIMIT 5
```
## Dica
O nome descreve exatamente o que ela faz: "ler arquivos".
## Explicação
`read_files` infere o schema e aceita as mesmas opções do `spark.read`. É também a base do `STREAM read_files` nos pipelines declarativos.

# @game id=g2-04 domain=2 type=blanks level=2 title="De onde veio cada linha?"
## Desafio
Conte quantos pedidos vieram de **cada arquivo**, usando a coluna oculta de metadados.
## Código
```sql
SELECT [[_metadata]].[[file_name]] AS arquivo, count(*) AS pedidos
FROM json.`/Volumes/main/default/raw/pedidos`
GROUP BY ALL
```
## Peças
_rescued_data, _corrupt_record, input_file, path_name
## Dica
É uma coluna oculta com informações do arquivo: nome, caminho, tamanho.
## Explicação
Guardar `_metadata.file_path` na bronze permite rastrear qualquer dado estranho até o arquivo de origem.

# @game id=g2-05 domain=2 type=blanks level=2 title="Carga idempotente com COPY INTO"
## Desafio
Carregue os CSVs de vendas numa tabela sem duplicar nada se o comando rodar de novo.
## Código
```sql
CREATE TABLE IF NOT EXISTS main.default.vendas_jogo;
[[COPY INTO]] main.default.vendas_jogo
FROM '/Volumes/main/default/raw/vendas_csv'
FILEFORMAT = [[CSV]]
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')
COPY_OPTIONS ('[[mergeSchema]]' = 'true')
```
## Peças
INSERT INTO, MERGE INTO, JSON, force, overwrite
## Dica
A tabela foi criada sem colunas: a primeira carga precisa fundir o schema dos arquivos.
## Explicação
`COPY INTO` lembra quais arquivos já carregou: rodar de novo insere 0 linhas. `force = true` desligaria essa proteção e duplicaria os dados.

# @game id=g2-06 domain=2 type=blanks level=2 title="Monte um Auto Loader"
## Desafio
Complete o Auto Loader que ingere os pedidos em JSON e para quando terminar o que existe.
## Código
```python
(spark.readStream
   .format("[[cloudFiles]]")
   .option("cloudFiles.format", "json")
   .option("cloudFiles.[[schemaLocation]]", "/Volumes/main/default/raw/_chk/jogo_al/schema")
   .load("/Volumes/main/default/raw/pedidos")
 .writeStream
   .option("[[checkpointLocation]]", "/Volumes/main/default/raw/_chk/jogo_al/chk")
   .trigger([[availableNow]]=True)
   .toTable("main.default.jogo_pedidos"))
print(spark.table("main.default.jogo_pedidos").count(), "pedidos ingeridos")
```
## Peças
autoloader, json, once, schemaHints, continuous
## Dica
O formato do Auto Loader tem nome de "arquivos na nuvem". O trigger que processa tudo e para substituiu o antigo `once`.
## Explicação
`schemaLocation` guarda o schema inferido; `checkpointLocation` guarda quais arquivos já foram processados. Com `availableNow`, o stream vira um "lote incremental" que você agenda num job.

# @game id=g2-07 domain=2 type=order level=2 title="Ordem de um stream"
## Desafio
Monte um stream que lê leituras de sensores com schema e grava a média por sensor em memória.
## Código
```python
from pyspark.sql import functions as F
schema = "sensor STRING, temperatura DOUBLE, umidade INT, ts TIMESTAMP"
leituras = spark.readStream.schema(schema).json("/Volumes/main/default/raw/iot")
media = leituras.groupBy("sensor").agg(F.avg("temperatura").alias("media"))
q = media.writeStream.outputMode("complete").format("memory").queryName("media_jogo").start()
display(spark.sql("SELECT * FROM media_jogo ORDER BY sensor"))
```
## Peças
```python
leituras = spark.readStream.json("/Volumes/main/default/raw/iot")
```
## Dica
Streams de arquivo comuns exigem o schema antes do `.json(...)`.
## Explicação
Sem watermark, uma agregação em streaming precisa do modo `complete` (ou `update`). O modo `append` exigiria watermark para saber quando um grupo está "fechado".

# @game id=g2-08 domain=2 type=blanks level=3 title="Explodir itens do pedido"
## Desafio
Cada pedido tem uma lista `itens`. Gere **uma linha por item**, sem perder pedidos de lista vazia.
## Código
```python
from pyspark.sql import functions as F
pedidos = spark.read.json("/Volumes/main/default/raw/pedidos")
itens = (pedidos
    .select("id_pedido", F.[[explode_outer]]("itens").alias("item"))
    .select("id_pedido", "item.[[id_produto]]", "item.qtd"))
display(itens.limit(6))
```
## Peças
explode, flatten, split, produto, id
## Dica
Há duas versões da função: uma descarta linhas com array vazio, a outra mantém.
## Explicação
`explode` remove pedidos cujo array está vazio ou nulo. `explode_outer` mantém, com `null` no item. Campos de struct são acessados com ponto: `item.id_produto`.

# @game id=g2-09 domain=2 type=write level=2 title="Navegar num JSON em texto"
## Desafio
A coluna `raw` é uma **string** com JSON. Extraia o nome do cliente com a sintaxe de dois-pontos.
## Código
```sql
SELECT [[raw:cliente.nome]] AS nome
FROM VALUES ('{"cliente":{"nome":"Ana"},"total":"10.5"}') AS t(raw)
```
## Aceita
- raw:cliente.nome::string
## Dica
`coluna:caminho.dentro.do.json`
## Explicação
A sintaxe `:` funciona em STRING com JSON e em VARIANT. Para STRUCT de verdade, use ponto (`col.campo`).

# @game id=g2-10 domain=2 type=blanks level=3 title="Segredo sem vazar"
## Desafio
Busque a senha do banco num **secret scope** em vez de escrevê-la no código.
## Código
```python
senha = dbutils.[[secrets]].[[get]](scope="estudo", key="jdbc-password")
print(senha)
```
## Peças
widgets, fs, notebook, read, fetch
## Dica
O utilitário de segredos do `dbutils`, e o método para obter um valor.
## Explicação
O Databricks esconde o valor ao imprimir (`[REDACTED]`), mas ele funciona normalmente em `.option("password", senha)`.

# @game id=g3-01 domain=3 type=blanks level=1 title="Limpar a bronze"
## Desafio
Converta a data, padronize o status e remova pedidos duplicados.
## Código
```python
from pyspark.sql import functions as F
bronze = spark.read.json("/Volumes/main/default/raw/pedidos")
silver = (bronze
    .withColumn("data_pedido", F.[[to_timestamp]]("data_pedido"))
    .withColumn("status", F.[[upper]](F.[[trim]]("status")))
    .[[dropDuplicates]](["id_pedido"]))
silver.printSchema()
```
## Peças
to_string, lower, strip, distinct, cast
## Dica
Texto → data e hora; maiúsculas; tirar espaços; uma linha por chave.
## Explicação
`dropDuplicates(["id_pedido"])` mantém uma linha por pedido. Note que `distinct()` não aceita lista de colunas: ele compara a linha inteira.

# @game id=g3-02 domain=3 type=blanks level=2 title="Classificar com when"
## Desafio
Crie a coluna `faixa`: "alta" a partir de 100, "média" a partir de 40, "baixa" no resto.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
r = vendas.withColumn("faixa",
    F.[[when]](F.col("totalPrice") >= 100, "alta")
     .[[when]](F.col("totalPrice") >= 40, "média")
     .[[otherwise]]("baixa"))
display(r.groupBy("faixa").count())
```
## Peças
if_, case, elseif, default
## Dica
É o `CASE WHEN ... ELSE` do PySpark.
## Explicação
As condições são avaliadas **em ordem**: uma venda de 150 cai em "alta" e para ali. Inverter as duas primeiras faria tudo acima de 40 virar "média".

# @game id=g3-03 domain=3 type=write level=2 title="Join que encontra órfãos"
## Desafio
Encontre os **clientes que nunca compraram**. Complete com o tipo de join.
## Código
```python
pedidos = spark.read.json("/Volumes/main/default/raw/pedidos")
clientes = spark.read.csv("/Volumes/main/default/raw/clientes", header=True, inferSchema=True)
sem_pedido = clientes.join(pedidos, "id_cliente", "[[left_anti]]")
print(sem_pedido.count(), "clientes sem pedido")
```
## Aceita
- leftanti
- anti
## Dica
É o join que devolve linhas da esquerda **sem** par na direita.
## Explicação
`left_anti` é o "NOT EXISTS" do Spark, e `left_semi` o "EXISTS". Os dois só devolvem colunas da esquerda e nunca duplicam linhas.

# @game id=g3-04 domain=3 type=blanks level=2 title="Broadcast na tabela pequena"
## Desafio
Junte vendas (grande) com franquias (pequena) **sem shuffle** da tabela de vendas.
## Código
```python
from pyspark.sql.functions import [[broadcast]]
vendas = spark.table("samples.bakehouse.sales_transactions")
franquias = spark.table("samples.bakehouse.sales_franchises")
res = vendas.join([[broadcast]](franquias), "[[franchiseID]]")
res.explain()
```
## Peças
cache, persist, customerID, repartition
## Dica
O nome da dica é "transmitir para todos".
## Explicação
O plano mostra `BroadcastHashJoin`: uma cópia da tabela pequena vai para cada executor, e as vendas ficam onde estão. O Spark faz isso sozinho abaixo de 10 MB (`autoBroadcastJoinThreshold`).

# @game id=g3-05 domain=3 type=blanks level=3 title="Top 3 por franquia"
## Desafio
Pergunta clássica de entrevista: os 3 produtos de **maior receita em cada franquia**.
## Código
```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window
vendas = spark.table("samples.bakehouse.sales_transactions")
rec = vendas.groupBy("franchiseID", "product").agg(F.sum("totalPrice").alias("receita"))
w = Window.[[partitionBy]]("franchiseID").[[orderBy]](F.desc("receita"))
top = rec.withColumn("pos", F.[[dense_rank]]().[[over]](w)).filter("pos <= 3")
display(top.orderBy("franchiseID", "pos").limit(9))
```
## Peças
groupBy, sortBy, sum, apply, rank_by
## Dica
A janela separa por franquia e ordena por receita. A função de ranking é aplicada "sobre" a janela.
## Explicação
`dense_rank` não deixa buracos em empates (1, 1, 2). Com `row_number`, cada franquia teria exatamente 3 linhas mesmo com empate.

# @game id=g3-06 domain=3 type=order level=2 title="Deduplicar mantendo o mais recente"
## Desafio
Monte a consulta que mantém só a versão **mais recente** de cada id.
## Código
```sql
SELECT id, versao FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY data DESC) AS rn
  FROM VALUES (1, 'v1', DATE'2025-01-01'), (1, 'v2', DATE'2025-02-01'), (2, 'x', DATE'2025-01-05') AS t(id, versao, data)
) WHERE rn = 1
```
## Peças
```sql
  SELECT *, ROW_NUMBER() OVER (ORDER BY data DESC) AS rn
```
## Dica
Sem `PARTITION BY`, a numeração seria global, e não por id.
## Explicação
É o padrão que você usa antes de todo MERGE: deduplicar a origem para que cada chave tenha uma linha só.

# @game id=g3-07 domain=3 type=blanks level=2 title="Upsert com MERGE"
## Desafio
Atualize produtos que já existem e insira os novos, numa operação só.
## Código
```sql
CREATE OR REPLACE TABLE main.default.dim_jogo (id INT, nome STRING, preco DOUBLE);
INSERT INTO main.default.dim_jogo VALUES (1, 'Pão', 18.9), (2, 'Croissant', 9.5);
[[MERGE INTO]] main.default.dim_jogo t
USING (SELECT * FROM VALUES (1, 'Pão Italiano', 21.0), (3, 'Baguete', 8.0) AS s(id, nome, preco)) s
[[ON]] t.id = s.id
WHEN [[MATCHED]] THEN UPDATE SET *
WHEN [[NOT MATCHED]] THEN INSERT *;
SELECT * FROM main.default.dim_jogo ORDER BY id
```
## Peças
UPSERT INTO, WHERE, EXISTS, MISSING
## Dica
"Quando casar, atualize; quando não casar, insira."
## Explicação
O produto 1 foi atualizado, o 3 inserido e o 2 ficou intacto. Para apagar do destino o que sumiu da origem, existe `WHEN NOT MATCHED BY SOURCE THEN DELETE`.

# @game id=g3-08 domain=3 type=write level=2 title="Aceitar coluna nova"
## Desafio
A tabela não tem a coluna `tipo`. Complete a opção que **autoriza** a evolução do schema.
## Código
```python
spark.sql("CREATE OR REPLACE TABLE main.default.evol_jogo (id INT, nome STRING)")
novo = spark.createDataFrame([(1, "Torta", "doce")], "id INT, nome STRING, tipo STRING")
novo.write.mode("append").option([[ "mergeSchema", "true" ]]).saveAsTable("main.default.evol_jogo")
display(spark.table("main.default.evol_jogo"))
```
## Aceita
- "mergeSchema","true"
- "mergeSchema",True
## Dica
Nome da opção e valor, separados por vírgula.
## Explicação
Sem `mergeSchema`, o Delta recusa a escrita (schema enforcement). Isso é proteção, não defeito: colunas novas entram só quando você autoriza.

# @game id=g3-09 domain=3 type=blanks level=1 title="Contar sem cair na armadilha do NULL"
## Desafio
Compare o total de linhas com quantas têm `valor` preenchido.
## Código
```python
from pyspark.sql import functions as F
df = spark.createDataFrame([(1, 10.0), (2, None), (3, 5.0)], "id INT, valor DOUBLE")
display(df.agg(F.count([["*"]]).alias("linhas"), F.count([["valor"]]).alias("com_valor"), F.[[avg]]("valor").alias("media")))
```
## Peças
"id", sum, mean_all
## Dica
`count(*)` conta tudo; `count(coluna)` ignora nulos. A média também ignora nulos.
## Explicação
Resultado: 3 linhas, 2 com valor, média 7.5 (e não 5.0). Se você preencher nulos com zero antes, a média muda: zero e "desconhecido" não são a mesma coisa.

# @game id=g3-10 domain=3 type=write level=3 title="Função reutilizável no catálogo"
## Desafio
Crie uma função SQL no catálogo que aplica 12% de imposto. Complete a palavra-chave que define o retorno.
## Código
```sql
CREATE OR REPLACE FUNCTION main.default.imposto_jogo(valor DOUBLE) RETURNS DOUBLE
[[RETURN]] round(valor * 1.12, 2);
SELECT product, totalPrice, main.default.imposto_jogo(totalPrice) AS com_imposto
FROM samples.bakehouse.sales_transactions LIMIT 3
```
## Dica
Depois de `RETURNS tipo`, vem a expressão que calcula o resultado.
## Explicação
Funções SQL são otimizadas como qualquer expressão. UDFs Python comuns são bem mais lentas, porque cada linha viaja entre a JVM e o Python.

# @game id=g3-11 domain=3 type=blanks level=2 title="Pivot por forma de pagamento"
## Desafio
Gere uma tabela com produtos nas linhas e formas de pagamento nas **colunas**.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
tab = vendas.groupBy("product").[[pivot]]("paymentMethod", ["pix", "cartao", "dinheiro"]).[[agg]](F.sum("quantity"))
display(tab.limit(5))
```
## Peças
unpivot, transpose, select, count
## Dica
Linhas viram colunas: "girar".
## Explicação
Passar a lista de valores evita uma consulta extra para descobrir os valores distintos. O caminho inverso (colunas em linhas) é `unpivot`.

# @game id=g3-12 domain=3 type=blanks level=3 title="Pipeline declarativo com qualidade"
## Desafio
Complete a streaming table que **descarta** pedidos com valor inválido e **para** se faltar o id.
## Código
```sql norun
CREATE OR REFRESH [[STREAMING TABLE]] pedidos_silver (
  CONSTRAINT valor_valido EXPECT (valor_total > 0) ON VIOLATION [[DROP ROW]],
  CONSTRAINT id_ok EXPECT (id_pedido IS NOT NULL) ON VIOLATION [[FAIL UPDATE]]
) AS SELECT * FROM [[STREAM]](pedidos_bronze)
```
## Peças
MATERIALIZED VIEW, DELETE ROW, WARN, LIVE, STOP
## Saída
```text
Este código roda dentro de um pipeline declarativo (Laboratório → Pipelines), não numa célula comum.
```
## Dica
Ler a bronze como fluxo exige a palavra que indica "fluxo".
## Explicação
Sem `ON VIOLATION`, a expectation só **registra** a violação e mantém a linha. As contagens ficam no event log do pipeline.

# @game id=g3-13 domain=3 type=order level=3 title="Bronze, silver e gold no pipeline"
## Desafio
Ordene as declarações do pipeline da origem até o consumo. (No pipeline a ordem real é deduzida pelo DAG, mas ler de cima para baixo ajuda quem revisa.)
## Código
```sql norun
CREATE OR REFRESH STREAMING TABLE bronze AS SELECT * FROM STREAM read_files('/Volumes/main/default/raw/pedidos', format => 'json');
CREATE OR REFRESH STREAMING TABLE silver AS SELECT id_pedido, status, CAST(valor_total AS DOUBLE) AS valor FROM STREAM(bronze);
CREATE OR REFRESH MATERIALIZED VIEW gold AS SELECT status, sum(valor) AS receita FROM silver GROUP BY status;
```
## Peças
```sql
CREATE OR REFRESH MATERIALIZED VIEW gold AS SELECT status, sum(valor) AS receita FROM STREAM(silver) GROUP BY status;
```
## Saída
```text
Pipeline declarativo: rode em Laboratório → Pipelines.
```
## Dica
Uma agregação que precisa refletir tudo é materialized view, e materialized view não lê com STREAM().
## Explicação
Streaming tables processam cada linha nova uma vez. A agregação final é materialized view, recalculada (incrementalmente quando possível) sobre a silver inteira.

# @game id=g3-14 domain=3 type=write level=3 title="Desfazer um estrago"
## Desafio
Alguém rodou um `UPDATE` errado. Complete o comando que **restaura** a tabela para a versão 1.
## Código
```sql
CREATE OR REPLACE TABLE main.default.restore_jogo (id INT, v DOUBLE);
INSERT INTO main.default.restore_jogo VALUES (1, 10.0), (2, 20.0);
UPDATE main.default.restore_jogo SET v = 0;
[[RESTORE TABLE main.default.restore_jogo TO VERSION AS OF 1]];
SELECT * FROM main.default.restore_jogo ORDER BY id
```
## Aceita
- RESTORE main.default.restore_jogo TO VERSION AS OF 1
- RESTORE TABLE main.default.restore_jogo VERSION AS OF 1
## Dica
RESTORE TABLE ... TO VERSION AS OF n
## Explicação
O `RESTORE` cria uma **nova** versão com o conteúdo da versão 1. O histórico continua inteiro, então até o restore pode ser desfeito.

# @game id=g4-01 domain=4 type=blanks level=1 title="Passar um valor entre tarefas"
## Desafio
A tarefa `ingestao` publica quantas linhas leu; a próxima tarefa lê esse valor.
## Código
```python
n = spark.table("samples.bakehouse.sales_transactions").count()
dbutils.jobs.[[taskValues]].[[set]](key="linhas", value=n)
lido = dbutils.jobs.taskValues.[[get]](taskKey="ingestao", key="linhas", [[debugValue]]=0)
print(lido)
```
## Peças
widgets, put, read, defaultValue
## Dica
"Valores de tarefa": um `set` de um lado, um `get` do outro. Fora de um job, o valor de teste vem de um parâmetro de depuração.
## Explicação
Task values servem para valores pequenos (contagens, datas, listas curtas) e alimentam condições como `{{tasks.ingestao.values.linhas}} > 0`.

# @game id=g4-02 domain=4 type=write level=1 title="Ler um parâmetro do job"
## Desafio
O job passa o parâmetro `ambiente`. Leia o valor no notebook.
## Código
```python
dbutils.widgets.text("ambiente", "dev")
ambiente = [[dbutils.widgets.get("ambiente")]]
print("Rodando em:", ambiente)
```
## Dica
Parâmetros do job chegam como widgets.
## Explicação
Assim o mesmo notebook serve para dev e prod. Em produção o job envia `ambiente = prod` e o código grava no catálogo certo.

# @game id=g4-03 domain=4 type=blanks level=2 title="Run if certo para cada tarefa"
## Desafio
Configure o `run_if`: a limpeza roda **sempre**; o alerta roda **só se algo falhou**.
## Código
```yaml
tasks:
  - task_key: limpeza
    depends_on: [{task_key: carga}]
    run_if: [[ALL_DONE]]
  - task_key: alerta
    depends_on: [{task_key: carga}]
    run_if: [[AT_LEAST_ONE_FAILED]]
```
## Peças
ALL_SUCCESS, NONE_FAILED, ALWAYS, ON_ERROR
## Saída
```text
limpeza: roda com a carga em sucesso ou falha
alerta: roda só quando a carga falha
```
## Dica
"Todas terminaram, com ou sem falha" e "pelo menos uma falhou".
## Explicação
`ALL_DONE` é o "finally" do job. `NONE_FAILED` serve depois de um if/else, em que um ramo fica Excluded.

# @game id=g4-04 domain=4 type=write level=2 title="Cron do Databricks"
## Desafio
Escreva a expressão **Quartz** para rodar todo dia às **06:30**.
## Código
```text
quartz_cron_expression: "[[0 30 6 * * ?]]"
```
## Aceita
- re:^0\s+30\s+6\s+\*\s+\*\s+\?$
## Saída
```text
Agendado: todos os dias às 06:30:00 (fuso America/Sao_Paulo)
```
## Dica
segundos minutos horas dia-do-mês mês dia-da-semana. O "?" vai no dia da semana.
## Explicação
O Quartz tem **segundos** no primeiro campo, diferente do cron do Linux. Esquecer o fuso horário do agendamento desloca o job em horas.

# @game id=g4-05 domain=4 type=order level=2 title="DAG de um job"
## Desafio
Monte as tarefas na ordem em que o job deve declará-las: ingestão, silver que depende dela, e gold que depende da silver.
## Código
```yaml
tasks:
  - task_key: ingestao
    notebook_task: {notebook_path: ./01_bronze}
  - task_key: silver
    depends_on: [{task_key: ingestao}]
    notebook_task: {notebook_path: ./02_silver}
  - task_key: gold
    depends_on: [{task_key: silver}]
    notebook_task: {notebook_path: ./03_gold}
```
## Saída
```text
ingestao ─▶ silver ─▶ gold
```
## Dica
Cada `depends_on` aponta para a tarefa anterior. Mantenha cada bloco de tarefa junto.
## Explicação
Tarefas sem dependência entre si rodam em paralelo. O DAG nunca tem ciclos.

# @game id=g4-06 domain=4 type=blanks level=3 title="For each por estado"
## Desafio
Rode o mesmo notebook para cada UF, com 2 execuções em paralelo.
## Código
```yaml
- task_key: por_uf
  for_each_task:
    inputs: '["SP", "RJ", "MG", "PR"]'
    [[concurrency]]: 2
    task:
      task_key: processa_uf
      notebook_task:
        notebook_path: ./04_por_uf
        base_parameters: {uf: "[[{{input}}]]"}
```
## Peças
parallel, {{item}}, {{job.input}}, workers
## Saída
```text
4 iterações, 2 por vez: SP e RJ, depois MG e PR
```
## Dica
O item atual chega numa referência dinâmica com o nome "entrada".
## Explicação
A lista também pode vir de outra tarefa: `{{tasks.listar.values.ufs}}`.

# @game id=g5-01 domain=5 type=blanks level=1 title="Targets de um bundle"
## Desafio
Complete o `databricks.yml` com um alvo de desenvolvimento e um de produção.
## Código
```yaml
bundle:
  name: vendas
[[targets]]:
  dev:
    mode: [[development]]
    default: true
  prod:
    mode: [[production]]
```
## Peças
environments, staging, debug, release
## Saída
```text
Validation OK!
```
## Dica
Os ambientes de um bundle chamam-se "alvos".
## Explicação
`development` prefixa recursos com `[dev seu_usuario]` e pausa agendamentos. `production` valida que tudo está pronto para produção.

# @game id=g5-02 domain=5 type=order level=1 title="Ciclo de deploy"
## Desafio
Ordene os comandos do fluxo de entrega de um bundle em dev.
## Código
```bash
databricks bundle init
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev job_vendas
```
## Peças
```bash
databricks bundle destroy -t dev
```
## Saída
```text
Job job_vendas: RUN SUCCEEDED
```
## Dica
Criar, conferir, implantar, executar.
## Explicação
No CI, o `validate` roda em cada pull request. No CD, o `deploy -t prod` roda depois do merge, com service principal.

# @game id=g5-03 domain=5 type=write level=2 title="Usar uma variável"
## Desafio
Passe o catálogo do ambiente para o notebook usando a **variável** `catalogo` do bundle.
## Código
```yaml
base_parameters:
  catalogo: [[${var.catalogo}]]
```
## Aceita
- "${var.catalogo}"
## Saída
```text
dev → dev_catalog | prod → prod_catalog
```
## Dica
`${var.nome}`
## Explicação
Precedência: `--var` na linha de comando > `BUNDLE_VAR_catalogo` > valor do target > `default`.

# @game id=g5-04 domain=5 type=blanks level=2 title="Login e perfis da CLI"
## Desafio
Faça login com OAuth no workspace de produção e implante usando o perfil `PROD`.
## Código
```bash
databricks [[auth]] login --host https://dbc-prod.cloud.databricks.com
databricks bundle deploy -t prod [[--profile]] PROD
```
## Peças
token, --target-user, user, --env
## Saída
```text
Profile PROD was successfully saved
Deployment complete!
```
## Dica
O grupo de comandos de autenticação, e a flag que escolhe um perfil do `~/.databrickscfg`.
## Explicação
OAuth é o recomendado; PAT é legado. Em CI/CD, use um service principal com OAuth M2M.

# @game id=g5-05 domain=5 type=write level=3 title="Sobrescrever variável no deploy"
## Desafio
Implante em prod gravando no catálogo `teste_catalog`, sem mudar o arquivo.
## Código
```bash
databricks bundle deploy -t prod [[--var="catalogo=teste_catalog"]]
```
## Aceita
- --var=catalogo=teste_catalog
- --var "catalogo=teste_catalog"
## Saída
```text
catalogo = teste_catalog (definido na linha de comando)
```
## Dica
A flag `--var` recebe "nome=valor".
## Explicação
A linha de comando vence todas as outras fontes de valor.

# @game id=g6-01 domain=6 type=blanks level=1 title="Configurar o shuffle"
## Desafio
Reduza as partições de shuffle para 64 e confirme que o AQE está ligado.
## Código
```python
spark.conf.[[set]]("spark.sql.[[shuffle]].partitions", "64")
print(spark.conf.[[get]]("spark.sql.shuffle.partitions"))
print(spark.conf.get("spark.sql.adaptive.enabled"))
```
## Peças
put, read, broadcast, files
## Dica
Ler e escrever configurações: `get` e `set`.
## Explicação
O padrão é 200. Com o AQE ligado, o Spark junta partições pequenas sozinho depois do shuffle.

# @game id=g6-02 domain=6 type=blanks level=2 title="Liquid clustering"
## Desafio
Crie uma tabela organizada pelas colunas mais filtradas e depois deixe o Databricks escolher as chaves.
## Código
```sql
CREATE OR REPLACE TABLE main.default.vendas_lc [[CLUSTER BY]] (franchiseID, dateTime)
AS SELECT * FROM samples.bakehouse.sales_transactions;
[[OPTIMIZE]] main.default.vendas_lc;
ALTER TABLE main.default.vendas_lc CLUSTER BY [[AUTO]];
DESCRIBE DETAIL main.default.vendas_lc
```
## Peças
PARTITIONED BY, ZORDER BY, VACUUM, SMART
## Dica
A palavra-chave é "agrupar por"; quem reorganiza os arquivos é o comando de otimização.
## Explicação
Trocar as chaves não reescreve a tabela. Liquid clustering não combina com `PARTITIONED BY` nem com `ZORDER`.

# @game id=g6-03 domain=6 type=write level=2 title="Não derrube o driver"
## Desafio
Traga para o driver **só 5 linhas** de um DataFrame que pode ser enorme.
## Código
```python
from pyspark.sql import functions as F
df = spark.range(0, 1000000).withColumn("x", F.col("id") * 2)
amostra = [[df.limit(5).collect()]]
print(amostra)
```
## Aceita
- df.take(5)
- df.head(5)
## Dica
Limite antes de coletar.
## Explicação
`collect()` sem limite tenta trazer tudo para a memória do driver: é a causa clássica de Driver OOM.

# @game id=g6-04 domain=6 type=order level=2 title="Roteiro de diagnóstico"
## Desafio
Coloque os passos de diagnóstico de um job que falhou na ordem certa.
## Código
```text
Ler o erro de baixo para cima e achar o Caused by mais interno
Classificar: compute, biblioteca, memória ou dado
Corrigir a causa
Usar Repair run nas tarefas que falharam
```
## Peças
```text
Rodar o job inteiro de novo para ver se passa
```
## Saída
```text
Job reparado: só as tarefas que falharam e suas dependentes rodaram de novo.
```
## Dica
Entender, classificar, corrigir, reexecutar só o necessário.
## Explicação
"Rodar tudo de novo para ver se passa" gasta tempo e dinheiro, e não resolve um erro de lógica.

# @game id=g6-05 domain=6 type=blanks level=3 title="Sintoma e causa na Spark UI"
## Desafio
Complete o diagnóstico de cada sintoma.
## Código
```text
Uma task demora minutos e as outras segundos  →  [[skew]]
Métrica "Spill (disk)" alta                  →  [[partição maior que a memória]]
Milhares de tasks de milissegundos           →  [[arquivos pequenos]]
OutOfMemory no driver                        →  [[collect()]]
```
## Peças
broadcast, AQE desligado, cache, timeout
## Saída
```text
Diagnóstico completo.
```
## Dica
Desbalanceamento de chaves; dado que não coube; arquivos minúsculos; dado demais trazido ao driver.
## Explicação
Na tabela de estatísticas das tasks, skew aparece como **máximo muito maior que a mediana**.

# @game id=g6-06 domain=6 type=write level=2 title="Instalar uma biblioteca"
## Desafio
O notebook falhou com `ModuleNotFoundError: No module named 'unidecode'`. Complete o comando mágico que instala a versão fixa.
## Código
```text
[[%pip install unidecode==1.3.8]]
```
## Aceita
- re:^%pip install unidecode(==[\d.]+)?$
## Saída
```text
Successfully installed unidecode-1.3.8
Note: you may need to restart the kernel using %restart_python or dbutils.library.restartPython()
```
## Dica
Comando mágico de pip, com `==versão`.
## Explicação
Depois do `%pip`, o Python reinicia e as variáveis somem. Por isso os `%pip` ficam na primeira célula.

# @game id=g7-01 domain=7 type=blanks level=1 title="As três portas do acesso"
## Desafio
Dê ao grupo `analistas` acesso de leitura à tabela de clientes.
## Código
```sql
CREATE OR REPLACE TABLE main.default.clientes_jogo AS SELECT * FROM samples.bakehouse.sales_customers;
GRANT [[USE CATALOG]] ON CATALOG main TO analistas;
GRANT [[USE SCHEMA]] ON SCHEMA main.default TO analistas;
GRANT [[SELECT]] ON TABLE main.default.clientes_jogo TO analistas;
SHOW GRANTS ON TABLE main.default.clientes_jogo
```
## Peças
READ, BROWSE, MODIFY, ACCESS
## Dica
Entrar no prédio, chegar ao andar, abrir a sala.
## Explicação
Sem `USE CATALOG` e `USE SCHEMA`, o `SELECT` na tabela não adianta. E lembre: no Unity Catalog não existe DENY.

# @game id=g7-02 domain=7 type=write level=1 title="Retirar um acesso"
## Desafio
Retire do grupo `analistas` a permissão de leitura que você acabou de dar.
## Código
```sql
CREATE TABLE IF NOT EXISTS main.default.clientes_jogo AS SELECT * FROM samples.bakehouse.sales_customers;
[[REVOKE SELECT ON TABLE main.default.clientes_jogo FROM analistas]];
SHOW GRANTS ON TABLE main.default.clientes_jogo
```
## Dica
O oposto de GRANT ... TO é ... FROM.
## Explicação
Como tudo é negado por padrão, revogar é a forma de tirar acesso. Não existe DENY no Unity Catalog.

# @game id=g7-03 domain=7 type=blanks level=2 title="Managed ou external?"
## Desafio
Complete as frases sobre o que o `DROP TABLE` faz em cada tipo de tabela.
## Código
```text
DROP em tabela MANAGED   → apaga [[metadados e dados]]
DROP em tabela EXTERNAL  → apaga [[só os metadados]]
Recuperar managed em 7 dias → [[UNDROP]]
```
## Peças
nada, RESTORE, só os dados
## Saída
```text
Correto.
```
## Dica
Na external, os arquivos são "seus".
## Explicação
Prefira managed por padrão: ganha predictive optimization e o `UNDROP` como rede de segurança.

# @game id=g7-04 domain=7 type=blanks level=3 title="Filtro de linha"
## Desafio
Admins veem tudo; os outros, só clientes de SP. Complete a função e aplique na tabela.
## Código
```sql
CREATE OR REPLACE TABLE main.default.rls_jogo AS
SELECT * FROM read_files('/Volumes/main/default/raw/clientes/clientes.csv', format => 'csv', header => true);
CREATE OR REPLACE FUNCTION main.default.so_sp(uf STRING) RETURNS [[BOOLEAN]]
RETURN [[is_account_group_member]]('admins') OR uf = 'SP';
ALTER TABLE main.default.rls_jogo SET [[ROW FILTER]] main.default.so_sp ON (uf);
SELECT uf, count(*) AS clientes FROM main.default.rls_jogo GROUP BY uf
```
## Peças
STRING, is_member, current_user, COLUMN MASK, WHERE
## Dica
O filtro devolve verdadeiro ou falso. A função de grupo recomendada é a de grupos da **conta**.
## Explicação
Como você está como admin, vê todas as UFs. Rode `lab.como("ana")` num notebook e consulte de novo: só SP aparece.

# @game id=g7-05 domain=7 type=blanks level=3 title="Mascarar e-mail"
## Desafio
Mostre o e-mail completo só para admins; para os outros, só o domínio.
## Código
```sql
CREATE OR REPLACE TABLE main.default.mask_jogo AS
SELECT * FROM read_files('/Volumes/main/default/raw/clientes/clientes.csv', format => 'csv', header => true);
CREATE OR REPLACE FUNCTION main.default.mascara_jogo(email STRING) RETURNS STRING
RETURN CASE WHEN is_account_group_member('admins') THEN email ELSE concat('***@', split(email, '@')[1]) END;
ALTER TABLE main.default.mask_jogo ALTER COLUMN email [[SET MASK]] main.default.mascara_jogo;
SELECT nome, email FROM main.default.mask_jogo LIMIT 3
```
## Peças
SET FILTER, SET TAGS, MASK WITH
## Dica
"Defina a máscara".
## Explicação
Você está como admin, por isso vê o e-mail completo. Para um analista, a mesma consulta mostra `***@exemplo.com`. A proteção fica na própria tabela e vale em qualquer ferramenta: notebook, SQL Warehouse ou Power BI.

# @game id=g7-06 domain=7 type=write level=2 title="Marcar coluna sensível"
## Desafio
Marque a coluna `email` com a tag governada `pii = email`, para que políticas ABAC a encontrem.
## Código
```sql
CREATE TABLE IF NOT EXISTS main.default.mask_jogo AS
SELECT * FROM read_files('/Volumes/main/default/raw/clientes/clientes.csv', format => 'csv', header => true);
ALTER TABLE main.default.mask_jogo ALTER COLUMN email [[SET TAGS ('pii' = 'email')]]
```
## Aceita
- SET TAGS ("pii"="email")
## Dica
SET TAGS ('chave' = 'valor')
## Explicação
Com ABAC, uma política no schema mascara toda coluna com essa tag, inclusive em tabelas criadas no futuro.

# @game id=g7-07 domain=7 type=order level=2 title="Criar um volume e listar"
## Desafio
Monte a sequência: criar um volume para arquivos de entrada e listar os volumes do schema.
## Código
```sql
CREATE VOLUME IF NOT EXISTS main.default.entrada_jogo;
SHOW VOLUMES IN main.default
```
## Peças
```sql
CREATE TABLE main.default.entrada_jogo LOCATION '/Volumes/entrada';
```
## Dica
Arquivos não tabulares ficam em volumes, não em tabelas.
## Explicação
Volumes têm permissões próprias: `READ VOLUME` e `WRITE VOLUME`. O caminho fica `/Volumes/main/default/entrada_jogo/`.

# @game id=g1-09 domain=1 type=blanks level=1 title="Widgets como parâmetros"
## Desafio
Crie um widget de lista com os ambientes e leia o valor escolhido.
## Código
```python
dbutils.[[widgets]].[[dropdown]]("ambiente", "dev", ["dev", "prod"])
ambiente = dbutils.widgets.[[get]]("ambiente")
print("Ambiente:", ambiente)
```
## Peças
secrets, fs, combobox, select, read
## Dica
Widgets ficam em `dbutils.widgets`. Uma lista fechada de opções é um "dropdown".
## Explicação
Quando o notebook roda como tarefa de job, o parâmetro `ambiente` do job preenche esse widget. Sem parâmetro, vale o padrão `dev`.

# @game id=g1-10 domain=1 type=write level=2 title="SQL com parâmetro seguro"
## Desafio
Complete o marcador de parâmetro para filtrar as lojas pelo estado guardado em `uf`, sem concatenar texto.
## Código
```python
uf = "SP"
display(spark.sql("SELECT name, city FROM samples.bakehouse.sales_franchises WHERE state = [[:uf]]", args={"uf": uf}))
```
## Dica
Dois-pontos seguidos do nome da chave em `args`.
## Explicação
Marcadores de parâmetro evitam SQL injection e problemas com aspas dentro do valor. Montar SQL com f-string é um dos primeiros pontos levantados em code review.

# @game id=g3-15 domain=3 type=blanks level=1 title="Limpar CPF e pegar o domínio"
## Desafio
Deixe só os dígitos do CPF e extraia o domínio do e-mail.
## Código
```python
from pyspark.sql import functions as F
df = spark.createDataFrame([("123.456.789-09", "ana@empresa.com.br")], ["cpf", "email"])
display(df
    .withColumn("cpf_limpo", F.[[regexp_replace]]("cpf", "[^0-9]", ""))
    .withColumn("dominio", F.[[regexp_extract]]("email", "@(.+)$", 1)))
```
## Peças
replace, split, substring, translate_all
## Dica
Uma função substitui por expressão regular; a outra extrai um grupo da expressão.
## Explicação
`[^0-9]` significa "qualquer caractere que não seja dígito". O `1` em `regexp_extract` é o número do grupo entre parênteses.

# @game id=g3-16 domain=3 type=blanks level=2 title="Relatório mensal com datas"
## Desafio
Agrupe as vendas pelo **início do mês** e calcule o faturamento.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
mensal = (vendas
    .groupBy(F.[[date_trunc]]("[[month]]", "dateTime").alias("mes"))
    .agg(F.round(F.sum("totalPrice"), 2).alias("faturamento"))
    .orderBy("mes"))
display(mensal)
```
## Peças
date_format, to_date, year, day, MM
## Dica
"Truncar a data" no nível do mês.
## Explicação
`date_trunc` mantém o tipo data, então o resultado ordena corretamente. `date_format(..., "yyyy-MM")` também agruparia, mas devolve texto.

# @game id=g3-17 domain=3 type=write level=2 title="Empilhar pelo nome das colunas"
## Desafio
Os dois DataFrames têm as colunas em ordem diferente. Empilhe-os sem misturar dados.
## Código
```python
jan = spark.createDataFrame([(1, "pix")], "id INT, pagamento STRING")
fev = spark.createDataFrame([("cartao", 2)], "pagamento STRING, id INT")
display(jan.[[unionByName]](fev))
```
## Dica
Existe uma versão do `union` que casa as colunas "pelo nome".
## Explicação
O `union` comum casa pela posição: aqui colocaria "cartao" na coluna `id` (ou falharia pelo tipo). `unionByName` é o seguro.

# @game id=g3-18 domain=3 type=order level=2 title="Consulta no esquema estrela"
## Desafio
Monte a consulta que soma o faturamento por estado, juntando a fato de vendas com a dimensão de lojas.
## Código
```sql
SELECT l.state AS estado, round(sum(f.totalPrice), 2) AS faturamento
FROM samples.bakehouse.sales_transactions f
JOIN samples.bakehouse.sales_franchises l ON f.franchiseID = l.franchiseID
GROUP BY l.state
ORDER BY faturamento DESC
```
## Peças
```sql
WHERE sum(f.totalPrice) > 0
```
## Dica
FROM com a fato, JOIN com a dimensão, depois agrupar e ordenar.
## Explicação
É o padrão de toda consulta em esquema estrela: a fato traz os números, a dimensão traz o ângulo de análise. Agregação não pode ir no WHERE; para filtrar grupos, use HAVING.

# @game id=g5-06 domain=5 type=blanks level=2 title="Testar uma transformação"
## Desafio
Escreva o teste: crie a entrada, o resultado esperado e compare.
## Código
```python
from pyspark.sql import functions as F
from pyspark.testing import [[assertDataFrameEqual]]

def padronizar_status(df):
    return df.withColumn("status", F.upper(F.trim("status")))

entrada = spark.createDataFrame([(1, " pago ")], "id INT, status STRING")
esperado = spark.createDataFrame([(1, "PAGO")], "id INT, status STRING")
[[assertDataFrameEqual]](padronizar_status(entrada), [[esperado]])
print("teste passou")
```
## Peças
assertEqual, entrada, compare, check
## Dica
Compara o resultado da função com o DataFrame esperado.
## Explicação
Testes com DataFrames pequenos e conhecidos pegam regressões antes da produção. No projeto, ficam em `tests/` e rodam com pytest no CI.

# @game id=g5-07 domain=5 type=write level=3 title="Função reutilizável com transform"
## Desafio
Aplique a função `adicionar_auditoria` ao DataFrame usando o método que encadeia funções.
## Código
```python
from pyspark.sql import functions as F
def adicionar_auditoria(df):
    return df.withColumn("processado_em", F.current_timestamp())
lojas = spark.table("samples.bakehouse.sales_franchises")
display(lojas.[[transform(adicionar_auditoria)]].select("name", "processado_em").limit(3))
```
## Aceita
- transform( adicionar_auditoria )
## Dica
`df.transform(funcao)` chama `funcao(df)`.
## Explicação
Encadear funções pequenas com `.transform` deixa o pipeline legível e cada passo testável isoladamente.

# @game id=g1-11 domain=1 type=blanks level=1 title="Condições combinadas"
## Desafio
Filtre as vendas no **pix** com **4 ou mais** unidades. Lembre: no PySpark não se usa `and`.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
r = vendas.filter((F.col("paymentMethod") [[==]] "pix") [[&]] (F.col("quantity") >= 4))
print(r.count())
```
## Peças
=, and, |, &&, is
## Dica
Igualdade tem dois sinais. "E" no PySpark é um símbolo, não uma palavra.
## Explicação
`&` (e), `|` (ou), `~` (não), sempre com cada condição entre parênteses. Com `and`, o Python tentaria converter a coluna em verdadeiro/falso e daria erro.

# @game id=g1-12 domain=1 type=blanks level=1 title="Nomear e fixar valores"
## Desafio
Calcule o valor bruto com um nome legível e acrescente a moeda fixa "BRL".
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
display(vendas.select("product",
    (F.col("quantity") * F.col("unitPrice")).[[alias]]("bruto"),
    F.[[lit]]("BRL").alias("moeda")).limit(3))
```
## Peças
name, rename, value, const
## Dica
Um comando dá nome a uma coluna calculada; o outro cria uma coluna com valor literal.
## Explicação
`alias` é o `AS` do SQL. `lit` transforma um valor Python em coluna, igual em todas as linhas.

# @game id=g1-13 domain=1 type=write level=2 title="Testar nulos do jeito certo"
## Desafio
Mantenha só as linhas em que `valor` é **nulo**.
## Código
```python
from pyspark.sql import functions as F
df = spark.createDataFrame([(1, 10.0), (2, None)], "id INT, valor DOUBLE")
display(df.filter([[F.col("valor").isNull()]]))
```
## Aceita
- F.col("valor").isnull()
- "valor IS NULL"
- df.valor.isNull()
- df["valor"].isNull()
## Dica
Comparar com `None` usando `==` não funciona.
## Explicação
Qualquer comparação com nulo dá nulo, e o filtro descarta. Por isso existem `isNull()` e `isNotNull()`.

# @game id=g1-14 domain=1 type=blanks level=2 title="Agrupar com várias métricas"
## Desafio
Por produto: número de vendas, unidades vendidas e clientes distintos.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
r = vendas.[[groupBy]]("product").[[agg]](
    F.count("*").alias("vendas"),
    F.[[sum]]("quantity").alias("unidades"),
    F.[[countDistinct]]("customerID").alias("clientes"))
display(r.orderBy(F.desc("unidades")).limit(5))
```
## Peças
select, having, total, distinct, collect
## Dica
Agrupe, depois agregue. Contar valores distintos tem função própria.
## Explicação
`groupBy` sozinho devolve um GroupedData que espera uma agregação. Por dentro, cada partição faz uma agregação parcial antes do shuffle.

# @game id=g1-15 domain=1 type=order level=2 title="Pipeline do começo ao fim"
## Desafio
Monte o pipeline: ler, filtrar, juntar, agrupar e gravar.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
lojas = spark.table("samples.bakehouse.sales_franchises")
validas = vendas.filter(F.col("quantity") > 1)
por_uf = validas.join(lojas, "franchiseID").groupBy("state").agg(F.sum("totalPrice").alias("faturamento"))
por_uf.write.mode("overwrite").saveAsTable("main.default.jogo_faturamento_uf")
display(spark.table("main.default.jogo_faturamento_uf").orderBy(F.desc("faturamento")))
```
## Peças
```python
por_uf = validas.groupBy("state").join(lojas, "franchiseID")
```
## Dica
Só dá para agrupar por `state` depois do join que traz essa coluna.
## Explicação
O `write` é a ação que dispara tudo. Antes dele, cada linha só acrescentou passos ao plano.
