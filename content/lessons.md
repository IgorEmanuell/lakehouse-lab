# @lesson id=d1-fundamentos domain=1 title="Do zero: dados, tabelas, schemas e SQL"

Antes de falar de Databricks, vale construir a base. Tudo o que um engenheiro de dados faz gira em torno de uma ideia simples: **guardar fatos de forma organizada para que alguém consiga fazer perguntas sobre eles depois**. Esta lição explica essa base com calma. Se algo já for familiar, leia mesmo assim: os termos aqui vão aparecer em todas as outras lições.

## O que é um "dado"

Um dado é um **fato registrado**. "A Ana comprou 3 croissants às 9h12 na loja de Curitiba, pagou com cartão" é um fato. Sozinho ele vale pouco. Milhões deles, organizados, respondem perguntas como "qual loja vende mais croissant de manhã?" ou "clientes que pagam com cartão compram mais?".

O problema é que fatos chegam bagunçados: texto livre, planilhas diferentes, sistemas que escrevem datas de jeitos diferentes. O trabalho do engenheiro de dados é **pegar fatos bagunçados e transformá-los em tabelas confiáveis**.

## O que é uma tabela (de verdade)

Pense numa planilha, mas com regras rígidas. Uma tabela tem:

- **Colunas**: cada uma é um *atributo* do fato, com um **nome** e um **tipo**. Exemplo: `quantity` do tipo inteiro.
- **Linhas** (ou *registros*): cada uma é **um fato**. Uma linha = uma venda.
- **Schema**: o "contrato" da tabela, ou seja, a lista de colunas com seus tipos. É ele que garante que a coluna `quantity` nunca vai receber o texto "três".

A diferença para a planilha está nas regras. Numa planilha você pode escrever "três" no meio de uma coluna de números, misturar datas em formatos diferentes, deixar uma célula com um comentário. Numa tabela, o schema **proíbe** isso. Essa rigidez parece chata, mas é o que permite que 50 pessoas e 200 relatórios confiem no mesmo dado.

Veja uma tabela real do simulador. Ela registra vendas de uma rede de padarias (cada linha é uma venda):

```sql
SELECT * FROM samples.bakehouse.sales_transactions LIMIT 5
```

Agora veja o **schema** dela, isto é, o contrato:

```sql
DESCRIBE TABLE samples.bakehouse.sales_transactions
```

Leia o resultado com atenção. `transactionID` é `bigint` (inteiro grande), `dateTime` é `timestamp` (data e hora), `unitPrice` é `double` (número com casas decimais), `product` é `string` (texto). Cada tipo diz **o que pode entrar** e **o que dá para fazer** com a coluna: dá para somar `double`, dá para extrair o mês de um `timestamp`, mas não dá para somar texto.

### Os tipos que você mais vai usar

| Tipo | Guarda | Exemplo |
|---|---|---|
| `INT` / `BIGINT` | inteiros (BIGINT para valores enormes, como IDs) | `3`, `98213409` |
| `DOUBLE` | números com casas decimais (aproximados) | `4.75` |
| `DECIMAL(10,2)` | números decimais exatos, usados para dinheiro | `1999.90` |
| `STRING` | texto | `'Croissant'` |
| `DATE` | só a data | `2025-03-14` |
| `TIMESTAMP` | data e hora | `2025-03-14 09:12:00` |
| `BOOLEAN` | verdadeiro ou falso | `true` |
| `ARRAY`, `STRUCT`, `MAP` | dados aninhados (lista, objeto, dicionário) | `['a','b']` |

> **Na prática:** dinheiro em `DOUBLE` gera erros de arredondamento (0.1 + 0.2 = 0.30000000000000004). Em sistemas financeiros, use `DECIMAL`.

## Chaves: como uma tabela "conversa" com outra

Repare que a tabela de vendas tem `customerID` e `franchiseID`, mas não tem o nome do cliente nem a cidade da loja. Isso é proposital. Os dados do cliente ficam em **outra** tabela, e a venda só guarda o identificador.

- **Chave primária**: a coluna que identifica uma linha de forma única. Em `sales_customers`, é `customerID`.
- **Chave estrangeira**: uma coluna que aponta para a chave de outra tabela. Em `sales_transactions`, `customerID` aponta para o cliente.

Por que separar? Se o cliente muda de e-mail, você altera **uma** linha em `sales_customers`, e não as 300 vendas dele. Para juntar as informações de novo na hora da consulta, usa-se um **JOIN**:

```sql
SELECT t.transactionID, t.product, t.quantity, c.first_name, c.city
FROM samples.bakehouse.sales_transactions t
JOIN samples.bakehouse.sales_customers c ON t.customerID = c.customerID
LIMIT 5
```

Leia o `ON` como "junte cada venda com o cliente cujo `customerID` é igual ao da venda".

## SQL: perguntando coisas às tabelas

**SQL** é a linguagem para fazer perguntas a tabelas. Uma consulta tem uma ordem lógica que vale decorar, porque explica muitos erros:

1. `FROM`: de qual tabela os dados vêm.
2. `WHERE`: quais linhas entram (filtra **antes** de agrupar).
3. `GROUP BY`: junta linhas em grupos.
4. `HAVING`: filtra **grupos** (depois de agrupar).
5. `SELECT`: quais colunas e cálculos aparecem.
6. `ORDER BY`: ordena o resultado.
7. `LIMIT`: corta o número de linhas.

Exemplo: "quanto cada produto faturou, considerando só vendas com 2 ou mais unidades, mostrando os que passaram de 100?"

```sql
SELECT product,
       count(*)              AS vendas,
       round(sum(totalPrice), 2) AS faturamento
FROM samples.bakehouse.sales_transactions
WHERE quantity >= 2
GROUP BY product
HAVING sum(totalPrice) > 100
ORDER BY faturamento DESC
```

Siga a ordem lógica: primeiro o `FROM` pega todas as vendas; o `WHERE` descarta as de 1 unidade; o `GROUP BY` cria um grupo por produto; o `HAVING` descarta grupos pequenos; o `SELECT` calcula as colunas; o `ORDER BY` ordena. Por isso não dá para usar `faturamento` no `WHERE`: quando o `WHERE` roda, essa coluna ainda não existe.

## Python e DataFrames: a mesma ideia em código

No Databricks você também manipula tabelas em Python com **PySpark**. A estrutura central é o **DataFrame**: uma tabela (linhas, colunas e schema) que você manipula com métodos em vez de SQL. A mesma pergunta de cima, em PySpark:

```python
from pyspark.sql import functions as F

vendas = spark.table("samples.bakehouse.sales_transactions")

resultado = (vendas
    .filter(F.col("quantity") >= 2)                      # WHERE
    .groupBy("product")                                  # GROUP BY
    .agg(F.count("*").alias("vendas"),
         F.round(F.sum("totalPrice"), 2).alias("faturamento"))
    .filter(F.col("faturamento") > 100)                  # HAVING
    .orderBy(F.desc("faturamento")))                     # ORDER BY

resultado.printSchema()
display(resultado)
```

`spark` é a **SparkSession**, a porta de entrada para tudo: ler tabelas, rodar SQL, criar DataFrames. Ela já vem pronta em todo notebook do Databricks.

SQL e PySpark produzem **exatamente o mesmo plano de execução**. Não existe "o mais rápido": escolha o que deixa o código mais claro. No mercado, é comum usar SQL para transformações simples e Python quando há lógica (laços, funções, testes, leitura de APIs).

## Dois mundos: sistemas que operam e sistemas que analisam

Existem dois tipos de banco de dados, e entender a diferença explica por que o Databricks existe:

- **OLTP** (transacional): o banco do sistema da loja. Faz milhares de operações pequenas por segundo ("registre esta venda", "atualize o estoque deste item"). Exemplos: PostgreSQL, MySQL, SQL Server. É otimizado para mexer em **poucas linhas por vez**.
- **OLAP** (analítico): onde se fazem as perguntas grandes ("faturamento por mês nos últimos 5 anos"). Lê **milhões de linhas, mas poucas colunas**. É aqui que o Databricks atua.

Rodar relatórios pesados direto no banco OLTP deixaria o sistema da loja lento. Por isso os dados são **copiados** do OLTP para uma plataforma analítica. Esse transporte e essa organização são o trabalho do engenheiro de dados: a sigla clássica é **ETL** (*Extract, Transform, Load*), ou **ELT** quando você primeiro carrega o dado bruto e transforma depois, dentro da plataforma, que é o padrão no Databricks.

## Catálogo, schema e tabela: o endereço completo

Num ambiente real há milhares de tabelas. Para organizar, o Databricks usa um endereço de **três partes**, como pasta, subpasta e arquivo:

```
catalogo.schema.tabela
samples.bakehouse.sales_transactions
```

- **Catálogo** (`samples`): o nível mais alto. Empresas costumam ter um por ambiente (`dev`, `prod`) ou por área.
- **Schema** (`bakehouse`), também chamado de *database*: agrupa tabelas de um assunto.
- **Tabela** (`sales_transactions`).

Atenção à palavra "schema": ela tem **dois sentidos**. Pode ser o *contrato de colunas* de uma tabela ou o *segundo nível do endereço*. O contexto diz qual é.

```sql
SELECT current_catalog(), current_schema(), current_user()
```

Se você não escrever o endereço completo, o Databricks usa o catálogo e o schema atuais. Em código de produção, **sempre** escreva o nome completo: evita gravar na tabela errada.

## Resumo

- Tabela = linhas (fatos) + colunas (atributos) + schema (contrato de tipos).
- Chaves ligam tabelas; o JOIN junta de volta na consulta.
- SQL tem ordem lógica: FROM, WHERE, GROUP BY, HAVING, SELECT, ORDER BY, LIMIT.
- DataFrame é a tabela em Python; SQL e PySpark geram o mesmo plano.
- OLTP opera o negócio; OLAP analisa. O engenheiro de dados leva o dado de um para o outro.
- Endereço completo: `catalogo.schema.tabela`.

> **Pegadinha de prova:** a prova assume que você domina SQL e o básico de PySpark. Ela não pergunta "o que é uma tabela", mas cobra, por exemplo, que `HAVING` filtra depois do agrupamento e que o namespace do Unity Catalog tem três níveis.

# @lesson id=d1-spark domain=1 title="Como o Spark funciona por dentro"

O Databricks foi criado pelos autores do **Apache Spark**. Entender como o Spark trabalha explica por que algumas consultas voam e outras travam, e isso é o que separa quem "escreve código que roda" de quem é contratado como engenheiro de dados.

## O problema: dado demais para um computador

Um notebook pessoal tem uns 16 GB de memória. Uma tabela de vendas de uma rede varejista pode ter 5 TB. Não cabe. A solução do Spark é **dividir o trabalho entre muitas máquinas**, que juntas formam um **cluster**.

Analogia: você precisa contar 10 milhões de votos. Sozinho, levaria semanas. Com 100 pessoas, você divide as urnas, cada uma conta as suas, e no fim alguém soma os resultados parciais. O Spark faz exatamente isso.

## Driver e executors

- **Driver**: o "coordenador". É onde seu código Python roda. Ele não processa os dados pesados: ele **planeja** o trabalho e distribui tarefas.
- **Executors**: os "contadores". Ficam nas máquinas *worker* e processam os pedaços de dados em paralelo.

```
          seu notebook
               │
           [ DRIVER ]  planeja, divide em tarefas, junta resultados
          /    │     \
   [EXECUTOR][EXECUTOR][EXECUTOR]  processam partições em paralelo
```

## Partições: os pedaços dos dados

O Spark divide um DataFrame em **partições**, pedaços de linhas. Cada partição é processada por uma **tarefa** (*task*) num executor. Mais partições = mais paralelismo (até o limite de núcleos disponíveis).

```python
vendas = spark.table("samples.bakehouse.sales_transactions")
print("linhas:", vendas.count())
print("partições:", vendas.rdd.getNumPartitions())

redistribuido = vendas.repartition(8)
print("depois do repartition:", redistribuido.rdd.getNumPartitions())
```

## Lazy evaluation: o Spark só trabalha quando precisa

Esta é a ideia mais importante da lição. Quando você escreve um `filter` ou um `select`, o Spark **não executa nada**. Ele só anota o que você quer. Existem dois tipos de operação:

- **Transformações** (*lazy*): descrevem um novo DataFrame. `select`, `filter`, `withColumn`, `groupBy`, `join`, `orderBy`. Retornam na hora, sem processar dados.
- **Ações**: pedem um resultado concreto e **disparam** o processamento. `count()`, `show()`, `display()`, `collect()`, `write...`.

Por que isso é bom? Porque, ao ver o pedido inteiro, o Spark consegue **otimizar**. Se você filtra depois de ler, ele empurra o filtro para dentro da leitura e lê menos dados. Esse otimizador se chama **Catalyst**.

```python
from pyspark.sql import functions as F

# Nada é processado aqui: só se monta o plano
caros = (spark.table("samples.bakehouse.sales_transactions")
         .filter(F.col("unitPrice") > 20)
         .select("product", "unitPrice"))

# explain() mostra o plano que o Spark montou
caros.explain()

# Agora sim: count() é uma ação e dispara o trabalho
print(caros.count())
```

Leia o plano **de baixo para cima**: primeiro `FileScan` (lê o arquivo), depois `Filter`, depois `Project` (escolhe colunas).

## Shuffle: a operação cara

Algumas transformações precisam que linhas com a mesma chave fiquem **na mesma máquina**. Para somar o faturamento por produto, todas as vendas de "Croissant" precisam se encontrar. Se estão espalhadas, o Spark **move dados pela rede** entre executors. Isso se chama **shuffle** e é a parte mais cara de quase todo job.

- **Narrow** (sem shuffle): `filter`, `select`, `withColumn`. Cada partição se resolve sozinha.
- **Wide** (com shuffle): `groupBy`, `join` (na maioria dos casos), `orderBy`, `distinct`, `repartition`.

```python
por_produto = spark.table("samples.bakehouse.sales_transactions").groupBy("product").count()
por_produto.explain()
```

No plano, `Exchange hashpartitioning` **é o shuffle**. Repare também nos dois `HashAggregate`: o Spark conta parcialmente em cada partição antes de mover os dados (como os contadores de votos que somam a própria urna antes de entregar ao coordenador), e assim move bem menos dados.

## Jobs, stages e tasks

Quando uma ação roda, o Spark cria um **job**. O job é dividido em **stages** a cada shuffle, e cada stage em **tasks** (uma por partição). Você verá isso na Spark UI (no Laboratório, em "Spark UI").

- 1 ação → 1 ou mais jobs.
- Cada shuffle → fronteira entre stages.
- Cada partição → 1 task.

## Por que isso importa no trabalho

- Um `collect()` numa tabela de 1 bilhão de linhas tenta trazer tudo para o **driver** e derruba o cluster (erro de memória). Use `display()`, `limit()` ou grave em tabela.
- Um job lento quase sempre é culpa de shuffle grande ou de uma partição muito maior que as outras (*skew*). Você aprende a diagnosticar no módulo 6.
- Escrever um `filter` cedo ou tarde dá no mesmo: o Catalyst reorganiza. Mas uma UDF Python no meio do caminho atrapalha a otimização.

> **Pegadinha de prova:** saiba classificar operações em transformação ou ação, e saiba que `groupBy`, `join` e `orderBy` causam shuffle. "Por que meu código não deu erro, mas só falhou no `count()`?" Porque a transformação só roda na ação.

# @lesson id=d1-cmd1 domain=1 title="PySpark comando a comando 1: ler, olhar e escolher colunas"

Esta é a primeira de três lições que apresentam os comandos do PySpark **um de cada vez**. Para cada comando você vai ver:

- **Para que serve**: o problema que ele resolve.
- **Como funciona**: o que o Spark faz por dentro.
- **Em SQL**: o equivalente, quando existe, para você ligar ao que já conhece.
- **Exemplo isolado**: só aquele comando, para rodar e observar.

No fim de cada lição, os comandos são **combinados** num código maior, do jeito que aparecem no trabalho. Todos os exemplos usam a tabela de vendas da padaria (`samples.bakehouse.sales_transactions`): cada linha é uma venda.

Antes de começar, duas ideias do módulo anterior que explicam quase tudo:

1. Um **DataFrame** é uma tabela distribuída: linhas, colunas e schema, espalhados em partições.
2. Comandos são **transformações** (só descrevem um novo DataFrame, sem processar nada) ou **ações** (disparam o processamento e devolvem um resultado). Em cada comando abaixo, você verá qual é o caso.

## spark: a porta de entrada

### `spark`

**Para que serve:** é a **SparkSession**, o objeto que dá acesso a tudo: ler tabelas e arquivos, rodar SQL, criar DataFrames e configurar a sessão.

**Como funciona:** no Databricks ela já vem criada em todo notebook, com o nome `spark`. Fora do Databricks, você criaria com `SparkSession.builder.getOrCreate()`.

```python
print(spark.version)
print(spark.catalog.currentCatalog())
```

## Ler dados

### `spark.table("nome")`

**Para que serve:** ler uma **tabela do catálogo** como DataFrame.

**Como funciona:** consulta o Unity Catalog para descobrir onde a tabela está e qual o schema, e devolve um DataFrame que **ainda não leu nenhum dado** (é lazy). A leitura só acontece quando uma ação pedir.

**Em SQL:** `SELECT * FROM nome`.

```python
vendas = spark.table("samples.bakehouse.sales_transactions")
print(type(vendas))
```

Repare que nada foi mostrado: `vendas` é só a "receita" de uma tabela.

### `spark.read`

**Para que serve:** ler **arquivos** (CSV, JSON, Parquet…) que ainda não são tabela.

**Como funciona:** devolve um *leitor* que você configura com `.format()`, `.option()` e `.schema()` e finaliza com `.load(caminho)`, ou usa um atalho como `.csv(caminho)` e `.json(caminho)`.

**Em SQL:** `SELECT * FROM read_files('caminho')`.

```python
clientes = spark.read.csv("/Volumes/main/default/raw/clientes", header=True, inferSchema=True)
print(clientes.columns)
```

### `spark.sql("consulta")`

**Para que serve:** rodar SQL e receber o resultado como DataFrame, para continuar em Python.

**Como funciona:** o SQL vira o mesmo plano que o PySpark geraria. Não há diferença de desempenho.

```python
por_pagamento = spark.sql("SELECT paymentMethod, count(*) AS vendas FROM samples.bakehouse.sales_transactions GROUP BY paymentMethod")
display(por_pagamento)
```

## Olhar os dados

### `display(df)` e `df.show()`

**Para que serve:** ver as linhas.

**Como funciona:** são **ações**: disparam o processamento e trazem algumas linhas para o driver. `display` é do Databricks e mostra uma tabela interativa (até 1.000 linhas por padrão). `show(n)` é do Spark puro e imprime texto (20 linhas por padrão).

```python
vendas = spark.table("samples.bakehouse.sales_transactions")
vendas.show(3)
```

`show(3, truncate=False)` não corta textos longos.

### `df.printSchema()`

**Para que serve:** ver o **contrato** do DataFrame: nomes, tipos e se aceitam nulo.

**Como funciona:** só lê metadados, não processa dados. É o primeiro comando a rodar depois de ler algo novo.

**Em SQL:** `DESCRIBE nome`.

```python
spark.table("samples.bakehouse.sales_transactions").printSchema()
```

### `df.columns` e `df.dtypes`

**Para que serve:** obter a lista de colunas (e tipos) **como lista Python**, para usar no código.

**Como funciona:** são propriedades, sem parênteses. Não processam dados.

```python
vendas = spark.table("samples.bakehouse.sales_transactions")
print(vendas.columns)
print(vendas.dtypes[:3])
```

Uso prático: `[c for c in vendas.columns if c.endswith("ID")]` seleciona todas as colunas de identificador.

### `df.count()`

**Para que serve:** contar as linhas.

**Como funciona:** é uma **ação**. Em tabelas Delta, o Spark muitas vezes responde só com as estatísticas do log, sem ler os arquivos.

**Em SQL:** `SELECT count(*) FROM nome`.

```python
print(spark.table("samples.bakehouse.sales_transactions").count())
```

### `df.limit(n)`

**Para que serve:** ficar só com as primeiras `n` linhas.

**Como funciona:** é uma **transformação** (devolve outro DataFrame). Útil para testar um código pesado num pedaço pequeno.

**Em SQL:** `LIMIT n`.

```python
display(spark.table("samples.bakehouse.sales_transactions").limit(2))
```

### `df.first()`, `df.take(n)` e `df.collect()`

**Para que serve:** trazer linhas **para o Python**, como objetos `Row`, para usar valores no código.

**Como funciona:** são ações que copiam os dados para a memória do **driver**. `first()` traz uma linha, `take(n)` traz `n`, `collect()` traz **tudo**. Por isso, `collect()` em tabela grande derruba o driver.

```python
vendas = spark.table("samples.bakehouse.sales_transactions")
primeira = vendas.first()
print(primeira)
print("Produto da primeira venda:", primeira["product"])
```

### `df.describe()`

**Para que serve:** estatísticas rápidas (contagem, média, desvio, mínimo, máximo) para explorar números.

```python
display(spark.table("samples.bakehouse.sales_transactions").select("quantity", "totalPrice").describe())
```

## Escolher colunas

### `df.select(...)`

**Para que serve:** escolher **quais colunas** ficam, em que ordem, e calcular colunas novas no caminho.

**Como funciona:** transformação. Recebe nomes (`"product"`), colunas (`F.col("product")`) ou expressões (`F.col("quantity") * 2`). Escolher só o que precisa reduz os dados lidos: com Parquet/Delta, colunas não selecionadas nem saem do disco.

**Em SQL:** a lista do `SELECT`.

```python
vendas = spark.table("samples.bakehouse.sales_transactions")
display(vendas.select("product", "quantity", "totalPrice").limit(3))
```

### `F.col("nome")`

**Para que serve:** referir-se a uma coluna **como objeto**, para fazer contas e comparações com ela.

**Como funciona:** `F` é o módulo `pyspark.sql.functions`, importado por convenção como `from pyspark.sql import functions as F`. `F.col("quantity") * 2` não calcula nada na hora: descreve uma expressão que o Spark vai aplicar em cada linha.

```python
from pyspark.sql import functions as F

vendas = spark.table("samples.bakehouse.sales_transactions")
display(vendas.select("product", F.col("quantity") * 10).limit(3))
```

Repare no nome feio da coluna calculada: `(quantity * 10)`. Para isso existe o próximo comando.

### `.alias("nome")`

**Para que serve:** dar nome a uma coluna calculada.

**Em SQL:** `AS nome`.

```python
from pyspark.sql import functions as F

vendas = spark.table("samples.bakehouse.sales_transactions")
display(vendas.select("product", (F.col("quantity") * 10).alias("dezenas")).limit(3))
```

### `F.lit(valor)`

**Para que serve:** criar uma coluna com um **valor fixo**, igual em todas as linhas.

**Como funciona:** "lit" vem de *literal*. Muitas funções exigem colunas como argumento; `lit` transforma um valor Python em coluna.

```python
from pyspark.sql import functions as F

display(spark.table("samples.bakehouse.sales_transactions").select("product", F.lit("BRL").alias("moeda")).limit(2))
```

### `df.drop(...)` e `df.withColumnRenamed(antigo, novo)`

**Para que serve:** remover colunas e renomear colunas.

**Como funciona:** transformações. `drop` de uma coluna que não existe **não dá erro** (é ignorado), o que pode esconder um nome digitado errado.

```python
vendas = spark.table("samples.bakehouse.sales_transactions")
enxuto = vendas.drop("customerID", "franchiseID").withColumnRenamed("paymentMethod", "pagamento")
print(enxuto.columns)
```

## Juntando as peças

Agora um código como os do trabalho, usando só os comandos desta lição. Leia os comentários e tente prever o resultado antes de rodar:

```python
from pyspark.sql import functions as F

# 1. lê a tabela (transformação: nada processado ainda)
vendas = spark.table("samples.bakehouse.sales_transactions")

# 2. confere o contrato antes de mexer
vendas.printSchema()

# 3. escolhe, calcula e dá nomes de negócio
relatorio = vendas.select(
    F.col("transactionID").alias("id_venda"),
    F.col("product").alias("produto"),
    "quantity",
    (F.col("quantity") * F.col("unitPrice")).alias("valor_calculado"),
    F.lit("BRL").alias("moeda"),
).withColumnRenamed("quantity", "quantidade")

# 4. ações: só aqui o Spark trabalha
print("Linhas:", relatorio.count())
display(relatorio.limit(5))
```

O padrão **ler → conferir schema → escolher e nomear → ação** aparece no começo de quase todo notebook. Na próxima lição, você aprende a filtrar linhas, ordenar e criar colunas com regras.

> **Pegadinha de prova:** `printSchema`, `columns`, `select`, `limit`, `drop` e `withColumnRenamed` não processam dados. `show`, `display`, `count`, `first`, `take` e `collect` são ações. `collect()` traz tudo para o driver.

# @lesson id=d1-cmd2 domain=1 title="PySpark comando a comando 2: filtrar, ordenar e criar colunas"

Na lição anterior você leu dados e escolheu colunas. Agora vai escolher **linhas**, **ordenar** e **criar colunas** com regras. Mesmo formato: um comando de cada vez, depois tudo junto.

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
```

Rode a célula acima primeiro: os exemplos abaixo usam `F` e `vendas`.

## Filtrar linhas

### `df.filter(condição)` e `df.where(condição)`

**Para que serve:** manter só as linhas que satisfazem uma condição.

**Como funciona:** transformação. `filter` e `where` são **o mesmo comando** com dois nomes. A condição pode ser uma expressão de coluna (`F.col("quantity") > 3`) ou um texto SQL (`"quantity > 3"`). O Spark **empurra o filtro para a leitura** (*predicate pushdown*): com Delta e Parquet, arquivos que não podem conter linhas válidas nem são lidos.

**Em SQL:** `WHERE`.

```python
grandes = vendas.filter(F.col("quantity") > 3)
print(grandes.count(), "vendas com mais de 3 unidades")
```

O mesmo em texto SQL, que às vezes é mais legível:

```python
print(vendas.where("quantity > 3").count())
```

### Comparações: `==`, `!=`, `>`, `>=`, `<`, `<=`

**Como funciona:** em Python, igualdade é `==` (dois sinais). Um só (`=`) é atribuição e dá erro de sintaxe.

```python
print(vendas.filter(F.col("paymentMethod") == "pix").count(), "vendas no pix")
```

### Combinar condições: `&` (e), `|` (ou), `~` (não)

**Para que serve:** filtros com mais de uma regra.

**Como funciona:** no PySpark **não** se usa `and`, `or` e `not` do Python, e sim `&`, `|` e `~`. Cada condição precisa estar **entre parênteses**, porque `&` tem precedência maior que `>` em Python. Esquecer os parênteses é o erro mais comum de quem começa.

**Em SQL:** `AND`, `OR`, `NOT`.

```python
pix_grande = vendas.filter((F.col("paymentMethod") == "pix") & (F.col("quantity") >= 4))
print(pix_grande.count())

nao_pix = vendas.filter(~(F.col("paymentMethod") == "pix"))
print(nao_pix.count())
```

### `.isin(...)`, `.between(a, b)`, `.contains(...)`, `.startswith(...)`

**Para que serve:** atalhos para condições comuns.

- `isin("a", "b")`: o valor está na lista? (SQL: `IN`)
- `between(2, 3)`: entre 2 e 3, **inclusive** nas duas pontas. (SQL: `BETWEEN`)
- `contains("Bolo")`, `startswith("Café")`: busca em texto. (SQL: `LIKE '%Bolo%'`, `LIKE 'Café%'`)

```python
display(vendas
    .filter(F.col("product").startswith("Café") & F.col("quantity").between(2, 3))
    .select("product", "quantity", "paymentMethod")
    .limit(3))
```

### `.isNull()` e `.isNotNull()`

**Para que serve:** testar nulos.

**Como funciona:** `F.col("x") == None` **não funciona**, porque comparar com nulo dá nulo, e o filtro descarta. Use sempre `isNull()` ou `isNotNull()`.

**Em SQL:** `IS NULL`, `IS NOT NULL`.

```python
df = spark.createDataFrame([(1, 10.0), (2, None)], "id INT, valor DOUBLE")
display(df.filter(F.col("valor").isNull()))
```

## Remover repetidos

### `df.distinct()` e `df.dropDuplicates([...])`

**Para que serve:** eliminar linhas repetidas.

**Como funciona:** `distinct()` compara **todas** as colunas. `dropDuplicates(["col"])` considera só as colunas indicadas e mantém **uma** linha por combinação (qual delas não é garantido). Os dois causam **shuffle**, porque linhas iguais precisam se encontrar na mesma partição.

**Em SQL:** `SELECT DISTINCT`.

```python
display(vendas.select("paymentMethod").distinct())
print(vendas.dropDuplicates(["customerID"]).count(), "clientes diferentes compraram")
```

## Ordenar

### `df.orderBy(...)` (ou `df.sort(...)`)

**Para que serve:** ordenar as linhas.

**Como funciona:** transformação **cara**: para ordenar globalmente, o Spark redistribui os dados por faixas de valores (shuffle). Por padrão a ordem é crescente; use `F.desc("col")` ou `F.col("col").desc()` para decrescente. Você pode passar várias colunas para desempate.

**Em SQL:** `ORDER BY`.

```python
display(vendas
    .orderBy(F.desc("totalPrice"), "transactionID")
    .select("transactionID", "product", "totalPrice")
    .limit(5))
```

Ordenar só faz sentido no **fim** (para mostrar ou gravar um ranking). Ordenar no meio do pipeline gasta um shuffle à toa.

## Criar e alterar colunas

### `df.withColumn(nome, expressão)`

**Para que serve:** criar uma coluna nova ou **substituir** uma existente (se o nome já existir).

**Como funciona:** transformação que devolve um novo DataFrame com todas as colunas anteriores mais a nova. O DataFrame original não muda (DataFrames são **imutáveis**).

**Em SQL:** `SELECT *, expressão AS nome`.

```python
com_bruto = vendas.withColumn("bruto", F.col("quantity") * F.col("unitPrice"))
display(com_bruto.select("quantity", "unitPrice", "bruto").limit(3))
```

### `.cast("tipo")`

**Para que serve:** converter o tipo de uma coluna.

**Como funciona:** se a conversão for impossível (texto "abc" para número), o resultado é nulo (com o modo ANSI desligado) ou erro (com ANSI ligado, o padrão em versões novas do Databricks).

**Em SQL:** `CAST(col AS tipo)`.

```python
com_data = vendas.withColumn("data", F.col("dateTime").cast("date"))
display(com_data.select("dateTime", "data").limit(3))
```

### `F.when(...).when(...).otherwise(...)`

**Para que serve:** criar uma coluna com **regras**: "se isto, então aquilo".

**Como funciona:** as condições são testadas **em ordem**, e a primeira verdadeira vence. Sem `otherwise`, as linhas que não caírem em nenhuma regra ficam com nulo.

**Em SQL:** `CASE WHEN ... THEN ... ELSE ... END`.

```python
com_faixa = vendas.withColumn("faixa",
    F.when(F.col("totalPrice") >= 100, "alta")
     .when(F.col("totalPrice") >= 40, "média")
     .otherwise("baixa"))
display(com_faixa.select("totalPrice", "faixa").limit(5))
```

### `F.coalesce(a, b, ...)` e `df.fillna(...)`

**Para que serve:** substituir nulos. `coalesce` devolve o primeiro valor não nulo da lista; `fillna` preenche nulos de várias colunas de uma vez.

```python
df = spark.createDataFrame([(1, None, "SP"), (2, 5.0, None)], "id INT, valor DOUBLE, uf STRING")
display(df.withColumn("valor_ok", F.coalesce("valor", F.lit(0.0))))
display(df.fillna({"uf": "N/D"}))
```

## Juntando as peças

Um pedido real: "liste as 5 maiores vendas pagas no cartão ou no pix, com mais de uma unidade, mostrando a faixa de valor e a data". Cada linha do código usa um comando desta lição:

```python
from pyspark.sql import functions as F

vendas = spark.table("samples.bakehouse.sales_transactions")

top = (vendas
    .filter(F.col("paymentMethod").isin("cartao", "pix"))          # só cartão e pix
    .filter(F.col("quantity") > 1)                                  # mais de uma unidade
    .withColumn("data", F.col("dateTime").cast("date"))            # timestamp → data
    .withColumn("faixa",                                            # regra de negócio
        F.when(F.col("totalPrice") >= 100, "alta")
         .when(F.col("totalPrice") >= 40, "média")
         .otherwise("baixa"))
    .select("transactionID", "data", "product", "quantity", "totalPrice", "faixa")
    .orderBy(F.desc("totalPrice"), "transactionID")                # ordenar só no fim
    .limit(5))

display(top)
```

Repare na ordem: **filtrar cedo** (menos dados nos passos seguintes), **criar colunas**, **selecionar** o que será mostrado e **ordenar no fim**. O Catalyst otimizaria mesmo que a ordem fosse outra, mas escrever assim deixa a intenção clara para quem lê.

> **Pegadinha de prova:** `filter` = `where`. Condições combinadas usam `&`, `|`, `~`, com parênteses. Para nulos, `isNull()`, nunca `== None`. `orderBy` e `distinct` causam shuffle. `when` sem `otherwise` gera nulo.

# @lesson id=d1-cmd3 domain=1 title="PySpark comando a comando 3: agrupar, juntar e gravar"

Última parte da série: **agrupar** (resumir muitas linhas), **juntar** tabelas e **gravar** o resultado. Com estas três lições, você conhece os comandos que aparecem em praticamente todo pipeline.

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
lojas = spark.table("samples.bakehouse.sales_franchises")
```

Rode a célula acima primeiro.

## Agrupar

### `df.groupBy(colunas)`

**Para que serve:** separar as linhas em **grupos** que têm o mesmo valor nas colunas indicadas, para resumir cada grupo.

**Como funciona:** sozinho, `groupBy` não devolve um DataFrame, e sim um objeto `GroupedData`, que **espera uma agregação** (`count`, `agg`…). Por dentro, o Spark faz em duas etapas:

1. **Agregação parcial:** cada partição resume as próprias linhas ("nesta partição, Croissant aparece 12 vezes").
2. **Shuffle e agregação final:** os resumos parciais de cada grupo são enviados para a mesma partição e somados.

Por isso um `groupBy` custa um shuffle, mas move bem menos dados do que se mandasse cada linha.

**Em SQL:** `GROUP BY`.

```python
display(vendas.groupBy("paymentMethod").count())
```

`count()` aqui é a forma curta para "quantas linhas em cada grupo".

### `.agg(...)` com funções de agregação

**Para que serve:** calcular **várias** métricas por grupo de uma vez.

**Como funciona:** recebe expressões de agregação do módulo `F`. As mais usadas:

| Função | Calcula | SQL |
|---|---|---|
| `F.count("*")` | linhas do grupo | `count(*)` |
| `F.count("col")` | valores **não nulos** | `count(col)` |
| `F.countDistinct("col")` | valores distintos | `count(DISTINCT col)` |
| `F.sum`, `F.avg`, `F.min`, `F.max` | soma, média, mínimo, máximo | iguais |
| `F.collect_set("col")` | lista de valores distintos do grupo | `collect_set` |

```python
por_produto = vendas.groupBy("product").agg(
    F.count("*").alias("vendas"),
    F.sum("quantity").alias("unidades"),
    F.round(F.avg("totalPrice"), 2).alias("ticket_medio"),
    F.countDistinct("customerID").alias("clientes"))
display(por_produto.limit(5))
```

Sem `alias`, as colunas ficam com nomes como `sum(quantity)`, difíceis de usar depois.

### Filtrar depois de agrupar (o `HAVING` do PySpark)

**Como funciona:** não existe um comando `having`. Basta fazer um `filter` **depois** do `agg`, usando o nome que você deu à métrica.

```python
populares = por_produto.filter(F.col("vendas") > 30)
display(populares.orderBy(F.desc("vendas")))
```

## Juntar tabelas

### `df.join(outro, on, how)`

**Para que serve:** combinar as colunas de duas tabelas, ligando linhas pela chave.

**Como funciona:** três argumentos:

- `outro`: o DataFrame da direita.
- `on`: a chave. Como texto (`"franchiseID"`) quando o nome é igual dos dois lados, o que deixa **uma** coluna de chave no resultado; ou como expressão (`vendas.franchiseID == lojas.franchiseID`).
- `how`: o tipo: `"inner"` (padrão), `"left"`, `"right"`, `"full"`, `"left_semi"`, `"left_anti"`.

Por dentro, se uma tabela é pequena, o Spark a copia para todos os executors (**broadcast join**, sem shuffle da tabela grande). Senão, faz shuffle dos dois lados (**sort-merge join**).

**Em SQL:** `JOIN ... ON` ou `JOIN ... USING`.

```python
com_loja = vendas.join(lojas, "franchiseID", "inner")
display(com_loja.select("transactionID", "product", "name", "city").limit(3))
```

### `df.union(outro)` e `df.unionByName(outro)`

**Para que serve:** **empilhar** linhas de dois DataFrames com as mesmas colunas (por exemplo, vendas de dois meses).

**Como funciona:** `union` casa as colunas **pela posição**; `unionByName`, **pelo nome** (mais seguro). Nenhum dos dois remove repetidos: para isso, `.distinct()` depois.

**Em SQL:** `UNION ALL` (e `UNION` remove repetidos).

```python
pix = vendas.filter("paymentMethod = 'pix'").select("transactionID", "paymentMethod")
cartao = vendas.filter("paymentMethod = 'cartao'").select("transactionID", "paymentMethod")
print(pix.unionByName(cartao).count(), "vendas no pix ou cartão")
```

## Gravar

### `df.write.mode(...).saveAsTable("nome")`

**Para que serve:** gravar o DataFrame como **tabela Delta** no catálogo, para que outras pessoas e jobs usem.

**Como funciona:** é uma **ação**: dispara todo o processamento acumulado. O `mode` decide o que fazer se a tabela já existir:

| mode | Comportamento |
|---|---|
| `"errorifexists"` (padrão) | Falha se a tabela existir |
| `"overwrite"` | Substitui todo o conteúdo (gera nova versão Delta) |
| `"append"` | Acrescenta linhas |
| `"ignore"` | Não faz nada se existir |

**Em SQL:** `CREATE OR REPLACE TABLE ... AS SELECT` (overwrite) ou `INSERT INTO` (append).

```python
resumo = vendas.groupBy("paymentMethod").count()
resumo.write.mode("overwrite").saveAsTable("main.default.resumo_pagamento")
display(spark.table("main.default.resumo_pagamento"))
```

Para gravar **arquivos** em vez de tabela: `df.write.format("parquet").save("/Volumes/...")`.

## Juntando as peças: um pipeline completo

Agora as três lições juntas. Pedido do negócio: "faturamento e ticket médio por estado, só das vendas com mais de uma unidade, gravado numa tabela gold e mostrando os estados que faturaram mais de 1.000".

```python
from pyspark.sql import functions as F

# ler (lição 1)
vendas = spark.table("samples.bakehouse.sales_transactions")
lojas = spark.table("samples.bakehouse.sales_franchises")

# filtrar e preparar (lição 2)
vendas_validas = (vendas
    .filter(F.col("quantity") > 1)
    .select("franchiseID", "transactionID", "totalPrice"))

# juntar e agrupar (lição 3)
por_estado = (vendas_validas
    .join(lojas.select("franchiseID", "state"), "franchiseID")
    .groupBy("state")
    .agg(F.count("*").alias("vendas"),
         F.round(F.sum("totalPrice"), 2).alias("faturamento"),
         F.round(F.avg("totalPrice"), 2).alias("ticket_medio")))

# gravar (ação: só aqui tudo roda)
por_estado.write.mode("overwrite").saveAsTable("main.default.gold_faturamento_uf")

# consultar o resultado, filtrando depois de agregar
display(spark.table("main.default.gold_faturamento_uf")
        .filter(F.col("faturamento") > 1000)
        .orderBy(F.desc("faturamento")))
```

Repare em dois hábitos de quem trabalha com isso: selecionar **só as colunas necessárias antes do join** (`lojas.select("franchiseID", "state")`) e dar **nomes de negócio** às métricas. A partir daqui, os módulos seguintes usam esses comandos o tempo todo, e você vai reconhecer cada um.

> **Pegadinha de prova:** `groupBy` sozinho não é DataFrame: precisa de `count()` ou `agg()`. Não existe `having`: use `filter` depois do `agg`. `join` por nome de coluna evita coluna duplicada. `union` é por posição; `unionByName`, por nome. `write` é ação; o modo padrão falha se a tabela existir.

# @lesson id=d1-lakehouse domain=1 title="Lakehouse, Delta Lake e Unity Catalog"

Agora que você sabe o que é uma tabela e como o Spark processa dados, dá para entender **o problema que o Databricks resolve** e as três peças que aparecem em toda pergunta da prova: lakehouse, Delta Lake e Unity Catalog.

## A história em três atos

**Ato 1: o data warehouse (anos 1990 em diante).** Empresas copiavam dados para bancos analíticos caros (Teradata, Oracle, depois Redshift, Snowflake). Era confiável: tabelas com schema, transações, SQL rápido. Mas o armazenamento era caro, o formato era fechado (só o próprio banco lia os dados) e não servia para dados não estruturados (imagens, logs, texto) nem para machine learning.

**Ato 2: o data lake (anos 2010).** Com a nuvem, guardar arquivos ficou baratíssimo (Amazon S3, Azure ADLS, Google GCS). As empresas jogavam **tudo** em arquivos e processavam com Spark. Barato e flexível, mas sem regras: não havia transação (um job que caía no meio deixava metade dos arquivos escritos), não havia controle de schema, não dava para fazer `UPDATE`. Muitos lakes viraram "pântanos de dados": ninguém confiava neles.

**Ato 3: o lakehouse.** A ideia do Databricks: manter os dados em **arquivos abertos e baratos no armazenamento da nuvem** (como no lake) e adicionar por cima uma camada que traz **as garantias do warehouse** (transações, schema, SQL rápido, governança). Essa camada é o **Delta Lake**, e a governança é o **Unity Catalog**.

## Parquet: o formato dos arquivos

Os dados de uma tabela Delta ficam em arquivos **Parquet**. Para entender por que, compare com CSV:

- **CSV** é *orientado a linhas*: guarda `1,Ana,8.5` e depois `2,Bruno,6.0`. Para somar só a coluna de notas, você precisa ler o arquivo inteiro.
- **Parquet** é *colunar*: guarda todos os IDs juntos, depois todos os nomes, depois todas as notas. Para somar as notas, lê só aquele bloco.

Como consultas analíticas leem **poucas colunas de muitas linhas**, o formato colunar lê muito menos dados. Além disso, valores parecidos juntos comprimem muito bem, e o Parquet guarda o **schema** e **estatísticas** (mínimo e máximo por bloco), que permitem pular blocos inteiros.

```python
produtos = spark.read.parquet("/Volumes/main/default/raw/parquet/produtos")
produtos.printSchema()   # o schema veio de dentro do arquivo, sem precisar inferir
display(produtos)
```

Mas Parquet sozinho é só um arquivo. Ele não sabe o que é "uma tabela com 40 arquivos", não sabe se uma escrita terminou, e não permite alterar uma linha. É isso que o Delta resolve.

## Delta Lake por dentro: o log de transações

Uma tabela Delta é uma **pasta** com duas coisas:

1. Arquivos **Parquet** com os dados.
2. Uma subpasta **`_delta_log/`** com arquivos JSON numerados (`00000000000000000000.json`, `...001.json`, …). Cada arquivo é um **commit**: o registro de uma operação.

O log é a **fonte da verdade**. Um leitor não lista a pasta para saber quais arquivos existem: ele lê o log, que diz "a versão atual da tabela é formada pelos arquivos A, B e C". Vamos ver isso acontecendo. Crie uma tabela, insira dados e altere uma linha:

```sql
CREATE OR REPLACE TABLE main.default.alunos (id INT, nome STRING, nota DOUBLE);
INSERT INTO main.default.alunos VALUES (1, 'Ana', 8.5), (2, 'Bruno', 6.0);
UPDATE main.default.alunos SET nota = 7.0 WHERE id = 2;
DESCRIBE HISTORY main.default.alunos
```

Três operações, três versões: `0` (CREATE), `1` (WRITE, o INSERT), `2` (UPDATE). Agora olhe a pasta da tabela e abra um commit:

```python
local = spark.sql("DESCRIBE DETAIL main.default.alunos").first()["location"]
print("A tabela mora em:", local)
display(dbutils.fs.ls(local + "/_delta_log"))
print(dbutils.fs.head(local + "/_delta_log/00000000000000000001.json", 700))
```

O commit `1` diz, em JSON: quem fez (`userName`), qual operação (`WRITE`) e qual arquivo Parquet foi **adicionado** (`"add": {"path": "part-0000…parquet"}`).

### Como isso entrega as garantias

- **Atomicidade (o "A" de ACID).** Uma escrita primeiro grava os arquivos Parquet novos e só no final grava o JSON do commit. Se o job cair no meio, o commit nunca é escrito e ninguém enxerga os arquivos órfãos. Ou a operação aparece inteira, ou não aparece.
- **Isolamento.** Quem lê a tabela usa a versão que existia quando começou a ler. Uma escrita acontecendo ao mesmo tempo não mistura nada.
- **UPDATE em arquivos que não mudam.** Parquet não pode ser editado. Então um `UPDATE` **reescreve** o arquivo que contém a linha alterada e grava no log: "remova o arquivo antigo, adicione o novo". O arquivo antigo continua no disco, só que fora da versão atual.
- **Time travel.** Como os arquivos antigos continuam lá e o log guarda cada versão, dá para ler a tabela como era antes:

```sql
SELECT * FROM main.default.alunos VERSION AS OF 1
```

O Bruno aparece com 6.0, a nota antes do `UPDATE`. Isso salva empregos: se alguém roda um `UPDATE` errado em produção, você consulta a versão anterior ou executa `RESTORE TABLE ... TO VERSION AS OF 1`.

### Schema enforcement: o contrato é respeitado

O Delta **recusa** escritas que não batem com o schema. Tente acrescentar uma coluna que a tabela não tem:

```python
novos = spark.createDataFrame([(3, "Caio", 9.0, "2B")], "id INT, nome STRING, nota DOUBLE, turma STRING")
novos.write.mode("append").saveAsTable("main.default.alunos")
```

Erro de *schema mismatch*. Isso é bom: evita que um arquivo mal formado contamine a tabela. Quando a coluna nova é **desejada**, você autoriza explicitamente com `mergeSchema` (isso é **schema evolution**):

```python
novos.write.mode("append").option("mergeSchema", "true").saveAsTable("main.default.alunos")
display(spark.table("main.default.alunos"))
```

As linhas antigas recebem `null` na coluna `turma`.

## Unity Catalog: quem pode ver o quê

Com centenas de pessoas acessando milhares de tabelas, surgem perguntas: quem pode ler a tabela de salários? De onde veio esta coluna? Quem apagou aquela tabela? O **Unity Catalog (UC)** é a camada de **governança** que responde isso em um lugar só, para todos os workspaces da empresa.

O que ele oferece:

- **Namespace de três níveis**: `catalogo.schema.objeto`. Objetos podem ser tabelas, views, **volumes** (pastas de arquivos), funções e modelos de ML.
- **Permissões** em SQL: `GRANT SELECT ON TABLE ... TO analistas`. Você estuda isso a fundo no módulo 7.
- **Linhagem** (*lineage*): rastreia automaticamente de quais tabelas e colunas cada tabela foi derivada.
- **Auditoria**: registra quem acessou o quê.
- **Descoberta**: busca, comentários e tags em tabelas e colunas.

Acima dos catálogos fica o **metastore**, normalmente **um por região de nuvem**, compartilhado pelos workspaces daquela região.

```sql
SHOW CATALOGS
```

```python
display(spark.sql("SHOW TABLES IN samples.bakehouse"))
```

O catálogo `hive_metastore` que às vezes aparece é o **legado**, de antes do UC. Projetos novos usam Unity Catalog.

## Control plane e compute plane

A prova pergunta onde cada coisa fica. Pense numa empresa de entregas: o **escritório** (control plane) recebe pedidos e organiza rotas; os **caminhões** (compute plane) fazem o trabalho pesado; a **mercadoria** (seus dados) fica no seu próprio depósito.

- **Control plane**: gerenciado pelo Databricks. Interface web, notebooks, agendador de jobs, Unity Catalog, APIs.
- **Compute plane**: onde o Spark processa dados. No **serverless**, as máquinas ficam na conta do Databricks; no **clássico**, ficam na **sua** conta de nuvem.
- **Dados**: no armazenamento em nuvem da sua empresa (S3, ADLS, GCS), em formato aberto. Se um dia a empresa sair do Databricks, os arquivos Parquet e o log Delta continuam lá e outras ferramentas leem.

## Na vida real

Em entrevistas para engenheiro de dados, "explique o que é o Delta Lake" é pergunta clássica. Uma boa resposta tem três frases: "É uma camada de armazenamento sobre Parquet que adiciona um log de transações. Esse log dá ACID, time travel e controle de schema. Por isso dá para fazer MERGE, UPDATE e DELETE de forma confiável em um data lake."

> **Pegadinha de prova:** o `_delta_log` é a fonte da verdade. Apagar arquivos Parquet "na mão" corrompe a tabela; use `DELETE`, `VACUUM` e `RESTORE`. E lembre: dados ficam no armazenamento do cliente; o control plane guarda metadados e interface, não os seus dados.

# @lesson id=d1-compute domain=1 title="Escolhendo o compute certo"

"Compute" é o conjunto de máquinas que roda seu código: o cluster da lição anterior. No Databricks você não compra máquinas; você escolhe **um tipo de compute** e paga pelo tempo de uso, medido em **DBUs** (*Databricks Units*, uma unidade de consumo cobrada por hora). Escolher o tipo errado é o erro mais caro que um engenheiro júnior comete, e a prova cobra isso diretamente.

## A pergunta certa: quem vai usar e como?

Antes de escolher, responda três perguntas:

1. **É interativo ou automático?** Uma pessoa explorando dados num notebook é diferente de um job que roda sozinho às 3h da manhã.
2. **É SQL puro ou Python/Spark?** Dashboards e analistas usam SQL; pipelines usam PySpark.
3. **Quanto controle preciso?** Bibliotecas específicas, configurações de Spark, acesso a GPU?

## Os tipos de compute

### Serverless (notebooks, jobs e pipelines)

O Databricks mantém um conjunto de máquinas sempre prontas. Seu código começa em **segundos**, sem configurar nada, e você paga só pelo uso. É o **padrão recomendado** hoje para quase tudo.

Limitações que caem na prova:

- Não tem init scripts nem bibliotecas JAR arbitrárias instaladas no cluster.
- Sem acesso completo ao `sparkContext` e à API RDD (a API antiga do Spark).
- Só algumas configurações `spark.conf` podem ser alteradas.
- Bibliotecas Python entram pelo ambiente do notebook ou com `%pip install`.

### All-purpose compute (interativo)

Um cluster que você cria, liga e compartilha com o time para **desenvolver**. Fica ligado enquanto alguém usa. É o **mais caro por DBU**. Use para explorar e desenvolver, nunca para produção agendada.

### Job compute

Um cluster **criado automaticamente quando o job começa e destruído quando termina**. Custa bem menos por DBU que o all-purpose. Era o padrão de produção antes do serverless e ainda é muito usado quando o job precisa de configurações que o serverless não permite.

### SQL Warehouse

Compute **só para SQL**: dashboards, ferramentas de BI (Power BI, Tableau), o editor SQL e analistas. Vem em três tipos: **Serverless** (recomendado, liga rápido), **Pro** e **Classic**. Usa o motor **Photon** por padrão.

### Compute de pipelines

Os Lakeflow Declarative Pipelines (módulo 3) gerenciam o próprio compute. Serverless é o recomendado.

## Resumo em uma tabela

| Situação | Escolha | Por quê |
|---|---|---|
| Explorar dados num notebook | Serverless ou all-purpose | Interativo; serverless liga em segundos |
| Job agendado de produção | Serverless jobs ou **job compute** | Paga só durante a execução; mais barato |
| Dashboard, BI, analista com SQL | **SQL Warehouse** | Feito para SQL concorrente e rápido |
| Job que precisa de JAR, init script ou config especial | Job compute clássico | Serverless não permite |
| Pipeline declarativo | Serverless do pipeline | Gerenciado automaticamente |

## Configurações do compute clássico

Quando você cria um cluster clássico (all-purpose ou job), estas opções importam:

- **Access mode**:
  - *Standard* (antes chamado *shared*): vários usuários no mesmo cluster, com isolamento entre eles. Funciona com Unity Catalog. É o padrão.
  - *Dedicated* (antes *single user*): atribuído a um usuário ou grupo. Necessário para algumas cargas, como RDD, certas bibliotecas de ML e GPU.
- **Databricks Runtime (DBR)**: a versão do Spark e das bibliotecas. Em produção, use versões **LTS** (*Long Term Support*), que recebem correções por mais tempo.
- **Photon**: motor de execução vetorizado, escrito em C++, que acelera SQL e DataFrames sem mudar o código. Custa mais DBU por hora, mas costuma terminar tão mais rápido que sai mais barato.
- **Autoscaling**: você define mínimo e máximo de workers, e o Databricks adiciona ou remove máquinas conforme a carga.
- **Auto termination**: desliga o cluster depois de X minutos sem uso. Sem isso, um cluster esquecido ligado no fim de semana vira conta alta na segunda.
- **Pools**: máquinas pré-aquecidas que reduzem o tempo de início de clusters clássicos (de minutos para segundos).
- **Cluster policies**: regras do administrador que limitam o que cada usuário pode criar (tamanho máximo, tipos de máquina, tags de custo obrigatórias).

Dá para consultar parte disso direto do código:

```python
print("Versão do Spark:", spark.version)
print("Runtime:", spark.conf.get("spark.databricks.clusterUsageTags.sparkVersion"))
print("Partições de shuffle:", spark.conf.get("spark.sql.shuffle.partitions"))
```

`spark.sql.shuffle.partitions` (padrão 200) é quantas partições o Spark cria depois de um shuffle, aquele `Exchange hashpartitioning(..., 200)` que você viu na lição sobre o Spark.

## Na vida real

Um cenário comum em empresa: o time desenvolve no all-purpose, agenda o notebook como job **no mesmo all-purpose** e esquece. O job roda todo dia num cluster caro que fica ligado 24 horas. A correção é mover o job para serverless ou job compute e ligar o auto termination no cluster interativo. Saber apontar isso numa entrevista mostra maturidade.

> **Pegadinha de prova:** job agendado em produção → **job compute** ou **serverless**, nunca all-purpose. Dashboard ou BI → **SQL Warehouse**. Precisa de init script ou JAR → **não** é serverless.

# @lesson id=d1-workspace domain=1 title="O dia a dia no Databricks: notebooks, dbutils e widgets"

Esta lição é sobre as ferramentas que você usa **todo dia** num emprego com Databricks: o notebook, os comandos mágicos, o `dbutils` e os widgets. A prova cobra pouco disso diretamente, mas quem não domina perde horas com coisas simples.

## O notebook

Um notebook é uma sequência de **células**. Cada célula tem uma linguagem padrão (a do notebook, normalmente Python), roda separadamente e mostra a saída logo abaixo. Todas as células de um notebook compartilham a mesma sessão: uma variável criada na célula 1 existe na célula 5.

Isso é ótimo para explorar e perigoso para produção. Se você rodar as células fora de ordem, o notebook pode funcionar na sua tela e falhar quando o job rodar de cima para baixo. **Antes de agendar um notebook, rode tudo do início numa sessão limpa** (no Databricks: *Run all* depois de reiniciar o Python).

## Comandos mágicos

A primeira linha de uma célula pode trocar a linguagem ou o comportamento dela:

| Comando | O que faz |
|---|---|
| `%sql` | A célula vira SQL |
| `%python`, `%scala`, `%r` | Troca a linguagem da célula |
| `%md` | Texto formatado (documentação dentro do notebook) |
| `%fs` | Atalho para comandos de arquivos (`%fs ls /Volumes/...`) |
| `%sh` | Comando de terminal no driver |
| `%pip` | Instala bibliotecas Python na sessão |
| `%run ./outro` | Executa outro notebook no mesmo contexto |

```python
%sql
SELECT state, count(*) AS lojas
FROM samples.bakehouse.sales_franchises
GROUP BY state
ORDER BY lojas DESC
```

```python
%fs ls /Volumes/main/default/raw
```

Um notebook bem feito para o time começa com uma célula `%md` explicando o que ele faz, de onde lê, onde grava e quem é o responsável.

## dbutils: o canivete suíço

`dbutils` é um objeto disponível em todo notebook com utilitários que não fazem parte do Spark:

- `dbutils.fs`: arquivos (listar, copiar, mover, apagar, ler o começo de um arquivo).
- `dbutils.widgets`: parâmetros do notebook.
- `dbutils.secrets`: credenciais guardadas com segurança.
- `dbutils.jobs.taskValues`: passar valores entre tarefas de um job.
- `dbutils.notebook`: rodar outro notebook e sair com um valor.

Trabalhando com arquivos num volume:

```python
pasta = "/Volumes/main/default/raw/tmp_aula"
dbutils.fs.mkdirs(pasta)
dbutils.fs.put(f"{pasta}/ola.txt", "olá, arquivo", True)   # True = sobrescrever
print(dbutils.fs.head(f"{pasta}/ola.txt"))
dbutils.fs.cp(f"{pasta}/ola.txt", f"{pasta}/copia.txt")
display(dbutils.fs.ls(pasta))
dbutils.fs.rm(pasta, True)                                  # True = recursivo
```

`dbutils.fs.rm(pasta, True)` apaga a pasta e tudo dentro dela, sem lixeira. Em volumes de produção, confira o caminho duas vezes.

## Widgets: notebooks com parâmetros

Widgets são campos de entrada no topo do notebook. Servem para duas coisas: deixar alguém escolher um valor ao rodar à mão, e receber os **parâmetros de um job** (o job preenche o widget com o mesmo nome).

```python
dbutils.widgets.text("data_ref", "2025-03-01", "Data de referência")
dbutils.widgets.dropdown("ambiente", "dev", ["dev", "prod"])

data_ref = dbutils.widgets.get("data_ref")
ambiente = dbutils.widgets.get("ambiente")
print(f"Processando {data_ref} em {ambiente}")
```

O segundo argumento é o valor padrão, usado quando ninguém informa outro. Com isso, o mesmo notebook roda em dev (padrão) e em prod (quando o job envia `ambiente = prod`).

## SQL com parâmetros, sem concatenar texto

Um erro comum é montar SQL juntando strings: `f"... WHERE state = '{uf}'"`. Além de quebrar com aspas no valor, isso abre espaço para **SQL injection**. Use **marcadores de parâmetro**:

```python
uf = "SP"
display(spark.sql(
    "SELECT name, city FROM samples.bakehouse.sales_franchises WHERE state = :uf",
    args={"uf": uf}))
```

`:uf` é substituído pelo valor de forma segura, com o tipo correto.

## Na vida real

Um notebook de produção típico tem esta forma: célula `%md` com a descrição; célula de widgets com valores padrão; célula de imports e configuração; células de transformação; e uma célula final que grava o resultado e registra quantas linhas foram processadas. Quem lê entende em um minuto o que ele faz.

> **Pegadinha de prova:** `%run` executa outro notebook no mesmo contexto (variáveis compartilhadas); `dbutils.notebook.run` roda separado. Parâmetros de job chegam como widgets. `%pip` reinicia o Python.

# @lesson id=d2-arquivos domain=2 title="Lendo arquivos: spark.read, read_files e consultas diretas"

Quase todo pipeline começa do mesmo jeito: **arquivos brutos** chegam de algum lugar (exportação de um sistema, um parceiro, um app) e você precisa transformá-los em tabelas. Esta lição ensina a ler arquivos com segurança e a entender o que pode dar errado.

## Onde os arquivos ficam: volumes

No Unity Catalog, arquivos que **não são tabelas** (CSV, JSON, imagens, PDFs) ficam em **volumes**. Um volume é uma pasta governada: tem dono, permissões (`READ VOLUME`, `WRITE VOLUME`) e um endereço no mesmo padrão de três níveis:

```
/Volumes/<catalogo>/<schema>/<volume>/<caminho dentro do volume>
/Volumes/main/default/raw/clientes/clientes.csv
```

Neste simulador, o volume `main.default.raw` já tem arquivos de exemplo. `dbutils.fs.ls` lista uma pasta, como o `ls` do terminal:

```python
display(dbutils.fs.ls("/Volumes/main/default/raw"))
```

Antes de ler um arquivo com Spark, **olhe o conteúdo bruto**. Isso evita metade dos problemas: você descobre o separador, se há cabeçalho, como as datas estão escritas.

```python
print(dbutils.fs.head("/Volumes/main/default/raw/clientes/clientes.csv", 300))
```

## Ler arquivos com o DataFrameReader

`spark.read` devolve um **DataFrameReader**, um "configurador de leitura". Você diz o formato, passa opções e chama `load` com o caminho:

```python
clientes = (spark.read
    .format("csv")                  # tipo de arquivo
    .option("header", "true")       # a 1ª linha tem os nomes das colunas
    .option("inferSchema", "true")  # o Spark tenta adivinhar os tipos
    .load("/Volumes/main/default/raw/clientes/clientes.csv"))

clientes.printSchema()
display(clientes.limit(5))
```

O que cada opção faz, e por que importa:

- `header`: sem ele, o Spark trata a linha de cabeçalho como dado e chama as colunas de `_c0`, `_c1`…
- `inferSchema`: sem ele, **todas** as colunas de um CSV viram `string`, porque CSV é texto puro e não carrega tipos. Com ele, o Spark lê os dados uma vez a mais para adivinhar os tipos.

### Por que, em produção, você declara o schema

`inferSchema` é cômodo para explorar, mas tem três problemas: lê os dados duas vezes (lento em arquivos grandes), pode adivinhar errado (um CEP `01310` vira o número `1310`), e o schema pode mudar sem aviso de um dia para o outro. Em produção, você **declara** o schema. A forma mais simples é uma string DDL (o mesmo formato do `CREATE TABLE`):

Este arquivo de produtos usa `;` como separador (comum em sistemas brasileiros, porque a vírgula é separador decimal):

```python
schema = "id_produto INT, nome STRING, categoria STRING, preco DOUBLE"

produtos = spark.read.csv(
    "/Volumes/main/default/raw/produtos",
    schema=schema,
    sep=";",
    header=True)

produtos.printSchema()
display(produtos)
```

Repare que o caminho é a **pasta**, não o arquivo. O Spark lê todos os arquivos dentro dela como uma tabela só. É assim que se lê um dia inteiro de exportações de uma vez.

### JSON

JSON guarda objetos com campos e valores, e pode ter dados aninhados (listas dentro de objetos). O Spark espera, por padrão, **um objeto JSON por linha** (formato chamado *JSON Lines*). Se o arquivo for um único JSON formatado em várias linhas, use `multiLine`:

```python
eventos = spark.read.option("multiLine", "true").json("/Volumes/main/default/raw/eventos/eventos.json")
eventos.printSchema()
```

Note no schema que JSON **traz estrutura**: `usuario` virou um `struct` com campos dentro, e `tags` virou um `array`. Você aprende a navegar nisso na lição de dados semiestruturados.

## Ler arquivos em SQL

Em SQL há dois jeitos.

**`read_files`** é a função recomendada. Aceita as mesmas opções e infere o schema:

```sql
SELECT * FROM read_files('/Volumes/main/default/raw/pedidos', format => 'json') LIMIT 5
```

**Consulta direta pelo caminho**, com o formato antes do caminho entre crases. Útil para uma olhada rápida:

```sql
SELECT _metadata.file_name AS arquivo, count(*) AS linhas
FROM json.`/Volumes/main/default/raw/pedidos`
GROUP BY ALL
```

`_metadata` é uma **coluna oculta** disponível em toda leitura de arquivo: traz o nome do arquivo, o caminho, o tamanho e a data de modificação. Ela só aparece se você pedir. Na prática, guardar `_metadata.file_path` na tabela bronze é um hábito valioso: quando um dado estranho aparecer, você sabe de qual arquivo ele veio.

`GROUP BY ALL` agrupa por todas as colunas que não são agregações. Economiza digitação.

## Quando o arquivo vem quebrado

Arquivos reais vêm com problemas: um valor de texto onde deveria haver número, uma linha cortada, JSON inválido. Veja este arquivo propositalmente sujo:

```python
print(dbutils.fs.head("/Volumes/main/default/raw/sujos/registros.json"))
```

Há um `"valor": "abc"`, uma data em formato brasileiro e uma linha que nem é JSON válido (`{id: 5, valor: 1}`). O Spark tem três **modos** para lidar com isso:

| Modo | O que faz com a linha ruim | Quando usar |
|---|---|---|
| `PERMISSIVE` (padrão) | Mantém a linha, põe `null` no que não deu e guarda o texto original em `_corrupt_record` | Bronze: nunca perder dado |
| `DROPMALFORMED` | Descarta a linha silenciosamente | Raramente; você perde dados sem saber |
| `FAILFAST` | Interrompe a leitura com erro | Quando dado ruim deve parar tudo |

```python
sujo = spark.read.option("mode", "PERMISSIVE").json("/Volumes/main/default/raw/sujos")
display(sujo)
```

A linha inválida aparece com tudo `null`, exceto `_corrupt_record`, que guarda o texto original. Você pode separar essas linhas numa tabela de quarentena e investigar depois, sem travar o pipeline.

## Na vida real

O fluxo típico de quem recebe um arquivo novo:

1. Olhar o bruto (`dbutils.fs.head`).
2. Ler com `inferSchema` só para explorar.
3. Escrever o schema definitivo à mão.
4. Ler com schema explícito e modo `PERMISSIVE`, guardando `_metadata.file_path`.
5. Gravar como tabela bronze.

> **Pegadinha de prova:** CSV sem `inferSchema` e sem schema → tudo `string`. `inferSchema` lê os dados duas vezes. JSON com vários objetos formatados em várias linhas precisa de `multiLine`. `_metadata` só aparece se for selecionada.

# @lesson id=d2-ctas-copy domain=2 title="CTAS e COPY INTO (ingestão em lote incremental)"

Ler um arquivo num DataFrame é temporário: quando o notebook fecha, o DataFrame some. Para que o dado fique disponível para todo mundo, você grava numa **tabela**. Esta lição mostra dois jeitos de fazer isso em SQL e, principalmente, o problema que o segundo resolve.

## CTAS: criar uma tabela a partir de uma consulta

**CTAS** é a sigla de `CREATE TABLE AS SELECT`. Você escreve uma consulta e o resultado vira uma tabela nova. O schema da tabela vem **da consulta**.

```sql
CREATE OR REPLACE TABLE main.default.clientes_bronze AS
SELECT *,
       current_timestamp()      AS ingerido_em,
       _metadata.file_name      AS arquivo_origem
FROM read_files('/Volumes/main/default/raw/clientes/clientes.csv',
                format => 'csv', header => true)
```

Repare nas duas colunas extras. `ingerido_em` registra quando o dado entrou; `arquivo_origem` registra de onde veio. Essas colunas de **auditoria** são padrão em tabelas bronze.

```sql
DESCRIBE TABLE main.default.clientes_bronze
```

Detalhes que a prova cobra:

- CTAS **não** aceita declarar colunas (`CREATE TABLE t (id INT) AS SELECT…` é erro). Para controlar tipos, use `CAST` no `SELECT`.
- `CREATE OR REPLACE` substitui a tabela inteira, mas **mantém o histórico** (é uma nova versão Delta, e dá para voltar com time travel). Já `DROP` + `CREATE` apaga o histórico.
- `CREATE TABLE IF NOT EXISTS … AS SELECT` não faz nada se a tabela já existir.

## O problema da carga incremental

Imagine: todo dia chega um arquivo novo de vendas na pasta. Você precisa carregar **só o arquivo novo**. Se usar CTAS todo dia, relê a pasta inteira (cada vez mais lenta). Se usar `INSERT INTO … SELECT` na pasta toda, **duplica** os dados de ontem. Você precisaria guardar uma lista de "arquivos já carregados" e consultá-la. É exatamente isso que o `COPY INTO` faz sozinho.

## COPY INTO: carga idempotente

`COPY INTO` carrega arquivos de uma pasta para uma tabela e **lembra quais arquivos já carregou**. Rodar de novo pula os já processados. Essa propriedade tem nome: **idempotência**, ou seja, executar uma vez ou dez vezes dá o mesmo resultado. Em engenharia de dados, idempotência é ouro: se um job falha e é reexecutado, não duplica nada.

```sql
CREATE TABLE IF NOT EXISTS main.default.vendas_bronze;

COPY INTO main.default.vendas_bronze
FROM '/Volumes/main/default/raw/vendas_csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true')
```

Leia o resultado: `num_inserted_rows` mostra quantas linhas entraram. **Rode a célula acima de novo.** Desta vez, `num_inserted_rows = 0`: os dois arquivos já tinham sido carregados.

Agora simule a chegada do arquivo de março. `lab.chegar_arquivo` é um utilitário deste simulador (não existe no Databricks real) que move o próximo arquivo da fila para o volume:

```python
lab.chegar_arquivo("vendas_csv")
```

Rode o `COPY INTO` mais uma vez: só as linhas do arquivo novo entram.

### Por que `mergeSchema` está ali

`CREATE TABLE IF NOT EXISTS main.default.vendas_bronze;` sem colunas cria uma tabela Delta **vazia e sem schema**. No primeiro `COPY INTO`, o schema dos arquivos precisa ser "fundido" na tabela, e isso exige `'mergeSchema' = 'true'`. Também é o que permite aceitar uma coluna nova que apareça nos arquivos meses depois.

### Opções úteis

- `PATTERN = 'vendas_2025_0[1-3].csv'`: carrega só arquivos cujo nome bate com o padrão.
- `FILES = ('vendas_2025_01.csv')`: lista arquivos específicos.
- `COPY_OPTIONS ('force' = 'true')`: ignora a memória e recarrega tudo. **Gera duplicatas**; use só se souber o que está fazendo.

## COPY INTO ou Auto Loader?

Os dois fazem carga incremental de arquivos. A diferença é de escala e de modelo:

| | COPY INTO | Auto Loader |
|---|---|---|
| Linguagem | SQL | Python (ou SQL em pipelines) |
| Escala recomendada | Milhares de arquivos | Milhões de arquivos |
| Modelo | Comando em lote que você reexecuta | Stream com checkpoint |
| Evolução de schema | `mergeSchema` | Inferência e evolução automáticas |

Regra prática: começou simples e em SQL, COPY INTO resolve. Muitos arquivos, chegada contínua ou schema que muda com frequência: Auto Loader, a próxima lição.

> **Pegadinha de prova:** COPY INTO é **idempotente**: arquivos já carregados são pulados. Tabela criada sem colunas precisa de `mergeSchema` no primeiro COPY INTO. `force = true` recarrega tudo e duplica.

# @lesson id=d2-autoloader domain=2 title="Auto Loader (cloudFiles)"

O **Auto Loader** é a ferramenta do Databricks para ingerir arquivos que **chegam continuamente** numa pasta, processando só os novos, em qualquer escala. É o padrão de mercado para a camada bronze e um dos temas mais cobrados na prova.

## A ideia em uma frase

Auto Loader é um **stream** (fluxo contínuo) cuja origem é uma pasta de arquivos. Cada arquivo novo que aparece na pasta é processado **exatamente uma vez**, e o registro de quais arquivos já foram processados fica num **checkpoint**.

Você vai ver Structured Streaming a fundo na próxima lição. Por enquanto, basta saber três coisas:

- `spark.readStream` em vez de `spark.read`: lê como fluxo.
- `.writeStream` em vez de `.write`: grava como fluxo.
- O **checkpoint** é uma pasta onde o Spark anota o progresso. É ele que garante que nada seja processado duas vezes, nem pulado.

## Anatomia de um Auto Loader

```python
(spark.readStream
   .format("cloudFiles")                                    # 1. isto é Auto Loader
   .option("cloudFiles.format", "json")                     # 2. formato dos arquivos
   .option("cloudFiles.schemaLocation",                     # 3. onde guardar o schema inferido
           "/Volumes/main/default/raw/_chk/al_pedidos/schema")
   .load("/Volumes/main/default/raw/pedidos")               # 4. pasta monitorada
 .writeStream
   .option("checkpointLocation",                            # 5. onde guardar o progresso
           "/Volumes/main/default/raw/_chk/al_pedidos/chk")
   .option("mergeSchema", "true")                           # 6. a tabela aceita colunas novas
   .trigger(availableNow=True)                              # 7. processa o que há e para
   .toTable("main.default.al_pedidos"))                     # 8. tabela de destino
```

Linha a linha:

1. `format("cloudFiles")`: é o nome técnico do Auto Loader. Na prova, "cloudFiles" = Auto Loader.
2. `cloudFiles.format`: o formato real dos arquivos (json, csv, parquet, avro, text…).
3. `cloudFiles.schemaLocation`: o Auto Loader infere o schema e **salva** nesta pasta, para não precisar inferir de novo a cada execução e para controlar a evolução. É **obrigatório** quando você não informa o schema.
4. A pasta que será observada.
5. `checkpointLocation`: o progresso do stream. Cada stream tem o **seu** checkpoint.
6. `mergeSchema` na escrita: deixa a tabela Delta de destino aceitar colunas novas quando o schema dos arquivos evoluir. Sem isso, a evolução para no destino com erro de *schema mismatch*.
7. `trigger(availableNow=True)`: processa todos os arquivos pendentes e **encerra**. Isso transforma o stream num "lote incremental" que você agenda num job (por exemplo, a cada hora). Sem esse trigger, o stream fica rodando para sempre, esperando arquivos.
8. O destino, uma tabela Delta.

Confira o resultado:

```sql
SELECT count(*) AS linhas, count(DISTINCT id_pedido) AS pedidos FROM main.default.al_pedidos
```

## Vendo a mágica do incremental

Rode o Auto Loader acima de novo: nada muda, porque o checkpoint sabe que os dois arquivos já foram lidos. Agora traga o próximo lote:

```python
lab.chegar_arquivo("pedidos")
```

Rode o Auto Loader **uma vez**. Ele vai **falhar** com `UNKNOWN_FIELD_EXCEPTION`. Não é defeito: o lote 003 tem uma coluna nova, `cupom`, e esse é o comportamento padrão de evolução de schema. Entenda o porquê na próxima seção. Depois, **rode de novo**: desta vez ele passa e a coluna aparece na tabela (graças ao `mergeSchema` da linha 6). Confira com `SELECT count(cupom) FROM main.default.al_pedidos`.

## Inferência de schema

- Sem schema declarado, o Auto Loader **infere** a partir de uma amostra dos arquivos e grava em `schemaLocation`.
- Em JSON e CSV, por padrão, **todas as colunas são inferidas como STRING**. Parece estranho, mas é proposital: string nunca falha. Um campo que hoje vem `10` e amanhã vem `"10,5"` não quebra o pipeline.
- `cloudFiles.inferColumnTypes = true` pede a inferência de tipos de verdade.
- `cloudFiles.schemaHints = "valor_total DOUBLE, data_pedido TIMESTAMP"` força o tipo de algumas colunas e deixa o resto inferido.

## A coluna `_rescued_data`

Quando um valor não cabe no schema (um texto numa coluna numérica, ou um campo inesperado), o Auto Loader **não descarta**: guarda o valor em `_rescued_data`, uma coluna JSON com o que sobrou e o nome do arquivo. Assim, nenhum dado se perde, e você pode reprocessar depois.

## Evolução de schema

Arquivos mudam: o sistema de origem adiciona uma coluna, e o pipeline precisa reagir. A opção `cloudFiles.schemaEvolutionMode` define o comportamento:

| Modo | Coluna nova aparece… | Uso |
|---|---|---|
| `addNewColumns` (**padrão**) | O stream **falha**, atualiza o schema salvo e, ao **reiniciar**, já inclui a coluna | O padrão; em jobs, configure retries para reiniciar sozinho |
| `rescue` | O schema nunca muda; o campo novo vai para `_rescued_data` | Quando você quer controle total do schema |
| `failOnNewColumns` | Falha e **não** atualiza; exige ação manual | Schema rigidamente controlado |
| `none` | Ignora a coluna nova | Raro |

Por que `addNewColumns` falha de propósito? Porque um stream em execução não consegue mudar de schema no meio. Ele para, salva o schema novo e conta com um reinício. Em produção, o job tem **retry** configurado, então a falha se resolve sozinha em segundos.

## Como o Auto Loader descobre arquivos novos

- **Directory listing** (padrão): a cada execução, lista a pasta e compara com o checkpoint. Simples, funciona em qualquer lugar.
- **File notification**: assina eventos da nuvem (como S3 Event Notifications com uma fila SQS). A nuvem avisa quando chega arquivo, sem precisar listar. Escala para **milhões** de arquivos por hora. Ative com `cloudFiles.useNotifications = true`, ou use os *file events* gerenciados do Unity Catalog.

## Na vida real

O padrão de mercado para a camada bronze é: Auto Loader com `availableNow`, agendado num job, gravando numa tabela bronze com colunas de auditoria (`_metadata.file_path`, horário de ingestão) e com retries no job para absorver a evolução de schema.

> **Pegadinha de prova:** `cloudFiles` = Auto Loader. `schemaLocation` é obrigatório quando o schema é inferido. JSON/CSV inferidos viram STRING por padrão. O modo padrão `addNewColumns` **falha** e evolui ao reiniciar. Apagar o checkpoint faz reprocessar tudo.

# @lesson id=d2-streaming domain=2 title="Structured Streaming: modos, triggers e checkpoints"

Até aqui, toda leitura foi em **lote** (*batch*): você roda, o Spark lê o que existe, processa e termina. **Streaming** é processar dados que não param de chegar: cliques num site, leituras de sensores, transações de cartão. Esta lição explica o modelo do Spark para isso.

## O modelo mental: uma tabela que nunca para de crescer

O **Structured Streaming** trata um fluxo como uma **tabela sem fim**. Cada evento novo é uma linha nova acrescentada no final. Você escreve a consulta como se fosse sobre uma tabela comum (`filter`, `groupBy`…) e o Spark se encarrega de rodá-la **incrementalmente**, processando só o que chegou desde a última vez.

Na prática, o Spark trabalha em **micro-batches**: a cada intervalo, junta as linhas novas num pequeno lote, processa, grava o resultado e anota no checkpoint até onde chegou.

```
tempo ─────────────────────────────────────────▶
chegada:  ● ●   ●  ● ● ●     ●  ●
lotes:   [ lote 0 ][  lote 1   ][ lote 2 ]
checkpoint: "processei até o arquivo X / offset Y"
```

## Lendo um stream

Streams de arquivos comuns (sem ser Auto Loader) **exigem o schema**, porque o Spark não pode reinferir o schema a cada lote:

```python
from pyspark.sql import functions as F

schema = "sensor STRING, temperatura DOUBLE, umidade INT, ts TIMESTAMP"
leituras = spark.readStream.schema(schema).json("/Volumes/main/default/raw/iot")

print(leituras.isStreaming)   # True: isto é um DataFrame de streaming
```

## O checkpoint: a memória do stream

O checkpoint guarda duas coisas: **quais dados já foram lidos** (arquivos, ou offsets no Kafka) e o **estado** de agregações em andamento. Se o cluster cair, o stream reinicia de onde parou, sem perder nem duplicar dados. Essa garantia se chama **exactly-once** (exatamente uma vez).

Regras de ouro:

- Cada stream tem **o seu** checkpoint. Dois streams com o mesmo checkpoint corrompem um ao outro.
- Apagar o checkpoint = o stream "esquece" tudo e reprocessa desde o início.
- Mudanças grandes na consulta (por exemplo, mudar a chave de agregação) podem exigir um checkpoint novo.

## Output modes: o que é gravado a cada lote

Imagine que você conta leituras por sensor. A cada lote, o que deve ir para o destino?

| Modo | Grava a cada lote | Quando faz sentido |
|---|---|---|
| `append` (padrão) | Só linhas **novas e definitivas** | Eventos que não mudam depois (o caso comum) |
| `complete` | O **resultado inteiro** de novo | Agregações pequenas (ex.: um painel com totais) |
| `update` | Só as linhas que **mudaram** neste lote | Agregações; não suportado diretamente em tabela Delta (use `foreachBatch`) |

## Janelas de tempo e watermark

Agregações em streaming costumam ser por **janela de tempo**: "temperatura média por sensor a cada 5 minutos". O problema é que dados podem chegar **atrasados**: uma leitura das 10h02 pode chegar só às 10h09, por falha de rede. Até quando o Spark deve esperar antes de fechar a janela das 10h00–10h05?

O **watermark** responde: `withWatermark("ts", "10 minutes")` diz "aceito dados até 10 minutos atrasados; depois disso, a janela está fechada e o estado pode ser descartado". Sem watermark, o Spark teria de guardar o estado de **todas** as janelas para sempre, e a memória acabaria.

```python
media = (leituras
  .withWatermark("ts", "10 minutes")
  .groupBy(F.window("ts", "5 minutes"), "sensor")
  .agg(F.round(F.avg("temperatura"), 1).alias("media")))

q = (media.writeStream
       .outputMode("complete")
       .format("memory")           # destino em memória, só para estudar
       .queryName("media_iot")
       .start())

display(spark.sql("SELECT sensor, window.start AS inicio, media FROM media_iot ORDER BY inicio, sensor"))
```

## Triggers: com que frequência rodar

| Trigger | Comportamento | Uso |
|---|---|---|
| Padrão (sem trigger) | Um micro-batch logo após o outro | Baixa latência, cluster sempre ligado |
| `processingTime="1 minute"` | Um micro-batch por minuto | Equilíbrio entre latência e custo |
| `availableNow=True` | Processa **tudo** que há (em vários lotes) e **para** | Jobs agendados; o mais usado em produção |
| `once=True` | Um lote só e para | **Obsoleto**, substituído por `availableNow` |

O `availableNow` merece atenção: ele combina a facilidade do streaming (incremental, checkpoint, exactly-once) com o custo do batch (o cluster desliga quando termina). Muitas empresas nunca rodam streams contínuos: rodam `availableNow` a cada 15 minutos.

## foreachBatch: lógica de lote dentro do stream

Às vezes você precisa de algo que o streaming não faz direto, como um `MERGE` (atualizar se existe, inserir se não existe). O `foreachBatch` entrega cada micro-batch como um DataFrame comum para uma função sua:

```python
def upsert(lote_df, lote_id):
    lote_df.createOrReplaceTempView("lote")
    lote_df.sparkSession.sql("""
      MERGE INTO main.default.ultima_leitura t
      USING (SELECT sensor, max_by(temperatura, ts) AS temperatura, max(ts) AS ts
             FROM lote GROUP BY sensor) s
      ON t.sensor = s.sensor
      WHEN MATCHED THEN UPDATE SET *
      WHEN NOT MATCHED THEN INSERT *""")

spark.sql("CREATE TABLE IF NOT EXISTS main.default.ultima_leitura (sensor STRING, temperatura DOUBLE, ts TIMESTAMP)")

(leituras.writeStream
   .foreachBatch(upsert)
   .option("checkpointLocation", "/Volumes/main/default/raw/_chk/upsert_iot")
   .trigger(availableNow=True)
   .start())

display(spark.table("main.default.ultima_leitura"))
```

O resultado é uma tabela com **a última leitura de cada sensor**, sempre atualizada. `max_by(temperatura, ts)` pega a temperatura da linha com o maior `ts`.

## Lendo uma tabela Delta como stream

Uma tabela Delta também pode ser origem de stream: `spark.readStream.table("main.default.bronze")`. É assim que bronze alimenta silver incrementalmente. Detalhe importante: o stream entende só **inserções**. Se alguém rodar `UPDATE` ou `DELETE` na origem, o stream falha. Soluções: `.option("skipChangeCommits", "true")` (ignora esses commits) ou o **Change Data Feed**, que entrega as mudanças linha a linha.

> **Pegadinha de prova:** streams de arquivo comuns exigem schema. Cada stream precisa do seu próprio checkpoint. `availableNow` processa tudo e para (substitui `once`). Agregação em `append` exige watermark. `foreachBatch` é o caminho para `MERGE` em streaming.

# @lesson id=d2-connect domain=2 title="Lakeflow Connect, JDBC, APIs e como escolher"

Arquivos numa pasta são só uma das origens. Dados também vivem em **bancos de dados** (o sistema da loja), em **aplicativos SaaS** (Salesforce, Workday) e em **APIs**. Esta lição mostra as opções para cada caso e, o mais importante para a prova e para o trabalho, **como escolher**.

## Lakeflow Connect: ingestão pronta

**Lakeflow Connect** é o conjunto de ferramentas de ingestão do Databricks. Tem dois grupos:

- **Conectores gerenciados**: para fontes populares (Salesforce, Workday, ServiceNow, Google Analytics, SQL Server, PostgreSQL, MySQL e outros). Você escolhe a origem, o destino no Unity Catalog e a frequência, pela interface ou por API. O Databricks cuida de tudo o que é difícil: autenticação, leitura **incremental** (só o que mudou, usando **CDC**, *Change Data Capture*), mudanças de schema e retries. Rodam como pipelines gerenciados.
- **Conectores padrão**: as ferramentas que você configura no código, como Auto Loader, COPY INTO, Kafka e Kinesis.

Também há o **upload pela interface** (*Add data*): você arrasta um CSV pequeno e vira tabela. Bom para dados de referência, como uma lista de metas.

### O que é CDC

Copiar uma tabela de 500 milhões de linhas todo dia é inviável. **CDC** lê o log de alterações do banco de origem e traz só o que mudou: "linha 42 foi atualizada, linha 87 foi apagada, linha 1001 foi inserida". O destino aplica essas mudanças. É assim que os conectores gerenciados mantêm cópias atualizadas com baixo custo.

## JDBC: conectando direto num banco

**JDBC** é o padrão para conversar com bancos relacionais. O Spark lê uma tabela inteira do banco e cria um DataFrame:

```python norun
pedidos_db = (spark.read.format("jdbc")
  .option("url", "jdbc:postgresql://db.empresa.com:5432/vendas")
  .option("dbtable", "public.pedidos")
  .option("user", dbutils.secrets.get("estudo", "jdbc-user"))
  .option("password", dbutils.secrets.get("estudo", "jdbc-password"))
  .option("partitionColumn", "id")
  .option("lowerBound", 1)
  .option("upperBound", 1000000)
  .option("numPartitions", 8)
  .load())
```

Sem as quatro últimas opções, o Spark abre **uma** conexão e lê tudo por ela, numa única tarefa: lento. Com elas, divide o intervalo de `id` em 8 faixas e abre 8 conexões em paralelo (1–125000, 125001–250000, …). Cuidado: paralelismo demais sobrecarrega o banco de produção da empresa.

### Segredos: nunca escreva senha no código

Notebooks são compartilhados, versionados no Git e aparecem em logs. Senha escrita no código vaza. O Databricks guarda credenciais em **secret scopes**, e o código busca na hora:

```python
senha = dbutils.secrets.get("estudo", "jdbc-password")
print(senha)        # o Databricks esconde: aparece [REDACTED]
print(len(senha))   # mas o valor existe e funciona
```

## Lakehouse Federation: consultar sem copiar

Com **Lakehouse Federation**, você registra um banco externo como um **catálogo estrangeiro** (*foreign catalog*) no Unity Catalog e consulta as tabelas dele direto, com SQL, **sem copiar** os dados. As permissões do UC continuam valendo.

É ótimo para consultas ocasionais ou para explorar antes de decidir o que ingerir. Para cargas pesadas, históricas ou frequentes, ingira: cada consulta federada vai até o banco de origem e pesa nele.

## APIs REST

Muitos dados só estão disponíveis por API (o sistema de um parceiro, um serviço de clima). O padrão é: chamar a API em Python (biblioteca `requests`), tratar paginação, transformar a resposta em DataFrame e gravar em Delta. Em produção, salve também o JSON bruto num volume, para poder reprocessar sem chamar a API de novo.

```python
# Simulando a resposta de uma API (no Databricks real viria de requests.get(...).json())
resposta = [{"id": 1, "nome": "Ana"}, {"id": 2, "nome": "Bruno"}]

usuarios = spark.createDataFrame(resposta)
usuarios.write.mode("append").saveAsTable("main.default.api_usuarios")
display(spark.table("main.default.api_usuarios"))
```

## Como escolher: a tabela que resolve questões de prova

| Situação | Escolha |
|---|---|
| Arquivos chegando continuamente, muitos arquivos | **Auto Loader** |
| Carga incremental simples em SQL, milhares de arquivos | **COPY INTO** |
| SaaS ou banco com conector disponível | **Lakeflow Connect** (gerenciado) |
| Consulta ocasional sem mover dados | **Lakehouse Federation** |
| Banco sem conector gerenciado, carga grande | **JDBC** com leitura paralela |
| Eventos em tempo real (Kafka, Kinesis, Event Hubs) | `readStream.format("kafka")` |
| CSV pequeno de referência | Upload pela interface |

A lógica por trás: **prefira o gerenciado** quando existir (menos código para manter), **não mova dados** se só precisa consultar de vez em quando, e **use streaming** quando os dados não param de chegar.

> **Pegadinha de prova:** "conector pronto para Salesforce com CDC" = Lakeflow Connect gerenciado. "Consultar o Postgres sem copiar" = Lakehouse Federation. Senha sempre via `dbutils.secrets.get` (aparece `[REDACTED]`). JDBC paralelo precisa de `partitionColumn`, `lowerBound`, `upperBound` e `numPartitions`.

# @lesson id=d2-semi domain=2 title="Dados semiestruturados: JSON, structs, arrays e VARIANT"

Nem todo dado cabe numa tabela "plana". Um pedido tem **vários itens**; um evento de app tem um **usuário com dispositivo dentro**. Esse dado com estrutura aninhada é chamado de **semiestruturado** e chega quase sempre como JSON. Esta lição ensina a navegar e a "achatar" esse tipo de dado.

## Os três tipos complexos

| Tipo | É como… | Exemplo | Acesso |
|---|---|---|---|
| `STRUCT` | um objeto com campos fixos | `usuario: {nome, dispositivo}` | `usuario.nome` |
| `ARRAY` | uma lista de valores do mesmo tipo | `tags: ['promo', 'mobile']` | `tags[0]`, `size(tags)` |
| `MAP` | um dicionário chave → valor | `{'cor': 'azul'}` | `atributos['cor']` |

Veja um pedido real do simulador. Repare que `itens` é uma **lista de objetos**:

```python
print(dbutils.fs.head("/Volumes/main/default/raw/pedidos/pedidos_001.json", 400))
```

## Structs e arrays em tabela

Ao ler JSON, o Spark converte objetos em `STRUCT` e listas em `ARRAY` automaticamente:

```sql
CREATE OR REPLACE TABLE main.default.eventos AS
SELECT * FROM read_files('/Volumes/main/default/raw/eventos/eventos.json',
                         format => 'json', multiLine => true);

SELECT evento_id,
       usuario.nome              AS nome,
       usuario.dispositivo.so    AS sistema,
       size(tags)                AS n_tags,
       tags[0]                   AS primeira_tag
FROM main.default.eventos
```

Navegue com **ponto** nos structs (`usuario.dispositivo.so`) e com **colchetes** nos arrays (`tags[0]`, o índice começa em 0).

## explode: uma linha por elemento

Para responder "quais produtos foram mais vendidos", você precisa de **uma linha por item**, não uma linha por pedido. `explode` faz isso: pega um array e gera uma linha para cada elemento, repetindo as outras colunas.

```
antes:  pedido 1001 | itens = [A, B]
depois: pedido 1001 | A
        pedido 1001 | B
```

```python
from pyspark.sql import functions as F

pedidos = spark.read.json("/Volumes/main/default/raw/pedidos")

itens = (pedidos
    .select("id_pedido", F.explode("itens").alias("item"))
    .select("id_pedido", "item.id_produto", "item.qtd", "item.preco_unit"))

display(itens)
```

Atenção ao detalhe que mais cai: se o array estiver **vazio ou nulo**, `explode` **remove a linha** (não há elemento para gerar). Um pedido sem itens desapareceria. Para manter, use **`explode_outer`**, que gera uma linha com `null`.

## Funções de ordem superior: trabalhar no array sem explodir

Às vezes você só quer calcular algo **dentro** de cada array, sem multiplicar linhas. As funções de ordem superior recebem uma função lambda (`x -> expressão`) e a aplicam a cada elemento:

- `transform(array, x -> …)`: transforma cada elemento (como um `map`).
- `filter(array, x -> condição)`: mantém só os elementos que passam.
- `aggregate(array, inicial, (acc, x) -> …)`: reduz a um valor (como uma soma).
- `exists(array, x -> condição)`: verdadeiro se algum elemento passa.

```sql
SELECT id_pedido,
       transform(itens, i -> i.qtd * i.preco_unit)                    AS subtotais,
       filter(itens, i -> i.qtd > 2)                                  AS itens_grandes,
       aggregate(itens, 0D, (acc, i) -> acc + i.qtd * i.preco_unit)   AS total_calculado
FROM read_files('/Volumes/main/default/raw/pedidos', format => 'json')
```

`total_calculado` recalcula o valor do pedido a partir dos itens. Comparar com `valor_total` é uma ótima checagem de qualidade.

## JSON guardado como texto

Às vezes o JSON chega dentro de uma coluna **string** (comum em CDC, filas e logs). Há duas formas de ler.

**Sintaxe `:`** consulta direto na string, sem converter. Use `::tipo` para converter o resultado:

```sql
SELECT raw:cliente.nome    AS nome,
       raw:itens[0].sku    AS primeiro_sku,
       raw:total::double   AS total
FROM VALUES ('{"cliente":{"nome":"Ana"},"itens":[{"sku":"A1"},{"sku":"B2"}],"total":"10.5"}') AS t(raw)
```

**`from_json`** converte a string num struct tipado, informando o schema. `schema_of_json` descobre o schema a partir de um exemplo:

```python
from pyspark.sql import functions as F

df = spark.createDataFrame([('{"id": 1, "tags": ["a","b"]}',)], ["json"])

parsed = (df
    .select(F.from_json("json", "id INT, tags ARRAY<STRING>").alias("j"))
    .select("j.*"))            # "j.*" expande o struct em colunas
display(parsed)

print(spark.sql("""SELECT schema_of_json('{"id": 1, "tags": ["a"]}') AS s""").first()[0])
```

## VARIANT: JSON flexível e rápido

**VARIANT** é um tipo mais recente para guardar JSON cujo formato muda muito. Em vez de string (lenta, reinterpretada a cada consulta) ou struct (rígido), o VARIANT guarda o JSON num formato binário otimizado. Cria-se com `parse_json(texto)` e consulta-se com a mesma sintaxe `:` e `::tipo`. Use quando o schema é imprevisível (por exemplo, eventos de muitos apps diferentes).

## Na vida real

O padrão bronze → silver com JSON: na bronze, guarde o JSON como veio (string ou VARIANT), para nunca perder informação. Na silver, extraia as colunas que o negócio usa, com tipos corretos, e use `explode` para criar tabelas de detalhe (uma de pedidos, outra de itens).

> **Pegadinha de prova:** `explode` em array vazio ou nulo **remove** a linha; `explode_outer` mantém. `col:campo` funciona em STRING com JSON e em VARIANT; `col.campo` é para STRUCT. `from_json` precisa do schema.

# @lesson id=d3-limpeza domain=3 title="Bronze → Silver: limpeza, tipos e deduplicação"

Dados brutos raramente estão prontos para uso. Vêm com duplicatas, datas em texto, espaços sobrando, valores nulos. Esta lição apresenta a **arquitetura medallion**, que organiza esse trabalho em camadas, e as técnicas de limpeza que você vai usar todos os dias.

## A arquitetura medallion

A ideia é **não fazer tudo de uma vez**. Em vez de ler o arquivo bruto e já produzir o relatório final, o dado passa por três camadas, cada uma com um papel claro:

| Camada | O que tem | Quem usa | Regra de ouro |
|---|---|---|---|
| **Bronze** | O dado **como chegou**, mais colunas de auditoria (arquivo, horário) | Engenheiros | Nunca perder nada; nada de regra de negócio |
| **Silver** | Dado **limpo**: tipos corretos, sem duplicatas, nomes padronizados, tabelas ligadas | Engenheiros, cientistas de dados | Uma linha confiável por entidade |
| **Gold** | Dado **pronto para o negócio**: agregações, métricas, modelos dimensionais | Analistas, dashboards, BI | Responde perguntas do negócio |

Por que separar? Imagine que você descobre, três meses depois, que a regra de limpeza estava errada. Se só tivesse a tabela final, os dados originais estariam perdidos. Com a bronze guardando tudo como veio, você corrige a regra e **reprocessa** a silver. A bronze é o seu seguro.

## O que "limpar" significa na prática

Veja o pedido bruto como chegou. Repare que `data_pedido` é texto, não data:

```python
bronze = spark.read.json("/Volumes/main/default/raw/pedidos")
bronze.printSchema()
```

Uma transformação típica de bronze para silver, passo a passo:

```python
from pyspark.sql import functions as F

silver = (bronze
  .filter(F.col("id_pedido").isNotNull())                      # 1. sem chave, a linha não serve
  .withColumn("data_pedido", F.to_timestamp("data_pedido"))    # 2. texto → timestamp
  .withColumn("status", F.upper(F.trim("status")))             # 3. " pago " → "PAGO"
  .withColumn("valor_total", F.col("valor_total").cast("double"))  # 4. garante o tipo
  .dropDuplicates(["id_pedido"])                               # 5. um pedido = uma linha
  .drop("itens"))                                              # 6. itens vão para outra tabela

silver.printSchema()
display(silver)
```

1. **Filtrar registros inúteis.** Um pedido sem ID não pode ser ligado a nada.
2. **Converter tipos.** Com `data_pedido` como timestamp, dá para filtrar por período, extrair o mês e calcular intervalos. Como texto, `"2025-10-01" < "2025-9-30"` daria o resultado errado (comparação alfabética).
3. **Padronizar texto.** Sistemas diferentes escrevem "pago", "PAGO", " Pago ". Para o `GROUP BY` funcionar, tudo precisa ficar igual.
4. **Garantir tipos numéricos.**
5. **Deduplicar.** Arquivos reenviados e retries geram cópias.
6. **Separar entidades.** Os itens do pedido vão para uma tabela própria (com `explode`, que você viu no módulo 2).

`withColumn(nome, expressão)` cria ou substitui uma coluna e devolve um **novo** DataFrame. DataFrames são **imutáveis**: o `bronze` original continua intacto.

## Deduplicação: três ferramentas, três situações

- `distinct()` ou `SELECT DISTINCT`: remove linhas **totalmente idênticas** em todas as colunas.
- `dropDuplicates(["chave"])`: mantém **uma** linha por chave. Atenção: **qual** delas sobra não é garantido. Se as duplicatas forem diferentes entre si, o resultado pode mudar de uma execução para outra.
- **`ROW_NUMBER()` numa janela**: o jeito certo quando você precisa escolher **qual** versão manter, normalmente a mais recente.

O padrão do `ROW_NUMBER`: numere as linhas de cada chave, da mais recente para a mais antiga, e fique com a número 1.

```sql
SELECT * FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY id ORDER BY data DESC) AS rn
  FROM VALUES (1, 'v1', DATE'2025-01-01'),
              (1, 'v2', DATE'2025-02-01'),
              (2, 'x',  DATE'2025-01-05') AS t(id, versao, data)
) WHERE rn = 1
```

Leia `PARTITION BY id` como "para cada id, separadamente" e `ORDER BY data DESC` como "do mais novo para o mais velho". O id 1 fica com a versão `v2`, a de fevereiro. Você entende janelas a fundo na lição de agregações.

## Nulos: o valor que não é valor

`NULL` significa "desconhecido". Não é zero, não é texto vazio. Isso tem consequências que pegam até gente experiente:

- `NULL = NULL` **não** é verdadeiro; o resultado é `NULL`. Para testar, use `IS NULL` ou o operador null-safe `<=>`.
- `count(*)` conta todas as linhas; `count(coluna)` **ignora** nulos.
- Qualquer conta com NULL dá NULL: `5 + NULL = NULL`.
- `avg` ignora nulos: a média de (10, NULL, 20) é 15, não 10.

Você decide o que fazer com nulos conforme o significado do campo:

```python
df = spark.createDataFrame([(1, None, "SP"), (2, 5.0, None)], "id INT, valor DOUBLE, uf STRING")

display(df.fillna({"valor": 0.0, "uf": "N/D"}))   # preencher com um padrão
display(df.na.drop(subset=["valor"]))             # descartar linhas sem valor
```

Cuidado ao preencher com zero: "valor desconhecido" e "valor zero" são coisas diferentes, e a média muda.

## Datas e conversões seguras

Datas chegam em formatos diferentes (o `sujos` do módulo 2 tinha "06/01/2025"). Informe o formato explicitamente. E quando a conversão pode falhar, use as funções `try_`, que devolvem NULL em vez de quebrar o job:

```sql
SELECT to_date('06/01/2025', 'dd/MM/yyyy')  AS data_br,
       try_cast('abc' AS INT)               AS numero_invalido,
       coalesce(NULL, 'padrão')             AS primeiro_nao_nulo
```

`coalesce(a, b, c)` devolve o primeiro valor não nulo da lista: muito usado para preencher lacunas com um valor alternativo.

## Na vida real

Um bom engenheiro **conta** antes e depois de cada etapa: quantas linhas entraram, quantas foram descartadas e por quê. Se a bronze tem 10.000 pedidos e a silver tem 6.000, alguém vai perguntar onde foram parar 4.000. Guarde os descartados numa tabela de quarentena, ou use as *expectations* dos pipelines declarativos (fim deste módulo), que fazem essa contabilidade sozinhas.

> **Pegadinha de prova:** `count(*)` conta tudo; `count(col)` ignora NULL. `NULL = NULL` é NULL. `dropDuplicates` não garante qual linha fica; para manter a mais recente use `ROW_NUMBER`. `try_cast` devolve NULL em vez de erro.

# @lesson id=d3-joins domain=3 title="Joins: tipos, semi/anti e broadcast"

No módulo 1 você viu que tabelas se ligam por chaves. O **join** é a operação que junta essas tabelas de volta. Saber qual tipo de join usar, e o que acontece quando as chaves não batem, é uma das habilidades mais cobradas em entrevistas e na prova.

## O que um join faz

Um join compara cada linha da tabela da esquerda com as linhas da direita e combina as que satisfazem a condição (normalmente "chaves iguais"). A pergunta que diferencia os tipos de join é: **o que fazer com as linhas que não encontram par?**

Exemplo mental com pedidos e clientes:

```
pedidos (esquerda)          clientes (direita)
id_pedido | id_cliente      id_cliente | nome
1001      | 16              16         | Ana
1002      | 38              20         | Bruno   ← cliente sem pedido
1003      | 99  ← cliente que não existe no cadastro
```

| Tipo | Pergunta que responde | Resultado no exemplo |
|---|---|---|
| `inner` | Quais pedidos têm cliente cadastrado? | só 1001 (16 casa) |
| `left` | Todos os pedidos, com o cliente quando houver | 1001 com Ana; 1002 e 1003 com `nome` NULL |
| `right` | Todos os clientes, com pedidos quando houver | o espelho do left |
| `full` | Tudo dos dois lados | pedidos sem cliente **e** clientes sem pedido |
| `left_semi` | Quais clientes **têm** pedido? (só colunas da esquerda) | filtro, não junta colunas |
| `left_anti` | Quais clientes **não têm** pedido? | Bruno |
| `cross` | Todas as combinações possíveis | linhas × linhas (perigoso) |

`left_semi` e `left_anti` são **filtros**: devolvem linhas da esquerda, sem trazer colunas da direita, e nunca duplicam linhas. São o jeito eficiente de escrever "WHERE EXISTS" e "WHERE NOT EXISTS".

## Na prática

```python
pedidos = spark.read.json("/Volumes/main/default/raw/pedidos").select("id_pedido", "id_cliente", "valor_total")
clientes = spark.read.csv("/Volumes/main/default/raw/clientes", header=True, inferSchema=True).select("id_cliente", "nome", "uf")

display(pedidos.join(clientes, "id_cliente", "inner").limit(5))
print("pedidos (left):", pedidos.join(clientes, "id_cliente", "left").count())
print("clientes sem pedido (anti):", clientes.join(pedidos, "id_cliente", "left_anti").count())
print("clientes com pedido (semi):", clientes.join(pedidos, "id_cliente", "left_semi").count())
```

Repare que, no `semi`, um cliente com 5 pedidos aparece **uma** vez. No `inner`, apareceria 5 vezes.

Em SQL, o mesmo raciocínio. "Quantas vendas cada franquia teve, incluindo as que não venderam nada?" pede um `LEFT JOIN`, porque um `INNER` esconderia as franquias sem vendas:

```sql
SELECT f.name, count(t.transactionID) AS vendas
FROM samples.bakehouse.sales_franchises f
LEFT JOIN samples.bakehouse.sales_transactions t ON f.franchiseID = t.franchiseID
GROUP BY f.name
ORDER BY vendas DESC
LIMIT 5
```

Note o `count(t.transactionID)` em vez de `count(*)`: numa franquia sem vendas, o left join gera uma linha com NULL, e `count(*)` contaria 1 venda que não existe.

## A armadilha da multiplicação

Se a chave se repete **nos dois lados**, o join multiplica as linhas. Uma chave com 3 linhas na esquerda e 4 na direita gera 12 linhas. Isso infla somas silenciosamente: o faturamento aparece triplicado e ninguém percebe até o diretor perguntar. Antes de juntar, confirme que pelo menos um dos lados tem a chave **única**.

## Como o Spark executa um join: broadcast x shuffle

Lembre do módulo 1: para juntar linhas, as que têm a mesma chave precisam estar na mesma máquina. Há duas estratégias:

- **Shuffle join** (sort-merge): os **dois** lados são redistribuídos pela rede por chave. Funciona com tabelas de qualquer tamanho, mas é caro.
- **Broadcast join**: se um lado é **pequeno**, o Spark envia uma cópia inteira dele para cada executor. A tabela grande **não se move**. Muito mais rápido.

O Spark escolhe broadcast sozinho quando a tabela pequena está abaixo de `spark.sql.autoBroadcastJoinThreshold` (10 MB por padrão). Você também pode forçar com a dica `broadcast()`:

```python
from pyspark.sql.functions import broadcast

vendas = spark.table("samples.bakehouse.sales_transactions")
franquias = spark.table("samples.bakehouse.sales_franchises")

vendas.join(broadcast(franquias), "franchiseID").explain()
```

No plano aparece `BroadcastHashJoin` em vez de `SortMergeJoin`. O único movimento de dados é o `BroadcastExchange`, que é a cópia da tabela pequena indo para os executors; a tabela de vendas não passa por shuffle.

## Detalhe de sintaxe que gera bugs

- Join por **nome** (`"id_cliente"` ou `USING (id_cliente)`): o resultado tem **uma** coluna `id_cliente`.
- Join por **expressão** (`pedidos.id_cliente == clientes.id_cliente`): o resultado tem **duas** colunas com o mesmo nome, e qualquer referência posterior a `id_cliente` dá erro de ambiguidade.

> **Pegadinha de prova:** `left_anti` = linhas sem par; `left_semi` = linhas com par, sem colunas da direita. Chave duplicada nos dois lados multiplica linhas. Broadcast evita o shuffle da tabela grande; o limite automático é 10 MB.

# @lesson id=d3-colunas domain=3 title="Manipulando colunas e linhas"

Esta é a lição do "dia a dia": criar colunas calculadas, aplicar regras condicionais, renomear, filtrar, ordenar e girar tabelas. É o vocabulário básico do PySpark que você vai usar em todo notebook.

## O módulo `functions`

Quase tudo vem de `pyspark.sql.functions`, importado por convenção como `F`. Ele tem centenas de funções: texto (`upper`, `trim`, `regexp_replace`), datas (`date_format`, `datediff`), números (`round`), condicionais (`when`), e muitas outras. `F.col("nome")` faz referência a uma coluna.

## Um exemplo completo, comentado

```python
from pyspark.sql import functions as F

vendas = spark.table("samples.bakehouse.sales_transactions")

resultado = (vendas
  .select("transactionID", "product", "quantity", "totalPrice", "paymentMethod", "dateTime")
  .withColumn("faixa",
      F.when(F.col("totalPrice") >= 100, "alta")
       .when(F.col("totalPrice") >= 40, "média")
       .otherwise("baixa"))
  .withColumn("mes", F.date_format("dateTime", "yyyy-MM"))
  .withColumnRenamed("paymentMethod", "pagamento")
  .filter("quantity > 1")
  .orderBy(F.desc("totalPrice")))

display(resultado.limit(10))
```

- `select`: escolhe as colunas (e a ordem delas). Escolher só o que precisa é bom hábito: menos dados trafegando.
- `when … otherwise`: o "se/senão" do Spark, equivalente ao `CASE WHEN` do SQL. As condições são avaliadas **em ordem**: uma venda de 150 entra em "alta" e para ali, mesmo também sendo ≥ 40.
- `date_format`: formata datas. `"yyyy-MM"` gera "2025-03". Atenção: `MM` é mês, `mm` é minuto.
- `withColumnRenamed`: renomeia.
- `filter` aceita uma expressão SQL em texto (`"quantity > 1"`) ou uma coluna (`F.col("quantity") > 1`). As duas formas são equivalentes.
- `orderBy(F.desc(...))`: ordena do maior para o menor. Lembre: ordenar causa shuffle.

## Misturando SQL dentro do Python

Quando uma expressão fica mais clara em SQL, use `selectExpr` ou `F.expr`:

```python
display(spark.table("samples.bakehouse.sales_transactions")
        .selectExpr("product",
                    "quantity * unitPrice AS bruto",
                    "upper(paymentMethod) AS pag")
        .limit(3))
```

## Pivot: transformar linhas em colunas

Pergunta de negócio: "quantas unidades de cada produto foram vendidas em cada forma de pagamento?" O resultado natural é uma tabela com produtos nas linhas e formas de pagamento nas **colunas**. Isso é um **pivot**:

```python
vendas = spark.table("samples.bakehouse.sales_transactions")

tabela = (vendas
    .groupBy("product")
    .pivot("paymentMethod", ["pix", "cartao", "dinheiro"])
    .agg(F.sum("quantity")))

display(tabela)
```

Informar a lista de valores (`["pix", "cartao", "dinheiro"]`) é uma boa prática: sem ela, o Spark roda uma consulta extra só para descobrir os valores distintos.

O mesmo em SQL:

```sql
SELECT * FROM (
  SELECT product, paymentMethod, quantity
  FROM samples.bakehouse.sales_transactions
)
PIVOT (sum(quantity) FOR paymentMethod IN ('pix' AS pix, 'cartao' AS cartao, 'dinheiro' AS dinheiro))
```

O caminho contrário, colunas virando linhas, é o **unpivot** (`UNPIVOT` em SQL ou `df.unpivot(...)` em Python). É comum ao receber planilhas com um mês por coluna.

## Na vida real

Código de produção é lido muito mais vezes do que escrito. Escreva transformações como uma sequência de passos com uma responsabilidade cada, como no exemplo acima, em vez de uma única expressão gigante. E dê nomes de negócio às colunas finais (`faturamento`, não `sum(totalPrice)`): é isso que o analista vai ver no dashboard.

> **Pegadinha de prova:** DataFrames são **imutáveis** e **lazy**: `withColumn` devolve um novo DataFrame e nada roda até uma **ação** (`count`, `collect`, `show`, `display`, `write`). `when` avalia as condições em ordem.

# @lesson id=d3-funcoes domain=3 title="PySpark do dia a dia: texto, datas e tipos"

A maior parte do trabalho real de transformação é limpar **texto** e calcular com **datas**. Esta lição reúne as funções que você vai usar quase todo dia, com exemplos sobre dados de clientes. Não tente decorar: entenda o que cada família faz e volte aqui como referência.

## Preparando os dados

```python
from pyspark.sql import functions as F

clientes = spark.read.csv("/Volumes/main/default/raw/clientes", header=True, inferSchema=True)
display(clientes.limit(3))
```

## Texto

```python
texto = (clientes
    .select("nome", "email", "cidade")
    .withColumn("primeiro_nome", F.split("nome", " ").getItem(0))        # quebra por espaço e pega o 1º pedaço
    .withColumn("dominio", F.regexp_extract("email", "@(.+)$", 1))        # o que vem depois do @
    .withColumn("nome_minusculo", F.lower("nome"))
    .withColumn("cidade_maiuscula", F.upper("cidade"))
    .withColumn("tamanho_nome", F.length("nome"))
    .withColumn("rotulo", F.concat_ws(" - ", "nome", "cidade")))         # junta com separador

display(texto.limit(5))
```

As que mais aparecem:

| Função | Faz | Exemplo |
|---|---|---|
| `trim`, `ltrim`, `rtrim` | Remove espaços nas pontas | `" Ana "` → `"Ana"` |
| `upper`, `lower`, `initcap` | Maiúsculas, minúsculas, iniciais | `"são paulo"` → `"São Paulo"` |
| `split(col, padrão)` | Quebra em array | `"Ana Lima"` → `["Ana", "Lima"]` |
| `substring(col, pos, n)` | Pedaço do texto (posição começa em **1**) | `substring("2025-03", 1, 4)` → `"2025"` |
| `concat`, `concat_ws` | Junta textos; `concat_ws` usa separador e **ignora nulos** | |
| `regexp_replace` | Substitui por expressão regular | tirar tudo que não é dígito de um CPF |
| `regexp_extract` | Extrai um grupo da expressão regular | domínio do e-mail |
| `lpad`, `rpad` | Completa até um tamanho | CEP `"1310100"` → `"01310100"` |

Um caso real: CPF chega como `"123.456.789-09"`, `"12345678909"` ou `" 123 456 789 09 "`. Para padronizar, remova tudo que não for dígito:

```python
docs = spark.createDataFrame([("123.456.789-09",), ("12345678909",), (" 123 456 789 09 ",)], ["cpf"])
display(docs.withColumn("cpf_limpo", F.regexp_replace("cpf", "[^0-9]", "")))
```

Cuidado com `concat`: se qualquer parte for nula, o resultado inteiro vira nulo. `concat_ws` simplesmente pula as partes nulas.

## Datas e horários

Datas são onde mais aparecem bugs silenciosos. Primeiro, garanta o **tipo**: uma data em texto não ordena nem calcula direito.

```python
datas = (clientes
    .select("nome", "data_cadastro")
    .withColumn("ano", F.year("data_cadastro"))
    .withColumn("mes", F.month("data_cadastro"))
    .withColumn("inicio_do_mes", F.date_trunc("month", "data_cadastro"))
    .withColumn("dias_de_casa", F.datediff(F.current_date(), "data_cadastro"))
    .withColumn("fim_do_teste", F.date_add("data_cadastro", 30))
    .withColumn("ano_mes", F.date_format("data_cadastro", "yyyy-MM")))

display(datas.limit(5))
```

| Função | Faz |
|---|---|
| `to_date(col, formato)`, `to_timestamp(col, formato)` | Texto → data / data e hora |
| `date_format(col, formato)` | Data → texto no formato pedido |
| `year`, `month`, `dayofmonth`, `dayofweek`, `hour` | Extrai partes |
| `date_trunc("month", col)` | "Arredonda" para o início do mês (ou dia, hora, ano) |
| `datediff(fim, inicio)` | Dias entre duas datas |
| `months_between(fim, inicio)` | Meses entre duas datas (com fração) |
| `date_add`, `date_sub`, `add_months` | Soma ou subtrai |
| `current_date()`, `current_timestamp()` | Agora |

Formatos que pegam muita gente: `yyyy` é ano, `MM` é **mês**, `mm` é **minuto**, `dd` é dia, `HH` é hora de 0 a 23. Datas brasileiras precisam do formato explícito: `to_date("06/01/2025", "dd/MM/yyyy")`.

O `date_trunc` é o segredo dos relatórios mensais: agrupar por `date_trunc("month", data)` junta todas as vendas do mês numa linha, e o resultado ainda é uma data (ordena corretamente).

## Tipos e schemas explícitos

Você já viu schemas em texto DDL (`"id INT, nome STRING"`). Em código de produção, também se usa a forma de objetos, que permite marcar colunas como **não nulas**:

```python
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

schema = StructType([
    StructField("id_produto", IntegerType(), False),   # False = não aceita nulo
    StructField("nome", StringType(), True),
    StructField("categoria", StringType(), True),
    StructField("preco", DoubleType(), True),
])

produtos = spark.read.csv("/Volumes/main/default/raw/produtos", schema=schema, sep=";", header=True)
produtos.printSchema()
```

Para converter tipos de colunas existentes, use `cast`: `F.col("preco").cast("decimal(10,2)")`. Quando o valor pode estar sujo, `try_cast` (em SQL) devolve nulo em vez de falhar.

## Juntando DataFrames verticalmente

Para empilhar dois DataFrames (por exemplo, vendas de janeiro e de fevereiro), use **`unionByName`**, que casa as colunas pelo **nome**. O `union` comum casa pela **posição**, e se as colunas estiverem em outra ordem, mistura dados sem dar erro:

```python
jan = spark.createDataFrame([(1, "pix")], "id INT, pagamento STRING")
fev = spark.createDataFrame([("cartao", 2)], "pagamento STRING, id INT")
display(jan.unionByName(fev))
```

`unionByName(outro, allowMissingColumns=True)` aceita colunas que só existem de um lado, preenchendo com nulo.

## Organizando transformações em funções

Em vez de uma cadeia gigante, escreva funções pequenas que recebem e devolvem DataFrame, e encadeie com `.transform`:

```python
def padronizar_texto(df):
    return df.withColumn("nome", F.initcap(F.trim("nome")))

def adicionar_auditoria(df):
    return df.withColumn("processado_em", F.current_timestamp())

resultado = clientes.transform(padronizar_texto).transform(adicionar_auditoria)
display(resultado.select("nome", "processado_em").limit(3))
```

Cada função tem um nome que diz o que faz e pode ser **testada sozinha** (veja a lição de código de produção, no módulo 5).

> **Pegadinha de prova:** `MM` é mês e `mm` é minuto. `concat` com nulo dá nulo; `concat_ws` ignora nulos. `union` casa colunas por posição; `unionByName`, por nome. `substring` começa em 1.

# @lesson id=d3-agg domain=3 title="Agregações e funções de janela"

Agregar é resumir muitas linhas em poucas: total por mês, média por loja, maior venda por produto. As **funções de janela** vão além: calculam sobre um grupo **sem juntar as linhas**, o que permite rankings, acumulados e comparações com o período anterior. Janelas aparecem em quase toda entrevista técnica de dados.

## Agregação: muitas linhas viram uma por grupo

```sql
SELECT product,
       count(*)                               AS vendas,
       sum(quantity)                          AS unidades,
       round(avg(totalPrice), 2)              AS ticket_medio,
       count_if(paymentMethod = 'pix')        AS no_pix,
       max_by(franchiseID, totalPrice)        AS franquia_maior_venda
FROM samples.bakehouse.sales_transactions
GROUP BY product
HAVING count(*) > 20
ORDER BY unidades DESC
```

Funções que valem conhecer:

- `count_if(condição)`: conta só as linhas que satisfazem a condição. Evita o `sum(CASE WHEN … THEN 1 ELSE 0 END)`.
- `max_by(x, y)`: o valor de `x` na linha em que `y` é máximo. "Qual franquia fez a maior venda deste produto?" numa linha só. `min_by` é o inverso.
- `count(DISTINCT col)`: valores distintos. Em tabelas enormes, `approx_count_distinct` é muito mais rápido e erra cerca de 5%.

Regra que gera erro de iniciante: **toda coluna no SELECT precisa estar no GROUP BY ou dentro de uma agregação**. Se você agrupa por produto e pede `franchiseID` solto, o Spark não sabe qual das várias franquias mostrar. `GROUP BY ALL` agrupa automaticamente por todas as colunas não agregadas.

## Janelas: calcular sobre um grupo sem colapsar

Compare:

- `GROUP BY franchiseID`: uma linha **por franquia**.
- Janela `PARTITION BY franchiseID`: **todas as linhas continuam**, e cada uma ganha um valor calculado sobre o grupo dela (por exemplo, sua posição no ranking da franquia).

Uma janela tem três partes:

- **`PARTITION BY`**: define os grupos (como o GROUP BY, mas sem juntar).
- **`ORDER BY`**: ordena as linhas dentro de cada grupo.
- **Frame** (opcional): quais linhas, em relação à atual, entram no cálculo (por exemplo, "da primeira até a atual", para um acumulado).

### Ranking: os 3 produtos mais vendidos de cada franquia

Uma pergunta clássica de entrevista, "top N por grupo", que não dá para resolver só com GROUP BY:

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

vendas = spark.table("samples.bakehouse.sales_transactions")

receita = vendas.groupBy("franchiseID", "product").agg(F.sum("totalPrice").alias("receita"))

janela = Window.partitionBy("franchiseID").orderBy(F.desc("receita"))

top3 = (receita
    .withColumn("posicao", F.dense_rank().over(janela))
    .filter("posicao <= 3"))

display(top3.orderBy("franchiseID", "posicao"))
```

Passo a passo: primeiro agregamos receita por franquia e produto; depois a janela separa por franquia, ordena pela receita, e `dense_rank` numera; por fim, filtramos as posições 1 a 3.

As três funções de ranking diferem só no empate. Para receitas 100, 100, 80:

| Função | Resultado | Uso |
|---|---|---|
| `row_number` | 1, 2, 3 | Deduplicação (exatamente uma linha com 1) |
| `rank` | 1, 1, 3 | Ranking esportivo (pula posições) |
| `dense_rank` | 1, 1, 2 | "Top N" sem buracos |

### Acumulado e comparação com o período anterior

- `sum(...) OVER (ORDER BY ...)`: soma acumulada.
- `lag(col)`: valor da linha **anterior**. `lead(col)`: da **próxima**. Ótimos para "variação em relação a ontem".

```sql
SELECT date(dateTime)                                  AS dia,
       sum(totalPrice)                                 AS receita,
       sum(sum(totalPrice)) OVER (ORDER BY date(dateTime)) AS acumulado,
       lag(sum(totalPrice)) OVER (ORDER BY date(dateTime)) AS dia_anterior
FROM samples.bakehouse.sales_transactions
GROUP BY ALL
ORDER BY dia
LIMIT 10
```

O `sum(sum(totalPrice))` parece estranho, mas faz sentido pela ordem de execução: o `GROUP BY` roda primeiro e produz `sum(totalPrice)` por dia; a janela roda depois, **sobre o resultado agrupado**, somando os totais diários.

## Subtotais: ROLLUP e CUBE

`GROUP BY ROLLUP (franquia, produto)` gera os totais por franquia e produto, os subtotais por franquia e o total geral, numa consulta só. `CUBE` gera todas as combinações. As linhas de subtotal aparecem com NULL na coluna "somada".

## Na vida real

Janelas sem `PARTITION BY` jogam **todos os dados numa única partição** para ordenar, e num volume grande isso trava o job (o Spark até avisa no log). Sempre que possível, particione a janela.

> **Pegadinha de prova:** `row_number` (1,2,3), `rank` (1,1,3), `dense_rank` (1,1,2). Janela não reduz o número de linhas; `GROUP BY` reduz. `HAVING` filtra grupos, `WHERE` filtra linhas. Para filtrar pelo resultado de uma janela, use subconsulta ou `QUALIFY`.

# @lesson id=d3-delta domain=3 title="Delta: MERGE, UPDATE, DELETE, time travel e manutenção"

No módulo 1 você viu **como** o Delta funciona por dentro: arquivos Parquet mais um log de commits. Esta lição usa esse conhecimento no dia a dia: alterar dados, sincronizar tabelas com `MERGE`, voltar no tempo quando algo dá errado e manter a tabela saudável.

## UPDATE e DELETE

Num data lake de arquivos puros, alterar uma linha era praticamente impossível. Com Delta, é SQL comum:

```sql
CREATE OR REPLACE TABLE main.default.dim_produto (id INT, nome STRING, preco DOUBLE);
INSERT INTO main.default.dim_produto VALUES (1, 'Pão', 18.9), (2, 'Croissant', 9.5);
UPDATE main.default.dim_produto SET preco = preco * 1.1 WHERE id = 1;
DELETE FROM main.default.dim_produto WHERE id = 2;
SELECT * FROM main.default.dim_produto
```

Lembre do que acontece por baixo: Parquet não pode ser editado, então o `UPDATE` **reescreve** o arquivo que contém a linha e registra no log "remova o arquivo antigo, adicione o novo". Em tabelas grandes, reescrever arquivos inteiros para mudar uma linha é caro. Por isso o Databricks usa **deletion vectors**: em vez de reescrever, marca a linha antiga como apagada num pequeno arquivo à parte, e a reescrita fica para depois.

## MERGE: o comando mais importante do engenheiro de dados

Cenário real: todo dia chega um arquivo com produtos. Alguns são **novos**, outros já existem e tiveram **o preço alterado**. Você precisa atualizar os existentes e inserir os novos. Isso se chama **upsert** (update + insert), e o comando é o `MERGE`:

```sql
MERGE INTO main.default.dim_produto AS destino
USING (SELECT * FROM VALUES (1, 'Pão Italiano', 21.0), (3, 'Baguete', 8.0) AS s(id, nome, preco)) AS origem
ON destino.id = origem.id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

Leia em voz alta:

- `MERGE INTO destino USING origem`: vou aplicar a origem (o arquivo novo) no destino (a tabela).
- `ON destino.id = origem.id`: é assim que eu sei se um produto "já existe".
- `WHEN MATCHED THEN UPDATE SET *`: se existe, atualize todas as colunas com os valores da origem. O produto 1 vira "Pão Italiano", 21.0.
- `WHEN NOT MATCHED THEN INSERT *`: se não existe, insira. A Baguete entra.

Tudo numa transação só: ou o MERGE inteiro acontece, ou nada.

Variações que a prova e o trabalho usam:

- `WHEN MATCHED AND origem.excluido = true THEN DELETE`: apaga quando a origem marca exclusão.
- `WHEN NOT MATCHED BY SOURCE THEN DELETE`: apaga do destino o que **sumiu** da origem (sincronização completa).
- `UPDATE SET preco = origem.preco`: atualiza só algumas colunas.

**O erro mais comum de MERGE:** se duas linhas da origem casarem com a mesma linha do destino (por exemplo, o arquivo veio com o produto 1 duas vezes), o MERGE **falha**, porque não sabe qual aplicar. A solução é deduplicar a origem antes, com o `ROW_NUMBER` da lição de limpeza.

## Histórico, time travel e RESTORE

Cada operação acima gerou uma versão:

```sql
DESCRIBE HISTORY main.default.dim_produto
```

Leia a coluna `operation` (CREATE, WRITE, UPDATE, DELETE, MERGE) e `operationMetrics`, que diz quantas linhas cada operação afetou. Esse histórico é uma auditoria gratuita: quem mudou o quê e quando.

Consultar uma versão antiga:

```sql
SELECT * FROM main.default.dim_produto VERSION AS OF 1
```

Também existe `TIMESTAMP AS OF '2025-03-01 10:00'`. Se alguém estragou a tabela, você **restaura**:

```sql
RESTORE TABLE main.default.dim_produto TO VERSION AS OF 1
```

O `RESTORE` não apaga o histórico: ele cria uma **nova** versão cujo conteúdo é igual ao da versão 1. Se o restore também foi um engano, dá para desfazê-lo.

## Schema enforcement e evolution, na prática

```python
novo = spark.createDataFrame([(9, "Torta", 50.0, "doce")], "id INT, nome STRING, preco DOUBLE, tipo STRING")

try:
    novo.write.mode("append").saveAsTable("main.default.dim_produto")
except Exception as e:
    print("Bloqueado pelo schema enforcement:", str(e)[:160])

novo.write.mode("append").option("mergeSchema", "true").saveAsTable("main.default.dim_produto")
display(spark.table("main.default.dim_produto"))
```

As opções de escrita que você precisa distinguir:

| Comando | Dados | Schema |
|---|---|---|
| `mode("append")` | Acrescenta | Precisa bater (ou `mergeSchema`) |
| `mode("overwrite")` | Substitui tudo | Precisa bater |
| `mode("overwrite")` + `overwriteSchema=true` | Substitui tudo | Substitui também |
| `INSERT OVERWRITE` (SQL) | Substitui tudo | Mantém o atual |
| `CREATE OR REPLACE TABLE` | Substitui tudo | Novo, mantendo o histórico |

## Manutenção: mantendo a tabela saudável

### O problema dos arquivos pequenos

Jobs de streaming e cargas frequentes criam milhares de arquivos pequenos. Ler 10.000 arquivos de 100 KB é muito mais lento que ler 10 arquivos de 100 MB, porque cada arquivo tem um custo fixo de abertura. `OPTIMIZE` **compacta** arquivos pequenos em arquivos maiores (por volta de 1 GB). O resultado é o mesmo dado, numa nova versão, mais rápida de ler.

### VACUUM: limpar arquivos que ninguém usa

Toda reescrita deixa arquivos antigos no armazenamento (é o que permite o time travel). Eles ocupam espaço e custam dinheiro. `VACUUM` apaga os arquivos que **não fazem parte da versão atual** e são mais antigos que o período de retenção, **7 dias** por padrão.

Consequência importante: depois do VACUUM, o time travel para versões cujos arquivos foram apagados **falha**. Retenção de 7 dias = você consegue voltar até 7 dias. `VACUUM t RETAIN 0 HOURS` é bloqueado por uma checagem de segurança, porque apagaria arquivos que uma consulta em andamento ainda poderia estar lendo.

### Constraints: regras que a tabela recusa violar

```sql
ALTER TABLE main.default.dim_produto ADD CONSTRAINT preco_pos CHECK (preco > 0);
INSERT INTO main.default.dim_produto (id, nome, preco) VALUES (10, 'Erro', -1)
```

O INSERT falha: a tabela recusa um preço negativo. Constraints `CHECK` e `NOT NULL` protegem a tabela contra qualquer escrita, venha ela de onde vier.

## Na vida real

O padrão de carga incremental na silver é quase sempre **MERGE com a origem deduplicada**: o resultado não duplica se o job rodar duas vezes. E uma das primeiras coisas que você faz quando alguém diz "os números de ontem estão errados" é olhar o `DESCRIBE HISTORY` da tabela.

> **Pegadinha de prova:** MERGE falha se várias linhas da origem casarem com a mesma linha do destino. `VACUUM` remove arquivos com mais de 7 dias fora da versão atual, e time travel para essas versões deixa de funcionar. `RESTORE` cria uma nova versão. CTAS e `CREATE OR REPLACE` mantêm o histórico; `DROP` + `CREATE` não.

# @lesson id=d3-gold domain=3 title="Gold: views, materialized views, UDFs e tuning"

A camada gold é a vitrine: é o que analistas, dashboards e gestores consomem. Aqui a pergunta muda de "o dado está limpo?" para "o dado está **fácil e rápido** de usar?". Esta lição apresenta os objetos que você usa para entregar dados e as alavancas de desempenho mais comuns.

## Guardar o resultado ou só a consulta?

A decisão central da camada gold é essa. Pense numa pergunta como "receita por franquia":

- Você pode salvar só a **consulta**. Toda vez que alguém olha, ela roda de novo: sempre atual, mas paga o custo a cada leitura. Isso é uma **view**.
- Você pode salvar o **resultado**. A leitura é instantânea, mas o resultado precisa ser atualizado quando os dados mudam. Isso é uma **materialized view** ou uma tabela.

| Objeto | Guarda dados? | Quando usar |
|---|---|---|
| **View** | Não (consulta salva) | Lógica reutilizável, sempre atual, consulta barata |
| **Temp view** | Não, e só existe na sua sessão | Passos intermediários dentro de um notebook |
| **Materialized view** | Sim, pré-calculado e atualizado (incremental quando possível) | Agregações caras consultadas muitas vezes |
| **Streaming table** | Sim, cresce por append incremental | Ingestão e transformações incrementais |
| **Tabela Delta** | Sim | Resultado que você mesmo gerencia (MERGE, jobs) |

### View e temp view

```sql
CREATE OR REPLACE VIEW main.default.v_receita_franquia AS
SELECT f.name AS franquia, round(sum(t.totalPrice), 2) AS receita
FROM samples.bakehouse.sales_transactions t
JOIN samples.bakehouse.sales_franchises f USING (franchiseID)
GROUP BY f.name;

CREATE OR REPLACE TEMP VIEW top5 AS
SELECT * FROM main.default.v_receita_franquia ORDER BY receita DESC LIMIT 5;

SELECT * FROM top5
```

A view `v_receita_franquia` fica no catálogo e qualquer pessoa com permissão pode usá-la. A temp view `top5` só existe enquanto seu notebook estiver ativo e não aparece para mais ninguém. Views também são uma ferramenta de **segurança**: você pode dar acesso à view sem dar acesso às tabelas de baixo (módulo 7).

### Materialized view

```sql
CREATE OR REPLACE MATERIALIZED VIEW main.default.mv_vendas_mes AS
SELECT date_format(dateTime, 'yyyy-MM') AS mes,
       count(*)                          AS vendas,
       round(sum(totalPrice), 2)         AS receita
FROM samples.bakehouse.sales_transactions
GROUP BY ALL;

SELECT * FROM main.default.mv_vendas_mes ORDER BY mes
```

A MV guarda o resultado e o Databricks a atualiza (com `REFRESH` ou num agendamento). Quando possível, a atualização é **incremental**: processa só o que mudou nas tabelas de origem, em vez de recalcular tudo.

## Funções reutilizáveis (UDFs)

Se uma regra de negócio aparece em vários lugares (por exemplo, "valor com imposto"), escreva-a **uma vez** como função no catálogo:

```sql
CREATE OR REPLACE FUNCTION main.default.com_imposto(valor DOUBLE) RETURNS DOUBLE
RETURN round(valor * 1.12, 2);

SELECT product, totalPrice, main.default.com_imposto(totalPrice) AS com_imposto
FROM samples.bakehouse.sales_transactions
LIMIT 3
```

Funções SQL são otimizadas como qualquer expressão. Já **UDFs Python** comuns (`@udf`) são lentas: o Spark precisa enviar cada linha da JVM para um processo Python e trazer o resultado de volta, uma por uma. Ordem de preferência:

1. Função nativa do Spark (`F.upper`, `F.regexp_replace`…). Quase sempre existe uma.
2. Função SQL no catálogo.
3. **pandas UDF** (vetorizada): processa blocos de linhas de uma vez, muito mais rápida que a UDF comum.
4. UDF Python comum, só em último caso.

## Tuning: as três alavancas mais comuns

Você não precisa decorar dezenas de configurações. Estas três aparecem na prova e no trabalho:

- **`spark.sql.shuffle.partitions`** (padrão 200): quantas partições existem depois de um shuffle. Com pouco dado, 200 partições minúsculas desperdiçam tempo; com muito dado, 200 podem ser poucas. O **AQE** (*Adaptive Query Execution*, `spark.sql.adaptive.enabled`, ligado por padrão) ajusta isso sozinho durante a execução, juntando partições pequenas e dividindo as gigantes.
- **`spark.sql.autoBroadcastJoinThreshold`** (10 MB): até que tamanho uma tabela é enviada por broadcast nos joins (lição de joins).
- **`spark.sql.files.maxPartitionBytes`** (128 MB): tamanho de cada partição na leitura de arquivos.

```python
spark.conf.set("spark.sql.shuffle.partitions", "64")
print(spark.conf.get("spark.sql.shuffle.partitions"))
print(spark.conf.get("spark.sql.adaptive.enabled"))
```

## Na vida real

Um dashboard lento quase sempre se resolve na gold, não no dashboard: uma materialized view com a agregação pronta transforma uma consulta de 40 segundos em uma de 1 segundo. E UDF Python numa tabela grande é a primeira coisa que um engenheiro experiente procura quando um job está lento.

> **Pegadinha de prova:** view não guarda dados; materialized view guarda e é atualizada. Temp view só existe na sessão. UDF Python é mais lenta que função nativa; pandas UDF é vetorizada. AQE vem ligado por padrão.

# @lesson id=d3-modelagem domain=3 title="Modelagem dimensional: fatos, dimensões e SCD"

Na gold, a pergunta é "como organizar as tabelas para que analistas respondam perguntas com facilidade?". A resposta mais usada há décadas é a **modelagem dimensional**, de Ralph Kimball. Ela aparece em entrevistas de engenharia de dados com muita frequência.

## Fatos e dimensões

Toda pergunta de negócio tem duas partes: **o que medir** e **por quais ângulos olhar**. "Faturamento por loja e por mês" mede faturamento e olha por loja e por mês.

- **Tabela fato**: guarda os **eventos mensuráveis**. Uma linha por venda, com números (quantidade, valor) e chaves para as dimensões. É a tabela grande, que cresce todo dia.
- **Tabela dimensão**: guarda o **contexto** que descreve os eventos: a loja (nome, cidade, estado), o produto (categoria, marca), o cliente, a data. São menores e mudam pouco.

A padaria do simulador já está quase assim: `sales_transactions` é a fato; `sales_franchises` e `sales_customers` são dimensões.

## O esquema estrela

Desenhando, a fato fica no centro e as dimensões em volta, formando uma estrela:

```
              dim_cliente
                   │
 dim_produto ── fato_vendas ── dim_loja
                   │
               dim_data
```

Por que funciona bem: toda consulta segue o mesmo padrão (fato + JOIN com as dimensões necessárias + GROUP BY), as dimensões dão nomes legíveis para os filtros dos dashboards, e as ferramentas de BI entendem esse formato naturalmente.

## Construindo uma dimensão de data

Quase todo modelo tem uma **dimensão de data**, com uma linha por dia e colunas prontas (ano, mês, dia da semana, se é fim de semana). Os analistas filtram por "fins de semana de março" sem precisar de funções de data:

```python
from pyspark.sql import functions as F

# 365 números (0 a 364) viram 365 datas a partir de 1º de janeiro
dias = spark.range(365).select(F.date_add(F.lit("2025-01-01"), F.col("id").cast("int")).alias("data"))

dim_data = (dias
    .withColumn("ano", F.year("data"))
    .withColumn("mes", F.month("data"))
    .withColumn("ano_mes", F.date_format("data", "yyyy-MM"))
    .withColumn("dia_semana", F.dayofweek("data"))
    .withColumn("fim_de_semana", F.dayofweek("data").isin(1, 7)))

dim_data.write.mode("overwrite").saveAsTable("main.default.dim_data")
display(spark.table("main.default.dim_data").limit(7))
```

`spark.range(365)` gera os números de 0 a 364, e `date_add` soma cada número a 1º de janeiro. Em SQL, o mesmo se faz com `explode(sequence(DATE'2025-01-01', DATE'2025-12-31', INTERVAL 1 DAY))`. Em `dayofweek`, 1 é domingo e 7 é sábado.

## Uma fato e uma consulta no padrão estrela

```sql
CREATE OR REPLACE TABLE main.default.fato_vendas AS
SELECT transactionID          AS id_venda,
       customerID             AS id_cliente,
       franchiseID            AS id_loja,
       CAST(dateTime AS DATE) AS data,
       product                AS produto,
       quantity               AS quantidade,
       totalPrice             AS valor
FROM samples.bakehouse.sales_transactions;

SELECT l.state         AS estado,
       d.fim_de_semana,
       round(sum(f.valor), 2) AS faturamento
FROM main.default.fato_vendas f
JOIN samples.bakehouse.sales_franchises l ON f.id_loja = l.franchiseID
JOIN main.default.dim_data d               ON f.data = d.data
GROUP BY ALL
ORDER BY estado, d.fim_de_semana
```

Repare no padrão: a fato traz os números, cada dimensão traz um ângulo de análise. Para olhar por outro ângulo, basta outro JOIN.

## Granularidade: a decisão mais importante

**Granularidade** é o que **uma linha** da fato representa. "Uma linha por venda" e "uma linha por item de venda" são modelos diferentes. Defina isso antes de qualquer coisa e escreva na documentação da tabela. Misturar granularidades na mesma fato (algumas linhas por venda, outras por item) gera somas erradas.

## Quando a dimensão muda: SCD

Um cliente muda de cidade. O que fazer com a dimensão? Esse problema se chama **Slowly Changing Dimension (SCD)**, e você já viu os dois tipos principais no AUTO CDC:

- **SCD tipo 1**: sobrescreve. A dimensão sempre mostra o valor atual. As vendas antigas passam a aparecer na cidade nova. Bom para correções (um nome digitado errado).
- **SCD tipo 2**: guarda histórico. Cada versão do cliente vira uma linha, com início e fim de vigência. A venda de 2023 continua ligada à cidade onde o cliente morava em 2023.

Exemplo de uma dimensão tipo 2:

| id_cliente | cidade | inicio | fim | atual |
|---|---|---|---|---|
| 42 | Curitiba | 2022-01-10 | 2024-06-30 | false |
| 42 | São Paulo | 2024-07-01 | NULL | true |

Para saber "onde o cliente morava quando comprou", o JOIN usa a data da venda entre `inicio` e `fim`. No Databricks, o `AUTO CDC ... STORED AS SCD TYPE 2` dos pipelines declarativos gera essa estrutura sozinho (com as colunas `__START_AT` e `__END_AT`).

## Na vida real

Em entrevistas, é comum pedirem: "modele os dados de um e-commerce". Uma boa resposta começa pela granularidade da fato ("uma linha por item de pedido"), lista as dimensões (cliente, produto, data, canal) e explica qual dimensão precisa de SCD tipo 2 e por quê.

> **Pegadinha de prova:** fato = eventos mensuráveis (grande, cresce sempre); dimensão = contexto descritivo. SCD tipo 1 sobrescreve; tipo 2 guarda histórico com vigência. Granularidade é o que uma linha da fato representa.

# @lesson id=d3-pipelines domain=3 title="Lakeflow Spark Declarative Pipelines (antigo DLT)"

Até aqui você escreveu pipelines **imperativos**: você diz cada passo (leia, transforme, grave, nesta ordem) e cuida de checkpoints, retries, ordem de execução e qualidade. Os **Lakeflow Spark Declarative Pipelines** (antes chamados *Delta Live Tables*, DLT) invertem isso: você **declara o que cada tabela é**, e o Databricks descobre **como** produzi-la.

## Imperativo x declarativo

Analogia: num restaurante, o modo imperativo é você entrar na cozinha e dizer "corte a cebola, aqueça a panela, refogue por 3 minutos…". O modo declarativo é pedir "um risoto de cogumelos": a cozinha sabe a ordem, os tempos e o que fazer se algo queimar.

No pipeline declarativo você escreve apenas "a tabela silver é esta consulta sobre a bronze". O Databricks então:

- monta o **DAG** (o grafo de dependências) lendo as consultas: se a silver lê da bronze, a bronze roda antes;
- cria e gerencia checkpoints e o compute;
- faz retries em falhas;
- processa **incrementalmente** quando possível;
- mede a **qualidade** dos dados com *expectations*.

## Os três tipos de dataset

- **Streaming table (ST)**: cresce por **append**, cada linha de origem é processada **uma única vez**. Ideal para ingestão (Auto Loader) e para transformar fontes que só recebem inserções.
- **Materialized view (MV)**: resultado de uma consulta **batch**, sempre correto em relação às fontes; atualizada incrementalmente quando possível. Ideal para joins, agregações e qualquer lógica em que linhas antigas podem mudar.
- **View temporária**: lógica intermediária que não é publicada no catálogo.

Como escolher: "isso só recebe linhas novas e eu quero processar cada uma uma vez?" → streaming table. "Isso é um resultado calculado que precisa refletir o estado atual das fontes?" → materialized view.

## Um pipeline completo em SQL

```sql norun
CREATE OR REFRESH STREAMING TABLE pedidos_bronze
AS SELECT *, _metadata.file_path AS arquivo
FROM STREAM read_files('/Volumes/main/default/raw/pedidos', format => 'json');

CREATE OR REFRESH STREAMING TABLE pedidos_silver (
  CONSTRAINT valor_valido     EXPECT (valor_total > 0)       ON VIOLATION DROP ROW,
  CONSTRAINT id_obrigatorio   EXPECT (id_pedido IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT status_conhecido EXPECT (status IN ('PAGO', 'ENVIADO'))
) AS SELECT id_pedido, id_cliente,
            CAST(data_pedido AS TIMESTAMP) AS data_pedido,
            status,
            CAST(valor_total AS DOUBLE)    AS valor_total
FROM STREAM(pedidos_bronze);

CREATE OR REFRESH MATERIALIZED VIEW vendas_por_status AS
SELECT status, count(*) AS pedidos, round(sum(valor_total), 2) AS receita
FROM pedidos_silver
GROUP BY status;
```

Observe:

- `STREAM read_files(...)` é o Auto Loader dentro do pipeline.
- `FROM STREAM(pedidos_bronze)`: a silver lê a bronze **como stream**, ou seja, só as linhas novas a cada execução.
- A MV lê `pedidos_silver` **sem** `STREAM`, porque agrega tudo.
- Você nunca escreveu a ordem de execução. O pipeline deduz: bronze → silver → MV.

O mesmo em Python, com o módulo `pyspark.pipelines` (o legado é `import dlt`):

```python norun
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(comment="pedidos brutos")
def pedidos_bronze():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .load("/Volumes/main/default/raw/pedidos"))

@dp.materialized_view
@dp.expect_or_drop("valor_valido", "valor_total > 0")
def pedidos_por_canal():
    return spark.read.table("pedidos_bronze").groupBy("canal").count()
```

Cada função decorada **declara** um dataset; o nome da função é o nome da tabela. Você não chama essas funções: o pipeline chama.

## Expectations: qualidade de dados embutida

Uma expectation é uma regra que cada linha deveria cumprir. Você escolhe o que acontece quando ela é violada:

| Sintaxe | O que acontece com a linha ruim | Quando usar |
|---|---|---|
| `EXPECT (cond)` / `@dp.expect` | **Mantém** e registra a violação | Monitorar sem perder dados |
| `ON VIOLATION DROP ROW` / `expect_or_drop` | **Descarta** a linha | Dado inválido não deve seguir |
| `ON VIOLATION FAIL UPDATE` / `expect_or_fail` | **Para** a atualização inteira | Violação indica problema grave |

As contagens de cada expectation (quantas linhas passaram e falharam) ficam no **event log** do pipeline, em `details:flow_progress.data_quality.expectations`. Na interface, aparecem no gráfico do pipeline. É a contabilidade de descartes que a lição de limpeza recomendava, sem código extra.

## AUTO CDC: aplicando mudanças de um banco de origem

Lembra do CDC (módulo 2)? O banco de origem envia eventos como "cliente 42 atualizado", "cliente 87 apagado". Aplicar isso corretamente é difícil: eventos chegam **fora de ordem**, há exclusões, e às vezes você quer guardar o **histórico**. O `AUTO CDC` (antes `APPLY CHANGES`) faz tudo isso:

```sql norun
CREATE OR REFRESH STREAMING TABLE clientes;

CREATE FLOW clientes_cdc AS AUTO CDC INTO clientes
FROM STREAM(cdc_clientes_raw)
KEYS (id_cliente)
APPLY AS DELETE WHEN operacao = 'DELETE'
SEQUENCE BY seq
COLUMNS * EXCEPT (operacao, _rescued_data)
STORED AS SCD TYPE 2;
```

- `KEYS`: o que identifica um cliente.
- `SEQUENCE BY`: a coluna que define a ordem real dos eventos. Um evento antigo que chega atrasado não sobrescreve um mais novo.
- `APPLY AS DELETE WHEN`: quando o evento é uma exclusão.
- **SCD** (*Slowly Changing Dimension*) define como guardar mudanças:
  - **Tipo 1**: sobrescreve. Você só vê o valor atual. "Qual é o e-mail do cliente?"
  - **Tipo 2**: guarda o histórico, com uma linha por versão e as colunas `__START_AT` e `__END_AT`. "Em que cidade o cliente morava quando fez aquela compra em 2023?"

## Experimente

Na aba **Laboratório → Pipelines**, o pipeline "vendas_lakeflow" já vem pronto. Rode, traga arquivos novos (`lab.chegar_arquivo`), rode de novo e observe que só os dados novos são processados. Depois compare com uma **atualização completa** (*full refresh*): ela apaga as tabelas e reprocessa tudo desde o início.

## Na vida real

Pipelines declarativos reduzem muito o código de infraestrutura, e por isso vêm ganhando espaço nas empresas. Em entrevistas, saber explicar quando usar streaming table e quando usar materialized view, e como as expectations funcionam, mostra que você conhece o Databricks moderno, não só o Spark.

> **Pegadinha de prova:** **development mode** reutiliza o cluster e não faz retry (bom para iterar); **production mode** faz retry e desliga o cluster. Ler uma MV com `STREAM()` dá erro, porque MVs não são fontes append-only. Código `dlt`/`dp` rodado fora de um pipeline não materializa nada. SCD tipo 2 guarda histórico; tipo 1 sobrescreve.

# @lesson id=d4-tarefas domain=4 title="Lakeflow Jobs: tarefas, dependências e valores"

Você já sabe ingerir, limpar e agregar dados. Mas ninguém roda notebooks à mão às 3h da manhã. Em produção, o trabalho é **orquestrado**: um sistema executa as etapas na ordem certa, no horário certo, tenta de novo quando algo falha e avisa quando precisa de alguém. No Databricks, esse sistema é o **Lakeflow Jobs**.

## Job, tarefa e DAG

- Um **job** é a unidade de automação: "o pipeline diário de vendas".
- Um job tem uma ou mais **tarefas** (*tasks*): cada etapa, como "ingerir bronze", "construir silver", "atualizar dashboard".
- As tarefas se ligam por **dependências**, formando um **DAG** (*Directed Acyclic Graph*, grafo direcionado sem ciclos): setas dizem "esta roda depois daquela", e nunca há um caminho que volte ao início.

```
 ingestao_pedidos ─┐
                   ├─▶ silver ─▶ gold ─▶ atualizar_dashboard
 ingestao_clientes ┘
```

Aqui, as duas ingestões rodam **em paralelo** (não dependem uma da outra), e `silver` só começa quando as duas terminarem. É o DAG que permite paralelismo sem bagunça.

## Tipos de tarefa

Uma tarefa pode executar muitas coisas, e a prova pergunta qual tipo usar:

| Tipo | Executa | Exemplo de uso |
|---|---|---|
| **Notebook** | Um notebook | O caso mais comum |
| **Python script** / **Python wheel** | Código Python empacotado | Projetos com estrutura de software |
| **SQL** | Uma consulta, um arquivo `.sql`, um alerta ou um dashboard | Atualizar um dashboard no fim do pipeline |
| **Pipeline** | Um Lakeflow Declarative Pipeline | Bronze/silver declarativos dentro de um job maior |
| **dbt** | Um projeto dbt | Times que usam dbt para transformação |
| **JAR** | Código Scala/Java | Legado ou alto desempenho |
| **Run Job** | **Outro job** inteiro | Reaproveitar um job como etapa |
| **If/else condition** | Uma comparação que escolhe o caminho | "Só seguir se houver dados novos" |
| **For each** | Uma tarefa repetida para cada item de uma lista | "Processar cada estado do Brasil" |

## Dependências e "Run if"

Por padrão, uma tarefa só roda se **todas** as suas dependências deram certo. Mas às vezes você quer outro comportamento. Por exemplo: uma tarefa que **sempre** limpa arquivos temporários, mesmo se o pipeline falhou; ou uma tarefa que **só** envia um alerta quando algo falha. Isso se configura em **Run if**:

| Run if | A tarefa roda quando… | Uso típico |
|---|---|---|
| `ALL_SUCCESS` (padrão) | todas as dependências deram certo | O fluxo normal |
| `AT_LEAST_ONE_SUCCESS` | pelo menos uma deu certo | Fontes alternativas: basta uma ter funcionado |
| `NONE_FAILED` | nenhuma falhou (puladas ou excluídas contam como ok) | Depois de um if/else, em que um ramo foi excluído |
| `ALL_DONE` | todas terminaram, com ou sem falha | Limpeza que precisa rodar sempre |
| `AT_LEAST_ONE_FAILED` | pelo menos uma falhou | Tarefa de alerta ou de compensação |
| `ALL_FAILED` | todas falharam | Raro |

## Passando informações entre etapas

### Parâmetros do job

Um job pode receber **parâmetros**, como `ambiente = prod` ou `data_ref = 2025-03-01`. Dentro do notebook, eles chegam como **widgets**, lidos com `dbutils.widgets.get("ambiente")`. Assim o mesmo notebook serve para desenvolvimento e produção, mudando só o parâmetro.

### Referências dinâmicas

Nos campos de configuração do job, você pode usar valores calculados na hora da execução, com chaves duplas:

- `{{job.parameters.ambiente}}`: um parâmetro do job.
- `{{job.id}}`, `{{job.run_id}}`: identificadores (úteis para auditoria).
- `{{job.start_time.iso_date}}`: a data de início, por exemplo "2025-03-01". Muito usado para processar "o dia de hoje".
- `{{tasks.ingestao.values.linhas}}`: um valor publicado por outra tarefa (veja abaixo).
- `{{input}}`: o item atual, dentro de um *for each*.

### Task values: uma tarefa conta algo para a próxima

Suponha que a tarefa `ingestao` conte quantas linhas novas chegaram, e a próxima precise saber isso para decidir se continua. A primeira **publica** um valor:

```python
# tarefa "ingestao"
n = spark.table("samples.bakehouse.sales_transactions").count()
dbutils.jobs.taskValues.set(key="linhas", value=n)
print("publicado:", n)
```

A seguinte **lê** esse valor. Fora de um job (quando você testa o notebook sozinho) não existe tarefa anterior, e por isso o `debugValue` é usado no lugar:

```python
# tarefa seguinte
n = dbutils.jobs.taskValues.get(taskKey="ingestao", key="linhas", debugValue=0)
print(n)
```

Task values servem para valores **pequenos** (contagens, datas, listas curtas). Para passar dados de verdade entre tarefas, grave numa tabela.

## Chamando notebooks de dentro de notebooks

Há dois jeitos, e a diferença cai na prova:

- **`%run ./utils`**: executa o outro notebook **no mesmo contexto**, como se o código fosse colado ali. Funções e variáveis definidas em `utils` ficam disponíveis. Usado para compartilhar funções auxiliares.
- **`dbutils.notebook.run("caminho", 60, {"p": "x"})`**: executa o outro notebook como uma **execução separada**, com timeout de 60 segundos e parâmetros. Nada é compartilhado; o único retorno é o valor passado em `dbutils.notebook.exit(valor)`. Usado para orquestrar dentro do código.

Em produção, prefira tarefas de job com dependências a encadear `dbutils.notebook.run`: o job mostra cada etapa, permite repair e retries por etapa.

## Experimente

Na aba **Laboratório → Jobs** há um job de exemplo com notebook, condição, *for each* e uma tarefa que falha de propósito, para você praticar o *repair run* da próxima lição.

## Na vida real

Um job bem desenhado tem tarefas **pequenas e com uma responsabilidade cada**. Quando a tarefa "gold" falha, você sabe exatamente onde olhar, e o repair reexecuta só ela. Um job com uma única tarefa gigante que faz tudo é difícil de depurar e caro de reexecutar.

> **Pegadinha de prova:** "rodar a limpeza mesmo se a etapa anterior falhar" → `ALL_DONE`. "Enviar alerta só quando algo falhar" → `AT_LEAST_ONE_FAILED`. `%run` compartilha o contexto; `dbutils.notebook.run` não. Task values passam valores pequenos entre tarefas.

# @lesson id=d4-controle domain=4 title="Retries, condições e repair runs"

Em produção, coisas falham: a rede oscila, uma API externa demora, um arquivo chega corrompido. Um bom job **se recupera sozinho** do que é passageiro, **toma decisões** conforme os dados e, quando falha de verdade, é **barato de consertar**. Esta lição cobre as ferramentas para isso.

## Retries e timeouts

Cada tarefa pode ter:

- **Max retries**: quantas vezes tentar de novo após uma falha.
- **Intervalo entre tentativas**: quanto esperar antes de tentar de novo.
- **Timeout**: tempo máximo de execução. Passou disso, a tarefa é cancelada e conta como falha.
- **Retry on timeout**: se um timeout também deve gerar nova tentativa.

A distinção que importa: retries resolvem falhas **transitórias** (rede, cluster que demorou a subir, API temporariamente fora, a evolução de schema do Auto Loader). Retries **não** resolvem erros de **lógica**: se o código divide por zero, vai dividir por zero nas três tentativas, e você só gastou três vezes mais.

O timeout protege contra o problema inverso: um job "travado" que nunca termina e fica consumindo compute a noite inteira.

## If/else: decidir o caminho

A tarefa **If/else condition** compara dois valores com `==`, `!=`, `>`, `>=`, `<` ou `<=`, normalmente usando referências dinâmicas:

```
{{tasks.ingestao.values.linhas}} > 0
```

As tarefas seguintes dependem do ramo **true** ou do ramo **false**. O ramo que não foi escolhido fica com o status **Excluded** (excluído), não "falhou". Exemplo real: se não chegaram dados novos, pular o processamento caro e só registrar um log.

Atenção à combinação com *Run if*: uma tarefa que vem **depois** dos dois ramos vai encontrar um deles excluído. Com o padrão `ALL_SUCCESS` ela não rodaria; use `NONE_FAILED`.

## For each: repetir para cada item

A tarefa **For each** recebe uma lista JSON e executa uma tarefa aninhada **uma vez por item**:

- A lista pode ser fixa (`["SP", "RJ", "MG"]`) ou vir de outra tarefa (`{{tasks.listar.values.estados}}`).
- O item atual chega à tarefa aninhada como `{{input}}`, normalmente passado como parâmetro.
- A **concorrência** define quantas iterações rodam ao mesmo tempo. Concorrência 3 com 27 estados = 9 rodadas de 3.

Uso típico: processar cada cliente, cada região ou cada tabela de uma lista com o mesmo notebook.

## Repair run: consertar sem refazer tudo

Imagine um job com 10 tarefas que leva 2 horas. A tarefa 8 falhou porque uma tabela de referência estava vazia. Você corrige a tabela. E agora?

- **Rodar o job inteiro de novo**: mais 2 horas, reprocessando 7 tarefas que já tinham dado certo.
- **Repair run**: reexecuta **só as tarefas que falharam e as que dependem delas**. As tarefas bem-sucedidas são reaproveitadas. Leva minutos.

No repair, você também pode **alterar parâmetros** antes de reexecutar. Na interface, ele aparece como o botão *Repair run* na página da execução que falhou.

## Notificações

Um job pode avisar por **e-mail**, **Slack**, **Microsoft Teams** ou **webhook** em quatro momentos: início, sucesso, falha e quando a duração passa de um limite (*duration warning*, útil para descobrir que algo ficou lento antes de virar problema). Streams também têm alertas de **backlog**, para quando o processamento fica para trás em relação à chegada de dados.

## Na vida real

Configuração típica de uma tarefa de produção: 2 ou 3 retries com alguns minutos de intervalo, timeout de cerca do dobro da duração normal, e notificação de falha para o canal do time. Quando falha, o fluxo é: ler o erro na execução, corrigir a causa e usar **repair**, nunca "rodar tudo de novo para ver se passa".

> **Pegadinha de prova:** retries são para falhas transitórias, não para bugs. Ramo não escolhido no if/else fica **Excluded**. Repair run reexecuta só as tarefas que falharam e suas dependentes, e permite mudar parâmetros. For each recebe o item em `{{input}}`.

# @lesson id=d4-triggers domain=4 title="Agendamentos e gatilhos"

Um job precisa de um **gatilho** (*trigger*): o evento que diz "comece agora". Escolher o gatilho certo é uma decisão de custo e de atualização dos dados, e a prova costuma apresentar um cenário e perguntar qual usar.

## Os tipos de gatilho

| Gatilho | Dispara quando… | Escolha quando… |
|---|---|---|
| **Scheduled** | chega um horário definido por expressão cron | os dados têm horário previsível ("todo dia às 6h") |
| **File arrival** | chegam arquivos novos num volume ou external location | os arquivos chegam em **horários imprevisíveis** |
| **Table update** | tabelas monitoradas recebem dados novos | o job depende de tabelas que outros times atualizam |
| **Continuous** | sempre: ao terminar uma execução, a próxima começa | streaming que precisa rodar sem parar |
| **Manual / API** | alguém clica em *Run now* ou chama a API/CLI | execuções sob demanda, ou orquestração externa |

Os gatilhos por **evento** (file arrival, table update) evitam dois desperdícios do agendamento fixo: rodar quando não há nada novo e esperar o próximo horário quando já há dados prontos.

## Cron no formato Quartz

O Databricks usa a sintaxe **Quartz**, que tem **segundos** no primeiro campo (diferente do cron do Linux, que começa nos minutos):

```
segundos  minutos  horas  dia-do-mês  mês  dia-da-semana  [ano]
   0        30       2        *        *         ?
```

Exemplos para ler com calma:

| Expressão | Significa |
|---|---|
| `0 0 6 * * ?` | todo dia às 06:00:00 |
| `0 30 2 * * ?` | todo dia às 02:30 |
| `0 0 8 ? * MON-FRI` | 08:00 de segunda a sexta |
| `0 0/15 * * * ?` | a cada 15 minutos (0, 15, 30, 45) |
| `0 0 1 1 * ?` | à 01:00 do dia 1 de cada mês |

O `?` significa "não importa" e aparece em **dia-do-mês** ou em **dia-da-semana**, porque não dá para fixar os dois ao mesmo tempo. O agendamento também tem um **fuso horário**: esquecer disso faz o job rodar 3 horas antes ou depois do esperado.

## Outras configurações do job

- **Max concurrent runs** (padrão 1): quantas execuções do mesmo job podem rodar ao mesmo tempo. Com 1, se a execução das 6h ainda está rodando às 7h, a das 7h espera (com a **fila**, *queue*, ativada) ou é pulada.
- **Compute por tarefa**: cada tarefa pode usar serverless, ou um **job cluster** compartilhado entre várias tarefas do mesmo job (evita ligar um cluster por tarefa).
- **Run as**: a identidade com que o job roda. Em produção, use um **service principal** (uma identidade de máquina, módulo 5), e não o usuário de uma pessoa. Se a pessoa sair da empresa e a conta for desativada, o job continua funcionando.

## Na vida real

Um padrão muito comum: o Auto Loader com `availableNow` (módulo 2) num job com gatilho **file arrival**. Quando um arquivo cai na pasta, o job sobe, processa só o que é novo e desliga. Você tem dados quase em tempo real pagando só pelos minutos de processamento.

> **Pegadinha de prova:** arquivos em horários imprevisíveis → **file arrival**. Cron do Databricks é Quartz, com segundos no primeiro campo. Continuous não aceita `max_concurrent_runs` maior que 1. Produção roda como **service principal**.

# @lesson id=d5-git domain=5 title="Git folders e fluxo de CI/CD"

Até aqui você escreveu código para aprender. Em uma empresa, o código é **produto**: várias pessoas mexem nele, ele precisa de revisão, de histórico e de um caminho seguro do seu notebook até a produção. Este módulo cobre essa disciplina, que é o que mais diferencia um engenheiro de dados contratável de alguém que "sabe Spark".

## Por que versionar código

Sem controle de versão acontecem coisas como: alguém altera o notebook de produção direto e quebra o pipeline; ninguém sabe o que mudou desde ontem; duas pessoas editam o mesmo arquivo e uma apaga o trabalho da outra. O **Git** resolve isso guardando cada mudança como um **commit** (quem, quando, o quê e por quê), permitindo trabalhar em **branches** (linhas paralelas de desenvolvimento) e juntar mudanças de forma controlada.

Vocabulário mínimo:

- **Repositório**: o projeto versionado (normalmente no GitHub, GitLab, Azure DevOps ou Bitbucket).
- **Branch**: uma cópia de trabalho. `main` é a oficial; você cria `feature/nova-gold` para trabalhar sem afetar a `main`.
- **Commit**: um "ponto salvo" com descrição.
- **Push / pull**: enviar seus commits ao repositório remoto / trazer os dos outros.
- **Pull request (PR)**: o pedido para juntar sua branch na `main`, onde colegas revisam o código antes.

## Git folders no Databricks

**Git folders** (antes chamados *Repos*) são pastas do workspace ligadas a um repositório Git. Pela interface do Databricks você pode:

- clonar um repositório;
- criar e trocar de **branch**;
- fazer **commit e push**, e **pull**;
- ver o diff das mudanças;
- resolver conflitos de merge e fazer reset.

O que **não** se faz no Databricks: abrir, revisar e aprovar o **pull request**, e fazer o merge na `main`. Isso acontece **no provedor Git** (no site do GitHub, por exemplo). A prova gosta dessa distinção.

Um bônus prático: arquivos `.py` comuns dentro de um Git folder podem ser importados como módulos (`from utils import limpar_texto`). Isso permite organizar funções reutilizáveis em arquivos, em vez de copiá-las entre notebooks.

## O fluxo de trabalho profissional

1. Cada pessoa tem o **seu próprio Git folder** e trabalha numa **branch de feature**. Nunca duas pessoas na mesma pasta.
2. Terminou? Commit e push, depois abre um **pull request**.
3. Um colega **revisa** o código no provedor Git.
4. Automaticamente, o **CI** (*Continuous Integration*: GitHub Actions, Azure Pipelines…) roda testes e valida a configuração com `databricks bundle validate`.
5. Aprovado, o PR é **mergeado** na `main`.
6. O **CD** (*Continuous Deployment*) implanta em produção com `databricks bundle deploy -t prod`, usando um **service principal** (uma identidade de máquina, não a sua conta pessoal).
7. Os jobs de produção rodam o código **implantado**, nunca o notebook pessoal de alguém.

O ponto central: **ninguém edita produção à mão**. Toda mudança passa por branch, revisão, teste e deploy automatizado. Se algo der errado, você sabe exatamente qual commit causou o problema e pode reverter.

## Na vida real

Em entrevistas, perguntas como "como você leva um notebook do desenvolvimento para a produção?" são comuns. A resposta que mostra maturidade descreve o fluxo acima: branch, PR com revisão, CI com testes, deploy automatizado com bundles e service principal, e ambientes separados de dev e prod.

> **Pegadinha de prova:** o merge do pull request acontece no **provedor Git**, não no Databricks. Cada desenvolvedor usa o seu próprio Git folder. Arquivos `.py` em Git folders podem ser importados como módulos.

# @lesson id=d5-bundles domain=5 title="Declarative Automation Bundles (Asset Bundles)"

A lição anterior terminou com "o CD implanta com `databricks bundle deploy`". Esta lição explica o que é um **bundle**. Em uma frase: é a forma de descrever jobs, pipelines e outros recursos do Databricks **como código**, num arquivo de texto versionado no Git, em vez de criá-los clicando na interface.

## O problema que bundles resolvem

Imagine que você criou um job pela interface em dev, com 8 tarefas, parâmetros, agendamento e notificações. Agora precisa criar o mesmo job em produção. Recriar clicando? Você vai esquecer algo. E se alguém mudar uma configuração em prod, não fica registro de quem mudou nem por quê.

Com um bundle, o job é descrito num arquivo YAML. Esse arquivo vai para o Git (com histórico e revisão), e o mesmo arquivo cria o job **idêntico** em dev, homologação e produção, mudando só o que deve mudar (o catálogo de destino, por exemplo). Essa prática se chama **infraestrutura como código**.

## Anatomia de um `databricks.yml`

```yaml
bundle:
  name: vendas                       # nome do projeto

variables:                           # valores que mudam por ambiente
  catalogo:
    description: catálogo de destino
    default: dev_catalog

targets:                             # os ambientes
  dev:
    mode: development
    default: true                    # usado quando você não informa -t
    workspace:
      host: https://dbc-dev.cloud.databricks.com
  prod:
    mode: production
    variables:
      catalogo: prod_catalog         # em prod, grava em outro catálogo
    workspace:
      host: https://dbc-prod.cloud.databricks.com

resources:                           # o que será criado
  jobs:
    job_vendas:
      name: job_vendas
      tasks:
        - task_key: ingestao
          notebook_task:
            notebook_path: ./src/01_ingestao.ipynb
            base_parameters:
              catalogo: ${var.catalogo}   # referência à variável
```

As quatro seções:

- **`bundle`**: identifica o projeto.
- **`variables`**: valores parametrizáveis, referenciados com `${var.nome}`.
- **`targets`**: os ambientes (dev, prod…), cada um com seu workspace e seus valores de variáveis.
- **`resources`**: os recursos em si: jobs, pipelines, e outros (dashboards, schemas, volumes…). A estrutura segue a mesma da API do Databricks, então o que você configura na interface tem equivalente aqui.

## Os modos development e production

- **`mode: development`**: prefixa o nome dos recursos com `[dev seu_usuario]`, para que cada desenvolvedor tenha sua própria cópia sem colidir com os colegas; **pausa os agendamentos** (seu job de teste não roda sozinho de madrugada); permite deploys concorrentes.
- **`mode: production`**: faz validações de segurança para produção, como exigir que o job rode com uma identidade adequada (`run_as`), e mantém nomes sem prefixo e agendamentos ativos.

## O ciclo de comandos

| Comando | O que faz |
|---|---|
| `databricks bundle init` | Cria um projeto novo a partir de um template |
| `databricks bundle validate -t prod` | Confere se a configuração e as variáveis estão corretas, sem implantar nada |
| `databricks bundle deploy -t dev` | Envia o código e cria ou atualiza os recursos no ambiente |
| `databricks bundle run -t dev job_vendas` | Executa um recurso implantado |
| `databricks bundle destroy -t dev` | Remove tudo o que o bundle implantou |
| `--var="catalogo=x"` | Sobrescreve uma variável na linha de comando |

O fluxo do dia a dia é `validate` → `deploy` → `run`. No CI, o `validate` roda em cada pull request; no CD, o `deploy -t prod` roda depois do merge.

## De onde vem o valor de uma variável

Se a mesma variável for definida em vários lugares, vale a ordem de precedência (do mais forte para o mais fraco):

1. `--var` na linha de comando;
2. variável de ambiente `BUNDLE_VAR_nome`;
3. valor definido no **target**;
4. o `default` em `variables`.

No exemplo, `databricks bundle deploy -t prod` usa `prod_catalog` (do target), e `databricks bundle deploy -t prod --var="catalogo=teste"` usa `teste`.

## Experimente

Na aba **Laboratório → Terminal** há um simulador de `databricks bundle validate`, `deploy` e `run`. Tente validar, implantar em dev e observe o prefixo `[dev …]` nos recursos criados.

## Na vida real

Bundles são o padrão atual recomendado pelo Databricks para CI/CD. Saber escrever um `databricks.yml` com dois targets e variáveis é uma habilidade que aparece em vagas de engenheiro de dados pleno.

> **Pegadinha de prova:** `mode: development` prefixa recursos com `[dev usuário]` e pausa agendamentos. `validate` não implanta nada. Precedência: `--var` > `BUNDLE_VAR_` > target > default. `destroy` remove o que foi implantado.

# @lesson id=d5-cli domain=5 title="Databricks CLI, REST API e service principals"

Tudo o que você faz clicando no Databricks também pode ser feito por código. Isso é essencial para automatizar, e é o que o CI/CD usa por baixo.

## Três camadas, uma só API

- A **REST API** é a base: endpoints HTTP para criar jobs, listar clusters, gerenciar permissões, tudo.
- A **Databricks CLI** (o comando `databricks` no terminal) é uma interface amigável para a REST API.
- Os **SDKs** (Python, Java, Go) fazem o mesmo dentro de programas.

A interface web também usa a mesma API. Por isso, o que dá para fazer clicando, dá para automatizar.

## Comandos essenciais

```bash norun
databricks auth login --host https://dbc-123.cloud.databricks.com   # login via OAuth, cria um perfil
databricks auth profiles                                            # lista os perfis configurados
databricks jobs list                                                # lista os jobs
databricks jobs run-now 123                                         # roda o job 123
databricks fs ls dbfs:/Volumes/main/default/raw                     # lista arquivos de um volume
databricks catalogs list                                            # lista os catálogos
databricks bundle deploy -t prod --profile PROD                     # deploy usando o perfil PROD
```

**Perfis** ficam no arquivo `~/.databrickscfg`. Cada perfil guarda um workspace e a forma de autenticar. Com `--profile` você escolhe qual usar, o que facilita trabalhar com dev e prod na mesma máquina.

## Autenticação

- **OAuth** é o método recomendado. Tem dois sabores:
  - **U2M** (*user-to-machine*): uma pessoa faz login pelo navegador. É o `databricks auth login`.
  - **M2M** (*machine-to-machine*): um programa se autentica sozinho com um *client ID* e um *secret*. É o que o CI/CD usa.
- **PAT** (*Personal Access Token*): um token fixo ligado a um usuário. É o método legado: se vazar, dá acesso até expirar, e fica preso à pessoa.

## Service principals

Um **service principal** é uma identidade criada para **máquinas**, não para pessoas. Pense numa "conta de serviço" com permissões próprias.

Por que usar em produção:

- Se o job roda com a sua conta e você sai da empresa (ou muda de área), sua conta é desativada e o job para de funcionar.
- Com a sua conta, o job tem **todas** as suas permissões, muito mais do que precisa. O service principal recebe só as permissões necessárias (princípio do **menor privilégio**).
- A auditoria mostra claramente "isto foi feito pela automação", e não por uma pessoa.

Regra prática: **pessoas** usam OAuth U2M para desenvolver; **automação** (CI/CD, jobs de produção) usa **service principal** com OAuth M2M.

## Na vida real

Um pipeline de CI no GitHub Actions tipicamente: instala a CLI, autentica com o client ID e o secret de um service principal (guardados como secrets do GitHub, nunca no código) e roda `databricks bundle deploy -t prod`.

> **Pegadinha de prova:** OAuth é o recomendado; PAT é legado. CI/CD usa **service principal** com OAuth M2M, nunca credenciais pessoais. Perfis ficam em `~/.databrickscfg`.

# @lesson id=d5-codigo domain=5 title="Código de produção: funções, testes e estrutura do projeto"

Notebooks são ótimos para explorar, mas código que roda todo dia em produção precisa de mais: ser **testável**, **reutilizável** e **fácil de revisar**. Esta lição mostra como engenheiros de dados profissionais organizam projetos no Databricks. É o tipo de conhecimento que diferencia um candidato pleno.

## O problema do notebook gigante

Um notebook de 40 células, com lógica misturada a leituras e escritas, tem problemas: não dá para testar uma regra sem rodar tudo; a mesma regra é copiada em três notebooks e, quando muda, alguém esquece de atualizar um deles; e o diff no Git é difícil de revisar.

A solução é separar **lógica** de **orquestração**:

- **Funções puras de transformação** (recebem DataFrame, devolvem DataFrame) ficam em arquivos `.py`.
- O **notebook** (ou script) só lê, chama as funções na ordem e grava.

## Estrutura de um projeto

Uma organização comum, versionada no Git e implantada com bundle:

```text
vendas/
├── databricks.yml          ← bundle: jobs, targets, variáveis
├── src/
│   ├── vendas/
│   │   ├── __init__.py
│   │   ├── limpeza.py      ← funções de transformação
│   │   └── regras.py
│   └── notebooks/
│       ├── 01_bronze.py    ← orquestra: lê, chama funções, grava
│       └── 02_silver.py
├── tests/
│   └── test_limpeza.py     ← testes das funções
└── README.md
```

## Escrevendo funções testáveis

Uma boa função de transformação: recebe um DataFrame (e parâmetros), devolve um DataFrame, **não lê nem grava** tabelas, e tem um nome que diz o que faz.

```python
from pyspark.sql import DataFrame, functions as F

def limpar_pedidos(df: DataFrame) -> DataFrame:
    """Padroniza status, converte tipos e remove pedidos sem id."""
    return (df
        .filter(F.col("id_pedido").isNotNull())
        .withColumn("status", F.upper(F.trim("status")))
        .withColumn("valor_total", F.col("valor_total").cast("double")))

def marcar_pedidos_grandes(df: DataFrame, limite: float = 100.0) -> DataFrame:
    """Acrescenta a coluna grande = valor_total >= limite."""
    return df.withColumn("grande", F.col("valor_total") >= limite)

pedidos = spark.read.json("/Volumes/main/default/raw/pedidos")
resultado = pedidos.transform(limpar_pedidos).transform(marcar_pedidos_grandes, 150.0)
display(resultado.select("id_pedido", "status", "valor_total", "grande").limit(5))
```

Note que o limite virou **parâmetro** com valor padrão: a regra de negócio muda sem mexer no código da função.

## Testando com dados pequenos e conhecidos

Um teste cria um DataFrame **pequeno**, com os casos que importam (inclusive os problemáticos), aplica a função e compara com o resultado **esperado**. O PySpark tem `assertDataFrameEqual` para isso:

```python
from pyspark.testing import assertDataFrameEqual

def test_limpar_pedidos():
    entrada = spark.createDataFrame(
        [(1, " pago ", "10.5"), (None, "PAGO", "3.0"), (2, "Enviado", "7")],
        "id_pedido INT, status STRING, valor_total STRING")
    esperado = spark.createDataFrame(
        [(1, "PAGO", 10.5), (2, "ENVIADO", 7.0)],
        "id_pedido INT, status STRING, valor_total DOUBLE")
    assertDataFrameEqual(limpar_pedidos(entrada), esperado)

test_limpar_pedidos()
print("teste passou")
```

O teste documenta o comportamento esperado: espaços somem, o status vira maiúsculo, o pedido sem id é descartado, o valor vira número. Se alguém alterar a função e quebrar uma dessas regras, o teste falha **antes** de chegar à produção.

Veja um teste falhando. Aqui o "esperado" está propositalmente errado, para você ver como o erro aparece:

```python
entrada = spark.createDataFrame([(1, "pago", "5")], "id_pedido INT, status STRING, valor_total STRING")
esperado_errado = spark.createDataFrame([(1, "pago", 5.0)], "id_pedido INT, status STRING, valor_total DOUBLE")
assertDataFrameEqual(limpar_pedidos(entrada), esperado_errado)
```

A mensagem mostra a linha que diverge: `PAGO` no resultado contra `pago` no esperado.

Em projetos reais, os testes ficam em `tests/` e rodam com **pytest**, automaticamente no CI a cada pull request (módulo 5, lição de Git).

## Qualidade de dados em produção

Testes verificam o **código** com dados de exemplo. Em produção, você também verifica os **dados** que chegam. Formas comuns:

- **Expectations** nos pipelines declarativos (módulo 3).
- **Constraints** nas tabelas Delta (`CHECK`, `NOT NULL`).
- **Checagens no próprio job**, que falham de propósito quando algo está muito fora do normal:

```python
total = spark.table("samples.bakehouse.sales_transactions").count()
if total == 0:
    raise ValueError("Nenhuma venda encontrada: a origem pode estar vazia. Abortando para não publicar relatório zerado.")
print(f"{total} vendas: ok para seguir")
```

Falhar cedo, com uma mensagem clara, é muito melhor do que publicar um dashboard zerado que alguém só vai notar na reunião de segunda.

## Boas práticas que aparecem em code review

- Nomes completos de tabelas (`catalogo.schema.tabela`), com o catálogo vindo de parâmetro.
- Nada de credenciais no código: `dbutils.secrets`.
- Nada de `collect()` ou `toPandas()` em dados grandes.
- Escritas idempotentes: `MERGE` ou `overwrite` de partição, para que rodar duas vezes não duplique.
- Funções pequenas com docstring; notebooks curtos que só orquestram.
- Testes para as regras de negócio que importam.

> **Pegadinha de prova:** a prova cobra mais o *fluxo* (Git folders, bundles, CI/CD, service principal) do que testes. Mas em entrevistas, "como você testa código PySpark?" é pergunta comum: funções puras + DataFrames pequenos + `assertDataFrameEqual` + pytest no CI.

# @lesson id=d6-monitor domain=6 title="Monitorando jobs e pipelines"

Colocar um pipeline em produção é metade do trabalho. A outra metade é **saber, antes do usuário reclamar**, que algo está errado ou ficando pior. Este módulo trata de observar, diagnosticar e otimizar.

## O que monitorar

Três perguntas guiam o monitoramento de qualquer pipeline:

1. **Rodou?** Sucesso ou falha, e se as falhas se repetem.
2. **Rodou no tempo esperado?** Duração crescendo é sinal de problema chegando.
3. **Os dados estão certos?** Rodar com sucesso não garante dados corretos: um arquivo vazio "processado com sucesso" gera um relatório zerado.

## Monitorando jobs

Na página do job:

- A lista de **runs** mostra cada execução com status e duração.
- A **matriz de execuções** (cada coluna é uma execução, cada linha uma tarefa) revela padrões: "a tarefa `gold` falha toda segunda-feira" salta aos olhos.
- Clicando numa tarefa, você vê a saída do notebook, o erro completo, os logs do driver e as métricas.

**Duração crescendo** ao longo de semanas costuma ter uma destas causas: o volume de dados aumentou, a tabela acumulou arquivos pequenos (falta OPTIMIZE), surgiu **skew** (uma chave com muito mais dados que as outras), ou uma consulta começou a ler a tabela inteira em vez de só o necessário. As próximas lições ensinam a identificar cada uma.

Alertas úteis: notificação de falha, **duration warning** (avisa quando a execução passa de um tempo limite) e alerta de **backlog** em streams.

## Monitorando pipelines declarativos

- O **grafo** do pipeline mostra cada dataset com quantas linhas processou e como foram as expectations.
- O **event log** registra tudo o que aconteceu: início e fim de cada fluxo, linhas processadas, métricas de qualidade, erros. Ele pode ser consultado como uma tabela. Neste simulador, o do pipeline de exemplo é publicado em `main.default.event_log_vendas_lakeflow`:

```sql
SELECT timestamp, event_type, message
FROM main.default.event_log_vendas_lakeflow
ORDER BY timestamp DESC
LIMIT 20
```

As métricas de qualidade ficam no campo JSON `details`. Repare no uso da sintaxe `:` do módulo 2 para navegar no JSON:

```sql
SELECT timestamp,
       origin:flow_name AS fluxo,
       details:flow_progress.data_quality.expectations AS expectations
FROM main.default.event_log_vendas_lakeflow
WHERE event_type = 'flow_progress'
  AND details:flow_progress.data_quality IS NOT NULL
```

(Rode o pipeline "vendas_lakeflow" em **Laboratório → Pipelines** antes, para essas consultas terem dados.)

## System tables: a visão da plataforma inteira

O Databricks expõe tabelas de sistema no catálogo `system`, consultáveis com SQL, para observar **toda** a conta:

| Tabela | Responde |
|---|---|
| `system.lakeflow.jobs`, `system.lakeflow.job_run_timeline` | Quais jobs existem, quando rodaram, quanto duraram |
| `system.billing.usage` | **Quanto custou** cada job, cluster e warehouse |
| `system.access.audit` | Quem fez o quê (auditoria) |
| `system.query.history` | Consultas SQL executadas e seu desempenho |

Com elas, dá para montar um dashboard "jobs mais caros da semana" ou "falhas por time".

## Na vida real

Um engenheiro de dados maduro monitora **custo** além de falhas. Uma consulta em `system.billing.usage` mostrando que um job esquecido custa uma fortuna por mês é o tipo de descoberta que dá visibilidade a quem está começando num time.

> **Pegadinha de prova:** a matriz de execuções mostra falhas recorrentes e tendência de duração. O event log de pipelines guarda as métricas de expectations em `details:flow_progress.data_quality`. Custo: `system.billing.usage`; auditoria: `system.access.audit`.

# @lesson id=d6-sparkui domain=6 title="Spark UI: skew, shuffle e spill"

A **Spark UI** é o raio-X de um job. Quando algo está lento, ela mostra **onde** o tempo foi gasto. Para usá-la, você precisa dos conceitos do módulo 1 (driver, executors, partições, shuffle). Esta lição os conecta aos sintomas que aparecem na tela.

## A hierarquia que a Spark UI mostra

- **Job**: criado por uma **ação** (`count`, `write`, `display`…).
- **Stage**: parte do job. Uma nova stage começa a cada **shuffle**.
- **Task**: o trabalho sobre **uma partição**. Uma stage com 200 partições tem 200 tasks.

Na aba de uma stage, a informação mais valiosa é a tabela de **estatísticas das tasks**: mínimo, mediana e máximo de duração, de dados lidos e de dados de shuffle. É aí que os problemas aparecem.

## Os quatro problemas clássicos

### 1. Data skew (dados desbalanceados)

**Sintoma:** a maioria das tasks termina em segundos e **uma** demora minutos. Na tabela de estatísticas, o **máximo é muito maior que a mediana**.

**Causa:** uma chave tem muito mais linhas que as outras. Num join por `id_cliente`, se 30% das vendas são de um cliente "consumidor final", todas essas linhas caem na mesma partição, e uma única task faz o trabalho de centenas. Chaves `NULL` costumam causar isso.

**Correções:** o **AQE** (ligado por padrão) detecta e divide partições enviesadas em joins; filtrar chaves nulas antes do join; usar broadcast se um lado for pequeno; em último caso, *salting* (acrescentar um sufixo aleatório à chave para espalhá-la).

### 2. Shuffle grande

**Sintoma:** os valores de *shuffle read/write* são enormes, às vezes maiores que os próprios dados de entrada.

**Causa:** joins e agregações movendo muitos dados pela rede.

**Correções:** **filtrar e selecionar colunas antes** do join (menos dados para mover); broadcast da tabela pequena; liquid clustering nas chaves de join.

### 3. Spill (derramamento para disco)

**Sintoma:** aparecem as métricas *Spill (memory)* e *Spill (disk)*.

**Causa:** uma partição não coube na memória do executor, e o Spark teve de gravar dados temporários no disco, o que é muito mais lento.

**Correções:** mais partições (cada uma menor); máquinas com mais memória; reduzir os dados antes da operação pesada.

### 4. Tasks minúsculas demais

**Sintoma:** milhares de tasks que duram milissegundos.

**Causa:** muitos arquivos pequenos, ou partições demais para pouco dado.

**Correções:** `OPTIMIZE` na tabela; deixar o AQE juntar partições pequenas.

### E o driver?

Se o erro é **falta de memória no driver** (*Driver OOM*), a causa quase sempre é trazer dados demais para ele: `collect()`, `toPandas()` ou um broadcast enorme.

## Resumo para consulta

| Sintoma | Causa provável | Correção |
|---|---|---|
| Uma task muito mais lenta (máx ≫ mediana) | **Data skew** | AQE, filtrar nulos, broadcast, salting |
| Shuffle read/write enorme | Joins e agregações amplos | Filtrar antes, broadcast, clustering |
| **Spill** em memória/disco | Partição grande demais | Mais partições, mais memória, menos dados |
| Muitas tasks minúsculas | Arquivos pequenos ou partições demais | OPTIMIZE, AQE |
| Driver OOM | `collect()`/`toPandas()` de muitos dados | Não trazer dados grandes ao driver |

## Na prática

Rode esta consulta, que faz um join e uma agregação:

```python
vendas = spark.table("samples.bakehouse.sales_transactions")
franquias = spark.table("samples.bakehouse.sales_franchises")

por_cidade = vendas.join(franquias, "franchiseID").groupBy("city").count()
por_cidade.explain()
display(por_cidade)
```

No plano, procure o tipo de join (`BroadcastHashJoin` ou `SortMergeJoin`) e os `Exchange` (cada um é um shuffle). Depois abra **Laboratório → Spark UI** e veja os jobs, stages e tasks que essa célula gerou.

> **Pegadinha de prova:** skew aparece como "quase todas as tasks rápidas e uma lenta" (máximo ≫ mediana). Spill = partição maior que a memória. O AQE já trata skew em joins e junta partições pequenas, e vem ligado por padrão.

# @lesson id=d6-otimizacao domain=6 title="Liquid Clustering, OPTIMIZE e Predictive Optimization"

A forma mais barata de acelerar uma consulta é **ler menos dados**. Esta lição explica como o Delta consegue pular arquivos inteiros e como organizar a tabela para que isso aconteça.

## Data skipping: pular arquivos sem abri-los

Lembra que o log do Delta registra cada arquivo? Junto com o caminho, ele guarda **estatísticas**: o valor mínimo e o máximo de cada coluna naquele arquivo. Numa consulta `WHERE franchiseID = 7`, o Spark olha as estatísticas e **nem abre** os arquivos cujo intervalo não inclui 7.

O detalhe é que isso só funciona bem se os dados estiverem **organizados**. Se cada arquivo tem franquias de 1 a 50 misturadas, todo arquivo "pode conter" o 7, e nada é pulado. Se os dados da franquia 7 estiverem juntos em poucos arquivos, quase tudo é pulado. Organizar a tabela pelas colunas que você filtra é o objetivo das técnicas abaixo.

## Liquid clustering (a recomendação atual)

**Liquid clustering** organiza os dados da tabela pelas colunas escolhidas, agrupando valores próximos nos mesmos arquivos:

```sql
CREATE OR REPLACE TABLE main.default.vendas_cluster CLUSTER BY (franchiseID, dateTime)
AS SELECT * FROM samples.bakehouse.sales_transactions;

OPTIMIZE main.default.vendas_cluster;

DESCRIBE DETAIL main.default.vendas_cluster
```

O `OPTIMIZE` é quem efetivamente reorganiza os arquivos. Em `DESCRIBE DETAIL`, veja a coluna `clusteringColumns`.

A grande vantagem sobre as técnicas antigas: dá para **mudar as chaves** quando o padrão de consulta muda, **sem reescrever a tabela**. Os dados novos passam a seguir as chaves novas:

```sql
ALTER TABLE main.default.vendas_cluster CLUSTER BY (product);
ALTER TABLE main.default.vendas_cluster CLUSTER BY AUTO
```

Com `CLUSTER BY AUTO`, o Databricks observa as consultas feitas na tabela e escolhe as chaves sozinho.

Como escolher as chaves manualmente: as colunas mais usadas em **filtros** (`WHERE`) e em **joins**. Até quatro colunas.

## Particionamento (a técnica antiga)

Antes, a solução era **particionar**: `PARTITIONED BY (data)` cria uma subpasta por valor (`data=2025-03-01/`, `data=2025-03-02/`…). Funciona bem só em casos específicos: tabelas muito grandes (na faixa de 1 TB ou mais) e colunas de **baixa cardinalidade** (poucos valores distintos, como data ou país).

O erro clássico é particionar por uma coluna com muitos valores, como `id_cliente`: milhões de pastas, cada uma com um arquivo minúsculo, e a tabela fica mais lenta do que sem partição nenhuma. E mudar a partição exige reescrever a tabela toda.

O **Z-ORDER** (`OPTIMIZE t ZORDER BY (col)`) era a forma antiga de co-localizar dados. Liquid clustering substitui os dois na maioria dos casos, e **não pode ser combinado** com `PARTITIONED BY` nem com `ZORDER` na mesma tabela.

## Predictive optimization: manutenção automática

Lembra do `OPTIMIZE` e do `VACUUM` do módulo 3? Alguém precisa rodá-los periodicamente. Com **predictive optimization**, o Databricks faz isso sozinho em **tabelas managed do Unity Catalog**: analisa o uso de cada tabela e roda `OPTIMIZE`, `VACUUM` e `ANALYZE` (coleta de estatísticas) quando vale a pena. Pode ser habilitado por conta, catálogo ou schema, e é a recomendação atual.

## Outros recursos que trabalham por você

- **Deletion vectors**: `DELETE` e `UPDATE` marcam linhas como apagadas em vez de reescrever arquivos inteiros (você viu no módulo 3).
- **Optimized writes** e **auto compaction**: na escrita, o Databricks já produz arquivos de tamanho adequado e compacta os pequenos depois.

## Na vida real

Uma tabela consultada sempre por data e loja, sem organização, lê tudo a cada consulta. Com liquid clustering por essas colunas, a mesma consulta pode ler uma pequena fração dos arquivos. Em entrevistas, explicar data skipping (estatísticas mínimo/máximo no log) e por que liquid clustering substituiu o particionamento mostra entendimento real de desempenho.

> **Pegadinha de prova:** tabela **managed** com predictive optimization dispensa agendar OPTIMIZE e VACUUM. Para trocar as chaves de liquid clustering, não é preciso recriar a tabela. Particionamento só para tabelas enormes e colunas de baixa cardinalidade. Liquid clustering não combina com `PARTITIONED BY` nem `ZORDER`.

# @lesson id=d6-falhas domain=6 title="Diagnosticando falhas: início, bibliotecas e memória"

Quando um job falha às 4h da manhã, a mensagem de erro é o seu ponto de partida. Esta lição organiza as falhas mais comuns em três famílias e mostra como raciocinar sobre cada uma.

## Como ler um erro do Spark

Erros do Spark são longos, com dezenas de linhas de *stack trace*. A regra de ouro: **leia de baixo para cima** e procure o `Caused by:` mais interno. As primeiras linhas costumam dizer só "o job falhou"; a causa real (um arquivo que não existe, uma coluna com nome errado, falta de memória) está no fim.

Pergunte também: **o erro é novo ou recorrente?** Se o job rodou bem por meses e falhou hoje, algo mudou: os dados, uma biblioteca, uma permissão, o volume.

## Família 1: o compute não liga

O job nem começa a processar.

- **Falta de capacidade ou de cota na nuvem**: o tipo de máquina pedido não está disponível na região, ou a conta atingiu o limite. Correção: outro tipo de instância ou zona, pools, ou serverless (que não depende da sua cota).
- **Init script com erro**: scripts que rodam ao ligar o cluster (para instalar algo, por exemplo). Se o script falha, o cluster não sobe. Veja os logs de init script do cluster.
- **Política de cluster**: a configuração pedida viola uma *cluster policy*. Ajuste a configuração ou peça a política certa ao administrador.

## Família 2: bibliotecas

- **`ModuleNotFoundError: No module named 'x'`**: a biblioteca não está instalada naquele ambiente. Instale com `%pip install pacote==versão` no topo do notebook, ou declare a dependência no ambiente da tarefa do job.
- **Conflito de versões**: duas bibliotecas exigindo versões diferentes da mesma dependência. Fixe versões explicitamente (`pandas==2.2.2`), em vez de deixar "a mais recente", que muda sem aviso.
- Depois de um `%pip install`, o Python **reinicia** (`dbutils.library.restartPython()`), e todas as variáveis da sessão se perdem. Por isso os `%pip` ficam na primeira célula.

## Família 3: memória

Aqui o conhecimento do módulo 1 sobre driver e executors decide tudo:

- **Driver OOM** (falta de memória no driver): algo trouxe dados demais para o driver. Suspeitos: `collect()`, `toPandas()`, um broadcast de tabela grande, ou exibir resultados enormes.
- **Executor OOM ou spill pesado**: partições grandes demais, skew, ou uma UDF que acumula dados em memória.
- **GC overhead limit exceeded**: o Java passa mais tempo limpando memória do que trabalhando. Normalmente, objetos demais; reduza os dados cedo e prefira funções nativas a UDFs.

O hábito que evita a maioria dos problemas de driver: trazer para o driver **só o que for pequeno**.

```python
from pyspark.sql import functions as F

df = spark.range(0, 1000).withColumn("x", F.col("id") * 2)
print(df.count())                 # o resultado é um número: seguro

amostra = df.limit(5).collect()   # limite antes de trazer para o driver
print(amostra)
```

`spark.range(0, 1000)` cria um DataFrame com uma coluna `id` de 0 a 999, útil para testes. Com 1 bilhão de linhas, o `count()` continuaria seguro, enquanto um `collect()` sem `limit` derrubaria o driver.

## Um roteiro de diagnóstico

1. O compute ligou? Se não, família 1.
2. O erro menciona módulo ou import? Família 2.
3. O erro menciona memória, OOM ou GC? Família 3. Descubra se é driver ou executor.
4. Nenhum dos três? Leia o `Caused by:` mais interno: costuma ser dado inesperado (coluna nova, arquivo vazio, tipo errado) ou permissão.
5. Corrigiu? Use **repair run** (módulo 4) em vez de rodar o job inteiro.

> **Pegadinha de prova:** `collect()` e `toPandas()` em dados grandes causam Driver OOM. Depois de `%pip install` o Python reinicia e as variáveis se perdem. Falha ao iniciar cluster: verifique cotas, tipo de instância, init scripts e políticas.

# @lesson id=d7-tabelas domain=7 title="Tabelas managed x external, volumes e locations"

O último módulo trata de **governança**: onde os dados moram, quem pode acessá-los e como proteger informações sensíveis. Na prática do mercado, é o tema que mais preocupa empresas (vazamento de dados pessoais gera multas pela LGPD), e por isso quem domina Unity Catalog se destaca.

## A pergunta de fundo: quem é dono dos arquivos?

Toda tabela tem duas partes: os **metadados** (nome, schema, permissões, guardados no Unity Catalog) e os **dados** (arquivos no armazenamento em nuvem). A diferença entre tabela managed e external é **quem cuida dos arquivos**.

- **Managed**: o Unity Catalog decide onde os arquivos ficam e cuida do ciclo de vida deles. Você só pensa na tabela.
- **External**: você aponta um caminho (`LOCATION`) no armazenamento da empresa. O UC governa o acesso, mas os arquivos são "seus".

| | **Managed** | **External** |
|---|---|---|
| Onde ficam os dados | No armazenamento gerenciado do UC (definido no metastore, catálogo ou schema) | No `LOCATION` que você informa |
| `DROP TABLE` | Apaga metadados **e** dados (recuperável por 7 dias com `UNDROP`) | Apaga só os metadados; os arquivos **ficam** |
| Recursos automáticos | Predictive optimization e outros ganhos de desempenho | Menos automação |
| Formatos | Delta (ou Iceberg) | Delta, CSV, JSON, Parquet e outros |

A recomendação atual é **usar managed por padrão**. External faz sentido quando outros sistemas, fora do Databricks, precisam ler ou escrever os mesmos arquivos naquele caminho, ou quando os dados já existem num lugar que não pode mudar.

```sql
CREATE TABLE IF NOT EXISTS main.default.gerenciada (id INT, nome STRING);

CREATE TABLE IF NOT EXISTS main.default.externa (id INT, nome STRING)
LOCATION 's3://empresa-datalake/externo/tabela_externa';

DESCRIBE EXTENDED main.default.externa
```

Em `DESCRIBE EXTENDED`, procure as linhas `Type` (MANAGED ou EXTERNAL) e `Location`.

O comportamento do `DROP` é o que a prova mais cobra. Veja a rede de segurança das tabelas managed:

```sql
DROP TABLE main.default.gerenciada;
UNDROP TABLE main.default.gerenciada;
SHOW TABLES IN main.default
```

## Como o Databricks acessa o armazenamento da empresa

O Databricks precisa de permissão para ler e escrever no S3, ADLS ou GCS da empresa. Isso é configurado em duas camadas:

- **Storage credential**: uma identidade da nuvem (uma *IAM role* na AWS, uma *managed identity* no Azure) com acesso ao armazenamento. Fica guardada no UC; ninguém vê a senha ou chave.
- **External location**: a combinação de **um caminho** + **uma storage credential**. É sobre ela que se concedem privilégios: `READ FILES`, `WRITE FILES`, `CREATE EXTERNAL TABLE`.

Assim, um usuário pode criar uma tabela external em `s3://empresa-datalake/vendas/` só se tiver privilégio naquela external location, sem nunca ter acesso direto às credenciais da nuvem.

## Volumes: governança para arquivos

Tabelas governam dados tabulares. E os arquivos que não são tabela, como CSVs brutos, imagens, PDFs ou modelos? Para eles existem os **volumes** (você usa um desde o módulo 2):

- **Managed volume**: `CREATE VOLUME main.default.raw`. O UC escolhe onde guardar.
- **External volume**: `CREATE EXTERNAL VOLUME ... LOCATION '...'`, apontando para um caminho existente.
- Privilégios: `READ VOLUME` e `WRITE VOLUME`.
- Caminho: `/Volumes/catalogo/schema/volume/...`.

```sql
CREATE VOLUME IF NOT EXISTS main.default.landing;
SHOW VOLUMES IN main.default
```

## Na vida real

Um incidente clássico: alguém roda `DROP TABLE` numa tabela external pensando que apagaria os dados, mas os arquivos continuam lá ocupando espaço; ou, pior, roda `DROP` numa managed achando que os arquivos ficariam. Saber a diferença, e que `UNDROP` salva managed por 7 dias, evita sustos.

> **Pegadinha de prova:** `DROP` em managed apaga os dados (com `UNDROP` por 7 dias); em external apaga só os metadados. External location = caminho + storage credential. Volumes governam arquivos não tabulares.

# @lesson id=d7-privilegios domain=7 title="GRANT, REVOKE, herança e DENY"

Controle de acesso responde à pergunta "quem pode fazer o quê, em qual objeto?". No Unity Catalog, isso é feito com comandos SQL simples. O que exige atenção é a **herança** e a necessidade de "abrir as portas" em cada nível.

## O modelo: tudo fechado por padrão

No Unity Catalog, um usuário **não pode nada** até receber permissão. Você concede privilégios com `GRANT` e retira com `REVOKE`. Privilégios são dados preferencialmente a **grupos** (como `analistas`), não a pessoas: quando alguém entra no time, basta colocá-lo no grupo.

## As três portas

Para ler uma tabela, o usuário precisa passar por três níveis, como entrar num prédio, num andar e numa sala:

1. **`USE CATALOG`** no catálogo (entrar no prédio);
2. **`USE SCHEMA`** no schema (chegar ao andar);
3. **`SELECT`** na tabela (abrir a sala).

Ter `SELECT` na tabela **sem** `USE CATALOG` e `USE SCHEMA` não adianta: a pessoa tem a chave da sala, mas não entra no prédio.

```sql
GRANT USE CATALOG ON CATALOG main TO analistas;
GRANT USE SCHEMA ON SCHEMA main.default TO analistas;
GRANT SELECT ON TABLE main.default.clientes_bronze TO analistas;
SHOW GRANTS ON TABLE main.default.clientes_bronze
```

(Se a tabela não existir, rode antes a lição "CTAS e COPY INTO", que cria `main.default.clientes_bronze`.)

Teste como outra pessoa. `lab.como` é um utilitário deste simulador que troca o usuário atual (o seletor de usuário do notebook faz o mesmo). A Ana é do grupo `analistas`:

```python
lab.como("ana")
try:
    display(spark.table("main.default.clientes_bronze").limit(3))
finally:
    lab.como("igor")
```

E para retirar o acesso:

```sql
REVOKE SELECT ON TABLE main.default.clientes_bronze FROM analistas
```

## Herança: conceder em cima vale para baixo

Privilégios **descem** pela hierarquia: catálogo → schema → objeto. `GRANT SELECT ON SCHEMA main.default TO analistas` dá `SELECT` em **todas** as tabelas do schema, **inclusive as que forem criadas depois**. No catálogo, vale para todos os schemas.

Isso é poderoso e perigoso. Bom para "o time de BI pode ler tudo da gold". Perigoso se alguém conceder `SELECT` no catálogo inteiro e, meses depois, uma tabela de salários for criada ali.

## Privilégios que você precisa conhecer

| Privilégio | Permite |
|---|---|
| `USE CATALOG` / `USE SCHEMA` | Acessar o que está dentro (pré-requisito) |
| `SELECT` | Ler tabelas e views |
| `MODIFY` | Inserir, alterar e apagar dados |
| `CREATE TABLE` / `CREATE SCHEMA` | Criar objetos |
| `READ VOLUME` / `WRITE VOLUME` | Ler e escrever arquivos em volumes |
| `EXECUTE` | Usar funções |
| `BROWSE` | Ver que o objeto existe (metadados), sem ler os dados |
| `MANAGE` | Gerenciar permissões do objeto sem ser dono |
| `ALL PRIVILEGES` | Todos os acima |

O **owner** (dono) do objeto, normalmente quem o criou, tem todos os privilégios e pode conceder a outros. Em produção, o dono costuma ser um grupo ou um service principal, não uma pessoa.

## E o DENY?

Quem vem de SQL Server ou do Hive pode procurar um "negar explicitamente". **O Unity Catalog não tem DENY.** Como tudo é negado por padrão, não há o que negar: você simplesmente não concede, ou revoga. O DENY existia só nas *table ACLs* legadas do Hive metastore. Veja o que acontece:

```sql
DENY SELECT ON TABLE main.default.clientes_bronze TO analistas
```

Para esconder **parte** de uma tabela (algumas linhas ou colunas) de quem tem acesso a ela, a ferramenta certa é a da próxima lição.

> **Pegadinha de prova:** ler uma tabela exige `USE CATALOG` + `USE SCHEMA` + `SELECT`. `SELECT` concedido no catálogo vale para todas as tabelas, atuais e futuras. Não existe DENY no Unity Catalog.

# @lesson id=d7-rls domain=7 title="Row filters, column masks e views dinâmicas"

Com `GRANT`, a decisão é tudo ou nada: ou a pessoa lê a tabela inteira, ou não lê. Mas o mundo real pede mais nuance: "o gerente de São Paulo vê só os clientes de SP" e "o analista vê a tabela, mas o e-mail aparece mascarado". Para isso existem **row filters** (filtros de linha) e **column masks** (máscaras de coluna).

## Como funcionam

Os dois usam **funções SQL** que você cria, e que o Databricks aplica **automaticamente** em toda consulta à tabela, seja de quem for, por qualquer ferramenta:

- **Row filter**: uma função que recebe valores de colunas e devolve `TRUE` (a linha aparece) ou `FALSE` (a linha some) para quem está consultando.
- **Column mask**: uma função que recebe o valor da coluna e devolve o valor real ou uma versão mascarada.

Dentro dessas funções, `is_account_group_member('grupo')` pergunta "quem está consultando pertence a este grupo?". É isso que permite respostas diferentes para pessoas diferentes.

## Um exemplo completo

Objetivo: administradores veem tudo; os demais veem só clientes de SP e com o e-mail mascarado.

```sql
CREATE OR REPLACE TABLE main.default.clientes_rls AS
SELECT * FROM read_files('/Volumes/main/default/raw/clientes/clientes.csv', format => 'csv', header => true);

-- 1. Filtro de linha: admins veem tudo; os demais, só SP
CREATE OR REPLACE FUNCTION main.default.filtro_uf(uf STRING) RETURNS BOOLEAN
RETURN is_account_group_member('admins') OR uf = 'SP';

ALTER TABLE main.default.clientes_rls SET ROW FILTER main.default.filtro_uf ON (uf);

-- 2. Máscara de coluna: admins veem o e-mail; os demais, só o domínio
CREATE OR REPLACE FUNCTION main.default.mascara_email(email STRING) RETURNS STRING
RETURN CASE WHEN is_account_group_member('admins') THEN email
            ELSE concat('***@', split(email, '@')[1]) END;

ALTER TABLE main.default.clientes_rls ALTER COLUMN email SET MASK main.default.mascara_email;

-- 3. Acesso à tabela para o grupo de analistas
GRANT SELECT ON TABLE main.default.clientes_rls TO analistas;
GRANT USE SCHEMA ON SCHEMA main.default TO analistas
```

Repare no `ON (uf)`: ele diz qual coluna da tabela é passada para a função de filtro. Agora compare o que cada pessoa vê:

```python
for usuario in ["igor", "ana"]:
    lab.como(usuario)
    print(usuario, "vê", spark.table("main.default.clientes_rls").count(), "linhas")
    display(spark.table("main.default.clientes_rls").select("nome", "email", "uf").limit(3))
lab.como("igor")
```

O Igor (admin) vê todas as linhas e os e-mails completos. A Ana (analista) vê só SP, com `***@exemplo.com`. A tabela é **a mesma**; a proteção está nela e vale em qualquer lugar: notebook, SQL Warehouse, Power BI.

## Views dinâmicas: a alternativa

Antes dos row filters, a forma de fazer isso era uma **view dinâmica**: uma view cujo resultado depende de quem consulta:

```sql
CREATE OR REPLACE VIEW main.default.v_clientes_seguro AS
SELECT nome, uf,
       CASE WHEN is_account_group_member('admins') THEN email ELSE 'REDACTED' END AS email
FROM main.default.clientes_rls
WHERE is_account_group_member('admins') OR uf = 'SP'
```

Funciona, mas com uma desvantagem: a proteção está **na view**, não na tabela. Quem tiver acesso direto à tabela de baixo contorna a regra. Por isso você dá acesso só à view. Com row filters e masks, a proteção acompanha a própria tabela.

## Funções de identidade

| Função | Retorna |
|---|---|
| `current_user()` | O e-mail de quem está consultando |
| `is_account_group_member('g')` | Se a pessoa está no grupo `g` da **conta** (recomendado) |
| `is_member('g')` | Se está no grupo `g` do **workspace** (legado) |

## Na vida real

Dados pessoais (CPF, e-mail, telefone) são protegidos pela **LGPD**, e expor isso a quem não precisa é infração. Mascarar colunas sensíveis para a maioria dos usuários é uma das primeiras tarefas de governança em qualquer empresa que adota o Unity Catalog.

> **Pegadinha de prova:** row filter devolve BOOLEAN; column mask devolve o valor (real ou mascarado). Ambos são funções SQL aplicadas com `ALTER TABLE`. Prefira `is_account_group_member` a `is_member`. View dinâmica protege só quem acessa pela view.

# @lesson id=d7-abac domain=7 title="ABAC: tags governadas e políticas"

A lição anterior protegeu **uma** coluna de **uma** tabela. Agora imagine uma empresa com 3.000 tabelas e e-mails espalhados por 200 delas. Aplicar máscara uma a uma não escala, e basta esquecer uma tabela nova para vazar dados. O **ABAC** resolve isso.

## A ideia: proteger por característica, não por nome

**ABAC** significa *Attribute-Based Access Control*, controle de acesso baseado em atributos. Em vez de dizer "mascare a coluna `email` da tabela `clientes`", você diz:

> "Mascare **toda coluna marcada como e-mail pessoal**, em qualquer tabela deste schema, para todos, exceto administradores."

Funciona em duas etapas:

1. **Classificar**: marcar colunas e tabelas com **tags governadas** (etiquetas controladas, como `pii = email`). Só quem tem permissão pode aplicar essas tags, e os valores possíveis são definidos com antecedência.
2. **Proteger**: criar uma **política** no catálogo ou schema que diz o que fazer com tudo o que tiver aquela tag.

```sql
ALTER TABLE main.default.clientes_rls ALTER COLUMN email SET TAGS ('pii' = 'email');
SHOW TABLES IN main.default
```

A política (sintaxe para referência):

```sql norun
CREATE POLICY mascarar_pii
ON SCHEMA main.default
COMMENT 'Mascara e-mails para quem não é admin'
COLUMN MASK main.default.mascara_email
TO `account users` EXCEPT admins
FOR TABLES
MATCH COLUMNS has_tag_value('pii', 'email') AS col
ON COLUMN col;
```

Leia por partes: no schema `main.default`, aplique a máscara `mascara_email` para todos os usuários da conta, exceto `admins`, em toda coluna cuja tag `pii` tenha valor `email`.

## Por que isso é melhor

- **Escala**: uma política protege centenas de tabelas.
- **Proteção automática para o futuro**: uma tabela nova, com a coluna marcada, já nasce protegida. Ninguém precisa lembrar.
- **Herança**: políticas definidas no catálogo valem para todos os schemas e tabelas abaixo.
- **Separação de papéis**: o time de governança define as políticas; os engenheiros só precisam marcar as colunas corretamente. A classificação pode até ser sugerida automaticamente pelo Databricks.

## O resto da governança no Unity Catalog

Para fechar o curso, os outros pilares que aparecem na prova:

- **Lineage (linhagem)**: o UC registra automaticamente de onde cada tabela e **cada coluna** veio. Se uma coluna da gold estiver errada, você segue a linhagem até a origem. Se for mudar uma tabela da bronze, vê tudo o que será afetado.
- **Audit logs**: todo acesso fica registrado em `system.access.audit`. "Quem consultou a tabela de salários este mês?" tem resposta.
- **Delta Sharing**: compartilhar dados com **outras organizações** (um parceiro, um fornecedor) sem copiá-los, por um protocolo aberto. O parceiro lê os dados direto, mesmo sem usar Databricks, e você revoga quando quiser.

## Na vida real

Empresas grandes estão migrando de proteções tabela a tabela para ABAC, porque é a única forma de manter a conformidade com a LGPD em escala. Entender tags governadas e políticas é um diferencial em vagas de engenharia de dados em bancos, varejo e saúde.

> **Pegadinha de prova:** ABAC usa **tags governadas** + **políticas** no catálogo ou schema. Tabelas novas com a tag ficam protegidas automaticamente. Lineage é automática, por tabela e por coluna. Delta Sharing compartilha sem copiar.
