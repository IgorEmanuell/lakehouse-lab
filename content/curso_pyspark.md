# @module n=1 title="Fundamentos: como o Spark pensa" goal="Driver, executores e partições, avaliação preguiçosa, DataFrames, schemas e expressões de coluna."

PySpark é a API Python do Apache Spark, o motor que o Databricks usa para processar dados em paralelo, de megabytes a petabytes. Este curso vai do primeiro DataFrame até streaming, desempenho e testes, sempre explicando **o que o Spark faz por dentro**: é isso que diferencia quem escreve PySpark que funciona de quem escreve PySpark que escala.

Os exemplos usam as tabelas da padaria em `samples.padaria` e arquivos em `/Volumes/main/default/raw`. As células de uma mesma lição compartilham variáveis, então rode na ordem.

# @lesson id=py-1-1 mod=1 title="Como o Spark funciona: driver, executores, partições e avaliação preguiçosa"

## O problema que o Spark resolve

Um computador lê talvez algumas centenas de MB por segundo do disco. Uma tabela de 10 TB levaria horas só para ser lida. O Spark divide os dados em pedaços (**partições**) e processa os pedaços **ao mesmo tempo**, em várias máquinas. Cem máquinas, cem vezes mais rápido, desde que o trabalho possa ser dividido.

## As peças de um cluster

- **Driver**: o processo onde o seu código Python roda. Ele não processa os dados: monta o plano, divide em tarefas e coordena.
- **Executores**: processos nas máquinas de trabalho. Cada um recebe tarefas e processa partições.
- **Partição**: um pedaço dos dados. **Uma tarefa processa uma partição.** O número de partições define quanto paralelismo existe.

No Databricks, o `spark` (a **SparkSession**) já vem pronto em todo notebook. Com *serverless compute*, você nem escolhe máquinas: o Databricks dimensiona sozinho.

```python
print(spark.version)
df = spark.table("samples.padaria.vendas")
print(type(df))
print("partições:", df.rdd.getNumPartitions())
```

> **Spark Connect:** no Databricks atual (serverless e clusters compartilhados), o notebook fala com o Spark pelo **Spark Connect**: seu Python é um cliente leve e o processamento acontece no servidor. Na prática, quase nada muda, mas algumas APIs antigas de baixo nível (`sparkContext`, RDD) não estão disponíveis nesses ambientes. Escreva com a API de DataFrame.

## Transformações e ações

Esse é o conceito mais importante do curso.

- **Transformação**: descreve um novo DataFrame a partir de outro (`select`, `filter`, `groupBy`, `join`…). **Não processa nada.** Só anota no plano.
- **Ação**: pede um resultado (`count`, `show`, `display`, `collect`, `write`…). **Dispara** o processamento de todo o plano até ali.

```python
from pyspark.sql import functions as F

caras = df.filter(F.col("valor_total") > 100)          # transformação: instantânea
resumo = caras.groupBy("produto").count()             # transformação: instantânea
print("até aqui, nenhum dado foi lido")
resumo.show(5)                                        # ação: agora tudo roda
```

Isso se chama **avaliação preguiçosa** (*lazy evaluation*). A vantagem: como o Spark vê o plano inteiro antes de rodar, ele pode otimizar. Se você filtra depois de selecionar, ele filtra antes; se você só usa 3 colunas, ele só lê 3 colunas.

```python
resumo.explain()
```

## Jobs, stages e tasks

Cada **ação** gera um **job**. O job é dividido em **stages** nos pontos onde os dados precisam ser redistribuídos entre máquinas (**shuffle**: `groupBy`, `join`, `distinct`…). Cada stage tem uma **task** por partição.

```text
ação count()  ->  1 job
  stage 1: ler + filtrar (uma task por partição de entrada)
  --- shuffle (reagrupa pela chave do groupBy) ---
  stage 2: agregar (uma task por partição do shuffle)
```

Na Spark UI (no Databricks, no menu do cluster ou no link que aparece embaixo da célula) você vê exatamente isso. No Laboratório deste app há uma Spark UI simulada.

## A armadilha da ação repetida

Como cada ação reexecuta o plano desde a leitura, isto lê a tabela **três vezes**:

```python
caras = df.filter(F.col("valor_total") > 100)
print(caras.count())
print(caras.select("produto").distinct().count())
caras.show(2)
```

Com dados pequenos, tanto faz. Com uma tabela de 1 TB, são três leituras de 1 TB. O módulo 7 mostra quando usar `cache()` e quando gravar um resultado intermediário.

## Na vida real

- O código Python "comum" (loops, `if`, variáveis) roda **só no driver**. Só o que passa pela API de DataFrame roda distribuído. Um `for` sobre linhas de um DataFrame (`for r in df.collect()`) traz tudo para o driver e perde o paralelismo.
- Erros "lazy" aparecem longe da causa: um nome de coluna errado no `filter` pode só estourar na ação, linhas depois. Leia a pilha de erro até achar a linha da transformação.

> **Pegadinha:** `df.filter(...)` não altera `df`. DataFrames são **imutáveis**: cada transformação devolve um DataFrame novo. Se você não guardar o resultado numa variável, ele se perde.

# @lesson id=py-1-2 mod=1 title="Criar DataFrames e definir schemas"

## O que é um DataFrame

Uma tabela distribuída: linhas, colunas com nome e um **schema** (o tipo de cada coluna). Diferente do pandas, ele não está na memória do seu computador: está espalhado em partições no cluster, e só existe de fato quando uma ação o materializa.

## A partir de uma tabela ou de SQL

```python
vendas = spark.table("samples.padaria.vendas")
lojas = spark.sql("SELECT id_franquia, nome, cidade FROM samples.padaria.franquias")
vendas.printSchema()
```

## A partir de dados em Python

Para testes, exemplos e tabelas pequenas de referência, use `createDataFrame`:

```python
dados = [(1, "Ana", 30.5), (2, "Bruno", None), (3, "Caio", 12.0)]
clientes = spark.createDataFrame(dados, ["id", "nome", "saldo"])
clientes.printSchema()
clientes.show()
```

Sem schema explícito, o Spark **infere** os tipos olhando os valores: inteiros viram `long` (bigint) e decimais viram `double`. Para controlar os tipos, passe um schema.

## Schemas explícitos

Há duas formas. A **string DDL**, curta e legível:

```python
schema = "id INT, nome STRING, saldo DOUBLE"
clientes = spark.createDataFrame(dados, schema)
clientes.printSchema()
```

E o **StructType**, mais verboso, mas que permite controlar se a coluna aceita nulo e montar schemas por código:

```python
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

schema = StructType([
    StructField("id", IntegerType(), nullable=False),
    StructField("nome", StringType()),
    StructField("saldo", DoubleType()),
])
clientes = spark.createDataFrame(dados, schema)
print(clientes.schema)
print(clientes.schema.simpleString())
```

Em produção, **defina o schema** sempre que ler dados externos (CSV, JSON): inferir exige ler os dados uma vez a mais e pode errar o tipo (um CEP `01310` vira o número `1310`).

## Row, dicionários e range

```python
from pyspark.sql import Row

a = spark.createDataFrame([Row(produto="Baguete", preco=8.0), Row(produto="Café", preco=39.9)])
b = spark.createDataFrame([{"produto": "Croissant", "preco": 9.5}])
c = spark.range(5)              # coluna id de 0 a 4: ótimo para gerar dados de teste
a.show(); b.show(); c.show()
```

## Olhar o DataFrame

```python
print(vendas.columns)           # lista de nomes
print(vendas.dtypes[:3])        # lista de (nome, tipo)
print(vendas.count())           # ação: conta linhas
vendas.show(3, truncate=False)  # ação: imprime
display(vendas.limit(5))        # Databricks: tabela interativa
```

`first()`, `head(n)` e `take(n)` trazem linhas como objetos `Row` para o Python:

```python
linha = vendas.first()
print(linha)
print(linha["produto"], linha.valor_total)
print(linha.asDict()["forma_pagamento"])
```

## Na vida real

- `collect()` traz **todas** as linhas para o driver. Numa tabela grande, derruba o driver por falta de memória (`OutOfMemoryError`). Use `limit()` antes, ou agregue até ficar pequeno.
- `toPandas()` também traz tudo para o driver. Ótimo para um resultado agregado pequeno virar gráfico; perigoso em dado bruto.

> **Pegadinha:** `df.count()` numa tabela Delta pode ser instantâneo (o Delta guarda a contagem no log), mas depois de um `filter` ele precisa ler os dados. Não use "o count foi rápido" como medida de quanto custa a consulta.

# @lesson id=py-1-3 mod=1 title="Colunas e expressões: col, lit, when, cast e expr"

Quase tudo em PySpark é construir **expressões de coluna**: objetos que descrevem um cálculo, que o Spark executa depois, em paralelo.

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
```

Convenção: importe o módulo como `F`. Ele tem centenas de funções, e várias têm nomes iguais a funções do Python (`sum`, `max`, `round`, `filter`). Com `F.` você nunca chama a errada.

## Referenciar colunas

### `F.col("nome")`

**Para que serve:** criar uma expressão que aponta para uma coluna.

**Como funciona:** não lê nada; é só uma referência que o Spark resolve contra o schema do DataFrame onde for usada.

```python
c = F.col("valor_total")
print(c)                       # é uma expressão, não um valor
vendas.select("produto", c, vendas.quantidade, vendas["preco_unitario"]).show(3)
```

Quatro jeitos de apontar uma coluna: `"nome"` (string), `F.col("nome")`, `df.nome` e `df["nome"]`. Prefira `F.col`: funciona em qualquer DataFrame (não depende da variável `df`) e com nomes que têm espaço ou ponto.

## Operadores

Colunas aceitam operadores aritméticos e de comparação, e o resultado é outra coluna:

```python
vendas.select(
    "produto",
    (F.col("quantidade") * F.col("preco_unitario")).alias("bruto"),
    (F.col("valor_total") > 100).alias("venda_alta"),
).show(4)
```

Para combinar condições, use `&` (e), `|` (ou) e `~` (não), **sempre com parênteses** em volta de cada condição. `and`, `or` e `not` do Python não funcionam com colunas.

```python
vendas.filter((F.col("forma_pagamento") == "pix") & ~(F.col("quantidade") < 5)).select("produto", "quantidade").show(3)
```

Sem os parênteses, `F.col("a") == 1 & F.col("b") == 2` é lido pelo Python como `F.col("a") == (1 & F.col("b")) == 2`, e dá erro.

## Valores constantes: `F.lit`

```python
vendas.select("produto", F.lit("padaria").alias("origem"), F.lit(1).alias("um")).show(2)
```

Quando você soma uma coluna com um número (`F.col("x") + 1`), o Spark aplica `lit` por você. `lit` é necessário quando a constante é a coluna inteira.

## Condicional: `F.when(...).otherwise(...)`

O `CASE WHEN` do PySpark:

```python
faixa = (F.when(F.col("valor_total") >= 150, "alto")
          .when(F.col("valor_total") >= 50, "médio")
          .otherwise("baixo"))
vendas.select("valor_total", faixa.alias("faixa")).show(5)
```

Sem `otherwise`, o que não casar vira `NULL`.

## Converter tipo: `cast`

```python
vendas.select(
    F.col("data_hora").cast("date").alias("dia"),
    F.col("quantidade").cast("string").alias("qtd_texto"),
    F.col("valor_total").cast("decimal(10,2)").alias("valor"),
).printSchema()
```

## SQL dentro do PySpark: `F.expr` e `selectExpr`

Qualquer expressão SQL pode virar coluna. Útil quando a forma SQL é mais curta:

```python
vendas.select(
    "produto",
    F.expr("CASE WHEN quantidade >= 5 THEN 'atacado' ELSE 'varejo' END AS tipo"),
).show(3)

vendas.selectExpr("produto", "valor_total * 0.9 AS com_desconto", "upper(forma_pagamento) AS pagamento").show(3)
```

PySpark e SQL geram **o mesmo plano**. Escolha pela legibilidade, e não pelo desempenho.

## Juntando as peças

```python
resultado = (vendas
    .select(
        F.col("id_transacao").alias("id"),
        F.col("data_hora").cast("date").alias("dia"),
        F.initcap("produto").alias("produto"),
        (F.col("quantidade") * F.col("preco_unitario")).alias("bruto"),
        F.when(F.col("forma_pagamento") == "pix", F.lit("instantâneo")).otherwise(F.col("forma_pagamento")).alias("pagamento"),
    )
    .filter((F.col("bruto") >= 50) & F.col("dia").isNotNull())
)
resultado.show(5)
```

Repare no estilo: a cadeia entre parênteses, um método por linha. É o padrão em times de dados, porque fica legível e o diff no Git mostra exatamente a linha que mudou.

## Na vida real

- `from pyspark.sql.functions import *` sobrescreve `sum`, `max`, `min`, `round`, `filter` e `abs` do Python. Bugs assim são difíceis de achar. Use sempre `F.`.
- Nomes de coluna com ponto (`cliente.nome`) são interpretados como campo de struct. Para uma coluna cujo nome tem ponto de verdade, use crase: ``F.col("`cliente.nome`")``.

> **Pegadinha:** `F.col("x") == None` não funciona como teste de nulo (dá sempre nulo, como no SQL). Use `F.col("x").isNull()` ou `.isNotNull()`.

# @module n=2 title="Transformar dados" goal="select, withColumn, filter, ordenação, duplicatas, nulos, textos, datas, leitura e escrita de arquivos e tabelas."

O dia a dia do engenheiro de dados: ler, limpar, padronizar e gravar. Este módulo cobre os comandos que aparecem em praticamente todo notebook de produção.

# @lesson id=py-2-1 mod=2 title="Selecionar, criar, renomear e filtrar"

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
```

## Colunas

### `select` e `drop`

`select` escolhe (e pode calcular) colunas; `drop` remove as que você não quer.

```python
v = vendas.select("id_transacao", "produto", "quantidade", "valor_total")
print(v.columns)
print(vendas.drop("cardNumber", "id_cliente").columns)
```

Truque útil: selecionar por padrão usando o Python para montar a lista.

```python
ids = [c for c in vendas.columns if c.endswith("ID")]
vendas.select(*ids).show(2)
```

### `withColumn` e `withColumns`

Cria uma coluna (ou substitui, se o nome já existir) e mantém todas as outras.

```python
v2 = (vendas
      .withColumn("dia", F.to_date("data_hora"))
      .withColumn("valor_total", F.round("valor_total", 1)))      # substitui a existente
v2.select("dia", "valor_total").show(2)

v3 = vendas.withColumns({
    "bruto": F.col("quantidade") * F.col("preco_unitario"),
    "desconto": F.col("quantidade") * F.col("preco_unitario") - F.col("valor_total"),
})
v3.select("bruto", "desconto").show(2)
```

> **Desempenho:** cada `withColumn` acrescenta um passo ao plano lógico. Dezenas de `withColumn` em loop deixam o plano gigante e a análise lenta. Para muitas colunas, use **um** `select` ou `withColumns`.

### Renomear

```python
vendas.withColumnRenamed("valor_total", "valor").select("valor").show(2)
vendas.withColumnsRenamed({"produto": "item", "quantidade": "qtd"}).select("item", "qtd").show(2)
```

Para padronizar todos os nomes de uma vez, `toDF` recebe a lista nova. Um caso comum: dados de um sistema com nomes em `camelCase` (como o dataset original em inglês do Databricks) que você quer em `snake_case`:

```python
import re
origem = spark.createDataFrame([(1, 9.9, "pix")], "transactionID INT, totalPrice DOUBLE, paymentMethod STRING")
snake = [re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", c).lower() for c in origem.columns]
origem.toDF(*snake).printSchema()
```

## Linhas

### `filter` / `where`

São sinônimos. Recebem uma expressão de coluna **ou** uma string SQL:

```python
vendas.filter(F.col("forma_pagamento").isin("pix", "cartao")).count()
```

```python
vendas.where("quantidade >= 5 AND produto LIKE 'B%'").select("produto", "quantidade").show(3)
```

Outros testes comuns: `.between(a, b)`, `.like("%x%")`, `.rlike("regex")`, `.startswith("x")`, `.contains("x")`, `.isNull()`.

### Ordenar e limitar

```python
(vendas
 .orderBy(F.col("valor_total").desc(), F.col("id_transacao"))
 .select("id_transacao", "produto", "valor_total")
 .limit(3)
 .show())
```

`F.desc_nulls_last("col")` e `F.asc_nulls_first("col")` controlam onde ficam os nulos.

### Duplicatas

```python
print(vendas.select("produto").distinct().count())
print(vendas.dropDuplicates(["produto", "forma_pagamento"]).count())
```

`distinct()` considera todas as colunas. `dropDuplicates([cols])` considera só as indicadas e mantém **uma linha qualquer** de cada grupo. Se você precisa escolher **qual** (a mais recente), use uma janela (módulo 3).

## Juntando as peças

```python
silver = (vendas
    .filter(F.col("valor_total") > 0)
    .dropDuplicates(["id_transacao"])
    .withColumns({
        "dia": F.to_date("data_hora"),
        "valor": F.col("valor_total").cast("decimal(10,2)"),
    })
    .withColumnRenamed("forma_pagamento", "pagamento")
    .select("id_transacao", "dia", "produto", "pagamento", "quantidade", "valor")
)
silver.show(5)
```

## Na vida real

- O `dropDuplicates` pela chave natural é o primeiro passo de toda camada silver: fontes reenviam dados.
- Em código de produção, prefira `select` com a lista final de colunas no fim da transformação: o schema da tabela fica explícito no código.

> **Pegadinha:** `df.filter("valor > 100")` com uma coluna que não existe só falha quando o Spark analisa o plano. E `F.col("Valor")` funciona para uma coluna `valor`: o Spark não diferencia maiúsculas por padrão (`spark.sql.caseSensitive = false`).

# @lesson id=py-2-2 mod=2 title="Nulos, textos e datas"

```python
from pyspark.sql import functions as F
clientes = spark.createDataFrame(
    [(1, "  ana LIMA ", "ana@x.com", "2025-01-05", None),
     (2, "Bruno", None, "05/01/2025", 120.0),
     (3, None, "caio@x.com", None, 80.0)],
    "id INT, nome STRING, email STRING, cadastro STRING, saldo DOUBLE")
clientes.show()
```

## Tratar nulos

```python
clientes.select(
    "id",
    F.coalesce("nome", F.lit("sem nome")).alias("nome"),
    F.col("email").isNull().alias("sem_email"),
    F.when(F.col("saldo").isNull(), 0).otherwise(F.col("saldo")).alias("saldo"),
).show()
```

O atalho `na` trata vários de uma vez:

```python
clientes.na.fill({"nome": "sem nome", "saldo": 0}).show()
clientes.na.drop(subset=["email"]).show()
```

- `fillna`/`na.fill` com um dicionário preenche por coluna (o tipo do valor precisa casar com o da coluna).
- `dropna`/`na.drop(how="any" | "all", subset=[...])` remove linhas com nulos.

## Textos

As mesmas funções do SQL, com `F.`:

```python
clientes.select(
    F.initcap(F.trim("nome")).alias("nome"),
    F.lower("email").alias("email"),
    F.split("email", "@").getItem(1).alias("dominio"),
    F.length(F.trim("nome")).alias("tamanho"),
    F.concat_ws(" - ", "id", "nome").alias("rotulo"),
    F.regexp_replace("nome", r"\s+", " ").alias("espacos"),
).show()
```

Em Python, use **raw strings** (`r"\s+"`) para regex: a barra invertida passa intacta, sem precisar dobrar como no SQL.

## Datas: o problema dos formatos misturados

A coluna `cadastro` tem dois formatos. `to_date` com um formato devolve `NULL` quando o texto não casa, e isso permite tentar vários em sequência:

```python
clientes.select(
    "cadastro",
    F.coalesce(
        F.to_date("cadastro", "yyyy-MM-dd"),
        F.to_date("cadastro", "dd/MM/yyyy"),
    ).alias("data_cadastro"),
).show()
```

> **ANSI:** no Databricks Runtime 17+ (Spark 4), `to_date` com formato inválido **lança erro** no modo ANSI. Use `F.try_to_timestamp` ou `try_to_date` em SQL quando os formatos forem incertos. O simulador daqui devolve `NULL`.

Aritmética e partes de data:

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
vendas.select(
    "data_hora",
    F.to_date("data_hora").alias("dia"),
    F.date_format("data_hora", "yyyy-MM").alias("mes"),
    F.dayofweek("data_hora").alias("dia_semana"),
    F.date_add(F.to_date("data_hora"), 30).alias("vence_em"),
    F.datediff(F.current_date(), "data_hora").alias("dias_atras"),
    F.date_trunc("week", "data_hora").alias("semana"),
).show(3)
```

## Juntando as peças: uma função de limpeza

Em produção, regras de limpeza viram **funções** que recebem e devolvem DataFrame. Ficam testáveis e reaproveitáveis:

```python
def limpar_clientes(df):
    return (df
        .withColumn("nome", F.initcap(F.regexp_replace(F.trim("nome"), r"\s+", " ")))
        .withColumn("email", F.lower(F.trim("email")))
        .withColumn("data_cadastro", F.coalesce(F.to_date("cadastro", "yyyy-MM-dd"), F.to_date("cadastro", "dd/MM/yyyy")))
        .withColumn("saldo", F.coalesce("saldo", F.lit(0.0)))
        .drop("cadastro"))

limpar_clientes(clientes).show()
```

## Na vida real

- Nunca "conserte" um nulo sem saber o que ele significa. Saldo nulo é "zero" ou "não informado"? A resposta muda o `fillna`.
- Datas em formatos misturados são sinal de várias fontes. Guarde o texto original na bronze para poder reprocessar se a regra mudar.

> **Pegadinha:** `F.split("email", ".")` separa por **qualquer caractere** (regex). Para o ponto literal, use `F.split("email", r"\.")`.

# @lesson id=py-2-3 mod=2 title="Ler e gravar: arquivos, opções, schemas e modos de escrita"

## O leitor: `spark.read`

```text
spark.read.format("csv").option("header", True).schema(schema).load(caminho)
```

ou com os atalhos `.csv()`, `.json()`, `.parquet()`, `.table()`.

### CSV

```python
p = "/Volumes/main/default/raw/vendas_csv"
inferido = spark.read.csv(p, header=True, inferSchema=True)
inferido.printSchema()
```

Com schema explícito (o jeito de produção: não precisa ler os dados para descobrir tipos, e o tipo não muda se um arquivo vier diferente):

```python
schema = "id_venda INT, data_venda DATE, id_produto INT, quantidade INT, valor DOUBLE"
vendas_csv = spark.read.csv(p, header=True, schema=schema)
vendas_csv.show(3)
print(vendas_csv.count())
```

Opções comuns de CSV: `sep` (separador, ex.: `";"`), `header`, `encoding`, `quote`, `escape`, `dateFormat`, `nullValue`.

```python
produtos = spark.read.option("sep", ";").option("header", True).csv("/Volumes/main/default/raw/produtos")
produtos.show(3)
```

### JSON

Por padrão, o Spark espera **um objeto JSON por linha** (JSON Lines). Para um arquivo com um JSON grande formatado em várias linhas, use `multiLine=True`.

```python
pedidos = spark.read.json("/Volumes/main/default/raw/pedidos")
pedidos.printSchema()
```

Repare que `itens` veio como `array<struct<…>>`: o leitor de JSON entende aninhamento. Você vai trabalhar com isso no módulo 5.

## Dados ruins: os modos de leitura

O arquivo `/Volumes/main/default/raw/sujos` tem um valor `"abc"` onde deveria haver número e uma linha que nem é JSON válido. O `mode` decide o que fazer:

- `PERMISSIVE` (padrão): campos inválidos viram `NULL`, e a linha original pode ser guardada numa coluna de "registro corrompido".
- `DROPMALFORMED`: descarta as linhas inválidas.
- `FAILFAST`: falha na primeira linha inválida.

```python
schema_sujo = "id INT, valor DOUBLE, data STRING"
permissivo = spark.read.schema(schema_sujo).json("/Volumes/main/default/raw/sujos")
permissivo.show()
```

Repare: o `"abc"` virou `NULL` sem aviso, e a linha que nem era JSON virou uma linha inteira de `NULL`. A data em formato diferente (`06/01/2025`) passou como texto, porque a coluna é `STRING`. É por isso que o modo permissivo sozinho é perigoso: o dado ruim some em silêncio.

```python
descartado = spark.read.schema(schema_sujo).option("mode", "DROPMALFORMED").json("/Volumes/main/default/raw/sujos")
print(descartado.count())
```

No Databricks, o **Auto Loader** e o `read_files` guardam o que não casa com o schema na coluna `_rescued_data`, em vez de perder em silêncio. É o recomendado para ingestão.

## Gravar: `df.write`

```python
silver = vendas_csv.filter("quantidade > 0")
(silver.write
    .mode("overwrite")
    .saveAsTable("main.default.vendas_csv_silver"))
spark.table("main.default.vendas_csv_silver").count()
```

Os **modos** de escrita:

| `mode` | Se a tabela já existe |
|---|---|
| `"error"` / `"errorifexists"` (padrão) | falha |
| `"append"` | acrescenta linhas |
| `"overwrite"` | substitui o conteúdo (no Delta, nova versão; dá para voltar com time travel) |
| `"ignore"` | não faz nada |

No Databricks, `saveAsTable` grava em **Delta** por padrão, registrado no Unity Catalog. Para gravar arquivos soltos num caminho, use `.save(caminho)` com `.format("parquet")` (ou outro).

### Opções de escrita que importam

```python
(silver.write
    .mode("overwrite")
    .option("overwriteSchema", "true")       # permite mudar o schema ao sobrescrever
    .clusterBy("data_venda")                 # liquid clustering
    .saveAsTable("main.default.vendas_csv_cluster"))
spark.sql("DESCRIBE DETAIL main.default.vendas_csv_cluster").select("clusteringColumns").show()
```

- `mergeSchema=true` (em append): aceita colunas novas na origem, adicionando-as na tabela.
- `partitionBy("col")`: particionamento por pasta (o modelo antigo; para tabelas novas prefira `clusterBy`).

## Na vida real

- **Schema explícito** em toda leitura de produção, e **schema evolution** controlada (`mergeSchema` consciente), porque um arquivo novo com uma coluna a mais não deve quebrar nem mudar a tabela sem ninguém saber.
- Em ingestão contínua de arquivos, use **Auto Loader** (`spark.readStream.format("cloudFiles")`), que lembra quais arquivos já leu. Você verá no módulo 8.

> **Pegadinha:** `mode("overwrite")` numa tabela **particionada** sobrescreve a tabela inteira, não só as partições do DataFrame. Para trocar só um recorte, use `.option("replaceWhere", "data_venda >= '2025-02-01'")`.

# @module n=3 title="Agregações e funções de janela" goal="groupBy e agg, pivot, rollup, Window com partitionBy e orderBy, ranking, lag e lead, frames e deduplicação."

Resumir dados e comparar cada linha com o seu grupo: as duas operações analíticas mais importantes, agora com a API do PySpark.

# @lesson id=py-3-1 mod=3 title="groupBy, agg, pivot e rollup"

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
```

## groupBy + agg

### `df.groupBy(chaves).agg(agregações)`

**Para que serve:** uma linha por combinação de chaves, com as agregações que você pedir.

**Como funciona:** cada partição pré-agrega o que tem (agregação parcial), os resultados parciais são redistribuídos pela chave (**shuffle**) e combinados. Por isso agregar é muito mais barato do que parece: só os parciais trafegam, não as linhas.

```python
resumo = (vendas
    .groupBy("forma_pagamento")
    .agg(
        F.count("*").alias("vendas"),
        F.countDistinct("id_cliente").alias("clientes"),
        F.round(F.sum("valor_total"), 2).alias("receita"),
        F.round(F.avg("valor_total"), 2).alias("ticket"),
        F.max("data_hora").alias("ultima_venda"),
    )
    .orderBy(F.desc("receita")))
resumo.show()
```

**Sempre dê nome** (`alias`) às agregações. O nome automático (`sum(valor_total)`) é ruim de usar depois e vira problema ao gravar tabela.

Atalhos como `vendas.groupBy("x").count()` ou `.sum("col")` existem, mas o `agg` é o que escala para vários cálculos.

## Agregações condicionais

O mesmo padrão `CASE` dentro do agregado do SQL, com `F.when`:

```python
(vendas
 .groupBy("id_franquia")
 .agg(
     F.sum(F.when(F.col("forma_pagamento") == "pix", F.col("valor_total")).otherwise(0)).alias("receita_pix"),
     F.count_if(F.col("quantidade") >= 5).alias("vendas_atacado"),
     F.round(F.avg((F.col("forma_pagamento") == "pix").cast("int")) * 100, 1).alias("pct_pix"),
 )
 .orderBy("id_franquia")
 .show(5))
```

## Agregações de coleção e estatística

```python
(vendas
 .groupBy("id_cliente")
 .agg(
     F.collect_set("produto").alias("produtos"),
     F.max_by("produto", "valor_total").alias("produto_da_maior_compra"),
     F.percentile_approx("valor_total", 0.5).alias("mediana"),
 )
 .orderBy("id_cliente")
 .show(3, truncate=False))
```

## pivot

```python
(vendas
 .groupBy("produto")
 .pivot("forma_pagamento", ["pix", "cartao", "dinheiro"])
 .agg(F.sum("valor_total"))
 .orderBy("produto")
 .show(5))
```

Passe a lista de valores (`["pix", "cartao", "dinheiro"]`). Sem ela, o Spark precisa rodar uma consulta extra só para descobrir os valores distintos, e a lista de colunas pode mudar sozinha quando aparece um valor novo.

## rollup e cube

```python
(vendas
 .rollup("forma_pagamento")
 .agg(F.count("*").alias("vendas"), F.round(F.sum("valor_total"), 2).alias("receita"))
 .orderBy(F.col("forma_pagamento").asc_nulls_last())
 .show())
```

A linha com `NULL` é o total geral.

## Juntando as peças

Tabela gold de vendas diárias por loja, pronta para um painel:

```python
gold = (vendas
    .withColumn("dia", F.to_date("data_hora"))
    .groupBy("dia", "id_franquia")
    .agg(
        F.count("*").alias("vendas"),
        F.round(F.sum("valor_total"), 2).alias("receita"),
        F.countDistinct("id_cliente").alias("clientes"),
        F.round(F.sum("valor_total") / F.count("*"), 2).alias("ticket_medio"),
    ))
gold.orderBy("dia", "id_franquia").show(5)
```

## Na vida real

- `countDistinct` exato em bilhões de linhas é caro (precisa guardar todos os valores distintos). Para painéis, `F.approx_count_distinct(col, rsd=0.05)` dá ~5% de erro e é muito mais leve.
- Agregar **antes** de juntar com dimensões reduz o volume do join.

> **Pegadinha:** `df.groupBy("a").agg(F.sum("b"), "c")` não funciona: toda coluna no resultado de um `agg` precisa ser agregação ou chave. Se quiser um valor qualquer de `c`, use `F.first("c")` ou `F.any_value("c")`, sabendo que a escolha não é determinística.

# @lesson id=py-3-2 mod=3 title="Funções de janela: Window, ranking, lag, acumulados e dedup"

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window
vendas = spark.table("samples.padaria.vendas")
```

## A especificação da janela

Em PySpark, você **define a janela uma vez** num objeto `Window` e usa com `.over(janela)`:

```python
por_produto = Window.partitionBy("produto").orderBy(F.col("valor_total").desc())

(vendas
 .withColumn("posicao", F.row_number().over(por_produto))
 .withColumn("rank", F.rank().over(por_produto))
 .withColumn("media_produto", F.round(F.avg("valor_total").over(Window.partitionBy("produto")), 2))
 .select("produto", "valor_total", "posicao", "rank", "media_produto")
 .show(5))
```

- `partitionBy`: os grupos (gera shuffle por essa chave).
- `orderBy`: a ordem dentro do grupo.
- Uma janela só com `partitionBy` (sem `orderBy`) é usada para agregados do grupo inteiro, como a média do produto acima.

## Top N por grupo

```python
top2 = (vendas
    .withColumn("posicao", F.row_number().over(por_produto))
    .filter(F.col("posicao") <= 2)
    .drop("posicao"))
top2.select("produto", "id_transacao", "valor_total").orderBy("produto", F.desc("valor_total")).show(6)
```

## Deduplicação pela versão mais recente

O padrão mais usado em pipelines. Crie dados com duplicatas e fique com a última versão de cada chave:

```python
cadastro = spark.createDataFrame([
    (1, "Ana", "Recife", "2025-01-01 10:00:00"),
    (1, "Ana", "Olinda", "2025-03-01 09:00:00"),
    (2, "Bruno", "Natal", "2025-02-01 08:00:00"),
    (2, "Bruno", "Natal", "2025-02-01 08:00:00"),
], "id INT, nome STRING, cidade STRING, atualizado_em STRING").withColumn("atualizado_em", F.to_timestamp("atualizado_em"))

ultima = Window.partitionBy("id").orderBy(F.col("atualizado_em").desc())
atual = (cadastro
    .withColumn("rn", F.row_number().over(ultima))
    .filter("rn = 1")
    .drop("rn"))
atual.show()
```

## lag e lead

```python
mensal = (vendas
    .groupBy(F.date_trunc("month", "data_hora").alias("mes"))
    .agg(F.round(F.sum("valor_total"), 2).alias("receita")))

ordem = Window.orderBy("mes")
(mensal
 .withColumn("anterior", F.lag("receita").over(ordem))
 .withColumn("variacao_pct", F.round((F.col("receita") / F.col("anterior") - 1) * 100, 1))
 .orderBy("mes")
 .show())
```

## Frames: acumulados e médias móveis

`rowsBetween(início, fim)` define o frame em linhas. As constantes `Window.unboundedPreceding`, `Window.currentRow` e `Window.unboundedFollowing` marcam os limites; números negativos são linhas antes.

```python
diario = (vendas
    .groupBy(F.to_date("data_hora").alias("dia"))
    .agg(F.sum("valor_total").alias("receita")))

acumulado = Window.orderBy("dia").rowsBetween(Window.unboundedPreceding, Window.currentRow)
movel_7 = Window.orderBy("dia").rowsBetween(-6, Window.currentRow)

(diario
 .withColumn("acumulado", F.round(F.sum("receita").over(acumulado), 2))
 .withColumn("media_movel_7", F.round(F.avg("receita").over(movel_7), 2))
 .orderBy("dia")
 .show(8))
```

`rangeBetween` faz o mesmo por **valor** da coluna do orderBy (útil para "últimos 7 dias" com datas convertidas em número).

## Na vida real

- `Window.orderBy(...)` **sem** `partitionBy` junta todos os dados numa partição só. Na série mensal acima não tem problema (meia dúzia de linhas), mas numa tabela de vendas brutas trava o job. Agregue antes ou particione.
- O padrão de dedup acima, seguido de um MERGE, é o "upsert da silver" que você vai escrever dezenas de vezes.

> **Pegadinha:** `F.row_number().over(Window.partitionBy("id"))` sem `orderBy` dá erro: funções de ranking exigem ordem. E mesmo com `orderBy`, empates escolhem uma linha arbitrária: adicione colunas de desempate.

# @module n=4 title="Joins e combinação de DataFrames" goal="Tipos de join, condições, colunas ambíguas, aliases, broadcast, union e unionByName."

Juntar DataFrames é onde mais aparecem bugs silenciosos: linhas duplicadas, linhas perdidas e colunas ambíguas. Este módulo mostra como evitar cada um.

# @lesson id=py-4-1 mod=4 title="join: tipos, chaves, ambiguidade e broadcast"

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
lojas = spark.table("samples.padaria.franquias")
clientes = spark.table("samples.padaria.clientes")
```

## A assinatura

```text
esquerda.join(direita, on=chave_ou_condição, how="inner")
```

- `on` pode ser: o **nome** de uma coluna (`"id_franquia"`), uma **lista** de nomes, ou uma **condição** (`vendas.id_franquia == lojas.id_franquia`).
- `how`: `"inner"` (padrão), `"left"`, `"right"`, `"full"`, `"left_semi"`, `"left_anti"`, `"cross"`.

## Join pelo nome da coluna

Quando a chave tem o mesmo nome dos dois lados, passe o nome. O resultado tem **uma** coluna `id_franquia`, sem ambiguidade:

```python
j = vendas.join(lojas, "id_franquia", "inner")
j.select("id_franquia", "produto", "nome", F.col("cidade").alias("cidade_loja")).show(3)
```

## Join por condição e a coluna ambígua

Com uma condição, as **duas** colunas `id_franquia` continuam no resultado. Pedir `"id_franquia"` depois dá erro de ambiguidade:

```python
j2 = vendas.join(lojas, vendas.id_franquia == lojas.id_franquia)
try:
    j2.select("id_franquia").show(1)
except Exception as e:
    print(type(e).__name__, "->", str(e)[:120])
```

Três soluções:

```python
# 1. apontar o lado pelo DataFrame de origem
j2.select(vendas.id_franquia, lojas.nome).show(2)

# 2. usar aliases (o jeito mais legível quando há várias tabelas)
j3 = (vendas.alias("v")
      .join(lojas.alias("l"), F.col("v.id_franquia") == F.col("l.id_franquia"))
      .select("v.id_transacao", "l.nome", F.col("l.cidade").alias("cidade_loja")))
j3.show(2)

# 3. renomear antes de juntar
j4 = vendas.join(lojas.withColumnRenamed("cidade", "cidade_loja"), "id_franquia")
print(j4.columns)
```

Repare que `vendas` e `clientes` **também** têm colunas com o mesmo nome (`cidade` está em lojas e clientes). Ao juntar três tabelas, renomeie ou use alias logo de início.

## left, semi e anti

```python
# todas as lojas, com o número de avaliações (0 quando não há)
avaliacoes = spark.table("samples.padaria.avaliacoes")
(lojas.join(avaliacoes, "id_franquia", "left")
      .groupBy("id_franquia", "nome")
      .agg(F.count("id_avaliacao").alias("avaliacoes"))
      .orderBy("avaliacoes", "id_franquia")
      .show(4))
```

```python
com_avaliacao = lojas.join(avaliacoes, "id_franquia", "left_semi")     # lojas que TÊM avaliação, sem duplicar
sem_avaliacao = lojas.join(avaliacoes, "id_franquia", "left_anti")     # lojas que NÃO têm
print(com_avaliacao.count(), sem_avaliacao.count(), lojas.count())
```

## Conferir a cardinalidade antes de juntar

Se a chave se repete dos dois lados, o join multiplica linhas. Confira a unicidade da dimensão:

```python
duplicadas = lojas.groupBy("id_franquia").count().filter("count > 1").count()
print("chaves duplicadas nas lojas:", duplicadas)
assert duplicadas == 0, "id_franquia deveria ser único em lojas"
```

Um `assert` assim no seu pipeline transforma um bug silencioso (receita duplicada no painel) num erro barulhento (o job falha e alguém investiga).

## Broadcast

Juntar uma tabela grande com uma pequena: a pequena é copiada para todos os executores e a grande não precisa se mover. O Spark faz isso sozinho abaixo de `spark.sql.autoBroadcastJoinThreshold` (10 MB por padrão); você pode forçar com `F.broadcast`:

```python
(vendas.join(F.broadcast(lojas), "id_franquia")
       .groupBy("cidade")
       .agg(F.round(F.sum("valor_total"), 2).alias("receita"))
       .explain())
```

No plano, `BroadcastHashJoin` + `BroadcastExchange` em vez de `SortMergeJoin` + dois `Exchange`. Para ver o outro caso, desligue o broadcast automático:

```python
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
vendas.join(clientes, "id_cliente").explain()
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10485760)
```

## Na vida real

- Fato grande × dimensão pequena: broadcast. Fato × fato (vendas × devoluções): sort merge join, e aí vale a pena filtrar e reduzir colunas antes.
- `crossJoin` só quando você quer o produto cartesiano de propósito (gerar combinações). Num join comum, uma condição esquecida vira cross join e o job nunca termina.

> **Pegadinha:** chaves com tipos diferentes (`int` de um lado, `string` do outro) fazem o Spark converter implicitamente, e `"007"` não casa com `7`. Padronize o tipo das chaves na silver.

# @lesson id=py-4-2 mod=4 title="union, unionByName e montar um DataFrame a partir de vários"

## union: empilhar linhas

`union` empilha **por posição**, como o `UNION ALL` do SQL (não remove duplicatas):

```python
from pyspark.sql import functions as F
a = spark.createDataFrame([(1, "loja")], "id INT, canal STRING")
b = spark.createDataFrame([("online", 2)], "canal STRING, id INT")
a.union(b).show()
```

Repare no estrago: os tipos eram compatíveis o suficiente para o Spark aceitar, e `id` e `canal` se misturaram. Por isso, em código de produção, use **`unionByName`**, que casa as colunas pelo **nome**:

```python
a.unionByName(b).show()
```

Quando um lado tem colunas que o outro não tem, `allowMissingColumns=True` preenche com nulo:

```python
c = spark.createDataFrame([(3, "app", "promo")], "id INT, canal STRING, cupom STRING")
a.unionByName(c, allowMissingColumns=True).show()
```

## Juntar muitos DataFrames

Lendo um DataFrame por fonte (uma tabela por loja, um arquivo por mês), junte todos com `functools.reduce`:

```python
from functools import reduce

meses = [
    spark.createDataFrame([(m, float(m * 100))], "mes INT, receita DOUBLE")
    for m in range(1, 5)
]
todos = reduce(lambda x, y: x.unionByName(y), meses)
todos.show()
```

Se os dados estão em arquivos de mesmo formato numa pasta, é melhor ler a pasta inteira de uma vez (`spark.read.csv("pasta/")`): o Spark paraleliza a leitura e o plano fica menor.

## Remover duplicatas depois de empilhar

`union` mantém repetidos. Se as fontes podem se sobrepor, deduplique pela chave:

```python
lote1 = spark.createDataFrame([(1, "Ana"), (2, "Bia")], "id INT, nome STRING")
lote2 = spark.createDataFrame([(2, "Bia"), (3, "Caio")], "id INT, nome STRING")
lote1.unionByName(lote2).dropDuplicates(["id"]).orderBy("id").show()
```

## intersect, subtract e exceptAll

```python
print(lote1.intersect(lote2).collect())    # linhas nos dois
print(lote1.subtract(lote2).collect())     # em lote1 e não em lote2 (sem duplicatas)
print(lote1.exceptAll(lote2).collect())    # idem, respeitando repetições
```

`subtract`/`exceptAll` nos dois sentidos é um jeito rápido de comparar duas versões de um resultado durante uma refatoração.

## Na vida real

- Fontes que evoluem (um sistema novo manda uma coluna a mais) quebram `union` e passam despercebidas. `unionByName(allowMissingColumns=True)` + schema final explícito com `select` é o padrão robusto.
- Para comparar DataFrames em **testes**, use `assertDataFrameEqual` (módulo 9), que mostra a diferença linha a linha.

> **Pegadinha:** `union` exige o mesmo número de colunas, mas não confere nomes. Dois DataFrames com `(id, valor)` e `(valor, id)`, ambos numéricos, viram um resultado errado sem nenhum erro.

# @module n=5 title="Dados complexos e semiestruturados" goal="Structs, arrays e maps, explode, JSON aninhado, from_json e funções de ordem superior."

APIs, eventos e logs chegam aninhados. Saber navegar e achatar estruturas é obrigatório para quem trabalha com ingestão.

# @lesson id=py-5-1 mod=5 title="Structs, arrays, maps e JSON aninhado"

## Ler JSON aninhado

Os eventos em `/Volumes/main/default/raw/eventos` são JSON formatado em várias linhas, então precisam de `multiLine`:

```python
from pyspark.sql import functions as F
eventos = spark.read.option("multiLine", True).json("/Volumes/main/default/raw/eventos")
eventos.printSchema()
```

`usuario` é um **struct** (objeto), `dispositivo` é um struct dentro de outro, e `tags` é um **array**.

## Struct: navegar com ponto

```python
eventos.select(
    "evento_id",
    "tipo",
    "usuario.nome",
    F.col("usuario.dispositivo.so").alias("sistema"),
    F.col("usuario").getField("id").alias("id_usuario"),
).show()
```

Para "achatar" todos os campos de um struct em colunas, use `struct.*`:

```python
eventos.select("evento_id", "usuario.*").printSchema()
```

E para montar um struct, `F.struct`:

```python
vendas = spark.table("samples.padaria.vendas")
vendas.select("id_transacao", F.struct("produto", "quantidade", "valor_total").alias("item")).printSchema()
```

## Array: tamanho, posição e pertinência

```python
eventos.select(
    "evento_id",
    "tags",
    F.size("tags").alias("qtd_tags"),
    F.col("tags")[0].alias("primeira"),
    F.array_contains("tags", "mobile").alias("eh_mobile"),
    F.array_join("tags", ", ").alias("tags_texto"),
).show()
```

## explode: uma linha por elemento

Os pedidos têm um array de itens. Para analisar itens, cada item precisa virar uma linha:

```python
pedidos = spark.read.json("/Volumes/main/default/raw/pedidos")
itens = (pedidos
    .select("id_pedido", "canal", F.explode("itens").alias("item"))
    .select(
        "id_pedido", "canal",
        F.col("item.id_produto").alias("id_produto"),
        F.col("item.qtd").alias("qtd"),
        F.round(F.col("item.qtd") * F.col("item.preco_unit"), 2).alias("subtotal"),
    ))
itens.show(5)
print(pedidos.count(), "pedidos ->", itens.count(), "itens")
```

Variações:

- `explode_outer`: mantém o pedido com array vazio ou nulo (com `NULL` no item). `explode` some com ele.
- `posexplode`: devolve também a **posição** do elemento (útil quando a ordem importa).

## Funções de ordem superior

Para calcular dentro do array **sem** explodir, passe uma função Python (lambda) que recebe uma coluna e devolve uma expressão. Ela é traduzida para uma expressão do Spark e roda no motor, não no Python:

```python
pedidos.select(
    "id_pedido",
    F.transform("itens", lambda i: i["id_produto"]).alias("produtos"),
    F.filter("itens", lambda i: i["qtd"] >= 2).alias("itens_multiplos"),
    F.aggregate("itens", F.lit(0.0), lambda acc, i: acc + i["qtd"] * i["preco_unit"]).alias("total_calculado"),
    F.exists("itens", lambda i: i["preco_unit"] > 50).alias("tem_item_caro"),
).show(4, truncate=False)
```

## JSON dentro de uma coluna de texto

Quando o JSON chega como **texto** numa coluna (mensagens do Kafka, payloads de API gravados como string), use `from_json` com um schema:

```python
bruto = spark.createDataFrame(
    [('{"pedido": 1, "cliente": {"nome": "Ana", "uf": "PE"}, "valor": 99.9}',),
     ('{"pedido": 2, "cliente": {"nome": "Bia", "uf": "CE"}, "valor": 15.0}',)],
    ["payload"])

schema = "pedido INT, cliente STRUCT<nome: STRING, uf: STRING>, valor DOUBLE"
(bruto
 .select(F.from_json("payload", schema).alias("p"))
 .select("p.pedido", "p.cliente.nome", "p.cliente.uf", "p.valor")
 .show())
```

O caminho inverso, `F.to_json(F.struct(...))`, serializa colunas num texto JSON (para mandar a uma API ou a uma fila). Para extrair um campo só, sem schema, há `F.get_json_object("payload", "$.cliente.uf")`.

## Map

Maps guardam pares chave → valor quando as chaves variam:

```python
m = spark.createDataFrame([(1, {"pix": 10, "cartao": 3}), (2, {"pix": 4})], "loja INT, vendas MAP<STRING, INT>")
m.select("loja", F.col("vendas")["pix"].alias("pix"), F.map_keys("vendas").alias("formas")).show()
m.select("loja", F.explode("vendas")).show()
```

Explodir um map gera as colunas `key` e `value`.

## Juntando as peças: achatar eventos para uma tabela silver

```python
silver_eventos = (eventos
    .select(
        "evento_id",
        F.to_timestamp("ts").alias("ts"),
        "tipo",
        F.col("usuario.id").alias("id_usuario"),
        F.col("usuario.dispositivo.so").alias("so"),
        F.col("propriedades.pagina").alias("pagina"),
        F.coalesce(F.col("tags"), F.array()).alias("tags"),
    ))
silver_eventos.show(truncate=False)
```

## Na vida real

- Na bronze, guarde o payload como chegou. Na silver, aplique `from_json` com **schema explícito** e achate o que for consultado com frequência. Campos raros podem continuar aninhados.
- O Databricks tem o tipo `VARIANT` para JSON de schema imprevisível: guarda o JSON num formato binário eficiente e é consultado com a sintaxe `coluna:campo`.

> **Pegadinha:** `explode` em dois arrays na mesma linha de código (`select(F.explode("a"), F.explode("b"))`) não é permitido: um gerador por select. E explodir um, depois o outro, gera o **produto cartesiano** dos dois. Para percorrer dois arrays em paralelo, use `F.arrays_zip("a", "b")` e exploda o resultado.

# @module n=6 title="UDFs, SQL e Python juntos" goal="Quando escrever UDFs, por que são lentas, alternativas nativas, pandas UDF, views temporárias e o que nunca fazer no driver."

O PySpark mistura dois mundos: o motor do Spark (JVM, otimizado, distribuído) e o Python. Saber onde cada linha de código roda é a diferença entre um job de 2 minutos e um de 2 horas.

# @lesson id=py-6-1 mod=6 title="UDFs: quando usar, quanto custam e o que usar no lugar"

## O que é uma UDF

Uma **UDF** (*user-defined function*) é uma função Python aplicada linha a linha numa coluna:

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")

@F.udf(returnType="string")
def faixa_udf(valor):
    if valor is None:
        return None
    return "alto" if valor >= 150 else ("médio" if valor >= 50 else "baixo")

vendas.select("valor_total", faixa_udf("valor_total").alias("faixa")).show(4)
```

Sempre declare o `returnType`: sem ele, o resultado é `string`, e números viram texto.

## Por que UDFs são lentas

Para cada linha, o dado sai do motor do Spark, é **serializado**, enviado a um processo Python, a função roda, e o resultado volta serializado. Além disso, o otimizador **não enxerga dentro** da UDF: não consegue empurrar filtros através dela nem gerar código otimizado.

A mesma lógica com funções nativas roda inteira no motor:

```python
faixa_nativa = (F.when(F.col("valor_total") >= 150, "alto")
                 .when(F.col("valor_total") >= 50, "médio")
                 .otherwise("baixo"))
vendas.select("valor_total", faixa_nativa.alias("faixa")).show(4)
```

Regra prática: **procure primeiro em `pyspark.sql.functions`**. Há mais de 400 funções: texto, regex, datas, arrays, JSON, hash, matemática, estatística. Use UDF só quando a lógica realmente não existe nativa (uma biblioteca Python específica, um algoritmo próprio).

## Tratar nulos e erros dentro da UDF

A UDF recebe `None` para nulos. Se você não tratar, o job falha com uma exceção Python no meio da execução, às vezes depois de horas:

```python
@F.udf("int")
def digitos(texto):
    if texto is None:
        return None
    return sum(ch.isdigit() for ch in texto)

spark.createDataFrame([("a1b22",), (None,)], "s STRING").select("s", digitos("s").alias("n")).show()
```

## Registrar para usar em SQL

```python
spark.udf.register("faixa_py", lambda v: None if v is None else ("alto" if v >= 150 else "baixo"), "string")
spark.sql("SELECT faixa_py(valor_total) AS faixa, count(*) AS n FROM samples.padaria.vendas GROUP BY 1").show()
```

Para uma regra compartilhada no Unity Catalog, prefira uma **função SQL** (`CREATE FUNCTION … RETURN …`), que é inline e rápida, ou uma função Python governada (`CREATE FUNCTION … LANGUAGE PYTHON`).

## pandas UDF: a versão vetorizada

Uma **pandas UDF** recebe um **lote** de valores como `pandas.Series` e devolve outra Series. Os dados trafegam em formato colunar (Apache Arrow), e a função roda uma vez por lote, não por linha. É muitas vezes mais rápida que a UDF comum:

```python norun
import pandas as pd
from pyspark.sql.functions import pandas_udf

@pandas_udf("double")
def com_imposto(valores: pd.Series) -> pd.Series:
    return (valores * 1.12).round(2)

vendas.select("valor_total", com_imposto("valor_total").alias("com_imposto")).show(3)
```

Também existem `applyInPandas` (uma função pandas por **grupo**, útil para treinar um modelo por loja) e `mapInPandas`.

> **No simulador:** pandas e Arrow não existem aqui, então pandas UDFs não rodam. No Databricks, funcionam em qualquer cluster.

## Na vida real

- Em code review, toda UDF é questionada: "não tem função nativa para isso?". Na maioria das vezes, tem.
- Se precisar de UDF, prefira pandas UDF, e meça: a Spark UI mostra o tempo gasto em `BatchEvalPython`/`ArrowEvalPython`.

> **Pegadinha:** UDFs são tratadas como **determinísticas** pelo otimizador, que pode chamá-las mais de uma vez por linha ou reordenar as chamadas. Uma UDF que gera número aleatório ou chama uma API externa precisa de `.asNondeterministic()`, e chamar API linha a linha quase sempre é má ideia (milhões de requisições).

# @lesson id=py-6-2 mod=6 title="Python e SQL juntos, e o que nunca fazer no driver"

## Passar de um para o outro

Um DataFrame vira uma tabela consultável em SQL com uma **view temporária**:

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
vendas.filter("forma_pagamento = 'pix'").createOrReplaceTempView("vendas_pix")

por_produto = spark.sql("""
    SELECT produto, count(*) AS vendas, round(sum(valor_total), 2) AS receita
    FROM vendas_pix
    GROUP BY produto
""")
por_produto.orderBy(F.desc("receita")).show(3)
```

A view vive só na sessão. Use para a parte que fica mais clara em SQL (agregações com janela, por exemplo) e volte para o Python para o resto. O plano final é um só.

## Parâmetros, nunca concatenação

```python
minimo = 100
seguro = spark.sql(
    "SELECT count(*) AS n FROM samples.padaria.vendas WHERE valor_total >= :minimo",
    args={"minimo": minimo})
seguro.show()
```

`f"... WHERE nome = '{entrada}'"` com um valor vindo de fora abre espaço para SQL injection e quebra com aspas no texto. Use `args`.

## O que roda no driver (e pode derrubá-lo)

Estas operações trazem dados para o driver, que é **uma** máquina:

| Operação | Traz para o driver |
|---|---|
| `collect()` | todas as linhas |
| `toPandas()` | todas as linhas, como pandas |
| `take(n)`, `head(n)`, `first()` | n linhas (seguro se n for pequeno) |
| `count()` | só um número (seguro) |
| `show()`, `display()` | algumas linhas (seguro) |

Padrão **errado** (lógica linha a linha no driver):

```python norun
total = 0
for linha in vendas.collect():          # traz tudo para uma máquina
    if linha.forma_pagamento == "pix":
        total += linha.valor_total
```

Padrão **certo** (o cálculo roda distribuído, só o resultado volta):

```python
total = vendas.filter("forma_pagamento = 'pix'").agg(F.sum("valor_total")).first()[0]
print(round(total, 2))
```

## Coletar para controlar o fluxo, não para processar

Trazer **pouca** coisa para o driver é normal e útil: uma lista de valores para parametrizar o próximo passo, um número para decidir se o pipeline continua.

```python
formas = [r.forma_pagamento for r in vendas.select("forma_pagamento").distinct().collect()]
print(formas)

qtd_invalidas = vendas.filter("valor_total <= 0").count()
if qtd_invalidas > 0:
    raise ValueError(f"{qtd_invalidas} vendas com valor inválido")
print("validação ok")
```

## Na vida real

- Um `toPandas()` em dado bruto é a causa número 1 de "o driver morreu" (*Driver is temporarily unavailable*). Agregue antes.
- Em notebooks de produção, `display()` e `show()` no meio do pipeline disparam ações extras. Deixe só os que você precisa para depurar.

> **Pegadinha:** loops Python que chamam `spark.sql` ou `df.filter(...).count()` para cada valor (uma consulta por loja, por dia) disparam centenas de jobs pequenos. Quase sempre dá para resolver com **um** `groupBy`.

# @module n=7 title="Desempenho: partições, shuffle, cache e AQE" goal="Ler o plano, controlar partições, evitar shuffle, broadcast, skew, cache e boas práticas de escrita."

Desempenho em Spark é, quase sempre, sobre três coisas: **ler menos**, **mover menos** (shuffle) e **dividir bem** o trabalho entre as tarefas.

# @lesson id=py-7-1 mod=7 title="Partições, shuffle, repartition e coalesce"

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
```

## Quantas partições e como os dados se dividem

```python
print("partições na leitura:", vendas.rdd.getNumPartitions())
vendas.groupBy(F.spark_partition_id().alias("particao")).count().orderBy("particao").show()
```

`spark_partition_id()` diz em que partição cada linha está. Partições equilibradas significam tarefas de duração parecida.

Regras práticas para o número de partições:

- Muito poucas: pouco paralelismo, e cada tarefa precisa de muita memória.
- Demais: o custo de agendar milhares de tarefas minúsculas domina.
- Uma referência comum: partições de **100 a 200 MB**, e pelo menos 2 a 3 vezes o número de núcleos do cluster.

## O shuffle e o `spark.sql.shuffle.partitions`

Toda operação com shuffle (groupBy, join, distinct, janela, orderBy) gera `spark.sql.shuffle.partitions` partições na saída: **200** por padrão.

```python
print(spark.conf.get("spark.sql.shuffle.partitions"))
print(spark.conf.get("spark.sql.adaptive.enabled"))
```

Com o **AQE** ligado (padrão no Databricks), o Spark junta as partições pequenas depois do shuffle (*coalesce partitions*), então os 200 viram o número que faz sentido para o volume real. Em clusters clássicos sem AQE, ajustar esse número era tarefa manual.

## repartition: redistribuir (com shuffle)

```python
por_hash = vendas.repartition(4, "forma_pagamento")
print(por_hash.rdd.getNumPartitions())
por_hash.groupBy(F.spark_partition_id().alias("particao")).count().orderBy("particao").show()
```

Olhe o resultado: são 3 formas de pagamento distribuídas em 4 partições por **hash**. Algumas partições recebem mais de uma forma, outras ficam vazias. Com uma chave dominante, uma partição fica enorme: isso é **skew**.

`repartition(n)` sem coluna distribui de forma circular (*round robin*), com partições bem equilibradas:

```python
vendas.repartition(4).groupBy(F.spark_partition_id().alias("particao")).count().orderBy("particao").show()
```

## coalesce: diminuir (sem shuffle)

`coalesce(n)` só **junta** partições existentes, sem redistribuir. É barato, mas não equilibra e só serve para **diminuir**:

```python
menos = vendas.repartition(8).coalesce(2)
print(menos.rdd.getNumPartitions())
```

## Quando mexer em partições

- **Antes de gravar**, para controlar o número e o tamanho dos arquivos: `df.coalesce(1)` gera um arquivo só (bom para um CSV pequeno de exportação; péssimo para dados grandes, porque vira uma tarefa só).
- **Raramente** no meio de transformações: o AQE e o otimizador geralmente decidem melhor. Um `repartition` desnecessário é um shuffle desnecessário.
- Em tabelas Delta, deixe o tamanho dos arquivos com o Delta: *optimized writes*, *auto compaction* e `OPTIMIZE`.

## Ler o plano

```python
(vendas
 .filter(F.col("forma_pagamento") == "pix")
 .groupBy("produto")
 .agg(F.sum("valor_total").alias("receita"))
 .orderBy(F.desc("receita"))
 .explain())
```

Leia de baixo para cima e conte os `Exchange`: cada um é um shuffle. Aqui há dois: um para o `groupBy` (hashpartitioning) e um para o `orderBy` (rangepartitioning).

## Na vida real

- "O job está lento" começa na Spark UI: qual stage demora? Dentro dele, as tarefas têm duração parecida (problema de volume) ou uma demora muito mais (skew)? Há *spill* para disco (falta de memória por tarefa)?
- `orderBy` global no meio do pipeline quase nunca é necessário: ordene só no fim, ou nem isso (tabelas não têm ordem garantida).

> **Pegadinha:** `repartition("coluna")` sem número usa `spark.sql.shuffle.partitions` (200) partições, mesmo que a coluna tenha 3 valores. São 197 partições vazias, antes do AQE agir.

# @lesson id=py-7-2 mod=7 title="Broadcast, skew, cache e AQE na prática"

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
lojas = spark.table("samples.padaria.franquias")
```

## Broadcast join

Já visto no módulo 4: a dimensão pequena é copiada para cada executor e o lado grande não se move. Duas formas de garantir:

```python
vendas.join(F.broadcast(lojas), "id_franquia").groupBy("estado").count().explain()
```

```python
vendas.join(lojas.hint("broadcast"), "id_franquia").groupBy("estado").count().show(3)
```

Com AQE, o Spark também pode **trocar** um sort merge join por broadcast **durante** a execução, quando descobre que um lado ficou pequeno depois dos filtros.

## Skew: a chave que domina

Quando uma chave concentra boa parte dos dados, uma tarefa recebe muito mais trabalho que as outras. Sinais na Spark UI: no stage, a duração **máxima** das tarefas é muito maior que a **mediana**.

O que fazer, em ordem:

1. **Deixar o AQE agir**: `spark.sql.adaptive.skewJoin.enabled` (padrão `true`) divide a partição gigante de um join em pedaços.
2. **Filtrar antes**: às vezes a chave dominante é lixo (`NULL`, `"desconhecido"`, `-1`), e nem deveria entrar no join.
3. **Salting** em agregações: acrescente um número aleatório à chave, agregue em duas etapas e some no fim.

```python
com_sal = (vendas
    .withColumn("sal", (F.rand(seed=42) * 4).cast("int"))
    .groupBy("forma_pagamento", "sal")
    .agg(F.sum("valor_total").alias("parcial"))          # etapa 1: chave + sal, mais distribuída
    .groupBy("forma_pagamento")
    .agg(F.round(F.sum("parcial"), 2).alias("receita")))  # etapa 2: junta os parciais
com_sal.orderBy("forma_pagamento").show()
```

O resultado é o mesmo de um `groupBy("forma_pagamento")` direto; a diferença é que a etapa pesada fica dividida em 4 vezes mais tarefas.

## cache e persist

Lembra que cada ação reexecuta o plano desde a leitura? `cache()` guarda o resultado na memória dos executores **na primeira ação**; as próximas ações reaproveitam.

```python
caras = vendas.filter("valor_total > 100").select("id_transacao", "produto", "valor_total").cache()
print(caras.is_cached)
print(caras.count())                                    # 1ª ação: calcula e guarda
print(caras.groupBy("produto").count().count())         # usa o cache
caras.unpersist()                                       # libera a memória
```

Quando vale a pena:

- O mesmo DataFrame é usado por **várias** ações, e calculá-lo é caro (joins, leituras grandes).
- Em análise exploratória iterativa.

Quando **não** vale:

- Usado uma vez só: cache é só custo (memória + escrita).
- Leitura direta de uma tabela Delta: o Databricks já tem o **disk cache** automático nos SSDs dos nós.
- Em **serverless**, `cache()`/`persist()` sobre DataFrames não são suportados; para reaproveitar um resultado caro, grave numa tabela.

## AQE: o que ele faz por você

O *Adaptive Query Execution* reotimiza o plano entre os stages, com estatísticas reais:

```python
for k in ["spark.sql.adaptive.enabled",
          "spark.sql.adaptive.coalescePartitions.enabled",
          "spark.sql.adaptive.skewJoin.enabled",
          "spark.sql.autoBroadcastJoinThreshold"]:
    print(k, "=", spark.conf.get(k))
```

1. **Junta partições pequenas** depois do shuffle (adeus, 200 partições minúsculas).
2. **Troca o tipo de join** (sort merge → broadcast) quando um lado fica pequeno.
3. **Divide partições com skew** em joins.

É por isso que, no Databricks moderno, ajuste manual de partições raramente é a primeira coisa a fazer.

## Checklist de desempenho em PySpark

1. Filtre e selecione colunas **o mais cedo possível**.
2. Prefira funções nativas a UDFs; se precisar, pandas UDF.
3. Broadcast para dimensões pequenas.
4. Evite `collect`/`toPandas` em dado grande, e loops de jobs pequenos.
5. Cache só o que é reutilizado e caro; `unpersist` depois.
6. Não faça `repartition`/`orderBy` sem motivo.
7. Grave em Delta com clustering pelas colunas de filtro, e deixe `OPTIMIZE` cuidar dos arquivos.
8. Olhe a Spark UI antes de "otimizar no chute".

## Na vida real

- Numa entrevista de engenharia de dados, "como você resolveria um job lento?" espera um raciocínio: medir (Spark UI), achar o gargalo (stage, skew, spill, shuffle), e só então agir (filtro, broadcast, salting, mais memória por tarefa).
- Custo e desempenho andam juntos: um cluster maior resolve skew? Não. Uma tarefa gigante continua sendo uma tarefa.

> **Pegadinha:** `df.cache()` sozinho não guarda nada: cache também é preguiçoso. Só a primeira **ação** materializa. E um `df2 = df.cache().filter(...)` reaproveita o cache de `df`, mas `df.filter(...).cache()` cria um cache novo, só daquele resultado.

# @module n=8 title="Structured Streaming" goal="readStream e writeStream, checkpoint, triggers, Auto Loader, watermark, janelas de tempo e foreachBatch com MERGE."

Streaming no Spark é **o mesmo DataFrame**, só que sem fim: novas linhas chegam o tempo todo. Quase tudo que você aprendeu funciona igual. O que muda é o que fazer com o estado e com o que já foi processado.

# @lesson id=py-8-1 mod=8 title="Streaming do zero: fontes, destinos, checkpoint e triggers"

## A ideia

O Structured Streaming trata um fluxo como uma **tabela que só cresce**. Você escreve a consulta como se fosse em lote; o Spark a executa **incrementalmente**: a cada micro-lote, processa só as linhas novas.

```python
from pyspark.sql import functions as F

fluxo = spark.readStream.table("samples.padaria.vendas")
print(fluxo.isStreaming)
```

`readStream` aceita tabelas Delta, arquivos (`format("json")`, Auto Loader), Kafka, Kinesis e outras fontes.

## Gravar: writeStream

Um stream só começa a rodar quando você inicia uma escrita:

```python
q = (fluxo
     .filter("valor_total > 100")
     .withColumn("processado_em", F.current_timestamp())
     .writeStream
     .option("checkpointLocation", "/Volumes/main/default/chk/curso_vendas_caras")
     .trigger(availableNow=True)
     .toTable("main.default.curso_vendas_caras"))
q.awaitTermination()
print(spark.table("main.default.curso_vendas_caras").count())
```

As três peças obrigatórias de todo stream de produção:

### O checkpoint

`checkpointLocation` é a **memória** do stream: quais dados já foram lidos (offsets, arquivos, versões da tabela) e o estado de agregações em andamento. Se o job parar e voltar, continua de onde parou, sem perder nem duplicar: garantia **exactly-once** para destinos Delta.

- Um checkpoint por stream. Nunca compartilhe.
- Apagar o checkpoint = reprocessar tudo desde o início.

### O trigger

Define **quando** os micro-lotes rodam:

| Trigger | Comportamento | Uso |
|---|---|---|
| (padrão) | um lote logo depois do outro | latência baixa contínua |
| `processingTime="1 minute"` | um lote por minuto | contínuo, com custo controlado |
| `availableNow=True` | processa **tudo o que há de novo** e **para** | jobs agendados incrementais |

O `availableNow` é a forma mais comum no Databricks: um job agendado de hora em hora que processa só o que chegou desde a última vez, e desliga o cluster.

Rode o bloco acima **de novo**: como o checkpoint lembra o que já foi lido, a contagem não muda (nenhum dado novo chegou).

```python
q = (spark.readStream.table("samples.padaria.vendas")
     .filter("valor_total > 100")
     .withColumn("processado_em", F.current_timestamp())
     .writeStream
     .option("checkpointLocation", "/Volumes/main/default/chk/curso_vendas_caras")
     .trigger(availableNow=True)
     .toTable("main.default.curso_vendas_caras"))
q.awaitTermination()
print(spark.table("main.default.curso_vendas_caras").count())
```

### O modo de saída

- `append` (padrão): só linhas novas. Para transformações sem agregação, ou agregações com watermark.
- `complete`: reescreve o resultado inteiro a cada lote (agregações pequenas).
- `update`: só as linhas que mudaram.

## Auto Loader: ingestão incremental de arquivos

Para arquivos que chegam numa pasta (o caso mais comum de ingestão), o Databricks tem o **Auto Loader** (`format("cloudFiles")`). Ele descobre arquivos novos de forma eficiente, infere e **evolui** o schema e guarda o que não casa em `_rescued_data`:

```python
bronze = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", True)
    .option("cloudFiles.schemaLocation", "/Volumes/main/default/chk/curso_al_schema")
    .load("/Volumes/main/default/raw/vendas_csv"))

q = (bronze.writeStream
     .option("checkpointLocation", "/Volumes/main/default/chk/curso_al")
     .trigger(availableNow=True)
     .toTable("main.default.curso_vendas_bronze"))
q.awaitTermination()
print(spark.table("main.default.curso_vendas_bronze").count())
print(spark.table("main.default.curso_vendas_bronze").columns)
```

## Acompanhar um stream

```python
print(q.status)
print(q.lastProgress is not None)
```

`lastProgress` mostra linhas por segundo, duração de cada fase e o lote processado. Em produção, esses números alimentam alertas.

## Na vida real

- **Lakeflow Declarative Pipelines** (antigo DLT) encapsulam tudo isso: você declara `CREATE STREAMING TABLE … AS SELECT * FROM STREAM read_files(…)` e o Databricks cuida de checkpoint, retries e evolução de schema. Os conceitos desta lição continuam valendo por baixo.
- Bronze com Auto Loader + `availableNow` num job agendado é a arquitetura de ingestão mais comum em empresas.

> **Pegadinha:** mudar a consulta de um stream (por exemplo, adicionar um `groupBy`) e reiniciar com o **mesmo** checkpoint pode falhar ou dar resultado errado, porque o estado salvo não corresponde à nova consulta. Mudanças de lógica com estado pedem um checkpoint novo (e reprocessamento).

# @lesson id=py-8-2 mod=8 title="Janelas de tempo, watermark e foreachBatch com MERGE"

## Agregações no tempo

Em streaming, agregações costumam ser por **janela de tempo do evento**: "leituras por sensor a cada 5 minutos".

```python
from pyspark.sql import functions as F

schema = "sensor STRING, temperatura DOUBLE, umidade INT, ts TIMESTAMP"
leituras = spark.readStream.schema(schema).json("/Volumes/main/default/raw/iot")

por_janela = (leituras
    .withWatermark("ts", "10 minutes")
    .groupBy(F.window("ts", "5 minutes"), "sensor")
    .agg(F.round(F.avg("temperatura"), 1).alias("media"), F.count("*").alias("leituras")))

q = (por_janela.writeStream
     .outputMode("complete")
     .format("memory")
     .queryName("curso_iot")
     .start())
q.processAllAvailable()
spark.sql("SELECT sensor, window.start AS inicio, media, leituras FROM curso_iot ORDER BY inicio, sensor").show(6, truncate=False)
```

`F.window("ts", "5 minutes")` cria janelas fixas (*tumbling*). Com um terceiro argumento (`"5 minutes", "1 minute"`) as janelas deslizam e se sobrepõem.

O destino `memory` é só para estudar: guarda o resultado numa tabela em memória consultável por SQL.

## Watermark: até quando esperar dados atrasados

Eventos chegam fora de ordem: a leitura das 10:02 pode chegar às 10:09. O Spark precisa manter abertas as janelas que ainda podem receber dados, e isso ocupa memória (o **estado**). Sem limite, o estado cresce para sempre.

`withWatermark("ts", "10 minutes")` diz: "aceite eventos até 10 minutos atrasados em relação ao maior `ts` já visto; depois disso, feche a janela e descarte o estado". Eventos mais atrasados que isso são **ignorados**.

- Watermark curto: menos memória, mais eventos atrasados perdidos.
- Watermark longo: mais completo, mais estado.

Com watermark, agregações podem usar o modo `append`: a janela é emitida **uma vez**, quando fecha.

## foreachBatch: qualquer lógica em cada micro-lote

Nem todo destino aceita escrita de streaming direta, e às vezes você precisa de um **MERGE** (upsert) em vez de append. O `foreachBatch` entrega cada micro-lote como um DataFrame **comum**, e você faz o que quiser com ele:

```python
spark.sql("CREATE TABLE IF NOT EXISTS main.default.curso_ultima_leitura (sensor STRING, temperatura DOUBLE, ts TIMESTAMP)")

def upsert_ultima(lote_df, lote_id):
    ultimo = (lote_df.groupBy("sensor")
              .agg(F.max_by("temperatura", "ts").alias("temperatura"), F.max("ts").alias("ts")))
    ultimo.createOrReplaceTempView("lote_atual")
    lote_df.sparkSession.sql("""
        MERGE INTO main.default.curso_ultima_leitura t
        USING lote_atual s
        ON t.sensor = s.sensor
        WHEN MATCHED AND s.ts > t.ts THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

q = (spark.readStream.schema(schema).json("/Volumes/main/default/raw/iot")
     .writeStream
     .foreachBatch(upsert_ultima)
     .option("checkpointLocation", "/Volumes/main/default/chk/curso_ultima")
     .trigger(availableNow=True)
     .start())
q.awaitTermination()
spark.table("main.default.curso_ultima_leitura").orderBy("sensor").show()
```

Repare em dois cuidados:

1. O lote é **deduplicado por sensor** antes do MERGE (a regra de ouro do MERGE: uma linha de origem por chave).
2. `WHEN MATCHED AND s.ts > t.ts`: um lote atrasado não sobrescreve uma leitura mais nova.

## Na vida real

- `foreachBatch` + MERGE é o padrão para manter tabelas "estado atual" (último status do pedido, último cadastro do cliente) a partir de um fluxo de eventos ou de CDC.
- O `lote_id` permite tornar a escrita idempotente quando o mesmo lote é reprocessado após uma falha (o Delta tem as opções `txnAppId`/`txnVersion` para isso).

> **Pegadinha:** dentro do `foreachBatch`, use o `sparkSession` do próprio lote (`lote_df.sparkSession`), não uma variável `spark` de fora. Com Spark Connect, a função roda num contexto diferente e referências externas podem não existir.

# @module n=9 title="PySpark de produção" goal="Organizar código em funções, parametrizar, validar qualidade, testar com assertDataFrameEqual e operar tabelas Delta pela API."

O último passo: transformar notebooks que funcionam em **código de produção**: legível, testado, parametrizado e seguro para rodar de novo.

# @lesson id=py-9-1 mod=9 title="Código organizado: funções de transformação, parâmetros e validação"

## Uma transformação = uma função

O padrão profissional: cada etapa é uma função **pura** que recebe um DataFrame e devolve outro. Sem efeitos colaterais (não grava, não imprime), fácil de testar e de reaproveitar.

```python
from pyspark.sql import DataFrame, functions as F

def apenas_validas(df: DataFrame) -> DataFrame:
    """Remove vendas com valor ou quantidade inválidos."""
    return df.filter((F.col("valor_total") > 0) & (F.col("quantidade") > 0))

def com_dia(df: DataFrame, coluna_ts: str = "data_hora") -> DataFrame:
    """Acrescenta a coluna dia a partir de um timestamp."""
    return df.withColumn("dia", F.to_date(coluna_ts))

def receita_diaria(df: DataFrame) -> DataFrame:
    """Agrega por dia e loja."""
    return (df.groupBy("dia", "id_franquia")
              .agg(F.count("*").alias("vendas"), F.round(F.sum("valor_total"), 2).alias("receita")))
```

E o pipeline vira uma composição legível com `transform`:

```python
vendas = spark.table("samples.padaria.vendas")
gold = (vendas
        .transform(apenas_validas)
        .transform(com_dia)
        .transform(receita_diaria))
gold.orderBy("dia", "id_franquia").show(5)
```

`df.transform(f)` é só `f(df)`, mas deixa o encadeamento na ordem em que você lê.

## Parâmetros

Nada de valores fixos espalhados no código. Em notebooks do Databricks, os parâmetros chegam por **widgets**, que viram parâmetros quando o notebook roda num job:

```python
dbutils.widgets.text("catalogo", "main")
dbutils.widgets.text("data_inicio", "2025-01-01")

catalogo = dbutils.widgets.get("catalogo")
data_inicio = dbutils.widgets.get("data_inicio")
print(catalogo, data_inicio)

recorte = vendas.filter(F.col("data_hora") >= F.lit(data_inicio).cast("timestamp"))
print(recorte.count())
```

Com isso, o mesmo código roda em `dev` e `prod` (catálogos diferentes) e reprocessa qualquer período sem mudar uma linha.

## Validar antes de gravar

Um pipeline que grava dado ruim é pior que um que falha. Valide as regras de negócio e **falhe alto**:

```python
def validar(df: DataFrame) -> DataFrame:
    problemas = {
        "receita negativa": df.filter("receita < 0").count(),
        "dia nulo": df.filter("dia IS NULL").count(),
        "chave duplicada": df.groupBy("dia", "id_franquia").count().filter("count > 1").count(),
    }
    erros = {k: v for k, v in problemas.items() if v > 0}
    if erros:
        raise ValueError(f"Validação falhou: {erros}")
    return df

gold_validado = validar(gold)
print("validação ok:", gold_validado.count(), "linhas")
```

Em pipelines declarativos do Lakeflow, essas regras viram **expectations** (`@dp.expect_or_fail`, `expect_or_drop`), com métricas automáticas.

## Gravar de forma idempotente

Rodar o job duas vezes (retry, reprocessamento) não pode duplicar dados. Duas formas comuns:

```python
(gold_validado.write
    .mode("overwrite")
    .option("replaceWhere", f"dia >= '{data_inicio}'")      # substitui só o período reprocessado
    .saveAsTable("main.default.curso_receita_diaria"))
print(spark.table("main.default.curso_receita_diaria").count())
```

Ou MERGE pela chave (próxima lição). `append` puro só é seguro com checkpoint (streaming).

## Logging

`print` serve para depurar. Em produção, use `logging`, que tem níveis e aparece nos logs do driver:

```python
import logging
log = logging.getLogger("pipeline_vendas")
log.setLevel(logging.INFO)
log.info("gold gravada com %d linhas", gold_validado.count())
print("log enviado")
```

## Na vida real

- Funções de transformação vão para **arquivos `.py`** no repositório (Git folders) e são importadas nos notebooks. O notebook vira só a "cola": ler parâmetros, chamar funções, gravar.
- Com **Databricks Asset Bundles**, o mesmo código é implantado em dev e prod com parâmetros diferentes (veja o módulo 5 da trilha da certificação).

> **Pegadinha:** cada `count()` dentro de `validar` é uma ação: com 3 regras, o DataFrame é calculado 3 vezes. Em dados grandes, grave numa tabela temporária antes de validar, ou calcule as métricas numa única agregação (`agg(F.count_if(...), F.count_if(...))`).

# @lesson id=py-9-2 mod=9 title="Testes com assertDataFrameEqual e a API Delta"

## Por que testar transformações

Uma função de transformação é código: pode ter bug. Testes rodam a função com **dados pequenos e conhecidos** e comparam com o resultado esperado. Quando alguém mudar a função daqui a seis meses, o teste avisa se quebrou algo.

## assertDataFrameEqual

O PySpark (3.5+) traz utilitários de teste em `pyspark.testing`:

```python
from pyspark.sql import functions as F
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

def apenas_validas(df):
    return df.filter((F.col("valor_total") > 0) & (F.col("quantidade") > 0))

entrada = spark.createDataFrame(
    [(1, 10.0, 2), (2, -5.0, 1), (3, 8.0, 0), (4, 3.5, 1)],
    "id INT, valor_total DOUBLE, quantidade INT")
esperado = spark.createDataFrame(
    [(1, 10.0, 2), (4, 3.5, 1)],
    "id INT, valor_total DOUBLE, quantidade INT")

assertDataFrameEqual(apenas_validas(entrada), esperado)
print("teste passou")
```

Por padrão, a **ordem das linhas não importa** (DataFrames não têm ordem garantida). Quando o teste falha, a mensagem mostra as linhas diferentes:

```python
errado = spark.createDataFrame([(1, 10.0, 2)], "id INT, valor_total DOUBLE, quantidade INT")
try:
    assertDataFrameEqual(apenas_validas(entrada), errado)
except AssertionError as e:
    print(str(e)[:400])
```

Parâmetros úteis: `checkRowOrder=True` (quando a ordem importa), `rtol`/`atol` (tolerância para números de ponto flutuante).

`assertSchemaEqual` compara só os schemas:

```python
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType
assertSchemaEqual(entrada.schema, StructType([
    StructField("id", IntegerType()), StructField("valor_total", DoubleType()), StructField("quantidade", IntegerType())]))
print("schema ok")
```

## Estrutura de testes num projeto

```text
meu_projeto/
  src/transformacoes.py      # as funções puras
  tests/test_transformacoes.py
  notebooks/pipeline.py      # cola: parâmetros, leitura, chamadas, escrita
```

```python norun
# tests/test_transformacoes.py
import pytest
from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual
from src.transformacoes import apenas_validas

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.getOrCreate()

def test_remove_valores_invalidos(spark):
    entrada = spark.createDataFrame([(1, 10.0, 2), (2, -5.0, 1)], "id INT, valor_total DOUBLE, quantidade INT")
    esperado = spark.createDataFrame([(1, 10.0, 2)], "id INT, valor_total DOUBLE, quantidade INT")
    assertDataFrameEqual(apenas_validas(entrada), esperado)
```

Os testes rodam no CI (GitHub Actions, Azure DevOps) a cada pull request, com **Databricks Connect** ou um Spark local.

## A API Delta em Python

Tudo o que você faz com SQL no Delta também existe em Python, pelo `DeltaTable`:

```python
from delta.tables import DeltaTable

spark.sql("CREATE OR REPLACE TABLE main.default.curso_dim_cliente (id INT, nome STRING, cidade STRING)")
spark.sql("INSERT INTO main.default.curso_dim_cliente VALUES (1, 'Ana', 'Recife'), (2, 'Bia', 'Natal')")

destino = DeltaTable.forName(spark, "main.default.curso_dim_cliente")
mudancas = spark.createDataFrame([(2, "Bia", "Fortaleza"), (3, "Caio", "Olinda")], "id INT, nome STRING, cidade STRING")

(destino.alias("t")
    .merge(mudancas.alias("s"), "t.id = s.id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())

destino.toDF().orderBy("id").show()
destino.history().select("version", "operation").show()
```

Outros métodos: `.update(condição, {coluna: valor})`, `.delete(condição)`, `.restoreToVersion(n)`, `.optimize().executeCompaction()`, `.vacuum()`.

## Juntando tudo: o esqueleto de um job de produção

```python norun
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from src.transformacoes import apenas_validas, com_dia, receita_diaria, validar

catalogo = dbutils.widgets.get("catalogo")
data_inicio = dbutils.widgets.get("data_inicio")

origem = (spark.table(f"{catalogo}.vendas.transacoes")
          .filter(F.col("data_hora") >= data_inicio))

gold = (origem
        .transform(apenas_validas)
        .transform(com_dia)
        .transform(receita_diaria)
        .transform(validar))

alvo = DeltaTable.forName(spark, f"{catalogo}.gold.receita_diaria")
(alvo.alias("t")
     .merge(gold.alias("s"), "t.dia = s.dia AND t.id_franquia = s.id_franquia")
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())
```

Parametrizado, validado, idempotente (MERGE pela chave) e com a lógica em funções testadas. É isso que uma vaga de engenharia de dados espera ver no seu código.

## Na vida real

- Teste as **regras de negócio** (filtros, cálculos, deduplicação), não o Spark: você não precisa testar que `groupBy` funciona.
- Dados de teste pequenos e escritos à mão, cobrindo os casos de borda: nulo, vazio, duplicado, valor negativo, data no limite.

> **Pegadinha:** `assertDataFrameEqual` compara **tipos** também. `createDataFrame([(1,)])` gera `bigint`, e sua função pode devolver `int`. Defina o schema dos DataFrames de teste explicitamente, como nos exemplos.
