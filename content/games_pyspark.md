# @game id=gp-1-01 domain=1 type=blanks level=1 title="Transformação ou ação?"
## Desafio
Monte o plano com transformações e dispare o processamento só na última linha.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
caras = vendas.[[filter]](F.col("totalPrice") > 100)
resumo = caras.[[select]]("product", "totalPrice")
print(resumo.[[count]]())
```
## Peças
collect, show, groupBy, take
## Dica
Filtrar linhas e escolher colunas são transformações (preguiçosas). Contar é uma ação.
## Explicação
Nada é lido até o `count()`. Quando a ação chega, o Catalyst otimiza o plano inteiro de uma vez: o filtro e a seleção de colunas são empurrados para a leitura.

# @game id=gp-1-02 domain=1 type=blanks level=1 title="Schema explícito"
## Desafio
Crie um DataFrame com um schema definido por você, com tipos certos.
## Código
```python
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
schema = [[StructType]]([
    [[StructField]]("produto", StringType(), True),
    StructField("qtd", [[IntegerType]](), True),
])
df = spark.createDataFrame([("pão", 3), ("café", 1)], schema)
df.printSchema()
```
## Peças
ArrayType, Row, LongType, Schema
## Dica
Um schema é uma "estrutura" de "campos".
## Explicação
Sem schema, o Spark infere `bigint` para inteiros Python. Com `StructType` (ou a string DDL `"produto STRING, qtd INT"`), você controla nomes, tipos e se aceitam nulo.

# @game id=gp-1-03 domain=1 type=write level=2 title="Valor fixo numa coluna"
## Desafio
Crie a coluna `origem` com o texto fixo "loja" em todas as linhas.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
vendas.select("transactionID", F.[[lit]]("loja").alias("origem")).show(3)
```
## Aceita
- lit
## Dica
Uma função de três letras que transforma um valor Python em coluna.
## Explicação
`F.lit(valor)` cria uma coluna constante. Sem ele, `"loja"` seria interpretado como o **nome** de uma coluna, e o Spark reclamaria que ela não existe.

# @game id=gp-1-04 domain=1 type=blanks level=2 title="Condição com when"
## Desafio
Crie a coluna `faixa`: "alta" a partir de 150, "média" a partir de 50, senão "baixa".
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
faixa = (F.[[when]](F.col("totalPrice") >= 150, "alta")
          .[[when]](F.col("totalPrice") >= 50, "média")
          .[[otherwise]]("baixa"))
vendas.groupBy(faixa.alias("faixa")).count().show()
```
## Peças
if_, case, else_, elif_
## Dica
É o CASE WHEN do PySpark: encadeie condições e termine com o valor padrão.
## Explicação
`F.when(...).when(...).otherwise(...)` é avaliado na ordem. Sem `otherwise`, as linhas que não casam ficam com NULL.

# @game id=gp-2-01 domain=2 type=blanks level=1 title="Criar e renomear colunas"
## Desafio
Crie a coluna `dia` a partir de `dateTime` e renomeie `totalPrice` para `valor`.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
df = (vendas
      .[[withColumn]]("dia", F.[[to_date]]("dateTime"))
      .[[withColumnRenamed]]("totalPrice", "valor")
      .select("transactionID", "dia", "valor"))
df.show(3)
```
## Peças
alias, rename, date_trunc, addColumn
## Dica
Um método cria (ou substitui) coluna; outro só troca o nome.
## Explicação
`withColumn` com um nome que já existe **substitui** a coluna. Para criar várias de uma vez, `withColumns({...})` é mais eficiente que vários `withColumn` encadeados.

# @game id=gp-2-02 domain=2 type=blanks level=2 title="Tratar nulos"
## Desafio
Preencha o cupom ausente com "SEM" e descarte linhas sem valor.
## Código
```python
df = spark.createDataFrame(
    [(1, "PROMO", 10.0), (2, None, 20.0), (3, None, None)],
    "pedido INT, cupom STRING, valor DOUBLE")
limpo = df.[[fillna]]({"cupom": "SEM"}).[[dropna]](subset=["valor"])
limpo.show()
```
## Peças
replace, filter, isNull, drop
## Dica
Um método preenche nulos, outro remove linhas com nulo.
## Explicação
`fillna` (ou `na.fill`) aceita um dicionário coluna → valor. `dropna(subset=[...])` só olha as colunas indicadas; sem `subset`, qualquer nulo derruba a linha.

# @game id=gp-2-03 domain=2 type=write level=2 title="Ler CSV com opções"
## Desafio
Leia os CSVs de vendas usando a primeira linha como cabeçalho.
## Código
```python
df = (spark.read
      .option("[[header]]", True)
      .csv("/Volumes/main/default/raw/vendas_csv"))
print(df.columns)
```
## Aceita
- header
## Dica
A opção que diz que a primeira linha tem os nomes das colunas.
## Explicação
Sem `header`, as colunas viram `_c0`, `_c1`... e a linha de cabeçalho entra como dado. Em produção, passe também um schema explícito em vez de `inferSchema`, que lê os dados duas vezes.

# @game id=gp-2-04 domain=2 type=order level=3 title="Gravar uma tabela silver"
## Desafio
Monte o código que lê o CSV, limpa e grava uma tabela Delta, substituindo o conteúdo.
## Código
```python
from pyspark.sql import functions as F
bruto = spark.read.option("header", True).csv("/Volumes/main/default/raw/vendas_csv")
silver = (bruto
          .withColumn("valor", F.col("valor").cast("double"))
          .dropDuplicates(["id_venda"]))
silver.write.mode("overwrite").saveAsTable("main.default.jogo_py_vendas_silver")
print(spark.table("main.default.jogo_py_vendas_silver").count())
```
## Peças
```python
silver.write.mode("append").csv("main.default.jogo_py_vendas_silver")
```
## Dica
Ler, converter tipo, deduplicar, gravar como tabela, conferir.
## Explicação
`mode("overwrite")` torna a escrita repetível (rodar duas vezes não duplica). `saveAsTable` registra a tabela no Unity Catalog em formato Delta, o padrão no Databricks.

# @game id=gp-3-01 domain=3 type=blanks level=1 title="Agrupar e agregar"
## Desafio
Por forma de pagamento: número de vendas, receita total e ticket médio.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
(vendas.[[groupBy]]("paymentMethod")
       .[[agg]](F.count("*").alias("vendas"),
            F.round(F.[[sum]]("totalPrice"), 2).alias("receita"),
            F.round(F.[[avg]]("totalPrice"), 2).alias("ticket_medio"))
       .show())
```
## Peças
partitionBy, select, total, mean_of
## Dica
Agrupe e passe várias agregações de uma vez.
## Explicação
Um único `agg` com várias funções faz uma passada só nos dados. Sempre dê `alias`: sem ele, a coluna se chama `sum(totalPrice)`.

# @game id=gp-3-02 domain=3 type=blanks level=2 title="O mais recente de cada cliente"
## Desafio
Fique só com a **última** compra de cada cliente.
## Código
```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window
vendas = spark.table("samples.bakehouse.sales_transactions")
w = Window.[[partitionBy]]("customerID").[[orderBy]](F.desc("dateTime"))
ultima = (vendas
          .withColumn("rn", F.[[row_number]]().over(w))
          .filter("rn = 1")
          .drop("rn"))
print(ultima.count(), "clientes")
```
## Peças
groupBy, sort, rank_all, first
## Dica
Janela por cliente, ordenada da compra mais nova para a mais velha, numerando as linhas.
## Explicação
`row_number` dá 1 à linha mais recente de cada cliente. Este é o padrão de deduplicação "mantenha o último" usado em CDC e cadastros.

# @game id=gp-3-03 domain=3 type=write level=2 title="Comparar com a linha anterior"
## Desafio
Para cada dia, traga a receita do dia anterior.
## Código
```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window
diaria = (spark.table("samples.bakehouse.sales_transactions")
          .groupBy(F.to_date("dateTime").alias("dia"))
          .agg(F.round(F.sum("totalPrice"), 2).alias("receita")))
w = Window.orderBy("dia")
diaria.withColumn("anterior", F.[[lag]]("receita").over(w)).orderBy("dia").show(4)
```
## Aceita
- lag
## Dica
A função de janela que olha para trás.
## Explicação
`F.lag(col, 1)` traz o valor da linha anterior na ordem da janela; `F.lead` traz o da próxima. Uma janela sem `partitionBy` junta tudo numa partição: tudo bem para poucas linhas agregadas, ruim para dados brutos.

# @game id=gp-3-04 domain=3 type=order level=3 title="Tabela dinâmica"
## Desafio
Monte uma tabela com uma linha por produto e uma coluna de receita por forma de pagamento.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
tabela = (vendas
          .groupBy("product")
          .pivot("paymentMethod", ["pix", "cartao", "dinheiro"])
          .agg(F.sum("totalPrice")))
tabela.orderBy("product").show(4)
```
## Peças
```python
          .pivot("product")
```
## Dica
Agrupe pelo que vira linha, gire pelo que vira coluna, depois agregue.
## Explicação
Passar a lista de valores no `pivot` evita uma consulta extra para descobri-los e fixa a ordem das colunas.

# @game id=gp-4-01 domain=4 type=blanks level=1 title="Juntar pelo nome da chave"
## Desafio
Junte vendas e lojas pela coluna `franchiseID`, sem duplicar a chave.
## Código
```python
vendas = spark.table("samples.bakehouse.sales_transactions")
lojas = spark.table("samples.bakehouse.sales_franchises")
j = vendas.[[join]](lojas, [["franchiseID"]], [["inner"]])
j.select("franchiseID", "product", "name").show(3)
```
## Peças
union, "left_anti", vendas.franchiseID == lojas.franchiseID
## Dica
Passe a chave pelo nome, como texto, e o tipo de join.
## Explicação
Com o nome da coluna, o resultado tem uma só `franchiseID`. Com uma condição (`a.x == b.x`), as duas ficam, e selecionar `"franchiseID"` dá erro de ambiguidade.

# @game id=gp-4-02 domain=4 type=write level=2 title="Quem não tem par"
## Desafio
Liste as lojas que não têm nenhuma avaliação.
## Código
```python
lojas = spark.table("samples.bakehouse.sales_franchises")
avaliacoes = spark.table("samples.bakehouse.media_customer_reviews")
lojas.join(avaliacoes, "franchiseID", "[[left_anti]]").select("franchiseID", "name").show()
```
## Aceita
- left_anti
- leftanti
- anti
## Dica
O tipo de join que devolve a esquerda **sem** correspondência.
## Explicação
`left_anti` não traz colunas da direita nem duplica linhas. Seu irmão, `left_semi`, devolve as que **têm** correspondência.

# @game id=gp-4-03 domain=4 type=blanks level=2 title="Empilhar pelo nome"
## Desafio
Empilhe dois DataFrames com colunas em ordem diferente, e um deles com uma coluna a mais.
## Código
```python
a = spark.createDataFrame([(1, "loja")], "id INT, canal STRING")
b = spark.createDataFrame([("app", 2, "PROMO")], "canal STRING, id INT, cupom STRING")
a.[[unionByName]](b, [[allowMissingColumns]]=True).show()
```
## Peças
union, unionAll, fillMissing
## Dica
Case as colunas pelo nome e permita colunas ausentes.
## Explicação
`union` casa por posição e misturaria `id` com `canal`. `unionByName(allowMissingColumns=True)` casa pelo nome e preenche `cupom` com NULL onde falta.

# @game id=gp-4-04 domain=4 type=blanks level=3 title="Broadcast da dimensão"
## Desafio
Garanta que a tabela pequena de lojas seja copiada para os executores e confira no plano.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
lojas = spark.table("samples.bakehouse.sales_franchises")
vendas.join(F.[[broadcast]](lojas), "franchiseID").groupBy("state").count().[[explain]]()
```
## Peças
cache, persist, show, repartition
## Dica
Uma função marca o lado pequeno; um método mostra o plano.
## Explicação
O plano mostra `BroadcastHashJoin`: as vendas não passam por shuffle. Use para dimensões pequenas; transmitir uma tabela grande estoura a memória do driver e dos executores.

# @game id=gp-5-01 domain=5 type=blanks level=1 title="Navegar no JSON aninhado"
## Desafio
Dos eventos, traga o nome do usuário e o sistema do dispositivo.
## Código
```python
from pyspark.sql import functions as F
eventos = spark.read.option("[[multiLine]]", True).json("/Volumes/main/default/raw/eventos")
eventos.select("evento_id", "[[usuario.nome]]", F.col("usuario.dispositivo.so").alias("so")).show()
```
## Peças
header, usuario[nome], nome
## Dica
O JSON está formatado em várias linhas; campos de struct são acessados com ponto.
## Explicação
Sem `multiLine`, o leitor espera um objeto JSON por linha e o resultado vira `_corrupt_record`. Dentro de structs, `"a.b.c"` navega nível a nível.

# @game id=gp-5-02 domain=5 type=write level=1 title="Um item por linha"
## Desafio
Gere uma linha por item de cada pedido.
## Código
```python
from pyspark.sql import functions as F
pedidos = spark.read.json("/Volumes/main/default/raw/pedidos")
itens = pedidos.select("id_pedido", F.[[explode]]("itens").alias("item"))
itens.select("id_pedido", "item.id_produto", "item.qtd").show(4)
```
## Aceita
- explode
- explode_outer
## Dica
A função que transforma cada elemento de um array numa linha.
## Explicação
`explode` repete `id_pedido` para cada item. Use `explode_outer` para não perder pedidos com lista vazia ou nula.

# @game id=gp-5-03 domain=5 type=blanks level=2 title="JSON dentro de uma coluna de texto"
## Desafio
Converta o texto JSON em colunas usando um schema.
## Código
```python
from pyspark.sql import functions as F
bruto = spark.createDataFrame([('{"pedido": 1, "uf": "PE", "valor": 9.5}',)], ["payload"])
schema = "pedido INT, uf STRING, valor DOUBLE"
bruto.select(F.[[from_json]]("payload", [[schema]]).alias("p")).select("[[p.*]]").show()
```
## Peças
to_json, get_json_object, p, json_tuple
## Dica
Converta com o schema e expanda todos os campos do struct.
## Explicação
`from_json` devolve um struct; `"p.*"` o achata em colunas. Com schema explícito, campos ausentes viram NULL em vez de quebrar o job.

# @game id=gp-5-04 domain=5 type=blanks level=3 title="Calcular dentro do array"
## Desafio
Sem explodir, calcule o total de cada pedido e se ele tem algum item acima de 50.
## Código
```python
from pyspark.sql import functions as F
pedidos = spark.read.json("/Volumes/main/default/raw/pedidos")
pedidos.select(
    "id_pedido",
    F.[[aggregate]]("itens", F.lit(0.0), lambda acc, i: acc + i["qtd"] * i["preco_unit"]).alias("total"),
    F.[[exists]]("itens", lambda i: i["preco_unit"] > 50).alias("tem_caro"),
).show(4)
```
## Peças
sum, explode, any, reduce_by
## Dica
Uma função acumula; outra pergunta se algum elemento satisfaz a condição.
## Explicação
As lambdas são traduzidas para expressões do Spark e rodam no motor, não no Python. São tão rápidas quanto qualquer função nativa e evitam o explode seguido de groupBy.

# @game id=gp-6-01 domain=6 type=blanks level=1 title="Declarar uma UDF"
## Desafio
Crie uma UDF que conta dígitos num texto, tratando nulos, com tipo de retorno inteiro.
## Código
```python
from pyspark.sql import functions as F
@F.[[udf]](returnType="[[int]]")
def digitos(texto):
    if texto [[is None]]:
        return None
    return sum(c.isdigit() for c in texto)
spark.createDataFrame([("a1b2",), (None,)], "s STRING").select("s", digitos("s").alias("n")).show()
```
## Peças
pandas_udf, string, == None, lambda
## Dica
O decorador, o tipo devolvido e o teste de nulo em Python.
## Explicação
Sem o teste de `None`, a UDF lança exceção Python no primeiro nulo e o job falha. Sem `returnType`, o resultado seria texto.

# @game id=gp-6-02 domain=6 type=order level=2 title="Prefira a função nativa"
## Desafio
Monte a versão **nativa** (sem UDF) da classificação de faixa de preço.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
faixa = (F.when(F.col("totalPrice") >= 150, "alta")
          .when(F.col("totalPrice") >= 50, "média")
          .otherwise("baixa"))
vendas.groupBy(faixa.alias("faixa")).count().show()
```
## Peças
```python
faixa = F.udf(lambda v: "alta" if v >= 150 else "baixa")("totalPrice")
```
## Dica
Import, leitura, expressão com when/otherwise, agrupamento.
## Explicação
A expressão nativa roda inteira no motor, sem serializar cada linha para o Python, e o otimizador enxerga dentro dela. UDF só quando não existe função pronta.

# @game id=gp-6-03 domain=6 type=write level=2 title="Do DataFrame para o SQL"
## Desafio
Registre o DataFrame como uma view temporária para consultá-lo em SQL.
## Código
```python
vendas = spark.table("samples.bakehouse.sales_transactions")
vendas.filter("paymentMethod = 'pix'").[[createOrReplaceTempView]]("jogo_vendas_pix")
spark.sql("SELECT count(*) AS n FROM jogo_vendas_pix").show()
```
## Aceita
- createOrReplaceTempView
## Dica
Criar ou substituir uma view temporária.
## Explicação
A view temporária vive só na sessão e não grava nada: é só um nome para o plano do DataFrame. Python e SQL viram o mesmo plano otimizado.

# @game id=gp-6-04 domain=6 type=blanks level=2 title="Parâmetros seguros no SQL"
## Desafio
Passe o valor mínimo como parâmetro, sem concatenar texto.
## Código
```python
minimo = 100
spark.sql(
    "SELECT count(*) AS n FROM samples.bakehouse.sales_transactions WHERE totalPrice >= [[:minimo]]",
    [[args]]={"minimo": minimo}).show()
```
## Peças
{minimo}, params, ?minimo, f
## Dica
Marcador nomeado com dois-pontos e o argumento que leva os valores.
## Explicação
Parâmetros evitam SQL injection e problemas com aspas. Nunca monte SQL com f-string a partir de entrada do usuário.

# @game id=gp-7-01 domain=7 type=blanks level=1 title="Onde está cada linha?"
## Desafio
Conte quantas linhas há em cada partição depois de redistribuir em 4.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
(vendas.[[repartition]](4)
       .groupBy(F.[[spark_partition_id]]().alias("particao"))
       .count().orderBy("particao").show())
```
## Peças
coalesce, partitionBy, input_file_name
## Dica
Um método redistribui com shuffle; uma função diz a partição de cada linha.
## Explicação
`repartition(n)` sem coluna distribui em rodízio: partições equilibradas. Com coluna, distribui por hash, e uma chave dominante gera skew.

# @game id=gp-7-02 domain=7 type=write level=2 title="Diminuir partições sem shuffle"
## Desafio
Reduza para 2 partições sem redistribuir os dados.
## Código
```python
vendas = spark.table("samples.bakehouse.sales_transactions")
menos = vendas.repartition(8).[[coalesce]](2)
print(menos.rdd.getNumPartitions())
```
## Aceita
- coalesce
## Dica
O método que só junta partições vizinhas.
## Explicação
`coalesce` é barato porque não faz shuffle, mas só diminui e não equilibra. Para aumentar ou equilibrar, `repartition`.

# @game id=gp-7-03 domain=7 type=blanks level=2 title="Cache que vale a pena"
## Desafio
Guarde em memória um resultado reutilizado e libere no fim.
## Código
```python
vendas = spark.table("samples.bakehouse.sales_transactions")
caras = vendas.filter("totalPrice > 100").[[cache]]()
print(caras.[[count]]())
print(caras.groupBy("product").count().count())
caras.[[unpersist]]()
```
## Peças
persist_now, save, collect, release
## Dica
Marque para guardar, uma ação materializa, e depois libere.
## Explicação
O cache é preguiçoso: só a primeira ação o preenche. Use quando o mesmo DataFrame caro alimenta várias ações. Em serverless, grave numa tabela em vez de usar cache.

# @game id=gp-7-04 domain=7 type=order level=3 title="Salting em duas etapas"
## Desafio
Monte a agregação com sal: primeiro por chave + sal, depois só por chave.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.bakehouse.sales_transactions")
r = (vendas
     .withColumn("sal", (F.rand(seed=1) * 4).cast("int"))
     .groupBy("paymentMethod", "sal")
     .agg(F.sum("totalPrice").alias("parcial"))
     .groupBy("paymentMethod")
     .agg(F.round(F.sum("parcial"), 2).alias("receita")))
r.orderBy("paymentMethod").show()
```
## Peças
```python
     .groupBy("sal")
```
## Dica
Criar o sal, agregar com ele, agregar de novo sem ele.
## Explicação
A primeira agregação divide a chave dominante em 4 pedaços (mais tarefas); a segunda junta os parciais. O resultado é idêntico ao groupBy direto.

# @game id=gp-8-01 domain=8 type=blanks level=1 title="Stream incremental agendado"
## Desafio
Processe tudo o que há de novo numa tabela e pare, guardando o progresso.
## Código
```python
q = (spark.[[readStream]].table("samples.bakehouse.sales_transactions")
     .filter("totalPrice > 200")
     .[[writeStream]]
     .option("[[checkpointLocation]]", "/Volumes/main/default/chk/jogo_py_stream")
     .trigger([[availableNow]]=True)
     .toTable("main.default.jogo_py_stream"))
q.awaitTermination()
print(spark.table("main.default.jogo_py_stream").count())
```
## Peças
read, write, once_now, savepoint
## Dica
Leitura e escrita de streaming, a memória do stream e o trigger que processa o disponível e para.
## Explicação
O checkpoint lembra o que já foi processado: rodar de novo não duplica. `availableNow` é ideal para jobs agendados: processa o backlog e desliga.

# @game id=gp-8-02 domain=8 type=write level=2 title="Auto Loader"
## Desafio
Leia arquivos CSV novos de uma pasta de forma incremental com o Auto Loader.
## Código
```python
bronze = (spark.readStream
    .format("[[cloudFiles]]")
    .option("cloudFiles.format", "csv")
    .option("header", True)
    .option("cloudFiles.schemaLocation", "/Volumes/main/default/chk/jogo_py_al_schema")
    .load("/Volumes/main/default/raw/vendas_csv"))
q = (bronze.writeStream
     .option("checkpointLocation", "/Volumes/main/default/chk/jogo_py_al")
     .trigger(availableNow=True)
     .toTable("main.default.jogo_py_bronze"))
q.awaitTermination()
print(spark.table("main.default.jogo_py_bronze").count())
```
## Aceita
- cloudFiles
## Dica
O formato do Auto Loader tem nome de "arquivos na nuvem".
## Explicação
O Auto Loader descobre só os arquivos novos, infere e evolui o schema (guardado em `schemaLocation`) e envia o que não casa para `_rescued_data`.

# @game id=gp-8-03 domain=8 type=blanks level=2 title="Janela com watermark"
## Desafio
Média de temperatura por sensor a cada 5 minutos, aceitando até 10 minutos de atraso.
## Código
```python
from pyspark.sql import functions as F
schema = "sensor STRING, temperatura DOUBLE, umidade INT, ts TIMESTAMP"
leituras = spark.readStream.schema(schema).json("/Volumes/main/default/raw/iot")
media = (leituras
         .[[withWatermark]]("ts", "10 minutes")
         .groupBy(F.[[window]]("ts", "5 minutes"), "sensor")
         .agg(F.round(F.avg("temperatura"), 1).alias("media")))
q = media.writeStream.outputMode("complete").format("memory").queryName("jogo_iot").start()
q.processAllAvailable()
spark.sql("SELECT sensor, window.start AS inicio, media FROM jogo_iot ORDER BY inicio, sensor").show(4)
```
## Peças
delay, session_window, groupByTime, lateness
## Dica
Primeiro o limite de atraso; depois agrupe por janela de tempo.
## Explicação
O watermark limita o estado: depois de 10 minutos além do maior `ts` visto, a janela fecha e eventos mais atrasados são ignorados.

# @game id=gp-8-04 domain=8 type=order level=3 title="Upsert em cada micro-lote"
## Desafio
Monte o stream que faz MERGE da última leitura de cada sensor a cada lote.
## Código
```python
from pyspark.sql import functions as F
schema = "sensor STRING, temperatura DOUBLE, umidade INT, ts TIMESTAMP"
spark.sql("CREATE TABLE IF NOT EXISTS main.default.jogo_py_ultima (sensor STRING, temperatura DOUBLE, ts TIMESTAMP)")
def upsert(lote, lote_id):
    lote.groupBy("sensor").agg(F.max_by("temperatura", "ts").alias("temperatura"), F.max("ts").alias("ts")).createOrReplaceTempView("lote_jogo")
    lote.sparkSession.sql("MERGE INTO main.default.jogo_py_ultima t USING lote_jogo s ON t.sensor = s.sensor WHEN MATCHED AND s.ts > t.ts THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
q = (spark.readStream.schema(schema).json("/Volumes/main/default/raw/iot")
     .writeStream.foreachBatch(upsert)
     .option("checkpointLocation", "/Volumes/main/default/chk/jogo_py_ultima")
     .trigger(availableNow=True).start())
q.awaitTermination()
spark.table("main.default.jogo_py_ultima").orderBy("sensor").show()
```
## Peças
```python
     .writeStream.outputMode("update").toTable("main.default.jogo_py_ultima")
```
## Dica
Schema, tabela destino, função do lote (deduplicar e MERGE), stream com foreachBatch, esperar e conferir.
## Explicação
`foreachBatch` entrega cada micro-lote como DataFrame comum, permitindo MERGE. Deduplicar por chave antes do MERGE evita o erro de várias linhas de origem para o mesmo destino.

# @game id=gp-9-01 domain=9 type=blanks level=1 title="Encadear funções de transformação"
## Desafio
Componha o pipeline com funções puras, na ordem de leitura.
## Código
```python
from pyspark.sql import functions as F
def validas(df):
    return df.filter("totalPrice > 0")
def com_dia(df):
    return df.withColumn("dia", F.to_date("dateTime"))
vendas = spark.table("samples.bakehouse.sales_transactions")
res = vendas.[[transform]](validas).[[transform]](com_dia)
res.select("transactionID", "dia").show(3)
```
## Peças
apply, map, pipe, foreach
## Dica
O método de DataFrame que recebe uma função e a aplica.
## Explicação
`df.transform(f)` é `f(df)`, mas mantém o encadeamento legível. Funções puras (DataFrame entra, DataFrame sai) são fáceis de testar.

# @game id=gp-9-02 domain=9 type=write level=2 title="Testar uma transformação"
## Desafio
Compare o resultado da função com o DataFrame esperado.
## Código
```python
from pyspark.testing import assertDataFrameEqual
def validas(df):
    return df.filter("valor > 0")
entrada = spark.createDataFrame([(1, 10.0), (2, -1.0)], "id INT, valor DOUBLE")
esperado = spark.createDataFrame([(1, 10.0)], "id INT, valor DOUBLE")
[[assertDataFrameEqual]](validas(entrada), esperado)
print("teste passou")
```
## Aceita
- assertDataFrameEqual
## Dica
A função de `pyspark.testing` que afirma que dois DataFrames são iguais.
## Explicação
Ela compara schema e linhas, ignorando a ordem por padrão, e mostra a diferença quando falha. Use schemas explícitos nos dados de teste para evitar falhas de `int` contra `bigint`.

# @game id=gp-9-03 domain=9 type=blanks level=2 title="MERGE pela API Delta"
## Desafio
Faça um upsert em Python com `DeltaTable`.
## Código
```python
from delta.tables import DeltaTable
spark.sql("CREATE OR REPLACE TABLE main.default.jogo_py_dim (id INT, cidade STRING)")
spark.sql("INSERT INTO main.default.jogo_py_dim VALUES (1, 'Recife'), (2, 'Natal')")
alvo = DeltaTable.[[forName]](spark, "main.default.jogo_py_dim")
novos = spark.createDataFrame([(2, "Fortaleza"), (3, "Olinda")], "id INT, cidade STRING")
(alvo.alias("t")
     .[[merge]](novos.alias("s"), "t.id = s.id")
     .[[whenMatchedUpdateAll]]()
     .[[whenNotMatchedInsertAll]]()
     .execute())
alvo.toDF().orderBy("id").show()
```
## Peças
forPath_table, upsert, whenMatchedDelete, insertAll
## Dica
Abra a tabela pelo nome, comece o merge e diga o que fazer com quem casa e quem não casa.
## Explicação
É o mesmo MERGE do SQL, em API fluente. Nada roda até `.execute()`. A operação gera uma nova versão no histórico da tabela.

# @game id=gp-9-04 domain=9 type=blanks level=3 title="Parametrizar e validar"
## Desafio
Leia o parâmetro do job, filtre o período e falhe se houver venda com valor inválido.
## Código
```python
from pyspark.sql import functions as F
dbutils.widgets.text("data_inicio", "2025-03-01")
data_inicio = dbutils.widgets.[[get]]("data_inicio")
recorte = (spark.table("samples.bakehouse.sales_transactions")
           .filter(F.col("dateTime") >= F.[[lit]](data_inicio).cast("timestamp")))
invalidas = recorte.filter("totalPrice <= 0").count()
if invalidas > 0:
    [[raise]] ValueError(f"{invalidas} vendas inválidas")
print("ok:", recorte.count(), "vendas desde", data_inicio)
```
## Peças
read, col, return, print
## Dica
Pegar o valor do widget, transformar em coluna constante, e interromper com uma exceção.
## Explicação
Widgets viram parâmetros do job: o mesmo notebook roda em qualquer período e ambiente. Falhar alto (`raise`) impede que dado ruim chegue à gold.
