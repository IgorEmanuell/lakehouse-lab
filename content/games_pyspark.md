# @game id=gp-1-01 domain=1 type=blanks level=1 title="Transformação ou ação?"
## Desafio
Complete o código para: manter só as vendas acima de 100, escolher as colunas `produto` e `valor_total` e, **só na última linha**, mandar o Spark processar e contar o resultado.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
caras = vendas.[[filter]](F.col("valor_total") > 100)
resumo = caras.[[select]]("produto", "valor_total")
print(resumo.[[count]]())
```
## Peças
collect, show, groupBy, take
## Dica
Filtrar linhas e escolher colunas são transformações: só anotam o plano. Contar é uma ação: manda executar. Os três nomes em inglês: "filtrar", "selecionar" e "contar".
## Explicação
Dois conceitos centrais:

- **Transformação**: um passo que entra no plano mas não lê dados ainda (o Spark é "preguiçoso", *lazy*). Devolve outro DataFrame.
- **Ação**: manda executar o plano e devolve um resultado.

O que cada parte faz:

- `from pyspark.sql import functions as F`: traz as funções do Spark com o apelido `F`.
- `vendas.filter(F.col("valor_total") > 100)`: mantém as vendas acima de 100. `F.col("...")` aponta para uma coluna.
- `caras.select("produto", "valor_total")`: escolhe duas colunas.
- `resumo.count()`: a ação; conta as linhas. `print(...)` mostra o número.

Nada é lido até o `count()`. Quando a ação chega, o otimizador do Spark (o *Catalyst*) olha o plano inteiro e o melhora: por exemplo, lê só as colunas necessárias e aplica o filtro já na leitura.

Por que não as outras peças: `collect`, `show` e `take` são ações que trazem ou mostram linhas, e no meio do código forçariam processamento antes da hora; `groupBy` agrupa, não filtra nem seleciona.

# @game id=gp-1-02 domain=1 type=blanks level=1 title="Schema explícito"
## Desafio
Crie um DataFrame com um **schema definido por você**: a coluna `produto` como texto e a coluna `qtd` como número inteiro. Complete os tipos que descrevem a estrutura, cada campo e o tipo inteiro.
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
Um schema é uma "estrutura" (em inglês, *struct*) feita de "campos" (*fields*). O tipo inteiro é "inteiro" em inglês, seguido de *Type*.
## Explicação
O que cada parte faz:

- `from pyspark.sql.types import ...`: traz as classes de tipos do Spark.
- `StructType([...])`: o schema inteiro, a "estrutura" da tabela. Recebe uma **lista** (entre colchetes) de campos.
- `StructField("produto", StringType(), True)`: um campo (coluna). Os três valores são: o nome, o tipo e se aceita nulo (`True` = aceita).
- `StringType()` é texto; `IntegerType()` é número inteiro. Os parênteses `()` criam o tipo.
- `spark.createDataFrame([("pão", 3), ("café", 1)], schema)`: cria o DataFrame com duas linhas, seguindo o schema.
- `df.printSchema()`: mostra `produto: string` e `qtd: integer`.

Sem schema, o Spark adivinha os tipos, e para números inteiros do Python escolhe `bigint` (inteiro grande), não `int`. Com o schema, você controla nomes, tipos e se aceitam nulo. A forma curta equivalente é o texto `"produto STRING, qtd INT"`.

Por que não as outras peças: `ArrayType` é para listas; `Row` representa uma linha, não um schema; `LongType` é o inteiro grande (`bigint`); `Schema` não é uma classe do PySpark.

# @game id=gp-1-03 domain=1 type=write level=2 title="Valor fixo numa coluna"
## Desafio
Crie a coluna `origem` com o texto fixo `"loja"` em todas as linhas. Complete a função que transforma um valor fixo em coluna.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
vendas.select("id_transacao", F.[[lit]]("loja").alias("origem")).show(3)
```
## Aceita
- lit
## Dica
A função tem três letras e é a abreviação de "literal" (um valor escrito diretamente no código).
## Explicação
O que cada parte faz:

- `F.lit("loja")`: cria uma coluna em que todas as linhas valem `"loja"`.
- `.alias("origem")`: dá o nome `origem` à coluna.
- `vendas.select("id_transacao", ...)`: escolhe o `id_transacao` e a coluna nova.
- `.show(3)`: mostra 3 linhas, em texto.

Por que `lit` é necessário: dentro de `select`, um texto solto como `"loja"` é entendido como o **nome** de uma coluna. Sem `F.lit`, o Spark procuraria uma coluna chamada `loja` e daria erro dizendo que ela não existe.

# @game id=gp-1-04 domain=1 type=blanks level=2 title="Condição com when"
## Desafio
Crie a classificação `faixa`: **"alta"** a partir de 150, **"média"** a partir de 50, e **"baixa"** no resto. Depois conte quantas vendas caem em cada faixa.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
faixa = (F.[[when]](F.col("valor_total") >= 150, "alta")
          .[[when]](F.col("valor_total") >= 50, "média")
          .[[otherwise]]("baixa"))
vendas.groupBy(faixa.alias("faixa")).count().show()
```
## Peças
if_, case, else_, elif_
## Dica
É o CASE WHEN do SQL em PySpark: comece com "quando" (em inglês), encadeie outro "quando" e termine com "senão", que em PySpark se escreve como "de outra forma" em inglês.
## Explicação
O que cada parte faz:

- `F.when(F.col("valor_total") >= 150, "alta")`: "quando o valor for 150 ou mais, use 'alta'".
- `.when(F.col("valor_total") >= 50, "média")`: testado só se a primeira condição falhou.
- `.otherwise("baixa")`: o valor para o resto. Sem ele, as linhas que não casam com nenhuma condição ficam nulas.
- Os parênteses em volta permitem escrever a expressão em várias linhas. O resultado vai para a variável `faixa`.
- `vendas.groupBy(faixa.alias("faixa")).count().show()`: agrupa pela expressão (com o nome `faixa`), conta e mostra.

As condições são avaliadas **na ordem**, e a primeira verdadeira vence. Por isso a faixa maior vem primeiro.

Por que não as outras peças: `if_`, `case`, `else_` e `elif_` não existem no PySpark; a dupla é `when` e `otherwise`.

# @game id=gp-2-01 domain=2 type=blanks level=1 title="Criar e renomear colunas"
## Desafio
Crie a coluna `dia` (só a data, sem a hora) a partir de `data_hora`, e **renomeie** `valor_total` para `valor`. Complete o método que cria coluna, a função que extrai a data e o método que renomeia.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
df = (vendas
      .[[withColumn]]("dia", F.[[to_date]]("data_hora"))
      .[[withColumnRenamed]]("valor_total", "valor")
      .select("id_transacao", "dia", "valor"))
df.show(3)
```
## Peças
alias, rename, date_trunc, addColumn
## Dica
Um método "com coluna" cria ou substitui uma coluna. A função "para data" tira a hora. O outro método é "com coluna renomeada", em inglês.
## Explicação
O que cada parte faz:

- `.withColumn("dia", F.to_date("data_hora"))`: cria a coluna `dia`. `F.to_date` converte data e hora só em data (`2025-03-17 14:05` vira `2025-03-17`).
- `.withColumnRenamed("valor_total", "valor")`: troca o nome da coluna: primeiro o nome antigo, depois o novo.
- `.select("id_transacao", "dia", "valor")`: escolhe as colunas finais.
- `df.show(3)`: mostra 3 linhas.

Detalhes úteis: `withColumn` com um nome que **já existe** substitui a coluna. Para criar várias de uma vez, `withColumns({"a": ..., "b": ...})` recebe um **dicionário** (pares nome: valor entre chaves) e é mais eficiente que vários `withColumn` seguidos.

Por que não as outras peças: `alias` dá nome dentro de um `select`, não é método de DataFrame para criar coluna; `rename` e `addColumn` não existem; `date_trunc` arredonda para o início de um período, mas mantém a hora.

# @game id=gp-2-02 domain=2 type=blanks level=2 title="Tratar nulos"
## Desafio
Trate os nulos: preencha o **cupom** ausente com `"SEM"` e **descarte** as linhas sem `valor`. Complete o método que preenche e o que descarta.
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
"Preencher" nulos e "descartar" nulos: os nomes em inglês terminam com "na" (de *not available*, não disponível).
## Explicação
O que cada parte faz:

- `spark.createDataFrame([...], "pedido INT, cupom STRING, valor DOUBLE")`: três pedidos; `None` é nulo.
- `df.fillna({"cupom": "SEM"})`: troca os nulos pelos valores indicados. O **dicionário** `{"cupom": "SEM"}` liga a coluna (`cupom`) ao valor de preenchimento (`"SEM"`). Só a coluna listada é afetada.
- `.dropna(subset=["valor"])`: remove as linhas que têm nulo na coluna `valor`. `subset` recebe uma **lista** de colunas a olhar.
- `limpo.show()`: mostra o resultado.

O resultado tem 2 linhas: o pedido 1 (`PROMO`) e o pedido 2 (`SEM`). O pedido 3 saiu porque não tinha valor.

Sem `subset`, o `dropna` remove a linha se **qualquer** coluna for nula. `fillna` também se escreve `na.fill`, e `dropna` também se escreve `na.drop`.

Por que não as outras peças: `replace` troca valores, mas não nulos; `filter` exigiria uma condição como `F.col("valor").isNotNull()`; `isNull` é um teste, não um método de DataFrame; `drop` remove **colunas**, não linhas.

# @game id=gp-2-03 domain=2 type=write level=2 title="Ler CSV com opções"
## Desafio
Leia os CSVs de vendas usando a **primeira linha como cabeçalho** (os nomes das colunas). Complete o nome da opção.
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
A opção é a palavra "cabeçalho" em inglês.
## Explicação
O que cada parte faz:

- `spark.read`: o leitor de arquivos.
- `.option("header", True)`: diz que a primeira linha traz os nomes das colunas.
- `.csv(pasta)`: lê todos os CSVs da pasta.
- `print(df.columns)`: mostra a lista com os nomes das colunas.

Sem `header`, as colunas se chamariam `_c0`, `_c1`... e a linha do cabeçalho entraria como se fosse uma venda.

Na vida real, passe também um **schema explícito** (os tipos escritos por você). A alternativa, `inferSchema`, faz o Spark ler os dados uma vez a mais só para adivinhar os tipos.

# @game id=gp-2-04 domain=2 type=order level=3 title="Gravar uma tabela silver"
## Desafio
Ordene o código que lê o CSV bruto, converte o valor para número, remove vendas duplicadas, grava uma tabela Delta **substituindo** o conteúdo e confere a contagem. Uma das linhas é armadilha.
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
Importar, ler, converter o tipo e deduplicar, gravar como tabela e conferir.
## Explicação
O que cada linha faz:

- `bruto = spark.read.option("header", True).csv(pasta)`: lê o CSV com cabeçalho. Sem schema, tudo chega como texto.
- `.withColumn("valor", F.col("valor").cast("double"))`: `cast("double")` converte o texto em número decimal.
- `.dropDuplicates(["id_venda"])`: mantém uma linha por `id_venda`.
- `silver.write.mode("overwrite").saveAsTable("...")`: grava como tabela. `mode("overwrite")` substitui o conteúdo, de modo que rodar duas vezes não duplica os dados. `saveAsTable` registra a tabela no Unity Catalog, em formato Delta, o padrão do Databricks.
- `print(spark.table(...).count())`: lê a tabela gravada e mostra quantas linhas tem.

Por que a linha errada falha: `write.mode("append").csv("main.default...")` grava **arquivos CSV** numa pasta com esse nome, sem criar tabela; e o `append` acrescentaria dados a cada execução, duplicando.

# @game id=gp-3-01 domain=3 type=blanks level=1 title="Agrupar e agregar"
## Desafio
Para cada **forma de pagamento**, calcule: número de vendas, receita total e **ticket médio** (o valor médio por venda). Complete o agrupamento, o método de agregar e as funções de soma e média.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
(vendas.[[groupBy]]("forma_pagamento")
       .[[agg]](F.count("*").alias("vendas"),
            F.round(F.[[sum]]("valor_total"), 2).alias("receita"),
            F.round(F.[[avg]]("valor_total"), 2).alias("ticket_medio"))
       .show())
```
## Peças
partitionBy, select, total, mean_of
## Dica
Agrupe, depois passe várias agregações de uma vez ao método "agregar" (três letras). A soma tem três letras e a média também (de *average*).
## Explicação
O que cada parte faz:

- `vendas.groupBy("forma_pagamento")`: um grupo por forma de pagamento.
- `.agg(...)`: calcula várias agregações, separadas por vírgula, numa passada só pelos dados.
- `F.count("*").alias("vendas")`: conta as linhas do grupo.
- `F.sum("valor_total")`: soma os valores.
- `F.avg("valor_total")`: a média dos valores.
- `F.round(..., 2)`: arredonda para **2 casas decimais**. O primeiro valor é o número; o segundo, as casas.
- `.alias("receita")`, `.alias("ticket_medio")`: os nomes das colunas. Sem `alias`, a coluna se chamaria `round(sum(valor_total), 2)`.
- `.show()`: mostra o resultado, uma linha por forma de pagamento.

Os parênteses externos permitem quebrar o encadeamento em várias linhas.

Por que não as outras peças: `partitionBy` é de janelas ou de gravação, não agrupa para agregar; `select` só escolhe colunas; `total` e `mean_of` não existem (o sinônimo de `avg` é `mean`).

# @game id=gp-3-02 domain=3 type=blanks level=2 title="O mais recente de cada cliente"
## Desafio
Fique só com a **última compra de cada cliente**. Complete a janela (separada por cliente e ordenada da compra mais nova para a mais velha) e a função que numera as linhas.
## Código
```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window
vendas = spark.table("samples.padaria.vendas")
w = Window.[[partitionBy]]("id_cliente").[[orderBy]](F.desc("data_hora"))
ultima = (vendas
          .withColumn("rn", F.[[row_number]]().over(w))
          .filter("rn = 1")
          .drop("rn"))
print(ultima.count(), "clientes")
```
## Peças
groupBy, sort, rank_all, first
## Dica
A janela é "particionada por" cliente e "ordenada por" data decrescente. A função dá o "número da linha" (em inglês, com sublinhado).
## Explicação
Uma **função de janela** calcula algo para cada linha olhando um grupo de linhas relacionadas (a "janela").

O que cada parte faz:

- `from pyspark.sql.window import Window`: traz a ferramenta de janelas.
- `Window.partitionBy("id_cliente")`: cada cliente é uma janela separada.
- `.orderBy(F.desc("data_hora"))`: dentro da janela, da compra mais nova para a mais velha.
- `F.row_number().over(w)`: numera 1, 2, 3... as linhas de cada janela. A compra mais recente recebe 1.
- `.withColumn("rn", ...)`: guarda o número na coluna `rn`.
- `.filter("rn = 1")`: fica só com a primeira de cada cliente (o filtro foi escrito em SQL, o que o `filter` aceita).
- `.drop("rn")`: remove a coluna auxiliar.
- `print(ultima.count(), "clientes")`: mostra quantos clientes há, um por linha.

É o padrão de deduplicação "mantenha o último", usado em **CDC** (*change data capture*, a captura de mudanças de um sistema de origem) e em cadastros.

Por que não as outras peças: `groupBy` e `sort` não definem janela; `rank_all` não existe; `first` é uma agregação que, sem ordem garantida, pega qualquer linha.

# @game id=gp-3-03 domain=3 type=write level=2 title="Comparar com a linha anterior"
## Desafio
Para cada dia, traga na mesma linha a **receita do dia anterior**. Complete a função de janela que busca o valor da linha anterior.
## Código
```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window
diaria = (spark.table("samples.padaria.vendas")
          .groupBy(F.to_date("data_hora").alias("dia"))
          .agg(F.round(F.sum("valor_total"), 2).alias("receita")))
w = Window.orderBy("dia")
diaria.withColumn("anterior", F.[[lag]]("receita").over(w)).orderBy("dia").show(4)
```
## Aceita
- lag
## Dica
A função que "olha para trás" tem o nome de "atraso" em inglês, com três letras.
## Explicação
O que cada parte faz:

- `.groupBy(F.to_date("data_hora").alias("dia"))`: agrupa por dia (`to_date` tira a hora).
- `.agg(F.round(F.sum("valor_total"), 2).alias("receita"))`: soma do dia, com 2 casas decimais.
- `w = Window.orderBy("dia")`: uma janela ordenada por dia, com todas as linhas.
- `F.lag("receita").over(w)`: pega a receita da linha anterior nessa ordem.
- `.withColumn("anterior", ...)`: guarda na coluna `anterior`.
- `.orderBy("dia").show(4)`: mostra os 4 primeiros dias.

O primeiro dia fica com `anterior` nulo, porque não há dia antes dele.

`F.lag(col, 1)` olha 1 linha para trás (o 1 é o padrão); `F.lead` olha para a frente.

Cuidado: uma janela **sem** `partitionBy` coloca todas as linhas num único pedaço, processado por uma só máquina. Tudo bem para poucas linhas já agregadas (uma por dia), mas é ruim para milhões de linhas brutas.

# @game id=gp-3-04 domain=3 type=order level=3 title="Tabela dinâmica"
## Desafio
Ordene o código que monta uma **tabela dinâmica**: uma linha por produto e uma coluna de receita para cada forma de pagamento. Uma das linhas é armadilha.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
tabela = (vendas
          .groupBy("produto")
          .pivot("forma_pagamento", ["pix", "cartao", "dinheiro"])
          .agg(F.sum("valor_total")))
tabela.orderBy("produto").show(4)
```
## Peças
```python
          .pivot("produto")
```
## Dica
Agrupe pelo que vira **linha**, "gire" (*pivot*) pelo que vira **coluna** e, por fim, agregue o que vai nas células.
## Explicação
O que cada linha faz:

- `vendas.groupBy("produto")`: cada produto vira uma linha.
- `.pivot("forma_pagamento", ["pix", "cartao", "dinheiro"])`: cada forma de pagamento da lista vira uma coluna.
- `.agg(F.sum("valor_total"))`: a receita de cada combinação produto × forma de pagamento vai na célula.
- `tabela.orderBy("produto").show(4)`: ordena por produto e mostra 4 linhas.

Passar a lista de valores no `pivot` evita que o Spark faça uma consulta extra só para descobrir quais valores existem, e fixa a ordem das colunas.

Por que a linha errada não serve: `.pivot("produto")` transformaria os **produtos** em colunas, mas eles já são as linhas, por causa do `groupBy("produto")`.

# @game id=gp-4-01 domain=4 type=blanks level=1 title="Juntar pelo nome da chave"
## Desafio
Junte vendas e lojas pela coluna `id_franquia`, de forma que o resultado tenha **uma única** coluna `id_franquia`. Complete o método, a chave (pelo nome) e o tipo de junção.
## Código
```python
vendas = spark.table("samples.padaria.vendas")
lojas = spark.table("samples.padaria.franquias")
j = vendas.[[join]](lojas, [["id_franquia"]], [["inner"]])
j.select("id_franquia", "produto", "nome").show(3)
```
## Peças
union, "left_anti", vendas.id_franquia == lojas.id_franquia
## Dica
O método é "juntar" em inglês. A chave vai como **texto** com o nome da coluna, entre aspas. O tipo que mantém só as linhas com par dos dois lados é "interno" em inglês, também entre aspas.
## Explicação
O que cada parte faz:

- `vendas.join(lojas, "id_franquia", "inner")`: junta cada venda com a sua loja. O segundo valor é a **chave**, passada pelo nome; o terceiro é o tipo de join.
- `"inner"`: só ficam vendas que têm loja correspondente (é o padrão).
- `j.select("id_franquia", "produto", "nome").show(3)`: mostra 3 linhas com o código, o produto (das vendas) e o nome (da loja).

Por que passar a chave pelo nome: com o nome, o Spark entende que as duas colunas são a mesma e mantém **uma** só `id_franquia`. Com uma condição como `vendas.id_franquia == lojas.id_franquia`, as duas colunas ficam no resultado, e pedir `"id_franquia"` no `select` daria erro de **ambiguidade** (o Spark não saberia de qual tabela).

Por que não as outras peças: `union` empilha linhas; `"left_anti"` traria só vendas **sem** loja, sem colunas da loja; a condição `vendas.id_franquia == lojas.id_franquia` duplicaria a coluna e quebraria o `select`.

# @game id=gp-4-02 domain=4 type=write level=2 title="Quem não tem par"
## Desafio
Liste as lojas que **não têm nenhuma** avaliação. Complete o tipo de join que devolve só as linhas da esquerda **sem** correspondência na direita.
## Código
```python
lojas = spark.table("samples.padaria.franquias")
avaliacoes = spark.table("samples.padaria.avaliacoes")
lojas.join(avaliacoes, "id_franquia", "[[left_anti]]").select("id_franquia", "nome").show()
```
## Aceita
- left_anti
- leftanti
- anti
## Dica
A palavra "anti" (contra) vem depois do lado: "esquerda" em inglês, com sublinhado no meio.
## Explicação
Num join, a tabela de onde ele sai (`lojas`) é a **esquerda**; a passada entre parênteses (`avaliacoes`) é a **direita**.

O que cada parte faz:

- `lojas.join(avaliacoes, "id_franquia", "left_anti")`: mantém só as lojas cujo `id_franquia` **não** aparece nas avaliações.
- `.select("id_franquia", "nome").show()`: mostra o código e o nome.

`left_anti` não traz colunas da direita e nunca repete linhas. Seu irmão, `left_semi`, devolve as lojas que **têm** avaliação, também sem repetir. As grafias `leftanti` e `anti` também são aceitas pelo Spark.

# @game id=gp-4-03 domain=4 type=blanks level=2 title="Empilhar pelo nome"
## Desafio
Empilhe dois DataFrames que têm as colunas em **ordem diferente**, sendo que um deles tem uma coluna a mais (`cupom`). Complete o método que casa as colunas pelo nome e o parâmetro que permite colunas ausentes.
## Código
```python
a = spark.createDataFrame([(1, "loja")], "id INT, canal STRING")
b = spark.createDataFrame([("app", 2, "PROMO")], "canal STRING, id INT, cupom STRING")
a.[[unionByName]](b, [[allowMissingColumns]]=True).show()
```
## Peças
union, unionAll, fillMissing
## Dica
O método é "união pelo nome", em inglês e em uma palavra só. O parâmetro é "permitir colunas ausentes", também numa palavra só.
## Explicação
O que cada parte faz:

- `a`: uma linha com as colunas `id`, `canal`.
- `b`: uma linha com as colunas `canal`, `id`, `cupom`.
- `a.unionByName(b, allowMissingColumns=True)`: empilha as linhas de `b` embaixo das de `a`, casando as colunas pelo **nome**. `allowMissingColumns=True` permite que uma coluna exista só de um lado; onde ela falta, o valor fica NULL.
- `.show()`: mostra duas linhas: `(1, loja, NULL)` e `(2, app, PROMO)`.

Por que não as outras peças: `union` e `unionAll` casam as colunas pela **posição**, misturariam `id` com `canal` e falhariam com números diferentes de colunas; `fillMissing` não existe.

# @game id=gp-4-04 domain=4 type=blanks level=3 title="Broadcast da dimensão"
## Desafio
Garanta que a tabela pequena de lojas seja **copiada para todas as máquinas de trabalho**, evitando mover a tabela de vendas, e confira no plano de execução. Complete a função que marca a tabela pequena e o método que mostra o plano.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
lojas = spark.table("samples.padaria.franquias")
vendas.join(F.[[broadcast]](lojas), "id_franquia").groupBy("estado").count().[[explain]]()
```
## Peças
cache, persist, show, repartition
## Dica
A função significa "transmitir para todos" em inglês. O método que imprime o plano é o verbo "explicar".
## Explicação
O que cada parte faz:

- `F.broadcast(lojas)`: marca a tabela de lojas para ser copiada inteira para cada **executor** (máquina de trabalho).
- `vendas.join(..., "id_franquia")`: junta pela chave.
- `.groupBy("estado").count()`: conta vendas por estado.
- `.explain()`: imprime o plano de execução em vez de rodar. Nele aparece `BroadcastHashJoin`.

Com o broadcast, as vendas não passam por *shuffle* (a troca de dados entre máquinas): cada executor junta as vendas que já tem com sua cópia das lojas.

Use para **dimensões pequenas** (tabelas descritivas, como lojas e produtos). Transmitir uma tabela grande estoura a memória do driver (o computador coordenador, que monta a cópia) e dos executores.

Por que não as outras peças: `cache` e `persist` guardam em memória, sem mudar o tipo de join; `show` mostra linhas, não o plano; `repartition` redistribui os dados com shuffle.

# @game id=gp-5-01 domain=5 type=blanks level=1 title="Navegar no JSON aninhado"
## Desafio
Os eventos estão num arquivo **JSON formatado em várias linhas**. Leia o arquivo corretamente e traga o nome do usuário e o sistema do dispositivo, que ficam em campos aninhados (um dentro do outro). Complete a opção de leitura e o caminho até o nome.
## Código
```python
from pyspark.sql import functions as F
eventos = spark.read.option("[[multiLine]]", True).json("/Volumes/main/default/raw/eventos")
eventos.select("evento_id", "[[usuario.nome]]", F.col("usuario.dispositivo.so").alias("so")).show()
```
## Peças
header, usuario[nome], nome
## Dica
A opção diz que cada registro ocupa "várias linhas" (em inglês, numa palavra só, com L maiúsculo). Campos de dentro de outros são acessados com ponto.
## Explicação
**JSON** é um formato de texto que guarda dados como pares "nome: valor", que podem ter outros pares dentro, por exemplo `{"usuario": {"nome": "Ana", "dispositivo": {"so": "iOS"}}}`. No Spark, cada nível vira uma *struct* (uma coluna com campos dentro).

O que cada parte faz:

- `spark.read.option("multiLine", True).json(pasta)`: lê JSON em que cada registro ocupa várias linhas do arquivo.
- `"usuario.nome"`: o ponto desce um nível: o campo `nome` de dentro de `usuario`. A coluna resultante se chama `nome`.
- `F.col("usuario.dispositivo.so").alias("so")`: desce dois níveis e dá o nome `so` (sistema operacional) à coluna.
- `.show()`: mostra o resultado.

Sem `multiLine`, o leitor espera **um objeto JSON por linha** do arquivo. Com o JSON formatado em várias linhas, ele não entenderia os pedaços e mandaria o texto para a coluna `_corrupt_record` (registro corrompido).

Por que não as outras peças: `header` é opção de CSV; `usuario[nome]` não é um nome de coluna válido para chegar ao campo; `nome` sozinho não existe no nível de cima.

# @game id=gp-5-02 domain=5 type=write level=1 title="Um item por linha"
## Desafio
Cada pedido tem uma lista `itens`. Gere **uma linha por item** de cada pedido. Complete a função que transforma lista em linhas.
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
A função tem o nome do verbo "explodir" em inglês.
## Explicação
Um **array** é uma lista de valores numa única célula; aqui, cada item é uma *struct* (uma "ficha" com campos como `id_produto` e `qtd`).

O que cada parte faz:

- `F.explode("itens")`: cria uma linha para cada elemento da lista, repetindo `id_pedido` em cada uma.
- `.alias("item")`: dá o nome `item` à coluna gerada.
- `itens.select("id_pedido", "item.id_produto", "item.qtd")`: o ponto entra nos campos do item.
- `.show(4)`: mostra 4 linhas.

`explode` descarta pedidos cuja lista está vazia ou nula. `explode_outer` (também aceita aqui) os mantém, com o item nulo; use-o quando não quiser perder pedidos.

# @game id=gp-5-03 domain=5 type=blanks level=2 title="JSON dentro de uma coluna de texto"
## Desafio
A coluna `payload` é um **texto** com JSON dentro. Converta esse texto em colunas de verdade usando um schema. Complete a função de conversão, o argumento com o schema e a expressão que expande todos os campos.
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
A função converte "a partir de JSON" (em inglês, com sublinhado). O segundo argumento é a variável que guarda o schema. Para expandir todos os campos de uma struct, use o apelido dela seguido de ponto e asterisco.
## Explicação
O que cada parte faz:

- `bruto = spark.createDataFrame([(...,)], ["payload"])`: cria um DataFrame de uma linha e uma coluna, `payload`, contendo o texto `{"pedido": 1, "uf": "PE", "valor": 9.5}`. O texto vem entre aspas simples porque tem aspas duplas dentro. A vírgula antes do `)` indica uma linha (tupla) com um valor só; sem ela, os parênteses seriam só um agrupamento. A lista `["payload"]` dá o nome da coluna.
- `schema = "pedido INT, uf STRING, valor DOUBLE"`: os campos esperados e seus tipos.
- `F.from_json("payload", schema)`: lê o texto JSON e devolve uma *struct* (uma coluna com campos dentro) seguindo o schema.
- `.alias("p")`: chama essa struct de `p`.
- `.select("p.*")`: o asterisco depois do ponto quer dizer "todos os campos de `p`", cada um como coluna própria: `pedido`, `uf`, `valor`.
- `.show()`: mostra uma linha com as três colunas.

Com schema explícito, campos ausentes no JSON viram NULL em vez de quebrar o processamento.

Por que não as outras peças: `to_json` faz o contrário (struct para texto); `get_json_object` extrai um campo por vez, sem schema; `json_tuple` extrai vários campos, mas todos como texto; `p` sozinho manteria a struct numa coluna só, sem expandir.

# @game id=gp-5-04 domain=5 type=blanks level=3 title="Calcular dentro do array"
## Desafio
Sem transformar a lista em linhas, calcule o **total de cada pedido** e se ele tem **algum item com preço acima de 50**. Complete a função que acumula valores e a função que pergunta "existe algum?".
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
Uma função "agrega" (acumula) os itens a partir de um valor inicial; a outra é o verbo "existe" em inglês.
## Explicação
Uma **lambda** é uma função pequena, sem nome, escrita na hora: `lambda i: i["preco_unit"] > 50` quer dizer "para cada item `i`, responda se o preço dele passa de 50". Antes dos dois-pontos ficam as entradas; depois, o resultado.

O que cada parte faz:

- `F.aggregate("itens", F.lit(0.0), lambda acc, i: acc + i["qtd"] * i["preco_unit"])`: percorre a lista acumulando. Começa em `0.0` (`F.lit` transforma o número em coluna). Para cada item `i`, soma `qtd × preco_unit` ao acumulado `acc`. O resultado é o total do pedido.
- `i["qtd"]`: pega o campo `qtd` do item, usando colchetes e o nome entre aspas.
- `F.exists("itens", lambda i: i["preco_unit"] > 50)`: verdadeiro se **pelo menos um** item satisfaz a condição.
- `.alias("total")`, `.alias("tem_caro")`: os nomes das colunas.
- `.show(4)`: mostra 4 pedidos.

Essas lambdas **não** rodam em Python: o Spark as traduz para expressões dele, que rodam no motor. Por isso são tão rápidas quanto funções nativas, e evitam o caminho caro de `explode` seguido de `groupBy`.

Por que não as outras peças: `sum` soma uma coluna inteira, não percorre a lista de uma linha; `explode` cria linhas; `any` e `reduce_by` não são funções do PySpark com esse papel.

# @game id=gp-6-01 domain=6 type=blanks level=1 title="Declarar uma UDF"
## Desafio
Crie uma **UDF** (função escrita em Python pelo usuário, para usar no Spark) que conta os dígitos de um texto, que devolve um **número inteiro** e que **trata nulos** sem quebrar. Complete o decorador, o tipo devolvido e o teste de nulo.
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
O decorador é `@F.` seguido da sigla de "função definida pelo usuário" em inglês. O tipo inteiro é a abreviação de três letras. Em Python, o teste de nulo se escreve com "é" e `None`.
## Explicação
O que cada parte faz:

- `@F.udf(returnType="int")`: um **decorador** (a linha com `@` logo acima de uma função) que transforma a função Python logo abaixo numa UDF do Spark. `returnType="int"` diz que ela devolve inteiro.
- `def digitos(texto):`: define a função, que recebe um texto.
- `if texto is None: return None`: se o texto for nulo, devolve nulo. `is None` é o jeito certo de testar nulo em Python.
- `return sum(c.isdigit() for c in texto)`: `for c in texto` quer dizer "para cada caractere `c` do texto". Para cada um, `c.isdigit()` responde verdadeiro (que conta como 1) se for dígito, ou falso (que conta como 0). `sum` soma tudo. Resultado: quantos dígitos há.
- O recuo (os espaços à esquerda) mostra o que pertence a quê: as linhas recuadas abaixo do `def` são o corpo da função, e o `return None` recuado abaixo do `if` só roda quando a condição é verdadeira.
- `spark.createDataFrame([("a1b2",), (None,)], "s STRING")`: duas linhas; a vírgula em `("a1b2",)` indica uma tupla (linha) de um valor só.
- `digitos("s").alias("n")`: aplica a UDF à coluna `s`.

O resultado: `a1b2` com `n = 2`, e a linha nula com `n` nulo.

Sem o teste de `None`, a função tentaria percorrer um nulo, lançaria um erro do Python e o job falharia. Sem `returnType`, o resultado seria texto, o tipo padrão das UDFs.

Por que não as outras peças: `pandas_udf` é outro tipo de UDF, que recebe lotes de dados; `string` seria o tipo errado; `== None` funciona em Python, mas a forma correta e recomendada é `is None`; `lambda` não é decorador.

# @game id=gp-6-02 domain=6 type=order level=2 title="Prefira a função nativa"
## Desafio
Ordene o código da versão **nativa** (sem UDF) da classificação por faixa de valor. Uma das linhas é armadilha: uma UDF que faz o mesmo de forma mais lenta.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
faixa = (F.when(F.col("valor_total") >= 150, "alta")
          .when(F.col("valor_total") >= 50, "média")
          .otherwise("baixa"))
vendas.groupBy(faixa.alias("faixa")).count().show()
```
## Peças
```python
faixa = F.udf(lambda v: "alta" if v >= 150 else "baixa")("valor_total")
```
## Dica
Importar, ler a tabela, montar a expressão com `when` e `otherwise`, agrupar e contar.
## Explicação
O que cada linha faz:

- `from pyspark.sql import functions as F` e `vendas = spark.table(...)`: preparação.
- `faixa = (F.when(...).when(...).otherwise("baixa"))`: a classificação em faixas, com funções nativas do Spark.
- `vendas.groupBy(faixa.alias("faixa")).count().show()`: conta vendas por faixa.

Como ler a linha armadilha: `lambda v: "alta" if v >= 150 else "baixa"` é uma função sem nome que recebe `v` e devolve `"alta"` **se** (`if`) `v` for 150 ou mais, **senão** (`else`) `"baixa"`. `F.udf(...)` transforma essa lambda numa UDF, e o `("valor_total")` logo depois aplica a UDF à coluna `valor_total`.

Por que preferir a versão nativa: ela roda inteira dentro do motor do Spark, e o otimizador enxerga o que ela faz. Uma **UDF** Python é uma "caixa-preta": cada linha precisa ser enviada ao Python e voltar, o que é bem mais lento, e o otimizador não consegue melhorá-la.

Por que a linha errada não serve: `F.udf(lambda v: "alta" if v >= 150 else "baixa")("valor_total")` cria uma UDF com uma **lambda** (função sem nome), que além de lenta só tem duas faixas, sem "média". Use UDF só quando não existe função pronta.

# @game id=gp-6-03 domain=6 type=write level=2 title="Do DataFrame para o SQL"
## Desafio
Registre o DataFrame filtrado como uma **view temporária** (um nome que o SQL enxerga), para consultá-lo em SQL logo depois. Complete o método.
## Código
```python
vendas = spark.table("samples.padaria.vendas")
vendas.filter("forma_pagamento = 'pix'").[[createOrReplaceTempView]]("jogo_vendas_pix")
spark.sql("SELECT count(*) AS n FROM jogo_vendas_pix").show()
```
## Aceita
- createOrReplaceTempView
## Dica
O nome do método diz, em inglês e numa palavra só: "criar ou substituir view temporária".
## Explicação
O que cada parte faz:

- `vendas.filter("forma_pagamento = 'pix'")`: mantém as vendas no pix (a condição foi escrita em SQL, dentro de aspas duplas; o texto `'pix'` usa aspas simples).
- `.createOrReplaceTempView("jogo_vendas_pix")`: dá ao DataFrame o nome `jogo_vendas_pix`, que pode ser usado em SQL. Se o nome já existir, ele é substituído.
- `spark.sql("SELECT count(*) AS n FROM jogo_vendas_pix").show()`: consulta a view em SQL e mostra quantas vendas no pix existem.

A view temporária vive **só na sessão** atual e **não grava nada**: é só um nome para o plano do DataFrame. Python e SQL viram o mesmo plano otimizado, então não há diferença de desempenho.

# @game id=gp-6-04 domain=6 type=blanks level=2 title="Parâmetros seguros no SQL"
## Desafio
Passe o valor mínimo para a consulta como **parâmetro**, sem colar o número dentro do texto do SQL. Complete o marcador e o nome do argumento que leva os valores.
## Código
```python
minimo = 100
spark.sql(
    "SELECT count(*) AS n FROM samples.padaria.vendas WHERE valor_total >= [[:minimo]]",
    [[args]]={"minimo": minimo}).show()
```
## Peças
{minimo}, params, ?minimo, f
## Dica
O marcador é dois-pontos seguido do nome. O argumento com os valores se chama "argumentos" em inglês, abreviado.
## Explicação
O que cada parte faz:

- `minimo = 100`: guarda o número na variável.
- `WHERE valor_total >= :minimo`: `:minimo` é um **marcador de parâmetro**, um lugar reservado que o Spark preenche com o valor.
- `args={"minimo": minimo}`: um **dicionário** (pares chave: valor, entre chaves) que liga o nome do marcador (`"minimo"`) ao valor da variável.
- `.show()`: mostra a contagem de vendas com valor de pelo menos 100.

Por que usar parâmetros: montar o SQL juntando textos, como numa *f-string* (`f"... >= {minimo}"`, que encaixa o valor da variável no texto), deixa a porta aberta para **SQL injection** (alguém mal-intencionado injetar comandos através do valor) e quebra com valores que têm aspas. Com o marcador, o valor é sempre tratado como **dado**.

Por que não as outras peças: `{minimo}` só funciona dentro de uma f-string, que é justamente o que se quer evitar; `params` não é o nome do argumento; `?minimo` não é sintaxe válida (o `?` sozinho é um marcador sem nome, usado com uma lista); `f` é o prefixo das f-strings.

# @game id=gp-7-01 domain=7 type=blanks level=1 title="Onde está cada linha?"
## Desafio
Redistribua as vendas em **4 partições** (pedaços processados em paralelo) e conte quantas linhas ficaram em cada uma. Complete o método que redistribui e a função que diz a partição de cada linha.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
(vendas.[[repartition]](4)
       .groupBy(F.[[spark_partition_id]]().alias("particao"))
       .count().orderBy("particao").show())
```
## Peças
coalesce, partitionBy, input_file_name
## Dica
Um método "reparticiona" com *shuffle*. A função devolve o "id da partição do Spark", em inglês e com sublinhados.
## Explicação
Uma **partição** é um pedaço dos dados. Cada partição é processada por uma tarefa, e várias tarefas rodam ao mesmo tempo.

O que cada parte faz:

- `vendas.repartition(4)`: redistribui as linhas em 4 partições. Isso faz um *shuffle* (as linhas trocam de máquina).
- `F.spark_partition_id()`: devolve, para cada linha, o número da partição em que ela está (0, 1, 2 ou 3).
- `.groupBy(...alias("particao")).count()`: conta as linhas de cada partição.
- `.orderBy("particao").show()`: mostra em ordem.

O resultado tem 4 linhas, com contagens parecidas.

`repartition(n)` **sem coluna** distribui em rodízio, gerando partições equilibradas. **Com coluna** (`repartition(4, "id_franquia")`), distribui pela chave, e uma chave que domina os dados gera *skew* (desbalanceamento: uma partição muito maior que as outras).

Por que não as outras peças: `coalesce` só diminui o número de partições, sem shuffle e sem equilibrar; `partitionBy` é usado na gravação ou em janelas; `input_file_name` diz de qual arquivo veio a linha, não a partição.

# @game id=gp-7-02 domain=7 type=write level=2 title="Diminuir partições sem shuffle"
## Desafio
O DataFrame tem 8 partições. Reduza para **2** sem redistribuir os dados por *shuffle* (troca de dados entre máquinas). Complete o método.
## Código
```python
vendas = spark.table("samples.padaria.vendas")
menos = vendas.repartition(8).[[coalesce]](2)
print(menos.rdd.getNumPartitions())
```
## Aceita
- coalesce
## Dica
O método só junta partições vizinhas. O nome significa "unir-se" em inglês e também existe em SQL, para pegar o primeiro valor não nulo.
## Explicação
O que cada parte faz:

- `vendas.repartition(8)`: redistribui em 8 partições.
- `.coalesce(2)`: junta as 8 partições em 2, unindo partições vizinhas sem mover os dados entre máquinas.
- `menos.rdd.getNumPartitions()`: pergunta quantas partições há. `.rdd` acessa a representação de baixo nível do DataFrame, que tem esse método. O resultado é `2`.

`coalesce` é barato porque não faz shuffle, mas só **diminui** e não **equilibra**: as partições resultantes podem ter tamanhos diferentes. Para aumentar o número ou equilibrar os tamanhos, use `repartition`. Uso típico do `coalesce`: diminuir o número de arquivos antes de gravar um resultado pequeno.

# @game id=gp-7-03 domain=7 type=blanks level=2 title="Cache que vale a pena"
## Desafio
O DataFrame `caras` é usado em duas contas. Guarde-o **em memória** para não recalculá-lo, materialize o cache com uma ação e **libere** a memória no fim.
## Código
```python
vendas = spark.table("samples.padaria.vendas")
caras = vendas.filter("valor_total > 100").[[cache]]()
print(caras.[[count]]())
print(caras.groupBy("produto").count().count())
caras.[[unpersist]]()
```
## Peças
persist_now, save, collect, release
## Dica
Um método marca para guardar (o nome é "esconderijo" em inglês). Uma ação o preenche. Liberar é o oposto de "persistir", com o prefixo "un".
## Explicação
O que cada parte faz:

- `vendas.filter("valor_total > 100").cache()`: marca o resultado do filtro para ser guardado na memória dos executores (as máquinas de trabalho).
- `caras.count()`: a primeira ação. Ela calcula o filtro **e** preenche o cache.
- `caras.groupBy("produto").count().count()`: a segunda ação. Agora o Spark lê do cache, sem refazer o filtro. O primeiro `count()` conta por produto; o segundo conta quantos produtos há.
- `caras.unpersist()`: libera a memória.

O cache é preguiçoso: `cache()` só marca, e a **primeira ação** é que o preenche. Use quando o mesmo DataFrame caro alimenta várias ações. Se for usado uma vez só, o cache só gasta memória.

No compute *serverless* (gerenciado pelo Databricks), em vez de cache, grave o resultado numa tabela.

Por que não as outras peças: `persist_now` e `release` não existem; `save` não é método de DataFrame; `collect` traria tudo para o driver (o computador coordenador).

# @game id=gp-7-04 domain=7 type=order level=3 title="Salting em duas etapas"
## Desafio
Ordene a agregação com **sal** (*salting*), uma técnica contra *skew* (desbalanceamento de dados): primeiro agregue por chave + sal, depois só por chave. Uma das linhas é armadilha.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
r = (vendas
     .withColumn("sal", (F.rand(seed=1) * 4).cast("int"))
     .groupBy("forma_pagamento", "sal")
     .agg(F.sum("valor_total").alias("parcial"))
     .groupBy("forma_pagamento")
     .agg(F.round(F.sum("parcial"), 2).alias("receita")))
r.orderBy("forma_pagamento").show()
```
## Peças
```python
     .groupBy("sal")
```
## Dica
Criar a coluna de sal, agregar com ela, agregar de novo sem ela.
## Explicação
O problema: se uma forma de pagamento tem muito mais vendas que as outras, todas as linhas dela vão para a mesma tarefa no agrupamento, e essa tarefa demora muito mais que as outras (*skew*).

O que cada linha faz:

- `.withColumn("sal", (F.rand(seed=1) * 4).cast("int"))`: `F.rand(seed=1)` gera um número aleatório entre 0 e 1 (o `seed`, semente, torna a sequência repetível). Multiplicar por 4 e converter para inteiro (`cast("int")`, que descarta as casas decimais) dá 0, 1, 2 ou 3. Esse número é o "sal".
- `.groupBy("forma_pagamento", "sal").agg(F.sum("valor_total").alias("parcial"))`: a primeira agregação divide cada forma de pagamento em até 4 pedaços, processados por tarefas diferentes.
- `.groupBy("forma_pagamento").agg(F.round(F.sum("parcial"), 2).alias("receita"))`: soma os parciais, agora sem o sal, e arredonda para 2 casas.
- `r.orderBy("forma_pagamento").show()`: mostra o resultado.

O resultado é idêntico ao de um `groupBy("forma_pagamento")` direto; só o caminho é mais equilibrado.

Por que a linha errada não serve: `.groupBy("sal")` agruparia só pelo número aleatório, misturando formas de pagamento diferentes, e a coluna `forma_pagamento` sumiria.

# @game id=gp-8-01 domain=8 type=blanks level=1 title="Stream incremental agendado"
## Desafio
Leia a tabela de vendas como **fluxo** (*stream*), processe tudo o que houver de novo, grave numa tabela, guarde o progresso e **pare** quando terminar. Complete a leitura e a escrita de streaming, o local do progresso e o tipo de disparo.
## Código
```python
q = (spark.[[readStream]].table("samples.padaria.vendas")
     .filter("valor_total > 200")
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
Leitura e escrita em fluxo são "ler stream" e "escrever stream" (cada um numa palavra só). O progresso fica no "local do checkpoint". O disparo processa "o que está disponível agora".
## Explicação
Um **stream** (fluxo) processa os dados de forma incremental: a cada execução, só o que chegou desde a última vez.

O que cada parte faz:

- `spark.readStream.table("samples.padaria.vendas")`: lê a tabela como fluxo.
- `.filter("valor_total > 200")`: mantém vendas acima de 200.
- `.writeStream`: começa a gravação em fluxo.
- `.option("checkpointLocation", pasta)`: o *checkpoint* é a "memória" do fluxo: registra até onde já processou.
- `.trigger(availableNow=True)`: processa tudo o que existe agora e para.
- `.toTable("main.default.jogo_py_stream")`: grava nessa tabela e inicia o fluxo, devolvendo um objeto de controle `q`.
- `q.awaitTermination()`: espera o fluxo terminar antes de seguir.
- `print(spark.table(...).count())`: mostra quantas linhas foram gravadas.

Rodar de novo não duplica nada, graças ao checkpoint. `availableNow` é ideal para jobs agendados: processa o acumulado e desliga.

Por que não as outras peças: `read` e `write` são para leitura e gravação em lote, não em fluxo; `once_now` e `savepoint` não existem.

# @game id=gp-8-02 domain=8 type=write level=2 title="Auto Loader"
## Desafio
Leia de forma incremental os arquivos CSV novos de uma pasta com o **Auto Loader**. Complete o formato que liga o Auto Loader.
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
O formato tem nome de "arquivos na nuvem" em inglês, numa palavra só, com F maiúsculo.
## Explicação
O **Auto Loader** é o leitor incremental de arquivos do Databricks: a cada execução, ele descobre e lê só os arquivos novos da pasta.

O que cada parte faz:

- `spark.readStream.format("cloudFiles")`: começa uma leitura em fluxo com o Auto Loader.
- `.option("cloudFiles.format", "csv")`: o formato dos arquivos.
- `.option("header", True)`: a primeira linha do CSV é o cabeçalho.
- `.option("cloudFiles.schemaLocation", pasta)`: onde o Auto Loader guarda o schema que descobriu e as mudanças dele.
- `.load(pasta)`: a pasta observada.
- Na escrita: `checkpointLocation` (o progresso), `trigger(availableNow=True)` (processa e para) e `toTable(...)` (grava na tabela).
- `q.awaitTermination()` espera terminar, e a última linha mostra a contagem.

O Auto Loader descobre os arquivos novos, infere e acompanha a evolução do schema, e envia valores que não cabem no schema para a coluna `_rescued_data` (dados resgatados), em vez de perdê-los.

# @game id=gp-8-03 domain=8 type=blanks level=2 title="Janela com watermark"
## Desafio
Calcule a **temperatura média por sensor a cada 5 minutos**, aceitando eventos que chegam **até 10 minutos atrasados**. Complete o método que define o limite de atraso e a função que agrupa por janela de tempo.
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
Primeiro o limite de atraso, chamado "marca d'água" em inglês ("com marca d'água"); depois agrupe por "janela" de tempo.
## Explicação
O que cada parte faz:

- `spark.readStream.schema(schema).json(pasta)`: lê as leituras dos sensores em fluxo.
- `.withWatermark("ts", "10 minutes")`: define o *watermark* (marca d'água): o Spark aceita eventos com até 10 minutos de atraso em relação ao maior `ts` (data e hora do evento) já visto.
- `F.window("ts", "5 minutes")`: cria janelas de tempo de 5 minutos (10:00 a 10:05, 10:05 a 10:10...) e coloca cada evento na sua.
- `.groupBy(..., "sensor")`: agrupa por janela e sensor.
- `F.round(F.avg("temperatura"), 1)`: a média, arredondada para 1 casa decimal.
- `.writeStream.outputMode("complete").format("memory").queryName("jogo_iot").start()`: grava o resultado inteiro numa tabela em memória chamada `jogo_iot`.
- `q.processAllAvailable()`: espera processar tudo o que já existe.
- `window.start AS inicio`: a coluna criada por `F.window` se chama `window` e é uma *struct* (uma coluna com campos dentro) com dois campos, `start` (início) e `end` (fim) da janela. `window.start` pega o início, e `AS inicio` dá esse nome à coluna.

Para que serve o watermark: sem ele, o Spark guardaria para sempre todas as janelas abertas, esperando eventos atrasados. Com ele, uma janela que ficou mais de 10 minutos para trás pode ser fechada, eventos ainda mais atrasados são ignorados e a memória (o "estado") é liberada.

Detalhe: essa limpeza acontece nos modos `append` e `update`. Neste exemplo, o modo é `complete`, que reescreve o resultado inteiro e por isso mantém todas as janelas.

Por que não as outras peças: `session_window` cria janelas por sessão (que se fecham após um tempo sem eventos), não de tamanho fixo; `delay`, `groupByTime` e `lateness` não existem.

# @game id=gp-8-04 domain=8 type=order level=3 title="Upsert em cada micro-lote"
## Desafio
Ordene o código de um stream que, a **cada micro-lote** (cada pequeno lote de dados novos), faz um **MERGE** (atualiza ou insere) da última leitura de cada sensor numa tabela. Uma das linhas é armadilha.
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
Schema, tabela de destino, a função que trata cada lote (deduplicar e fazer o MERGE), o stream que chama essa função, esperar e conferir.
## Explicação
O que cada parte faz:

- `spark.sql("CREATE TABLE IF NOT EXISTS ...")`: cria a tabela de destino, se não existir.
- `def upsert(lote, lote_id):`: a função chamada a cada micro-lote. Recebe o lote como DataFrame comum e o número do lote.
- `lote.groupBy("sensor").agg(F.max_by("temperatura", "ts")..., F.max("ts")...)`: deixa uma linha por sensor. `F.max_by("temperatura", "ts")` pega a temperatura da linha com o maior `ts` (a leitura mais recente).
- `.createOrReplaceTempView("lote_jogo")`: dá um nome ao lote para usar em SQL.
- `lote.sparkSession`: a sessão do Spark ligada ao lote (a mesma `spark` de sempre). A view temporária `lote_jogo` foi registrada na sessão do lote, e por isso o SQL roda por ela, que é a forma recomendada dentro do `foreachBatch`.
- O `MERGE` com `t` (a tabela de destino) e `s` (o lote, pela view `lote_jogo`): `ON t.sensor = s.sensor` liga as duas pelo sensor; `WHEN MATCHED AND s.ts > t.ts THEN UPDATE` atualiza o sensor só se a leitura nova for mais recente; `WHEN NOT MATCHED THEN INSERT` insere sensores novos. O asterisco depois de `UPDATE SET` e de `INSERT` quer dizer "todas as colunas".
- `.writeStream.foreachBatch(upsert)`: em vez de gravar direto, entrega cada micro-lote à função `upsert`.
- `checkpointLocation`, `trigger(availableNow=True)`, `start()`: progresso, processar e parar, iniciar.
- `q.awaitTermination()` e o `show()`: esperam e mostram a tabela.

Deduplicar por sensor antes do MERGE é essencial: se duas linhas da origem casarem com a mesma linha do destino, o MERGE falha.

Por que a linha errada não serve: `writeStream.outputMode("update").toTable(...)` grava linhas direto na tabela, sem MERGE; não sabe atualizar o registro existente de cada sensor.

# @game id=gp-9-01 domain=9 type=blanks level=1 title="Encadear funções de transformação"
## Desafio
Monte o pipeline aplicando, em sequência, as funções `validas` e `com_dia` ao DataFrame de vendas, **na ordem de leitura** e sem perder o encadeamento com ponto. Complete o método (ele aparece duas vezes).
## Código
```python
from pyspark.sql import functions as F
def validas(df):
    return df.filter("valor_total > 0")
def com_dia(df):
    return df.withColumn("dia", F.to_date("data_hora"))
vendas = spark.table("samples.padaria.vendas")
res = vendas.[[transform]](validas).[[transform]](com_dia)
res.select("id_transacao", "dia").show(3)
```
## Peças
apply, map, pipe, foreach
## Dica
É o método de DataFrame que recebe uma função e a aplica; o nome é "transformar" em inglês.
## Explicação
O que cada parte faz:

- `def validas(df): return df.filter("valor_total > 0")`: uma função que recebe um DataFrame e devolve só as vendas com valor positivo.
- `def com_dia(df): return df.withColumn("dia", F.to_date("data_hora"))`: uma função que acrescenta a coluna `dia`.
- `vendas.transform(validas)`: é o mesmo que `validas(vendas)`.
- `.transform(com_dia)`: aplica a segunda função ao resultado da primeira.
- `res.select("id_transacao", "dia").show(3)`: mostra 3 linhas.

`df.transform(f)` dá o mesmo resultado que `f(df)`, mas mantém o código legível de cima para baixo, na ordem em que as coisas acontecem. Funções **puras** (entra um DataFrame, sai um DataFrame, sem efeitos colaterais) são fáceis de testar uma a uma.

Por que não as outras peças: `apply`, `map` e `pipe` não são métodos de DataFrame do PySpark; `foreach` executa uma função Python para cada linha e não devolve DataFrame.

# @game id=gp-9-02 domain=9 type=write level=2 title="Testar uma transformação"
## Desafio
Escreva o teste que compara o resultado da função `validas` com o DataFrame esperado. Complete a função de comparação.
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
A função vem de `pyspark.testing` e o nome diz, em inglês e numa palavra só, "afirmar que os DataFrames são iguais".
## Explicação
O que cada parte faz:

- `from pyspark.testing import assertDataFrameEqual`: traz a função de comparação.
- `def validas(df): return df.filter("valor > 0")`: a função testada; mantém valores positivos.
- `entrada`: dois registros, um com valor 10.0 e outro com -1.0.
- `esperado`: só o registro com 10.0, que é o que a função deve devolver.
- `assertDataFrameEqual(validas(entrada), esperado)`: compara o resultado real com o esperado. Se forem iguais, segue; se não, lança um erro mostrando a diferença.
- `print("teste passou")`: só é alcançado se a comparação passou.

A função compara o schema e as linhas, **ignorando a ordem** das linhas por padrão.

Dica prática: use schemas explícitos nos dados de teste (como `"id INT, valor DOUBLE"`). Sem eles, o Spark infere `bigint` para inteiros, e o teste pode falhar por `int` contra `bigint` mesmo com os mesmos valores.

# @game id=gp-9-03 domain=9 type=blanks level=2 title="MERGE pela API Delta"
## Desafio
Faça um **upsert** (atualizar quem existe e inserir quem é novo) em Python, usando a API `DeltaTable`. Complete: abrir a tabela pelo nome, começar o merge e dizer o que fazer com quem casa e com quem não casa.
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
Abra a tabela "pelo nome" (em inglês, numa palavra). Comece o "mesclar". Depois: "quando casar, atualize tudo" e "quando não casar, insira tudo", em inglês e numa palavra só cada.
## Explicação
O que cada parte faz:

- `from delta.tables import DeltaTable`: traz a API do Delta para Python.
- `DeltaTable.forName(spark, "main.default.jogo_py_dim")`: abre a tabela pelo nome, como objeto Delta (o destino).
- `novos`: o DataFrame de origem, com o id 2 (cidade nova) e o id 3 (novo).
- `alvo.alias("t")` e `novos.alias("s")`: apelidos para destino e origem.
- `.merge(novos.alias("s"), "t.id = s.id")`: começa o MERGE, com a condição de ligação.
- `.whenMatchedUpdateAll()`: quando casar, atualiza todas as colunas com os valores da origem.
- `.whenNotMatchedInsertAll()`: quando não casar, insere a linha inteira.
- `.execute()`: executa. Nada roda antes dele.
- `alvo.toDF().orderBy("id").show()`: mostra a tabela: 1 Recife, 2 Fortaleza, 3 Olinda.

É o mesmo MERGE do SQL, em forma de métodos encadeados. A operação gera uma nova versão no histórico da tabela.

Por que não as outras peças: `forPath_table` não existe (existe `forPath`, que abre por caminho de arquivo); `upsert` não é método da API; `whenMatchedDelete` apagaria em vez de atualizar; `insertAll` sozinho não é o nome do método.

# @game id=gp-9-04 domain=9 type=blanks level=3 title="Parametrizar e validar"
## Desafio
Leia o parâmetro `data_inicio` do job, filtre as vendas a partir dessa data e **interrompa com erro** se houver alguma venda com valor menor ou igual a zero. Complete a leitura do parâmetro, a conversão do texto em coluna e o comando que lança o erro.
## Código
```python
from pyspark.sql import functions as F
dbutils.widgets.text("data_inicio", "2025-03-01")
data_inicio = dbutils.widgets.[[get]]("data_inicio")
recorte = (spark.table("samples.padaria.vendas")
           .filter(F.col("data_hora") >= F.[[lit]](data_inicio).cast("timestamp")))
invalidas = recorte.filter("valor_total <= 0").count()
if invalidas > 0:
    [[raise]] ValueError(f"{invalidas} vendas inválidas")
print("ok:", recorte.count(), "vendas desde", data_inicio)
```
## Peças
read, col, return, print
## Dica
Pegue o valor do widget ("pegar" em inglês), transforme o texto numa coluna constante (a função de "literal") e interrompa o programa com a palavra do Python que "levanta" uma exceção.
## Explicação
O que cada parte faz:

- `dbutils.widgets.text("data_inicio", "2025-03-01")`: cria o widget de parâmetro com valor padrão.
- `dbutils.widgets.get("data_inicio")`: lê o valor, sempre como texto.
- `F.lit(data_inicio).cast("timestamp")`: transforma o texto numa coluna constante (`lit`) e converte para data e hora (`cast("timestamp")`), para comparar com `data_hora`.
- `.filter(F.col("data_hora") >= ...)`: mantém as vendas a partir da data.
- `recorte.filter("valor_total <= 0").count()`: conta as vendas inválidas.
- `if invalidas > 0:`: se houver alguma, executa a linha recuada abaixo.
- `raise ValueError(f"{invalidas} vendas inválidas")`: interrompe o programa com um erro. `ValueError` é o tipo de erro do Python para "valor inválido". O `f"..."` é uma **f-string**: o `{invalidas}` é trocado pelo número.
- `print("ok:", ...)`: só roda se não houve erro.

Widgets viram parâmetros do job, então o mesmo notebook roda para qualquer período e ambiente. Falhar de forma visível (`raise`) faz a tarefa do job falhar e impede que dado ruim chegue à camada gold.

Por que não as outras peças: `read` não é método de widgets; `col` aponta para uma coluna existente, e não transforma um valor em coluna; `return` só funciona dentro de uma função; `print` mostraria um aviso, mas deixaria o job seguir como se estivesse tudo bem.
