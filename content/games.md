# @game id=g1-01 domain=1 type=blanks level=1 title="Sua primeira leitura de tabela"
## Desafio
Complete as três lacunas para: (1) abrir a tabela de vendas da padaria, (2) mostrar o **schema** dela (a lista de colunas e o tipo de cada uma) e (3) imprimir quantas vendas existem.
## Código
```python
vendas = spark.[[table]]("samples.padaria.vendas")
vendas.[[printSchema]]()
print("Total de vendas:", vendas.[[count]]())
```
## Peças
read, collect, schema, show, size, len
## Dica
Pense em três verbos em inglês: "tabela" (para abrir pelo nome), "imprimir o schema" (escrito junto, com S maiúsculo no meio) e "contar".
## Explicação
O que cada parte faz:

- `spark`: é a "porta de entrada" do Spark no notebook. Ela já vem pronta; tudo começa por ela.
- `spark.table("samples.padaria.vendas")`: abre a tabela pelo nome. O ponto entre `spark` e `table` quer dizer "use o comando `table` que pertence a `spark`". O nome tem três partes separadas por ponto: catálogo (`samples`), schema (`padaria`, uma pasta de tabelas) e tabela (`vendas`). O texto vai entre aspas porque é um texto, e não um comando.
- `vendas = ...`: guarda o resultado numa **variável** chamada `vendas`, um nome que você escolhe para reutilizar depois. O resultado é um **DataFrame**, uma tabela que o Spark sabe processar.
- `vendas.printSchema()`: imprime as colunas e seus tipos (texto, número, data). Os parênteses vazios `()` significam "execute agora, sem informações extras".
- `vendas.count()`: conta as linhas. `print("Total de vendas:", ...)` escreve na tela o texto seguido do número.

Por que funciona assim: `spark.table` **ainda não lê os dados**. O Spark é "preguiçoso" (*lazy*): só anota o que você quer. `printSchema()` olha só a descrição da tabela. Já `count()` é uma **ação**: é ela que manda o *cluster* (o grupo de computadores do Databricks) ler e contar de verdade.

Por que não as outras peças: `read` sozinho não abre tabela pelo nome; `collect` traria todas as linhas para o notebook em vez de contar; `schema` (sem "print") devolve o schema como objeto, sem imprimir de forma legível; `show` mostra linhas, não o total; `size` e `len` não existem como métodos de DataFrame.

# @game id=g1-02 domain=1 type=blanks level=1 title="Filtrar e escolher colunas"
## Desafio
Complete o código para mostrar **só as colunas** `produto` e `quantidade`, e **só as vendas com 3 unidades ou mais**.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
grandes = vendas.[[filter|where]](F.[[col]]("quantidade") >= 3).[[select]]("produto", "quantidade")
display(grandes.limit(5))
```
## Peças
groupBy, having, column, pick, take
## Dica
Há um comando para escolher **linhas** (pela condição) e outro para escolher **colunas** (pelo nome). No meio, falta o jeito de apontar para uma coluna dentro da biblioteca `F`.
## Explicação
O que cada parte faz:

- `from pyspark.sql import functions as F`: traz para o notebook a caixa de ferramentas de funções do Spark e dá a ela o apelido curto `F`. Assim, `F.col` quer dizer "a função `col` que está dentro de `F`".
- `F.col("quantidade")`: aponta para a coluna `quantidade`. Com ela dá para escrever condições e contas.
- `>= 3`: "maior ou igual a 3".
- `.filter(...)` (ou `.where(...)`, que é exatamente igual): mantém só as linhas em que a condição é verdadeira.
- `.select("produto", "quantidade")`: mantém só essas colunas, nessa ordem.
- `display(grandes.limit(5))`: `limit(5)` pega no máximo 5 linhas e `display` mostra o resultado como tabela no notebook.

Repare no encadeamento: cada ponto aplica um passo sobre o resultado do passo anterior, da esquerda para a direita.

A ordem filtro e depois seleção é a mais natural de ler, mas o Spark tem um otimizador (o *Catalyst*) que reorganiza o plano e chega ao mesmo trabalho em qualquer ordem válida.

Por que não as outras peças: `groupBy` agrupa (não filtra); `having` é do SQL, para filtrar grupos; `column`, `pick` e `take` não fazem esse papel (`take` traz linhas para o notebook).

# @game id=g1-03 domain=1 type=order level=1 title="Monte uma agregação"
## Desafio
Arraste as linhas para a ordem certa. O código deve calcular o **faturamento** (a soma de `valor_total`) **de cada produto** e mostrar os 5 maiores, do maior para o menor. Uma das linhas é uma armadilha e deve ficar de fora.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
fat = vendas.groupBy("produto").agg(F.sum("valor_total").alias("faturamento"))
display(fat.orderBy(F.desc("faturamento")).limit(5))
```
## Peças
```python
fat = vendas.agg(F.sum("valor_total")).groupBy("produto")
```
## Dica
Primeiro trazer as funções (`import`), depois abrir a tabela, depois agrupar por produto e só então somar, e por fim ordenar e mostrar. Desconfie de uma linha que soma antes de agrupar.
## Explicação
O que cada linha faz:

- `from pyspark.sql import functions as F`: traz as funções do Spark com o apelido `F`.
- `vendas = spark.table(...)`: abre a tabela de vendas.
- `vendas.groupBy("produto")`: separa as linhas em grupos, um grupo por produto (como montar pilhas de notas por produto).
- `.agg(F.sum("valor_total").alias("faturamento"))`: `agg` (de "agregar") calcula um resumo de cada grupo. `F.sum` soma a coluna `valor_total`. `.alias("faturamento")` dá esse nome à coluna nova; sem ele, ela se chamaria `sum(valor_total)`.
- `fat.orderBy(F.desc("faturamento"))`: ordena pelo faturamento; `F.desc` quer dizer decrescente (do maior para o menor).
- `.limit(5)` e `display(...)`: mostram os 5 primeiros.

Por que a linha errada falha: `vendas.agg(F.sum("valor_total"))` resume a tabela **inteira** numa única linha com o total geral. Depois disso não existe mais coluna `produto` para agrupar. A ordem certa é sempre `groupBy(...)` seguido de `.agg(...)`, a dupla que equivale ao `GROUP BY` do SQL.

# @game id=g1-04 domain=1 type=write level=1 title="SQL dentro do Python"
## Desafio
Escreva o comando que **roda uma consulta SQL de dentro do Python** e devolve o resultado como DataFrame, guardado na variável `df`.
## Código
```python
df = [[spark.sql]]("SELECT forma_pagamento, count(*) AS vendas FROM samples.padaria.vendas GROUP BY forma_pagamento")
display(df)
```
## Aceita
- spark.sql
## Dica
A sessão do Spark (a variável `spark`) tem um método com o nome da própria linguagem de consultas, em minúsculas.
## Explicação
O que cada parte faz:

- `spark.sql("...")`: recebe um texto com uma consulta SQL, executa e devolve um **DataFrame** comum. A consulta vai entre aspas porque, para o Python, ela é só um texto.
- Dentro da consulta: `SELECT forma_pagamento, count(*) AS vendas` escolhe a forma de pagamento e conta as linhas. O asterisco dentro do `count` quer dizer "conte todas as linhas do grupo", e `AS vendas` dá o nome `vendas` à coluna da contagem.
- `FROM samples.padaria.vendas`: a tabela de onde vêm os dados.
- `GROUP BY forma_pagamento`: forma um grupo para cada forma de pagamento, e o `count(*)` conta dentro de cada grupo.
- `display(df)`: mostra a tabela no notebook.

O resultado tem uma linha por forma de pagamento, com a quantidade de vendas.

Como `spark.sql` devolve um DataFrame, dá para misturar as duas linguagens: consultar em SQL e continuar transformando com métodos do PySpark (por exemplo, `df.filter(...)`).

# @game id=g1-05 domain=1 type=blanks level=2 title="Transformação ou ação?"
## Desafio
Complete o código de modo que **nada seja processado até a última linha**. As duas primeiras lacunas devem ser **transformações** (só descrevem o que fazer) e a última, uma **ação** (manda executar e devolve um número).
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
pix = vendas.[[filter]](F.col("forma_pagamento") == "pix")
pix_caro = pix.[[withColumn]]("caro", F.col("valor_total") > 50)
print(pix_caro.[[count]]())
```
## Peças
collect, show, first
## Dica
Transformação devolve outro DataFrame (filtrar linhas, criar coluna). Ação devolve um resultado concreto. Qual ação devolve um número de linhas?
## Explicação
Dois conceitos centrais do Spark:

- **Transformação**: um passo que só entra no plano, como uma receita que ainda não foi para o forno. Devolve outro DataFrame e não lê dados.
- **Ação**: o comando que manda executar o plano e devolve um resultado (um número, linhas, uma gravação).

O que cada parte faz:

- `vendas.filter(F.col("forma_pagamento") == "pix")`: mantém as vendas pagas no pix. `==` (dois sinais de igual) é "é igual a"; um sinal só, `=`, serve para guardar valor em variável.
- `pix.withColumn("caro", F.col("valor_total") > 50)`: cria a coluna `caro`, que vale verdadeiro (`true`) quando o valor passa de 50 e falso (`false`) quando não.
- `pix_caro.count()`: a ação. Só aqui o Spark lê a tabela, filtra, calcula e conta.

Por que não as outras peças: `collect` e `first` são ações que trazem linhas; colocadas no meio, forçariam o processamento antes da hora e trariam dados para o *driver* (o computador que coordena o trabalho e roda o seu notebook). `show` também é ação: imprime linhas, mas não devolve DataFrame para continuar o encadeamento.

# @game id=g1-06 domain=1 type=write level=2 title="Endereço completo"
## Desafio
Na linha do `FROM`, escreva o **nome completo** da tabela de clientes. Ela está no catálogo `samples`, no schema `padaria`, e se chama `clientes`.
## Código
```sql
SELECT cidade, count(*) AS clientes
FROM [[samples.padaria.clientes]]
GROUP BY cidade
ORDER BY clientes DESC
```
## Dica
O Unity Catalog organiza tudo em três níveis, do maior para o menor, separados por ponto.
## Explicação
No Unity Catalog, todo objeto tem um endereço de três níveis: `catalogo.schema.tabela`. É como "cidade.bairro.rua": o catálogo é o nível mais alto, o schema agrupa tabelas de um assunto, e a tabela é onde estão as linhas.

O que o resto da consulta faz:

- `SELECT cidade, count(*) AS clientes`: mostra a cidade e quantos clientes há nela. A contagem com asterisco conta as linhas; `AS clientes` dá esse nome à coluna.
- `GROUP BY cidade`: forma um grupo por cidade, e a contagem acontece dentro de cada grupo.
- `ORDER BY clientes DESC`: ordena pela contagem, do maior para o menor (`DESC` = decrescente).

O resultado tem uma linha por cidade, com as cidades de mais clientes no topo.

Por que escrever o nome completo: se você escrever só `clientes`, o Databricks procura no catálogo e no schema "atuais" da sessão, que podem mudar. Com o nome completo, a consulta funciona igual em qualquer lugar. Em código de produção, use sempre o nome completo.

# @game id=g1-07 domain=1 type=blanks level=2 title="Ver o plano de execução"
## Desafio
Complete o código para **contar as vendas de cada franquia** e depois **imprimir o plano de execução** que o Spark montou. No plano, procure o passo de *shuffle*.
## Código
```python
vendas = spark.table("samples.padaria.vendas")
por_loja = vendas.[[groupBy]]("id_franquia").[[count]]()
por_loja.[[explain]]()
```
## Peças
plan, describe, orderBy, show
## Dica
Primeiro agrupe por franquia, depois conte. O método que imprime o plano tem o nome do verbo "explicar" em inglês.
## Explicação
O que cada parte faz:

- `vendas.groupBy("id_franquia")`: separa as vendas em grupos, um por franquia.
- `.count()`: aqui, depois de `groupBy`, conta as linhas de **cada grupo** e cria a coluna `count`.
- `por_loja.explain()`: em vez de executar, imprime o **plano físico**, a lista de passos que o Spark vai seguir. Ele se lê de baixo para cima.

O que procurar no plano: a linha `Exchange hashpartitioning(id_franquia, ...)`. *Exchange* é o **shuffle** (embaralhamento): as linhas trocam de máquina para que todas as vendas da mesma franquia fiquem juntas na mesma **partição** (um pedaço dos dados que uma máquina processa de cada vez). Antes do Exchange, cada partição faz uma contagem parcial; depois dele, as contagens parciais são somadas.

O shuffle é o passo mais caro de um processamento, por isso aprender a achá-lo no plano é útil.

Por que não as outras peças: `plan` não existe; `describe` calcula estatísticas (média, mínimo) das colunas; `orderBy` ordena; `show` mostra linhas, não o plano.

# @game id=g1-08 domain=1 type=blanks level=3 title="Voltar no tempo com Delta"
## Desafio
O código cria uma tabela de preços, insere dois produtos e, por engano, zera o preço do produto 1. Complete a última linha para **consultar a tabela como ela estava antes do erro**, usando o *time travel* (viagem no tempo) do Delta.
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
Cada comando que muda a tabela cria uma versão numerada, e a contagem começa em 0 (não em 1): o CREATE é a versão 0. Você quer a versão do **último comando antes do erro**, o INSERT. Para a primeira lacuna, use a palavra "versão" em inglês.
## Explicação
O que cada linha faz:

- `CREATE OR REPLACE TABLE main.default.precos (id INT, produto STRING, preco DOUBLE)`: cria a tabela (ou recria, se já existir) com três colunas. `INT` é número inteiro, `STRING` é texto e `DOUBLE` é número com casas decimais.
- `INSERT INTO ... VALUES (1, 'Croissant', 9.5), (2, 'Baguete', 8.0)`: insere duas linhas. Cada par de parênteses é uma linha; textos vão entre aspas simples.
- `UPDATE ... SET preco = 0 WHERE id = 1`: muda o preço para 0, mas só na linha com `id = 1`.
- `SELECT * FROM ... VERSION AS OF 1`: `*` quer dizer "todas as colunas". `VERSION AS OF 1` lê a tabela como ela estava na versão 1.

Como contar as versões (numa tabela recém-criada): versão 0 = CREATE, versão 1 = INSERT, versão 2 = UPDATE. A versão 1 é o estado logo depois do INSERT, com o Croissant ainda a 9.5.

Isso funciona porque cada mudança vira um *commit* (um registro numerado) na pasta `_delta_log`, o diário da tabela. Para desfazer de vez, e não só consultar: `RESTORE TABLE main.default.precos TO VERSION AS OF 1`.

Por que não as outras peças: `HISTORY` é usado em `DESCRIBE HISTORY` para listar as versões; `TIMESTAMP AS OF` existe, mas recebe data e hora, e `TIME` e `DATE` sozinhos não formam a sintaxe; versão 0 seria a tabela vazia e versão 2 já tem o erro.

# @game id=g2-01 domain=2 type=blanks level=1 title="Ler um CSV do jeito certo"
## Desafio
Complete as três lacunas para ler o arquivo CSV de clientes dizendo ao Spark: o **formato** do arquivo, que a primeira linha é o **cabeçalho** (nomes das colunas) e que ele deve **descobrir sozinho os tipos** de cada coluna.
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
CSV é o formato de texto com valores separados por vírgula. As duas opções se chamam, em inglês, "cabeçalho" e "inferir o schema" (escrito junto, com S maiúsculo).
## Explicação
O que cada parte faz:

- `spark.read`: o leitor de arquivos do Spark. Os parênteses em volta do comando inteiro permitem quebrá-lo em várias linhas.
- `.format("csv")`: diz que o arquivo é CSV, um texto em que cada linha é um registro e os valores vêm separados por vírgula.
- `.option("header", "true")`: diz que a primeira linha traz os nomes das colunas. Sem isso, as colunas se chamariam `_c0`, `_c1`... e o cabeçalho entraria como se fosse um cliente.
- `.option("inferSchema", "true")`: pede para o Spark olhar os dados e adivinhar o tipo (número, data, texto). Sem isso, tudo vira texto (`string`). As opções recebem `"true"` como texto, entre aspas.
- `.load("/Volumes/...")`: lê o arquivo nesse caminho. `/Volumes/...` é o endereço de uma pasta de arquivos governada pelo Unity Catalog.
- `clientes.printSchema()`: mostra as colunas e os tipos descobertos.

Na vida real, troque `inferSchema` por um **schema explícito** (você escreve os tipos). É mais rápido, porque o Spark não precisa ler os dados uma vez a mais só para adivinhar, e não muda sozinho de um dia para o outro.

Por que não as outras peças: `json` e `parquet` são outros formatos; `multiLine` é para registros que ocupam várias linhas; `sep` muda o separador; `schema` recebe tipos escritos por você, não "true".

# @game id=g2-02 domain=2 type=blanks level=2 title="CSV com ponto e vírgula"
## Desafio
O arquivo de produtos separa os valores com `;` (ponto e vírgula) em vez de vírgula. Complete os **nomes dos dois parâmetros**: um recebe o schema escrito à mão e o outro diz qual é o separador.
## Código
```python
schema = "id_produto INT, nome STRING, categoria STRING, preco DOUBLE"
produtos = spark.read.csv("/Volumes/main/default/raw/produtos", [[schema]]=schema, [[sep]]=";", header=True)
display(produtos.limit(4))
```
## Peças
delimiter_char, inferSchema, format, mode
## Dica
O primeiro parâmetro tem o mesmo nome da variável que você passa para ele. O segundo é a abreviação de "separador" em inglês, com três letras.
## Explicação
O que cada parte faz:

- `schema = "id_produto INT, nome STRING, categoria STRING, preco DOUBLE"`: um texto que descreve as colunas, cada uma com nome e tipo, separadas por vírgula. Esse formato se chama **string DDL** (o mesmo jeito de declarar colunas do `CREATE TABLE`).
- `spark.read.csv(caminho, schema=schema, sep=";", header=True)`: lê o CSV. O formato `nome=valor` dentro dos parênteses são **parâmetros nomeados**: você diz qual informação está passando. Em `schema=schema`, o da esquerda é o nome do parâmetro e o da direita é a sua variável.
- `sep=";"`: o separador de campos. `delimiter` é um sinônimo.
- `header=True`: a primeira linha é o cabeçalho. `True` (com T maiúsculo) é o "verdadeiro" do Python.
- `display(produtos.limit(4))`: mostra 4 linhas.

Com o schema explícito, o Spark não precisa adivinhar os tipos e o resultado fica estável.

Por que não as outras peças: `delimiter_char` não existe; `inferSchema` mandaria adivinhar, o contrário de passar o schema; `format` e `mode` são outras opções (formato do arquivo e o que fazer com linhas malformadas).

# @game id=g2-03 domain=2 type=write level=1 title="Consultar arquivos com SQL"
## Desafio
Complete o nome da **função SQL** que lê arquivos de uma pasta diretamente dentro de um `FROM`, como se fossem uma tabela.
## Código
```sql
SELECT id_pedido, status, valor_total
FROM [[read_files]]('/Volumes/main/default/raw/pedidos', format => 'json')
LIMIT 5
```
## Dica
O nome é literalmente "ler arquivos" em inglês, com as duas palavras unidas por um sublinhado.
## Explicação
O que cada parte faz:

- `read_files('/Volumes/main/default/raw/pedidos', format => 'json')`: lê todos os arquivos da pasta e devolve as linhas como uma tabela. O primeiro valor é o caminho; `format => 'json'` é uma opção nomeada (a seta `=>` liga o nome da opção ao valor) que diz que os arquivos são JSON.
- **JSON** é um formato de texto que guarda dados como pares "nome: valor", por exemplo `{"status": "pago"}`.
- `SELECT id_pedido, status, valor_total`: escolhe essas colunas.
- `LIMIT 5`: devolve no máximo 5 linhas.

`read_files` descobre o schema sozinha e aceita as mesmas opções do `spark.read` (como `header` para CSV). É também a base do `STREAM read_files(...)`, usado para ingestão incremental em pipelines declarativos (o Lakeflow Spark Declarative Pipelines).

# @game id=g2-04 domain=2 type=blanks level=2 title="De onde veio cada linha?"
## Desafio
Complete a consulta para contar quantos pedidos vieram de **cada arquivo**. A informação do arquivo está numa **coluna oculta** que o Databricks acrescenta ao ler arquivos.
## Código
```sql
SELECT [[_metadata]].[[file_name]] AS arquivo, count(*) AS pedidos
FROM json.`/Volumes/main/default/raw/pedidos`
GROUP BY ALL
```
## Peças
_rescued_data, _corrupt_record, input_file, path_name
## Dica
A coluna oculta começa com sublinhado e significa "metadados" (dados sobre os dados), em inglês. Dentro dela, o campo que guarda o nome do arquivo junta "arquivo" e "nome" em inglês, nessa ordem, ligados por sublinhado.
## Explicação
O que cada parte faz:

- `_metadata`: coluna oculta com informações sobre o arquivo de origem de cada linha. Ela só aparece quando você a pede pelo nome.
- `_metadata.file_name`: o ponto entra num campo de dentro da coluna. `_metadata` é uma *struct* (uma coluna que guarda vários campos, como uma ficha). Outros campos: `file_path` (caminho completo), `file_size` (tamanho) e `file_modification_time` (data da última alteração).
- `AS arquivo`: dá o nome `arquivo` à coluna.
- `FROM json.` seguido do caminho: lê os arquivos JSON da pasta diretamente, como se fossem uma tabela. O caminho fica entre crases (o acento grave), e não entre aspas.
- `count(*) AS pedidos`: conta as linhas de cada grupo.
- `GROUP BY ALL`: agrupa por todas as colunas do SELECT que não são contas, aqui só `arquivo`.

O resultado tem uma linha por arquivo, com quantos pedidos cada um trouxe.

Na vida real, guardar `_metadata.file_path` na camada bronze (a primeira camada, com os dados como chegaram) permite rastrear qualquer dado estranho até o arquivo de origem.

Por que não as outras peças: `_rescued_data` guarda valores que não couberam no schema; `_corrupt_record` guarda linhas malformadas; `input_file` e `path_name` não existem com esse nome.

# @game id=g2-05 domain=2 type=blanks level=2 title="Carga idempotente com COPY INTO"
## Desafio
Carregue os CSVs de vendas numa tabela de forma que, **se o comando rodar de novo, nada seja duplicado**. Complete o comando de carga, o formato dos arquivos e a opção que deixa a tabela receber as colunas dos arquivos.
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
O comando de carga tem o verbo "copiar" em inglês, seguido de "para dentro". A tabela foi criada sem colunas, então a primeira carga precisa "fundir" o schema dos arquivos ao da tabela.
## Explicação
O que cada parte faz:

- `CREATE TABLE IF NOT EXISTS main.default.vendas_jogo`: cria a tabela só se ela ainda não existir. Ela nasce **sem colunas**.
- `COPY INTO tabela FROM 'pasta'`: copia os arquivos da pasta para a tabela.
- `FILEFORMAT = CSV`: o formato dos arquivos.
- `FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')`: opções de leitura: primeira linha é cabeçalho e os tipos são descobertos.
- `COPY_OPTIONS ('mergeSchema' = 'true')`: opções da cópia. `mergeSchema` autoriza a tabela a ganhar as colunas que vêm nos arquivos; sem isso, uma tabela sem colunas não aceitaria dados.

A grande vantagem: `COPY INTO` é **idempotente**, ou seja, rodar uma vez ou várias dá o mesmo resultado. Ele lembra quais arquivos já carregou; na segunda execução sem arquivos novos, insere 0 linhas.

Por que não as outras peças: `INSERT INTO` não lembra arquivos e duplicaria os dados; `MERGE INTO` compara linhas com uma tabela de origem, não lê pastas de arquivos; `JSON` é outro formato; `force` (com valor true) desligaria a proteção e recarregaria tudo; `overwrite` não é opção do `COPY INTO`.

# @game id=g2-06 domain=2 type=blanks level=2 title="Monte um Auto Loader"
## Desafio
Complete o **Auto Loader** (o leitor incremental de arquivos do Databricks) que lê pedidos em JSON, grava numa tabela e **para quando termina** o que já existe na pasta. Faltam o formato do Auto Loader, a pasta do schema, a pasta do progresso e o tipo de disparo.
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
O formato do Auto Loader tem nome de "arquivos na nuvem", em inglês e em uma palavra só. O progresso fica no "local do checkpoint". O disparo que processa "o que está disponível agora" e para substituiu o antigo `once`.
## Explicação
O que cada parte faz:

- `spark.readStream`: começa uma leitura em **streaming** (fluxo contínuo): o Spark processa só o que chegou de novo desde a última vez.
- `.format("cloudFiles")`: liga o Auto Loader.
- `.option("cloudFiles.format", "json")`: o formato dos arquivos.
- `.option("cloudFiles.schemaLocation", ...)`: pasta onde o Auto Loader guarda o schema que descobriu e as mudanças dele.
- `.load(pasta)`: a pasta a observar.
- `.writeStream`: começa a gravação do fluxo.
- `.option("checkpointLocation", ...)`: pasta do *checkpoint*, a "memória" do fluxo: registra quais arquivos já foram processados. É o que impede duplicar em uma nova execução.
- `.trigger(availableNow=True)`: processa tudo o que existe agora e para.
- `.toTable("main.default.jogo_pedidos")`: grava o fluxo nessa tabela.
- A última linha conta e mostra quantos pedidos entraram.

Com `availableNow`, o fluxo vira um "lote incremental": você agenda num *job*, ele pega só o que é novo e desliga, sem manter um computador ligado o tempo todo.

Por que não as outras peças: `autoloader` não é o nome do formato; `json` vai em `cloudFiles.format`, não no `format` principal; `once` é o trigger antigo, que processava tudo num único lote; `schemaHints` dá dicas de tipos, mas não guarda o schema; `continuous` é outro modo de execução, que não para.

# @game id=g2-07 domain=2 type=order level=2 title="Ordem de um stream"
## Desafio
Ordene as linhas para montar um **stream** (leitura contínua) que lê leituras de sensores com schema definido, calcula a **temperatura média por sensor** e grava o resultado numa tabela em memória para consultar. Uma linha é armadilha.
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
Em leituras de arquivo em streaming, o Spark não adivinha o schema: ele precisa ser informado antes do `.json(...)`.
## Explicação
O que cada linha faz:

- `schema = "sensor STRING, temperatura DOUBLE, umidade INT, ts TIMESTAMP"`: descreve as colunas. `TIMESTAMP` é data com hora.
- `spark.readStream.schema(schema).json(pasta)`: começa a leitura contínua dos arquivos JSON da pasta, com o schema informado.
- `leituras.groupBy("sensor").agg(F.avg("temperatura").alias("media"))`: agrupa por sensor e calcula a média (`avg`, de *average*).
- `media.writeStream.outputMode("complete").format("memory").queryName("media_jogo").start()`: inicia a gravação. `outputMode("complete")` reescreve o resultado inteiro a cada atualização; `format("memory")` grava numa tabela em memória (bom para testes); `queryName` dá o nome dessa tabela; `start()` liga o fluxo.
- `display(spark.sql("SELECT * FROM media_jogo ORDER BY sensor"))`: consulta a tabela em memória. O resultado tem uma linha por sensor, com a média de temperatura dele.

Por que a linha errada falha: `spark.readStream.json(pasta)` sem `.schema(...)` dá erro, porque streams de arquivo comuns exigem schema (o Auto Loader é a exceção, porque guarda o schema descoberto).

Por que o modo `complete`: numa agregação em streaming sem *watermark* (um limite de atraso que diz quando um grupo está fechado), o Spark não sabe quando uma média é final. Então só pode reescrever tudo (`complete`) ou só o que mudou (`update`). O modo `append`, que só acrescenta linhas finais, exigiria watermark.

# @game id=g2-08 domain=2 type=blanks level=3 title="Explodir itens do pedido"
## Desafio
Cada pedido tem uma lista `itens`. Gere **uma linha por item**, sem perder os pedidos cuja lista está vazia ou nula, e mostre o código do produto e a quantidade de cada item.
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
A função que transforma lista em linhas tem duas versões: a comum descarta pedidos sem itens, e a "externa" (com um sufixo em inglês) mantém. O campo do produto dentro do item segue o mesmo padrão de nome das tabelas (`id_...`).
## Explicação
Dois termos:

- **array**: uma lista de valores dentro de uma única célula, por exemplo `[item1, item2]`.
- **struct**: uma célula que guarda vários campos com nome, como uma ficha (`{id_produto: 7, qtd: 2}`). Aqui, cada item da lista é uma struct.

O que cada parte faz:

- `F.explode_outer("itens")`: cria uma linha para cada elemento do array, repetindo as outras colunas (o `id_pedido`). Se o array estiver vazio ou nulo, mantém o pedido com o item `null` (nulo).
- `.alias("item")`: dá o nome `item` à coluna gerada.
- `.select("id_pedido", "item.id_produto", "item.qtd")`: o ponto entra num campo da struct: `item.id_produto` é o campo `id_produto` de dentro de `item`.
- `display(itens.limit(6))`: mostra 6 linhas.

Por que não as outras peças: `explode` descartaria pedidos com lista vazia ou nula, contrariando o desafio; `flatten` junta uma lista de listas numa lista só, sem criar linhas; `split` quebra texto; `produto` e `id` não são os nomes dos campos do item.

# @game id=g2-09 domain=2 type=write level=2 title="Navegar num JSON em texto"
## Desafio
A coluna `raw` guarda um **texto** em formato JSON. Escreva a expressão que extrai o **nome do cliente** de dentro desse texto, usando a sintaxe de dois-pontos do Databricks.
## Código
```sql
SELECT [[raw:cliente.nome]] AS nome
FROM VALUES ('{"cliente":{"nome":"Ana"},"total":"10.5"}') AS t(raw)
```
## Aceita
- raw:cliente.nome::string
## Dica
Primeiro o nome da coluna, depois dois-pontos, depois o caminho até o campo, com ponto entre os níveis: primeiro o objeto de fora, depois o campo de dentro.
## Explicação
O que cada parte faz:

- `FROM VALUES ('{...}') AS t(raw)`: cria uma tabelinha na hora, com uma linha. `AS t(raw)` dá o nome `t` à tabela e `raw` à coluna. O conteúdo é um texto JSON: `{"cliente":{"nome":"Ana"},"total":"10.5"}`, ou seja, um objeto `cliente` que tem dentro um campo `nome`.
- `raw:cliente.nome`: os **dois-pontos** dizem "entre no JSON guardado em `raw`"; depois, o caminho `cliente.nome` desce nível a nível. O resultado é o texto `Ana`.
- `AS nome`: dá nome à coluna do resultado.

Também é aceito `raw:cliente.nome::string`. O `::` é um atalho para converter tipo (como `CAST(... AS STRING)`); aqui o resultado já é texto, então não muda nada.

Quando usar cada sintaxe: `:` funciona em colunas de texto com JSON e em colunas do tipo VARIANT (tipo feito para dados semiestruturados). Para colunas que já são STRUCT de verdade, use ponto (`col.campo`).

# @game id=g2-10 domain=2 type=blanks level=3 title="Segredo sem vazar"
## Desafio
Complete o código para buscar a senha do banco de dados num **secret scope** (um cofre de segredos do Databricks), em vez de escrever a senha no código.
## Código
```python
senha = dbutils.[[secrets]].[[get]](scope="estudo", key="jdbc-password")
print(senha)
```
## Peças
widgets, fs, notebook, read, fetch
## Dica
Os segredos ficam numa parte do `dbutils` com o nome "segredos" em inglês, e o método que busca um valor é o verbo "pegar".
## Explicação
O que cada parte faz:

- `dbutils.secrets`: a parte do `dbutils` que lê segredos (senhas, tokens, chaves).
- `.get(scope="estudo", key="jdbc-password")`: busca o segredo. `scope` é o nome do cofre e `key` é o nome do segredo lá dentro. Os dois são parâmetros nomeados (`nome=valor`).
- `print(senha)`: tenta mostrar o valor.

O que você vê: em vez da senha, aparece `[REDACTED]` (ocultado). O Databricks esconde o valor nas saídas do notebook para que ele não vaze em telas e prints. Mesmo assim, a variável funciona normalmente onde é usada, por exemplo em `.option("password", senha)` numa conexão JDBC (o padrão de conexão com bancos de dados).

Por que não escrever a senha no código: o código vai para o Git e é lido por várias pessoas; uma senha ali vaza com facilidade.

Por que não as outras peças: `widgets` lê parâmetros, `fs` mexe com arquivos, `notebook` roda outros notebooks; `read` e `fetch` não são métodos de `dbutils.secrets`.

# @game id=g3-01 domain=3 type=blanks level=1 title="Limpar a bronze"
## Desafio
Limpe os pedidos brutos (a camada **bronze**, com os dados como chegaram) para formar a camada **silver** (dados limpos). Complete: converter o texto da data em data e hora, deixar o status em **maiúsculas e sem espaços nas pontas**, e manter **um pedido por id**.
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
Leia o desafio na ordem. Data e hora, em inglês de banco de dados, é *timestamp*; a função de conversão é "to_" seguido dessa palavra. Maiúsculas, em inglês, é *upper case* ("caixa de cima"), e a função usa só a primeira palavra. Aparar espaços é "aparar" em inglês. Remover duplicados, em inglês, é "soltar os duplicados", e o método aceita uma lista de colunas.
## Explicação
O que cada parte faz:

- `F.to_timestamp("data_pedido")`: converte um texto como `"2025-03-01 10:00:00"` no tipo *timestamp* (data com hora), que permite ordenar e fazer contas com datas.
- `F.trim("status")`: remove os espaços do começo e do fim do texto (`" pago "` vira `"pago"`).
- `F.upper(...)`: passa o texto para maiúsculas. Como está em volta do `trim`, a ordem é de dentro para fora: primeiro tira os espaços, depois põe em maiúsculas.
- `.withColumn("status", ...)`: como `status` já existe, a coluna é **substituída** pela versão limpa.
- `.dropDuplicates(["id_pedido"])`: mantém uma linha por `id_pedido`. Os colchetes `[]` formam uma **lista** do Python, porque você pode passar várias colunas.
- `silver.printSchema()`: mostra as colunas e os tipos; `data_pedido` aparece como `timestamp`.

Por que não as outras peças: `to_string` não existe; `lower` deixaria em minúsculas; `strip` é do Python puro, não do Spark; `distinct()` não aceita lista de colunas e compara a linha **inteira**, então duas linhas do mesmo pedido com qualquer diferença continuariam lá; `cast` muda tipo, mas não foi o pedido para essas lacunas.

# @game id=g3-02 domain=3 type=blanks level=2 title="Classificar com when"
## Desafio
Crie a coluna `faixa` com três valores: **"alta"** quando `valor_total` é 100 ou mais, **"média"** quando é 40 ou mais, e **"baixa"** nos outros casos. Depois conte quantas vendas há em cada faixa.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
r = vendas.withColumn("faixa",
    F.[[when]](F.col("valor_total") >= 100, "alta")
     .[[when]](F.col("valor_total") >= 40, "média")
     .[[otherwise]]("baixa"))
display(r.groupBy("faixa").count())
```
## Peças
if_, case, elseif, default
## Dica
É o `CASE WHEN ... ELSE` do SQL escrito em PySpark: a palavra "quando" em inglês aparece duas vezes, e o caso "senão" tem nome próprio.
## Explicação
O que cada parte faz:

- `F.when(condição, valor)`: "quando a condição for verdadeira, use este valor".
- `.when(...)` encadeado: uma segunda condição, testada só se a primeira falhou.
- `.otherwise("baixa")`: o valor para todas as linhas que não entraram em nenhuma condição. Sem ele, essas linhas ficariam com nulo.
- `vendas.withColumn("faixa", ...)`: cria a coluna com o resultado.
- `r.groupBy("faixa").count()`: conta as vendas de cada faixa.

As condições são avaliadas **em ordem** e a primeira verdadeira vence. Uma venda de 150 passa no primeiro teste e vira "alta", sem chegar ao segundo. Se você invertesse as duas primeiras, toda venda de 40 ou mais viraria "média", e "alta" nunca apareceria.

Por que não as outras peças: `if_`, `case`, `elseif` e `default` não são funções do PySpark; a dupla correta é `when` e `otherwise`.

# @game id=g3-03 domain=3 type=write level=2 title="Join que encontra órfãos"
## Desafio
Encontre os **clientes que nunca fizeram pedido**. Complete o **tipo de join** (junção) que devolve só os clientes sem nenhum pedido correspondente.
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
É o join que mantém as linhas da **esquerda** que **não** têm par na direita. "Anti" quer dizer "contra", e o lado vem antes, separado por sublinhado.
## Explicação
Um *join* junta duas tabelas por uma coluna em comum. Aqui, `clientes.join(pedidos, "id_cliente", "left_anti")` compara as duas pela coluna `id_cliente`. A tabela de onde o join sai (`clientes`) é a "esquerda"; a passada entre parênteses (`pedidos`) é a "direita".

O que cada parte faz:

- `spark.read.json(...)` e `spark.read.csv(..., header=True, inferSchema=True)`: leem os pedidos (JSON) e os clientes (CSV com cabeçalho e tipos descobertos).
- `"left_anti"`: mantém só os clientes que **não** aparecem em `pedidos`.
- `sem_pedido.count()`: conta quantos são.

Tipos de join úteis:

- `inner`: só linhas com par dos dois lados.
- `left`: todas da esquerda, com nulos quando não há par.
- `left_semi`: linhas da esquerda que **têm** par (é o `EXISTS` do SQL).
- `left_anti`: linhas da esquerda que **não têm** par (é o `NOT EXISTS`).

`left_semi` e `left_anti` só devolvem colunas da esquerda e nunca repetem linhas, mesmo que um cliente tenha muitos pedidos. As formas `leftanti` e `anti` também são aceitas pelo Spark.

# @game id=g3-04 domain=3 type=blanks level=2 title="Broadcast na tabela pequena"
## Desafio
Junte as vendas (tabela **grande**) com as franquias (tabela **pequena**) de modo que as vendas **não precisem trocar de máquina**. Complete o import, a marcação da tabela pequena e a coluna que liga as duas.
## Código
```python
from pyspark.sql.functions import [[broadcast]]
vendas = spark.table("samples.padaria.vendas")
franquias = spark.table("samples.padaria.franquias")
res = vendas.join([[broadcast]](franquias), "[[id_franquia]]")
res.explain()
```
## Peças
cache, persist, id_cliente, repartition
## Dica
A palavra em inglês significa "transmitir para todos", como uma transmissão de TV. A coluna de ligação é o código da franquia, que existe nas duas tabelas.
## Explicação
O problema: num join comum, o Spark faz *shuffle* (embaralhamento) das duas tabelas, ou seja, manda as linhas pela rede para que as de mesma chave fiquem na mesma máquina. Com uma tabela grande, isso custa caro.

A solução, o *broadcast join*: uma cópia inteira da tabela pequena é enviada para cada *executor* (as máquinas que fazem o trabalho). Assim cada executor junta as vendas que já tem, sem mover a tabela grande.

O que cada parte faz:

- `from pyspark.sql.functions import broadcast`: traz só a função `broadcast`.
- `broadcast(franquias)`: marca a tabela de franquias como "pequena, pode copiar para todos".
- `vendas.join(..., "id_franquia")`: junta pela coluna `id_franquia`.
- `res.explain()`: imprime o plano. Nele aparece `BroadcastHashJoin`.

O Spark já faz isso sozinho quando a tabela pequena fica abaixo do limite `spark.sql.autoBroadcastJoinThreshold` (10 MB por padrão). A marcação garante o broadcast quando você sabe que a tabela é pequena.

Por que não as outras peças: `cache` e `persist` guardam dados em memória, sem mudar a estratégia de join; `repartition` redistribui com shuffle, o oposto do objetivo; `id_cliente` não existe na tabela de franquias.

# @game id=g3-05 domain=3 type=blanks level=3 title="Top 3 por franquia"
## Desafio
Uma pergunta clássica de entrevista: mostre os **3 produtos de maior receita em cada franquia**. Complete a definição da **janela** (o grupo de linhas que é comparado) e a função que dá a posição de cada produto.
## Código
```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window
vendas = spark.table("samples.padaria.vendas")
rec = vendas.groupBy("id_franquia", "produto").agg(F.sum("valor_total").alias("receita"))
w = Window.[[partitionBy]]("id_franquia").[[orderBy]](F.desc("receita"))
top = rec.withColumn("pos", F.[[dense_rank]]().[[over]](w)).filter("pos <= 3")
display(top.orderBy("id_franquia", "pos").limit(9))
```
## Peças
groupBy, sortBy, sum, apply, rank_by
## Dica
A janela é **separada** por franquia e **ordenada** por receita. A função de posição é o ranking "denso" (sem buracos), e ela é aplicada "sobre" a janela, palavra que em inglês tem 4 letras.
## Explicação
Uma **função de janela** calcula algo para cada linha olhando um grupo de linhas relacionadas, sem juntar tudo numa linha só (como o `groupBy` faria).

O que cada parte faz:

- `rec = vendas.groupBy("id_franquia", "produto").agg(F.sum("valor_total").alias("receita"))`: soma a receita de cada produto em cada franquia.
- `from pyspark.sql.window import Window`: traz a ferramenta de janelas.
- `Window.partitionBy("id_franquia")`: cada franquia é uma janela separada; as posições recomeçam do 1 em cada uma. Aqui "partição" é só esse grupo lógico.
- `.orderBy(F.desc("receita"))`: dentro da janela, ordena da maior receita para a menor.
- `F.dense_rank().over(w)`: dá a posição (1, 2, 3...) dentro da janela `w`. `.over(w)` quer dizer "calcule sobre esta janela".
- `.filter("pos <= 3")`: mantém posições 1, 2 e 3. O filtro foi escrito como texto em SQL, o que o `filter` também aceita.

Diferença entre as funções de posição, com receitas 100, 100, 90:

- `dense_rank`: 1, 1, 2 (empates dividem a posição e não deixa buraco). Por isso uma franquia pode ter mais de 3 linhas.
- `rank`: 1, 1, 3 (deixa buraco depois do empate).
- `row_number`: 1, 2, 3 (desempata sem critério), então cada franquia teria exatamente 3 linhas.

Por que não as outras peças: `groupBy` e `sum` não definem janela; `sortBy`, `apply` e `rank_by` não existem nessa API.

# @game id=g3-06 domain=3 type=order level=2 title="Deduplicar mantendo o mais recente"
## Desafio
Ordene as linhas da consulta que mantém só a versão **mais recente** de cada `id`. Os dados de exemplo têm duas versões do id 1 e uma do id 2. Uma linha é armadilha.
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
A numeração precisa recomeçar em cada `id`; sem isso, só a linha mais recente da tabela toda receberia o número 1.
## Explicação
O que cada parte faz:

- `FROM VALUES (1, 'v1', DATE'2025-01-01'), ... AS t(id, versao, data)`: cria uma tabelinha na hora. `DATE'2025-01-01'` escreve uma data. `AS t(id, versao, data)` nomeia a tabela e as colunas.
- `ROW_NUMBER() OVER (PARTITION BY id ORDER BY data DESC) AS rn`: numera as linhas 1, 2, 3... dentro de cada `id` (`PARTITION BY id`), da data mais nova para a mais velha (`ORDER BY data DESC`). A mais recente de cada id recebe 1.
- `SELECT *, ...`: o asterisco traz todas as colunas, e a vírgula acrescenta a coluna `rn`.
- O SELECT de dentro está entre parênteses: é uma **subconsulta**, cujo resultado vira a tabela do SELECT de fora.
- `WHERE rn = 1`: fica só com a primeira de cada id.
- `SELECT id, versao`: mostra o resultado: `(1, 'v2')` e `(2, 'x')`.

Por que a linha errada falha: sem `PARTITION BY id`, a numeração seria única para a tabela inteira, e só uma linha no total teria `rn = 1`; o id 2 sumiria.

Esse padrão é usado antes de todo `MERGE` (o comando que atualiza e insere numa tabela de uma vez): ele exige que a origem tenha uma linha só por chave.

# @game id=g3-07 domain=3 type=blanks level=2 title="Upsert com MERGE"
## Desafio
Faça um *upsert* (atualizar o que existe e inserir o que é novo) na tabela de produtos, numa operação só. Complete o comando, a condição de ligação e os dois casos: quando o produto já existe e quando não existe.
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
O comando é "mesclar para dentro". A ligação vem depois da palavra "em" (em inglês, de duas letras). Os casos são "quando casar" e "quando não casar".
## Explicação
O que cada parte faz:

- `CREATE OR REPLACE TABLE` e `INSERT INTO`: criam a tabela de destino com os produtos 1 (Pão) e 2 (Croissant).
- `MERGE INTO main.default.dim_jogo t`: a tabela de **destino**, com o apelido `t`.
- `USING (SELECT * FROM VALUES ... AS s(id, nome, preco)) s`: a **origem**, com os dados novos e o apelido `s`. Ela traz o produto 1 com novo nome e preço e o produto 3, que é novo.
- `ON t.id = s.id`: a condição que diz quando uma linha da origem corresponde a uma do destino.
- `WHEN MATCHED THEN UPDATE SET *`: quando casar, atualiza todas as colunas com os valores da origem (o asterisco quer dizer "todas").
- `WHEN NOT MATCHED THEN INSERT *`: quando não casar, insere a linha inteira.
- `SELECT * ... ORDER BY id`: mostra o resultado.

O resultado: o produto 1 foi atualizado (Pão Italiano, 21.0), o 3 foi inserido e o 2 ficou como estava, porque não estava na origem.

Para também apagar do destino o que sumiu da origem, existe `WHEN NOT MATCHED BY SOURCE THEN DELETE`.

Por que não as outras peças: `UPSERT INTO` não existe no Databricks; `WHERE` não liga as tabelas no MERGE; `EXISTS` e `MISSING` não são cláusulas do MERGE.

# @game id=g3-08 domain=3 type=write level=2 title="Aceitar coluna nova"
## Desafio
A tabela tem as colunas `id` e `nome`, mas o DataFrame novo traz também a coluna `tipo`. Complete a opção de escrita que **autoriza** a tabela a ganhar essa coluna nova.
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
Escreva o nome da opção e o valor, entre aspas e separados por vírgula. O nome da opção significa "mesclar o schema".
## Explicação
O que cada parte faz:

- `spark.sql("CREATE OR REPLACE TABLE ... (id INT, nome STRING)")`: cria a tabela com duas colunas.
- `spark.createDataFrame([(1, "Torta", "doce")], "id INT, nome STRING, tipo STRING")`: cria um DataFrame com uma linha e três colunas.
- `novo.write.mode("append")`: prepara uma gravação que **acrescenta** linhas, sem apagar as existentes.
- `.option("mergeSchema", "true")`: autoriza acrescentar à tabela as colunas que ela ainda não tem.
- `.saveAsTable(...)`: grava na tabela.
- `display(spark.table(...))`: mostra a tabela, agora com a coluna `tipo`.

Sem `mergeSchema`, o Delta **recusa** a escrita. Isso se chama *schema enforcement* (o schema é imposto): a tabela protege seu formato. Não é defeito, é segurança: colunas novas só entram quando você autoriza, o que se chama *schema evolution* (evolução do schema).

A forma `"mergeSchema", True` também é aceita: `True` é o "verdadeiro" do Python, e o Spark entende igual ao texto `"true"`.

# @game id=g3-09 domain=3 type=blanks level=1 title="Contar sem cair na armadilha do NULL"
## Desafio
O DataFrame tem 3 linhas, e uma delas tem `valor` nulo. Complete as lacunas para calcular, numa linha só: o total de linhas, quantas têm `valor` preenchido e a média de `valor`.
## Código
```python
from pyspark.sql import functions as F
df = spark.createDataFrame([(1, 10.0), (2, None), (3, 5.0)], "id INT, valor DOUBLE")
display(df.agg(F.count([["*"]]).alias("linhas"), F.count([["valor"]]).alias("com_valor"), F.[[avg]]("valor").alias("media")))
```
## Peças
"id", sum, mean_all
## Dica
Para contar todas as linhas, passe o asterisco; para contar só as preenchidas, passe o nome da coluna. A média tem uma função de três letras (de *average*).
## Explicação
O que cada parte faz:

- `spark.createDataFrame([(1, 10.0), (2, None), (3, 5.0)], "id INT, valor DOUBLE")`: três linhas; `None` é nulo.
- `df.agg(...)`: calcula resumos da tabela inteira numa linha só.
- `F.count("*")`: conta todas as linhas, com ou sem nulos: 3.
- `F.count("valor")`: conta só as linhas em que `valor` **não** é nulo: 2.
- `F.avg("valor")`: a média, que também ignora nulos: (10 + 5) / 2 = 7.5.
- `.alias(...)`: dá nome a cada coluna do resultado.

Resultado: `linhas = 3`, `com_valor = 2`, `media = 7.5`.

A armadilha: se você trocasse os nulos por zero antes (com `fillna(0)`), a média viraria (10 + 0 + 5) / 3 = 5.0. Zero e "desconhecido" não são a mesma coisa.

Por que não as outras peças: `"id"` também contaria 3, porque `id` não tem nulos, mas o desafio pede o total de linhas, que é o `"*"`; `sum` daria a soma (15), não a média; `mean_all` não existe (o sinônimo de `avg` é `mean`).

# @game id=g3-10 domain=3 type=write level=3 title="Função reutilizável no catálogo"
## Desafio
Crie no catálogo uma **função SQL** que aplica 12% de imposto sobre um valor. Complete a palavra-chave que vem antes da conta que a função devolve.
## Código
```sql
CREATE OR REPLACE FUNCTION main.default.imposto_jogo(valor DOUBLE) RETURNS DOUBLE
[[RETURN]] round(valor * 1.12, 2);
SELECT produto, valor_total, main.default.imposto_jogo(valor_total) AS com_imposto
FROM samples.padaria.vendas LIMIT 3
```
## Dica
Repare que `RETURNS DOUBLE` (com S) só declara o **tipo** do resultado. A palavra que vem antes da **expressão** é a mesma, sem o S.
## Explicação
O que cada parte faz:

- `CREATE OR REPLACE FUNCTION main.default.imposto_jogo(valor DOUBLE)`: cria (ou recria) a função, com nome de três níveis como uma tabela. Entre parênteses, o **parâmetro**: a função recebe um número decimal chamado `valor`.
- `RETURNS DOUBLE`: declara que a função devolve um número decimal.
- `RETURN round(valor * 1.12, 2)`: a conta que a função devolve. `valor * 1.12` acrescenta 12% (multiplicar por 1.12 é o valor mais 12% dele). `round(x, 2)` arredonda para **2 casas decimais**, como em dinheiro.
- O `;` separa os comandos.
- `main.default.imposto_jogo(valor_total)`: usa a função na consulta, passando a coluna `valor_total` para cada linha. `LIMIT 3` mostra 3 linhas.

O resultado tem o produto, o valor original e o valor com imposto.

Por que preferir funções SQL: o motor as otimiza como qualquer expressão. Já as **UDFs** Python comuns (funções escritas em Python pelo usuário) são bem mais lentas, porque cada linha precisa viajar entre o motor do Spark, que roda na JVM (a plataforma Java), e o Python.

# @game id=g3-11 domain=3 type=blanks level=2 title="Pivot por forma de pagamento"
## Desafio
Monte uma tabela com os **produtos nas linhas** e as **formas de pagamento nas colunas**, mostrando em cada célula a soma das quantidades vendidas.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
tab = vendas.groupBy("produto").[[pivot]]("forma_pagamento", ["pix", "cartao", "dinheiro"]).[[agg]](F.sum("quantidade"))
display(tab.limit(5))
```
## Peças
unpivot, transpose, select, count
## Dica
A operação que "gira" valores de linha em colunas tem o nome de "girar" em inglês (como o pivô de uma porta). Depois dela vem o método de agregar.
## Explicação
O que cada parte faz:

- `vendas.groupBy("produto")`: cada produto vira uma linha do resultado.
- `.pivot("forma_pagamento", ["pix", "cartao", "dinheiro"])`: cada valor de `forma_pagamento` da lista vira uma **coluna**.
- `.agg(F.sum("quantidade"))`: o que vai em cada célula: a soma das quantidades daquele produto naquela forma de pagamento.
- `display(tab.limit(5))`: mostra 5 linhas.

O resultado é como uma tabela dinâmica de planilha: uma linha por produto e as colunas `pix`, `cartao` e `dinheiro`.

Passar a lista de valores é opcional, mas evita uma consulta extra que o Spark faria só para descobrir os valores distintos, e fixa a ordem das colunas. O caminho inverso (colunas virando linhas) é `unpivot`.

Por que não as outras peças: `unpivot` faz o contrário; `transpose` não é método de DataFrame do Spark; `select` só escolhe colunas; `count` contaria linhas, mas aqui o pedido é somar quantidades com `agg`.

# @game id=g3-12 domain=3 type=blanks level=3 title="Pipeline declarativo com qualidade"
## Desafio
Num pipeline declarativo, complete a tabela **silver** de pedidos que: é uma *streaming table* (processa só o que chega de novo), **descarta** pedidos com valor inválido, **para a atualização** se faltar o id, e lê a bronze como **fluxo**.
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
O tipo de tabela é "tabela de streaming". Descartar a linha é "soltar a linha"; parar é "falhar a atualização". Para ler como fluxo, use a palavra "stream" em volta do nome da bronze.
## Explicação
Contexto: num **pipeline declarativo** (Lakeflow Spark Declarative Pipelines), você declara as tabelas e o Databricks cuida de criar, atualizar e ordenar tudo. Este código roda dentro de um pipeline, não numa célula comum.

O que cada parte faz:

- `CREATE OR REFRESH STREAMING TABLE pedidos_silver`: cria a tabela ou atualiza o que já existe. *Streaming table* processa cada linha nova uma única vez.
- `CONSTRAINT valor_valido EXPECT (valor_total > 0)`: uma *expectation* (regra de qualidade) com nome `valor_valido`.
- `ON VIOLATION DROP ROW`: linhas que violam a regra são descartadas, e a contagem fica registrada.
- `ON VIOLATION FAIL UPDATE`: se alguma linha violar a regra, a atualização inteira falha e para.
- `AS SELECT * FROM STREAM(pedidos_bronze)`: lê a bronze como fluxo, pegando só o que é novo.

Sem `ON VIOLATION`, a expectation só **registra** a violação e mantém a linha (é o modo "avisar"). As contagens de linhas aprovadas e reprovadas ficam no *event log* (registro de eventos) do pipeline.

Por que não as outras peças: `MATERIALIZED VIEW` recalcula resultados e não é para ingestão incremental; `DELETE ROW`, `STOP` e `WARN` não existem nessa sintaxe (o "avisar" é simplesmente não escrever `ON VIOLATION`); `LIVE` é uma palavra antiga, que não lê como fluxo.

# @game id=g3-13 domain=3 type=order level=3 title="Bronze, silver e gold no pipeline"
## Desafio
Ordene as três declarações do pipeline, da origem até o consumo: **bronze** (dados brutos), **silver** (limpos) e **gold** (agregados para negócio). Uma das linhas é armadilha.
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
Cada camada lê a anterior. A gold é uma agregação que precisa refletir a silver inteira, por isso é uma *materialized view*, e ela não lê com `STREAM()`.
## Explicação
O que cada linha faz:

- **bronze**: `STREAMING TABLE ... AS SELECT * FROM STREAM read_files(pasta, format => 'json')` lê os arquivos JSON novos da pasta, sem mudar nada.
- **silver**: lê a bronze como fluxo (`STREAM(bronze)`), escolhe colunas e converte o valor com `CAST(valor_total AS DOUBLE)`, que transforma o texto em número decimal. `AS valor` renomeia a coluna.
- **gold**: `MATERIALIZED VIEW ... AS SELECT status, sum(valor) AS receita FROM silver GROUP BY status` soma a receita por status.

Dois tipos de tabela:

- *Streaming table*: processa cada linha nova **uma vez** e acrescenta. Boa para ingestão.
- *Materialized view*: guarda o resultado de uma consulta e o recalcula (de forma incremental quando possível) a cada atualização, sobre a fonte inteira. Boa para agregações.

Por que a linha errada falha: uma materialized view não pode ler com `STREAM(...)`. E uma soma por status precisa enxergar todas as linhas da silver, não só as novas.

Sobre a ordem: no pipeline, o Databricks descobre a ordem real sozinho, montando um **DAG** (o grafo de dependências: quem lê quem). Escrever de cima para baixo só ajuda quem lê o código.

# @game id=g3-14 domain=3 type=write level=3 title="Desfazer um estrago"
## Desafio
Alguém rodou um `UPDATE` que zerou todos os valores. Escreva o comando completo que **restaura** a tabela `main.default.restore_jogo` para a versão 1, o estado logo depois do INSERT.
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
O verbo é "restaurar" em inglês, seguido do nome da tabela e de uma expressão parecida com a do *time travel* ("para a versão de número...").
## Explicação
Como contar as versões desta tabela recém-criada: 0 = CREATE, 1 = INSERT (valores 10.0 e 20.0), 2 = UPDATE (tudo zerado).

O que cada parte faz:

- `UPDATE main.default.restore_jogo SET v = 0`: sem `WHERE`, muda **todas** as linhas. É o estrago.
- `RESTORE TABLE main.default.restore_jogo TO VERSION AS OF 1`: volta o conteúdo da tabela ao da versão 1.
- `SELECT * ... ORDER BY id`: mostra de novo os valores 10.0 e 20.0.

Diferença importante: `SELECT ... VERSION AS OF 1` só **consulta** o passado; `RESTORE` **muda** a tabela.

O `RESTORE` não apaga o histórico: ele cria uma **nova** versão (a 3) com o conteúdo da versão 1. Por isso até o restore pode ser desfeito.

As formas sem a palavra `TABLE` ou sem `TO` também são aceitas pelo Databricks.

# @game id=g4-01 domain=4 type=blanks level=1 title="Passar um valor entre tarefas"
## Desafio
Num *job* (execução agendada com várias tarefas), a tarefa `ingestao` publica quantas linhas leu, e a tarefa seguinte lê esse número. Complete o recurso de **valores de tarefa**, o método que publica, o método que lê e o parâmetro com o valor de teste usado fora de um job.
## Código
```python
n = spark.table("samples.padaria.vendas").count()
dbutils.jobs.[[taskValues]].[[set]](key="linhas", value=n)
lido = dbutils.jobs.taskValues.[[get]](taskKey="ingestao", key="linhas", [[debugValue]]=0)
print(lido)
```
## Peças
widgets, put, read, defaultValue
## Dica
"Valores de tarefa" em inglês, numa palavra só com V maiúsculo. Um lado "define" o valor, o outro "pega". O valor de teste se chama "valor de depuração" em inglês.
## Explicação
O que cada parte faz:

- `n = spark.table(...).count()`: conta as linhas e guarda em `n`.
- `dbutils.jobs.taskValues.set(key="linhas", value=n)`: publica o valor `n` com o nome (`key`, chave) `"linhas"`. Outras tarefas do mesmo job podem ler.
- `dbutils.jobs.taskValues.get(taskKey="ingestao", key="linhas", debugValue=0)`: lê o valor `"linhas"` publicado pela tarefa `ingestao`. `taskKey` é o nome da tarefa de origem.
- `debugValue=0`: o valor devolvido quando o notebook roda **fora** de um job (por exemplo, quando você testa à mão). Sem ele, fora de um job o `get` dá erro.
- `print(lido)`: mostra o valor lido. Aqui, fora de um job, aparece `0`.

*Task values* servem para valores pequenos (contagens, datas, listas curtas). Eles também alimentam condições no job, como `{{tasks.ingestao.values.linhas}} > 0`. As chaves duplas `{{...}}` são **referências dinâmicas**: o Databricks troca pelo valor real na hora de rodar.

Por que não as outras peças: `widgets` lê parâmetros do notebook, não valores de outra tarefa; `put` e `read` não são métodos de `taskValues`; `defaultValue` não existe (o parâmetro parecido se chama `default`: é o valor usado dentro de um job quando a chave não foi publicada, e não substitui o `debugValue` fora de um job).

# @game id=g4-02 domain=4 type=write level=1 title="Ler um parâmetro do job"
## Desafio
O job passa um parâmetro chamado `ambiente`. Escreva a expressão que **lê o valor** desse parâmetro dentro do notebook e o guarda na variável `ambiente`.
## Código
```python
dbutils.widgets.text("ambiente", "dev")
ambiente = [[dbutils.widgets.get("ambiente")]]
print("Rodando em:", ambiente)
```
## Dica
Parâmetros de job chegam ao notebook como *widgets* (campos de parâmetro). Use o utilitário `dbutils`, a parte de widgets e o verbo "pegar", passando o nome entre aspas.
## Explicação
O que cada parte faz:

- `dbutils.widgets.text("ambiente", "dev")`: cria um widget de texto chamado `ambiente`, com valor padrão `"dev"`. Ele garante que o código funcione quando você roda o notebook à mão.
- `dbutils.widgets.get("ambiente")`: lê o valor atual do widget, sempre como texto.
- `ambiente = ...`: guarda esse valor na variável.
- `print("Rodando em:", ambiente)`: mostra o valor.

Quando o notebook roda como tarefa de um job, o parâmetro `ambiente` do job substitui o padrão. Assim o mesmo notebook serve para desenvolvimento (*dev*) e produção (*prod*): em produção o job envia `ambiente = prod` e o código grava no catálogo certo.

# @game id=g4-03 domain=4 type=blanks level=2 title="Run if certo para cada tarefa"
## Desafio
Neste trecho de configuração de job (em YAML), escolha a regra `run_if` ("rodar se") de cada tarefa: a **limpeza** deve rodar **sempre** que a carga terminar, com sucesso ou falha; o **alerta** deve rodar **só se algo falhou**.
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
Uma regra diz "todas terminaram" (com ou sem falha). A outra diz "pelo menos uma falhou". Os nomes são essas frases em inglês, em maiúsculas e com sublinhados.
## Explicação
**YAML** é um formato de texto para configurações, em que a indentação (os espaços à esquerda) mostra o que está dentro de quê, e o `-` começa um item de lista.

O que cada parte faz:

- `task_key`: o nome da tarefa.
- `depends_on: [{task_key: carga}]`: a tarefa só começa depois que a tarefa `carga` terminar. Em YAML, os colchetes `[ ]` formam uma **lista** (aqui, a lista de tarefas de que esta depende, com um item só) e as chaves `{ }` agrupam pares `nome: valor` (aqui, o item diz qual é a tarefa).
- `run_if`: a regra que decide se a tarefa roda, olhando o resultado das tarefas de que ela depende.

As opções de `run_if`:

- `ALL_SUCCESS` (padrão): todas deram certo.
- `ALL_DONE`: todas terminaram, com qualquer resultado. É o "finally" (o "faça de qualquer jeito") do job, ideal para limpeza.
- `AT_LEAST_ONE_FAILED`: pelo menos uma falhou. Ideal para alertas.
- `NONE_FAILED`: nenhuma falhou, mas algumas podem ter sido puladas. Serve depois de uma tarefa *if/else*, em que o ramo não escolhido fica com o estado *Excluded* (excluído), que não é falha.
- Existem também `AT_LEAST_ONE_SUCCESS` e `ALL_FAILED`.

Por que não as outras peças: `ALL_SUCCESS` não roda a limpeza quando a carga falha; `NONE_FAILED` também não roda depois de uma falha; `ALWAYS` e `ON_ERROR` não existem.

# @game id=g4-04 domain=4 type=write level=2 title="Cron do Databricks"
## Desafio
Escreva a expressão de agendamento no formato **Quartz** (o formato de *cron* usado pelo Databricks) para o job rodar **todos os dias às 06:30**.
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
Escreva seis valores separados por espaço, nesta ordem: segundos, minutos, horas, dia do mês, mês e dia da semana. Segundos, minutos e horas são números. Para dia do mês e mês, use o símbolo que quer dizer "qualquer valor" (o asterisco). Para o dia da semana, use o ponto de interrogação, que quer dizer "sem valor específico".
## Explicação
A linha `quartz_cron_expression: "..."` é o campo do agendamento do job; a expressão vai entre aspas porque é um texto.

Os seis campos do Quartz, nesta ordem: **segundos, minutos, horas, dia do mês, mês, dia da semana**.

A resposta `0 30 6 * * ?` quer dizer:

- `0`: no segundo 0;
- `30`: no minuto 30;
- `6`: às 6 horas;
- `*`: em qualquer dia do mês;
- `*`: em qualquer mês;
- `?`: "sem valor específico" para o dia da semana. O Quartz exige `?` em um dos dois campos de dia (do mês ou da semana), porque não dá para fixar os dois ao mesmo tempo.

Dois cuidados: o Quartz tem **segundos** no primeiro campo, diferente do cron do Linux, que começa nos minutos. E o horário vale no **fuso** configurado no agendamento: com o fuso errado, o job roda horas antes ou depois do esperado.

# @game id=g4-05 domain=4 type=order level=2 title="DAG de um job"
## Desafio
Ordene as tarefas do job (em YAML) para declarar: a **ingestão**, a **silver** que depende dela e a **gold** que depende da silver. Mantenha cada bloco de tarefa com suas linhas juntas.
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
Cada `depends_on` aponta para a tarefa anterior. Quem não depende de ninguém vem primeiro.
## Explicação
O que cada parte faz:

- `tasks:`: a lista de tarefas do job. Cada `-` começa uma tarefa.
- `task_key`: o nome da tarefa.
- `notebook_task: {notebook_path: ./01_bronze}`: a tarefa roda o notebook nesse caminho (`./` quer dizer "na mesma pasta do arquivo de configuração"). As chaves `{ }` agrupam pares `nome: valor` numa linha só.
- `depends_on: [{task_key: ingestao}]`: só começa depois que `ingestao` terminar com sucesso. Os colchetes `[ ]` são uma lista (uma tarefa pode depender de várias).

O resultado é a cadeia `ingestao ▶ silver ▶ gold`.

As dependências formam um **DAG** (*directed acyclic graph*, grafo direcionado sem ciclos): setas que dizem quem vem depois de quem, sem nunca voltar ao começo. Tarefas sem dependência entre si rodam em **paralelo**, ao mesmo tempo.

# @game id=g4-06 domain=4 type=blanks level=3 title="For each por estado"
## Desafio
Configure uma tarefa **For each** ("para cada") que roda o mesmo notebook para cada UF da lista, com **2 execuções ao mesmo tempo**. Complete o nome do campo de paralelismo e a referência que entrega a UF atual ao notebook.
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
O campo de execuções simultâneas tem o nome de "concorrência" em inglês. O item atual chega numa referência dinâmica entre chaves duplas, com a palavra "entrada" em inglês.
## Explicação
O que cada parte faz:

- `for_each_task:`: diz que esta tarefa repete outra tarefa para cada item de uma lista.
- `inputs: '["SP", "RJ", "MG", "PR"]'`: a lista de itens, escrita como texto em formato JSON (por isso as aspas simples em volta).
- `concurrency: 2`: quantas repetições rodam ao mesmo tempo.
- `task:`: a tarefa que será repetida (aqui, `processa_uf`, que roda um notebook).
- `base_parameters: {uf: "{{input}}"}`: passa ao notebook o parâmetro `uf`. `{{input}}` é uma **referência dinâmica**: em cada repetição, o Databricks a troca pelo item atual (`SP`, depois `RJ`...). O notebook lê com `dbutils.widgets.get("uf")`.

O resultado: 4 repetições, 2 por vez.

A lista também pode vir de outra tarefa, com `{{tasks.listar.values.ufs}}` (um *task value* publicado por uma tarefa chamada `listar`).

Por que não as outras peças: `parallel` e `workers` não são campos do For each; `{{item}}` e `{{job.input}}` não são referências válidas.

# @game id=g5-01 domain=5 type=blanks level=1 title="Targets de um bundle"
## Desafio
Complete o arquivo `databricks.yml` de um **bundle** (um pacote de código e configuração que se implanta de uma vez) com dois ambientes: um de **desenvolvimento** (o padrão) e um de **produção**.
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
Os ambientes de um bundle se chamam "alvos" em inglês, no plural. Os modos são as palavras "desenvolvimento" e "produção" em inglês.
## Explicação
Um **Databricks Asset Bundle** (bundle) descreve em arquivos de texto os jobs, pipelines e notebooks de um projeto, para implantar tudo de uma vez pela linha de comando.

O que cada parte faz:

- `bundle:` e, recuado embaixo, `name: vendas`: o nome do bundle. Em YAML, o recuo (os espaços à esquerda) mostra o que fica dentro de quê: `dev` e `prod` ficam dentro de `targets`, e `mode` fica dentro de cada alvo.
- `targets:`: a lista de **alvos**, os ambientes para onde o bundle pode ser implantado.
- `dev:` e `prod:`: os nomes dos alvos (você escolhe).
- `mode: development`: modo de desenvolvimento. Os recursos ganham o prefixo `[dev seu_usuario]` e os agendamentos ficam pausados, para cada pessoa testar sem atrapalhar ninguém.
- `default: true`: este alvo é usado quando você não escolhe nenhum.
- `mode: production`: modo de produção. O Databricks faz verificações extras para garantir que a implantação está pronta para produção.

Por que não as outras peças: `environments` é um nome antigo, substituído por `targets`; `staging`, `debug` e `release` não são valores de `mode`.

# @game id=g5-02 domain=5 type=order level=1 title="Ciclo de deploy"
## Desafio
Ordene os comandos da **CLI** (o programa de linha de comando do Databricks) no fluxo de entrega de um bundle no ambiente dev: criar o projeto, conferir, implantar e executar. Um comando é armadilha.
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
Criar, conferir, implantar, executar. Um dos comandos faz o oposto de implantar e não pertence ao fluxo.
## Explicação
O que cada comando faz:

- `databricks bundle init`: cria um projeto de bundle a partir de um modelo.
- `databricks bundle validate -t dev`: confere se a configuração está correta. `-t dev` escolhe o alvo (*target*) `dev`.
- `databricks bundle deploy -t dev`: implanta: envia os arquivos e cria ou atualiza jobs e pipelines no workspace.
- `databricks bundle run -t dev job_vendas`: executa o recurso `job_vendas` já implantado.

Por que o comando extra não entra: `databricks bundle destroy` **remove** tudo o que o bundle implantou. Ele é útil para limpar, não para entregar.

Na vida real: no **CI** (integração contínua, as verificações automáticas a cada mudança), o `validate` roda em cada *pull request* (pedido de revisão de código). No **CD** (entrega contínua), o `deploy -t prod` roda depois da aprovação, usando um *service principal* (uma identidade de máquina, não de pessoa).

# @game id=g5-03 domain=5 type=write level=2 title="Usar uma variável"
## Desafio
No `databricks.yml`, passe para o notebook o parâmetro `catalogo` com o valor da **variável** `catalogo` do bundle, para que cada ambiente use o seu catálogo.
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
Variáveis de bundle usam cifrão e chaves simples, com o prefixo `var.` antes do nome.
## Explicação
O que cada parte faz:

- `base_parameters:`: os parâmetros enviados ao notebook (que os lê com `dbutils.widgets.get`).
- `catalogo: ${var.catalogo}`: o nome do parâmetro, dois-pontos e o valor. `${...}` é uma **referência de bundle**: na implantação, ela é trocada pelo valor da variável `catalogo`. O `var.` indica que é uma variável declarada no bundle.

Assim, no alvo dev o valor pode ser `dev_catalog` e no prod, `prod_catalog`, sem mudar o código.

De onde vem o valor, da fonte mais forte para a mais fraca:

1. a opção `--var` na linha de comando;
2. a variável de ambiente `BUNDLE_VAR_catalogo` (um valor configurado no sistema);
3. o valor definido no alvo;
4. o valor `default` (padrão) declarado na variável.

Não confunda com `{{...}}` (chaves duplas): essas são referências dinâmicas de jobs, trocadas na hora da execução, não na implantação. A forma com aspas, `"${var.catalogo}"`, também é aceita.

# @game id=g5-04 domain=5 type=blanks level=2 title="Login e perfis da CLI"
## Desafio
Complete os dois comandos da CLI: o primeiro faz **login** no workspace de produção (com OAuth) e o segundo **implanta** o bundle usando o perfil de credenciais chamado `PROD`.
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
O grupo de comandos de autenticação tem o nome abreviado de "autenticação" em inglês. A opção que escolhe um perfil começa com dois traços e se chama "perfil" em inglês.
## Explicação
O que cada parte faz:

- `databricks auth login --host https://...`: abre o navegador para você entrar no workspace e guarda as credenciais. `--host` é o endereço do workspace. O login usa **OAuth**, um padrão em que você entra pelo navegador e a ferramenta recebe um acesso temporário, sem guardar senha.
- As credenciais ficam salvas num **perfil**, um bloco com nome dentro do arquivo `~/.databrickscfg` (o `~` é a sua pasta pessoal).
- `databricks bundle deploy -t prod --profile PROD`: implanta no alvo `prod` usando as credenciais do perfil `PROD`. Opções que começam com `--` (as *flags*) ajustam o comando.

Boas práticas: OAuth é o recomendado; o **PAT** (*personal access token*, um token pessoal de longa duração) é considerado legado. Em CI/CD (automação de testes e entregas), use um *service principal* (identidade de máquina) com **OAuth M2M** (máquina para máquina).

Por que não as outras peças: `token` e `user` não são o grupo de login; `--target-user` e `--env` não existem na CLI.

# @game id=g5-05 domain=5 type=write level=3 title="Sobrescrever variável no deploy"
## Desafio
Implante o bundle no alvo `prod`, mas gravando no catálogo `teste_catalog`, **sem editar o arquivo** `databricks.yml`. Escreva a opção da linha de comando que sobrescreve a variável `catalogo`.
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
A opção começa com dois traços, tem o nome abreviado de "variável" e recebe um texto no formato "nome=valor".
## Explicação
O que cada parte faz:

- `databricks bundle deploy -t prod`: implanta no alvo `prod`.
- `--var="catalogo=teste_catalog"`: define, só nesta execução, que a variável `catalogo` vale `teste_catalog`. As aspas protegem o texto para o terminal; as formas `--var=catalogo=teste_catalog` e `--var "catalogo=teste_catalog"` também funcionam.

Por que funciona: a linha de comando é a fonte mais forte de valor para variáveis de bundle. A ordem, da mais forte para a mais fraca, é: `--var`, variável de ambiente `BUNDLE_VAR_catalogo`, valor do alvo e `default`.

# @game id=g6-01 domain=6 type=blanks level=1 title="Configurar o shuffle"
## Desafio
Mude para **64** o número de partições usadas depois de um *shuffle* (troca de dados entre máquinas) e confira o valor. A última linha mostra se o **AQE** (otimização automática durante a execução) está ligado.
## Código
```python
spark.conf.[[set]]("spark.sql.[[shuffle]].partitions", "64")
print(spark.conf.[[get]]("spark.sql.shuffle.partitions"))
print(spark.conf.get("spark.sql.adaptive.enabled"))
```
## Peças
put, read, broadcast, files
## Dica
Configurações se escrevem com "definir" e se leem com "pegar", em inglês. O nome da configuração tem o próprio termo "embaralhamento" em inglês no meio.
## Explicação
Uma **partição** é um pedaço dos dados que uma máquina processa de cada vez. Depois de um *shuffle* (por exemplo, num `groupBy` ou num join), o Spark divide o resultado em um número fixo de partições.

O que cada parte faz:

- `spark.conf`: as configurações da sessão do Spark.
- `spark.conf.set("spark.sql.shuffle.partitions", "64")`: define o número de partições depois de um shuffle. O valor vai como texto.
- `spark.conf.get("spark.sql.shuffle.partitions")`: lê o valor atual; `print` mostra `64`.
- `spark.conf.get("spark.sql.adaptive.enabled")`: mostra se o AQE está ligado (`true`).

O padrão é **200** partições, muito para dados pequenos (muitas tarefas minúsculas) e pouco para dados enormes. Com o **AQE** (*Adaptive Query Execution*, execução adaptativa) ligado, o Spark olha o tamanho real dos dados durante a execução e junta sozinho partições pequenas depois do shuffle.

Por que não as outras peças: `put` e `read` não são métodos de `spark.conf`; `broadcast` e `files` formam nomes de outras configurações.

# @game id=g6-02 domain=6 type=blanks level=2 title="Liquid clustering"
## Desafio
Crie uma tabela organizada por *liquid clustering* (agrupamento de dados que acelera filtros) nas colunas mais filtradas, reorganize os arquivos e, por fim, deixe o Databricks **escolher sozinho** as colunas de agrupamento.
## Código
```sql
CREATE OR REPLACE TABLE main.default.vendas_lc [[CLUSTER BY]] (id_franquia, data_hora)
AS SELECT * FROM samples.padaria.vendas;
[[OPTIMIZE]] main.default.vendas_lc;
ALTER TABLE main.default.vendas_lc CLUSTER BY [[AUTO]];
DESCRIBE DETAIL main.default.vendas_lc
```
## Peças
PARTITIONED BY, ZORDER BY, VACUUM, SMART
## Dica
A cláusula de criação é "agrupar por" em inglês. Quem reorganiza os arquivos é o comando de "otimizar". A escolha automática é a palavra "automático" abreviada, em maiúsculas.
## Explicação
**Liquid clustering** guarda juntas, nos mesmos arquivos, as linhas com valores parecidos nas colunas escolhidas. Quando você filtra por essas colunas, o Delta pula arquivos inteiros que não podem ter o valor procurado (*data skipping*), e a consulta lê menos.

O que cada parte faz:

- `CREATE OR REPLACE TABLE ... CLUSTER BY (id_franquia, data_hora) AS SELECT * FROM ...`: cria a tabela com uma cópia das vendas, agrupada por franquia e data.
- `OPTIMIZE main.default.vendas_lc`: reorganiza e compacta os arquivos seguindo o clustering.
- `ALTER TABLE ... CLUSTER BY AUTO`: entrega ao Databricks a escolha das colunas, com base nas consultas que a tabela recebe (funciona em tabelas gerenciadas com *predictive optimization*, a manutenção automática).
- `DESCRIBE DETAIL`: mostra os detalhes da tabela, como formato, local e colunas de clustering.

Trocar as chaves de clustering não reescreve os dados antigos na hora; a nova organização é aplicada nos próximos `OPTIMIZE`.

Por que não as outras peças: `PARTITIONED BY` e `ZORDER BY` são as técnicas antigas e não combinam com liquid clustering na mesma tabela; `VACUUM` apaga arquivos antigos, não organiza; `SMART` não existe.

# @game id=g6-03 domain=6 type=write level=2 title="Não derrube o driver"
## Desafio
O DataFrame `df` pode ser enorme. Escreva a expressão que traz para o notebook **só 5 linhas** dele, como uma lista.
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
Primeiro limite o DataFrame a 5 linhas, depois colete. São dois métodos encadeados com ponto.
## Explicação
O **driver** é o computador que coordena o trabalho e roda o seu notebook. Os dados ficam espalhados pelos *executores* (as máquinas de trabalho). Trazer dados para o driver é trazer para a memória de uma máquina só.

O que cada parte faz:

- `spark.range(0, 1000000)`: cria um DataFrame com a coluna `id` de 0 até 999.999 (o fim não entra).
- `.withColumn("x", F.col("id") * 2)`: cria a coluna `x` com o dobro do `id`.
- `df.limit(5)`: um DataFrame com no máximo 5 linhas.
- `.collect()`: traz essas linhas para o driver, como uma lista do Python.
- `print(amostra)`: mostra a lista de 5 linhas (objetos `Row`).

Também aceitos: `df.take(5)` e `df.head(5)`, que fazem o mesmo numa chamada.

A armadilha: `df.collect()` **sem limite** tenta trazer tudo para a memória do driver. Com muitos dados, isso causa *Driver OOM* (*out of memory*, falta de memória) e o notebook cai.

# @game id=g6-04 domain=6 type=order level=2 title="Roteiro de diagnóstico"
## Desafio
Um job falhou. Coloque na ordem certa os passos do diagnóstico, do primeiro ao último. Um dos passos é um mau hábito e deve ficar de fora.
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
Entender o erro, classificar o tipo de problema, corrigir e, por fim, reexecutar só o necessário.
## Explicação
O que cada passo significa:

1. **Ler o erro de baixo para cima e achar o `Caused by` mais interno**: a mensagem de erro (*stack trace*) costuma empilhar vários erros; o `Caused by` ("causado por") mais interno é a causa original.
2. **Classificar**: o problema é de *compute* (o cluster não subiu, faltou máquina), de **biblioteca** (pacote ausente ou em conflito), de **memória** (OOM, *spill*) ou de **dado** (schema mudou, valor inválido)? Cada tipo tem uma correção diferente.
3. **Corrigir a causa**.
4. **Usar Repair run** ("reparar execução"): reexecuta só as tarefas que falharam e as que dependem delas, aproveitando as que já deram certo.

Por que o passo extra está errado: "rodar o job inteiro de novo para ver se passa" gasta tempo e dinheiro refazendo o que já funcionou, e não resolve um erro de lógica ou de dado, que vai falhar de novo.

# @game id=g6-05 domain=6 type=blanks level=3 title="Sintoma e causa na Spark UI"
## Desafio
Ligue cada **sintoma** que aparece na Spark UI (a tela de acompanhamento do Spark) à sua **causa** mais provável.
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
Pense em: chaves desbalanceadas; dados que não couberam na memória; arquivos minúsculos demais; dados demais trazidos ao computador que coordena o trabalho.
## Explicação
Dois termos antes: uma *task* (tarefa) é o trabalho do Spark sobre uma partição (um pedaço dos dados); um *stage* (estágio) é um grupo de tasks que rodam em paralelo entre dois shuffles.

Cada sintoma e sua causa:

- **Uma task demora minutos e as outras segundos → skew**. *Skew* (desbalanceamento) acontece quando uma chave tem muito mais linhas que as outras, e a partição dela fica gigante. Na tabela de estatísticas das tasks, aparece como **máximo muito maior que a mediana**.
- **"Spill (disk)" alto → partição maior que a memória**. *Spill* (derramamento) é quando a partição não cabe na memória do executor e o Spark despeja parte dela no disco, que é bem mais lento.
- **Milhares de tasks de milissegundos → arquivos pequenos**. Cada arquivo vira pelo menos uma tarefa; com milhares de arquivos minúsculos, o tempo de organizar as tarefas supera o de trabalhar. A cura é compactar (`OPTIMIZE`).
- **OutOfMemory no driver → `collect()`**. Trazer dados demais para o driver (com `collect()` ou `toPandas()`) estoura a memória dele.

Por que não as outras peças: `broadcast` resolve joins, não causa esses sintomas (exceto quando a tabela transmitida é grande); `AQE desligado`, `cache` e `timeout` não são as causas típicas desses quatro sintomas.

# @game id=g6-06 domain=6 type=write level=2 title="Instalar uma biblioteca"
## Desafio
O notebook falhou com `ModuleNotFoundError: No module named 'unidecode'` (o Python não encontrou a biblioteca `unidecode`). Escreva o **comando mágico** que instala essa biblioteca, de preferência com a versão fixa `1.3.8`.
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
Comandos mágicos começam com `%`. O instalador de pacotes do Python se chama pip, e a versão fixa se escreve com dois sinais de igual.
## Explicação
O que cada parte faz:

- `%`: marca um **comando mágico**, uma instrução especial do notebook (não é Python comum).
- `%pip install unidecode`: instala a biblioteca `unidecode` só para este notebook.
- `==1.3.8`: fixa a versão exata. Assim, uma versão nova com mudanças não quebra o seu código de surpresa.

A saída avisa que pode ser preciso **reiniciar o Python** (com `%restart_python` ou `dbutils.library.restartPython()`) para a biblioteca ser carregada. Reiniciar apaga todas as variáveis da sessão. Por isso os `%pip` ficam na **primeira célula** do notebook, antes de qualquer outro código.

Num job, o mais robusto é declarar a biblioteca, com versão fixa, nas dependências do ambiente da tarefa.

# @game id=g7-01 domain=7 type=blanks level=1 title="As três portas do acesso"
## Desafio
Dê ao grupo `analistas` permissão para **ler** a tabela `clientes_jogo`. No Unity Catalog, isso exige três permissões, uma em cada nível: catálogo, schema e tabela. Complete as três.
## Código
```sql
CREATE OR REPLACE TABLE main.default.clientes_jogo AS SELECT * FROM samples.padaria.clientes;
GRANT [[USE CATALOG]] ON CATALOG main TO analistas;
GRANT [[USE SCHEMA]] ON SCHEMA main.default TO analistas;
GRANT [[SELECT]] ON TABLE main.default.clientes_jogo TO analistas;
SHOW GRANTS ON TABLE main.default.clientes_jogo
```
## Peças
READ, BROWSE, MODIFY, ACCESS
## Dica
Pense em entrar no prédio (usar o catálogo), chegar ao andar (usar o schema) e abrir a sala (selecionar, ou seja, ler a tabela).
## Explicação
O que cada parte faz:

- `GRANT privilégio ON objeto TO grupo`: concede (dá) uma permissão a um grupo.
- `USE CATALOG ON CATALOG main`: deixa o grupo "entrar" no catálogo `main`. Sozinho, não permite ler nada.
- `USE SCHEMA ON SCHEMA main.default`: deixa o grupo entrar no schema `default`.
- `SELECT ON TABLE main.default.clientes_jogo`: deixa o grupo ler a tabela.
- `SHOW GRANTS ON TABLE ...`: lista quem tem qual permissão na tabela.

Sem `USE CATALOG` e `USE SCHEMA`, o `SELECT` na tabela não adianta: o grupo não consegue chegar até ela. E lembre: no Unity Catalog tudo começa **negado**, e não existe `DENY` (negar explicitamente); para tirar acesso, use `REVOKE`.

Por que não as outras peças: `READ` não é privilégio de tabela (existe `READ VOLUME`, para volumes); `BROWSE` deixa ver os metadados (nomes e descrições), não os dados; `MODIFY` permite alterar dados, mais do que o pedido; `ACCESS` não existe.

# @game id=g7-02 domain=7 type=write level=1 title="Retirar um acesso"
## Desafio
Retire do grupo `analistas` a permissão de **leitura** (`SELECT`) na tabela `clientes_jogo`. Escreva o comando completo.
## Código
```sql
CREATE TABLE IF NOT EXISTS main.default.clientes_jogo AS SELECT * FROM samples.padaria.clientes;
[[REVOKE SELECT ON TABLE main.default.clientes_jogo FROM analistas]];
SHOW GRANTS ON TABLE main.default.clientes_jogo
```
## Dica
O oposto de `GRANT ... TO` é um verbo que significa "revogar", e a preposição troca para "de" em inglês.
## Explicação
O que cada parte faz:

- `CREATE TABLE IF NOT EXISTS ...`: garante que a tabela exista (só cria se ainda não existir).
- `REVOKE SELECT ON TABLE main.default.clientes_jogo FROM analistas`: retira a permissão `SELECT` do grupo `analistas`. A estrutura espelha o `GRANT`: privilégio, `ON` objeto e `FROM` grupo (no GRANT é `TO`).
- `SHOW GRANTS ON TABLE ...`: confirma que o `SELECT` do grupo sumiu.

Como no Unity Catalog tudo é negado por padrão, revogar é a forma de tirar acesso. Não existe `DENY` no Unity Catalog; ele só existia no controle de acesso antigo do Hive metastore.

# @game id=g7-03 domain=7 type=blanks level=2 title="Managed ou external?"
## Desafio
Complete as frases sobre o que o `DROP TABLE` (apagar tabela) faz em cada tipo de tabela, e qual comando recupera uma tabela gerenciada apagada por engano.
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
Numa tabela gerenciada, o Unity Catalog cuida de tudo (ficha e arquivos), então o DROP leva tudo. Numa tabela externa, os arquivos são "seus", e o Unity Catalog não mexe neles: só a ficha some. O comando de recuperação é o "desfazer" do DROP: o prefixo "UN" grudado em DROP.
## Explicação
Os dois tipos de tabela:

- **Managed** (gerenciada): o Unity Catalog cuida dos arquivos de dados, no armazenamento dele. `DROP` apaga **metadados e dados**. Os metadados são a "ficha" da tabela: nome, colunas, local.
- **External** (externa): os arquivos ficam num local que você indicou (`LOCATION`). `DROP` apaga **só os metadados**; os arquivos continuam lá.
- **`UNDROP TABLE`**: recupera uma tabela managed apagada, dentro de **7 dias**.

Prefira tabelas managed por padrão: elas ganham *predictive optimization* (manutenção automática) e o `UNDROP` como rede de segurança.

Por que não as outras peças: "nada" está errado, porque o DROP sempre apaga ao menos o registro da tabela; "só os dados" não acontece em nenhum tipo; `RESTORE` volta uma tabela que **existe** a uma versão anterior, mas não traz de volta uma tabela apagada.

# @game id=g7-04 domain=7 type=blanks level=3 title="Filtro de linha"
## Desafio
Crie um **row filter** (filtro de linhas): membros do grupo `admins` veem todos os clientes; os demais, só os de SP. Complete o tipo devolvido pela função, a função que checa o grupo e a cláusula que liga a função à tabela.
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
O filtro devolve verdadeiro ou falso, um tipo lógico. A função de grupo recomendada checa grupos da **conta** e tem "conta", "grupo" e "membro" no nome, em inglês.
## Explicação
Um **row filter** é uma função ligada à tabela que decide, linha a linha, se o usuário atual pode ver aquela linha.

O que cada parte faz:

- `CREATE OR REPLACE TABLE ... AS SELECT * FROM read_files(..., format => 'csv', header => true)`: cria a tabela a partir do CSV de clientes.
- `CREATE OR REPLACE FUNCTION main.default.so_sp(uf STRING) RETURNS BOOLEAN`: cria uma função que recebe a UF e devolve `BOOLEAN` (verdadeiro ou falso).
- `RETURN is_account_group_member('admins') OR uf = 'SP'`: a linha aparece se o usuário for do grupo `admins` **ou** (`OR`) se a UF for `SP`.
- `ALTER TABLE ... SET ROW FILTER main.default.so_sp ON (uf)`: liga a função à tabela, passando a coluna `uf` para ela.
- `SELECT uf, count(*) ... GROUP BY uf`: conta clientes por UF.

Como você está logado como admin neste laboratório, vê todas as UFs. Rode `lab.como("ana")` num notebook (um atalho deste app para simular outro usuário) e consulte de novo: só SP aparece.

Por que não as outras peças: `STRING` é texto, mas o filtro precisa de verdadeiro ou falso; `is_member` checa grupos do **workspace**, e a recomendação é usar os da **conta**; `current_user` devolve o e-mail do usuário, não checa grupo; `COLUMN MASK` mascara valores de coluna, não filtra linhas; `WHERE` não liga funções a tabelas.

# @game id=g7-05 domain=7 type=blanks level=3 title="Mascarar e-mail"
## Desafio
Crie uma **column mask** (máscara de coluna) para o e-mail: membros de `admins` veem o e-mail completo; os demais veem só o domínio, como `***@exemplo.com`. Complete a cláusula que aplica a máscara à coluna.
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
A cláusula tem duas palavras em inglês: "definir" e "máscara".
## Explicação
Uma **column mask** é uma função ligada a uma coluna que troca o valor mostrado conforme quem consulta.

O que cada parte faz:

- `CREATE OR REPLACE FUNCTION main.default.mascara_jogo(email STRING) RETURNS STRING`: uma função que recebe o e-mail e devolve um texto.
- `CASE WHEN is_account_group_member('admins') THEN email ELSE ... END`: se o usuário for do grupo `admins`, devolve o e-mail original; senão, o valor do `ELSE`.
- `split(email, '@')`: quebra o e-mail no `@`, gerando uma lista: `['ana', 'exemplo.com']`.
- `[1]`: pega o item de posição 1 da lista. Em SQL do Spark, essa contagem começa em **0**, então `[1]` é o segundo item, o domínio.
- `concat(...)`: junta os textos: o trecho fixo com asteriscos e arroba, seguido do domínio.
- `ALTER TABLE ... ALTER COLUMN email SET MASK main.default.mascara_jogo`: liga a função à coluna `email`.

Você está como admin, por isso vê o e-mail completo. Para um analista, a mesma consulta mostra `***@exemplo.com`. A proteção fica na própria tabela e vale em qualquer ferramenta: notebook, SQL Warehouse ou Power BI.

Por que não as outras peças: `SET FILTER` não existe (o filtro de linhas é `SET ROW FILTER`); `SET TAGS` só marca a coluna com etiquetas; `MASK WITH` não é a sintaxe do Databricks.

# @game id=g7-06 domain=7 type=write level=2 title="Marcar coluna sensível"
## Desafio
Marque a coluna `email` com a **tag** (etiqueta) governada `pii = email`, para que políticas de acesso a encontrem automaticamente. Escreva a cláusula que define a tag.
## Código
```sql
CREATE TABLE IF NOT EXISTS main.default.mask_jogo AS
SELECT * FROM read_files('/Volumes/main/default/raw/clientes/clientes.csv', format => 'csv', header => true);
ALTER TABLE main.default.mask_jogo ALTER COLUMN email [[SET TAGS ('pii' = 'email')]]
```
## Aceita
- SET TAGS ("pii"="email")
## Dica
A cláusula é "definir tags" em inglês, seguida de parênteses com a chave e o valor entre aspas, ligados por um sinal de igual.
## Explicação
O que cada parte faz:

- `ALTER TABLE ... ALTER COLUMN email`: vai alterar a coluna `email`.
- `SET TAGS ('pii' = 'email')`: põe na coluna a etiqueta com chave `pii` e valor `email`. **PII** (*personally identifiable information*) quer dizer "dado pessoal identificável", como e-mail, CPF e telefone.

Uma tag sozinha não protege nada; ela **classifica**. O poder vem do **ABAC** (*attribute-based access control*, controle de acesso por atributos): uma política criada no catálogo ou no schema diz, por exemplo, "mascare toda coluna com a tag `pii`". Ela vale para todas as colunas com essa tag, inclusive em tabelas criadas no futuro, sem configurar tabela por tabela.

A forma com aspas duplas, `SET TAGS ("pii"="email")`, também é aceita.

# @game id=g7-07 domain=7 type=order level=2 title="Criar um volume e listar"
## Desafio
Ordene os comandos para **criar um volume** (pasta governada para arquivos) e depois **listar os volumes** do schema. Um comando é armadilha.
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
Arquivos que não são tabelas (CSV soltos, imagens, PDFs) ficam em volumes, e não em tabelas. Primeiro crie, depois liste.
## Explicação
Um **volume** é um objeto do Unity Catalog que guarda **arquivos** (CSV, JSON, imagens, PDFs) com controle de acesso, como uma pasta com permissões.

O que cada comando faz:

- `CREATE VOLUME IF NOT EXISTS main.default.entrada_jogo`: cria o volume, se ainda não existir.
- `SHOW VOLUMES IN main.default`: lista os volumes do schema; `entrada_jogo` aparece na lista.

Os arquivos do volume ficam no caminho `/Volumes/main/default/entrada_jogo/`. As permissões próprias são `READ VOLUME` (ler arquivos) e `WRITE VOLUME` (gravar).

Por que o comando extra está errado: `CREATE TABLE ... LOCATION '/Volumes/entrada'` cria uma **tabela**, não uma pasta de arquivos, e o caminho nem segue o formato `/Volumes/catalogo/schema/volume`. Tabelas não podem ter o local dentro de um volume.

# @game id=g1-09 domain=1 type=blanks level=1 title="Widgets como parâmetros"
## Desafio
Complete o código para criar um **widget** (um campo de escolha no topo do notebook) do tipo lista, com as opções `dev` e `prod`, e depois ler o valor escolhido.
## Código
```python
dbutils.[[widgets]].[[dropdown]]("ambiente", "dev", ["dev", "prod"])
ambiente = dbutils.widgets.[[get]]("ambiente")
print("Ambiente:", ambiente)
```
## Peças
secrets, fs, combobox, select, read
## Dica
Os widgets ficam no utilitário `dbutils`, numa parte com o próprio nome "widgets". Uma lista fechada de opções, em inglês, é um menu "suspenso". Para ler, use o verbo "pegar".
## Explicação
O que cada parte faz:

- `dbutils`: um conjunto de utilitários que o Databricks oferece no notebook. `dbutils.widgets` é a parte que cuida dos campos de parâmetro.
- `dropdown("ambiente", "dev", ["dev", "prod"])`: cria uma lista suspensa. O primeiro valor é o **nome** do widget, o segundo é o valor **padrão** e o terceiro, entre colchetes, é a **lista** de opções permitidas.
- `dbutils.widgets.get("ambiente")`: lê o valor escolhido no momento, sempre como texto.
- `print("Ambiente:", ambiente)`: mostra o valor na tela.

Para que serve: quando o notebook roda como tarefa de um *job* (execução agendada), o parâmetro `ambiente` do job preenche esse widget. Sem parâmetro, vale o padrão `dev`. Assim o mesmo notebook serve para teste e produção.

Por que não as outras peças: `secrets` guarda senhas e `fs` mexe com arquivos; `combobox` existe, mas aceita digitar valores fora da lista (o desafio pede lista fechada); `select` e `read` não são métodos de widgets.

# @game id=g1-10 domain=1 type=write level=2 title="SQL com parâmetro seguro"
## Desafio
A consulta deve trazer as franquias do estado guardado na variável `uf`. Complete o **marcador de parâmetro** que o SQL vai trocar pelo valor de `uf`, sem colar o texto dentro da consulta.
## Código
```python
uf = "SP"
display(spark.sql("SELECT nome, cidade FROM samples.padaria.franquias WHERE estado = [[:uf]]", args={"uf": uf}))
```
## Dica
Olhe o dicionário passado em `args`: o nome da chave é o mesmo que vai no marcador, precedido de um sinal de pontuação.
## Explicação
O que cada parte faz:

- `uf = "SP"`: guarda o texto `SP` na variável `uf`.
- `spark.sql("... WHERE estado = :uf", args={"uf": uf})`: roda a consulta. O `:uf` é um **marcador de parâmetro**: um lugar reservado que o Spark preenche com o valor certo.
- `args={"uf": uf}`: um **dicionário** do Python, escrito entre chaves `{}`. Ele liga nomes a valores: a chave `"uf"` (o nome usado no marcador) recebe o valor da variável `uf`.
- `display(...)`: mostra o resultado, com nome e cidade das franquias de SP.

Por que não colar o valor no texto: montar a consulta juntando textos, por exemplo com uma *f-string* (`f"... = '{uf}'"`, que encaixa o valor de uma variável dentro de um texto), é perigoso. Se o valor vier de um usuário mal-intencionado, ele pode injetar comandos SQL (*SQL injection*). Também quebra quando o valor tem aspas. Com o marcador, o valor é tratado sempre como **dado**, nunca como parte do comando. Por isso esse é um dos primeiros pontos cobrados em revisão de código.

# @game id=g3-15 domain=3 type=blanks level=1 title="Limpar CPF e pegar o domínio"
## Desafio
Limpe dois textos: deixe o CPF **só com os dígitos** e extraia do e-mail **o domínio** (tudo o que vem depois do `@`). Complete as duas funções que trabalham com **expressões regulares**.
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
Uma função **substitui** trechos que casam com um padrão; a outra **extrai** um trecho. As duas começam com a abreviação de "expressão regular" em inglês.
## Explicação
Uma **expressão regular** (*regex*) é um padrão de texto, uma espécie de "molde" para encontrar trechos.

O que cada parte faz:

- `F.regexp_replace("cpf", "[^0-9]", "")`: troca por nada (`""`) todo trecho do CPF que casar com o padrão `[^0-9]`. Nesse padrão, `[0-9]` é "qualquer dígito" e o `^` dentro dos colchetes inverte: "qualquer caractere que **não** seja dígito". Pontos e traços somem e sobra `12345678909`.
- `F.regexp_extract("email", "@(.+)$", 1)`: procura o padrão no e-mail e devolve um pedaço dele. No padrão, `@` é o próprio arroba, `.` é "qualquer caractere", `+` é "uma ou mais vezes" e `$` é "fim do texto". Os parênteses marcam um **grupo**, o pedaço a extrair. O `1` diz "devolva o grupo número 1". O resultado é `empresa.com.br`.
- `.withColumn(...)`: cria cada coluna nova.

Por que não as outras peças: `replace` troca valores inteiros, sem padrão; `split` quebra o texto numa lista; `substring` corta por posição fixa; `translate_all` não existe (`translate` troca caractere por caractere).

# @game id=g3-16 domain=3 type=blanks level=2 title="Relatório mensal com datas"
## Desafio
Faça o relatório mensal: agrupe as vendas pelo **início do mês** de `data_hora` e calcule o faturamento de cada mês.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
mensal = (vendas
    .groupBy(F.[[date_trunc]]("[[month]]", "data_hora").alias("mes"))
    .agg(F.round(F.sum("valor_total"), 2).alias("faturamento"))
    .orderBy("mes"))
display(mensal)
```
## Peças
date_format, to_date, year, day, MM
## Dica
A função "corta" (em inglês, *truncate*) a data no nível pedido. O nível é o nome do período "mês" em inglês, entre aspas.
## Explicação
O que cada parte faz:

- `F.date_trunc("month", "data_hora")`: "corta" a data e hora no início do mês. Por exemplo, `2025-03-17 14:05` vira `2025-03-01 00:00`. Todas as vendas de março ficam com o mesmo valor e caem no mesmo grupo. O primeiro valor é o nível (`"year"`, `"month"`, `"day"`, `"hour"`...); o segundo é a coluna.
- `.alias("mes")`: dá nome à coluna de agrupamento.
- `F.sum("valor_total")`: soma o valor do mês.
- `F.round(..., 2)`: arredonda o resultado para **2 casas decimais**, como em dinheiro.
- `.orderBy("mes")`: ordena do mês mais antigo para o mais recente.

O resultado tem uma linha por mês, com o faturamento.

`date_trunc` mantém o tipo data e hora, por isso os meses ordenam na ordem certa do calendário, e o ano continua junto (março de 2024 e março de 2025 não se misturam).

Por que não as outras peças: `date_format(..., "yyyy-MM")` também agruparia, mas devolve **texto**; `to_date` só tira a hora, e agruparia por dia; `year` e `day` devolvem só um número (ano ou dia); `MM` é um código de formatação, não um nível de `date_trunc`.

# @game id=g3-17 domain=3 type=write level=2 title="Empilhar pelo nome das colunas"
## Desafio
Os DataFrames `jan` e `fev` têm as mesmas colunas, mas em **ordem diferente**. Empilhe um embaixo do outro **casando as colunas pelo nome**, para não misturar dados.
## Código
```python
jan = spark.createDataFrame([(1, "pix")], "id INT, pagamento STRING")
fev = spark.createDataFrame([("cartao", 2)], "pagamento STRING, id INT")
display(jan.[[unionByName]](fev))
```
## Dica
Existe uma versão do `union` (empilhar) que casa as colunas "pelo nome", e o nome dela diz exatamente isso, em inglês e em uma palavra só.
## Explicação
O que cada parte faz:

- `jan`: uma linha, com as colunas na ordem `id`, `pagamento`.
- `fev`: uma linha, com as colunas na ordem `pagamento`, `id`.
- `jan.unionByName(fev)`: empilha as linhas de `fev` embaixo das de `jan`, colocando cada valor na coluna de **mesmo nome**. O resultado tem duas linhas: `(1, pix)` e `(2, cartao)`.

Por que não usar `union`: o `union` comum casa as colunas pela **posição** (primeira com primeira, segunda com segunda). Aqui ele tentaria colocar `"cartao"` na coluna `id` e o número 2 na coluna `pagamento`, misturando os dados ou falhando por tipo incompatível. `unionByName` é a opção segura sempre que a ordem das colunas pode variar.

# @game id=g3-18 domain=3 type=order level=2 title="Consulta no esquema estrela"
## Desafio
Ordene as linhas da consulta que soma o faturamento por **estado**, juntando a tabela de vendas (a **fato**, com os números) com a de franquias (a **dimensão**, que diz onde fica cada loja). Uma das linhas é armadilha.
## Código
```sql
SELECT l.estado AS estado, round(sum(f.valor_total), 2) AS faturamento
FROM samples.padaria.vendas f
JOIN samples.padaria.franquias l ON f.id_franquia = l.id_franquia
GROUP BY l.estado
ORDER BY faturamento DESC
```
## Peças
```sql
WHERE sum(f.valor_total) > 0
```
## Dica
A ordem escrita é: SELECT, FROM com a fato, JOIN com a dimensão, agrupar e ordenar. Desconfie de uma linha que filtra uma soma no WHERE.
## Explicação
Num **esquema estrela**, a tabela **fato** guarda os eventos e os números (cada venda) e as tabelas **dimensão** guardam as descrições (a loja, sua cidade, seu estado). As consultas juntam as duas.

O que cada linha faz:

- `SELECT l.estado AS estado, round(sum(f.valor_total), 2) AS faturamento`: mostra o estado e a soma do valor. `sum` soma; `round(..., 2)` arredonda para 2 casas decimais; `AS` dá nome à coluna.
- `FROM samples.padaria.vendas f`: a fato, com o apelido `f`. O apelido serve para escrever `f.valor_total` em vez do nome inteiro.
- `JOIN samples.padaria.franquias l ON f.id_franquia = l.id_franquia`: junta cada venda com sua loja (apelido `l`). `ON` diz a condição de ligação. Os apelidos evitam confusão, porque as duas tabelas têm `id_franquia`.
- `GROUP BY l.estado`: um grupo por estado.
- `ORDER BY faturamento DESC`: do maior para o menor.

Por que a linha errada falha: `WHERE sum(f.valor_total) > 0` dá erro, porque o `WHERE` filtra **linhas antes** de agrupar, e nesse momento ainda não existe soma. Para filtrar **grupos** por uma soma, use `HAVING`, que vem depois do `GROUP BY`.

# @game id=g5-06 domain=5 type=blanks level=2 title="Testar uma transformação"
## Desafio
Escreva um **teste** para a função `padronizar_status`: crie um DataFrame de entrada, o resultado esperado e compare os dois. Complete a função de comparação (que aparece duas vezes) e o DataFrame com o resultado esperado.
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
A função vem de `pyspark.testing` e o nome diz, em inglês, "afirmar que os DataFrames são iguais". O segundo argumento é a variável que guarda o que você espera receber.
## Explicação
Um **teste** roda o código com dados pequenos e conhecidos e confere se a saída é a esperada. Se não for, ele falha e avisa.

O que cada parte faz:

- `from pyspark.testing import assertDataFrameEqual`: traz a função de comparação.
- `def padronizar_status(df):`: define uma **função** chamada `padronizar_status`. `def` começa a definição; `df` é o **parâmetro** (o DataFrame que ela recebe); as linhas recuadas abaixo são o corpo.
- `return df.withColumn("status", F.upper(F.trim("status")))`: `return` devolve o resultado: o DataFrame com o status sem espaços e em maiúsculas.
- `entrada`: um DataFrame com o status sujo, `" pago "`.
- `esperado`: o que a função deveria devolver, `"PAGO"`.
- `assertDataFrameEqual(padronizar_status(entrada), esperado)`: roda a função sobre a entrada e compara com o esperado. Se forem diferentes, lança um erro que mostra a diferença. Se forem iguais, nada acontece e o código segue para o `print("teste passou")`.

Testes assim pegam erros antes da produção. Num projeto, eles ficam numa pasta `tests/` e rodam com o **pytest** (ferramenta de testes do Python) a cada mudança.

Por que não as outras peças: `assertEqual` é do módulo `unittest` e não compara DataFrames; `entrada` compararia a entrada com ela mesma transformada, o que falha; `compare` e `check` não existem em `pyspark.testing`.

# @game id=g5-07 domain=5 type=write level=3 title="Função reutilizável com transform"
## Desafio
Aplique a função `adicionar_auditoria` ao DataFrame de lojas **sem quebrar o encadeamento** de métodos com ponto. Escreva a chamada que entra no lugar da lacuna.
## Código
```python
from pyspark.sql import functions as F
def adicionar_auditoria(df):
    return df.withColumn("processado_em", F.current_timestamp())
lojas = spark.table("samples.padaria.franquias")
display(lojas.[[transform(adicionar_auditoria)]].select("nome", "processado_em").limit(3))
```
## Aceita
- transform( adicionar_auditoria )
## Dica
O DataFrame tem um método que recebe uma **função** e a aplica sobre ele mesmo. O nome é "transformar" em inglês, e entre parênteses vai o nome da função, sem parênteses próprios.
## Explicação
O que cada parte faz:

- `def adicionar_auditoria(df):` ... `return df.withColumn("processado_em", F.current_timestamp())`: uma função que recebe um DataFrame e devolve o mesmo DataFrame com a coluna `processado_em`. `F.current_timestamp()` dá a data e hora do momento do processamento.
- `lojas.transform(adicionar_auditoria)`: chama `adicionar_auditoria(lojas)`. Repare que o nome da função vai **sem** `()`: você entrega a função para o `transform` chamar, em vez de chamá-la você mesmo.
- `.select("nome", "processado_em").limit(3)`: continua o encadeamento normalmente.

O resultado mostra 3 lojas com o nome e a data e hora do processamento.

Por que usar: escrever `lojas.transform(a).transform(b)` lê na ordem em que as coisas acontecem, enquanto `b(a(lojas))` lê de dentro para fora. E cada função pequena pode ser testada sozinha. A forma com espaços, `transform( adicionar_auditoria )`, também é aceita.

# @game id=g1-11 domain=1 type=blanks level=1 title="Condições combinadas"
## Desafio
Complete o filtro para manter só as vendas pagas no **pix** **e** com **4 ou mais** unidades. Atenção: no PySpark, a palavra `and` não funciona entre condições de coluna.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
r = vendas.filter((F.col("forma_pagamento") [[==]] "pix") [[&]] (F.col("quantidade") >= 4))
print(r.count())
```
## Peças
=, and, |, &&, is
## Dica
Para comparar igualdade são dois sinais iguais. Para dizer "e" entre duas condições, o PySpark usa um símbolo de uma tecla só (o "e comercial").
## Explicação
O que cada parte faz:

- `F.col("forma_pagamento") == "pix"`: verdadeiro quando a forma de pagamento é exatamente `pix`. `==` compara; `=` (um sinal só) serve para guardar valor em variável e daria erro aqui.
- `F.col("quantidade") >= 4`: verdadeiro quando há 4 unidades ou mais.
- `&`: o "e" do PySpark. A linha passa só se as **duas** condições forem verdadeiras. Os parceiros são `|` ("ou") e `~` ("não").
- Os parênteses em volta de cada condição são **obrigatórios**: o Python calcula `&` antes de `==`, então sem eles a conta sairia na ordem errada e daria erro.
- `print(r.count())`: conta e mostra quantas vendas sobraram.

Por que não as outras peças: `=` é atribuição; `and` faz o Python tentar transformar a coluna inteira em um único verdadeiro ou falso, o que dá erro; `&&` não existe em Python; `is` compara se dois objetos são o mesmo, não valores; `|` seria "ou", e traria vendas que atendem a só uma das condições.

# @game id=g1-12 domain=1 type=blanks level=1 title="Nomear e fixar valores"
## Desafio
Mostre o produto, o **valor bruto** (quantidade vezes preço unitário) com o nome `bruto`, e uma coluna `moeda` com o texto fixo `"BRL"` em todas as linhas.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
display(vendas.select("produto",
    (F.col("quantidade") * F.col("preco_unitario")).[[alias]]("bruto"),
    F.[[lit]]("BRL").alias("moeda")).limit(3))
```
## Peças
name, rename, value, const
## Dica
Um método dá apelido a uma coluna calculada (é o `AS` do SQL). A outra função transforma um valor fixo numa coluna; o nome dela é a abreviação de "literal".
## Explicação
O que cada parte faz:

- `F.col("quantidade") * F.col("preco_unitario")`: multiplica as duas colunas, linha a linha. `*` é o sinal de multiplicação.
- `.alias("bruto")`: dá o nome `bruto` à coluna calculada. Sem isso, o nome seria a própria conta, difícil de ler. É o equivalente ao `AS` do SQL.
- `F.lit("BRL")`: cria uma coluna em que todas as linhas têm o mesmo valor, `"BRL"`. "lit" vem de *literal*, um valor escrito diretamente no código.
- `vendas.select("produto", ..., ...)`: escolhe as colunas do resultado, na ordem escrita.
- `.limit(3)` e `display`: mostram só 3 linhas.

Por que `lit` é necessário: dentro de `select`, um texto solto como `"BRL"` seria entendido como **nome de coluna**, e o Spark reclamaria que a coluna não existe.

Por que não as outras peças: `name` também dá nome a uma coluna no PySpark, mas a resposta esperada aqui é `alias`, o termo mais usado; `rename`, `value` e `const` não existem com esse papel.

# @game id=g1-13 domain=1 type=write level=2 title="Testar nulos do jeito certo"
## Desafio
O DataFrame tem uma linha com `valor` preenchido e outra com `valor` **nulo** (vazio, desconhecido). Escreva a condição do filtro que mantém **só a linha nula**.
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
Comparar com `None` usando `==` não funciona. Toda coluna tem um método próprio que pergunta "é nulo?", com nome em inglês e sem espaço.
## Explicação
O que cada parte faz:

- `spark.createDataFrame([(1, 10.0), (2, None)], "id INT, valor DOUBLE")`: cria um DataFrame pequeno. Cada par de parênteses é uma linha; `None` é como o Python escreve "nulo". O texto no fim diz os nomes e tipos das colunas.
- `F.col("valor").isNull()`: devolve verdadeiro quando o valor é nulo. Existe também o contrário, `isNotNull()`.
- `df.filter(...)`: mantém só as linhas em que a condição é verdadeira.

Por que `== None` não funciona: nulo quer dizer "desconhecido". Qualquer comparação com algo desconhecido dá resultado desconhecido (nulo), e o filtro descarta linhas cujo teste não é verdadeiro. O filtro devolveria zero linhas.

Outras formas aceitas e equivalentes: `df.valor.isNull()` e `df["valor"].isNull()` apontam para a mesma coluna por outros caminhos; o texto `"valor IS NULL"` usa a condição em linguagem SQL, que o `filter` também aceita.

# @game id=g1-14 domain=1 type=blanks level=2 title="Agrupar com várias métricas"
## Desafio
Para **cada produto**, calcule três números: quantas vendas houve (`vendas`), quantas unidades foram vendidas (`unidades`) e quantos clientes diferentes compraram (`clientes`).
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
r = vendas.[[groupBy]]("produto").[[agg]](
    F.count("*").alias("vendas"),
    F.[[sum]]("quantidade").alias("unidades"),
    F.[[countDistinct]]("id_cliente").alias("clientes"))
display(r.orderBy(F.desc("unidades")).limit(5))
```
## Peças
select, having, total, distinct, collect
## Dica
Primeiro agrupe por produto e depois passe as agregações ao método de "agregar". Para somar há uma função curta; para contar valores sem repetição, a função tem "distinto" no nome.
## Explicação
O que cada parte faz:

- `vendas.groupBy("produto")`: separa as linhas em grupos, um por produto. Sozinho, devolve um objeto de grupos (`GroupedData`) que ainda espera um cálculo.
- `.agg(...)`: recebe uma ou mais agregações, separadas por vírgula, e calcula todas numa passada só.
- `F.count("*").alias("vendas")`: conta todas as linhas do grupo. O asterisco quer dizer "a linha inteira".
- `F.sum("quantidade").alias("unidades")`: soma a coluna `quantidade`.
- `F.countDistinct("id_cliente").alias("clientes")`: conta quantos `id_cliente` **diferentes** há no grupo; um cliente que comprou três vezes conta uma vez.
- `r.orderBy(F.desc("unidades")).limit(5)`: ordena do maior número de unidades para o menor e fica com 5.

O resultado tem uma linha por produto, com as três métricas.

Por dentro, cada **partição** (pedaço dos dados) faz uma agregação parcial e só depois acontece o *shuffle* (troca de dados entre máquinas) para juntar os parciais.

Por que não as outras peças: `select` só escolhe colunas; `having` é do SQL; `total` não existe; `distinct` remove linhas repetidas do DataFrame inteiro, não conta; `collect` traz linhas para o notebook.

# @game id=g1-15 domain=1 type=order level=2 title="Pipeline do começo ao fim"
## Desafio
Ordene as linhas para montar um pipeline completo: ler vendas e franquias, ficar com as vendas de mais de 1 unidade, juntar com as franquias, somar o faturamento por estado e gravar o resultado numa tabela. Uma linha é armadilha.
## Código
```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
lojas = spark.table("samples.padaria.franquias")
validas = vendas.filter(F.col("quantidade") > 1)
por_uf = validas.join(lojas, "id_franquia").groupBy("estado").agg(F.sum("valor_total").alias("faturamento"))
por_uf.write.mode("overwrite").saveAsTable("main.default.jogo_faturamento_uf")
display(spark.table("main.default.jogo_faturamento_uf").orderBy(F.desc("faturamento")))
```
## Peças
```python
por_uf = validas.groupBy("estado").join(lojas, "id_franquia")
```
## Dica
A coluna `estado` só existe na tabela de franquias. Então não dá para agrupar por estado antes de juntar as duas tabelas.
## Explicação
O que cada linha faz:

- `vendas = ...` e `lojas = ...`: abrem as duas tabelas.
- `validas = vendas.filter(F.col("quantidade") > 1)`: mantém vendas com mais de 1 unidade.
- `validas.join(lojas, "id_franquia")`: junta cada venda com os dados da sua franquia, casando pela coluna `id_franquia`, que existe nas duas. É o *join* (junção).
- `.groupBy("estado").agg(F.sum("valor_total").alias("faturamento"))`: agrupa por estado e soma o valor.
- `por_uf.write.mode("overwrite").saveAsTable("...")`: grava o resultado como tabela. `mode("overwrite")` substitui o conteúdo se a tabela já existir, de modo que rodar de novo não duplica.
- `display(spark.table(...).orderBy(F.desc("faturamento")))`: lê a tabela gravada e mostra do maior para o menor.

Por que a linha errada falha: `validas.groupBy("estado")` tenta agrupar por uma coluna que a tabela de vendas não tem, e `join` não é um método do resultado de `groupBy`.

Repare: o `write` é a **ação** que dispara tudo. Até ele, cada linha só acrescentou passos ao plano.
