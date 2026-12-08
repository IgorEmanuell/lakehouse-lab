# @lab id=lab-ctas domain=2 title="Bronze de clientes com CTAS"
## Objetivo
**O que fazer:** criar a tabela **main.default.lab_clientes** com o conteúdo do arquivo CSV `/Volumes/main/default/raw/clientes/clientes.csv`.

**Como funciona esta tela:** cada lab tem o objetivo (este texto), uma ou mais **células** de código já começadas, o botão **Verificar** (confere automaticamente se você cumpriu o objetivo) e os botões **Ver dica** e **Ver solução**. Use **Mais uma célula** quando quiser escrever um código à parte. Atenção: na solução, o botão "Copiar solução para as células" **substitui todas** as suas células pelas da solução.

**Por quê:** é o primeiro passo de todo pipeline: trazer o arquivo bruto para uma tabela (a camada *bronze*). Dentro do CSV tudo é texto. O `read_files` olha os valores e **adivinha** o tipo de cada coluna (aqui ele acerta e lê `id_cliente` como número). Só que esse palpite pode mudar: basta um arquivo trazer um código digitado errado, como `12a`, para a coluna inteira virar texto. Por isso escrevemos a conversão de propósito (com `CAST`), deixando o tipo **garantido**. Também guardamos de qual arquivo cada linha veio (a *linhagem*), para achar a origem de um dado errado depois.

O arquivo tem as colunas `id_cliente`, `nome`, `email`, `cidade`, `uf`, `data_cadastro` e `segmento`. A tabela final precisa ter:
- todas essas colunas, com `id_cliente` do tipo **INT** (número inteiro);
- uma coluna nova, `arquivo`, com o nome do arquivo de origem, tirado da coluna oculta `_metadata`.

Termos usados aqui:
- **CTAS** (*Create Table As Select*): `CREATE OR REPLACE TABLE nome AS SELECT ...` cria (ou recria) uma tabela já preenchida com o resultado do SELECT.
- **`_metadata`**: coluna escondida que existe em toda leitura de arquivo. Ela tem "subcampos", acessados com ponto: `_metadata.file_name` é o nome do arquivo e `_metadata.file_path` é o caminho completo.

Passo a passo:
1. Rode o código inicial. Ele cria a tabela e mostra só uma confirmação de que deu certo (um CTAS não exibe as linhas).
2. Se quiser ver as colunas e os tipos que ficaram, toque em **Mais uma célula**, escolha SQL e rode `DESCRIBE TABLE main.default.lab_clientes`. Note que ainda falta a coluna `arquivo`.
3. Ajuste o código inicial (veja a dica), rode de novo e toque em **Verificar**. Esperado: 40 clientes, `id_cliente` do tipo int e a coluna `arquivo` com `clientes.csv`.
## Código inicial
```sql
-- Cria (ou recria) a tabela com tudo o que vier do CSV.
-- Falta: converter id_cliente para INT e criar a coluna arquivo.
CREATE OR REPLACE TABLE main.default.lab_clientes AS
SELECT *
FROM read_files('/Volumes/main/default/raw/clientes/clientes.csv', format => 'csv', header => true)
```
## Dica
1. Troque o `*` (que significa "todas as colunas") pela lista das colunas, separadas por vírgula.
2. No lugar de `id_cliente`, escreva `CAST(id_cliente AS INT) AS id_cliente`. O `CAST(valor AS TIPO)` converte o tipo; o `AS nome` depois dele dá o nome da coluna no resultado.
3. Acrescente, no fim da lista, `_metadata.file_name AS arquivo`.

Atalho opcional: `SELECT CAST(...) AS id_cliente, * EXCEPT (id_cliente), ...` pega todas as colunas menos a indicada.
## Solução
```sql
-- CREATE OR REPLACE TABLE ... AS: cria a tabela (ou substitui, se já existir)
-- com o resultado do SELECT abaixo. Isso é um CTAS.
CREATE OR REPLACE TABLE main.default.lab_clientes AS
-- CAST(id_cliente AS INT): garante que o código fica como número inteiro,
-- sem depender do palpite de tipo do read_files.
-- AS id_cliente: mantém o mesmo nome de coluna no resultado.
-- As demais colunas vêm como estão, separadas por vírgula.
SELECT CAST(id_cliente AS INT) AS id_cliente, nome, email, cidade, uf, data_cadastro, segmento,
       -- _metadata.file_name: nome do arquivo de onde a linha veio (linhagem).
       _metadata.file_name AS arquivo
-- read_files(caminho, opção => valor, ...): lê arquivos como se fossem uma tabela.
-- O sinal => dá valor a uma opção pelo nome: format => 'csv' diz o formato,
-- header => true diz que a primeira linha do arquivo traz os nomes das colunas.
FROM read_files('/Volumes/main/default/raw/clientes/clientes.csv', format => 'csv', header => true)
```
## Na vida real
- Guardar a linhagem (`_metadata.file_name` ou `file_path`) custa pouco e economiza horas quando alguém pergunta "de onde veio esse dado?".
- CTAS recria a tabela inteira a cada execução. Para cargas que chegam aos poucos, os próximos labs usam COPY INTO e Auto Loader.
## Verificação
```check
def check():
    t = spark.table("main.default.lab_clientes")
    assert t.count() == 40, f"Esperava 40 linhas, achei {t.count()}."
    tipos = dict(t.dtypes)
    assert tipos.get("id_cliente") == "int", f"id_cliente está como {tipos.get('id_cliente')}, deveria ser int."
    assert "arquivo" in tipos, "Falta a coluna 'arquivo'."
    v = t.select("arquivo").first()[0]
    assert v and "clientes.csv" in v, f"A coluna arquivo deveria conter clientes.csv (achei {v})."
    return True, "Perfeito: 40 clientes, id INT e linhagem do arquivo."
```

# @lab id=lab-copy domain=2 title="COPY INTO idempotente"
## Objetivo
**O que fazer:** carregar os arquivos CSV de vendas de uma pasta para uma tabela, de um jeito que rodar o comando de novo **não duplique** nada.

**Por quê:** todo dia chega arquivo novo na pasta. Você quer carregar só o que é novo. Um comando que pode ser repetido sem mudar o resultado se chama **idempotente**. O `COPY INTO` é assim: ele lembra quais arquivos já carregou e pula esses.

Passo a passo:
1. Rode a primeira célula: ela cria a tabela **sem schema** `main.default.lab_vendas`. *Schema* aqui é a lista de colunas e seus tipos; "sem schema" quer dizer uma tabela vazia, ainda sem colunas definidas.
2. Na segunda célula, escreva um `COPY INTO` que carregue os CSVs de `/Volumes/main/default/raw/vendas_csv`, avisando que o arquivo tem cabeçalho e pedindo para descobrir os tipos das colunas. Rode. O resultado é uma linha de resumo: `num_inserted_rows` (linhas inseridas) deve mostrar **30**, porque a pasta começa com 2 arquivos de 15 vendas cada.
3. Rode o mesmo `COPY INTO` **de novo**. Agora o resumo mostra **0** linhas inseridas: os dois arquivos já tinham sido carregados. Para conferir o total, toque em **Mais uma célula**, escolha SQL e rode `SELECT count(*) FROM main.default.lab_vendas` (continua 30).
4. Rode a terceira célula. `lab.chegar_arquivo("vendas_csv")` é um utilitário **deste simulador** (não existe no Databricks real): ele coloca o próximo arquivo da fila na pasta, como se tivesse chegado do sistema de vendas, e escreve o nome do arquivo que chegou.
5. Rode o `COPY INTO` mais uma vez: só o arquivo novo entra (15 linhas inseridas, total de 45).

No fim, a tabela deve ter exatamente as linhas de todos os arquivos da pasta, sem nenhuma repetida. Se você rodar a terceira célula mais vezes, chegam mais arquivos: tudo bem, basta rodar o `COPY INTO` depois de cada um.

Se for usar "Copiar solução para as células", lembre que ela troca as três células só pelo `COPY INTO`. A tabela já criada continua existindo, mas, para trazer um arquivo novo, escreva `lab.chegar_arquivo("vendas_csv")` numa célula Python nova.
## Código inicial
```sql
-- Cria uma tabela Delta vazia e sem colunas definidas (o COPY INTO vai definir).
CREATE TABLE IF NOT EXISTS main.default.lab_vendas;
```
```sql
-- escreva o COPY INTO aqui
```
```python
lab.chegar_arquivo("vendas_csv")
```
## Dica
Monte o comando em partes, nesta ordem:
1. `COPY INTO tabela_destino`
2. `FROM 'pasta_de_origem'` (entre aspas simples)
3. `FILEFORMAT = CSV` (o formato dos arquivos)
4. `FORMAT_OPTIONS (...)`: opções de **leitura** do arquivo. Aqui: `'header' = 'true'` (a primeira linha tem os nomes das colunas) e `'inferSchema' = 'true'` (descobrir se cada coluna é número, data etc.).
5. `COPY_OPTIONS (...)`: opções da **carga** na tabela. Como a tabela foi criada sem colunas, a primeira carga precisa de `'mergeSchema' = 'true'` para que as colunas do arquivo sejam adicionadas à tabela.
## Solução
```sql
-- COPY INTO: carrega para a tabela os arquivos da pasta que ainda não foram carregados.
COPY INTO main.default.lab_vendas
-- FROM: a pasta (no volume) onde os arquivos chegam.
FROM '/Volumes/main/default/raw/vendas_csv'
-- FILEFORMAT: o formato dos arquivos.
FILEFORMAT = CSV
-- FORMAT_OPTIONS: como ler o arquivo.
-- header = true: a primeira linha tem os nomes das colunas.
-- inferSchema = true: descobre o tipo de cada coluna (número, texto, data).
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')
-- COPY_OPTIONS: como gravar na tabela.
-- mergeSchema = true: deixa a tabela sem colunas receber as colunas do arquivo.
COPY_OPTIONS ('mergeSchema' = 'true')
```
## Na vida real
- COPY INTO é ótimo para cargas em lote simples, em SQL. Para milhões de arquivos ou chegada contínua, o recomendado é o Auto Loader (próximo lab).
- `COPY_OPTIONS ('force' = 'true')` faz recarregar tudo, e aí duplica. Use só quando quiser isso de propósito.
## Verificação
```check
import os
def check():
    arquivos = [f for f in os.listdir("/Volumes/main/default/raw/vendas_csv") if f.endswith(".csv")]
    esperado = 15 * len(arquivos)
    t = spark.table("main.default.lab_vendas")
    n = t.count()
    assert n > 0, "A tabela está vazia: rode o COPY INTO."
    d = t.select("id_venda").distinct().count()
    assert d == n, f"Há duplicatas ({n} linhas, {d} ids distintos). COPY INTO com force=true ou INSERT duplica dados."
    assert n == esperado, f"Esperava {esperado} linhas ({len(arquivos)} arquivos no volume), achei {n}. Rode o COPY INTO depois do arquivo novo chegar."
    assert len(arquivos) >= 3, "Traga um arquivo novo com lab.chegar_arquivo('vendas_csv') e rode o COPY INTO de novo."
    return True, f"{n} linhas de {len(arquivos)} arquivos, nenhuma duplicada."
```

# @lab id=lab-autoloader domain=2 title="Auto Loader com evolução de schema"
## Objetivo
**O que fazer:** ler os pedidos em JSON da pasta `/Volumes/main/default/raw/pedidos` com **Auto Loader** e gravar na tabela `main.default.lab_pedidos_bronze`.

**Por quê:** o Auto Loader é o jeito recomendado de ingerir arquivos que chegam aos poucos. Ele processa só os arquivos novos e consegue lidar com arquivos que trazem colunas novas (*evolução de schema*).

Termos usados aqui:
- **Stream** (fluxo): uma leitura contínua, que vai pegando o que chega. Em PySpark, começa com `spark.readStream` e termina com `.writeStream`.
- **Auto Loader**: o leitor de arquivos em stream do Databricks. Ele é chamado pelo formato `cloudFiles`.
- **Schema location**: pasta onde o Auto Loader guarda o schema (lista de colunas e tipos) que ele descobriu.
- **Checkpoint**: pasta onde o stream anota o que já processou. É ela que impede de ler o mesmo arquivo duas vezes.
- **Trigger availableNow**: processa tudo o que está disponível agora e para (em vez de ficar rodando para sempre).

Requisitos:
- formato dos arquivos: `cloudFiles.format = json`; schema location em `/Volumes/main/default/raw/_chk/lab_al/schema`;
- checkpoint em `/Volumes/main/default/raw/_chk/lab_al/chk`;
- trigger **availableNow**;
- uma coluna `arquivo` com o caminho do arquivo de origem (`_metadata.file_path`).

Passo a passo:
1. Complete e rode a primeira célula. Os arquivos que já estão na pasta (`pedidos_001.json` e `pedidos_002.json`) são carregados. A célula não mostra os dados: ela mostra só uma linha como `<pyspark.sql.streaming.query.StreamingQuery object; ... active=False>`. Isso **não é erro**: é o "recibo" do stream, e `active=False` quer dizer que ele já terminou o trabalho e parou.
2. Rode a segunda célula (`lab.chegar_arquivo("pedidos")`, utilitário do simulador): chega o arquivo `pedidos_003.json`, que tem uma coluna nova, `cupom`.
3. Rode a primeira célula de novo. **Ela vai dar erro, e isso é esperado**: a mensagem começa com `[STREAM_FAILED]` e, no meio, traz `UNKNOWN_FIELD_EXCEPTION` (campo desconhecido) e o nome `[cupom]`. O Auto Loader para ao ver uma coluna desconhecida e, antes de parar, atualiza o schema salvo.
4. Rode a primeira célula mais uma vez. Agora o arquivo 003 entra, e a tabela ganha a coluna `cupom`.

Para ver o resultado, toque em **Mais uma célula**, escolha Python e rode `display(spark.table("main.default.lab_pedidos_bronze"))` (o `display` mostra a tabela na tela). Depois toque em **Verificar**.
## Código inicial
```python
# Traz o módulo de funções do Spark com o apelido F (ex.: F.col).
from pyspark.sql import functions as F
# Os parênteses de fora permitem quebrar a corrente de comandos em várias linhas.
(spark.readStream
   .format("cloudFiles")
   # complete as opções
   .load("/Volumes/main/default/raw/pedidos")
   .writeStream
   # checkpoint, trigger e destino
)
```
```python
lab.chegar_arquivo("pedidos")
```
## Dica
Pense em duas metades, leitura e escrita:
1. **Leitura:** depois de `.format("cloudFiles")`, acrescente `.option("cloudFiles.format", "json")` e `.option("cloudFiles.schemaLocation", "...")`. Cada `.option(nome, valor)` liga uma configuração.
2. **Coluna nova:** antes de `.writeStream`, use `.withColumn("arquivo", F.col("_metadata.file_path"))`. O `withColumn(nome, valor)` cria uma coluna; o `F.col("...")` aponta para uma coluna existente.
3. **Escrita:** depois de `.writeStream`, ponha `.option("checkpointLocation", "...")`, `.option("mergeSchema", "true")` (para a tabela Delta aceitar a coluna nova), `.trigger(availableNow=True)` e, por último, `.toTable("nome_da_tabela")`.
## Solução
```python
# from ... import ... as F: traz o módulo de funções do PySpark e o chama de F.
from pyspark.sql import functions as F
# Os parênteses em volta de tudo deixam escrever um comando longo em várias linhas.
# Cada linha que começa com ponto é um método: uma ação aplicada ao resultado da linha anterior.
(spark.readStream                       # começa uma leitura em stream (contínua)
   .format("cloudFiles")                # cloudFiles = Auto Loader
   .option("cloudFiles.format", "json") # os arquivos de origem são JSON
   # onde o Auto Loader guarda o schema que descobriu (lista de colunas e tipos)
   .option("cloudFiles.schemaLocation", "/Volumes/main/default/raw/_chk/lab_al/schema")
   .load("/Volumes/main/default/raw/pedidos")  # a pasta a ser vigiada
   # cria a coluna "arquivo" com o caminho do arquivo de origem de cada linha
   .withColumn("arquivo", F.col("_metadata.file_path"))
   .writeStream                         # daqui para baixo: como gravar
   # checkpoint: onde o stream anota quais arquivos já processou
   .option("checkpointLocation", "/Volumes/main/default/raw/_chk/lab_al/chk")
   # deixa a tabela Delta ganhar colunas novas (como "cupom")
   .option("mergeSchema", "true")
   # processa tudo o que já chegou e para (True = verdadeiro)
   .trigger(availableNow=True)
   # grava na tabela com este nome (cria se não existir)
   .toTable("main.default.lab_pedidos_bronze"))
```
## Na vida real
- O erro na primeira execução depois da coluna nova é o comportamento padrão do Auto Loader (modo `addNewColumns`). Em produção, o job é configurado com nova tentativa automática (*retry*), que resolve sozinha.
- Apagar o checkpoint faz o stream reler tudo desde o começo, o que duplica os dados na tabela de destino.
## Verificação
```check
import os
def check():
    t = spark.table("main.default.lab_pedidos_bronze")
    cols = t.columns
    assert "arquivo" in cols, "Falta a coluna arquivo (_metadata.file_path)."
    assert "cupom" in cols, "A coluna cupom ainda não existe: traga o lote 003 e rode o stream (duas vezes)."
    n_arq = len([f for f in os.listdir("/Volumes/main/default/raw/pedidos") if f.endswith(".json")])
    n_tab = t.select("arquivo").distinct().count()
    assert n_tab == n_arq, f"A tabela tem dados de {n_tab} arquivos, mas há {n_arq} no volume. Rode o stream de novo."
    assert t.count() == t.select("id_pedido").distinct().count(), "Há pedidos duplicados: o checkpoint deveria evitar isso."
    return True, f"Bronze com {t.count()} pedidos de {n_arq} arquivos e schema evoluído (cupom)."
```

# @lab id=lab-silver domain=3 title="Silver de pedidos: tipos, limpeza e deduplicação"
## Objetivo
**O que fazer:** a partir dos pedidos brutos (`spark.read.json("/Volumes/main/default/raw/pedidos")`), criar a tabela limpa `main.default.lab_pedidos_silver`.

**Por quê:** a camada *silver* é onde o dado fica confiável: tipos certos, sem lixo e sem repetição. Quem vai fazer relatório parte dela.

A tabela deve ter:
- as colunas `id_pedido` (número inteiro, que o JSON já traz como *bigint*), `id_cliente`, `data_pedido` convertida para **timestamp** (data e hora), `status`, `canal` e `valor_total` convertido para **double** (número com casas decimais);
- nenhum pedido com status **CANCELADO**;
- nenhum `id_pedido` repetido;
- nenhuma linha cujo `valor_total` não seja um número válido (por exemplo, um texto digitado errado). Essas linhas devem ser **descartadas**.
## Código inicial
```python
from pyspark.sql import functions as F
# Lê todos os JSON da pasta (leitura normal, não stream).
bronze = spark.read.json("/Volumes/main/default/raw/pedidos")
silver = bronze  # transforme aqui
# Grava substituindo a tabela, inclusive se as colunas mudarem.
silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("main.default.lab_pedidos_silver")
```
## Dica
Troque a linha `silver = bronze` por uma sequência de passos entre parênteses, um por linha, no molde `silver = (bronze .passo1(...) .passo2(...) ...)`:
1. `.select(...)` para escolher as colunas, separadas por vírgula. Coluna que fica como está entra só com o nome entre aspas, como `"status"`. Para converter, use `F.to_timestamp("data_pedido")` e `F.col("valor_total").cast("double")`. Depois de cada conversão, `.alias("nome")` mantém o nome da coluna.
2. `.filter(F.col("valor_total").isNotNull())`: ao converter um texto inválido para double, o resultado é NULL (vazio). Esse filtro joga fora essas linhas.
3. `.filter(F.col("status") != "CANCELADO")`: o `!=` significa "diferente de".
4. `.dropDuplicates(["id_pedido"])`: mantém só uma linha por `id_pedido`.

A última linha do código inicial já grava `silver` na tabela; não mexa nela. Ao rodar, nada aparece na tela (gravar não mostra linhas). Toque em **Verificar**: a mensagem diz quantos pedidos ficaram.
## Solução
```python
# Traz as funções do PySpark com o apelido F.
from pyspark.sql import functions as F
# bronze: os pedidos como chegaram nos arquivos JSON.
bronze = spark.read.json("/Volumes/main/default/raw/pedidos")
# Os parênteses deixam escrever a sequência de passos em várias linhas.
silver = (bronze
  # select: escolhe as colunas (texto entre aspas = coluna pelo nome).
  # F.to_timestamp: converte o texto da data em data e hora.
  # .alias("data_pedido"): dá esse nome à coluna convertida.
  # .cast("double"): converte para número decimal (texto inválido vira NULL).
  .select("id_pedido", "id_cliente", F.to_timestamp("data_pedido").alias("data_pedido"), "status", "canal",
          F.col("valor_total").cast("double").alias("valor_total"))
  # filter: fica só com as linhas em que a condição é verdadeira.
  # isNotNull(): "não está vazio", ou seja, a conversão deu certo.
  .filter(F.col("valor_total").isNotNull())
  # != quer dizer "diferente de": tira os pedidos cancelados.
  .filter(F.col("status") != "CANCELADO")
  # dropDuplicates: remove repetidos olhando só as colunas da lista [ ].
  .dropDuplicates(["id_pedido"]))
# write.mode("overwrite"): substitui o conteúdo da tabela se ela já existir.
# overwriteSchema = true: permite trocar também as colunas e tipos.
# saveAsTable: grava como tabela no catálogo com este nome.
silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("main.default.lab_pedidos_silver")
```
## Na vida real
- Na silver é comum guardar as linhas descartadas numa tabela de "quarentena", para investigar depois, em vez de simplesmente sumir com elas.
- `dropDuplicates` mantém **uma** linha qualquer de cada pedido. Quando importa qual versão fica (a mais recente, por exemplo), use `row_number` numa janela, como no lab de MERGE.
## Verificação
```check
def check():
    t = spark.table("main.default.lab_pedidos_silver")
    tipos = dict(t.dtypes)
    assert tipos.get("data_pedido") == "timestamp", f"data_pedido está como {tipos.get('data_pedido')}."
    assert tipos.get("valor_total") == "double", f"valor_total está como {tipos.get('valor_total')}."
    assert t.filter("status = 'CANCELADO'").count() == 0, "Ainda há pedidos CANCELADO."
    assert t.filter("valor_total IS NULL").count() == 0, "Há valor_total nulo/inválido."
    assert t.count() == t.select("id_pedido").distinct().count(), "Há id_pedido duplicado."
    b = spark.read.json("/Volumes/main/default/raw/pedidos")
    esperado = b.filter("status != 'CANCELADO'").filter("cast(valor_total AS double) IS NOT NULL").select("id_pedido").distinct().count()
    assert t.count() == esperado, f"Esperava {esperado} pedidos, achei {t.count()}."
    return True, f"Silver limpa com {t.count()} pedidos."
```

# @lab id=lab-merge domain=3 title="Upsert com MERGE (SCD tipo 1)"
## Objetivo
**O que fazer:** manter uma tabela de clientes atualizada aplicando um arquivo de mudanças com **um único MERGE**.

**Por quê:** sistemas de origem costumam mandar só o que mudou (inserções, alterações e exclusões). Isso se chama **CDC** (*Change Data Capture*, captura de mudanças). Aplicar essas mudanças sobrescrevendo o valor antigo, sem guardar histórico, é o que se chama **SCD tipo 1** (*Slowly Changing Dimension*). O `MERGE` faz tudo de uma vez: compara a origem com a tabela e decide, linha a linha, se atualiza, insere ou apaga. Atualizar-ou-inserir também é chamado de *upsert*.

O arquivo `/Volumes/main/default/raw/cdc_clientes/cdc_001.json` tem 10 mudanças, com as colunas `id_cliente`, `nome`, `cidade`, `uf`, `operacao` (INSERT, UPDATE ou DELETE), `seq` (número de sequência: quanto maior, mais recente a mudança) e `ts_evento` (data e hora da mudança). Para olhar o arquivo antes, toque em **Mais uma célula**, escolha SQL e rode o comando abaixo. O `json.` seguido do caminho entre crases (o sinal do acento grave) lê o arquivo como se fosse uma tabela.
```sql norun
SELECT * FROM json.`/Volumes/main/default/raw/cdc_clientes/cdc_001.json`
```

Passo a passo:
1. Rode a primeira célula: ela cria `main.default.lab_dim_clientes` com `id_cliente INT, nome STRING, cidade STRING, uf STRING` a partir de `clientes.csv` (40 clientes).
2. Complete a segunda célula com um MERGE que:
   - remova o cliente quando `operacao = 'DELETE'`;
   - atualize nome, cidade e uf quando o cliente já existe;
   - insira o cliente quando ele não existe (e a operação não é DELETE).

Ao rodar, o MERGE mostra uma linha de resumo com quantas linhas foram afetadas, atualizadas (`num_updated_rows`), apagadas (`num_deleted_rows`) e inseridas (`num_inserted_rows`).

Resultado esperado: 39 clientes (o cliente 5 é removido) e o cliente 2 passa a morar em Recife.
## Código inicial
```sql
-- Cria a tabela de clientes a partir do CSV, só com as 4 colunas que interessam.
CREATE OR REPLACE TABLE main.default.lab_dim_clientes AS
SELECT CAST(id_cliente AS INT) AS id_cliente, nome, cidade, uf
FROM read_files('/Volumes/main/default/raw/clientes/clientes.csv', format => 'csv', header => true)
```
```sql
MERGE INTO main.default.lab_dim_clientes t
USING (SELECT * FROM json.`/Volumes/main/default/raw/cdc_clientes/cdc_001.json`) s
ON t.id_cliente = s.id_cliente
-- complete
```
## Dica
1. Entenda o esqueleto: `MERGE INTO destino t USING origem s ON condição`. As letras `t` (*target*, destino) e `s` (*source*, origem) são apelidos curtos para as tabelas. O `json.` seguido do caminho entre crases lê o arquivo JSON direto, como se fosse uma tabela.
2. Cuidado com a origem: o cliente 2 aparece **duas vezes** (um INSERT e depois um UPDATE). Se duas linhas da origem casarem com a mesma linha do destino, o MERGE falha. Mantenha só a mais recente de cada cliente: numere as linhas com `ROW_NUMBER() OVER (PARTITION BY id_cliente ORDER BY seq DESC) AS rn` e fique com `rn = 1`.
   - Isso se faz com uma **subconsulta**: um SELECT entre parênteses usado no lugar de uma tabela.
   - Como o `rn` só existe depois de calculado, são dois SELECTs, um dentro do outro: o de dentro calcula o `rn` e o de fora filtra `WHERE rn = 1`. No de dentro, escrever o asterisco seguido de vírgula e do ROW_NUMBER quer dizer "todas as colunas e mais esta nova". O molde está no fim desta dica.
3. Depois do `ON`, escreva as regras, na ordem: `WHEN MATCHED AND s.operacao = 'DELETE' THEN DELETE`, depois `WHEN MATCHED THEN UPDATE SET nome = s.nome, ...`, depois `WHEN NOT MATCHED AND s.operacao != 'DELETE' THEN INSERT ...` (o `!=` quer dizer "diferente de": não faz sentido inserir um cliente cuja mudança é apagá-lo).
4. No INSERT, liste as colunas do destino e os valores da origem: `INSERT (id_cliente, nome, cidade, uf) VALUES (s.id_cliente, s.nome, s.cidade, s.uf)`. A lista deixa claro que só essas 4 colunas entram, porque a origem tem colunas que o destino não tem (`operacao`, `seq`, `ts_evento`, `rn`).

Molde da origem (item 2), trocando os `...` pelo que falta:
```sql norun
USING (
  SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (...) AS rn
    FROM json.`...`)
  WHERE rn = 1
) s
```
## Solução
```sql
-- MERGE INTO destino t: a tabela que vai ser alterada, com o apelido t.
MERGE INTO main.default.lab_dim_clientes t
-- USING (...) s: a origem das mudanças, com o apelido s.
USING (
  -- Consulta de fora: fica só com a linha número 1 de cada cliente.
  SELECT * FROM (
    -- ROW_NUMBER() numera as linhas: 1, 2, 3...
    -- OVER (PARTITION BY id_cliente ...): recomeça a contagem para cada cliente.
    -- ORDER BY seq DESC: do maior seq (mais recente) para o menor.
    -- Assim, rn = 1 é sempre a mudança mais recente daquele cliente.
    SELECT *, ROW_NUMBER() OVER (PARTITION BY id_cliente ORDER BY seq DESC) AS rn
    FROM json.`/Volumes/main/default/raw/cdc_clientes/cdc_001.json`)
  WHERE rn = 1
) s
-- ON: como saber que uma linha da origem é o mesmo cliente do destino.
ON t.id_cliente = s.id_cliente
-- Cliente existe nos dois lados e a mudança é DELETE: apaga do destino.
WHEN MATCHED AND s.operacao = 'DELETE' THEN DELETE
-- Cliente existe nos dois lados (e não é DELETE): sobrescreve os dados.
WHEN MATCHED THEN UPDATE SET nome = s.nome, cidade = s.cidade, uf = s.uf
-- Cliente só existe na origem: insere, a menos que seja um DELETE.
-- != quer dizer "diferente de".
WHEN NOT MATCHED AND s.operacao != 'DELETE' THEN INSERT (id_cliente, nome, cidade, uf) VALUES (s.id_cliente, s.nome, s.cidade, s.uf)
```
## Na vida real
- As cláusulas `WHEN` são testadas de cima para baixo, e vale a primeira que servir. Por isso a regra de DELETE vem antes do UPDATE.
- Em pipelines Lakeflow, o mesmo trabalho é feito com `AUTO CDC` (antes chamado `APPLY CHANGES`), que já cuida da ordem pelo `seq`.
## Verificação
```check
def check():
    t = spark.table("main.default.lab_dim_clientes")
    assert t.filter("id_cliente = 5").count() == 0, "O cliente 5 deveria ter sido removido (DELETE)."
    r = t.filter("id_cliente = 2").collect()
    assert len(r) == 1, "O cliente 2 deveria existir uma vez."
    assert r[0]["cidade"] == "Recife", f"O cliente 2 deveria estar em Recife (achei {r[0]['cidade']})."
    assert t.count() == 39, f"Esperava 39 clientes, achei {t.count()}."
    ops = [h["operation"] for h in spark.sql("DESCRIBE HISTORY main.default.lab_dim_clientes").collect()]
    assert "MERGE" in ops, "Use MERGE (não encontrei MERGE no histórico)."
    return True, "MERGE certo: delete, update e dedupe da origem."
```

# @lab id=lab-timetravel domain=3 title="Desfazendo um erro com time travel"
## Objetivo
**O que fazer:** alguém apagou dados por engano. Descubra em que **versão** da tabela o problema aconteceu e volte a tabela ao estado de antes do erro com **RESTORE**.

**Por quê:** toda tabela Delta guarda um histórico. Cada comando que altera a tabela cria uma **versão** nova, numerada a partir de 0. Consultar ou voltar a uma versão antiga se chama **time travel** (viagem no tempo). É o "desfazer" do mundo dos dados.

Passo a passo:
1. Rode a primeira célula. Ela faz quatro coisas, cada uma gerando uma versão:
   - cria a tabela `lab_estoque` com o total de unidades vendidas por produto;
   - soma 10 unidades aos produtos que começam com "B" (`LIKE 'B%'`: o `%` quer dizer "qualquer coisa depois");
   - **o erro:** apaga as linhas com unidades maiores que zero, ou seja, todas;
   - insere uma linha de teste.
2. Rode a segunda célula (`DESCRIBE HISTORY`). Ela lista as versões, **da mais nova (em cima) para a mais antiga (embaixo)**. O resultado tem muitas colunas; olhe só duas: `version` (o número) e `operation` (o que foi feito). O CTAS aparece como `CREATE OR REPLACE TABLE AS SELECT` e o INSERT aparece como `WRITE` (gravação).
3. Ache a versão do DELETE e escreva um `RESTORE` para a versão **imediatamente anterior** a ele, numa célula nova (**Mais uma célula**, SQL).

Se você rodou a primeira célula mais de uma vez, cada rodada criou mais quatro versões, e os números ficam maiores. Tudo bem: use o DELETE que estiver mais em cima (o mais recente) e a versão logo abaixo dele.
## Código inicial
```sql
-- Passo 1: cria a tabela com a soma de unidades vendidas por produto.
-- sum(quantidade) soma as quantidades, e GROUP BY produto forma um grupo por produto.
CREATE OR REPLACE TABLE main.default.lab_estoque AS
SELECT produto, sum(quantidade) AS unidades FROM samples.padaria.vendas GROUP BY produto;
-- Passo 2: soma 10 unidades aos produtos que começam com B.
UPDATE main.default.lab_estoque SET unidades = unidades + 10 WHERE produto LIKE 'B%';
-- Passo 3: o erro, apaga todas as linhas.
DELETE FROM main.default.lab_estoque WHERE unidades > 0;
-- Passo 4: insere uma linha de teste.
INSERT INTO main.default.lab_estoque VALUES ('Produto teste', 1)
```
```sql
DESCRIBE HISTORY main.default.lab_estoque
```
## Dica
1. No resultado do `DESCRIBE HISTORY`, procure a linha cuja `operation` é `DELETE` e anote o número da `version` dela.
2. A versão boa é a anterior: a do UPDATE, que ainda tem todos os produtos e já tem o +10.
3. O comando tem a forma `RESTORE TABLE nome_da_tabela TO VERSION AS OF n`, trocando `n` pelo número.
4. Se quiser conferir antes, `SELECT * FROM nome_da_tabela VERSION AS OF n` mostra a tabela como era naquela versão, sem mudar nada.
## Solução
```sql
-- RESTORE TABLE ... TO VERSION AS OF 1: volta o conteúdo da tabela ao da versão 1
-- (depois do UPDATE e antes do DELETE). Se você rodou a preparação mais vezes,
-- a versão logo antes do seu DELETE mais recente tem o mesmo conteúdo e também serve.
-- O RESTORE não apaga o histórico:
-- ele cria uma versão nova, com o mesmo conteúdo da versão 1.
RESTORE TABLE main.default.lab_estoque TO VERSION AS OF 1
```
## Na vida real
- Como o RESTORE vira uma versão nova, dá para "desfazer o desfazer" se você escolher a versão errada.
- O time travel só funciona enquanto os arquivos antigos existirem. O `VACUUM` apaga arquivos que não são mais usados depois do período de retenção (7 dias por padrão).
## Verificação
```check
def check():
    t = spark.table("main.default.lab_estoque")
    h = spark.sql("DESCRIBE HISTORY main.default.lab_estoque").collect()
    assert any(r["operation"] == "RESTORE" for r in h), "Use RESTORE TABLE (não achei RESTORE no histórico)."
    assert t.count() == 12, f"Esperava 12 produtos, achei {t.count()}."
    assert t.filter("produto = 'Produto teste'").count() == 0, "A linha de teste não deveria existir na versão restaurada."
    b = t.filter("produto = 'Baguete'").first()
    orig = spark.sql("SELECT sum(quantidade) FROM samples.padaria.vendas WHERE produto = 'Baguete'").first()[0]
    assert b and b["unidades"] == orig + 10, "Restaurou a versão errada: queremos a versão com o UPDATE (+10) aplicado."
    return True, "Tabela restaurada na versão certa (depois do UPDATE, antes do DELETE)."
```

# @lab id=lab-gold domain=3 title="Gold: top 3 produtos por franquia"
## Objetivo
**O que fazer:** criar a tabela `main.default.lab_top_produtos` com os **3 produtos de maior receita de cada franquia** da padaria.

**Por quê:** a camada *gold* tem tabelas prontas para responder perguntas de negócio, como "o que mais vende em cada loja?". Um "top N por grupo" é um dos pedidos mais comuns.

A tabela deve ter as colunas:
- `franquia`: o nome da franquia (coluna `nome` de `samples.padaria.franquias`);
- `produto`;
- `receita`: a soma de `valor_total`, arredondada em 2 casas decimais;
- `posicao`: 1, 2 ou 3, calculada com `dense_rank`.

Termos usados aqui:
- **Join**: juntar duas tabelas lado a lado usando uma coluna em comum (aqui, `id_franquia`).
- **Janela** (*window*): um jeito de calcular algo olhando um grupo de linhas sem juntar essas linhas numa só. Aqui a janela é "as linhas da mesma franquia, da maior receita para a menor".
- **`dense_rank`**: dá a posição de cada linha dentro da janela. Empates recebem a mesma posição e não pulam número (1, 1, 2). Assim, se dois produtos empatarem, os dois entram.
## Código inicial
```python
from pyspark.sql import functions as F
# Window: ferramenta para definir janelas (grupos de linhas com uma ordem).
from pyspark.sql.window import Window
t = spark.table("samples.padaria.vendas")      # as vendas
f = spark.table("samples.padaria.franquias")   # os dados de cada franquia
```
## Dica
Faça em três passos, conferindo cada um com `display(...)` (mostra o resultado em forma de tabela):
1. **Juntar e somar:** `t.join(f, "id_franquia")` junta as duas tabelas. Depois, `.groupBy(F.col("nome").alias("franquia"), "produto")` agrupa, e `.agg(F.round(F.sum("valor_total"), 2).alias("receita"))` calcula a receita de cada grupo.
   Guarde esse resultado numa variável, por exemplo `agg = (t.join(...) .groupBy(...) .agg(...))`, e confira com `display(agg)`.
2. **Definir a janela:** `w = Window.partitionBy("franquia").orderBy(F.desc("receita"))` guarda na variável `w` a regra "separe por franquia e ordene da maior receita para a menor".
3. **Numerar e filtrar:** `agg.withColumn("posicao", F.dense_rank().over(w))` cria a coluna de posição usando a janela `w`; depois `.filter("posicao <= 3")` fica com as 3 primeiras. Guarde em outra variável, como `top`.

Por fim, grave com `top.write.mode("overwrite").saveAsTable("main.default.lab_top_produtos")`. Gravar não mostra nada na tela; toque em **Verificar**. Esperado: 3 linhas por franquia (algumas a mais se houver empate), para as 10 franquias.
## Solução
```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window
t = spark.table("samples.padaria.vendas")
f = spark.table("samples.padaria.franquias")
# Passo 1: juntar vendas e franquias e somar a receita por franquia e produto.
agg = (t.join(f, "id_franquia")      # junta as linhas que têm o mesmo id_franquia
        # groupBy: forma um grupo para cada par (franquia, produto).
        # F.col("nome").alias("franquia"): usa a coluna nome, renomeada para franquia.
        .groupBy(F.col("nome").alias("franquia"), "produto")
        # agg: calcula um valor por grupo.
        # F.sum soma o valor_total do grupo e F.round(..., 2) arredonda em 2 casas.
        .agg(F.round(F.sum("valor_total"), 2).alias("receita")))
# Passo 2: a janela. partitionBy separa por franquia, orderBy ordena dentro de cada uma.
# F.desc("receita"): ordem decrescente (da maior para a menor).
w = Window.partitionBy("franquia").orderBy(F.desc("receita"))
# Passo 3: dense_rank().over(w) dá a posição dentro da janela, criada na coluna posicao.
# filter("posicao <= 3"): fica só com as posições 1, 2 e 3.
top = agg.withColumn("posicao", F.dense_rank().over(w)).filter("posicao <= 3")
# Grava a tabela, substituindo se já existir.
top.write.mode("overwrite").saveAsTable("main.default.lab_top_produtos")
```
## Na vida real
- `row_number` daria exatamente 3 linhas por franquia, escolhendo um vencedor arbitrário nos empates. `dense_rank` é mais justo para rankings: em caso de empate, pode haver mais de 3 linhas.
- Uma janela não reduz o número de linhas: ela só acrescenta uma coluna. Quem reduz é o filtro depois.
## Verificação
```check
def check():
    t = spark.table("main.default.lab_top_produtos")
    cols = set(t.columns)
    assert {"franquia", "produto", "receita", "posicao"} <= cols, f"Colunas esperadas: franquia, produto, receita, posicao (achei {sorted(cols)})."
    assert t.filter("posicao > 3").count() == 0, "Só posições 1 a 3."
    ref = spark.sql("""
      SELECT franquia, produto FROM (
        SELECT f.nome AS franquia, t.produto, dense_rank() OVER (PARTITION BY f.nome ORDER BY round(sum(t.valor_total), 2) DESC) AS p
        FROM samples.padaria.vendas t JOIN samples.padaria.franquias f USING (id_franquia)
        GROUP BY f.nome, t.produto) WHERE p <= 3""")
    faltam = ref.join(t, ["franquia", "produto"], "left_anti").count()
    assert faltam == 0, f"{faltam} pares franquia/produto do top 3 não estão na sua tabela."
    assert t.count() == ref.count(), f"Esperava {ref.count()} linhas, achei {t.count()}."
    return True, f"Top 3 correto para {t.select('franquia').distinct().count()} franquias."
```

# @lab id=lab-pipeline domain=3 title="Pipeline declarativo com expectations"
## Objetivo
**O que fazer:** rodar um pipeline pronto, acrescentar a ele uma tabela nova e conferir as regras de qualidade.

**Por quê:** num **pipeline declarativo** (Lakeflow Spark Declarative Pipelines) você só descreve **o que** cada tabela deve conter, em SQL ou Python, e o Databricks cuida de **como** e **em que ordem** atualizar tudo. As **expectations** são regras de qualidade (por exemplo, "valor_total > 0") que o pipeline confere e mede a cada execução.

Termos usados aqui:
- **Streaming table**: tabela que recebe só os dados novos a cada execução.
- **Materialized view** (MV): tabela calculada a partir de uma consulta e mantida atualizada pelo pipeline.
- **Event log**: o registro de tudo o que o pipeline fez, inclusive as métricas de qualidade.

Passo a passo:
1. Na aba **Laboratório → Pipelines**, abra o pipeline **vendas_lakeflow** e toque em **Iniciar** (é assim que se roda um pipeline). Ao terminar, aparece um desenho com as tabelas ligadas por setas, quantas linhas cada uma escreveu e, para cada expectation, quantas linhas passaram ("ok") e quantas falharam.
2. Logo abaixo dos botões ficam os arquivos do pipeline. Toque em **vendas.sql** (o arquivo SQL). Leia as três tabelas: `pedidos_bronze`, `pedidos_silver` e `vendas_por_status`. O outro arquivo, `clientes_cdc.py`, não precisa ser mexido.
3. No fim do `vendas.sql`, depois do último `;`, acrescente a MV **receita_por_canal**, com as colunas `canal` e `receita` (soma de `valor_total`). O texto que você digita fica salvo sozinho.
4. Toque em **Iniciar** de novo. A `receita_por_canal` deve aparecer no desenho.
5. Volte aqui e rode o código inicial. Ele consulta o event log e mostra uma linha por atualização de tabela que tem expectations, com a data e hora (`timestamp`) e, na coluna `expectativas`, o nome de cada regra e quantas linhas passaram e falharam.
6. Toque em **Verificar**.
## Código inicial
```sql
-- details é um texto em formato JSON (dados organizados em campos e subcampos).
-- O sinal : entra num campo desse JSON, e o ponto desce para o subcampo.
SELECT timestamp, details:flow_progress.data_quality.expectations AS expectativas
FROM main.default.event_log_vendas_lakeflow
WHERE details:flow_progress.data_quality IS NOT NULL
```
## Dica
1. Uma MV se escreve assim: `CREATE OR REFRESH MATERIALIZED VIEW nome AS SELECT ...`.
2. Olhe o SELECT da `pedidos_silver`: ele **não** traz a coluna `canal` (a lista depois do SELECT não tem `canal`). Você tem duas saídas: incluir `canal` nesse SELECT ou ler a MV nova de `pedidos_bronze`, que tem todas as colunas. Dentro do pipeline, as tabelas são chamadas só pelo nome curto (`pedidos_bronze`), sem `main.default.`.
3. Na bronze, `valor_total` não foi convertido. Use `CAST(valor_total AS DOUBLE)` dentro do `sum`.
4. Termine com `GROUP BY canal` para ter uma linha por canal e ponha `;` no fim.
5. Se o pipeline mostrar erro depois de **Iniciar**, a mensagem aparece em vermelho acima do desenho: confira vírgulas, parênteses e o `;` entre uma tabela e outra.
## Solução
```sql norun
-- Este bloco vai no arquivo SQL do pipeline (aba Pipelines), não no notebook.
-- CREATE OR REFRESH MATERIALIZED VIEW: cria a MV ou atualiza se já existir.
CREATE OR REFRESH MATERIALIZED VIEW receita_por_canal AS
-- CAST(... AS DOUBLE): garante que valor_total é número decimal.
-- sum(...): soma por grupo. round(..., 2): arredonda em 2 casas.
SELECT canal, round(sum(CAST(valor_total AS DOUBLE)), 2) AS receita
-- Lê da bronze, porque a silver não tem a coluna canal.
FROM pedidos_bronze
-- Uma linha por canal (loja, site, app).
GROUP BY canal;
```
## Na vida real
- Expectation sem `ON VIOLATION` só **registra** a violação; `DROP ROW` descarta a linha; `FAIL UPDATE` para o pipeline.
- Ler da bronze é rápido para um teste, mas, numa gold de verdade, o certo é ler da silver (dados já limpos). Por isso vale incluir `canal` na silver.
## Verificação
```check
def check():
    m = spark.cat.tables.get("main.default.receita_por_canal")
    assert m is not None, "A tabela main.default.receita_por_canal não existe: crie a MV no pipeline e rode-o."
    assert m.kind == "MATERIALIZED_VIEW", f"receita_por_canal deveria ser MATERIALIZED VIEW (é {m.kind})."
    t = spark.table("main.default.receita_por_canal")
    assert "canal" in t.columns and "receita" in t.columns, "Colunas esperadas: canal e receita."
    assert t.count() >= 2, "A MV deveria ter uma linha por canal."
    s = spark.cat.tables.get("main.default.pedidos_silver")
    assert s is not None and s.kind == "STREAMING_TABLE", "pedidos_silver deveria ser uma streaming table do pipeline."
    return True, "Pipeline com ST, MV nova e expectations funcionando."
```

# @lab id=lab-cluster domain=6 title="Liquid clustering e OPTIMIZE"
## Objetivo
**O que fazer:** criar `main.default.lab_trips`, uma cópia da tabela de corridas de táxi `samples.nyctaxi.trips`, organizada com **liquid clustering** pela coluna `pickup_zip` (CEP de embarque). Depois rodar `OPTIMIZE` e, por fim, **trocar** a coluna de organização para `tpep_pickup_datetime` (data e hora do embarque) **sem recriar a tabela**.

**Por quê:** uma tabela grande é guardada em muitos arquivos. Se as linhas com valores parecidos ficam juntas nos mesmos arquivos, uma consulta com filtro (por exemplo, `WHERE pickup_zip = 10001`) lê só alguns arquivos e fica muito mais rápida.
- **Liquid clustering**: diz ao Delta por qual coluna (a *chave de clustering*) agrupar as linhas nos arquivos. Ela pode ser trocada depois, sem reescrever a tabela.
- **OPTIMIZE**: comando que reorganiza os arquivos, juntando os pequenos e agrupando as linhas pela chave.

Mudar a chave é comum quando o jeito de consultar muda (os analistas passaram a filtrar por data, por exemplo).
## Código inicial
```sql
-- crie a tabela com CLUSTER BY
```
## Dica
São três comandos, separados por `;` (ponto e vírgula, que marca o fim de cada comando):
1. Um CTAS com a chave: `CREATE OR REPLACE TABLE nome CLUSTER BY (coluna) AS SELECT * FROM origem`.
2. `OPTIMIZE nome`.
3. Para trocar a chave: `ALTER TABLE nome CLUSTER BY (nova_coluna)`. O `ALTER TABLE` altera uma tabela que já existe.

Escreva os três na mesma célula, um embaixo do outro, no lugar do comentário. Ao rodar, aparece só o resultado do último comando (o ALTER TABLE), que é apenas uma confirmação. Os nomes nos moldes acima (`nome`, `coluna`, `origem`) devem ser trocados pelos do objetivo: `main.default.lab_trips`, `pickup_zip` e `samples.nyctaxi.trips`. Para conferir a chave atual, rode `DESCRIBE DETAIL main.default.lab_trips` numa célula nova e olhe a coluna `clusteringColumns`.

Não rode o CTAS de novo para trocar a chave: isso recriaria a tabela, e a verificação confere isso. Se você já rodou o CTAS mais de uma vez, a verificação vai reclamar, porque ela olha o histórico inteiro da tabela. Nesse caso, apague a tabela com `DROP TABLE main.default.lab_trips` e rode os três comandos de novo, uma vez só.
## Solução
```sql
-- 1) Cria a tabela como cópia das corridas, organizada por pickup_zip.
CREATE OR REPLACE TABLE main.default.lab_trips CLUSTER BY (pickup_zip) AS SELECT * FROM samples.nyctaxi.trips;
-- 2) Reorganiza os arquivos de acordo com a chave de clustering.
OPTIMIZE main.default.lab_trips;
-- 3) Troca a chave sem recriar a tabela. Os dados antigos são reorganizados
-- aos poucos, nos próximos OPTIMIZE.
ALTER TABLE main.default.lab_trips CLUSTER BY (tpep_pickup_datetime)
```
## Na vida real
- Liquid clustering substitui, na maioria dos casos, o particionamento (`PARTITIONED BY`) e o Z-ORDER. Os dois não podem ser usados juntos com ele.
- Com *predictive optimization* ligado, o Databricks roda o OPTIMIZE sozinho nas tabelas gerenciadas.
## Verificação
```check
def check():
    m = spark.cat.tables.get("main.default.lab_trips")
    assert m is not None, "Crie main.default.lab_trips."
    assert [c.lower() for c in m.cluster_cols] == ["tpep_pickup_datetime"], f"Chave de clustering atual: {m.cluster_cols}. Deveria ser tpep_pickup_datetime."
    ops = [v["operation"] for v in m.versions]
    assert ops.count("CREATE OR REPLACE TABLE AS SELECT") + ops.count("CREATE TABLE AS SELECT") == 1, "A tabela foi recriada: troque a chave com ALTER TABLE ... CLUSTER BY."
    assert not m.partition_cols, "Liquid clustering não combina com PARTITIONED BY."
    return True, "Clustering criado, otimizado e alterado sem reescrever a tabela."
```

# @lab id=lab-grants domain=7 title="Permissões para analistas"
## Objetivo
**O que fazer:** permitir que o grupo **analistas** (do qual a usuária ana faz parte) **leia** a tabela `main.default.lab_clientes`, e **somente** ela. Os analistas não podem ler as outras tabelas do schema nem alterar dados.

Atenção: a tabela `lab_clientes` é criada no lab "Bronze de clientes com CTAS". Faça aquele lab antes.

**Por quê:** a regra de ouro de segurança é o **mínimo privilégio**: cada pessoa recebe só o acesso que precisa para trabalhar.

Como funciona no Unity Catalog:
- **Privilégio** é uma permissão (ler, alterar, criar...). Ele é dado a um **grupo** de pessoas com `GRANT privilégio ON objeto TO grupo`.
- Os dados ficam numa hierarquia de três níveis: **catálogo** (`main`) contém **schemas** (`default`), que contêm **tabelas** (`lab_clientes`).
- Para ler uma tabela, a pessoa precisa poder "entrar" em cada nível: `USE CATALOG` no catálogo, `USE SCHEMA` no schema e `SELECT` (ler) na tabela. `USE CATALOG` e `USE SCHEMA` sozinhos não deixam ler nada.

No simulador, **você é o usuário igor**, que é administrador (grupo `admins`). A ana é outra pessoa, do grupo `analistas`.

Passo a passo:
1. Se quiser ver o problema antes, rode a segunda célula agora. Ela dá o erro `[INSUFFICIENT_PERMISSIONS]` (privilégios insuficientes), dizendo que a ana não tem `USE SCHEMA` no schema `main.default`.
2. Escreva os GRANTs na primeira célula e rode. Cada GRANT só mostra uma confirmação.
3. Rode a segunda célula de novo. Agora aparecem as mensagens "Agora executando como ana" e "como igor" e uma tabela com 3 clientes.
4. Toque em **Verificar**. Ele também confere se a ana **não** consegue ler outras tabelas nem apagar dados.
## Código inicial
```sql
-- GRANT ...
```
```python
# lab.como("ana"): utilitário do simulador que troca o usuário atual para a ana.
lab.como("ana")
# try/finally: tenta o bloco de cima e, dando certo ou errado,
# sempre executa o bloco do finally (volta para o seu usuário, igor).
try:
    display(spark.table("main.default.lab_clientes").limit(3))
finally:
    lab.como("igor")
```
## Dica
1. Comece de cima: o grupo precisa de `USE CATALOG` no catálogo `main`.
2. Depois, `USE SCHEMA` no schema `main.default`.
3. Por fim, `SELECT` **só na tabela**: `ON TABLE main.default.lab_clientes`.

Não dê `SELECT` no schema: isso libera todas as tabelas dele, inclusive as que forem criadas no futuro. E não dê `MODIFY`, que permite alterar dados.
## Solução
```sql
-- Nível 1: deixa o grupo analistas "entrar" no catálogo main.
GRANT USE CATALOG ON CATALOG main TO analistas;
-- Nível 2: deixa "entrar" no schema main.default (ainda sem ler nada).
GRANT USE SCHEMA ON SCHEMA main.default TO analistas;
-- Nível 3: deixa ler (SELECT) apenas esta tabela.
GRANT SELECT ON TABLE main.default.lab_clientes TO analistas
```
## Na vida real
- Dê privilégios a **grupos**, nunca a pessoas individualmente: quando alguém entra ou sai do time, basta mudar o grupo.
- `SHOW GRANTS ON TABLE main.default.lab_clientes` lista quem tem acesso à tabela.
## Verificação
```check
def check():
    spark.set_user("ana@estudo.dev")
    try:
        try:
            n = spark.table("main.default.lab_clientes").count()
        except Exception as e:
            return False, f"A ana ainda não consegue ler lab_clientes: {str(e)[:150]}"
        try:
            spark.table("samples.padaria.clientes").count()
        except Exception:
            pass
        outros = [t for t in spark.cat.tables if t.startswith("main.default.") and t != "main.default.lab_clientes"]
        for t in outros[:8]:
            try:
                spark.table(t).count()
                return False, f"A ana consegue ler {t}: privilégio amplo demais."
            except Exception:
                pass
        try:
            spark.sql("DELETE FROM main.default.lab_clientes WHERE id_cliente = -1")
            return False, "A ana consegue modificar a tabela (MODIFY): remova esse privilégio."
        except Exception:
            pass
    finally:
        spark.set_user("igor@estudo.dev")
    return True, "Mínimo privilégio: USE CATALOG + USE SCHEMA + SELECT só na tabela."
```

# @lab id=lab-mask domain=7 title="Row filter e column mask"
## Objetivo
**O que fazer:** na tabela `main.default.lab_clientes` (criada no lab de CTAS):
- aplicar um **row filter** (filtro de linhas) para que quem **não** é do grupo `admins` veja só os clientes de **SP**;
- aplicar uma **column mask** (máscara de coluna) em `email`, para que quem não é `admins` veja `***` no lugar do e-mail.

Garanta também que a ana (grupo analistas) consiga ler a tabela, e teste como ela.

Passo a passo:
1. Complete as duas funções na célula inicial (veja a dica).
2. Na mesma célula, depois das funções, escreva os comandos que ligam a função de filtro e a de máscara na tabela, e os GRANTs da ana. Rode a célula.
3. Para testar, toque em **Mais uma célula**, escolha Python e digite o teste que está logo abaixo (o mesmo do lab de permissões, mostrando 10 linhas). Rode.
4. Toque em **Verificar**.

Teste como a ana (as linhas recuadas começam com 4 espaços):
```python norun
lab.como("ana")
try:
    display(spark.table("main.default.lab_clientes").limit(10))
finally:
    lab.como("igor")
```

Resultado esperado: como admin (igor, que é você), você continua vendo os 40 clientes com e-mail; a ana vê só os de SP, com `***` no e-mail.

**Por quê:** muitas vezes várias equipes usam a mesma tabela, mas cada uma pode ver só uma parte. Em vez de criar cópias, a regra fica presa na própria tabela e vale para qualquer ferramenta que a consulte.

Como funciona:
- Os dois recursos usam uma **função SQL**: um pequeno "programa" com nome, que recebe valores (os **parâmetros**, entre parênteses) e devolve um resultado.
- O **row filter** chama a função para cada linha, passando o valor de uma coluna. Se a função devolver `TRUE` (verdadeiro), a linha aparece; se devolver `FALSE` (falso), ela some.
- A **column mask** chama a função para cada valor da coluna e mostra o que a função devolver.
- `is_account_group_member('admins')` devolve `TRUE` se quem está consultando faz parte do grupo `admins`.
## Código inicial
```sql
-- Função do filtro: recebe a uf (texto, STRING) e devolve BOOLEAN (TRUE ou FALSE).
CREATE OR REPLACE FUNCTION main.default.lab_filtro(uf STRING) RETURNS BOOLEAN
RETURN TRUE;  -- ajuste

-- Função da máscara: recebe o email (texto) e devolve o texto a ser exibido.
CREATE OR REPLACE FUNCTION main.default.lab_mascara(email STRING) RETURNS STRING
RETURN email;  -- ajuste
```
## Dica
1. **Filtro:** a linha deve aparecer se a pessoa for admin **ou** se `uf = 'SP'`. Em SQL, "ou" é `OR`.
2. **Máscara:** use `CASE WHEN condição THEN valor_se_sim ELSE valor_se_não END`. Se for admin, devolva o próprio `email`; senão, o texto `'***'` (entre aspas simples, porque é um texto fixo, e não o nome de uma coluna).
3. **Aplicar na tabela:** `ALTER TABLE tabela SET ROW FILTER função ON (uf)` (o `ON (uf)` diz qual coluna é passada à função) e `ALTER TABLE tabela ALTER COLUMN email SET MASK função`.
4. **Acesso da ana:** os mesmos três GRANTs do lab de permissões.
5. Separe cada comando do próximo com `;`.
## Solução
```sql
-- Filtro: TRUE (mostra a linha) se quem consulta é admin OU se a uf da linha é SP.
CREATE OR REPLACE FUNCTION main.default.lab_filtro(uf STRING) RETURNS BOOLEAN
RETURN is_account_group_member('admins') OR uf = 'SP';
-- Máscara: CASE WHEN escolhe o valor. Admin vê o email real, os demais veem ***.
CREATE OR REPLACE FUNCTION main.default.lab_mascara(email STRING) RETURNS STRING
RETURN CASE WHEN is_account_group_member('admins') THEN email ELSE '***' END;
-- Liga o filtro na tabela, passando a coluna uf de cada linha para a função.
ALTER TABLE main.default.lab_clientes SET ROW FILTER main.default.lab_filtro ON (uf);
-- Liga a máscara na coluna email.
ALTER TABLE main.default.lab_clientes ALTER COLUMN email SET MASK main.default.lab_mascara;
-- Dá à ana (grupo analistas) acesso de leitura à tabela.
GRANT USE CATALOG ON CATALOG main TO analistas;
GRANT USE SCHEMA ON SCHEMA main.default TO analistas;
GRANT SELECT ON TABLE main.default.lab_clientes TO analistas
```
## Na vida real
- Filtro e máscara valem para notebook, SQL warehouse, ferramentas de BI e qualquer outro acesso à tabela.
- Em ambientes grandes, a mesma ideia é aplicada por políticas baseadas em *tags* (ABAC), em vez de uma função por tabela.
## Verificação
```check
def check():
    total = spark.table("main.default.lab_clientes").count()
    sp = spark.table("main.default.lab_clientes").filter("uf = 'SP'").count()
    spark.set_user("ana@estudo.dev")
    try:
        try:
            rows = spark.table("main.default.lab_clientes").collect()
        except Exception as e:
            return False, f"A ana não consegue ler a tabela: {str(e)[:150]}"
    finally:
        spark.set_user("igor@estudo.dev")
    assert total > sp, "Como admin você deveria ver todos os clientes (o filtro deve liberar admins)."
    assert len(rows) == sp, f"A ana vê {len(rows)} linhas; deveria ver só as {sp} de SP."
    assert all(r["email"] == "***" for r in rows), "O e-mail não está mascarado para a ana."
    return True, f"Admin vê {total}, ana vê {sp} (só SP) com e-mail mascarado."
```

# @lab id=lab-job domain=4 title="Job com valores entre tarefas e condição"
## Objetivo
**O que fazer:** executar um job que falha, corrigir o problema e terminar a execução com um **Repair run**, sem refazer o que já deu certo.

**Por quê:** um **job** é uma sequência de **tarefas** (por exemplo, notebooks) que roda sozinha, em ordem. Quando uma tarefa falha no meio, recomeçar tudo desperdiça tempo e dinheiro. O **Repair run** (reparar execução) roda de novo só as tarefas que falharam ou que não chegaram a rodar, e reaproveita as que já tinham dado certo.

O job deste lab já vem pronto e mostra dois recursos do título:
- **valores entre tarefas** (*task values*): a tarefa `ingestao` conta quantas linhas carregou e deixa esse número guardado com o nome `linhas`; a tarefa `validacao` lê esse número;
- **condição**: a tarefa `tem_dados` é do tipo *If/else condition* (se/senão). Ela compara `linhas` com 0, e as tarefas seguintes (`relatorio` e `por_uf`) só rodam se o resultado for `true` (verdadeiro), ou seja, se chegou algum dado.

Você não precisa mexer nisso. Toque em cada tarefa, se quiser, para ver como ela foi configurada.

Passo a passo:
1. Na aba **Laboratório → Jobs**, abra o job **job_vendas_diario** e toque em **Executar agora**.
2. A execução aparece na lista **Execuções**, no fim da tela do job, com o estado FAILED (falhou). Toque nela para abrir. A tarefa `relatorio` (notebook **03_relatorio**) falhou: ela tem a linha `total = 1/0`, uma divisão por zero, que dá erro de propósito. Como ela tem 1 tentativa extra, o job tenta de novo antes de desistir, e falha de novo.
3. Na tela da execução, toque em **Abrir notebook com erro** (ou abra o notebook **03_relatorio** em **Laboratório → Notebook**) e troque `total = 1/0` por um valor válido, como `total = 1`. O notebook salva sozinho.
4. Volte à execução que falhou e toque em **Reparar execução**.
5. Confira que o reparo termina com SUCCESS (sucesso) e que as tarefas que já tinham dado certo aparecem como "reaproveitada". Depois toque em **Verificar**.
## Dica
- O botão **Reparar execução** só aparece dentro de uma execução com estado FAILED (falhou). Se não o encontra, você provavelmente está na tela do job: desça até **Execuções** e toque na execução FAILED.
- Se o reparo também falhar, abra o notebook **03_relatorio** e confira se a linha ficou `total = 1` (sem o `/0`). Depois repare a execução que falhou por último.
- Se você usar **Executar agora** de novo, o job roda do zero: isso não conta como Repair run.
## Na vida real
- O Repair run mantém o mesmo identificador da execução e registra cada reparo, o que facilita auditar o que aconteceu.
- Tarefas com `max_retries` (tentativas extras) tentam de novo sozinhas antes de falhar: bom para falhas passageiras, mas não para um erro de código como este.
## Verificação
```checkjs
check = (ui) => {
  const runs = (ui.jobRuns || []).filter(r => r.job === 'job_vendas_diario');
  if (!runs.length) return [false, 'Execute o job job_vendas_diario primeiro.'];
  if (!runs.some(r => r.state === 'FAILED')) return [false, 'Ainda não houve uma execução com falha.'];
  const rep = runs.find(r => r.repair && r.state === 'SUCCESS');
  if (!rep) return [false, 'Faça um Repair run que termine com sucesso.'];
  return [true, 'Repair run concluído reaproveitando as tarefas que já tinham dado certo.'];
}
```

# @lab id=lab-bundle domain=5 title="Deploy de bundle em dev e prod"
## Objetivo
**O que fazer:** usar a linha de comando (CLI) do Databricks para validar, implantar e rodar um **bundle** em dois ambientes.

**Por quê:** um **bundle** (Declarative Automation Bundle, antes chamado Databricks Asset Bundle) é uma pasta de projeto com um arquivo de configuração, o `databricks.yml`, que descreve jobs, pipelines e outros recursos como código. Com ele, o mesmo projeto é implantado (*deploy*) em vários ambientes, os **targets**: aqui, `dev` (desenvolvimento) e `prod` (produção).

Termos usados aqui:
- `-t dev`: escolhe o target.
- `--var="nome=valor"`: troca o valor de uma variável do bundle só naquele comando.

Antes de começar, na aba **Laboratório → Terminal**, toque em **databricks.yml** (ao lado de "Terminal") para ler o arquivo de configuração. Procure a variável `catalogo` (com valor padrão `dev_catalog`) e os dois targets, `dev` e `prod`. Depois volte para **Terminal**.

Digite um comando por vez no campo de baixo, toque no botão **Enter** e leia a resposta (cada comando responde com algumas linhas de texto; um erro aparece destacado). Embaixo do campo há também botões prontos com estes comandos: tocar num deles roda o comando sem precisar digitar.
1. `databricks bundle validate -t dev`: confere se a configuração está correta, sem criar nada.
2. `databricks bundle deploy -t dev`: implanta em dev. Veja o job criado com o prefixo `[dev igor]` no nome.
3. `databricks bundle deploy -t prod --var="catalogo=prod_vendas"`: implanta em prod, trocando a variável `catalogo` para `prod_vendas`.
4. `databricks bundle run -t prod job_vendas`: executa o job `job_vendas` no ambiente prod.
## Dica
- Os comandos precisam ser digitados exatamente assim, com espaços entre as partes e as aspas em volta de `catalogo=prod_vendas`.
- Em `mode: development` (o target dev), os recursos ganham o prefixo `[dev seu_usuario]` e os agendamentos ficam pausados, para seus testes não atrapalharem a produção.
## Na vida real
- Em produção, o deploy costuma ser feito por uma esteira de CI/CD (por exemplo, GitHub Actions) com um *service principal*, e não pela sua conta.
- Rodar `validate` antes de `deploy` pega erros de configuração antes que eles cheguem ao ambiente.
## Verificação
```checkjs
check = (ui) => {
  const h = ui.cliHistory || [];
  const has = re => h.some(c => re.test(c));
  if (!has(/bundle validate/)) return [false, 'Rode databricks bundle validate.'];
  if (!has(/bundle deploy.*-t dev|bundle deploy(?!.*-t)/)) return [false, 'Faça o deploy no target dev.'];
  if (!has(/bundle deploy.*-t prod.*--var|bundle deploy.*--var.*-t prod/)) return [false, 'Faça o deploy em prod com --var="catalogo=..."'];
  if (!has(/bundle run.*-t prod/)) return [false, 'Rode o job em prod com bundle run -t prod job_vendas.'];
  return [true, 'Bundle validado e implantado em dev e prod, com variável sobrescrita.'];
}
```
