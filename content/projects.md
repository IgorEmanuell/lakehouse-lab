# @project id=p1 level="Júnior" hours=2 title="Pipeline medallion de vendas, do arquivo ao relatório"
## Contexto
Você entrou como engenheiro(a) de dados numa rede de lojas. Todo dia o sistema de vendas joga arquivos JSON de pedidos num volume do Unity Catalog (uma pasta de arquivos controlada pelo catálogo). O time de negócio quer um relatório confiável de **receita por UF e por mês**, atualizado sem reprocessar tudo e sem duplicar pedidos.

É o tipo de tarefa que aparece na primeira semana de quase toda vaga de engenharia de dados com Databricks. Você vai montar uma arquitetura *medallion* (medalhão), em três camadas:
- **bronze**: o dado como chegou, carregado aos poucos (ingestão incremental);
- **silver**: o dado limpo, com tipos certos e sem repetição;
- **gold**: tabelas prontas para o relatório.

No fim, você coloca regras de qualidade e faz tudo rodar sozinho num job.
## Você vai praticar
- Auto Loader com schema evolution (colunas novas) e checkpoint
- Reprocessamento seguro quando chegam arquivos novos
- Deduplicação com window functions e conversão de tipos
- Join com dimensão e agregação para BI (relatórios)
- Constraints, comentários e um job agendado

# @step id=p1-1 project=p1 title="Bronze incremental com Auto Loader"
## Objetivo
**O que fazer:** ler **todos os JSON** de `/Volumes/main/default/raw/pedidos` com **Auto Loader** e gravar em `main.default.p1_bronze`, acrescentando duas colunas de linhagem (de onde e quando a linha veio):
- `arquivo`: o caminho do arquivo de origem (`_metadata.file_path`);
- `ingerido_em`: o momento em que a linha foi ingerida (`current_timestamp()`, que devolve a data e hora atuais).

**Por quê:** o Auto Loader lê só os arquivos que ainda não leu, graças ao **checkpoint** (uma pasta onde ele anota o que já processou). Use `trigger(availableNow=True)`: processa tudo o que já chegou e para. Na vida real esse código roda num job a cada X minutos e pega só o que é novo.

O código inicial já guarda os dois caminhos em **variáveis** (nomes que guardam um valor): `origem` (a pasta dos arquivos) e `chk` (a pasta do checkpoint).

Como funciona esta tela: cada etapa tem células de código já começadas, o botão **Verificar** (confere se a etapa está certa), **Ver dica** e **Ver solução**. Use **Mais uma célula** para escrever um código à parte. Na solução, "Copiar solução para as células" **substitui todas** as suas células. O código que você escreve fica salvo em cada etapa.

O que esperar ao rodar: a célula não mostra os dados. Ela mostra só uma linha como `<pyspark.sql.streaming.query.StreamingQuery object; ... active=False>`. Isso **não é erro**: é o "recibo" do stream, e `active=False` quer dizer que ele já processou tudo e parou. Para ver a tabela, rode numa célula Python nova `display(spark.table("main.default.p1_bronze"))` e depois toque em **Verificar**.
## Código inicial
```python
# Traz as funções do PySpark com o apelido F.
from pyspark.sql import functions as F

# Variáveis: o texto à direita do = fica guardado no nome à esquerda.
origem = "/Volumes/main/default/raw/pedidos"
chk = "/Volumes/main/default/raw/_checkpoints/p1_bronze"

# complete: readStream com cloudFiles, as duas colunas de linhagem e o writeStream
```
## Dica
1. **Leitura:** comece com `spark.readStream.format("cloudFiles")` (cloudFiles é o Auto Loader). Acrescente `.option("cloudFiles.format", "json")` e `.option("cloudFiles.schemaLocation", chk + "/schema")`. O `+` entre textos junta os dois, formando um caminho dentro da pasta do checkpoint. Opcional: `.option("cloudFiles.inferColumnTypes", "true")` faz o Auto Loader adivinhar os tipos (número, texto) em vez de ler tudo como texto. Termine a leitura com `.load(origem)`. Repare que `origem` e `chk` vão **sem aspas**: são as variáveis, e não um texto.
2. **Colunas novas:** `.withColumn("nome", valor)` cria uma coluna. Use `F.col("_metadata.file_path")` e `F.current_timestamp()`.
3. **Escrita:** `.writeStream`, depois `.option("checkpointLocation", chk)`, `.option("mergeSchema", "true")` (deixa a tabela aceitar colunas novas, o que vai ser preciso na próxima etapa), `.trigger(availableNow=True)` e `.toTable("main.default.p1_bronze")`.
4. Envolva tudo em parênteses para poder quebrar em várias linhas.
## Solução
```python
# Traz as funções do PySpark com o apelido F.
from pyspark.sql import functions as F

# Variáveis com os caminhos: a pasta dos arquivos e a pasta do checkpoint.
origem = "/Volumes/main/default/raw/pedidos"
chk = "/Volumes/main/default/raw/_checkpoints/p1_bronze"

# Os parênteses de fora deixam escrever o comando em várias linhas.
# Cada linha que começa com ponto aplica um método ao resultado da linha anterior.
(spark.readStream.format("cloudFiles")           # leitura em stream com Auto Loader
    .option("cloudFiles.format", "json")         # os arquivos são JSON
    # onde guardar o schema descoberto; chk + "/schema" junta os dois textos
    .option("cloudFiles.schemaLocation", chk + "/schema")
    # tenta descobrir os tipos (número, texto...) em vez de ler tudo como texto
    .option("cloudFiles.inferColumnTypes", "true")
    .load(origem)                                # a pasta a ser lida
    # linhagem: caminho do arquivo de origem de cada linha
    .withColumn("arquivo", F.col("_metadata.file_path"))
    # linhagem: data e hora em que a linha foi carregada
    .withColumn("ingerido_em", F.current_timestamp())
  .writeStream                                   # daqui para baixo: como gravar
    .option("checkpointLocation", chk)           # onde anotar o que já foi lido
    .option("mergeSchema", "true")               # aceita colunas novas na tabela
    .trigger(availableNow=True)                  # processa o que existe e para
    .toTable("main.default.p1_bronze"))          # tabela de destino
```
## Na vida real
- O checkpoint é o que garante **exactly-once** (cada dado processado exatamente uma vez): apague-o e o próximo run relê tudo (e duplica).
- Bronze guarda o dado **como chegou**, mais linhagem. Correções vão para a silver.
- Em produção, o mesmo código costuma virar uma streaming table num pipeline Lakeflow.
## Verificação
```check
def check():
    assert spark.catalog.tableExists("main.default.p1_bronze"), "A tabela main.default.p1_bronze ainda não existe."
    b = spark.table("main.default.p1_bronze")
    for c in ("arquivo", "ingerido_em", "id_pedido", "valor_total"):
        assert c in b.columns, f"Falta a coluna {c} na bronze."
    esperado = spark.read.json("/Volumes/main/default/raw/pedidos").count()
    n = b.count()
    assert n == esperado, f"A bronze tem {n} linhas, mas os arquivos têm {esperado}. Duplicou ou faltou algo?"
    arqs = b.select("arquivo").distinct().count()
    return True, f"Bronze com {n} linhas de {arqs} arquivos e linhagem completa."
```

# @step id=p1-2 project=p1 title="Chegaram arquivos novos (e com coluna nova)"
## Objetivo
**O que fazer:** simular três dias de operação. Faça chegar **todos os arquivos pendentes** de pedidos e rode a ingestão da etapa anterior de novo, **sem duplicar nada**.

**Por quê:** é a situação real de todo dia: chegam arquivos novos, e às vezes um deles vem diferente. Um dos arquivos novos traz uma coluna que não existia antes (`cupom`). Observe o que o Auto Loader faz e garanta que a coluna entre na bronze.

Passo a passo:
1. Rode o código inicial. `lab.chegar_arquivo("pedidos", n=3)` é um utilitário **deste simulador**: coloca na pasta os próximos 3 arquivos da fila (`n=3` diz quantos). `dbutils.fs.ls(pasta)` lista os arquivos da pasta, e `display(...)` mostra o resultado em forma de tabela. Você vê uma linha por arquivo (caminho, nome, tamanho), agora indo até `pedidos_005.json`.
2. Rode o código da etapa anterior mais uma vez. Ele não está nesta tela: volte à etapa 1 (seu código ficou salvo lá) e rode a célula, ou copie o código, toque aqui em **Mais uma célula**, escolha Python, cole e rode. **Ele vai parar com um erro, e isso é esperado.** A mensagem começa com `[STREAM_FAILED]` e, no meio, traz `UNKNOWN_FIELD_EXCEPTION` (campo desconhecido) com o nome `[cupom]` (veja a dica).
3. Rode o mesmo código de novo. Agora tudo entra, inclusive a coluna `cupom`, e aparece de novo o "recibo" `StreamingQuery object`.
4. Volte a esta etapa e toque em **Verificar**.

Se você já fez o lab "Auto Loader com evolução de schema", o arquivo com `cupom` pode já estar na pasta desde a etapa 1. Nesse caso o erro do passo 2 não aparece, e tudo bem: basta rodar a ingestão uma vez.

Não apague o checkpoint: é ele que impede de ler duas vezes os arquivos antigos.
## Código inicial
```python
lab.chegar_arquivo("pedidos", n=3)
display(dbutils.fs.ls("/Volumes/main/default/raw/pedidos"))
```
## Dica
Com evolução de schema no modo padrão (`addNewColumns`), o stream **para** com o erro `UNKNOWN_FIELD_EXCEPTION` ao ver a coluna nova (a mensagem vem "embrulhada" em `[STREAM_FAILED]`, que quer dizer "o stream falhou"). Antes de parar, ele atualiza o schema salvo. Basta rodar de novo, que é o que a nova tentativa automática (*retry*) de um job faz sozinha.

Para não depender de clicar duas vezes, você pode pôr o código num **`try`/`except`**: o Python tenta o bloco do `try` e, se der erro, executa o bloco do `except`, onde dá para tentar de novo. É o que a solução faz.

Se o Verificar disser que ainda há arquivos para chegar, rode `lab.chegar_arquivo("pedidos", n=3)` de novo e repita a ingestão.
## Solução
```python
from pyspark.sql import functions as F
origem = "/Volumes/main/default/raw/pedidos"
chk = "/Volumes/main/default/raw/_checkpoints/p1_bronze"

# def cria uma função: um bloco de código com nome, que pode ser chamado várias vezes.
# ingerir() roda a mesma ingestão da etapa 1. As linhas de dentro ficam recuadas.
def ingerir():
    # return devolve o resultado da função (aqui, o stream iniciado).
    return (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", chk + "/schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(origem)
        .withColumn("arquivo", F.col("_metadata.file_path"))
        .withColumn("ingerido_em", F.current_timestamp())
      .writeStream
        .option("checkpointLocation", chk)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable("main.default.p1_bronze"))

# try: tenta rodar a ingestão.
try:
    ingerir()
# except: se deu erro, o erro fica guardado em e e este bloco roda.
except Exception as e:
    # str(e) transforma o erro em texto; [:120] pega só os 120 primeiros caracteres.
    print("Primeira tentativa parou (esperado com coluna nova):", str(e)[:120])
    # Segunda tentativa: agora o schema salvo já tem a coluna cupom.
    ingerir()
```
## Na vida real
- Por isso jobs de ingestão têm **retries**: a reexecução pega o schema novo.
- Se a coluna nova não pode quebrar nada, use `cloudFiles.schemaEvolutionMode = rescue`: ela vai para `_rescued_data`.
## Verificação
```check
def check():
    import os
    pend = lab.pendentes().get("pedidos", [])
    assert not pend, f"Ainda há {len(pend)} arquivo(s) de pedidos para chegar: use lab.chegar_arquivo('pedidos', n=3)."
    b = spark.table("main.default.p1_bronze")
    esperado = spark.read.json("/Volumes/main/default/raw/pedidos").count()
    n = b.count()
    assert n == esperado, f"A bronze tem {n} linhas e os arquivos somam {esperado}. Rode a ingestão de novo (sem apagar o checkpoint)."
    dup = b.groupBy("arquivo", "id_pedido").count().filter("count > 1").count()
    assert dup == 0, "Há linhas duplicadas do mesmo arquivo: o checkpoint foi apagado?"
    assert "cupom" in b.columns, "A coluna nova 'cupom' não entrou na bronze. Rode de novo depois do erro de schema."
    return True, f"Ingestão incremental certa: {n} linhas, sem duplicar, com a coluna cupom."
```

# @step id=p1-3 project=p1 title="Silver: tipos, limpeza e deduplicação"
## Objetivo
**O que fazer:** criar `main.default.p1_silver` a partir da bronze, com **um registro por `id_pedido`**:
- se o mesmo pedido veio em mais de um arquivo (uma correção, por exemplo), fique com o do **arquivo mais recente**. Os nomes dos arquivos são numerados (`pedidos_001.json`, `pedidos_002.json`...), então o mais recente é o de **maior** `arquivo` em ordem alfabética;
- `data_pedido` como **TIMESTAMP** (data e hora), `status` em maiúsculas e sem espaços nas pontas;
- descarte pedidos com `valor_total` nulo (vazio) ou menor ou igual a zero.

Mantenha as colunas `id_pedido`, `id_cliente`, `data_pedido`, `status`, `canal`, `valor_total`, `cupom`.

**Por quê:** a silver é a versão confiável do dado. Sem deduplicar, o mesmo pedido seria somado duas vezes no relatório.

O código inicial já tem a parte difícil, a numeração das versões de cada pedido:
- `WITH ranqueado AS (...)` é uma **CTE**: dá o nome `ranqueado` a uma consulta, para usá-la logo abaixo como se fosse uma tabela.
- `row_number() OVER (PARTITION BY id_pedido ORDER BY arquivo DESC)` numera as linhas de cada pedido (1, 2, 3...), recomeçando para cada `id_pedido`, do arquivo mais recente para o mais antigo. A versão mais recente recebe o número 1, guardado na coluna `rn`.

Você completa o SELECT final e o WHERE, trocando cada `...` do código inicial pelo que falta (os `...` não são SQL, só marcam o lugar).

Ao rodar, aparece só uma confirmação (um CTAS não exibe as linhas). Para olhar o resultado, rode numa célula SQL nova `SELECT * FROM main.default.p1_silver`. A coluna `cupom` fica vazia (NULL) nos pedidos dos arquivos antigos, que não tinham essa coluna: isso é normal.
## Código inicial
```sql
CREATE OR REPLACE TABLE main.default.p1_silver AS
WITH ranqueado AS (
  SELECT *,
         row_number() OVER (PARTITION BY id_pedido ORDER BY arquivo DESC) AS rn
  FROM main.default.p1_bronze
)
SELECT ...
FROM ranqueado
WHERE ...
```
## Dica
1. **SELECT:** liste as 7 colunas, separadas por vírgula. Converta com `CAST(data_pedido AS TIMESTAMP) AS data_pedido` e `CAST(valor_total AS DOUBLE) AS valor_total`. Para o status, `trim(status)` tira os espaços das pontas e `upper(...)` passa para maiúsculas: uma função dentro da outra, `upper(trim(status))`.
2. **WHERE:** junte as condições com `AND` ("e"): `rn = 1`, `valor_total IS NOT NULL` (não está vazio) e `valor_total > 0`.
3. Filtre o valor **junto com** o `rn = 1`, depois de numerar as versões. Se você filtrasse antes, uma correção com valor inválido seria descartada e a versão antiga do pedido "ressuscitaria".
## Solução
```sql
-- Cria (ou recria) a silver com o resultado da consulta.
CREATE OR REPLACE TABLE main.default.p1_silver AS
-- CTE: a consulta entre parênteses ganha o nome ranqueado.
WITH ranqueado AS (
  -- Todas as colunas da bronze, mais rn: a posição da linha entre as versões do pedido.
  -- PARTITION BY id_pedido: a contagem recomeça em cada pedido.
  -- ORDER BY arquivo DESC: do arquivo de maior nome (mais recente) para o menor.
  SELECT *,
         row_number() OVER (PARTITION BY id_pedido ORDER BY arquivo DESC) AS rn
  FROM main.default.p1_bronze
)
SELECT id_pedido,
       id_cliente,
       -- CAST(... AS TIMESTAMP): converte o texto da data em data e hora.
       CAST(data_pedido AS TIMESTAMP) AS data_pedido,
       -- trim tira espaços das pontas, upper passa para maiúsculas.
       upper(trim(status)) AS status,
       canal,
       -- CAST(... AS DOUBLE): número com casas decimais.
       CAST(valor_total AS DOUBLE) AS valor_total,
       cupom
FROM ranqueado
-- rn = 1: só a versão mais recente. As outras condições tiram valores inválidos.
WHERE rn = 1 AND valor_total IS NOT NULL AND valor_total > 0
```
## Na vida real
- Deduplicar "pela versão mais recente" é o padrão de quase toda silver. O critério (arquivo, timestamp de evento, número de sequência) é decisão de negócio: registre-o.
- Em cargas incrementais, a silver costuma ser atualizada com **MERGE** em vez de recriada (próxima etapa do projeto 3).
## Verificação
```check
def check():
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
    assert spark.catalog.tableExists("main.default.p1_silver"), "Crie main.default.p1_silver."
    s = spark.table("main.default.p1_silver")
    tipos = dict(s.dtypes)
    assert tipos.get("data_pedido") == "timestamp", f"data_pedido deveria ser timestamp (é {tipos.get('data_pedido')})."
    assert s.groupBy("id_pedido").count().filter("count > 1").count() == 0, "Ainda há id_pedido repetido."
    assert s.filter("valor_total IS NULL OR valor_total <= 0").count() == 0, "Ainda há valor_total nulo ou não positivo."
    assert s.filter("status <> upper(trim(status))").count() == 0, "status deveria estar em maiúsculas e sem espaços."
    b = spark.table("main.default.p1_bronze")
    w = Window.partitionBy("id_pedido").orderBy(F.col("arquivo").desc())
    esp = b.withColumn("rn", F.row_number().over(w)).filter("rn = 1 AND valor_total > 0").count()
    assert s.count() == esp, f"A silver tem {s.count()} pedidos; o esperado era {esp}. Confira a ordem do filtro e da deduplicação."
    return True, f"Silver com {esp} pedidos únicos, tipados e válidos."
```

# @step id=p1-4 project=p1 title="Dimensão de clientes e gold de receita"
## Objetivo
**O que fazer:**
1. Criar `main.default.p1_dim_clientes` a partir do CSV `/Volumes/main/default/raw/clientes` (o arquivo tem cabeçalho), com `id_cliente` como número inteiro.
2. Criar `main.default.p1_receita_uf_mes` com as colunas `uf`, `mes` (texto no formato `yyyy-MM`, por exemplo `2025-03`), `pedidos` (quantidade de pedidos) e `receita` (soma de `valor_total` arredondada em 2 casas), considerando só pedidos com status **PAGO** e **ENVIADO**.

**Por quê:** o pedido não diz a UF do cliente; ela está no cadastro. Uma **dimensão** é uma tabela que descreve "quem" ou "o quê" (aqui, os clientes) e é juntada (*join*) aos fatos (os pedidos) para dar contexto. A tabela final é a **gold**, pronta para o relatório.

Passo a passo:
1. Rode o código inicial: o `printSchema()` mostra as colunas e os tipos lidos, uma por linha (por exemplo, `|-- id_cliente: integer`), e você confere que `id_cliente` veio como inteiro.
2. Na mesma célula, acrescente a linha que grava `clientes` como a tabela `main.default.p1_dim_clientes` e rode de novo.
3. Toque em **Mais uma célula**, escolha **SQL** e escreva a gold. Ao rodar, aparece só uma confirmação; para ver o resultado, rode `SELECT * FROM main.default.p1_receita_uf_mes` noutra célula.
4. Toque em **Verificar**. Ele confere se a soma da receita da gold bate com a da silver.
## Código inicial
```python
# spark.read: leitura normal (não stream). Cada .option liga uma configuração.
clientes = (spark.read
    .option("header", True)       # a primeira linha tem os nomes das colunas
    .option("inferSchema", True)  # descobrir o tipo de cada coluna
    .csv("/Volumes/main/default/raw/clientes"))
# Mostra as colunas e seus tipos.
clientes.printSchema()
```
## Dica
1. **Dimensão:** grave `clientes` como tabela com `clientes.write.mode("overwrite").saveAsTable("main.default.p1_dim_clientes")`.
2. **Gold (em SQL):** é um CTAS. Comece com `CREATE OR REPLACE TABLE main.default.p1_receita_uf_mes AS` e, embaixo, `SELECT c.uf, ... AS mes, ... AS pedidos, ... AS receita` (os `...` são as expressões dos itens 3 e 4). Junte as tabelas com `FROM main.default.p1_silver p JOIN main.default.p1_dim_clientes c ON p.id_cliente = c.id_cliente`. As letras `p` e `c` são apelidos: `c.uf` quer dizer "a coluna uf da tabela c".
3. O mês sai de `date_format(p.data_pedido, 'yyyy-MM')`: o texto entre aspas é o molde (ano com 4 dígitos, hífen, mês com 2).
4. `count(*)` conta as linhas de cada grupo; `round(sum(p.valor_total), 2)` soma e arredonda.
5. Filtre com `WHERE p.status IN ('PAGO', 'ENVIADO')` (o `IN` quer dizer "é um destes") e agrupe com `GROUP BY` pela UF e pelo mês. No GROUP BY, repita a expressão inteira do mês, `date_format(p.data_pedido, 'yyyy-MM')`, e não o apelido `mes`: é o jeito que funciona em qualquer banco de dados.
6. A ordem das partes é: `CREATE ... AS`, `SELECT`, `FROM ... JOIN ... ON`, `WHERE`, `GROUP BY`.
## Solução
```python
# Lê o CSV de clientes com cabeçalho e tipos descobertos automaticamente.
clientes = (spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/Volumes/main/default/raw/clientes"))
# Grava como tabela, substituindo se já existir (mode overwrite).
clientes.write.mode("overwrite").saveAsTable("main.default.p1_dim_clientes")
```
```sql
-- Cria a gold: uma linha por UF e mês.
CREATE OR REPLACE TABLE main.default.p1_receita_uf_mes AS
SELECT c.uf,
       -- date_format: transforma a data em texto no molde ano-mês.
       date_format(p.data_pedido, 'yyyy-MM') AS mes,
       -- count(*): quantas linhas (pedidos) há no grupo.
       count(*) AS pedidos,
       -- sum soma os valores do grupo, round(..., 2) arredonda em 2 casas.
       round(sum(p.valor_total), 2) AS receita
-- p e c são apelidos curtos para as duas tabelas.
FROM main.default.p1_silver p
-- JOIN ... ON: junta cada pedido ao seu cliente pelo id_cliente.
JOIN main.default.p1_dim_clientes c ON p.id_cliente = c.id_cliente
-- IN: o status é um destes valores.
WHERE p.status IN ('PAGO', 'ENVIADO')
-- GROUP BY: um grupo por UF e mês. A expressão do mês é repetida aqui,
-- um jeito que funciona em qualquer banco de dados.
GROUP BY c.uf, date_format(p.data_pedido, 'yyyy-MM')
```
## Na vida real
- Gold é feita para quem consome: nomes claros, granularidade definida (aqui: UF por mês) e números que batem com a fonte.
- Antes de entregar, sempre **reconcilie**: a soma da gold tem de bater com a silver filtrada.
## Verificação
```check
def check():
    assert spark.catalog.tableExists("main.default.p1_dim_clientes"), "Crie main.default.p1_dim_clientes."
    d = spark.table("main.default.p1_dim_clientes")
    assert dict(d.dtypes).get("id_cliente") in ("int", "bigint"), "id_cliente da dimensão deveria ser inteiro (use inferSchema ou um schema explícito)."
    assert spark.catalog.tableExists("main.default.p1_receita_uf_mes"), "Crie main.default.p1_receita_uf_mes."
    g = spark.table("main.default.p1_receita_uf_mes")
    for c in ("uf", "mes", "pedidos", "receita"):
        assert c in g.columns, f"Falta a coluna {c} na gold."
    tot = g.agg({"receita": "sum"}).first()[0] or 0
    esp = spark.sql("""SELECT sum(p.valor_total) FROM main.default.p1_silver p JOIN main.default.p1_dim_clientes c USING (id_cliente)
                       WHERE p.status IN ('PAGO','ENVIADO')""").first()[0] or 0
    assert abs(tot - esp) < 0.05 * max(g.count(), 1), f"A receita total da gold ({tot:.2f}) não bate com a silver ({esp:.2f})."
    assert g.filter("mes NOT RLIKE '^[0-9]{4}-[0-9]{2}$'").count() == 0, "mes deveria estar no formato yyyy-MM."
    return True, f"Gold reconciliada: {g.count()} linhas, receita {tot:.2f}."
```

# @step id=p1-5 project=p1 title="Qualidade e documentação"
## Objetivo
**O que fazer:** proteger e documentar a silver.
1. Adicione a constraint **`valor_positivo`**, que impede `valor_total <= 0`. Uma **constraint** (restrição) é uma regra presa à tabela: o Delta recusa qualquer gravação que a desobedeça.
2. Adicione um **comentário na tabela** explicando o que ela contém.
3. Teste: tente inserir um pedido com valor negativo e veja o erro.

**Por quê:** a limpeza da etapa 3 só vale para quem roda aquele código. A constraint protege a tabela contra qualquer um que escreva nela. O comentário ajuda quem chega depois a entender e confiar no dado.

Escreva os passos 1 e 2 na célula inicial, no lugar dos comentários, separados por `;`, e rode (só aparece uma confirmação). Escreva o teste do passo 3 numa célula SQL nova (**Mais uma célula**).

O erro no passo 3 é o resultado esperado: ele mostra a constraint funcionando. A mensagem começa com `[DELTA_VIOLATE_CONSTRAINT_WITH_VALUES]` (o dado viola a constraint) e mostra o valor recusado, `valor_total : -5.0`. Nada é gravado.
## Código inicial
```sql
-- ALTER TABLE ... ADD CONSTRAINT ...
-- COMMENT ON TABLE ... IS '...'
```
## Dica
1. A forma é `ALTER TABLE tabela ADD CONSTRAINT nome CHECK (condição)`. A condição descreve o que é **permitido** (aqui, valor maior que zero).
2. Antes de aceitar a constraint, o Delta confere as linhas que já existem. Se alguma desobedecer, o comando falha (a etapa 3 já tirou essas linhas).
3. O comentário: `COMMENT ON TABLE tabela IS 'texto'`.
4. Para testar, faça um `INSERT INTO tabela (colunas) VALUES (valores)` com `valor_total` negativo. Entre os primeiros parênteses vai a lista de colunas que você vai preencher; depois de VALUES, os valores na mesma ordem (texto entre aspas simples). As colunas que ficarem de fora recebem NULL.
## Solução
```sql
-- CHECK (valor_total > 0): toda linha gravada precisa ter valor maior que zero.
ALTER TABLE main.default.p1_silver ADD CONSTRAINT valor_positivo CHECK (valor_total > 0);
-- Comentário da tabela, que aparece no Catálogo.
COMMENT ON TABLE main.default.p1_silver IS 'Pedidos únicos e válidos (um por id_pedido, versão mais recente). Fonte: p1_bronze.';
```
```sql
-- Teste: este INSERT deve FALHAR com DELTA_VIOLATE_CONSTRAINT_WITH_VALUES.
-- Entre parênteses, primeiro a lista de colunas e, depois de VALUES, os valores na mesma ordem.
INSERT INTO main.default.p1_silver (id_pedido, id_cliente, data_pedido, status, canal, valor_total)
VALUES (999999, 1, current_timestamp(), 'PAGO', 'loja', -5.0)
```
## Na vida real
- Constraints de tabela barram o dado ruim **na escrita**, para qualquer um que escreva (notebook, job, outro time).
- Em pipelines Lakeflow, o equivalente com métricas é `EXPECT ... ON VIOLATION DROP ROW / FAIL UPDATE`.
- Comentários aparecem no Catálogo e no assistente; tabelas sem documentação viram "dado que ninguém confia".
## Verificação
```check
def check():
    m = spark.cat.tables.get("main.default.p1_silver")
    assert m is not None, "Crie a silver na etapa anterior."
    cs = {k.lower(): str(v) for k, v in (m.constraints or {}).items()}
    assert "valor_positivo" in cs, "Não achei a constraint valor_positivo na silver."
    assert "valor_total" in cs["valor_positivo"], "A constraint valor_positivo deveria testar valor_total."
    assert (m.comment or "").strip(), "Falta o comentário da tabela (COMMENT ON TABLE ...)."
    assert spark.table("main.default.p1_silver").filter("valor_total <= 0").count() == 0, "Há linha inválida na silver."
    return True, "Silver protegida por constraint e documentada."
```

# @step id=p1-6 project=p1 title="Colocar para rodar sozinho: o job"
## Objetivo
**O que fazer:** transformar as etapas em um **job**: uma sequência de tarefas que roda sozinha, em ordem e num horário marcado.

**Por quê:** ninguém roda célula por célula todo dia. O job executa bronze, silver e gold na ordem certa, tenta de novo quando algo falha por um motivo passageiro e dispara no horário combinado.

Esta etapa não tem código: tudo é feito nas telas do **Laboratório**. Volte aqui no fim só para tocar em **Verificar**.

Passo a passo:
1. Em **Laboratório → Notebook**, toque no botão de opções do notebook (os três pontinhos no alto) e em **Novo notebook**. Crie assim três notebooks: `p1_bronze`, `p1_silver` e `p1_gold`.
2. Copie para eles o código das etapas 2, 3 e 4, respectivamente (pode ser o código das soluções). Cada célula de notebook tem um seletor de linguagem (Python ou SQL): no `p1_silver`, troque a célula para **SQL**; no `p1_gold`, use uma célula Python para a dimensão e outra, em SQL, para a gold (crie a segunda com **+ Código**).
3. Em **Laboratório → Jobs**, toque em **Criar job** e dê o nome **p1_vendas**.
4. Toque em **Adicionar tarefa**. Na tela da tarefa: em `task_key` dê um nome (por exemplo `bronze`), em **Tipo** deixe Notebook e, em **Notebook**, escolha `p1_bronze`. Toque em **Salvar**. Repita para `silver` (notebook `p1_silver`) e `gold` (notebook `p1_gold`).
5. Encadeie: abra a tarefa `silver` e, em **Depende de**, marque `bronze`; abra a `gold` e marque `silver`.
6. Na tarefa `bronze`, coloque **1** em "Tentativas extras (max_retries)" (*retry*).
7. Em **Gatilho**, escolha "Agendado (cron)". O campo da expressão já vem com `0 0 6 * * ?` (todo dia às 6h; veja a dica) e o fuso `America/Sao_Paulo`. Pode deixar assim.
8. Toque em **Executar agora**. A execução aparece em **Execuções**, no fim da tela; toque nela e acompanhe até o estado ficar SUCCESS (sucesso).
## Dica
- "Depende de" fica dentro da tela de cada tarefa: marque a tarefa anterior.
- O agendamento usa uma expressão **cron** (formato Quartz), com campos separados por espaço: segundo, minuto, hora, dia do mês, mês e dia da semana. `0 0 6 * * ?` quer dizer "às 6h00min00s, todo dia, todo mês". O `*` significa "qualquer valor" e o `?` significa "não especificado" (porque o dia do mês já foi definido).
- Se uma tarefa falhar, abra a execução para ler o erro, corrija o notebook e use **Reparar execução**.
## Na vida real
- Retry na ingestão cobre falhas transitórias e a parada de schema evolution que você viu.
- Em produção o job roda com um **service principal** (uma identidade de máquina, não de pessoa) e é implantado por **bundle** (projeto 3).
## Verificação
```checkjs
p1-6
```

# @project id=p2 level="Pleno" hours=1.5 title="Governança de um domínio de dados com Unity Catalog"
## Contexto
A empresa vai abrir os dados de clientes para três públicos: o time de **analistas** (ana), os **engenheiros** (joao) e um **service principal** de ETL (uma identidade de máquina que roda os processos de carga). A LGPD exige que e-mail seja tratado como dado pessoal protegido, e cada analista regional só pode ver clientes de São Paulo.

Esse é o trabalho de "data platform" que diferencia um pleno: organizar catálogo e schemas por **domínio** (assunto do negócio), aplicar mínimo privilégio (cada um recebe só o acesso que precisa) e proteger dados sensíveis sem duplicar tabelas.
## Você vai praticar
- Schemas por domínio, ownership (quem é dono) e comentários
- GRANT com mínimo privilégio, por grupo
- Views para expor só o necessário
- Row filters (filtro de linhas) e column masks (máscara de coluna)

# @step id=p2-1 project=p2 title="Um schema para o domínio de clientes"
## Objetivo
**O que fazer:** criar o schema **`main.clientes`**, com um comentário, e dentro dele a tabela gerenciada **`main.clientes.cadastro`** a partir do CSV `/Volumes/main/default/raw/clientes` (com cabeçalho e tipos inferidos).

**Por quê:** no Unity Catalog, os nomes têm três partes, `catálogo.schema.tabela`. Um **schema** é como uma pasta dentro do catálogo. Criar um schema só para clientes deixa dar acesso, documentar e achar o dono de tudo que é desse assunto num lugar só. Uma tabela **gerenciada** é aquela em que o Unity Catalog cuida também dos arquivos; é o padrão quando você não informa um local.
## Código inicial
```sql
CREATE SCHEMA IF NOT EXISTS main.clientes COMMENT '...';
```
## Dica
1. Troque `'...'` por uma frase que explique o schema. `IF NOT EXISTS` evita erro se o schema já existir.
2. Depois do `;`, escreva um CTAS: `CREATE OR REPLACE TABLE main.clientes.cadastro AS SELECT * FROM read_files(...)`.
3. Dentro de `read_files`, passe o caminho e as opções com `=>`: `format => 'csv'`, `header => true` e `inferSchema => true`.

Se preferir Python, `spark.read` com as mesmas opções e `.write.saveAsTable(...)` também resolve.

Os dois comandos podem ficar na mesma célula. Ao rodar, aparece só uma confirmação. Para conferir, rode numa célula nova `SELECT * FROM main.clientes.cadastro` (40 clientes) ou abra **Laboratório → Catálogo** e procure o schema `clientes` dentro de `main`. Depois toque em **Verificar**.
## Solução
```sql
-- Cria o schema clientes dentro do catálogo main, com uma descrição.
-- IF NOT EXISTS: não dá erro se ele já existir.
CREATE SCHEMA IF NOT EXISTS main.clientes COMMENT 'Domínio de clientes: cadastro e visões para consumo';
-- CTAS: cria a tabela com o conteúdo do CSV.
-- read_files: o sinal => dá valor a cada opção.
-- header => true: a primeira linha tem os nomes das colunas.
-- inferSchema => true: descobre o tipo de cada coluna.
CREATE OR REPLACE TABLE main.clientes.cadastro AS
SELECT * FROM read_files('/Volumes/main/default/raw/clientes', format => 'csv', header => true, inferSchema => true);
```
## Na vida real
- Organizar por **domínio** (vendas, clientes, financeiro) facilita dar acesso por schema e achar dono para cada dado.
- Ambientes costumam virar **catálogos** (dev, prod), e domínios viram **schemas**.
## Verificação
```check
def check():
    assert "clientes" in [r[0] for r in spark.sql("SHOW SCHEMAS IN main").collect()], "O schema main.clientes não existe."
    assert spark.catalog.tableExists("main.clientes.cadastro"), "Crie a tabela main.clientes.cadastro."
    n = spark.table("main.clientes.cadastro").count()
    assert n == 40, f"Esperava 40 clientes, encontrei {n}."
    return True, "Domínio criado com 40 clientes."
```

# @step id=p2-2 project=p2 title="Visão sem dado pessoal para os analistas"
## Objetivo
**O que fazer:** criar a view **`main.clientes.publico`** com as colunas `id_cliente`, `cidade`, `uf` e `segmento`, e dar ao grupo **analistas** acesso **só a essa view** (não à tabela `cadastro`). Depois testar como a ana.

**Por quê:** os analistas não precisam de nome nem de e-mail. Uma **view** é uma consulta salva com nome: ela não guarda cópia dos dados, só mostra o recorte definido no SELECT. Assim, você expõe só o necessário sem duplicar tabela.

Passo a passo:
1. Escreva a view e os GRANTs numa célula SQL (use **Mais uma célula**) e rode.
2. Rode o código inicial: ele troca o usuário para a ana, lê a view e volta para o seu usuário (no simulador, **você é o igor**, administrador). Esperado: as mensagens "Agora executando como ana" e "como igor" e uma tabela com 5 clientes e só as 4 colunas da view. Se aparecer `[INSUFFICIENT_PERMISSIONS]`, falta algum GRANT.
3. Toque em **Verificar**. Ele também confere que a ana **não** consegue ler a tabela `cadastro`.
## Código inicial
```python
# lab.como("ana"): utilitário do simulador que troca o usuário atual para a ana.
lab.como("ana")
# try/finally: tenta ler a view e, dando certo ou errado, volta para o igor.
try:
    display(spark.table("main.clientes.publico").limit(5))
finally:
    lab.como("igor")
```
## Dica
1. A view: `CREATE OR REPLACE VIEW nome AS SELECT colunas FROM tabela`.
2. São três GRANTs: `USE CATALOG` no catálogo `main`, `USE SCHEMA` no schema `main.clientes` e `SELECT` na view (`ON VIEW ...`).
3. Não dê `SELECT` na tabela `cadastro`. Quem lê a view não precisa disso: a view consulta a tabela com as permissões do **dono** da view (você).
## Solução
```sql
-- View: consulta salva que mostra só as colunas sem dado pessoal.
CREATE OR REPLACE VIEW main.clientes.publico AS
SELECT id_cliente, cidade, uf, segmento FROM main.clientes.cadastro;
-- Deixa o grupo analistas "entrar" no catálogo e no schema.
GRANT USE CATALOG ON CATALOG main TO analistas;
GRANT USE SCHEMA ON SCHEMA main.clientes TO analistas;
-- Deixa ler só a view (e não a tabela cadastro).
GRANT SELECT ON VIEW main.clientes.publico TO analistas;
```
## Na vida real
- Views são a forma mais simples de expor um recorte sem copiar dado.
- Nunca dê `SELECT` no schema inteiro "para facilitar": ele vale também para tabelas criadas depois.
## Verificação
```check
def check():
    assert spark.catalog.tableExists("main.clientes.publico"), "Crie a view main.clientes.publico."
    cols = [c.lower() for c in spark.table("main.clientes.publico").columns]
    assert "email" not in cols and "nome" not in cols, "A view ainda expõe dado pessoal (nome ou e-mail)."
    spark.set_user("ana@estudo.dev")
    try:
        try:
            n = spark.table("main.clientes.publico").count()
        except Exception as e:
            return False, f"A ana não consegue ler a view: {str(e)[:150]}"
        try:
            spark.table("main.clientes.cadastro").count()
            return False, "A ana consegue ler a tabela cadastro inteira: tire esse acesso."
        except Exception:
            pass
    finally:
        spark.set_user("igor@estudo.dev")
    return True, f"Analistas leem {n} clientes pela view, sem acesso ao cadastro."
```

# @step id=p2-3 project=p2 title="Filtro por região e máscara de e-mail"
## Objetivo
**O que fazer:** os engenheiros (joao) precisam da tabela `cadastro` inteira, mas com duas proteções:
- quem **não** é do grupo `admins` vê só clientes de **SP** (row filter, filtro de linhas);
- quem não é `admins` vê o e-mail mascarado: três asteriscos no lugar do nome, seguidos de @ e do domínio, como `***@exemplo.com` (column mask, máscara de coluna).

Dê `SELECT` em `main.clientes.cadastro` ao grupo `engenheiros` (além de `USE CATALOG` e `USE SCHEMA`) e teste com `lab.como("joao")`, como na etapa anterior.

**Por quê:** a regra fica presa na própria tabela, então vale para qualquer pessoa e ferramenta que a consulte, sem precisar de cópias.

Como funciona:
- Os dois recursos usam uma **função SQL**: um pequeno programa com nome, que recebe valores (os **parâmetros**, entre parênteses) e devolve um resultado com `RETURN`.
- O row filter chama a função para cada linha: se ela devolver verdadeiro, a linha aparece.
- A column mask chama a função para cada e-mail e mostra o que ela devolver.
- `is_account_group_member('admins')` devolve verdadeiro se quem consulta é do grupo `admins`.
- Aqui as funções não têm `RETURNS tipo` (que diz o tipo do resultado), como no lab de row filter. Ele é opcional: sem ele, o SQL descobre o tipo pela expressão depois do `RETURN`.

Passo a passo:
1. Complete as duas funções, trocando cada `...` (veja a dica).
2. Na mesma célula, depois das funções, escreva os dois `ALTER TABLE` que ligam filtro e máscara e os três GRANTs. Separe os comandos com `;` e rode.
3. Toque em **Mais uma célula**, escolha Python e digite o teste abaixo (as linhas recuadas começam com 4 espaços). Rode.
4. Toque em **Verificar**.

```python norun
lab.como("joao")
try:
    display(spark.table("main.clientes.cadastro").limit(10))
finally:
    lab.como("igor")
```

Resultado esperado: como admin (igor, que é você), você vê os 40 clientes com e-mail completo; o joao vê só os de SP (8 clientes), com e-mail no formato `***@exemplo.com`.
## Código inicial
```sql
CREATE OR REPLACE FUNCTION main.clientes.filtro_uf(uf STRING)
RETURN ...;

CREATE OR REPLACE FUNCTION main.clientes.mascara_email(email STRING)
RETURN ...;
```
## Dica
1. **Filtro:** a linha aparece se a pessoa for admin **ou** (`OR`) se `uf = 'SP'`.
2. **Máscara:** `CASE WHEN condição THEN valor_se_sim ELSE valor_se_não END` escolhe entre dois valores. Para montar o `***@dominio`:
   - `split(email, '@')` corta o e-mail no `@` e devolve uma lista com as duas partes;
   - `[1]` pega a segunda parte (a contagem começa em 0), ou seja, o domínio;
   - `concat('***@', ...)` junta os textos.
3. **Aplicar:** `ALTER TABLE tabela SET ROW FILTER função ON (uf)` e `ALTER TABLE tabela ALTER COLUMN email SET MASK função`.
4. **Acesso:** os três GRANTs para o grupo `engenheiros`, como na etapa anterior, mas com `SELECT ON TABLE`.
## Solução
```sql
-- Filtro: verdadeiro (mostra a linha) se quem consulta é admin OU se a uf é SP.
CREATE OR REPLACE FUNCTION main.clientes.filtro_uf(uf STRING)
RETURN is_account_group_member('admins') OR uf = 'SP';

-- Máscara: admin vê o email real. Os demais veem *** seguido de @ e do domínio.
-- split(email, '@')[1]: corta no @ e pega a segunda parte (a contagem começa em 0).
CREATE OR REPLACE FUNCTION main.clientes.mascara_email(email STRING)
RETURN CASE WHEN is_account_group_member('admins') THEN email
            ELSE concat('***@', split(email, '@')[1]) END;

-- Liga o filtro na tabela. ON (uf): a coluna uf de cada linha vai para a função.
ALTER TABLE main.clientes.cadastro SET ROW FILTER main.clientes.filtro_uf ON (uf);
-- Liga a máscara na coluna email.
ALTER TABLE main.clientes.cadastro ALTER COLUMN email SET MASK main.clientes.mascara_email;

-- Acesso de leitura à tabela para o grupo engenheiros.
GRANT USE CATALOG ON CATALOG main TO engenheiros;
GRANT USE SCHEMA ON SCHEMA main.clientes TO engenheiros;
GRANT SELECT ON TABLE main.clientes.cadastro TO engenheiros;
```
## Na vida real
- Filtro e máscara ficam **na tabela**: valem para notebook, SQL warehouse, BI e qualquer ferramenta.
- Em escala, o mesmo é feito com **ABAC**: políticas por tag (`pii`, `regiao`) em vez de função por tabela.
## Verificação
```check
def check():
    spark.set_user("joao@estudo.dev")
    try:
        try:
            df = spark.table("main.clientes.cadastro")
            rows = df.select("uf", "email").collect()
        except Exception as e:
            return False, f"O joao não consegue ler o cadastro: {str(e)[:150]}"
    finally:
        spark.set_user("igor@estudo.dev")
    assert rows, "O joao não vê nenhuma linha: o filtro deveria deixar SP."
    assert all(r[0] == "SP" for r in rows), "O joao vê clientes fora de SP: confira o row filter."
    assert all(str(r[1]).startswith("***@") for r in rows), "O joao vê e-mails sem máscara."
    total = spark.table("main.clientes.cadastro").count()
    assert total == 40, f"Como admin você deveria ver os 40 clientes (vê {total})."
    return True, f"joao vê {len(rows)} clientes de SP com e-mail mascarado; admin vê os 40."
```

# @project id=p3 level="Pleno" hours=1.5 title="Operação: incidentes, MERGE incremental e desempenho"
## Contexto
O pipeline do projeto 1 está em produção. Agora aparecem os problemas do dia a dia: alguém rodou um UPDATE errado, a silver precisa ser atualizada sem recriar a tabela, uma consulta está lenta e um notebook herdado não roda.

Saber resolver isso com calma é o que mais pesa em entrevista técnica e no plantão.

Este projeto usa as tabelas do projeto 1 (`p1_bronze` e `p1_silver`). Faça o projeto 1 antes.
## Você vai praticar
- Time travel (voltar a uma versão antiga) e RESTORE depois de um incidente
- MERGE incremental (upsert: atualiza o que existe e insere o que é novo) na silver
- Liquid clustering e OPTIMIZE
- Ler um erro do Spark e corrigir

# @step id=p3-1 project=p3 title="Incidente: alguém zerou os valores"
## Objetivo
**O que fazer:** rode a célula de "incidente" abaixo. Ela simula um UPDATE errado em `main.default.p1_silver` (precisa do projeto 1). Descubra pelo histórico da tabela qual versão estava boa e **restaure** a tabela para ela.

**Por quê:** toda tabela Delta guarda um histórico. Cada comando que altera a tabela cria uma **versão** nova, numerada a partir de 0. O `DESCRIBE HISTORY` lista as versões: a coluna `version` tem o número e a `operation` diz o que foi feito. O `RESTORE` volta a tabela a uma versão anterior.

Passo a passo:
1. Rode a primeira célula (o incidente). Ela remove a constraint da etapa 5 do projeto 1 (senão o UPDATE seria barrado) e zera o valor dos pedidos do canal site.
2. Rode a segunda célula. O histórico vem **da versão mais nova (em cima) para a mais antiga (embaixo)**, e tem muitas colunas: olhe só `version` e `operation`. Procure a linha com `operation` = `UPDATE` (deve ser a primeira, a de cima). O número da versão depende de quantas vezes você mexeu na silver no projeto 1, então não se assuste se for, por exemplo, 5.
3. Restaure a versão **imediatamente anterior** a esse UPDATE, numa célula SQL nova (**Mais uma célula**). Depois toque em **Verificar**.

Rode a célula do incidente **uma vez só**. Se rodar de novo depois do RESTORE, ela zera os valores outra vez e você precisa restaurar de novo, usando o UPDATE mais recente (o mais de cima).
## Código inicial
```sql
-- incidente simulado: NÃO faça isso em produção
ALTER TABLE main.default.p1_silver DROP CONSTRAINT IF EXISTS valor_positivo;
UPDATE main.default.p1_silver SET valor_total = 0 WHERE canal = 'site'
```
```sql
DESCRIBE HISTORY main.default.p1_silver
```
## Dica
1. Anote o número da versão do UPDATE. A versão boa é esse número menos 1.
2. Se quiser conferir antes, `SELECT * FROM main.default.p1_silver VERSION AS OF n` mostra a tabela como ela era na versão `n`, sem alterar nada.
3. Restaure com `RESTORE TABLE main.default.p1_silver TO VERSION AS OF n`.

A solução faz isso em Python, achando o número da versão automaticamente. Em SQL, basta escrever o número que você anotou.
## Solução
```python
# Lê o histórico como uma lista de linhas (collect traz o resultado para o Python).
hist = spark.sql("DESCRIBE HISTORY main.default.p1_silver").collect()
# Monta a lista com o número (r.version) de cada linha cuja operação é UPDATE.
# [r.version for r in hist if ...] percorre cada linha r do histórico e guarda as que passam no if.
# O [0] no fim pega o primeiro item dessa lista (a contagem começa em 0).
v_update = [r.version for r in hist if r.operation == "UPDATE"][0]
# f"...{...}": texto com um valor encaixado. {v_update - 1} vira o número da versão anterior.
spark.sql(f"RESTORE TABLE main.default.p1_silver TO VERSION AS OF {v_update - 1}")
# Mostra as 3 versões mais recentes do histórico: a primeira agora é o RESTORE.
display(spark.sql("DESCRIBE HISTORY main.default.p1_silver").limit(3))
```
## Na vida real
- RESTORE também vira uma versão nova: dá para desfazer o desfazer.
- O VACUUM apaga arquivos antigos depois do período de retenção (7 dias por padrão): passou disso, não há time travel.
## Verificação
```check
def check():
    m = spark.cat.tables.get("main.default.p1_silver")
    assert m is not None, "Faça o projeto 1 primeiro (precisa da p1_silver)."
    ops = [v["operation"] for v in m.versions]
    assert "UPDATE" in ops, "Rode a célula do incidente primeiro."
    assert ops[-1] == "RESTORE", "A última operação da tabela deveria ser o RESTORE."
    z = spark.table("main.default.p1_silver").filter("valor_total = 0").count()
    assert z == 0, f"Ainda há {z} pedidos com valor zero: restaurou a versão certa?"
    return True, "Tabela recuperada pela história do Delta."
```

# @step id=p3-2 project=p3 title="Upsert incremental com MERGE"
## Objetivo
**O que fazer:** escrever um **MERGE** que leve para `main.default.p1_silver` as correções vindas da bronze:
- pedido que já existe na silver: atualiza `status` e `valor_total`;
- pedido novo: insere;
- use só a versão mais recente de cada pedido e só valores positivos.

**Por quê:** recriar a silver inteira a cada execução fica lento quando a tabela cresce. O `MERGE` compara uma origem com a tabela de destino e, para cada linha, decide se atualiza (quando já existe) ou insere (quando é nova). Isso se chama **upsert** (*update* + *insert*).

Para testar, rode o código inicial: ele grava na bronze uma correção do pedido 1001, que mudou para ENVIADO com valor 99.9, vinda de um arquivo chamado `zz_correcao_manual.json`. Como esse nome vem por último em ordem alfabética, ele conta como o arquivo mais recente. Ao rodar, aparece um resumo com 1 linha inserida.

Depois escreva o MERGE numa célula SQL nova (**Mais uma célula**) e rode. O MERGE mostra um resumo com quantas linhas foram atualizadas (`num_updated_rows`) e inseridas (`num_inserted_rows`). Por fim, toque em **Verificar**.

Por que a origem precisa ter as mesmas 7 colunas da silver (`id_pedido`, `id_cliente`, `data_pedido`, `status`, `canal`, `valor_total`, `cupom`): o `INSERT *` usado para pedidos novos copia as colunas da origem para as colunas de **mesmo nome** no destino. Se faltasse uma, o MERGE daria erro.
## Código inicial
```sql
INSERT INTO main.default.p1_bronze (id_pedido, id_cliente, data_pedido, status, canal, valor_total, arquivo, ingerido_em)
VALUES (1001, 16, '2025-03-01T08:40:00', 'ENVIADO', 'loja', 99.9, 'zz_correcao_manual.json', current_timestamp())
```
## Dica
1. O esqueleto é `MERGE INTO destino AS t USING (origem) AS s ON t.id_pedido = s.id_pedido`. `t` e `s` são apelidos para destino e origem.
2. A origem é a mesma consulta da etapa 3 do projeto 1 (silver): o `row_number()` para numerar as versões, os mesmos `CAST`, e o filtro `rn = 1 AND valor_total > 0`. Escreva-a como **subconsulta** (uma consulta entre parênteses usada como tabela).
3. Depois do `ON`: `WHEN MATCHED THEN UPDATE SET t.status = s.status, t.valor_total = s.valor_total` (pedido já existe) e `WHEN NOT MATCHED THEN INSERT *` (pedido novo).
## Solução
```sql
-- MERGE INTO destino AS t: a silver, com o apelido t.
MERGE INTO main.default.p1_silver AS t
-- USING (...) AS s: a origem, com o apelido s. É a mesma limpeza da silver.
USING (
  -- As mesmas conversões da etapa de silver.
  SELECT id_pedido, id_cliente, CAST(data_pedido AS TIMESTAMP) AS data_pedido,
         upper(trim(status)) AS status, canal, CAST(valor_total AS DOUBLE) AS valor_total, cupom
  -- Subconsulta que numera as versões de cada pedido (rn = 1 é a mais recente).
  FROM (SELECT *, row_number() OVER (PARTITION BY id_pedido ORDER BY arquivo DESC) AS rn
        FROM main.default.p1_bronze)
  -- Só a versão mais recente e com valor positivo.
  WHERE rn = 1 AND valor_total > 0
) AS s
-- ON: como reconhecer o mesmo pedido nos dois lados.
ON t.id_pedido = s.id_pedido
-- Pedido já existe: atualiza status e valor.
WHEN MATCHED THEN UPDATE SET t.status = s.status, t.valor_total = s.valor_total
-- Pedido novo: INSERT * insere todas as colunas da origem com os mesmos nomes.
WHEN NOT MATCHED THEN INSERT *
```
## Na vida real
- MERGE é o coração das cargas incrementais e de CDC (captura de mudanças da origem). Sem deduplicar a origem, ele falha com "multiple source rows matched" (várias linhas da origem casaram com a mesma do destino).
- Em produção esse MERGE costuma rodar dentro de `foreachBatch` de um stream, processando só o que chegou.
## Verificação
```check
def check():
    s = spark.table("main.default.p1_silver")
    r = s.filter("id_pedido = 1001").collect()
    assert r, "O pedido 1001 não está na silver."
    assert r[0]["status"] == "ENVIADO" and abs(r[0]["valor_total"] - 99.9) < 0.001, "O pedido 1001 não recebeu a correção (ENVIADO, 99.9). Rodou a célula inicial e o MERGE?"
    assert s.groupBy("id_pedido").count().filter("count > 1").count() == 0, "O MERGE duplicou pedidos."
    ops = [v["operation"] for v in spark.cat.tables["main.default.p1_silver"].versions]
    assert "MERGE" in ops, "A silver deveria ter sido atualizada por MERGE."
    return True, "Upsert incremental aplicado, sem duplicar."
```

# @step id=p3-3 project=p3 title="Consulta lenta: liquid clustering"
## Objetivo
**O que fazer:** criar `main.default.p3_trips` como cópia de `samples.nyctaxi.trips` (corridas de táxi) com **liquid clustering** pela coluna `pickup_zip` (CEP de embarque), rodar **OPTIMIZE** e conferir o resultado com `DESCRIBE DETAIL`.

**Por quê:** os analistas filtram corridas por `pickup_zip` o tempo todo. Uma tabela grande é guardada em muitos arquivos; se as linhas com o mesmo CEP ficam juntas, a consulta lê só os arquivos que interessam.
- **Liquid clustering** (`CLUSTER BY`): diz ao Delta por qual coluna agrupar as linhas nos arquivos.
- **OPTIMIZE**: reorganiza os arquivos de acordo com essa coluna.
- **DESCRIBE DETAIL**: mostra informações da tabela, como formato, número de arquivos e a coluna `clusteringColumns` (as colunas de clustering).
## Código inicial
```sql
CREATE OR REPLACE TABLE main.default.p3_trips
CLUSTER BY (...)
AS SELECT * FROM samples.nyctaxi.trips
```
## Dica
1. Troque `...` pelo nome da coluna e termine o comando com `;`.
2. Na linha seguinte: `OPTIMIZE main.default.p3_trips;`.
3. Por fim, `DESCRIBE DETAIL main.default.p3_trips`. Tudo na mesma célula; os `;` separam um comando do outro (o último não precisa).
4. Ao rodar, aparece só o resultado do último comando: uma linha com muitas colunas sobre a tabela. Role para o lado até `clusteringColumns` e confira `[pickup_zip]`. Se quiser ver o que o OPTIMIZE fez, rode-o sozinho: ele mostra uma linha com a coluna `metrics` (números de arquivos adicionados e removidos).
## Solução
```sql
-- CTAS com liquid clustering: copia a tabela e agrupa os dados por pickup_zip.
CREATE OR REPLACE TABLE main.default.p3_trips
CLUSTER BY (pickup_zip)
AS SELECT * FROM samples.nyctaxi.trips;
-- Reorganiza os arquivos pela coluna de clustering.
OPTIMIZE main.default.p3_trips;
-- Mostra os detalhes da tabela: confira clusteringColumns.
DESCRIBE DETAIL main.default.p3_trips
```
## Na vida real
- Liquid clustering substitui partição e Z-ORDER na maioria dos casos e pode mudar de coluna sem reescrever a tabela.
- Com **predictive optimization** ligada, o OPTIMIZE roda sozinho em tabelas gerenciadas.
## Verificação
```check
def check():
    m = spark.cat.tables.get("main.default.p3_trips")
    assert m is not None, "Crie main.default.p3_trips."
    assert [c.lower() for c in (m.cluster_cols or [])] == ["pickup_zip"], f"A tabela deveria ter CLUSTER BY (pickup_zip); tem {m.cluster_cols}."
    assert spark.table("main.default.p3_trips").count() == spark.table("samples.nyctaxi.trips").count(), "A cópia não tem todas as linhas."
    return True, "Tabela clusterizada por pickup_zip."
```

# @step id=p3-4 project=p3 title="Notebook herdado que não roda"
## Objetivo
**O que fazer:** você herdou a célula abaixo, que deveria gerar `main.default.p3_top_franquias` com as 5 franquias de maior receita. Ela tem **dois erros**. Rode, leia a mensagem de erro do Spark e corrija.

**Por quê:** ler mensagem de erro é metade do trabalho de quem mantém pipelines. O Spark costuma dizer exatamente o que está errado.

Como ler uma mensagem de erro do Spark:
- o começo, entre colchetes, é a **classe do erro**, por exemplo `[UNRESOLVED_COLUMN.WITH_SUGGESTION]` (coluna não encontrada, com sugestão);
- o resto explica o problema e, muitas vezes, sugere nomes parecidos ("Did you mean one of the following?", ou seja, "você quis dizer um destes?").

O que o código faz, linha a linha: junta vendas e franquias pelo `id_franquia`, agrupa pelo nome da franquia, soma a receita, ordena da maior para a menor (`F.desc`), fica com as 5 primeiras (`limit(5)`) e grava como tabela.

Ao rodar a primeira vez, o erro aparece embaixo da célula, com a classe entre colchetes no começo e, no fim, o arquivo e a linha onde o problema foi notado.
## Código inicial
```python
from pyspark.sql import functions as F

vendas = spark.table("samples.padaria.vendas")
franquias = spark.table("samples.padaria.franquias")

top = (vendas.join(franquias, "id_franquia")
    .groupBy("nome_franquia")
    .agg(F.sum("valor_total").alias("receita"))
    .orderBy(F.desc("receita"))
    .limit(5))

top.write.saveAsTable("main.default.p3_top_franquias")
```
## Dica
1. **Primeiro erro:** `UNRESOLVED_COLUMN` quer dizer que a coluna pedida não existe. Veja a sugestão de nomes na mensagem, ou rode `print(franquias.columns)` numa célula nova: `.columns` é a lista com os nomes das colunas da tabela, e `print` mostra essa lista na tela.
2. **Segundo erro:** ele só aparece quando você roda a célula pela segunda vez, depois de corrigir o primeiro. A mensagem é `[TABLE_OR_VIEW_ALREADY_EXISTS]` (a tabela ou view já existe). O modo padrão de escrita é `errorifexists` ("dar erro se já existir"). A própria mensagem sugere a saída: escolher outro modo com `.mode(...)` entre o `write` e o `saveAsTable`, como `top.write.mode("overwrite").saveAsTable(...)`.
3. Depois de corrigir os dois, rode a célula duas vezes seguidas: se não der erro nenhuma das vezes, toque em **Verificar**.
## Solução
```python
from pyspark.sql import functions as F

vendas = spark.table("samples.padaria.vendas")
franquias = spark.table("samples.padaria.franquias")

top = (vendas.join(franquias, "id_franquia")   # junta pelo id_franquia
    # CORREÇÃO 1: a coluna com o nome da franquia se chama "nome", não "nome_franquia".
    .groupBy("nome")
    .agg(F.sum("valor_total").alias("receita"))  # soma a receita de cada franquia
    .orderBy(F.desc("receita"))                  # da maior para a menor receita
    .limit(5))                                   # só as 5 primeiras

# CORREÇÃO 2: mode("overwrite") substitui a tabela se ela já existir,
# então a célula pode ser rodada quantas vezes for preciso.
top.write.mode("overwrite").saveAsTable("main.default.p3_top_franquias")
```
## Na vida real
- Leia a **classe do erro** (entre colchetes): ela diz o tipo do problema e costuma sugerir a correção.
- `mode("overwrite")` deixa o notebook reexecutável, o que é obrigatório para tarefas de job com retry.
## Verificação
```check
def check():
    assert spark.catalog.tableExists("main.default.p3_top_franquias"), "A tabela main.default.p3_top_franquias ainda não foi criada."
    t = spark.table("main.default.p3_top_franquias")
    assert t.count() == 5, f"Esperava 5 franquias, há {t.count()}."
    assert "receita" in t.columns, "Falta a coluna receita."
    return True, "Notebook corrigido e reexecutável."
```
