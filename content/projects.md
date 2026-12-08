# @project id=p1 level="Júnior" hours=2 title="Pipeline medallion de vendas, do arquivo ao relatório"
## Contexto
Você entrou como engenheiro(a) de dados numa rede de lojas. Todo dia o sistema de vendas joga arquivos JSON de pedidos num volume do Unity Catalog. O time de negócio quer um relatório confiável de **receita por UF e por mês**, atualizado sem reprocessar tudo e sem duplicar pedidos.

É o tipo de tarefa que aparece na primeira semana de quase toda vaga de engenharia de dados com Databricks: ingestão incremental (bronze), limpeza e deduplicação (silver), modelagem para consumo (gold), regras de qualidade e colocar para rodar sozinho.
## Você vai praticar
- Auto Loader com schema evolution e checkpoint
- Reprocessamento seguro quando chegam arquivos novos
- Deduplicação com window functions e tipagem
- Join com dimensão e agregação para BI
- Constraints, comentários e um job agendado

# @step id=p1-1 project=p1 title="Bronze incremental com Auto Loader"
## Objetivo
Leia **todos os JSON** de `/Volumes/main/default/raw/pedidos` com **Auto Loader** e grave em `main.default.p1_bronze`, guardando duas colunas de linhagem:
- `arquivo`: o caminho do arquivo de origem (`_metadata.file_path`);
- `ingerido_em`: quando a linha foi ingerida (`current_timestamp()`).

Use `trigger(availableNow=True)`: na vida real esse código roda num job a cada X minutos e processa só o que é novo.
## Código inicial
```python
from pyspark.sql import functions as F

origem = "/Volumes/main/default/raw/pedidos"
chk = "/Volumes/main/default/raw/_checkpoints/p1_bronze"

# complete: readStream com cloudFiles, as duas colunas de linhagem e o writeStream
```
## Dica
`spark.readStream.format("cloudFiles")` com `cloudFiles.format = json` e `cloudFiles.schemaLocation`. No `writeStream`, use `checkpointLocation`, `trigger(availableNow=True)` e `.toTable(...)`.
## Solução
```python
from pyspark.sql import functions as F

origem = "/Volumes/main/default/raw/pedidos"
chk = "/Volumes/main/default/raw/_checkpoints/p1_bronze"

(spark.readStream.format("cloudFiles")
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
```
## Na vida real
- O checkpoint é o que garante **exactly-once**: apague-o e o próximo run relê tudo (e duplica).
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
Simule três dias de operação: faça chegar **todos os arquivos pendentes** de pedidos e rode a ingestão da etapa anterior de novo, **sem duplicar nada**.

Um dos arquivos novos traz uma coluna que não existia (`cupom`). Observe o que o Auto Loader faz e garanta que a coluna entre na bronze.
## Código inicial
```python
lab.chegar_arquivo("pedidos", n=3)
display(dbutils.fs.ls("/Volumes/main/default/raw/pedidos"))
```
## Dica
Com schema evolution no modo padrão (`addNewColumns`), o stream **para** com `UNKNOWN_FIELD_EXCEPTION` ao ver a coluna nova e atualiza o schema salvo. Basta rodar de novo, que é o que o retry de um job faz sozinho.
## Solução
```python
from pyspark.sql import functions as F
origem = "/Volumes/main/default/raw/pedidos"
chk = "/Volumes/main/default/raw/_checkpoints/p1_bronze"

def ingerir():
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

try:
    ingerir()
except Exception as e:
    print("Primeira tentativa parou (esperado com coluna nova):", str(e)[:120])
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
Crie `main.default.p1_silver` a partir da bronze com **um registro por `id_pedido`**:
- se o mesmo pedido veio em mais de um arquivo, fique com o do **arquivo mais recente** (maior `arquivo`);
- `data_pedido` como **TIMESTAMP**, `status` em maiúsculas e sem espaços;
- descarte pedidos com `valor_total` nulo ou menor ou igual a zero.

Mantenha as colunas `id_pedido`, `id_cliente`, `data_pedido`, `status`, `canal`, `valor_total`, `cupom`.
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
Use `rn = 1` para ficar com a versão mais recente. Filtre o valor **depois** de escolher a versão mais recente, senão uma correção pode ressuscitar um registro antigo.
## Solução
```sql
CREATE OR REPLACE TABLE main.default.p1_silver AS
WITH ranqueado AS (
  SELECT *,
         row_number() OVER (PARTITION BY id_pedido ORDER BY arquivo DESC) AS rn
  FROM main.default.p1_bronze
)
SELECT id_pedido,
       id_cliente,
       CAST(data_pedido AS TIMESTAMP) AS data_pedido,
       upper(trim(status)) AS status,
       canal,
       CAST(valor_total AS DOUBLE) AS valor_total,
       cupom
FROM ranqueado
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
1. Crie `main.default.p1_dim_clientes` a partir do CSV `/Volumes/main/default/raw/clientes` (tem cabeçalho), com `id_cliente` inteiro.
2. Crie `main.default.p1_receita_uf_mes` com as colunas `uf`, `mes` (texto `yyyy-MM`), `pedidos` e `receita` (soma de `valor_total` arredondada em 2 casas), considerando só pedidos **PAGO** e **ENVIADO**.
## Código inicial
```python
clientes = (spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/Volumes/main/default/raw/clientes"))
clientes.printSchema()
```
## Dica
`date_format(data_pedido, 'yyyy-MM')` gera o mês. Faça o join pela chave `id_cliente`.
## Solução
```python
clientes = (spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/Volumes/main/default/raw/clientes"))
clientes.write.mode("overwrite").saveAsTable("main.default.p1_dim_clientes")
```
```sql
CREATE OR REPLACE TABLE main.default.p1_receita_uf_mes AS
SELECT c.uf,
       date_format(p.data_pedido, 'yyyy-MM') AS mes,
       count(*) AS pedidos,
       round(sum(p.valor_total), 2) AS receita
FROM main.default.p1_silver p
JOIN main.default.p1_dim_clientes c ON p.id_cliente = c.id_cliente
WHERE p.status IN ('PAGO', 'ENVIADO')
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
Proteja e documente a silver:
1. Adicione a constraint **`valor_positivo`** que impede `valor_total <= 0`.
2. Adicione um **comentário na tabela** explicando o que ela contém.
3. Teste: tente inserir um pedido com valor negativo e veja o erro.
## Código inicial
```sql
-- ALTER TABLE ... ADD CONSTRAINT ...
-- COMMENT ON TABLE ... IS '...'
```
## Dica
`ALTER TABLE t ADD CONSTRAINT nome CHECK (condição)`. Delta valida as linhas que já existem antes de aceitar a constraint.
## Solução
```sql
ALTER TABLE main.default.p1_silver ADD CONSTRAINT valor_positivo CHECK (valor_total > 0);
COMMENT ON TABLE main.default.p1_silver IS 'Pedidos únicos e válidos (um por id_pedido, versão mais recente). Fonte: p1_bronze.';
```
```sql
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
Em **Laboratório → Notebook**, crie três notebooks: `p1_bronze`, `p1_silver` e `p1_gold` (copie o código das etapas 2, 3 e 4).

Depois, em **Laboratório → Jobs**, crie o job **p1_vendas** com três tarefas encadeadas (bronze → silver → gold), **pelo menos 1 retry** na bronze e um **agendamento cron** diário. Execute o job até ele terminar com sucesso.
## Dica
Na tela do job: "Adicionar tarefa" para cada notebook, marque "Depende de" a anterior, e "Tentativas extras" = 1 na bronze. O gatilho fica em "Agendado (cron)", por exemplo `0 0 6 * * ?`.
## Na vida real
- Retry na ingestão cobre falhas transitórias e a parada de schema evolution que você viu.
- Em produção o job roda com um **service principal** e é implantado por **bundle** (projeto 3).
## Verificação
```checkjs
p1-6
```

# @project id=p2 level="Pleno" hours=1.5 title="Governança de um domínio de dados com Unity Catalog"
## Contexto
A empresa vai abrir os dados de clientes para três públicos: o time de **analistas** (ana), os **engenheiros** (joao) e um **service principal** de ETL. A LGPD exige que e-mail seja dado pessoal protegido, e cada analista regional só pode ver clientes de São Paulo.

Esse é o trabalho de "data platform" que diferencia um pleno: organizar catálogo e schemas por domínio, aplicar mínimo privilégio e proteger dados sensíveis sem duplicar tabelas.
## Você vai praticar
- Schemas por domínio, ownership e comentários
- GRANT com mínimo privilégio, por grupo
- Views dinâmicas para expor só o necessário
- Row filters e column masks

# @step id=p2-1 project=p2 title="Um schema para o domínio de clientes"
## Objetivo
Crie o schema **`main.clientes`** com um comentário, e dentro dele a tabela gerenciada **`main.clientes.cadastro`** a partir do CSV `/Volumes/main/default/raw/clientes` (com cabeçalho e tipos inferidos).
## Código inicial
```sql
CREATE SCHEMA IF NOT EXISTS main.clientes COMMENT '...';
```
## Dica
Depois do schema, um `CREATE TABLE ... AS SELECT * FROM read_files(...)` resolve, ou `saveAsTable` em Python.
## Solução
```sql
CREATE SCHEMA IF NOT EXISTS main.clientes COMMENT 'Domínio de clientes: cadastro e visões para consumo';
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
Os analistas não precisam de e-mail. Crie a view **`main.clientes.publico`** com `id_cliente`, `cidade`, `uf` e `segmento`, e dê ao grupo **analistas** acesso **só a essa view** (não à tabela `cadastro`). Teste com `lab.como("ana")`.
## Código inicial
```python
lab.como("ana")
try:
    display(spark.table("main.clientes.publico").limit(5))
finally:
    lab.como("igor")
```
## Dica
São três GRANTs: `USE CATALOG` em main, `USE SCHEMA` em main.clientes e `SELECT` na view. Quem lê a view não precisa de SELECT na tabela base: a view roda com as permissões do dono.
## Solução
```sql
CREATE OR REPLACE VIEW main.clientes.publico AS
SELECT id_cliente, cidade, uf, segmento FROM main.clientes.cadastro;
GRANT USE CATALOG ON CATALOG main TO analistas;
GRANT USE SCHEMA ON SCHEMA main.clientes TO analistas;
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
Os engenheiros (joao) precisam da tabela `cadastro`, mas:
- quem **não** é do grupo `admins` vê só clientes de **SP** (row filter);
- quem não é `admins` vê o e-mail mascarado como `***@dominio` (column mask).

Dê `SELECT` em `main.clientes.cadastro` ao grupo `engenheiros` (além de USE CATALOG/USE SCHEMA) e teste com `lab.como("joao")`.
## Código inicial
```sql
CREATE OR REPLACE FUNCTION main.clientes.filtro_uf(uf STRING)
RETURN ...;

CREATE OR REPLACE FUNCTION main.clientes.mascara_email(email STRING)
RETURN ...;
```
## Dica
`is_account_group_member('admins')` diz se quem consulta é admin. Para a máscara: `concat('***@', split(email, '@')[1])`.
## Solução
```sql
CREATE OR REPLACE FUNCTION main.clientes.filtro_uf(uf STRING)
RETURN is_account_group_member('admins') OR uf = 'SP';

CREATE OR REPLACE FUNCTION main.clientes.mascara_email(email STRING)
RETURN CASE WHEN is_account_group_member('admins') THEN email
            ELSE concat('***@', split(email, '@')[1]) END;

ALTER TABLE main.clientes.cadastro SET ROW FILTER main.clientes.filtro_uf ON (uf);
ALTER TABLE main.clientes.cadastro ALTER COLUMN email SET MASK main.clientes.mascara_email;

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
## Você vai praticar
- Time travel e RESTORE depois de um incidente
- MERGE incremental (upsert) na silver
- Liquid clustering e OPTIMIZE
- Ler um erro do Spark e corrigir

# @step id=p3-1 project=p3 title="Incidente: alguém zerou os valores"
## Objetivo
Rode a célula de "incidente" abaixo: ela simula um UPDATE errado em `main.default.p1_silver` (precisa do projeto 1). Descubra pela história da tabela qual versão estava boa e **restaure** a tabela.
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
Ache a versão imediatamente **antes** do UPDATE e use `RESTORE TABLE ... TO VERSION AS OF n`. Dá para conferir antes com `SELECT ... VERSION AS OF n`.
## Solução
```python
hist = spark.sql("DESCRIBE HISTORY main.default.p1_silver").collect()
v_update = [r.version for r in hist if r.operation == "UPDATE"][0]
spark.sql(f"RESTORE TABLE main.default.p1_silver TO VERSION AS OF {v_update - 1}")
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
Recriar a silver a cada execução não escala. Escreva um **MERGE** que leve para `main.default.p1_silver` as correções vindas da bronze:
- pedido que já existe: atualiza `status` e `valor_total`;
- pedido novo: insere;
- use só a versão mais recente de cada pedido e só valores positivos.

Para testar, a célula inicial cria uma correção na bronze (pedido 1001 mudou para ENVIADO com valor 99.9).
## Código inicial
```sql
INSERT INTO main.default.p1_bronze (id_pedido, id_cliente, data_pedido, status, canal, valor_total, arquivo, ingerido_em)
VALUES (1001, 16, '2025-03-01T08:40:00', 'ENVIADO', 'loja', 99.9, 'zz_correcao_manual.json', current_timestamp())
```
## Dica
Na origem do MERGE, repita o `row_number()` da etapa de silver como subconsulta e filtre `rn = 1`. Depois: `WHEN MATCHED THEN UPDATE SET ...` e `WHEN NOT MATCHED THEN INSERT ...`.
## Solução
```sql
MERGE INTO main.default.p1_silver AS t
USING (
  SELECT id_pedido, id_cliente, CAST(data_pedido AS TIMESTAMP) AS data_pedido,
         upper(trim(status)) AS status, canal, CAST(valor_total AS DOUBLE) AS valor_total, cupom
  FROM (SELECT *, row_number() OVER (PARTITION BY id_pedido ORDER BY arquivo DESC) AS rn
        FROM main.default.p1_bronze)
  WHERE rn = 1 AND valor_total > 0
) AS s
ON t.id_pedido = s.id_pedido
WHEN MATCHED THEN UPDATE SET t.status = s.status, t.valor_total = s.valor_total
WHEN NOT MATCHED THEN INSERT *
```
## Na vida real
- MERGE é o coração das cargas incrementais e de CDC. Sem deduplicar a origem, ele falha com "multiple source rows matched".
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
Os analistas filtram corridas de táxi por `pickup_zip` o tempo todo. Crie `main.default.p3_trips` como cópia de `samples.nyctaxi.trips` com **liquid clustering** por `pickup_zip`, rode **OPTIMIZE** e confira em `DESCRIBE DETAIL`.
## Código inicial
```sql
CREATE OR REPLACE TABLE main.default.p3_trips
CLUSTER BY (...)
AS SELECT * FROM samples.nyctaxi.trips
```
## Dica
Depois do CTAS: `OPTIMIZE main.default.p3_trips`. A coluna `clusteringColumns` aparece no `DESCRIBE DETAIL`.
## Solução
```sql
CREATE OR REPLACE TABLE main.default.p3_trips
CLUSTER BY (pickup_zip)
AS SELECT * FROM samples.nyctaxi.trips;
OPTIMIZE main.default.p3_trips;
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
Você herdou a célula abaixo, que deveria gerar `main.default.p3_top_franquias` com as 5 franquias de maior receita. Ela tem **dois erros**. Rode, leia a mensagem de erro do Spark e corrija.
## Código inicial
```python
from pyspark.sql import functions as F

vendas = spark.table("samples.bakehouse.sales_transactions")
franquias = spark.table("samples.bakehouse.sales_franchises")

top = (vendas.join(franquias, "franchiseID")
    .groupBy("nome")
    .agg(F.sum("totalPrice").alias("receita"))
    .orderBy(F.desc("receita"))
    .limit(5))

top.write.saveAsTable("main.default.p3_top_franquias")
```
## Dica
O primeiro erro é `UNRESOLVED_COLUMN`: veja a sugestão de nomes na mensagem (use `franquias.columns`). O segundo aparece na segunda execução: a tabela já existe e o modo padrão de escrita é `errorifexists`.
## Solução
```python
from pyspark.sql import functions as F

vendas = spark.table("samples.bakehouse.sales_transactions")
franquias = spark.table("samples.bakehouse.sales_franchises")

top = (vendas.join(franquias, "franchiseID")
    .groupBy("name")
    .agg(F.sum("totalPrice").alias("receita"))
    .orderBy(F.desc("receita"))
    .limit(5))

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
