# @lab id=lab-ctas domain=2 title="Bronze de clientes com CTAS"
## Objetivo
Crie a tabela **main.default.lab_clientes** a partir do CSV `/Volumes/main/default/raw/clientes/clientes.csv` com:
- todas as colunas do arquivo, com `id_cliente` como **INT**;
- uma coluna `arquivo` com o nome do arquivo de origem (use `_metadata`).
## Código inicial
```sql
CREATE OR REPLACE TABLE main.default.lab_clientes AS
SELECT *
FROM read_files('/Volumes/main/default/raw/clientes/clientes.csv', format => 'csv', header => true)
```
## Dica
Use `CAST(id_cliente AS INT) AS id_cliente` e liste as colunas, ou `* EXCEPT (id_cliente)`. O nome do arquivo está em `_metadata.file_name`.
## Solução
```sql
CREATE OR REPLACE TABLE main.default.lab_clientes AS
SELECT CAST(id_cliente AS INT) AS id_cliente, nome, email, cidade, uf, data_cadastro, segmento,
       _metadata.file_name AS arquivo
FROM read_files('/Volumes/main/default/raw/clientes/clientes.csv', format => 'csv', header => true)
```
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
1. Crie uma tabela **sem schema** `main.default.lab_vendas`.
2. Carregue os CSVs de `/Volumes/main/default/raw/vendas_csv` com `COPY INTO` (cabeçalho e inferência de tipos).
3. Rode o mesmo COPY INTO **de novo** e confirme que nada duplicou.
4. Traga um arquivo novo com `lab.chegar_arquivo("vendas_csv")` e rode o COPY INTO mais uma vez.

No fim a tabela deve ter exatamente as linhas de todos os arquivos presentes no volume, sem duplicatas.
## Código inicial
```sql
CREATE TABLE IF NOT EXISTS main.default.lab_vendas;
```
```sql
-- escreva o COPY INTO aqui
```
```python
lab.chegar_arquivo("vendas_csv")
```
## Dica
Tabela sem schema exige `COPY_OPTIONS ('mergeSchema' = 'true')` na primeira carga. `FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')`.
## Solução
```sql
COPY INTO main.default.lab_vendas
FROM '/Volumes/main/default/raw/vendas_csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true')
```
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
Ingerir os pedidos JSON com **Auto Loader** na tabela `main.default.lab_pedidos_bronze`:
- `cloudFiles.format = json`, schema location em `/Volumes/main/default/raw/_chk/lab_al/schema`;
- checkpoint em `/Volumes/main/default/raw/_chk/lab_al/chk`;
- trigger **availableNow**;
- inclua a coluna `arquivo` com o caminho do arquivo (`_metadata.file_path`).

Depois traga o lote 003 (`lab.chegar_arquivo("pedidos")`), que tem a coluna nova `cupom`. O stream vai falhar uma vez: rode de novo para ele evoluir o schema. A tabela final precisa ter a coluna `cupom`.
## Código inicial
```python
from pyspark.sql import functions as F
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
Na escrita use `.option("mergeSchema", "true")` para a tabela Delta aceitar a coluna nova. `F.col("_metadata.file_path")`.
## Solução
```python
from pyspark.sql import functions as F
(spark.readStream
   .format("cloudFiles")
   .option("cloudFiles.format", "json")
   .option("cloudFiles.schemaLocation", "/Volumes/main/default/raw/_chk/lab_al/schema")
   .load("/Volumes/main/default/raw/pedidos")
   .withColumn("arquivo", F.col("_metadata.file_path"))
   .writeStream
   .option("checkpointLocation", "/Volumes/main/default/raw/_chk/lab_al/chk")
   .option("mergeSchema", "true")
   .trigger(availableNow=True)
   .toTable("main.default.lab_pedidos_bronze"))
```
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
A partir de `spark.read.json("/Volumes/main/default/raw/pedidos")`, crie `main.default.lab_pedidos_silver` com:
- `id_pedido` (bigint), `id_cliente`, `data_pedido` como **timestamp**, `status`, `canal`, `valor_total` como **double**;
- sem pedidos **CANCELADO**;
- sem `id_pedido` duplicado;
- linhas com `valor_total` inválido (não numérico) **descartadas**.
## Código inicial
```python
from pyspark.sql import functions as F
bronze = spark.read.json("/Volumes/main/default/raw/pedidos")
silver = bronze  # transforme aqui
silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("main.default.lab_pedidos_silver")
```
## Dica
`F.to_timestamp`, `.cast("double")` (texto inválido vira NULL), `filter(F.col("valor_total").isNotNull())`, `dropDuplicates(["id_pedido"])`.
## Solução
```python
from pyspark.sql import functions as F
bronze = spark.read.json("/Volumes/main/default/raw/pedidos")
silver = (bronze
  .select("id_pedido", "id_cliente", F.to_timestamp("data_pedido").alias("data_pedido"), "status", "canal",
          F.col("valor_total").cast("double").alias("valor_total"))
  .filter(F.col("valor_total").isNotNull())
  .filter(F.col("status") != "CANCELADO")
  .dropDuplicates(["id_pedido"]))
silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("main.default.lab_pedidos_silver")
```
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
1. Crie `main.default.lab_dim_clientes` com `id_cliente INT, nome STRING, cidade STRING, uf STRING` a partir de `clientes.csv`.
2. Aplique as mudanças de `/Volumes/main/default/raw/cdc_clientes/cdc_001.json` com **um MERGE**:
   - `operacao = 'DELETE'` remove o cliente;
   - `UPDATE` atualiza nome, cidade e uf;
   - `INSERT` insere se não existir.
## Código inicial
```sql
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
A origem tem duas linhas para o cliente 2 (INSERT e depois UPDATE): mantenha só a de maior `seq` por cliente com `ROW_NUMBER()`, senão o MERGE falha. Use `WHEN MATCHED AND s.operacao = 'DELETE' THEN DELETE`.
## Solução
```sql
MERGE INTO main.default.lab_dim_clientes t
USING (
  SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY id_cliente ORDER BY seq DESC) AS rn
    FROM json.`/Volumes/main/default/raw/cdc_clientes/cdc_001.json`)
  WHERE rn = 1
) s
ON t.id_cliente = s.id_cliente
WHEN MATCHED AND s.operacao = 'DELETE' THEN DELETE
WHEN MATCHED THEN UPDATE SET nome = s.nome, cidade = s.cidade, uf = s.uf
WHEN NOT MATCHED AND s.operacao != 'DELETE' THEN INSERT (id_cliente, nome, cidade, uf) VALUES (s.id_cliente, s.nome, s.cidade, s.uf)
```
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
Alguém apagou dados por engano. Rode a célula de preparação, descubra **em que versão** o problema aconteceu com `DESCRIBE HISTORY` e use **RESTORE** para voltar a tabela ao estado anterior ao erro.
## Código inicial
```sql
CREATE OR REPLACE TABLE main.default.lab_estoque AS
SELECT product AS produto, sum(quantity) AS unidades FROM samples.bakehouse.sales_transactions GROUP BY product;
UPDATE main.default.lab_estoque SET unidades = unidades + 10 WHERE produto LIKE 'B%';
DELETE FROM main.default.lab_estoque WHERE unidades > 0;
INSERT INTO main.default.lab_estoque VALUES ('Produto teste', 1)
```
```sql
DESCRIBE HISTORY main.default.lab_estoque
```
## Dica
O DELETE apagou quase tudo. Você quer a versão **antes** do DELETE (a do UPDATE). `RESTORE TABLE t TO VERSION AS OF n`.
## Solução
```sql
RESTORE TABLE main.default.lab_estoque TO VERSION AS OF 1
```
## Verificação
```check
def check():
    t = spark.table("main.default.lab_estoque")
    h = spark.sql("DESCRIBE HISTORY main.default.lab_estoque").collect()
    assert any(r["operation"] == "RESTORE" for r in h), "Use RESTORE TABLE (não achei RESTORE no histórico)."
    assert t.count() == 12, f"Esperava 12 produtos, achei {t.count()}."
    assert t.filter("produto = 'Produto teste'").count() == 0, "A linha de teste não deveria existir na versão restaurada."
    b = t.filter("produto = 'Baguete'").first()
    orig = spark.sql("SELECT sum(quantity) FROM samples.bakehouse.sales_transactions WHERE product = 'Baguete'").first()[0]
    assert b and b["unidades"] == orig + 10, "Restaurou a versão errada: queremos a versão com o UPDATE (+10) aplicado."
    return True, "Tabela restaurada na versão certa (depois do UPDATE, antes do DELETE)."
```

# @lab id=lab-gold domain=3 title="Gold: top 3 produtos por franquia"
## Objetivo
Crie `main.default.lab_top_produtos` com as colunas `franquia` (nome da franquia), `produto`, `receita` (soma de totalPrice, arredondada em 2 casas) e `posicao`, contendo os **3 produtos de maior receita de cada franquia** (use `dense_rank`).
## Código inicial
```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window
t = spark.table("samples.bakehouse.sales_transactions")
f = spark.table("samples.bakehouse.sales_franchises")
```
## Dica
Junte por `franchiseID`, agregue por franquia e produto, aplique `Window.partitionBy("franquia").orderBy(F.desc("receita"))` e filtre `posicao <= 3`.
## Solução
```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window
t = spark.table("samples.bakehouse.sales_transactions")
f = spark.table("samples.bakehouse.sales_franchises")
agg = (t.join(f, "franchiseID")
        .groupBy(F.col("name").alias("franquia"), F.col("product").alias("produto"))
        .agg(F.round(F.sum("totalPrice"), 2).alias("receita")))
w = Window.partitionBy("franquia").orderBy(F.desc("receita"))
top = agg.withColumn("posicao", F.dense_rank().over(w)).filter("posicao <= 3")
top.write.mode("overwrite").saveAsTable("main.default.lab_top_produtos")
```
## Verificação
```check
def check():
    t = spark.table("main.default.lab_top_produtos")
    cols = set(t.columns)
    assert {"franquia", "produto", "receita", "posicao"} <= cols, f"Colunas esperadas: franquia, produto, receita, posicao (achei {sorted(cols)})."
    assert t.filter("posicao > 3").count() == 0, "Só posições 1 a 3."
    ref = spark.sql("""
      SELECT franquia, produto FROM (
        SELECT f.name AS franquia, t.product AS produto, dense_rank() OVER (PARTITION BY f.name ORDER BY round(sum(t.totalPrice), 2) DESC) AS p
        FROM samples.bakehouse.sales_transactions t JOIN samples.bakehouse.sales_franchises f USING (franchiseID)
        GROUP BY f.name, t.product) WHERE p <= 3""")
    faltam = ref.join(t, ["franquia", "produto"], "left_anti").count()
    assert faltam == 0, f"{faltam} pares franquia/produto do top 3 não estão na sua tabela."
    assert t.count() == ref.count(), f"Esperava {ref.count()} linhas, achei {t.count()}."
    return True, f"Top 3 correto para {t.select('franquia').distinct().count()} franquias."
```

# @lab id=lab-pipeline domain=3 title="Pipeline declarativo com expectations"
## Objetivo
Na aba **Laboratório → Pipelines**, abra o pipeline **vendas_lakeflow** e rode-o. Depois adicione um novo dataset ao arquivo SQL: a materialized view **receita_por_canal** com `canal` e `receita` (soma de `valor_total`) lendo de `pedidos_silver` — e rode o pipeline de novo.

Por fim, confira as métricas de qualidade no event log com SQL.
## Código inicial
```sql
SELECT timestamp, details:flow_progress.data_quality.expectations AS expectativas
FROM main.default.event_log_vendas_lakeflow
WHERE details:flow_progress.data_quality IS NOT NULL
```
## Dica
A silver não tem `canal`: inclua `canal` no SELECT da `pedidos_silver` ou leia de `pedidos_bronze`. Uma MV é `CREATE OR REFRESH MATERIALIZED VIEW nome AS SELECT ...`.
## Solução
```sql norun
CREATE OR REFRESH MATERIALIZED VIEW receita_por_canal AS
SELECT canal, round(sum(CAST(valor_total AS DOUBLE)), 2) AS receita
FROM pedidos_bronze
GROUP BY canal;
```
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
Crie `main.default.lab_trips` a partir de `samples.nyctaxi.trips` com **liquid clustering** por `pickup_zip`, rode `OPTIMIZE` e depois **troque** a chave de clustering para `tpep_pickup_datetime` **sem recriar a tabela**.
## Código inicial
```sql
-- crie a tabela com CLUSTER BY
```
## Dica
`CREATE TABLE ... CLUSTER BY (col) AS SELECT ...`, depois `OPTIMIZE`, depois `ALTER TABLE ... CLUSTER BY (nova_col)`.
## Solução
```sql
CREATE OR REPLACE TABLE main.default.lab_trips CLUSTER BY (pickup_zip) AS SELECT * FROM samples.nyctaxi.trips;
OPTIMIZE main.default.lab_trips;
ALTER TABLE main.default.lab_trips CLUSTER BY (tpep_pickup_datetime)
```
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
O grupo **analistas** (usuária ana) precisa **ler** `main.default.lab_clientes` (crie no lab de CTAS), e **só** ela: não pode ler as outras tabelas do schema nem alterar dados.

Conceda o mínimo necessário e teste com `lab.como("ana")`.
## Código inicial
```sql
-- GRANT ...
```
```python
lab.como("ana")
try:
    display(spark.table("main.default.lab_clientes").limit(3))
finally:
    lab.como("igor")
```
## Dica
São três privilégios: no catálogo, no schema e na tabela. Não use `SELECT` no schema (isso libera todas as tabelas).
## Solução
```sql
GRANT USE CATALOG ON CATALOG main TO analistas;
GRANT USE SCHEMA ON SCHEMA main.default TO analistas;
GRANT SELECT ON TABLE main.default.lab_clientes TO analistas
```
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
            spark.table("samples.bakehouse.sales_customers").count()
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
Em `main.default.lab_clientes`:
- aplique um **row filter** para que quem não é do grupo `admins` veja só clientes de **SP**;
- aplique uma **column mask** em `email` que mostre `***` para quem não é `admins`.

Garanta que a ana (analistas) consiga ler a tabela e teste como ela.
## Código inicial
```sql
CREATE OR REPLACE FUNCTION main.default.lab_filtro(uf STRING) RETURNS BOOLEAN
RETURN TRUE;  -- ajuste

CREATE OR REPLACE FUNCTION main.default.lab_mascara(email STRING) RETURNS STRING
RETURN email;  -- ajuste
```
## Dica
`is_account_group_member('admins')`. Aplique com `ALTER TABLE ... SET ROW FILTER f ON (uf)` e `ALTER TABLE ... ALTER COLUMN email SET MASK f`.
## Solução
```sql
CREATE OR REPLACE FUNCTION main.default.lab_filtro(uf STRING) RETURNS BOOLEAN
RETURN is_account_group_member('admins') OR uf = 'SP';
CREATE OR REPLACE FUNCTION main.default.lab_mascara(email STRING) RETURNS STRING
RETURN CASE WHEN is_account_group_member('admins') THEN email ELSE '***' END;
ALTER TABLE main.default.lab_clientes SET ROW FILTER main.default.lab_filtro ON (uf);
ALTER TABLE main.default.lab_clientes ALTER COLUMN email SET MASK main.default.lab_mascara;
GRANT USE CATALOG ON CATALOG main TO analistas;
GRANT USE SCHEMA ON SCHEMA main.default TO analistas;
GRANT SELECT ON TABLE main.default.lab_clientes TO analistas
```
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
Na aba **Laboratório → Jobs**, abra o job **job_vendas_diario** e execute-o. Uma tarefa falha de propósito. Corrija o notebook **03_relatorio** (troque `1/0` por algo válido) e faça um **Repair run** — sem reexecutar as tarefas que já deram certo.
## Dica
Na execução falha, toque em **Reparar execução**. As tarefas com sucesso aparecem como reaproveitadas.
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
Na aba **Laboratório → Terminal**:
1. `databricks bundle validate -t dev`
2. `databricks bundle deploy -t dev` e veja o job criado com prefixo `[dev igor]`.
3. Mude a variável `catalogo` com `--var` e faça `databricks bundle deploy -t prod --var="catalogo=prod_vendas"`.
4. `databricks bundle run -t prod job_vendas`.
## Dica
Em `mode: development` os recursos ganham o prefixo `[dev usuario]` e agendamentos ficam pausados.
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
