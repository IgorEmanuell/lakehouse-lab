# @game id=gs-1-01 domain=1 type=blanks level=1 title="A primeira consulta"
## Desafio
Liste produto e valor total das vendas pagas com **pix**, das mais caras para as mais baratas, só as 5 primeiras.
## Código
```sql
[[SELECT]] product, totalPrice
[[FROM]] samples.bakehouse.sales_transactions
[[WHERE]] paymentMethod = 'pix'
[[ORDER BY]] totalPrice DESC
[[LIMIT]] 5
```
## Peças
GROUP BY, HAVING, TOP, FILTER, SORT
## Dica
A sequência escrita é SELECT, FROM, WHERE, ORDER BY, LIMIT.
## Explicação
O motor **lê** a consulta em outra ordem: FROM, WHERE, SELECT, ORDER BY e LIMIT. Por isso o WHERE não enxerga apelidos criados no SELECT, mas o ORDER BY enxerga.

# @game id=gs-1-02 domain=1 type=blanks level=1 title="NULL não é igual a nada"
## Desafio
Conte os pedidos **sem** cupom e os pedidos **com** cupom.
## Código
```sql
SELECT
  count_if(cupom [[IS NULL]]) AS sem_cupom,
  count_if(cupom [[IS NOT NULL]]) AS com_cupom
FROM VALUES (1, 'PROMO10'), (2, NULL), (3, NULL), (4, 'FRETE') AS t(pedido, cupom)
```
## Peças
= NULL, <> NULL, == NULL
## Dica
Qualquer comparação com NULL usando `=` ou `<>` dá NULL, que o filtro trata como falso.
## Explicação
`cupom = NULL` nunca é verdadeiro: o resultado seria 0 nas duas colunas. Para testar ausência de valor existem `IS NULL` e `IS NOT NULL` (e `<=>`, a igualdade segura para nulos).

# @game id=gs-1-03 domain=1 type=write level=1 title="Valores distintos"
## Desafio
Liste as formas de pagamento **sem repetição**.
## Código
```sql
SELECT [[DISTINCT]] paymentMethod
FROM samples.bakehouse.sales_transactions
ORDER BY paymentMethod
```
## Aceita
- DISTINCT
## Dica
Uma palavra logo depois do SELECT remove linhas repetidas.
## Explicação
`SELECT DISTINCT` remove duplicatas considerando **todas** as colunas do SELECT. Com duas colunas, a combinação é que precisa ser única.

# @game id=gs-1-04 domain=1 type=order level=2 title="Monte o filtro com faixa e lista"
## Desafio
Monte a consulta que traz vendas entre 50 e 100 reais, pagas em pix ou cartão, ordenadas pelo valor.
## Código
```sql
SELECT transactionID, paymentMethod, totalPrice
FROM samples.bakehouse.sales_transactions
WHERE totalPrice BETWEEN 50 AND 100
  AND paymentMethod IN ('pix', 'cartao')
ORDER BY totalPrice
```
## Peças
```sql
HAVING totalPrice BETWEEN 50 AND 100
```
## Dica
Filtros de linha vão no WHERE, combinados com AND. HAVING é para grupos.
## Explicação
`BETWEEN 50 AND 100` inclui os dois extremos. `IN (...)` é um atalho para vários `OR`. HAVING sem GROUP BY até roda, mas filtra o resultado agregado, não as linhas.

# @game id=gs-2-01 domain=2 type=blanks level=1 title="Receita por produto"
## Desafio
Calcule quantidade de vendas e receita por produto, mostrando só os produtos com receita acima de 1.000.
## Código
```sql
SELECT product, count(*) AS vendas, round(sum(totalPrice), 2) AS receita
FROM samples.bakehouse.sales_transactions
[[GROUP BY]] product
[[HAVING]] sum(totalPrice) > 1000
ORDER BY receita DESC
```
## Peças
WHERE, ORDER BY, PARTITION BY, FILTER
## Dica
Agrupar, depois filtrar os grupos.
## Explicação
WHERE filtra linhas **antes** de agrupar; HAVING filtra **depois**, e por isso pode usar agregações como `sum(totalPrice)`.

# @game id=gs-2-02 domain=2 type=blanks level=2 title="Classificar com CASE"
## Desafio
Classifique cada venda em faixa de valor e conte quantas há em cada faixa.
## Código
```sql
SELECT
  [[CASE]]
    [[WHEN]] totalPrice >= 150 THEN 'alta'
    WHEN totalPrice >= 50 THEN 'média'
    [[ELSE]] 'baixa'
  [[END]] AS faixa,
  count(*) AS vendas
FROM samples.bakehouse.sales_transactions
GROUP BY ALL
ORDER BY vendas DESC
```
## Peças
IF, THEN, OTHERWISE, DONE
## Dica
CASE WHEN ... THEN ... ELSE ... END. As condições são testadas em ordem.
## Explicação
O primeiro WHEN verdadeiro vence, por isso a faixa maior vem primeiro. `GROUP BY ALL` agrupa por todas as colunas que não são agregação, aqui a `faixa`.

# @game id=gs-2-03 domain=2 type=write level=2 title="Agregação condicional com FILTER"
## Desafio
Numa linha só, calcule a receita total e a receita só do **pix**.
## Código
```sql
SELECT
  round(sum(totalPrice), 2) AS receita_total,
  round(sum(totalPrice) [[FILTER]] (WHERE paymentMethod = 'pix'), 2) AS receita_pix
FROM samples.bakehouse.sales_transactions
```
## Aceita
- FILTER
## Dica
Uma cláusula logo depois da agregação limita quais linhas ela considera.
## Explicação
`agg(...) FILTER (WHERE ...)` equivale a `sum(CASE WHEN ... THEN totalPrice END)`, mas é mais legível. Dá para ter várias agregações filtradas diferentes na mesma consulta.

# @game id=gs-2-04 domain=2 type=blanks level=3 title="Subtotais com ROLLUP"
## Desafio
Receita por forma de pagamento e produto, com subtotal por forma de pagamento e total geral.
## Código
```sql
SELECT paymentMethod, product, round(sum(totalPrice), 2) AS receita
FROM samples.bakehouse.sales_transactions
GROUP BY [[ROLLUP]] (paymentMethod, product)
ORDER BY paymentMethod NULLS LAST, product NULLS FIRST
LIMIT 8
```
## Peças
CUBE, PIVOT, WINDOW, ALL
## Dica
Subtotais hierárquicos, da esquerda para a direita.
## Explicação
`ROLLUP(a, b)` gera os níveis (a, b), (a) e (). As linhas de subtotal aparecem com NULL na coluna "somada". `CUBE` geraria também o nível (b) sozinho.

# @game id=gs-3-01 domain=3 type=blanks level=1 title="Juntar vendas e lojas"
## Desafio
Receita por cidade da loja, juntando vendas com franquias.
## Código
```sql
SELECT f.city, round(sum(t.totalPrice), 2) AS receita
FROM samples.bakehouse.sales_transactions [[t]]
[[JOIN]] samples.bakehouse.sales_franchises f
  [[ON]] t.franchiseID = f.franchiseID
GROUP BY f.city
ORDER BY receita DESC
LIMIT 5
```
## Peças
WHERE, USING, UNION, AS f
## Dica
Dê um apelido à tabela de vendas, junte com JOIN e diga a condição com ON.
## Explicação
`JOIN` sem prefixo é INNER JOIN: só ficam as vendas que têm loja correspondente. Os apelidos `t` e `f` evitam ambiguidade, porque as duas tabelas têm `franchiseID`.

# @game id=gs-3-02 domain=3 type=write level=2 title="Lojas sem avaliação"
## Desafio
Liste as lojas que **não** têm nenhuma avaliação.
## Código
```sql
SELECT f.franchiseID, f.name
FROM samples.bakehouse.sales_franchises f
LEFT [[ANTI]] JOIN samples.bakehouse.media_customer_reviews r
  ON f.franchiseID = r.franchiseID
ORDER BY f.franchiseID
```
## Aceita
- ANTI
## Dica
O oposto de SEMI.
## Explicação
`LEFT ANTI JOIN` devolve as linhas da esquerda **sem** par à direita, e só as colunas da esquerda. É mais seguro que `NOT IN`, que falha silenciosamente quando a subconsulta tem NULL.

# @game id=gs-3-03 domain=3 type=blanks level=2 title="Empilhar resultados"
## Desafio
Empilhe numa só tabela a maior venda do pix e a maior venda em dinheiro, mantendo repetições.
## Código
```sql
SELECT 'pix' AS origem, max(totalPrice) AS maior_venda
FROM samples.bakehouse.sales_transactions WHERE paymentMethod = 'pix'
[[UNION ALL]]
SELECT 'dinheiro', max(totalPrice)
FROM samples.bakehouse.sales_transactions WHERE paymentMethod = 'dinheiro'
```
## Peças
UNION, JOIN, INTERSECT, EXCEPT
## Dica
Queremos manter repetições, sem o custo de deduplicar.
## Explicação
`UNION` remove duplicatas (e paga um shuffle para isso); `UNION ALL` só empilha. As colunas casam por **posição**, por isso o nome vem do primeiro SELECT.

# @game id=gs-3-04 domain=3 type=order level=3 title="Clientes acima da média"
## Desafio
Monte a consulta que lista os clientes cujo gasto total supera a média de gasto por cliente.
## Código
```sql
SELECT customerID, round(sum(totalPrice), 2) AS gasto
FROM samples.bakehouse.sales_transactions
GROUP BY customerID
HAVING sum(totalPrice) > (
  SELECT avg(gasto_cliente) FROM (
    SELECT sum(totalPrice) AS gasto_cliente
    FROM samples.bakehouse.sales_transactions
    GROUP BY customerID))
ORDER BY gasto DESC
LIMIT 5
```
## Peças
```sql
WHERE sum(totalPrice) > (
```
## Dica
A comparação usa uma agregação, então vai no HAVING. A subconsulta calcula a média dos totais.
## Explicação
Uma subconsulta escalar devolve um único valor e pode aparecer onde caberia um número. Agregação no WHERE dá erro: o WHERE roda antes do GROUP BY.

# @game id=gs-4-01 domain=4 type=blanks level=1 title="Organizar com CTE"
## Desafio
Use uma CTE para calcular a receita por loja e depois filtrar as lojas com mais de 2.000.
## Código
```sql
[[WITH]] receita_loja [[AS]] (
  SELECT franchiseID, sum(totalPrice) AS receita
  FROM samples.bakehouse.sales_transactions
  GROUP BY franchiseID
)
SELECT franchiseID, round(receita, 2) AS receita
FROM [[receita_loja]]
WHERE receita > 2000
ORDER BY receita DESC
```
## Peças
VIEW, TABLE, TEMP, sales_transactions
## Dica
WITH nome AS (consulta), e depois use o nome como uma tabela.
## Explicação
A CTE dá nome a um passo intermediário. Aqui ela evita o HAVING e deixa a lógica em etapas legíveis. Ela só existe durante esta consulta.

# @game id=gs-4-02 domain=4 type=blanks level=2 title="O produto campeão de cada loja"
## Desafio
Para cada loja, mostre o produto com maior receita, usando QUALIFY.
## Código
```sql
SELECT franchiseID, product, round(sum(totalPrice), 2) AS receita
FROM samples.bakehouse.sales_transactions
GROUP BY franchiseID, product
[[QUALIFY]] [[row_number]]() OVER ([[PARTITION BY]] franchiseID ORDER BY sum(totalPrice) DESC) = 1
ORDER BY franchiseID
LIMIT 5
```
## Peças
HAVING, WHERE, GROUP BY, count
## Dica
QUALIFY é o WHERE das funções de janela.
## Explicação
`row_number()` numera as linhas dentro de cada loja, da maior receita para a menor; `QUALIFY ... = 1` fica com a primeira. Com `rank()`, empates no topo trariam mais de uma linha.

# @game id=gs-4-03 domain=4 type=write level=2 title="Comparar com o dia anterior"
## Desafio
Calcule a receita diária e a receita do **dia anterior** na mesma linha.
## Código
```sql
WITH diaria AS (
  SELECT to_date(dateTime) AS dia, round(sum(totalPrice), 2) AS receita
  FROM samples.bakehouse.sales_transactions
  GROUP BY 1
)
SELECT dia, receita, [[lag]](receita) OVER (ORDER BY dia) AS receita_anterior
FROM diaria
ORDER BY dia
LIMIT 5
```
## Aceita
- lag
- LAG
## Dica
A função que olha para a linha **anterior** da janela.
## Explicação
`lag(col)` pega o valor da linha anterior; `lead(col)` o da próxima. A primeira linha recebe NULL, porque não há dia anterior.

# @game id=gs-4-04 domain=4 type=order level=3 title="Receita acumulada"
## Desafio
Monte a consulta de receita diária com o acumulado do período.
## Código
```sql
WITH diaria AS (
  SELECT to_date(dateTime) AS dia, sum(totalPrice) AS receita
  FROM samples.bakehouse.sales_transactions
  GROUP BY 1
)
SELECT dia,
       round(receita, 2) AS receita,
       round(sum(receita) OVER (ORDER BY dia ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2) AS acumulado
FROM diaria
ORDER BY dia
LIMIT 5
```
## Peças
```sql
       round(sum(receita) OVER (PARTITION BY dia), 2) AS acumulado
```
## Dica
O acumulado soma do início até a linha atual, na ordem dos dias.
## Explicação
`ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` define o quadro da janela. `PARTITION BY dia` sem ORDER BY somaria só o próprio dia, sem acumular.

# @game id=gs-5-01 domain=5 type=blanks level=1 title="Vendas por mês"
## Desafio
Agrupe a receita por **mês**.
## Código
```sql
SELECT [[date_trunc]]('MONTH', dateTime) AS mes,
       round(sum(totalPrice), 2) AS receita
FROM samples.bakehouse.sales_transactions
GROUP BY 1
ORDER BY mes
```
## Peças
to_date, date_add, datediff, month
## Dica
A função que "corta" um timestamp no início do período.
## Explicação
`date_trunc('MONTH', ts)` devolve o primeiro instante do mês, mantendo o ano junto. Já `month(ts)` devolveria só o número do mês, misturando janeiros de anos diferentes.

# @game id=gs-5-02 domain=5 type=blanks level=2 title="Limpar textos"
## Desafio
Padronize o nome do produto: sem espaços nas pontas, em maiúsculas, e com o tamanho do texto.
## Código
```sql
SELECT DISTINCT
  product,
  [[upper]]([[trim]](product)) AS produto_padrao,
  [[length]](product) AS tamanho
FROM samples.bakehouse.sales_transactions
ORDER BY product
LIMIT 5
```
## Peças
lower, concat, substr, split
## Dica
Três funções: caixa alta, remover espaços e contar caracteres.
## Explicação
Funções aninhadas executam de dentro para fora: primeiro `trim`, depois `upper`. Padronizar texto na camada silver evita que "pix " e "PIX" virem categorias diferentes.

# @game id=gs-5-03 domain=5 type=write level=2 title="Uma linha por elemento"
## Desafio
Transforme o array de tags em uma linha por tag.
## Código
```sql
SELECT evento, [[explode]](tags) AS tag
FROM VALUES (1, array('mobile', 'promo')), (2, array('web')) AS t(evento, tags)
```
## Aceita
- explode
## Dica
A função geradora que "explode" um array.
## Explicação
`explode` gera uma linha por elemento e repete as outras colunas. Um array vazio ou nulo faz a linha sumir; `explode_outer` a manteria com NULL.

# @game id=gs-5-04 domain=5 type=blanks level=3 title="Calcular dentro do array"
## Desafio
Sem explodir, calcule o total de cada pedido a partir do array de itens.
## Código
```sql
SELECT pedido,
       [[aggregate]](itens, 0D, (acc, i) [[->]] acc + i.qtd * i.preco) AS total,
       [[transform]](itens, i -> i.produto) AS produtos
FROM VALUES
  (1, array(named_struct('produto', 'pão', 'qtd', 2, 'preco', 1.5D),
            named_struct('produto', 'café', 'qtd', 1, 'preco', 6.0D))) AS t(pedido, itens)
```
## Peças
sum, explode, =>, filter
## Dica
Uma função acumula do valor inicial até o fim; a outra mapeia cada elemento. Lambdas em SQL usam uma seta.
## Explicação
Funções de ordem superior (`transform`, `filter`, `exists`, `aggregate`) trabalham dentro do array sem explodir e reagrupar, o que evita um shuffle.

# @game id=gs-6-01 domain=6 type=blanks level=1 title="Criar uma tabela a partir de uma consulta"
## Desafio
Crie (ou recrie) uma tabela com a receita por loja.
## Código
```sql
[[CREATE OR REPLACE]] TABLE main.default.jogo_sql_receita_loja
[[AS]]
SELECT franchiseID, round(sum(totalPrice), 2) AS receita
FROM samples.bakehouse.sales_transactions
GROUP BY franchiseID
```
## Peças
INSERT INTO, CREATE VIEW, WITH, UPDATE
## Dica
CTAS: CREATE ... TABLE ... AS SELECT.
## Explicação
`CREATE OR REPLACE TABLE ... AS SELECT` cria a tabela com o schema do resultado. Ao recriar, o histórico Delta é mantido (é uma nova versão), ao contrário de DROP + CREATE.

# @game id=gs-6-02 domain=6 type=order level=2 title="Upsert com MERGE"
## Desafio
Monte o MERGE que atualiza clientes existentes e insere os novos.
## Código
```sql
CREATE OR REPLACE TABLE main.default.jogo_sql_clientes (id INT, cidade STRING);
INSERT INTO main.default.jogo_sql_clientes VALUES (1, 'Recife'), (2, 'Natal');
MERGE INTO main.default.jogo_sql_clientes AS t
USING (SELECT * FROM VALUES (2, 'Fortaleza'), (3, 'Olinda') AS s(id, cidade)) AS s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET cidade = s.cidade
WHEN NOT MATCHED THEN INSERT (id, cidade) VALUES (s.id, s.cidade);
SELECT * FROM main.default.jogo_sql_clientes ORDER BY id
```
## Peças
```sql
WHEN NOT MATCHED THEN UPDATE SET cidade = s.cidade
```
## Dica
Criar, popular, MERGE INTO destino USING origem ON chave, as cláusulas WHEN, e conferir.
## Explicação
`WHEN MATCHED` trata as chaves que já existem (UPDATE ou DELETE); `WHEN NOT MATCHED` trata as novas (só INSERT). Uma chave repetida na origem faz o MERGE falhar.

# @game id=gs-6-03 domain=6 type=write level=2 title="Viajar no tempo"
## Desafio
Consulte a versão **1** da tabela de clientes do desafio anterior: o estado logo depois do INSERT e antes do MERGE.
## Código
```sql
SELECT * FROM main.default.jogo_sql_clientes [[VERSION AS OF]] 1
```
## Aceita
- VERSION AS OF
- version as of
## Dica
Três palavras e um número de versão.
## Explicação
Cada operação gera uma versão no log do Delta: aqui, 0 é o CREATE, 1 o INSERT e 2 o MERGE. `VERSION AS OF n` ou `TIMESTAMP AS OF '...'` leem o estado antigo; `RESTORE TABLE ... TO VERSION AS OF n` volta a tabela para ele.

# @game id=gs-6-04 domain=6 type=blanks level=3 title="Função SQL reutilizável"
## Desafio
Crie uma função que calcula o preço com imposto e use-a numa consulta.
## Código
```sql
CREATE OR REPLACE [[FUNCTION]] main.default.jogo_com_imposto(valor DOUBLE)
[[RETURNS]] DOUBLE
[[RETURN]] round(valor * 1.12, 2);
SELECT totalPrice, main.default.jogo_com_imposto(totalPrice) AS com_imposto
FROM samples.bakehouse.sales_transactions
LIMIT 3
```
## Peças
PROCEDURE, AS, LAMBDA, UDF
## Dica
Declare o tipo devolvido, depois a expressão.
## Explicação
Funções SQL ficam no Unity Catalog (com permissões e linhagem) e são expandidas inline na consulta, sem o custo de uma UDF Python.

# @game id=gs-7-01 domain=7 type=write level=1 title="Ver o plano"
## Desafio
Mostre o plano de execução da consulta sem executá-la.
## Código
```sql
[[EXPLAIN]]
SELECT paymentMethod, count(*) FROM samples.bakehouse.sales_transactions GROUP BY paymentMethod
```
## Aceita
- EXPLAIN
- explain
## Dica
Uma palavra antes da consulta.
## Explicação
O plano físico se lê de baixo para cima. Cada `Exchange` é um shuffle: aqui, um para reagrupar por `paymentMethod` depois da agregação parcial.

# @game id=gs-7-02 domain=7 type=blanks level=2 title="Forçar o broadcast"
## Desafio
Peça ao Spark para copiar a tabela pequena de lojas para todos os executores.
## Código
```sql
EXPLAIN
SELECT [[/*+ BROADCAST(f) */]] f.state, count(*) AS vendas
FROM samples.bakehouse.sales_transactions t
JOIN samples.bakehouse.sales_franchises f ON t.franchiseID = f.franchiseID
GROUP BY f.state
```
## Peças
/*+ REPARTITION(f) */, -- BROADCAST, /*+ COALESCE(1) */
## Dica
Dicas (hints) ficam num comentário especial logo depois do SELECT.
## Explicação
Com o hint, o plano mostra `BroadcastHashJoin` e o lado grande não passa por shuffle. Abaixo de 10 MB (`autoBroadcastJoinThreshold`) o Spark já faz isso sozinho.

# @game id=gs-7-03 domain=7 type=blanks level=2 title="Agrupar dados para ler menos"
## Desafio
Crie uma tabela com **liquid clustering** pela loja e compacte os arquivos.
## Código
```sql
CREATE OR REPLACE TABLE main.default.jogo_sql_vendas_cluster
[[CLUSTER BY]] (franchiseID)
AS SELECT * FROM samples.bakehouse.sales_transactions;
[[OPTIMIZE]] main.default.jogo_sql_vendas_cluster
```
## Peças
PARTITIONED BY, VACUUM, ZORDER, ANALYZE
## Dica
A cláusula de clustering vai na criação; o comando que reorganiza vem depois.
## Explicação
Liquid clustering organiza os dados pelas colunas de filtro mais comuns, e o Delta pula arquivos inteiros (data skipping) quando você filtra por elas. Substitui partição física e ZORDER em tabelas novas.

# @game id=gs-7-04 domain=7 type=order level=3 title="Reduzir antes de juntar"
## Desafio
Monte a consulta eficiente: filtre e agregue as vendas **antes** do join com as lojas.
## Código
```sql
WITH pix_por_loja AS (
  SELECT franchiseID, sum(totalPrice) AS receita
  FROM samples.bakehouse.sales_transactions
  WHERE paymentMethod = 'pix'
  GROUP BY franchiseID
)
SELECT f.name, round(p.receita, 2) AS receita
FROM pix_por_loja p
JOIN samples.bakehouse.sales_franchises f ON p.franchiseID = f.franchiseID
ORDER BY receita DESC
LIMIT 5
```
## Peças
```sql
SELECT * FROM samples.bakehouse.sales_transactions CROSS JOIN samples.bakehouse.sales_franchises
```
## Dica
CTE que filtra e agrega, depois o join com a dimensão, depois ordenar.
## Explicação
Juntar 20 linhas agregadas é muito mais barato que juntar todas as vendas. O otimizador empurra filtros sozinho, mas agregar antes do join é uma decisão sua.
