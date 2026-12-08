# @module n=1 title="Fundamentos da consulta" goal="SELECT, FROM, WHERE, NULL, ORDER BY, LIMIT, DISTINCT e tipos: a base de tudo, com a ordem em que o Spark realmente executa."

Neste curso você vai do primeiro `SELECT` até consultas que se escrevem em times de dados de verdade: janelas, MERGE, tipos complexos e leitura de plano de execução. O dialeto é o **Databricks SQL** (o mesmo do Spark SQL), e todos os exemplos usam as tabelas de exemplo da padaria em `samples.bakehouse`, que também existem num workspace real do Databricks.

Como estudar: rode cada exemplo, **mude alguma coisa** (um filtro, uma coluna) e rode de novo. Quem aprende SQL é quem erra consultas e lê a mensagem de erro.

# @lesson id=sql-1-1 mod=1 title="Como uma consulta é lida: SELECT, FROM e a ordem de execução"

Uma consulta SQL descreve **o que** você quer, não **como** buscar. Quem decide o como é o otimizador do Spark (o Catalyst). Mas existe uma ordem lógica fixa em que as partes de uma consulta são avaliadas, e entender essa ordem resolve metade dos erros de quem está começando.

## As tabelas deste curso

Quatro tabelas da padaria fictícia, no catálogo `samples`, schema `bakehouse`:

| Tabela | Uma linha é… | Colunas principais |
|---|---|---|
| `sales_transactions` | uma venda | `transactionID`, `customerID`, `franchiseID`, `dateTime`, `product`, `quantity`, `unitPrice`, `totalPrice`, `paymentMethod` |
| `sales_customers` | um cliente | `customerID`, `first_name`, `last_name`, `city`, `state` |
| `sales_franchises` | uma loja | `franchiseID`, `name`, `city`, `state`, `size` |
| `media_customer_reviews` | uma avaliação | `review_id`, `franchiseID`, `review`, `review_date` |

O nome completo de uma tabela no Unity Catalog tem **três partes**: `catálogo.schema.tabela`. Você pode encurtar com `USE CATALOG` e `USE SCHEMA`, mas em código de produção o nome completo evita surpresas.

## SELECT e FROM

### `SELECT colunas FROM tabela`

**Para que serve:** escolher quais colunas (ou expressões) você quer de uma tabela.

**Como funciona:** o `FROM` diz de onde vêm as linhas; o `SELECT` diz o que mostrar de cada linha. `*` significa "todas as colunas".

```sql
SELECT * FROM samples.bakehouse.sales_transactions LIMIT 5
```

Em análise exploratória, `SELECT *` é ótimo. Em código que vai para produção, **liste as colunas**: se alguém adicionar uma coluna na tabela, seu resultado não muda sem você saber, e o Spark lê menos dados (formatos colunares como Delta e Parquet só leem as colunas pedidas).

```sql
SELECT transactionID, product, quantity, totalPrice
FROM samples.bakehouse.sales_transactions
LIMIT 5
```

### Expressões e apelidos (`AS`)

No `SELECT` cabem **expressões**, não só colunas: contas, funções, textos. O `AS` dá um nome à coluna resultante.

```sql
SELECT
  product                          AS produto,
  quantity * unitPrice             AS valor_calculado,
  totalPrice,
  totalPrice - quantity * unitPrice AS diferenca,
  upper(paymentMethod)             AS pagamento,
  'loja ' || franchiseID           AS loja
FROM samples.bakehouse.sales_transactions
LIMIT 5
```

Repare em três coisas:

- `||` concatena textos (o mesmo que `concat(a, b)`).
- O `AS` é opcional (`quantity * unitPrice valor_calculado` também funciona), mas deixá-lo explícito torna o código mais legível.
- Nomes com espaço ou acento precisam de crase: ``SELECT totalPrice AS `valor total` ``. Evite: use `snake_case`.

## A ordem lógica de execução

Você **escreve** nesta ordem:

```text
SELECT … FROM … WHERE … GROUP BY … HAVING … ORDER BY … LIMIT …
```

Mas o Spark **avalia** nesta:

1. `FROM` (e os `JOIN`s): monta o conjunto de linhas.
2. `WHERE`: filtra linhas.
3. `GROUP BY`: agrupa.
4. `HAVING`: filtra grupos.
5. `SELECT`: calcula as colunas e os apelidos (e as funções de janela).
6. `DISTINCT`: remove duplicatas.
7. `ORDER BY`: ordena.
8. `LIMIT` / `OFFSET`: corta.

A consequência prática mais importante: **o apelido criado no SELECT ainda não existe no WHERE**, porque o WHERE roda antes. Esta consulta falha no Databricks:

```sql norun
SELECT product, quantity * unitPrice AS valor
FROM samples.bakehouse.sales_transactions
WHERE valor > 100
-- [UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter
-- with name `valor` cannot be resolved.
```

> **Observação:** o Databricks aceita reutilizar um apelido **dentro do próprio SELECT** (o chamado *lateral column alias*: `SELECT a * 2 AS b, b + 1 AS c`), mas não no WHERE. O simulador daqui é mais permissivo e às vezes aceita o apelido no WHERE: não conte com isso. O hábito seguro é repetir a expressão no WHERE ou usar uma subconsulta/CTE (módulo 4).

```sql
SELECT product, quantity * unitPrice AS valor
FROM samples.bakehouse.sales_transactions
WHERE quantity * unitPrice > 100
LIMIT 5
```

Já no `ORDER BY` o apelido existe, porque ele roda depois do SELECT:

```sql
SELECT product, quantity * unitPrice AS valor
FROM samples.bakehouse.sales_transactions
ORDER BY valor DESC
LIMIT 5
```

## Descobrir o que existe

Antes de consultar uma tabela nova, olhe o schema dela:

```sql
DESCRIBE samples.bakehouse.sales_transactions
```

```sql
SHOW TABLES IN samples.bakehouse
```

`DESCRIBE TABLE EXTENDED` mostra também dono, local, formato e propriedades. `DESCRIBE DETAIL` (só para Delta) mostra número de arquivos e tamanho.

## Na vida real

- No Databricks você escreve SQL em três lugares: no **SQL Editor** (rodando num SQL warehouse), em **notebooks** (células `%sql` ou `spark.sql(...)`) e em **pipelines declarativos** (Lakeflow). O dialeto é o mesmo.
- Em times maduros, toda consulta que vira tabela fica versionada no Git, com colunas listadas e nomes em `snake_case`.
- O SQL Editor tem limite de linhas exibidas; para "ver tudo" você grava numa tabela ou exporta, não aumenta o LIMIT.

> **Pegadinha:** `LIMIT` sem `ORDER BY` devolve linhas **quaisquer**. Rodando duas vezes num cluster de verdade, o resultado pode mudar. Se a ordem importa, ordene.

# @lesson id=sql-1-2 mod=1 title="Filtrar linhas: WHERE, operadores e a lógica do NULL"

O `WHERE` recebe uma **condição** e mantém só as linhas em que ela é verdadeira. Parece simples, e é, até aparecer o `NULL`.

## Comparações e operadores lógicos

### `=`, `<>` (ou `!=`), `>`, `>=`, `<`, `<=`

```sql
SELECT transactionID, product, totalPrice
FROM samples.bakehouse.sales_transactions
WHERE totalPrice >= 200
ORDER BY totalPrice DESC
```

### `AND`, `OR`, `NOT` e parênteses

`AND` tem precedência maior que `OR`. Na dúvida, **use parênteses**: eles deixam a intenção explícita para quem lê depois.

```sql
-- vendas no pix OU vendas grandes de qualquer forma de pagamento?
SELECT product, quantity, paymentMethod
FROM samples.bakehouse.sales_transactions
WHERE paymentMethod = 'pix' AND (quantity >= 8 OR product = 'Torta de limão')
LIMIT 10
```

Tire os parênteses e compare os resultados: sem eles, a consulta vira `(pix AND quantidade >= 8) OR torta`, que é outra pergunta.

## Atalhos de filtro

### `IN (lista)`

Equivale a vários `OR` com `=`.

```sql
SELECT DISTINCT product
FROM samples.bakehouse.sales_transactions
WHERE product IN ('Baguete', 'Croissant', 'Kombucha')
```

### `BETWEEN a AND b`

Inclui **as duas pontas**. Cuidado com datas e horários (veja a pegadinha no fim).

```sql
SELECT transactionID, totalPrice
FROM samples.bakehouse.sales_transactions
WHERE totalPrice BETWEEN 100 AND 110
```

### `LIKE` e `ILIKE`

Padrões de texto: `%` casa com qualquer sequência (inclusive vazia) e `_` com exatamente um caractere. `ILIKE` ignora maiúsculas e minúsculas.

```sql
SELECT DISTINCT product
FROM samples.bakehouse.sales_transactions
WHERE product ILIKE '%ca%'
```

Para padrões mais complexos existe `RLIKE` (ou `regexp`), com expressões regulares, que você verá no módulo 5.

## NULL: o valor desconhecido

`NULL` não é zero nem texto vazio: é **"não sei"**. E qualquer comparação com "não sei" resulta em "não sei". Rode:

```sql
SELECT
  NULL = NULL               AS igual,
  1 = NULL                  AS um_igual_null,
  NULL IS NULL              AS eh_null,
  NULL <=> NULL             AS igual_null_safe,
  1 IS DISTINCT FROM NULL   AS distinto,
  NULL AND false            AS null_e_falso,
  NULL OR true              AS null_ou_verdadeiro
```

É a **lógica de três valores**: verdadeiro, falso e desconhecido (`NULL`). O `WHERE` só deixa passar o que é **verdadeiro**: linhas em que a condição dá `NULL` somem, silenciosamente.

Regras que você vai usar sempre:

- Para testar nulo, use `IS NULL` / `IS NOT NULL`. Nunca `= NULL`.
- `<=>` é a igualdade "null-safe": `NULL <=> NULL` é verdadeiro. O padrão SQL equivalente é `IS NOT DISTINCT FROM`.
- `NULL AND false` é falso (falso ganha), `NULL OR true` é verdadeiro (verdadeiro ganha). Os outros casos dão `NULL`.

### `coalesce`, `nvl` e `nullif`

```sql
SELECT
  coalesce(NULL, NULL, 'terceiro') AS primeiro_nao_nulo,
  nvl(NULL, 0)                     AS com_padrao,
  nullif(10, 10)                   AS vira_null,
  10 / nullif(0, 0)                AS divisao_segura
```

`coalesce` devolve o primeiro argumento não nulo: é o jeito padrão de trocar `NULL` por um valor. `nullif(a, b)` devolve `NULL` quando `a = b`, útil para evitar divisão por zero.

## A armadilha do NOT IN com NULL

Se a lista de um `NOT IN` tiver um `NULL`, **nenhuma linha passa**: `x NOT IN (1, NULL)` vira `x <> 1 AND x <> NULL`, e `x <> NULL` é sempre `NULL`.

```sql
SELECT count(*) AS linhas
FROM samples.bakehouse.sales_transactions
WHERE franchiseID NOT IN (1, 2, NULL)
```

Zero linhas. Quando a lista vem de uma subconsulta que pode ter nulos, prefira `NOT EXISTS` (módulo 3).

## Na vida real

- Filtre **o mais cedo possível**: filtros no WHERE de uma tabela Delta são empurrados para a leitura (*predicate pushdown*) e o Spark pula arquivos inteiros usando estatísticas de mínimo e máximo por arquivo.
- Colunas de data costumam ser o filtro mais importante de uma consulta. Em tabelas grandes, uma consulta sem filtro de data é suspeita.

> **Pegadinha:** `dateTime BETWEEN '2025-01-01' AND '2025-01-31'` **perde** as vendas do dia 31 depois da meia-noite, porque `'2025-01-31'` vira `2025-01-31 00:00:00`. Para intervalos de tempo, use `>= início AND < fim_exclusivo`: `dateTime >= '2025-01-01' AND dateTime < '2025-02-01'`.

# @lesson id=sql-1-3 mod=1 title="Ordenar, limitar, eliminar duplicatas e entender tipos"

## ORDER BY

Ordena o resultado. `ASC` (crescente) é o padrão; `DESC` inverte. Dá para ordenar por várias colunas: a segunda desempata a primeira.

```sql
SELECT product, paymentMethod, totalPrice
FROM samples.bakehouse.sales_transactions
ORDER BY product ASC, totalPrice DESC
LIMIT 10
```

### Onde ficam os NULL

No Spark, em ordem crescente os `NULL` vêm **primeiro**; em decrescente, **por último**. Você controla com `NULLS FIRST` / `NULLS LAST`:

```sql
SELECT * FROM VALUES (3), (NULL), (1), (2) AS t(x)
ORDER BY x DESC NULLS FIRST
```

### Ordenar por posição

`ORDER BY 2 DESC` ordena pela segunda coluna do SELECT. É prático no console, mas frágil em código: se alguém mudar a ordem das colunas, a ordenação muda junto.

## LIMIT e OFFSET

`LIMIT n` corta o resultado em `n` linhas; `OFFSET k` pula as `k` primeiras. Juntos fazem paginação:

```sql
SELECT transactionID, totalPrice
FROM samples.bakehouse.sales_transactions
ORDER BY totalPrice DESC
LIMIT 3 OFFSET 3
```

Isso traz do 4º ao 6º maior valor. Para "top N por grupo" (as 3 maiores vendas **de cada produto**), `LIMIT` não serve: você vai usar funções de janela no módulo 4.

## DISTINCT

Remove linhas repetidas **considerando todas as colunas do SELECT**.

```sql
SELECT DISTINCT paymentMethod FROM samples.bakehouse.sales_transactions
```

```sql
SELECT DISTINCT product, paymentMethod
FROM samples.bakehouse.sales_transactions
ORDER BY product
LIMIT 8
```

O segundo exemplo devolve combinações únicas de produto e pagamento, não produtos únicos. E `count(DISTINCT coluna)` conta valores distintos (módulo 2).

> **Custo:** `DISTINCT` em tabela grande exige **shuffle**: o Spark precisa juntar linhas iguais na mesma máquina para comparar. Não use `DISTINCT` para "consertar" um JOIN que duplicou linhas; descubra por que duplicou.

## Tipos de dados

Toda coluna tem um tipo. Os principais no Databricks:

| Tipo | Exemplo | Observação |
|---|---|---|
| `INT`, `BIGINT` | `42` | inteiros de 32 e 64 bits |
| `DOUBLE` | `3.14` | ponto flutuante: rápido, mas com erro de arredondamento |
| `DECIMAL(p,s)` | `DECIMAL(10,2)` | exato: use para **dinheiro** |
| `STRING` | `'abc'` | texto, sem limite de tamanho |
| `BOOLEAN` | `true` | |
| `DATE`, `TIMESTAMP` | `DATE'2025-01-31'` | |
| `ARRAY`, `STRUCT`, `MAP` | | tipos complexos (módulo 5) |

```sql
SELECT typeof(1) AS a, typeof(1.5) AS b, typeof('x') AS c, typeof(DATE'2025-01-31') AS d
```

### `CAST` e `try_cast`

`CAST(x AS tipo)` converte. O atalho `x::tipo` faz o mesmo.

```sql
SELECT CAST('42' AS INT) + 1 AS soma, '3.5'::DOUBLE * 2 AS dobro, CAST(dateTime AS DATE) AS dia
FROM samples.bakehouse.sales_transactions
LIMIT 3
```

E se o texto não for um número? Aqui entra uma mudança importante: no **Databricks Runtime 17+ e no Spark 4.0 o modo ANSI vem ligado por padrão**, e um `CAST` inválido **gera erro** (`CAST_INVALID_INPUT`) em vez de devolver `NULL` silenciosamente. Para dados sujos, use `try_cast`, que devolve `NULL` quando não consegue converter:

```sql
SELECT try_cast('dez' AS INT) AS invalido, try_cast('10' AS INT) AS valido, try_divide(10, 0) AS divisao
```

> **No simulador:** o motor daqui roda com o comportamento antigo (ANSI desligado), então um `CAST('dez' AS INT)` devolve `NULL` em vez de erro. Escreva sempre como se o ANSI estivesse ligado: `try_cast` e `try_divide` quando o dado pode estar errado.

## Juntando as peças

Uma consulta completa do módulo 1: as 5 vendas de maior valor no pix, de produtos que não são bebida, com o dia da venda e o valor em reais formatado.

```sql
SELECT
  transactionID,
  CAST(dateTime AS DATE)          AS dia,
  product                         AS produto,
  quantity                        AS qtd,
  format_number(totalPrice, 2)    AS valor
FROM samples.bakehouse.sales_transactions
WHERE paymentMethod = 'pix'
  AND product NOT IN ('Kombucha', 'Suco de laranja 1L')
  AND totalPrice IS NOT NULL
ORDER BY totalPrice DESC
LIMIT 5
```

## Na vida real

- Dinheiro em `DOUBLE` gera centavos fantasmas (`0.1 + 0.2 = 0.30000000000000004`). Em tabelas de negócio, use `DECIMAL(18,2)` ou similar.
- `format_number` devolve **texto**: use só na apresentação final, nunca numa coluna que outra consulta vai somar.

> **Pegadinha:** `SELECT DISTINCT a, b` não é "DISTINCT de a e também b". O DISTINCT vale para a linha inteira do SELECT, sempre.

# @module n=2 title="Agregações e lógica condicional" goal="GROUP BY, HAVING, CASE, FILTER, GROUP BY ALL, ROLLUP, CUBE e PIVOT: transformar milhares de linhas em respostas."

Agregar é resumir: de 400 vendas para "quanto vendeu cada loja". Quase todo relatório, métrica e tabela gold é uma agregação. Este módulo também traz o `CASE WHEN`, o "if" do SQL, que aparece em praticamente toda consulta de negócio.

# @lesson id=sql-2-1 mod=2 title="Funções de agregação e GROUP BY"

## Agregar a tabela inteira

Sem `GROUP BY`, uma função de agregação resume **todas** as linhas em uma só:

```sql
SELECT
  count(*)                  AS vendas,
  count(customerID)         AS vendas_com_cliente,
  count(DISTINCT customerID) AS clientes_unicos,
  sum(totalPrice)           AS receita,
  round(avg(totalPrice), 2) AS ticket_medio,
  min(dateTime)             AS primeira_venda,
  max(dateTime)             AS ultima_venda
FROM samples.bakehouse.sales_transactions
```

Diferenças que caem em entrevista:

- `count(*)` conta **linhas**. `count(coluna)` conta valores **não nulos** daquela coluna.
- `count(DISTINCT x)` conta valores distintos, ignorando nulos.
- `sum`, `avg`, `min` e `max` **ignoram NULL**. `avg` de `(10, NULL, 20)` é 15, não 10.

## GROUP BY

### `GROUP BY colunas`

**Para que serve:** resumir **por grupo**: uma linha de resultado para cada combinação distinta das colunas do GROUP BY.

**Como funciona:** o Spark separa as linhas em grupos pela chave e aplica as funções de agregação dentro de cada grupo. Num cluster, isso acontece em duas fases: cada partição pré-agrega o que tem (agregação parcial), as linhas são redistribuídas pela chave (**shuffle**) e uma agregação final junta os parciais. Você vai ver essas fases no plano de execução no módulo 7.

```sql
SELECT paymentMethod, count(*) AS vendas, sum(totalPrice) AS receita
FROM samples.bakehouse.sales_transactions
GROUP BY paymentMethod
ORDER BY receita DESC
```

A regra de ouro: **toda coluna do SELECT que não está dentro de uma agregação precisa estar no GROUP BY.** Rode e leia o erro:

```sql
SELECT paymentMethod, product, count(*) AS vendas
FROM samples.bakehouse.sales_transactions
GROUP BY paymentMethod
```

O Spark não sabe qual `product` mostrar para o grupo "pix", que tem vários. Ou você agrupa também por produto, ou agrega o produto (`count(DISTINCT product)`, `collect_set(product)`), ou declara que tanto faz com `any_value(product)`.

### Agrupar por expressão

Você pode agrupar por qualquer expressão, como o mês de uma data:

```sql
SELECT date_trunc('MONTH', dateTime) AS mes, count(*) AS vendas, round(sum(totalPrice), 2) AS receita
FROM samples.bakehouse.sales_transactions
GROUP BY date_trunc('MONTH', dateTime)
ORDER BY mes
```

### `GROUP BY ALL`

Atalho do Databricks: agrupa automaticamente por **todas as colunas do SELECT que não são agregações**. Reduz o erro de esquecer uma coluna.

```sql
SELECT franchiseID, paymentMethod, count(*) AS vendas
FROM samples.bakehouse.sales_transactions
GROUP BY ALL
ORDER BY franchiseID, paymentMethod
LIMIT 6
```

## Outras agregações úteis

```sql
SELECT
  product,
  median(totalPrice)                 AS mediana,
  percentile_approx(totalPrice, 0.9) AS p90,
  max_by(customerID, totalPrice)     AS cliente_da_maior_venda,
  collect_set(paymentMethod)         AS formas_de_pagamento
FROM samples.bakehouse.sales_transactions
GROUP BY product
ORDER BY mediana DESC
LIMIT 5
```

- `median` e `percentile_approx` são melhores que a média quando há valores extremos (uma venda de 348 reais puxa a média).
- `max_by(x, y)` devolve o `x` da linha com o maior `y`. Evita um JOIN ou uma janela só para "quem fez a maior venda".
- `collect_list` junta os valores num array; `collect_set` faz o mesmo sem repetidos.

## Na vida real

- Métricas de negócio quase sempre têm uma definição escrita: "receita" inclui cancelamentos? "Cliente ativo" é quem comprou em 30 ou 90 dias? Antes de agregar, confirme a definição.
- Agregações por chave com valores muito desiguais (uma loja com 90% das vendas) causam **skew**: uma tarefa demora muito mais que as outras. Você verá como tratar no módulo 7.

> **Pegadinha:** `avg(coluna)` ignora nulos. Se nulo significa "zero" no seu negócio, use `avg(coalesce(coluna, 0))`, senão a média sai maior do que deveria.

# @lesson id=sql-2-2 mod=2 title="HAVING, CASE WHEN, FILTER e agregações condicionais"

## HAVING: filtrar grupos

O `WHERE` filtra **linhas antes** de agrupar. O `HAVING` filtra **grupos depois** de agrupar, e por isso pode usar agregações.

```sql
SELECT product, count(*) AS vendas, round(avg(totalPrice), 2) AS ticket
FROM samples.bakehouse.sales_transactions
WHERE paymentMethod <> 'dinheiro'
GROUP BY product
HAVING count(*) >= 25
ORDER BY ticket DESC
```

Leia na ordem de execução: tira as vendas em dinheiro (WHERE), agrupa por produto, mantém só os produtos com 25 vendas ou mais (HAVING), ordena.

> **Desempenho:** se uma condição pode ir no WHERE, ela **deve** ir no WHERE. Filtrar antes de agrupar significa menos linhas no shuffle.

## CASE WHEN: o "if" do SQL

### `CASE WHEN condição THEN valor … ELSE valor END`

**Para que serve:** criar uma coluna cujo valor depende de condições: faixas, categorias, correções de dados.

**Como funciona:** as condições são testadas **em ordem**; vale a primeira verdadeira. Sem `ELSE`, o resultado é `NULL` quando nenhuma casa.

```sql
SELECT
  transactionID,
  totalPrice,
  CASE
    WHEN totalPrice >= 150 THEN 'alto'
    WHEN totalPrice >= 50  THEN 'médio'
    ELSE 'baixo'
  END AS faixa
FROM samples.bakehouse.sales_transactions
LIMIT 8
```

A ordem importa: se `>= 50` viesse primeiro, nenhuma venda seria "alto".

Existe também a forma simples, que compara uma coluna com valores:

```sql
SELECT DISTINCT paymentMethod,
  CASE paymentMethod WHEN 'pix' THEN 'instantâneo' WHEN 'cartao' THEN 'cartão' ELSE 'outro' END AS tipo
FROM samples.bakehouse.sales_transactions
```

Para uma condição só, `if(condição, valor_se_sim, valor_se_não)` é mais curto.

## Agregação condicional

O padrão mais útil desta lição: **CASE dentro de uma agregação** transforma linhas em colunas.

```sql
SELECT
  franchiseID,
  count(*) AS vendas,
  sum(CASE WHEN paymentMethod = 'pix' THEN totalPrice ELSE 0 END) AS receita_pix,
  sum(CASE WHEN paymentMethod = 'cartao' THEN totalPrice ELSE 0 END) AS receita_cartao
FROM samples.bakehouse.sales_transactions
GROUP BY franchiseID
ORDER BY franchiseID
LIMIT 5
```

O Databricks tem duas formas mais limpas de escrever o mesmo:

### `agregação FILTER (WHERE condição)`

```sql
SELECT
  franchiseID,
  count(*) FILTER (WHERE paymentMethod = 'pix')     AS vendas_pix,
  sum(totalPrice) FILTER (WHERE quantity >= 5)      AS receita_atacado,
  count_if(totalPrice >= 150)                       AS vendas_altas
FROM samples.bakehouse.sales_transactions
GROUP BY franchiseID
ORDER BY franchiseID
LIMIT 5
```

`count_if(condição)` conta as linhas em que a condição é verdadeira.

### Taxas e proporções

Para "percentual de vendas no pix", divida duas agregações. A média de uma condição convertida em 0/1 dá a proporção diretamente:

```sql
SELECT
  product,
  round(100 * avg(CASE WHEN paymentMethod = 'pix' THEN 1 ELSE 0 END), 1) AS pct_pix
FROM samples.bakehouse.sales_transactions
GROUP BY product
ORDER BY pct_pix DESC
LIMIT 5
```

## Juntando as peças

Um resumo por produto, do jeito que vai para um painel: volume, receita, ticket, participação do pix e uma classificação.

```sql
SELECT
  product                                              AS produto,
  count(*)                                             AS vendas,
  round(sum(totalPrice), 2)                            AS receita,
  round(avg(totalPrice), 2)                            AS ticket_medio,
  round(100 * count_if(paymentMethod = 'pix') / count(*), 1) AS pct_pix,
  CASE WHEN sum(totalPrice) >= 4000 THEN 'A'
       WHEN sum(totalPrice) >= 2000 THEN 'B'
       ELSE 'C' END                                    AS curva
FROM samples.bakehouse.sales_transactions
GROUP BY product
HAVING count(*) >= 20
ORDER BY receita DESC
```

## Na vida real

- A "curva ABC" acima é real: compras e estoque usam para decidir onde focar.
- Em tabelas gold, prefira colunas com regra clara (`receita_pix`) a colunas genéricas (`valor1`). Quem consome não lê o seu SQL.

> **Pegadinha:** `count(CASE WHEN x THEN 1 ELSE 0 END)` conta **todas** as linhas, porque 0 não é nulo. Para contar com CASE, use `sum(CASE … THEN 1 ELSE 0 END)` ou `count(CASE WHEN x THEN 1 END)` (sem ELSE, vira NULL e não conta). Ou simplesmente `count_if(x)`.

# @lesson id=sql-2-3 mod=2 title="Subtotais e tabelas dinâmicas: ROLLUP, CUBE, GROUPING SETS e PIVOT"

Relatórios pedem subtotais e totais gerais. Em vez de rodar três consultas e juntar com UNION, o SQL faz numa só.

## GROUPING SETS

### `GROUP BY GROUPING SETS ((a, b), (a), ())`

**Para que serve:** calcular várias agregações com chaves diferentes numa única consulta.

**Como funciona:** cada conjunto entre parênteses é um "GROUP BY" separado; os resultados são empilhados. Nas linhas de um conjunto, as colunas que não fazem parte dele aparecem como `NULL`. `()` é o total geral.

```sql
SELECT paymentMethod, product, count(*) AS vendas
FROM samples.bakehouse.sales_transactions
GROUP BY GROUPING SETS ((paymentMethod), (product), ())
ORDER BY paymentMethod NULLS LAST, product NULLS LAST
```

## ROLLUP: hierarquia de subtotais

`ROLLUP(a, b)` é o atalho para `GROUPING SETS ((a, b), (a), ())`: detalhe, subtotal por `a` e total geral. Serve para hierarquias (ano > mês, estado > cidade).

```sql
SELECT paymentMethod, product, round(sum(totalPrice), 2) AS receita
FROM samples.bakehouse.sales_transactions
WHERE product IN ('Baguete', 'Croissant')
GROUP BY ROLLUP (paymentMethod, product)
ORDER BY paymentMethod NULLS LAST, product NULLS LAST
```

## CUBE: todas as combinações

`CUBE(a, b)` calcula **todas** as combinações: `(a, b)`, `(a)`, `(b)` e `()`. Cresce rápido: com 4 colunas são 16 agrupamentos.

## Como saber se o NULL é subtotal ou dado

Se a própria coluna tiver nulos, como distinguir "NULL porque é subtotal" de "NULL que veio do dado"? A função `grouping(coluna)` devolve 1 quando a coluna foi **agregada** (é subtotal) e 0 quando é valor real:

```sql
SELECT
  CASE WHEN grouping(paymentMethod) = 1 THEN 'TOTAL' ELSE paymentMethod END AS pagamento,
  count(*) AS vendas,
  grouping(paymentMethod) AS eh_total
FROM samples.bakehouse.sales_transactions
GROUP BY CUBE (paymentMethod)
ORDER BY eh_total, pagamento
```

## PIVOT: linhas viram colunas

### `PIVOT (agregação FOR coluna IN (valores))`

**Para que serve:** montar uma "tabela dinâmica": os valores de uma coluna viram colunas.

**Como funciona:** é uma agregação condicional automática. Você lista os valores que viram colunas (o Spark precisa saber as colunas de saída antes de rodar).

```sql
SELECT * FROM (
  SELECT product, paymentMethod, totalPrice
  FROM samples.bakehouse.sales_transactions
)
PIVOT (
  sum(totalPrice) FOR paymentMethod IN ('pix', 'cartao', 'dinheiro')
)
ORDER BY product
```

Cada valor da lista vira uma coluna com esse nome (dá para renomear com `'pix' AS pix_total`). A subconsulta escolhe só as colunas que importam: toda coluna que sobra nela (aqui, `product`) vira chave de agrupamento. Esqueça isso e o PIVOT agrupa por colunas que você não queria.

O inverso, colunas virando linhas, é o `UNPIVOT`, usado para normalizar planilhas largas:

```sql norun
SELECT * FROM receitas_por_pagamento
UNPIVOT (receita FOR pagamento IN (pix, cartao, dinheiro))
```

## Na vida real

- Ferramentas de BI (Databricks AI/BI, Power BI) fazem pivot e subtotal na tela. No SQL, use para **tabelas de relatório** que precisam ser exportadas prontas, ou para gerar colunas de features em ciência de dados.
- `GROUPING SETS` substitui várias consultas e UNIONs, e lê a tabela uma vez só.

> **Pegadinha:** com `ROLLUP`, o total geral aparece como uma linha com **todas** as colunas de agrupamento nulas. Se você filtrar `WHERE paymentMethod IS NOT NULL` numa consulta por cima, some com os subtotais sem perceber.

# @module n=3 title="Combinar tabelas: joins, conjuntos e subconsultas" goal="INNER, LEFT, FULL, SEMI e ANTI JOIN, UNION, INTERSECT, EXCEPT, IN, EXISTS e subconsultas correlacionadas."

Dados de verdade vivem espalhados: vendas numa tabela, clientes noutra, lojas noutra. Este módulo ensina a juntá-las sem duplicar nem perder linhas, que é onde mora a maioria dos bugs de SQL em produção.

# @lesson id=sql-3-1 mod=3 title="JOINs: como juntar tabelas sem duplicar nem perder linhas"

## A ideia

Um JOIN combina linhas de duas tabelas que satisfazem uma condição, normalmente "a chave de uma é igual à chave da outra". Cada venda tem um `franchiseID`; a tabela de lojas tem uma linha por `franchiseID`. Juntando, cada venda ganha o nome e a cidade da loja.

## INNER JOIN

### `A JOIN B ON condição`

**Para que serve:** manter só as linhas que **têm par** nas duas tabelas.

```sql
SELECT t.transactionID, t.product, t.totalPrice, f.name AS loja, f.city
FROM samples.bakehouse.sales_transactions AS t
JOIN samples.bakehouse.sales_franchises AS f
  ON t.franchiseID = f.franchiseID
LIMIT 5
```

- `JOIN` sozinho é `INNER JOIN`.
- Os apelidos `t` e `f` tornam o código curto e evitam ambiguidade: as duas tabelas têm `franchiseID` e `city`, então `city` sem prefixo seria ambíguo.
- Quando a coluna tem o mesmo nome dos dois lados, `USING (franchiseID)` substitui o `ON` e devolve a coluna uma vez só.

## LEFT JOIN

### `A LEFT JOIN B ON condição`

**Para que serve:** manter **todas** as linhas da esquerda; as que não têm par recebem `NULL` nas colunas da direita.

**Pergunta típica:** "quais lojas **não** tiveram avaliação?" Comece pela tabela que não pode perder linhas (lojas) e faça LEFT JOIN na outra:

```sql
SELECT f.franchiseID, f.name, count(r.review_id) AS avaliacoes
FROM samples.bakehouse.sales_franchises f
LEFT JOIN samples.bakehouse.media_customer_reviews r
  ON f.franchiseID = r.franchiseID
GROUP BY f.franchiseID, f.name
ORDER BY avaliacoes, f.franchiseID
LIMIT 6
```

Repare no `count(r.review_id)`: conta só os pares reais. `count(*)` daria 1 para lojas sem avaliação, porque a linha da loja existe.

`RIGHT JOIN` é o espelho (mantém tudo da direita). Quase ninguém usa: inverta a ordem das tabelas e use LEFT, que é mais fácil de ler.

### A armadilha do filtro no LEFT JOIN

Um filtro sobre a tabela da direita no **WHERE** desfaz o LEFT JOIN, porque elimina as linhas com `NULL`. Compare:

```sql
-- filtro no ON: lojas sem avaliação positiva continuam aparecendo (com 0)
SELECT count(*) AS linhas
FROM samples.bakehouse.sales_franchises f
LEFT JOIN samples.bakehouse.media_customer_reviews r
  ON f.franchiseID = r.franchiseID AND r.review ILIKE '%perfeito%'
```

```sql
-- filtro no WHERE: virou INNER JOIN sem você perceber
SELECT count(*) AS linhas
FROM samples.bakehouse.sales_franchises f
LEFT JOIN samples.bakehouse.media_customer_reviews r
  ON f.franchiseID = r.franchiseID
WHERE r.review ILIKE '%perfeito%'
```

Regra: condições sobre a tabela "opcional" de um LEFT JOIN vão no `ON`.

## FULL OUTER JOIN

Mantém tudo dos dois lados, com `NULL` onde falta par. É a ferramenta de **reconciliação**: comparar duas fontes e achar o que só existe numa delas.

```sql
SELECT
  count(*) AS total,
  count_if(f.franchiseID IS NULL) AS so_em_avaliacoes,
  count_if(r.review_id IS NULL)   AS lojas_sem_avaliacao
FROM samples.bakehouse.sales_franchises f
FULL OUTER JOIN samples.bakehouse.media_customer_reviews r
  ON f.franchiseID = r.franchiseID
```

## Cardinalidade: o JOIN que multiplica linhas

O bug mais comum: juntar duas tabelas em que a chave **se repete dos dois lados**. Se um cliente tem 5 vendas e 3 avaliações, o JOIN por cliente gera 15 linhas, e qualquer `sum` depois disso sai inflado.

Antes de juntar, pergunte: **a chave é única em pelo menos um dos lados?** Confira:

```sql
SELECT franchiseID, count(*) AS n
FROM samples.bakehouse.sales_franchises
GROUP BY franchiseID
HAVING count(*) > 1
```

Zero linhas: `franchiseID` é único nas lojas, então o JOIN venda → loja não multiplica. Faça essa checagem sempre que juntar uma tabela que você não conhece.

## CROSS JOIN

Produto cartesiano: cada linha de A com cada linha de B, sem condição. Útil para gerar combinações (todas as lojas × todos os meses, para preencher meses sem venda com zero). Perigoso por acidente: 1 milhão × 1 milhão de linhas.

```sql
SELECT count(*) AS combinacoes
FROM (SELECT DISTINCT franchiseID FROM samples.bakehouse.sales_franchises)
CROSS JOIN (SELECT DISTINCT product FROM samples.bakehouse.sales_transactions)
```

## Juntando as peças

Receita por cidade da loja e estado do cliente, só de clientes identificados:

```sql
SELECT
  f.city  AS cidade_loja,
  c.state AS uf_cliente,
  count(*) AS vendas,
  round(sum(t.totalPrice), 2) AS receita
FROM samples.bakehouse.sales_transactions t
JOIN samples.bakehouse.sales_franchises f ON t.franchiseID = f.franchiseID
JOIN samples.bakehouse.sales_customers  c ON t.customerID  = c.customerID
GROUP BY f.city, c.state
ORDER BY receita DESC
LIMIT 8
```

## Na vida real

- Modelos dimensionais (estrela) são feitos para JOIN: uma tabela **fato** grande (vendas) com chaves para tabelas **dimensão** pequenas (lojas, clientes, produtos), cada uma com chave única.
- Num cluster, juntar uma tabela grande com uma pequena é barato (*broadcast join*: a pequena é copiada para todas as máquinas). Juntar duas grandes exige shuffle dos dois lados. Você verá isso no plano no módulo 7.

> **Pegadinha:** `NULL = NULL` não é verdadeiro, então linhas com chave nula **nunca** encontram par num JOIN. Se precisar casar nulos, use `ON a.k <=> b.k`.

# @lesson id=sql-3-2 mod=3 title="SEMI e ANTI JOIN, IN e EXISTS: existe ou não existe?"

Muitas perguntas não precisam das colunas da outra tabela, só saber **se existe** correspondência: "clientes que compraram", "lojas sem avaliação". Para isso há ferramentas melhores que o JOIN comum.

## LEFT SEMI JOIN

### `A LEFT SEMI JOIN B ON condição`

**Para que serve:** manter as linhas de A que **têm** pelo menos um par em B, sem trazer colunas de B e **sem duplicar** A, mesmo que haja vários pares.

```sql
SELECT f.franchiseID, f.name
FROM samples.bakehouse.sales_franchises f
LEFT SEMI JOIN samples.bakehouse.media_customer_reviews r
  ON f.franchiseID = r.franchiseID
ORDER BY f.franchiseID
LIMIT 5
```

Com um JOIN comum, uma loja com 4 avaliações apareceria 4 vezes. O SEMI JOIN responde a pergunta certa: "quais lojas têm avaliação".

## LEFT ANTI JOIN

### `A LEFT ANTI JOIN B ON condição`

**Para que serve:** o contrário: linhas de A que **não têm** par em B. É a forma mais clara de achar órfãos, pendências e registros novos.

```sql
SELECT f.franchiseID, f.name
FROM samples.bakehouse.sales_franchises f
LEFT ANTI JOIN samples.bakehouse.media_customer_reviews r
  ON f.franchiseID = r.franchiseID
ORDER BY f.franchiseID
```

## IN e EXISTS com subconsulta

O SQL padrão expressa o mesmo com subconsultas. Você vai encontrar os dois estilos em código alheio.

### `WHERE coluna IN (SELECT …)`

```sql
SELECT customerID, first_name, city
FROM samples.bakehouse.sales_customers
WHERE customerID IN (
  SELECT customerID FROM samples.bakehouse.sales_transactions WHERE totalPrice >= 300
)
```

### `WHERE EXISTS (SELECT … correlacionado)`

O `EXISTS` testa se a subconsulta devolve **alguma** linha. A subconsulta é **correlacionada**: usa uma coluna da consulta de fora (`c.customerID`).

```sql
SELECT c.customerID, c.first_name, c.city
FROM samples.bakehouse.sales_customers c
WHERE EXISTS (
  SELECT 1 FROM samples.bakehouse.sales_transactions t
  WHERE t.customerID = c.customerID AND t.totalPrice >= 300
)
```

O `SELECT 1` é convenção: o EXISTS não olha as colunas, só se há linha.

### NOT EXISTS em vez de NOT IN

Você viu no módulo 1 que `NOT IN` com um `NULL` na lista devolve zero linhas. `NOT EXISTS` não tem esse problema e expressa a intenção sem armadilha:

```sql
SELECT count(*) AS clientes_sem_compra_no_pix
FROM samples.bakehouse.sales_customers c
WHERE NOT EXISTS (
  SELECT 1 FROM samples.bakehouse.sales_transactions t
  WHERE t.customerID = c.customerID AND t.paymentMethod = 'pix'
)
```

> **Desempenho:** no Spark, `IN`/`EXISTS` com subconsulta são reescritos pelo otimizador como SEMI JOIN, e `NOT EXISTS` como ANTI JOIN. Escreva o que for mais legível para o seu time: o plano fica igual.

## Na vida real

- **Carga incremental**: "linhas da origem que ainda não estão no destino" é um ANTI JOIN pela chave. (O MERGE do módulo 6 faz isso e mais.)
- **Qualidade de dados**: vendas cujo `customerID` não existe na tabela de clientes (integridade referencial) são um ANTI JOIN. O Delta não garante chave estrangeira, então essa checagem é sua.

> **Pegadinha:** SEMI e ANTI só devolvem colunas da tabela **da esquerda**. `SELECT r.review FROM f LEFT SEMI JOIN r …` dá erro, porque `r` não está disponível depois do semi join.

# @lesson id=sql-3-3 mod=3 title="UNION, INTERSECT, EXCEPT e subconsultas"

## Operações de conjunto

JOIN junta tabelas **lado a lado** (mais colunas). As operações de conjunto empilham resultados **um embaixo do outro** (mais linhas). As consultas precisam ter o mesmo número de colunas, com tipos compatíveis, e as colunas são casadas **por posição**, não por nome.

### `UNION ALL` e `UNION`

```sql
SELECT 'cliente' AS origem, city FROM samples.bakehouse.sales_customers
UNION ALL
SELECT 'loja', city FROM samples.bakehouse.sales_franchises
LIMIT 5
```

- `UNION ALL` mantém tudo, inclusive repetidos. É rápido.
- `UNION` (sem ALL) remove duplicatas, o que exige um shuffle. Use só quando quiser deduplicar de propósito.

```sql
SELECT 'a' AS x UNION SELECT 'a' UNION ALL SELECT 'a'
```

### `INTERSECT` e `EXCEPT`

- `INTERSECT`: linhas que aparecem nos dois resultados.
- `EXCEPT` (ou `MINUS`): linhas do primeiro que não aparecem no segundo.

```sql
-- cidades que têm loja E clientes
SELECT city FROM samples.bakehouse.sales_franchises
INTERSECT
SELECT city FROM samples.bakehouse.sales_customers
```

```sql
-- produtos vendidos no pix que nunca foram vendidos em dinheiro
SELECT product FROM samples.bakehouse.sales_transactions WHERE paymentMethod = 'pix'
EXCEPT
SELECT product FROM samples.bakehouse.sales_transactions WHERE paymentMethod = 'dinheiro'
```

`EXCEPT` é ótimo para **testar** se duas consultas dão o mesmo resultado: `(A EXCEPT B)` e `(B EXCEPT A)` vazios significam que são iguais.

## Subconsultas

Uma subconsulta é uma consulta dentro de outra. Há três lugares onde elas aparecem.

### No FROM (tabela derivada)

O resultado da subconsulta vira uma tabela temporária para a consulta de fora:

```sql
SELECT faixa, count(*) AS vendas
FROM (
  SELECT CASE WHEN totalPrice >= 100 THEN 'alto' ELSE 'normal' END AS faixa
  FROM samples.bakehouse.sales_transactions
) AS v
GROUP BY faixa
```

Isso resolve o problema do apelido do módulo 1: o apelido `faixa`, criado dentro, pode ser usado fora.

### Escalar (devolve um único valor)

```sql
SELECT
  product,
  totalPrice,
  round(totalPrice - (SELECT avg(totalPrice) FROM samples.bakehouse.sales_transactions), 2) AS acima_da_media
FROM samples.bakehouse.sales_transactions
ORDER BY acima_da_media DESC
LIMIT 3
```

Se a subconsulta escalar devolver mais de uma linha, a consulta falha.

### Correlacionada

Referencia a consulta de fora e, conceitualmente, roda "para cada linha". Aqui: vendas acima da média **do próprio produto**.

```sql
SELECT t.transactionID, t.product, t.totalPrice
FROM samples.bakehouse.sales_transactions t
WHERE t.totalPrice > (
  SELECT avg(t2.totalPrice)
  FROM samples.bakehouse.sales_transactions t2
  WHERE t2.product = t.product
)
ORDER BY t.product
LIMIT 5
```

Funciona, mas fica difícil de ler e de otimizar quando cresce. O módulo 4 mostra o mesmo com CTE e com **função de janela** (`avg(totalPrice) OVER (PARTITION BY product)`), que é a forma que você vai usar no dia a dia.

## Na vida real

- `UNION ALL` é a forma padrão de juntar a mesma tabela vinda de fontes diferentes (vendas da loja física + vendas online) antes de padronizar.
- Para empilhar DataFrames por **nome** de coluna, e não por posição, o PySpark tem `unionByName`. Em SQL, liste as colunas na mesma ordem dos dois lados.

> **Pegadinha:** `UNION` casa colunas por posição. Se a primeira consulta tem `(id, nome)` e a segunda `(nome, id)`, o resultado mistura tudo sem erro quando os tipos são compatíveis.

# @module n=4 title="CTEs e funções de janela" goal="WITH para organizar consultas, ROW_NUMBER, RANK, QUALIFY, LAG, LEAD, acumulados e médias móveis."

Este é o módulo que separa quem "sabe SQL" de quem resolve problema de dados. As funções de janela respondem perguntas como "a maior venda de cada loja", "quanto cresceu em relação ao mês anterior" e "qual o registro mais recente de cada cliente" sem JOINs malabaristas.

# @lesson id=sql-4-1 mod=4 title="CTEs: consultas legíveis, passo a passo"

## WITH

### `WITH nome AS (consulta) SELECT … FROM nome`

**Para que serve:** dar nome a uma subconsulta e usá-la depois, como uma variável. Uma consulta complexa vira uma sequência de passos que se lê de cima para baixo.

**Como funciona:** a CTE (*Common Table Expression*) só existe durante aquela consulta. O Spark não a "executa e guarda": o otimizador junta tudo num plano só, como se você tivesse escrito subconsultas. Então CTE é uma ferramenta de **legibilidade**, sem custo de desempenho.

Compare com a subconsulta correlacionada do módulo anterior. Mesma pergunta (vendas acima da média do próprio produto), escrita em passos:

```sql
WITH media_produto AS (
  SELECT product, avg(totalPrice) AS media
  FROM samples.bakehouse.sales_transactions
  GROUP BY product
)
SELECT t.transactionID, t.product, t.totalPrice, round(m.media, 2) AS media_do_produto
FROM samples.bakehouse.sales_transactions t
JOIN media_produto m ON t.product = m.product
WHERE t.totalPrice > m.media
ORDER BY t.product, t.totalPrice DESC
LIMIT 6
```

## Várias CTEs em sequência

Separe por vírgula. Cada CTE pode usar as anteriores. Este é o formato de quase todo SQL de transformação bem escrito:

```sql
WITH
vendas AS (                       -- 1. só o que interessa, já limpo
  SELECT franchiseID, CAST(dateTime AS DATE) AS dia, totalPrice
  FROM samples.bakehouse.sales_transactions
  WHERE totalPrice IS NOT NULL
),
por_loja AS (                     -- 2. agrega
  SELECT franchiseID, count(*) AS vendas, sum(totalPrice) AS receita
  FROM vendas
  GROUP BY franchiseID
),
media_geral AS (                  -- 3. referência
  SELECT avg(receita) AS media FROM por_loja
)
SELECT                            -- 4. resultado final
  f.name AS loja,
  p.vendas,
  round(p.receita, 2) AS receita,
  round(100 * (p.receita / m.media - 1), 1) AS pct_vs_media
FROM por_loja p
CROSS JOIN media_geral m
JOIN samples.bakehouse.sales_franchises f ON f.franchiseID = p.franchiseID
ORDER BY p.receita DESC
LIMIT 5
```

Repare no `CROSS JOIN` com uma CTE de **uma linha só**: é o jeito simples de "colar" um valor de referência em todas as linhas.

## Boas práticas que times cobram

- Uma CTE, uma responsabilidade: filtrar, depois juntar, depois agregar.
- Nomes que dizem o que a CTE contém (`vendas_validas`, `receita_por_loja`), não `t1`, `aux`, `temp`.
- Para depurar, troque o SELECT final por `SELECT * FROM nome_da_cte` e veja um passo de cada vez.

## CTE ou view ou tabela?

| | Vive até | Quando usar |
|---|---|---|
| CTE | o fim da consulta | organizar uma consulta |
| `TEMP VIEW` | o fim da sessão | reaproveitar entre várias consultas do mesmo notebook |
| `VIEW` | até ser apagada | lógica compartilhada, com permissão no Unity Catalog |
| tabela | até ser apagada | resultado materializado, caro de recalcular |

```sql
CREATE OR REPLACE TEMP VIEW vendas_limpas AS
SELECT transactionID, franchiseID, product, totalPrice, CAST(dateTime AS DATE) AS dia
FROM samples.bakehouse.sales_transactions
WHERE totalPrice > 0
```

```sql
SELECT dia, count(*) AS vendas FROM vendas_limpas GROUP BY dia ORDER BY vendas DESC LIMIT 3
```

## Na vida real

- Ferramentas como **dbt** e os **pipelines declarativos do Lakeflow** são basicamente "uma CTE por arquivo": cada passo vira uma tabela ou view com nome, testada separadamente.
- Code review de SQL quase sempre pede "quebra em CTEs". Uma consulta de 80 linhas sem CTE é difícil de revisar.

> **Pegadinha:** uma CTE usada duas vezes na mesma consulta pode ser **calculada duas vezes**, porque o Spark não materializa CTEs por padrão. Se ela for cara e reutilizada muitas vezes, materialize numa tabela.

# @lesson id=sql-4-2 mod=4 title="Funções de janela de ranking: ROW_NUMBER, RANK e QUALIFY"

## O que é uma janela

Uma agregação com `GROUP BY` **colapsa** as linhas: de 400 vendas para 12 produtos. Uma **função de janela** calcula sobre um grupo de linhas, mas **mantém todas as linhas**. Cada venda continua lá, e ganha uma coluna nova calculada olhando para as "vizinhas".

```sql
SELECT
  transactionID,
  product,
  totalPrice,
  round(avg(totalPrice) OVER (PARTITION BY product), 2) AS media_do_produto,
  count(*) OVER (PARTITION BY product)                  AS vendas_do_produto
FROM samples.bakehouse.sales_transactions
ORDER BY product
LIMIT 6
```

A sintaxe: `função(...) OVER (PARTITION BY … ORDER BY … frame)`.

- `PARTITION BY`: divide em grupos (como o GROUP BY, mas sem colapsar). Sem ele, a janela é a tabela inteira.
- `ORDER BY`: ordena dentro de cada grupo. Obrigatório para ranking e para `lag`/`lead`.
- *frame*: quais linhas entram no cálculo (próxima lição).

## Funções de ranking

```sql
SELECT
  product,
  totalPrice,
  row_number() OVER (ORDER BY totalPrice DESC) AS row_number,
  rank()       OVER (ORDER BY totalPrice DESC) AS rank,
  dense_rank() OVER (ORDER BY totalPrice DESC) AS dense_rank
FROM samples.bakehouse.sales_transactions
ORDER BY totalPrice DESC
LIMIT 6
```

Olhe os empates:

- `row_number()`: 1, 2, 3, 4… sempre único. Empates recebem números diferentes, **em ordem arbitrária**.
- `rank()`: empatados recebem o mesmo número, e o próximo **pula** (1, 1, 1, 4).
- `dense_rank()`: empatados recebem o mesmo número, sem pular (1, 1, 1, 2).

Também existem `ntile(n)` (divide em n faixas de tamanho parecido, como quartis) e `percent_rank()`.

## Top N por grupo

A pergunta clássica: as 2 maiores vendas **de cada produto**. Numere dentro de cada produto e filtre:

```sql
WITH numeradas AS (
  SELECT product, transactionID, totalPrice,
         row_number() OVER (PARTITION BY product ORDER BY totalPrice DESC) AS posicao
  FROM samples.bakehouse.sales_transactions
)
SELECT * FROM numeradas
WHERE posicao <= 2
ORDER BY product, posicao
LIMIT 8
```

Por que a CTE? Porque funções de janela são calculadas na fase do SELECT, **depois** do WHERE. Não dá para escrever `WHERE row_number() OVER (…) <= 2`.

## QUALIFY: o WHERE das janelas

O Databricks tem uma cláusula feita para isso. O `QUALIFY` filtra **depois** que as janelas foram calculadas, e dispensa a CTE:

```sql
SELECT product, transactionID, totalPrice
FROM samples.bakehouse.sales_transactions
QUALIFY row_number() OVER (PARTITION BY product ORDER BY totalPrice DESC) = 1
ORDER BY totalPrice DESC
```

## Deduplicação: o uso número 1 em engenharia de dados

Dados chegam duplicados: a mesma venda reenviada, o mesmo cliente com várias versões do cadastro. O padrão para ficar com **a versão mais recente de cada chave** é:

```sql
CREATE OR REPLACE TEMP VIEW cadastro_bruto AS
SELECT * FROM VALUES
  (1, 'Ana',   'Recife',    TIMESTAMP'2025-01-01 10:00:00'),
  (1, 'Ana',   'Olinda',    TIMESTAMP'2025-03-01 09:00:00'),
  (2, 'Bruno', 'Natal',     TIMESTAMP'2025-02-01 08:00:00'),
  (2, 'Bruno', 'Natal',     TIMESTAMP'2025-02-01 08:00:00'),
  (3, 'Caio',  'Fortaleza', TIMESTAMP'2025-01-15 12:00:00')
AS t(id_cliente, nome, cidade, atualizado_em)
```

```sql
SELECT id_cliente, nome, cidade, atualizado_em
FROM cadastro_bruto
QUALIFY row_number() OVER (PARTITION BY id_cliente ORDER BY atualizado_em DESC) = 1
ORDER BY id_cliente
```

Use `row_number()` (e não `rank`) para garantir **exatamente uma** linha por chave, mesmo com empate total, como o Bruno duplicado.

## Na vida real

- Esse padrão de dedup aparece na camada **silver** de quase todo pipeline, normalmente antes de um MERGE (módulo 6).
- Num cluster, `PARTITION BY x` faz um **shuffle** por `x`. Uma janela **sem** PARTITION BY manda a tabela inteira para uma única tarefa: em tabela grande, isso trava o job. O Spark até avisa no log: "No Partition Defined for Window operation!".

> **Pegadinha:** com empate no ORDER BY, `row_number()` escolhe uma das linhas empatadas de forma **não determinística**. Se a escolha importa, acrescente um critério de desempate: `ORDER BY atualizado_em DESC, id_versao DESC`.

# @lesson id=sql-4-3 mod=4 title="Janelas de análise: LAG, LEAD, acumulados e médias móveis"

## LAG e LEAD: olhar a linha anterior e a próxima

### `lag(coluna, n, padrão) OVER (…)` e `lead(…)`

**Para que serve:** comparar uma linha com a anterior (`lag`) ou a seguinte (`lead`) na ordem definida. É a base de variação mês a mês, tempo entre eventos e detecção de mudança.

```sql
WITH mensal AS (
  SELECT date_trunc('MONTH', dateTime) AS mes, round(sum(totalPrice), 2) AS receita
  FROM samples.bakehouse.sales_transactions
  GROUP BY 1
)
SELECT
  mes,
  receita,
  lag(receita) OVER (ORDER BY mes) AS receita_mes_anterior,
  round(100 * (receita / lag(receita) OVER (ORDER BY mes) - 1), 1) AS variacao_pct
FROM mensal
ORDER BY mes
```

O primeiro mês não tem anterior: `lag` devolve `NULL`. O terceiro argumento troca o padrão: `lag(receita, 1, 0)`.

Tempo entre compras do mesmo cliente:

```sql
SELECT
  customerID,
  dateTime,
  lag(dateTime) OVER (PARTITION BY customerID ORDER BY dateTime) AS compra_anterior,
  datediff(dateTime, lag(dateTime) OVER (PARTITION BY customerID ORDER BY dateTime)) AS dias_desde_anterior
FROM samples.bakehouse.sales_transactions
WHERE customerID IN (1, 2)
ORDER BY customerID, dateTime
LIMIT 8
```

## Agregações com ORDER BY: acumulados

Quando você põe `ORDER BY` numa janela de agregação, ela passa a ser **acumulada**: soma do início do grupo até a linha atual.

```sql
WITH diario AS (
  SELECT CAST(dateTime AS DATE) AS dia, sum(totalPrice) AS receita
  FROM samples.bakehouse.sales_transactions
  GROUP BY 1
)
SELECT
  dia,
  round(receita, 2) AS receita,
  round(sum(receita) OVER (ORDER BY dia), 2) AS receita_acumulada,
  round(sum(receita) OVER (PARTITION BY date_trunc('MONTH', dia) ORDER BY dia), 2) AS acumulada_no_mes
FROM diario
ORDER BY dia
LIMIT 8
```

## O frame: quais linhas entram na conta

O *frame* define a janela deslizante. A forma explícita:

```text
ROWS BETWEEN <início> AND <fim>
  UNBOUNDED PRECEDING   desde a primeira linha do grupo
  n PRECEDING           n linhas antes
  CURRENT ROW           a linha atual
  n FOLLOWING           n linhas depois
  UNBOUNDED FOLLOWING   até a última linha do grupo
```

Média móvel de 7 dias (a linha atual e as 6 anteriores), que suaviza o ruído diário:

```sql
WITH diario AS (
  SELECT CAST(dateTime AS DATE) AS dia, sum(totalPrice) AS receita
  FROM samples.bakehouse.sales_transactions
  GROUP BY 1
)
SELECT
  dia,
  round(receita, 2) AS receita,
  round(avg(receita) OVER (ORDER BY dia ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS media_movel_7
FROM diario
ORDER BY dia
LIMIT 10
```

`ROWS` conta **linhas**. Se faltar um dia sem vendas, "6 linhas antes" pode significar 8 dias. Para janelas por **valor** (os últimos 7 dias de calendário), o SQL tem `RANGE BETWEEN INTERVAL 6 DAYS PRECEDING AND CURRENT ROW`, ou você preenche os dias faltantes antes (com um CROSS JOIN com o calendário).

> **Padrão escondido:** com `ORDER BY` e sem frame explícito, o padrão é `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`. Com `RANGE`, linhas **empatadas** no ORDER BY entram juntas: duas vendas no mesmo horário recebem o mesmo acumulado. Se isso surpreender, escreva `ROWS` explicitamente.

## Participação no total

Janela sem PARTITION BY e sem ORDER BY = o total da tabela. Isso dá participação percentual numa linha só, inclusive **por cima de um GROUP BY**:

```sql
SELECT
  product,
  round(sum(totalPrice), 2) AS receita,
  round(100 * sum(totalPrice) / sum(sum(totalPrice)) OVER (), 1) AS pct_do_total
FROM samples.bakehouse.sales_transactions
GROUP BY product
ORDER BY receita DESC
LIMIT 5
```

O `sum(sum(totalPrice)) OVER ()` parece estranho: o `sum` de dentro é a agregação do GROUP BY; o de fora é a janela somando os resultados de todos os grupos.

## Juntando as peças

Painel mensal por loja: receita, posição no mês, variação contra o mês anterior e acumulado no ano.

```sql
WITH mensal AS (
  SELECT franchiseID, date_trunc('MONTH', dateTime) AS mes, sum(totalPrice) AS receita
  FROM samples.bakehouse.sales_transactions
  GROUP BY ALL
)
SELECT
  franchiseID,
  mes,
  round(receita, 2) AS receita,
  dense_rank() OVER (PARTITION BY mes ORDER BY receita DESC) AS posicao_no_mes,
  round(receita - lag(receita) OVER (PARTITION BY franchiseID ORDER BY mes), 2) AS dif_mes_anterior,
  round(sum(receita) OVER (PARTITION BY franchiseID ORDER BY mes), 2) AS acumulado
FROM mensal
WHERE franchiseID IN (1, 2)
ORDER BY franchiseID, mes
```

## Na vida real

- Métricas de produto (retenção, churn, tempo até a segunda compra) são quase todas `lag`/`lead` e acumulados.
- **SCD tipo 2** (histórico de versões de um cadastro) usa `lead(data_inicio) OVER (PARTITION BY chave ORDER BY data_inicio)` para calcular a data de fim de cada versão.

> **Pegadinha:** `lag` olha a linha anterior **na ordem da janela**, não na ordem do resultado. Se você esquecer o `PARTITION BY customerID`, o "anterior" do primeiro registro de um cliente é o último registro do cliente anterior.

# @module n=5 title="Datas, textos e tipos complexos" goal="Funções de data e hora, strings e regex, ARRAY, STRUCT, MAP, JSON e funções de ordem superior."

Limpeza de dados é 80% deste módulo: datas em formatos diferentes, textos sujos, JSON aninhado vindo de APIs. As funções aqui são as que você vai pesquisar menos depois de praticar.

# @lesson id=sql-5-1 mod=5 title="Datas e horários"

## Tipos: DATE e TIMESTAMP

- `DATE`: só o dia (`2025-03-09`).
- `TIMESTAMP`: dia e hora, com fuso. No Databricks, o valor é guardado em UTC e mostrado no fuso da sessão (`spark.sql.session.timeZone`).
- `TIMESTAMP_NTZ`: dia e hora **sem** fuso, para quando o dado já vem "na hora local" e não deve ser convertido.

Literais: `DATE'2025-01-31'` e `TIMESTAMP'2025-01-31 08:30:00'`.

## Extrair partes

```sql
SELECT
  dateTime,
  CAST(dateTime AS DATE)        AS dia,
  year(dateTime)                AS ano,
  month(dateTime)               AS mes,
  dayofweek(dateTime)           AS dia_semana_num,
  date_format(dateTime, 'EEEE') AS dia_semana,
  hour(dateTime)                AS hora,
  quarter(dateTime)             AS trimestre,
  extract(YEAR FROM dateTime)   AS ano_extract
FROM samples.bakehouse.sales_transactions
LIMIT 3
```

`dayofweek` devolve 1 para **domingo** e 7 para sábado. Confira sempre: cada sistema numera de um jeito.

## Formatar e converter texto

`date_format(data, padrão)` vira texto; `to_date(texto, padrão)` e `to_timestamp(texto, padrão)` fazem o caminho inverso. Os padrões mais usados: `yyyy` ano, `MM` mês, `dd` dia, `HH` hora (0-23), `mm` minuto, `ss` segundo, `EEEE` nome do dia.

```sql
SELECT
  date_format(TIMESTAMP'2025-03-09 14:05:00', 'dd/MM/yyyy HH:mm') AS formato_br,
  to_date('31/01/2025', 'dd/MM/yyyy')                           AS de_texto_br,
  to_timestamp('2025-01-31 08:30', 'yyyy-MM-dd HH:mm')          AS de_texto_ts,
  to_date('2025-13-45')                                         AS data_invalida
```

> **Pegadinha clássica:** `mm` é **minuto** e `MM` é **mês**. `date_format(d, 'dd/mm/yyyy')` produz algo como `09/05/2025` com o minuto no lugar do mês, sem erro.

## Aritmética de datas

```sql
SELECT
  date_add(DATE'2025-01-31', 1)                    AS mais_um_dia,
  add_months(DATE'2025-01-31', 1)                  AS mais_um_mes,
  last_day(DATE'2025-02-10')                       AS fim_do_mes,
  datediff(DATE'2025-03-01', DATE'2025-01-01')     AS dias_entre,
  months_between(DATE'2025-03-01', DATE'2025-01-01') AS meses_entre,
  DATE'2025-01-31' + INTERVAL 1 MONTH              AS com_interval,
  timestampdiff(HOUR, TIMESTAMP'2025-01-01 08:00:00', TIMESTAMP'2025-01-02 10:00:00') AS horas
```

Repare: `add_months('2025-01-31', 1)` dá **28 de fevereiro**, não 31 nem 3 de março. O Spark ajusta para o último dia válido.

## Truncar: agrupar por período

`date_trunc(unidade, ts)` "arredonda para baixo" até o início do período: é a forma padrão de agrupar por mês, semana ou hora.

```sql
SELECT
  date_trunc('WEEK', dateTime) AS semana,
  count(*) AS vendas
FROM samples.bakehouse.sales_transactions
GROUP BY 1
ORDER BY 1
LIMIT 4
```

A semana começa na **segunda-feira** no Spark.

## Gerar um calendário

Relatórios precisam mostrar dias **sem venda** com zero. Gere todos os dias com `sequence` + `explode` e faça LEFT JOIN nas vendas:

```sql
WITH calendario AS (
  SELECT explode(sequence(DATE'2025-01-01', DATE'2025-01-10')) AS dia
),
vendas AS (
  SELECT CAST(dateTime AS DATE) AS dia, count(*) AS n
  FROM samples.bakehouse.sales_transactions
  GROUP BY 1
)
SELECT c.dia, coalesce(v.n, 0) AS vendas
FROM calendario c
LEFT JOIN vendas v ON c.dia = v.dia
ORDER BY c.dia
```

## Na vida real

- Guarde datas como `DATE`/`TIMESTAMP`, nunca como texto. Texto `'09/03/2025'` não ordena, não filtra por intervalo e não particiona direito.
- Defina o fuso da sessão no início dos notebooks que geram relatórios (`SET TIME ZONE 'America/Sao_Paulo'`) para que "o dia" seja o dia do negócio, e não o dia em UTC.

> **Pegadinha:** `CAST(dateTime AS DATE)` pega o dia **no fuso da sessão**. Uma venda às 23h em São Paulo é dia seguinte em UTC. Se o relatório "perdeu" vendas da noite, desconfie do fuso.

# @lesson id=sql-5-2 mod=5 title="Textos e expressões regulares"

## As funções de texto do dia a dia

```sql
SELECT
  concat_ws(' ', first_name, last_name)           AS nome_completo,
  upper(city)                                     AS cidade_maiuscula,
  initcap(lower('ANA MARIA'))                     AS capitalizado,
  length(first_name)                              AS tamanho,
  substring(email_address, 1, 5)                  AS primeiros_5,
  split_part(email_address, '@', 2)               AS dominio,
  lpad(CAST(customerID AS STRING), 6, '0')        AS codigo,
  replace(city, ' ', '_')                         AS sem_espaco,
  instr(email_address, '@')                       AS posicao_arroba
FROM samples.bakehouse.sales_customers
LIMIT 3
```

Detalhes que importam:

- `substring(texto, início, tamanho)` começa em **1**, não em 0.
- `concat(a, b)` devolve `NULL` se qualquer parte for nula. `concat_ws(separador, …)` **ignora** os nulos: prefira para montar nomes e endereços.
- `split(texto, sep)` devolve um **array**; `split_part(texto, sep, n)` devolve direto o n-ésimo pedaço (começando em 1).

## Limpeza: trim, lower e comparação

Dados digitados por pessoas chegam com espaço sobrando e maiúsculas aleatórias. Normalize **antes** de comparar ou agrupar:

```sql
SELECT
  trim('  Recife ')                      AS sem_espacos,
  lower(trim('  RECIFE ')) = 'recife'    AS iguais_depois_de_limpar,
  translate('São João', 'ãÃ', 'aA')      AS sem_til
```

## Expressões regulares

Quando o padrão é complexo, use regex. As três funções principais:

### `regexp_extract(texto, padrão, grupo)`

Extrai o trecho que casa com um **grupo** (parte entre parênteses) do padrão.

```sql
SELECT
  regexp_extract('Pedido #12345 entregue', '#(\\d+)', 1)                     AS numero_pedido,
  regexp_extract('cliente: ana@exemplo.com', '([\\w.]+)@([\\w.]+)', 2)        AS dominio
```

No SQL do Databricks, a barra invertida dentro de string precisa ser **dobrada**: `\\d` é o `\d` da regex (dígito).

### `regexp_replace(texto, padrão, substituto)`

```sql
SELECT
  regexp_replace('(81) 99999-0000', '[^0-9]', '')   AS so_digitos,
  regexp_replace('a   b    c', '\\s+', ' ')          AS espacos_unicos
```

### `RLIKE` / `regexp_like`: testar

```sql
SELECT email_address, email_address RLIKE '^[^@]+@[^@]+\\.[a-z]+$' AS email_valido
FROM samples.bakehouse.sales_customers
LIMIT 3
```

Um mini-guia de regex: `.` qualquer caractere, `\d` dígito, `\w` letra/dígito/_, `\s` espaço, `[abc]` um de, `[^abc]` nenhum de, `*` 0 ou mais, `+` 1 ou mais, `?` opcional, `^` início, `$` fim, `( )` grupo.

## Hash e mascaramento

Para chaves técnicas ou para não expor dado pessoal, use hash:

```sql
SELECT
  email_address,
  sha2(lower(trim(email_address)), 256) AS email_hash
FROM samples.bakehouse.sales_customers
LIMIT 2
```

O mesmo e-mail gera sempre o mesmo hash, então dá para juntar tabelas pelo hash sem ver o e-mail.

## Juntando as peças

Padronizar um cadastro sujo:

```sql
WITH bruto AS (
  SELECT * FROM VALUES
    ('  ANA maria  ', 'ANA@Exemplo.com ', '(81) 98888-1111'),
    ('bruno SOUZA',   'bruno@exemplo',    '81 3333 2222')
  AS t(nome, email, telefone)
)
SELECT
  initcap(lower(trim(nome)))                                    AS nome,
  lower(trim(email))                                            AS email,
  lower(trim(email)) RLIKE '^[^@]+@[^@]+\\.[a-z]+$'             AS email_valido,
  regexp_replace(telefone, '[^0-9]', '')                        AS telefone
FROM bruto
```

## Na vida real

- A limpeza fica na camada **silver**. Guarde também o valor bruto na bronze: se a regra de limpeza estiver errada, você reprocessa.
- Regex é lenta em volumes enormes. Se `LIKE 'abc%'` resolve, prefira.

> **Pegadinha:** `split('a.b.c', '.')` **não** separa por ponto: o segundo argumento é uma regex, e `.` significa "qualquer caractere". Use `split('a.b.c', '\\.')`.

# @lesson id=sql-5-3 mod=5 title="ARRAY, STRUCT, MAP, JSON e funções de ordem superior"

O Delta guarda tipos **aninhados**: uma coluna pode conter uma lista, um objeto ou um dicionário. Dados de APIs, eventos e logs chegam assim.

## ARRAY: uma lista na célula

```sql
SELECT
  array(10, 20, 30)                        AS lista,
  size(array(10, 20, 30))                  AS tamanho,
  array(10, 20, 30)[0]                     AS primeiro_base_0,
  element_at(array(10, 20, 30), 1)         AS primeiro_base_1,
  array_contains(array('a', 'b'), 'b')     AS contem,
  array_distinct(array(1, 1, 2))           AS sem_repetir,
  array_join(array('a', 'b', 'c'), ' | ')  AS como_texto
```

`[0]` começa em **0**; `element_at` começa em **1**. Sim, é confuso. Escolha um e use sempre.

Arrays aparecem muito como resultado de agregação:

```sql
SELECT customerID, collect_set(product) AS produtos, size(collect_set(product)) AS qtd_produtos
FROM samples.bakehouse.sales_transactions
GROUP BY customerID
ORDER BY qtd_produtos DESC
LIMIT 3
```

### `explode`: uma linha por elemento

O caminho inverso: transformar cada elemento do array numa linha.

```sql
SELECT 'pedido 1' AS pedido, explode(array('Baguete', 'Croissant', 'Café')) AS item
```

Se o array estiver vazio ou nulo, `explode` **some com a linha**. `explode_outer` mantém a linha com `NULL`.

## STRUCT: um objeto com campos

```sql
CREATE OR REPLACE TABLE main.default.clientes_struct AS
SELECT
  customerID,
  named_struct('cidade', city, 'uf', state) AS endereco,
  array(first_name, last_name)              AS nomes
FROM samples.bakehouse.sales_customers
```

```sql
DESCRIBE main.default.clientes_struct
```

Acesse campos com ponto:

```sql
SELECT customerID, endereco.cidade, endereco.uf, nomes[0] AS primeiro_nome
FROM main.default.clientes_struct
WHERE endereco.uf = 'PE'
```

## MAP: chave → valor

```sql
SELECT m['pix'] AS valor_pix, map_keys(m) AS chaves, map_values(m) AS valores
FROM (SELECT map('pix', 10, 'cartao', 5) AS m)
```

Use MAP quando as chaves variam de linha para linha (atributos livres, tags). Quando os campos são fixos, STRUCT é melhor: tem tipo por campo e é mais eficiente.

## JSON em texto

Muita coisa chega como **texto JSON**. Há três formas de ler:

```sql
WITH eventos AS (
  SELECT '{"cliente":{"nome":"Ana","uf":"PE"},"itens":[{"sku":"A1","qtd":2},{"sku":"B2","qtd":5}]}' AS payload
)
SELECT
  payload:cliente.nome           AS nome,          -- 1. operador ':' do Databricks
  payload:itens[1].qtd::INT      AS qtd_item_2,
  get_json_object(payload, '$.cliente.uf') AS uf   -- 2. JSONPath
FROM eventos
```

1. **`coluna:caminho`**: sintaxe do Databricks, a mais curta. Devolve texto; converta com `::tipo`.
2. **`get_json_object(coluna, '$.caminho')`**: padrão do Spark.
3. **`from_json(coluna, schema)`**: converte o texto num STRUCT tipado. É o melhor quando você vai usar vários campos ou gravar numa tabela.

```sql
WITH eventos AS (
  SELECT '{"nome":"Ana","idade":30}' AS payload
),
lido AS (
  SELECT from_json(payload, 'nome STRING, idade INT') AS p FROM eventos
)
SELECT p.nome, p.idade + 1 AS idade_ano_que_vem FROM lido
```

`to_json(struct)` faz o caminho inverso, e `schema_of_json('{…}')` sugere o schema a partir de um exemplo.

## Funções de ordem superior

Para mexer **dentro** de um array sem explodir e reagrupar, use funções que recebem uma **lambda** (`x -> expressão`):

```sql
SELECT
  transform(array(1, 2, 3), x -> x * 10)                 AS vezes_dez,
  filter(array(1, 2, 3, 4), x -> x % 2 = 0)              AS pares,
  exists(array(1, 2, 3), x -> x > 2)                     AS algum_maior_que_2,
  forall(array(1, 2, 3), x -> x > 0)                     AS todos_positivos,
  aggregate(array(1, 2, 3), 0, (acc, x) -> acc + x)      AS soma
```

São mais rápidas e mais legíveis que `explode` + `GROUP BY` + `collect_list`, porque não multiplicam linhas.

## Juntando as peças

Pedidos com itens em JSON: total por pedido calculado dentro do array.

```sql
WITH pedidos AS (
  SELECT * FROM VALUES
    (1, '[{"sku":"A1","qtd":2,"preco":8.0},{"sku":"B2","qtd":1,"preco":39.9}]'),
    (2, '[{"sku":"A1","qtd":10,"preco":8.0}]')
  AS t(id_pedido, itens_json)
),
tipado AS (
  SELECT id_pedido, from_json(itens_json, 'ARRAY<STRUCT<sku: STRING, qtd: INT, preco: DOUBLE>>') AS itens
  FROM pedidos
)
SELECT
  id_pedido,
  size(itens)                                                AS qtd_itens,
  aggregate(itens, 0D, (acc, i) -> acc + i.qtd * i.preco)    AS total,
  transform(itens, i -> i.sku)                               AS skus
FROM tipado
```

O `0D` é o literal zero do tipo DOUBLE: o acumulador precisa ter o mesmo tipo do resultado.

## Na vida real

- Na bronze, guarde o JSON como chegou (texto ou `VARIANT`, o tipo semiestruturado do Databricks). Na silver, converta para STRUCT/colunas com `from_json`, com schema explícito.
- `explode` em array grande multiplica linhas: 1 milhão de pedidos × 20 itens = 20 milhões de linhas. Às vezes é o que você quer (tabela de itens); às vezes `aggregate`/`filter` resolvem sem explodir.

> **Pegadinha:** o operador `:` devolve **texto**. `payload:qtd > 10` compara texto com número e pode dar resultado estranho ('9' > '10' em texto). Converta: `payload:qtd::INT > 10`.

# @module n=6 title="Criar e alterar dados no Databricks" goal="CREATE TABLE, CTAS, constraints, views, INSERT, UPDATE, DELETE, MERGE, time travel, funções SQL e parâmetros."

Até aqui você só leu dados. Engenharia de dados é **escrever**: criar tabelas, carregar, corrigir e manter histórico. No Databricks, toda tabela gerenciada é **Delta**: cada escrita vira uma versão, com transação ACID e possibilidade de voltar no tempo.

# @lesson id=sql-6-1 mod=6 title="Criar tabelas e views: DDL no Unity Catalog"

## Onde criar

Tudo mora em `catálogo.schema.objeto`. Crie um schema seu para os exercícios deste módulo:

```sql
CREATE SCHEMA IF NOT EXISTS main.curso_sql COMMENT 'Exercícios do curso de SQL'
```

```sql
USE main.curso_sql
```

Depois do `USE`, nomes curtos (`produtos`) são resolvidos em `main.curso_sql`.

## CREATE TABLE com schema explícito

```sql
CREATE OR REPLACE TABLE main.curso_sql.produtos (
  id            INT NOT NULL,
  nome          STRING,
  preco         DECIMAL(10,2),
  categoria     STRING,
  atualizado_em TIMESTAMP,
  CONSTRAINT preco_positivo CHECK (preco > 0)
)
COMMENT 'Catálogo de produtos da padaria'
```

- `CREATE OR REPLACE` recria a tabela **mantendo o histórico** do Delta (a substituição vira uma nova versão). `CREATE TABLE IF NOT EXISTS` não mexe se já existir.
- `NOT NULL` e `CHECK` são **garantidos** pelo Delta: uma escrita que viola a regra falha inteira.
- `COMMENT` em tabela e colunas não é enfeite: aparece no Catalog Explorer e é usado pelo assistente de IA do Databricks para entender seus dados.

## CTAS: criar a partir de uma consulta

`CREATE TABLE … AS SELECT` cria e preenche numa só instrução, com o schema inferido da consulta. É a forma mais comum de criar tabelas derivadas (silver, gold):

```sql
CREATE OR REPLACE TABLE main.curso_sql.receita_diaria AS
SELECT CAST(dateTime AS DATE) AS dia, franchiseID, round(sum(totalPrice), 2) AS receita, count(*) AS vendas
FROM samples.bakehouse.sales_transactions
GROUP BY ALL
```

```sql
DESCRIBE main.curso_sql.receita_diaria
```

Para mudar um tipo no CTAS, faça `CAST` na consulta: `CAST(sum(totalPrice) AS DECIMAL(18,2)) AS receita`.

## Colunas de identidade

Para gerar uma chave substituta crescente:

```sql
CREATE OR REPLACE TABLE main.curso_sql.eventos (
  id   BIGINT GENERATED ALWAYS AS IDENTITY,
  tipo STRING,
  em   TIMESTAMP
)
```

```sql
INSERT INTO main.curso_sql.eventos (tipo, em) VALUES ('login', current_timestamp()), ('compra', current_timestamp())
```

```sql
SELECT * FROM main.curso_sql.eventos
```

Os valores são únicos e crescentes, mas **não necessariamente consecutivos**: num cluster, cada tarefa reserva um bloco de números.

## Alterar uma tabela

```sql
ALTER TABLE main.curso_sql.produtos ADD COLUMN estoque INT COMMENT 'unidades em estoque'
```

```sql
COMMENT ON TABLE main.curso_sql.produtos IS 'Produtos ativos da padaria'
```

Outros comandos úteis: `ALTER TABLE … RENAME COLUMN` (exige *column mapping*), `ALTER TABLE … ALTER COLUMN … SET NOT NULL`, `ALTER TABLE … DROP CONSTRAINT`.

## Views

Uma **view** guarda a **consulta**, não os dados: toda leitura reexecuta a consulta sobre os dados atuais.

```sql
CREATE OR REPLACE VIEW main.curso_sql.top_dias AS
SELECT dia, sum(receita) AS receita
FROM main.curso_sql.receita_diaria
GROUP BY dia
ORDER BY receita DESC
LIMIT 5
```

```sql
SELECT * FROM main.curso_sql.top_dias
```

| | Guarda | Atualiza | Uso típico |
|---|---|---|---|
| `VIEW` | a consulta | sempre na leitura | expor um recorte com permissão própria |
| `TEMP VIEW` | a consulta, só na sessão | sempre na leitura | passos intermediários de um notebook |
| `MATERIALIZED VIEW` | o resultado | no refresh (incremental quando possível) | agregações caras consultadas muitas vezes |
| tabela (CTAS) | o resultado | quando você reescreve | camadas silver e gold |

## Na vida real

- **Tabela gerenciada × externa:** gerenciada (o padrão) tem os arquivos no armazenamento do Unity Catalog, que cuida de tudo, inclusive apagar os arquivos no `DROP`. Externa (`LOCATION 's3://…'`) aponta para um caminho seu e o `DROP` só remove o registro.
- Views são a ferramenta de **governança** mais simples: dê `SELECT` na view para analistas sem dar acesso à tabela de origem.

> **Pegadinha:** `CREATE OR REPLACE TABLE` e `DROP` + `CREATE` não são iguais. O `REPLACE` mantém o histórico e as permissões; o `DROP` apaga tudo e quem lia a tabela perde o acesso.

# @lesson id=sql-6-2 mod=6 title="INSERT, UPDATE, DELETE e MERGE: mudar dados com segurança"

Prepare a tabela desta lição. O `DROP` antes garante um histórico novo, começando na versão 0, para os números de versão do fim da lição baterem:

```sql
DROP TABLE IF EXISTS main.curso_sql.produtos
```

```sql
CREATE TABLE main.curso_sql.produtos (
  id INT NOT NULL, nome STRING, preco DECIMAL(10,2), categoria STRING, atualizado_em TIMESTAMP,
  CONSTRAINT preco_positivo CHECK (preco > 0)
)
```

## INSERT

```sql
INSERT INTO main.curso_sql.produtos VALUES
  (1, 'Baguete',   8.00, 'pães', current_timestamp()),
  (2, 'Croissant', 9.50, 'pães', current_timestamp())
```

Listar as colunas deixa o INSERT imune a mudanças na ordem e permite omitir colunas (que ficam nulas):

```sql
INSERT INTO main.curso_sql.produtos (id, nome, preco) VALUES (3, 'Kombucha', 15.50)
```

A constraint em ação: esta escrita falha **inteira**, nenhuma linha entra.

```sql
INSERT INTO main.curso_sql.produtos (id, nome, preco) VALUES (4, 'Brinde', 0), (5, 'Café', 39.90)
```

`INSERT INTO … SELECT …` insere o resultado de uma consulta, e `INSERT OVERWRITE` **substitui** todo o conteúdo (ou só as partições/linhas indicadas com `REPLACE WHERE`).

## UPDATE e DELETE

```sql
UPDATE main.curso_sql.produtos SET categoria = 'bebidas' WHERE id = 3
```

```sql
DELETE FROM main.curso_sql.produtos WHERE id = 2
```

```sql
SELECT id, nome, preco, categoria FROM main.curso_sql.produtos ORDER BY id
```

Sem `WHERE`, o UPDATE e o DELETE atingem **todas** as linhas. Antes de rodar um em produção, rode o `SELECT … WHERE` com a mesma condição e confira quantas linhas vêm.

## MERGE: o upsert

### `MERGE INTO destino USING origem ON chave WHEN MATCHED … WHEN NOT MATCHED …`

**Para que serve:** aplicar um lote de mudanças: atualizar o que já existe, inserir o que é novo e, opcionalmente, apagar o que sumiu da origem. Numa transação só.

**Como funciona:** o Delta junta destino e origem pela condição do `ON`, decide para cada linha qual cláusula vale e reescreve só os arquivos afetados.

```sql
CREATE OR REPLACE TEMP VIEW atualizacoes AS
SELECT * FROM VALUES
  (1, 'Baguete tradicional', 8.50, 'pães'),
  (5, 'Café especial 250g', 39.90, 'mercearia')
AS t(id, nome, preco, categoria)
```

```sql
MERGE INTO main.curso_sql.produtos AS p
USING atualizacoes AS a
  ON p.id = a.id
WHEN MATCHED THEN UPDATE SET
  p.nome = a.nome, p.preco = a.preco, p.atualizado_em = current_timestamp()
WHEN NOT MATCHED THEN INSERT (id, nome, preco, categoria, atualizado_em)
  VALUES (a.id, a.nome, a.preco, a.categoria, current_timestamp())
```

```sql
SELECT id, nome, preco, categoria FROM main.curso_sql.produtos ORDER BY id
```

O resultado do MERGE mostra quantas linhas foram afetadas, atualizadas, apagadas e inseridas.

Variações que você vai usar:

- `WHEN MATCHED AND a.preco <> p.preco THEN UPDATE …`: só atualiza o que mudou (menos escrita).
- `WHEN MATCHED AND a.excluido = true THEN DELETE`: aplica exclusões vindas da origem.
- `WHEN NOT MATCHED BY SOURCE THEN DELETE`: apaga do destino o que não veio na origem (sincronização completa).
- `UPDATE SET *` e `INSERT *`: todas as colunas, quando origem e destino têm o mesmo schema.

### A regra de ouro do MERGE

**A origem não pode ter a mesma chave duas vezes.** Se duas linhas da origem casarem com a mesma linha do destino, o MERGE falha com `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`, porque não sabe qual aplicar. Deduplicate a origem antes, com o padrão `QUALIFY row_number() … = 1` do módulo 4.

## Time travel: o histórico do Delta

Cada escrita criou uma versão:

```sql
DESCRIBE HISTORY main.curso_sql.produtos
```

Se você rodou os blocos desta lição na ordem, as versões são: 0 criação, 1 primeiro INSERT, 2 INSERT da Kombucha, 3 UPDATE, 4 DELETE e 5 MERGE. O INSERT que falhou não gerou versão: transação que falha não deixa rastro.

Dá para ler qualquer versão antiga. A versão 1 tem só os dois primeiros produtos:

```sql
SELECT id, nome, preco FROM main.curso_sql.produtos VERSION AS OF 1 ORDER BY id
```

E voltar a tabela inteira para uma versão, se alguém fez besteira. A versão 2 é o estado antes do UPDATE e do DELETE:

```sql
RESTORE TABLE main.curso_sql.produtos TO VERSION AS OF 2
```

```sql
SELECT id, nome, preco, categoria FROM main.curso_sql.produtos ORDER BY id
```

O `RESTORE` também vira uma versão nova: dá para "desfazer o desfazer".

## Na vida real

- O MERGE é o coração das cargas incrementais e do **CDC** (captura de mudanças): a origem traz inserções, atualizações e exclusões, e o MERGE aplica tudo no destino.
- O histórico não é eterno: o `VACUUM` apaga os arquivos que nenhuma versão recente usa (por padrão, mais velhos que 7 dias). Depois dele, o time travel para versões antigas deixa de funcionar.

> **Pegadinha:** `INSERT INTO` não deduplica. Rodar o mesmo INSERT duas vezes duplica os dados. Cargas que podem ser reexecutadas (e toda carga em produção pode) devem usar MERGE ou `INSERT OVERWRITE`/`REPLACE WHERE`, que são **idempotentes**.

# @lesson id=sql-6-3 mod=6 title="Funções SQL, parâmetros e variáveis"

## Funções definidas pelo usuário (SQL UDF)

Quando uma regra de negócio se repete em várias consultas, transforme-a numa função no Unity Catalog. Ela fica versionada, com permissão e comentário, e todo mundo usa a mesma regra.

```sql
CREATE OR REPLACE FUNCTION main.curso_sql.faixa_ticket(valor DOUBLE)
RETURNS STRING
COMMENT 'Classifica uma venda pelo valor: alto, médio ou baixo'
RETURN CASE WHEN valor >= 150 THEN 'alto' WHEN valor >= 50 THEN 'médio' ELSE 'baixo' END
```

```sql
SELECT main.curso_sql.faixa_ticket(totalPrice) AS faixa, count(*) AS vendas
FROM samples.bakehouse.sales_transactions
GROUP BY 1
ORDER BY 1
```

```sql
CREATE OR REPLACE FUNCTION main.curso_sql.com_imposto(valor DOUBLE, aliquota DOUBLE)
RETURNS DOUBLE
RETURN round(valor * (1 + aliquota), 2)
```

```sql
SELECT main.curso_sql.com_imposto(100, 0.12) AS preco_final
```

```sql
DESCRIBE FUNCTION main.curso_sql.com_imposto
```

Funções escritas em SQL são **inline**: o otimizador cola o corpo na consulta, sem custo extra. Funções em Python (`LANGUAGE PYTHON`) são mais flexíveis, mas mais lentas, porque cada linha sai do motor para o Python.

Funções também são a base de **filtros de linha e máscaras de coluna** no Unity Catalog (`ALTER TABLE … SET ROW FILTER`), que você vê na trilha da certificação.

## Parâmetros

Consultas reutilizáveis recebem valores de fora com **marcadores nomeados** `:nome`. No SQL Editor e nos painéis do Databricks, cada `:nome` vira um campo para o usuário preencher. Em Python, você passa os valores em `args`:

```python
resultado = spark.sql(
    """
    SELECT product, count(*) AS vendas
    FROM samples.bakehouse.sales_transactions
    WHERE paymentMethod = :pagamento AND totalPrice >= :minimo
    GROUP BY product
    ORDER BY vendas DESC
    """,
    args={"pagamento": "pix", "minimo": 50},
)
display(resultado)
```

Parâmetros são **seguros**: o valor nunca vira parte do texto SQL, então não há *SQL injection*. Nunca monte SQL concatenando strings com valores vindos de usuário (`f"… WHERE nome = '{entrada}'"`).

Para nomes de tabela variáveis, use `IDENTIFIER(:tabela)`:

```sql norun
SELECT count(*) FROM IDENTIFIER(:catalogo || '.bakehouse.sales_transactions')
```

## Variáveis de sessão

O Databricks SQL tem variáveis, úteis em scripts:

```sql norun
DECLARE OR REPLACE VARIABLE data_corte DATE DEFAULT DATE'2025-03-01';
SET VAR data_corte = DATE'2025-04-01';
SELECT count(*) FROM samples.bakehouse.sales_transactions WHERE dateTime >= data_corte;
```

E, no Databricks Runtime 16.3+ e nos SQL warehouses, há **SQL scripting** (blocos `BEGIN … END` com `IF`, `WHILE` e `FOR`), para lógica procedural sem sair do SQL.

> **No simulador:** variáveis, `IDENTIFIER` e scripting não estão disponíveis. Os blocos acima não rodam aqui, mas a sintaxe é a do Databricks.

## Na vida real

- Painéis (AI/BI Dashboards) e alertas usam os mesmos parâmetros `:nome`.
- Em jobs, o valor costuma vir de um parâmetro do job (`{{job.parameters.data}}`) passado para a consulta.

> **Pegadinha:** uma SQL UDF que faz uma **consulta** (`RETURN SELECT … FROM outra_tabela`) é executada como subconsulta para cada linha e pode ficar muito lenta. Para enriquecer dados com outra tabela, use JOIN.

# @module n=7 title="Desempenho e boas práticas" goal="Como o Spark executa uma consulta, EXPLAIN, estratégias de join, shuffle, data skipping, liquid clustering e um checklist de revisão."

Escrever uma consulta que **funciona** é metade do trabalho. A outra metade é escrever uma que **escala**: que roda em minutos com bilhões de linhas e não custa uma fortuna em compute. Este módulo ensina a ler o que o Spark vai fazer e a organizar os dados para ele fazer menos.

# @lesson id=sql-7-1 mod=7 title="Como o Spark executa sua consulta: EXPLAIN, shuffle e joins"

## Do SQL ao plano

Quando você roda uma consulta, o Spark:

1. **Analisa** o texto e confere tabelas e colunas no catálogo.
2. **Otimiza** com o Catalyst: empurra filtros para perto da leitura (*predicate pushdown*), lê só as colunas usadas (*column pruning*), simplifica expressões.
3. Gera um **plano físico**: os operadores que vão rodar de verdade no cluster.
4. Durante a execução, o **AQE** (*Adaptive Query Execution*) ajusta o plano com as estatísticas reais: troca o tipo de join, junta partições pequenas, divide partições enormes.

`EXPLAIN` mostra o plano físico. Leia **de baixo para cima**: a leitura está embaixo, o resultado em cima.

```sql
EXPLAIN
SELECT product, sum(totalPrice) AS receita
FROM samples.bakehouse.sales_transactions
WHERE paymentMethod = 'pix'
GROUP BY product
```

O que procurar:

- `FileScan … PushedFilters`: o filtro chegou na leitura. Bom sinal.
- `HashAggregate(partial)` → `Exchange hashpartitioning` → `HashAggregate`: agregação em duas fases, com um **shuffle** no meio.
- `Exchange`: **shuffle**, a operação mais cara: os dados são gravados em disco e trafegam pela rede para reagrupar por chave.

## O que causa shuffle

| Operação | Shuffle? |
|---|---|
| `WHERE`, `SELECT` de colunas, funções linha a linha | não |
| `GROUP BY`, `DISTINCT`, `count(DISTINCT)` | sim, pela chave |
| `JOIN` entre duas tabelas grandes | sim, dos dois lados |
| `JOIN` com tabela pequena (broadcast) | não, a pequena é copiada |
| janela com `PARTITION BY` | sim, pela partição |
| `ORDER BY` global | sim, por faixas de valor |

Menos shuffle, consulta mais rápida. Filtrar e selecionar colunas **antes** dessas operações reduz o volume que trafega.

## Estratégias de join

```sql
EXPLAIN
SELECT f.city, sum(t.totalPrice) AS receita
FROM samples.bakehouse.sales_transactions t
JOIN samples.bakehouse.sales_franchises f ON t.franchiseID = f.franchiseID
GROUP BY f.city
```

- **Broadcast hash join**: se um lado é pequeno (abaixo de `spark.sql.autoBroadcastJoinThreshold`, 10 MB por padrão, e o AQE pode subir isso em tempo de execução), ele é copiado inteiro para cada máquina e o lado grande não se move. É o join mais barato. Fato × dimensão quase sempre vira broadcast.
- **Sort merge join**: os dois lados são grandes. Ambos passam por shuffle pela chave e são ordenados. Mais caro, mas escala para qualquer tamanho.

Você pode forçar o broadcast com uma *hint*, quando sabe que o lado é pequeno e o Spark não sabe (por exemplo, depois de um filtro forte):

```sql
SELECT /*+ BROADCAST(f) */ f.city, count(*) AS vendas
FROM samples.bakehouse.sales_transactions t
JOIN samples.bakehouse.sales_franchises f ON t.franchiseID = f.franchiseID
GROUP BY f.city
ORDER BY vendas DESC
LIMIT 3
```

Cuidado: forçar broadcast de algo grande estoura a memória do driver e dos executores.

## Skew: quando uma chave domina

Se 80% das vendas são de uma loja, o shuffle por `franchiseID` manda 80% dos dados para **uma** tarefa. As outras terminam em segundos e o job espera a lenta. Na Spark UI isso aparece como uma tarefa com duração muito maior que a mediana. O AQE trata skew em joins automaticamente (`spark.sql.adaptive.skewJoin.enabled`), dividindo a partição gigante. Em agregações, uma técnica manual é agregar em duas etapas com uma chave auxiliar ("salting").

## Na vida real

- No SQL warehouse, o **Query Profile** (no histórico de consultas) mostra o plano com tempos e linhas reais por operador. É o `EXPLAIN` com números: use para achar o operador que domina o tempo.
- A maioria dos problemas de desempenho que você vai ver é: leitura sem filtro, join que multiplica linhas, e `SELECT *` de tabela larga.

> **Pegadinha:** `EXPLAIN` não roda a consulta: mostra o que o Spark **pretende** fazer. Com AQE, o plano final pode ser diferente (o `isFinalPlan=false` no topo avisa isso). Para o plano real, veja o Query Profile ou a Spark UI depois de rodar.

# @lesson id=sql-7-2 mod=7 title="Organizar os dados para ler menos: data skipping, liquid clustering e boas práticas"

O jeito mais rápido de processar dados é **não ler** o que não precisa. O Delta tem três mecanismos para isso.

## Data skipping

Para cada arquivo, o Delta guarda no log as estatísticas das primeiras colunas da tabela (por padrão, 32): mínimo, máximo e quantidade de nulos. Numa consulta `WHERE dia = '2025-03-09'`, o Spark consulta essas estatísticas e **pula** os arquivos cujo intervalo não contém o dia. Só funciona bem se os valores estiverem **agrupados** nos arquivos: se cada arquivo tem um pouco de todos os dias, nenhum é pulado.

## Liquid clustering

### `CLUSTER BY (colunas)`

**Para que serve:** organizar fisicamente a tabela pelas colunas mais usadas em filtros e joins, para que o data skipping funcione.

**Como funciona:** o Delta reorganiza os dados de forma incremental quando você roda `OPTIMIZE` (ou automaticamente, com *predictive optimization*). Diferente do particionamento antigo, as chaves podem ser **trocadas** sem reescrever a tabela, e não há problema com colunas de muitos valores distintos.

```sql
CREATE OR REPLACE TABLE main.curso_sql.vendas_cluster
CLUSTER BY (dia)
AS SELECT CAST(dateTime AS DATE) AS dia, franchiseID, product, totalPrice
FROM samples.bakehouse.sales_transactions
```

```sql
OPTIMIZE main.curso_sql.vendas_cluster
```

```sql
DESCRIBE DETAIL main.curso_sql.vendas_cluster
```

Para mudar as chaves depois: `ALTER TABLE … CLUSTER BY (nova_coluna)`. Com `CLUSTER BY AUTO`, o Databricks escolhe as chaves sozinho a partir do histórico de consultas.

### E o particionamento (`PARTITIONED BY`)?

É o mecanismo antigo: uma pasta por valor da coluna. Funciona para colunas de **poucos valores** em tabelas **muito grandes** (mais de 1 TB), mas gera o problema dos **arquivos pequenos** quando a coluna tem muitos valores. A recomendação atual da Databricks para tabelas novas é **liquid clustering**.

## OPTIMIZE, VACUUM e estatísticas

- `OPTIMIZE`: compacta arquivos pequenos em arquivos maiores (e aplica o clustering). Muitos arquivos pequenos deixam qualquer leitura lenta.
- `VACUUM`: apaga arquivos que não pertencem mais às versões recentes. Libera armazenamento e encerra o time travel para versões antigas.
- `ANALYZE TABLE … COMPUTE STATISTICS FOR ALL COLUMNS`: estatísticas para o otimizador escolher melhor os joins.

```sql
ANALYZE TABLE main.curso_sql.vendas_cluster COMPUTE STATISTICS FOR ALL COLUMNS
```

Em contas com **predictive optimization** ligado (padrão em tabelas gerenciadas do Unity Catalog), o Databricks roda `OPTIMIZE`, `VACUUM` e `ANALYZE` sozinho.

## Escrever consultas que facilitam a vida do otimizador

Filtre pela coluna **como ela está guardada**. Funções sobre a coluna no WHERE podem impedir o data skipping:

```sql
-- difícil de pular arquivos: a função é aplicada em cada linha
SELECT count(*) FROM main.curso_sql.vendas_cluster WHERE date_format(dia, 'yyyy-MM') = '2025-03'
```

```sql
-- fácil: intervalo direto na coluna clusterizada
SELECT count(*) FROM main.curso_sql.vendas_cluster WHERE dia >= DATE'2025-03-01' AND dia < DATE'2025-04-01'
```

Os dois dão o mesmo número; o segundo lê menos arquivos numa tabela grande.

## Checklist de revisão de SQL

Antes de mandar uma consulta para produção:

1. **Colunas listadas**, sem `SELECT *`.
2. **Filtro de data** em tabelas grandes, na coluna crua (sem função em volta).
3. **Joins conferidos**: a chave é única de um lado? Fiz a checagem de duplicidade?
4. **Nada de DISTINCT para esconder duplicação** de join.
5. **NULL tratado**: `NOT IN` trocado por `NOT EXISTS`; `coalesce` onde nulo significa zero.
6. **Janelas com PARTITION BY** (ou uma boa razão para não ter).
7. **Idempotência**: rodar duas vezes dá o mesmo resultado (MERGE/OVERWRITE em vez de INSERT puro).
8. **CTEs com nomes claros**, uma responsabilidade cada.
9. **Tipos certos**: `DECIMAL` para dinheiro, `DATE`/`TIMESTAMP` para tempo, `try_cast` para dado sujo.
10. **Comentários** na tabela e nas colunas que você criou.

## Na vida real

- Numa entrevista, "como você otimizaria essa consulta?" quase sempre espera: filtrar antes, reduzir colunas, broadcast da tabela pequena, clustering pelas colunas de filtro e evitar shuffle desnecessário.
- Custo é desempenho: no Databricks você paga por tempo de compute. Uma consulta 10 vezes mais rápida é 10 vezes mais barata.

> **Pegadinha:** `OPTIMIZE` não deixa uma consulta ruim boa. Se a consulta não filtra pela coluna de clustering, o clustering não ajuda em nada. Escolha as chaves pelas colunas que **aparecem nos WHERE e JOIN** das consultas mais frequentes.
