# @game id=gs-1-01 domain=1 type=blanks level=1 title="A primeira consulta"
## Desafio
Complete as palavras-chave da consulta que lista o **produto** e o **valor total** das vendas pagas com **pix**, das mais caras para as mais baratas, mostrando só as **5 primeiras**.
## Código
```sql
[[SELECT]] produto, valor_total
[[FROM]] samples.padaria.vendas
[[WHERE]] forma_pagamento = 'pix'
[[ORDER BY]] valor_total DESC
[[LIMIT]] 5
```
## Peças
GROUP BY, HAVING, TOP, FILTER, SORT
## Dica
Cada linha começa com uma palavra-chave, nesta ordem: a que escolhe as colunas, a que diz a tabela, a que filtra as linhas, a que ordena e a que limita a quantidade de linhas.
## Explicação
O que cada linha faz:

- `SELECT produto, valor_total`: escolhe as colunas que aparecem no resultado, separadas por vírgula.
- `FROM samples.padaria.vendas`: a tabela de onde vêm os dados (catálogo.schema.tabela).
- `WHERE forma_pagamento = 'pix'`: mantém só as linhas em que a condição é verdadeira. Em SQL, `=` compara, e textos vão entre **aspas simples**.
- `ORDER BY valor_total DESC`: ordena pelo valor; `DESC` (descendente) é do maior para o menor. Sem ele, a ordem seria crescente (`ASC`).
- `LIMIT 5`: devolve no máximo 5 linhas.

O resultado tem 5 linhas: as 5 maiores vendas no pix, com produto e valor.

Curiosidade útil: o motor não **executa** na ordem em que você escreve. Ele faz FROM, WHERE, SELECT, ORDER BY e LIMIT. Por isso o `WHERE` não enxerga apelidos criados no SELECT (com `AS`), mas o `ORDER BY` enxerga.

Por que não as outras peças: `GROUP BY` e `HAVING` são para grupos; `TOP` é de outro banco de dados (SQL Server); `FILTER` e `SORT` não ocupam esses lugares no SQL do Databricks.

# @game id=gs-1-02 domain=1 type=blanks level=1 title="NULL não é igual a nada"
## Desafio
Os pedidos têm a coluna `cupom`, que às vezes está vazia (NULL). Complete as duas condições para contar os pedidos **sem** cupom e os pedidos **com** cupom.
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
Com NULL não se usa sinal de igual: usa-se a palavra "é" em inglês seguida de NULL, e para o contrário acrescenta-se "não".
## Explicação
**NULL** quer dizer "valor ausente" ou "desconhecido". Não é zero nem texto vazio.

O que cada parte faz:

- `FROM VALUES (1, 'PROMO10'), (2, NULL), ... AS t(pedido, cupom)`: cria uma tabelinha na hora. Cada par de parênteses é uma linha; `AS t(pedido, cupom)` dá nome à tabela (`t`) e às colunas.
- `cupom IS NULL`: verdadeiro quando o cupom está ausente.
- `cupom IS NOT NULL`: verdadeiro quando há cupom.
- `count_if(condição)`: conta quantas linhas tornam a condição verdadeira.
- `AS sem_cupom`, `AS com_cupom`: os nomes das colunas.

O resultado é uma linha: `sem_cupom = 2` e `com_cupom = 2`.

Por que não `= NULL`: comparar qualquer coisa com algo desconhecido dá desconhecido (NULL), nunca verdadeiro. `cupom = NULL` daria 0 nas duas contagens. O mesmo vale para `<> NULL` (diferente de); e `== NULL` funciona igual ao `=` no Spark SQL.

Extra: `<=>` é a "igualdade segura para nulos": `NULL <=> NULL` dá verdadeiro.

# @game id=gs-1-03 domain=1 type=write level=1 title="Valores distintos"
## Desafio
Liste as formas de pagamento que aparecem nas vendas, **sem repetir** nenhuma.
## Código
```sql
SELECT [[DISTINCT]] forma_pagamento
FROM samples.padaria.vendas
ORDER BY forma_pagamento
```
## Aceita
- DISTINCT
## Dica
Uma palavra logo depois de SELECT remove linhas repetidas. Ela significa "distinto" em inglês.
## Explicação
O que cada parte faz:

- `SELECT DISTINCT forma_pagamento`: pega a coluna e remove os valores repetidos. A tabela tem milhares de vendas, mas cada forma de pagamento aparece uma vez só no resultado.
- `ORDER BY forma_pagamento`: ordena em ordem alfabética.

O resultado é uma linha por forma de pagamento.

Atenção: `DISTINCT` olha **todas** as colunas do SELECT juntas. Com `SELECT DISTINCT produto, forma_pagamento`, a **combinação** é que precisa ser única: o mesmo produto apareceria uma vez para cada forma de pagamento.

# @game id=gs-1-04 domain=1 type=order level=2 title="Monte o filtro com faixa e lista"
## Desafio
Ordene as linhas da consulta que traz as vendas **entre 50 e 100 reais**, pagas em **pix ou cartão**, ordenadas pelo valor. Uma das linhas é armadilha.
## Código
```sql
SELECT id_transacao, forma_pagamento, valor_total
FROM samples.padaria.vendas
WHERE valor_total BETWEEN 50 AND 100
  AND forma_pagamento IN ('pix', 'cartao')
ORDER BY valor_total
```
## Peças
```sql
HAVING valor_total BETWEEN 50 AND 100
```
## Dica
Filtros de **linha** vão no WHERE, e várias condições se combinam com AND. HAVING é para filtrar **grupos**, depois de um GROUP BY.
## Explicação
O que cada linha faz:

- `SELECT id_transacao, forma_pagamento, valor_total`: as colunas do resultado.
- `FROM samples.padaria.vendas`: a tabela.
- `WHERE valor_total BETWEEN 50 AND 100`: valores de 50 a 100, **incluindo** os dois extremos (é o mesmo que `valor_total >= 50 AND valor_total <= 100`).
- `AND forma_pagamento IN ('pix', 'cartao')`: `AND` ("e") exige que esta condição também seja verdadeira. `IN (...)` é verdadeiro quando o valor é um dos itens da lista; é um atalho para `forma_pagamento = 'pix' OR forma_pagamento = 'cartao'`.
- `ORDER BY valor_total`: do menor para o maior.

Por que a linha errada não serve: `HAVING` filtra o resultado **depois** de agrupar. Sem `GROUP BY`, ele trata a tabela toda como um único grupo, e não filtra as linhas uma a uma como o desafio pede.

# @game id=gs-2-01 domain=2 type=blanks level=1 title="Receita por produto"
## Desafio
Para **cada produto**, calcule quantas vendas houve e a receita total, e mostre **só os produtos com receita acima de 1.000**. Complete o agrupamento e o filtro de grupos.
## Código
```sql
SELECT produto, count(*) AS vendas, round(sum(valor_total), 2) AS receita
FROM samples.padaria.vendas
[[GROUP BY]] produto
[[HAVING]] sum(valor_total) > 1000
ORDER BY receita DESC
```
## Peças
WHERE, ORDER BY, PARTITION BY, FILTER
## Dica
Primeiro forme os grupos por produto; depois filtre os **grupos** (e não as linhas) pela soma. A palavra do filtro de grupos significa "tendo" em inglês.
## Explicação
O que cada parte faz:

- `count(*)`: conta as linhas do grupo, ou seja, quantas vendas o produto teve. O asterisco quer dizer "a linha inteira".
- `sum(valor_total)`: soma os valores do grupo.
- `round(sum(valor_total), 2)`: arredonda a soma para **2 casas decimais**. O primeiro valor dentro dos parênteses é o número; o segundo, quantas casas manter.
- `AS vendas`, `AS receita`: dão nome às colunas calculadas.
- `GROUP BY produto`: forma um grupo por produto; as funções acima calculam dentro de cada grupo.
- `HAVING sum(valor_total) > 1000`: mantém só os grupos com soma acima de 1.000.
- `ORDER BY receita DESC`: da maior receita para a menor.

O resultado tem uma linha por produto que passou do filtro, com quantidade de vendas e receita.

A diferença central: `WHERE` filtra **linhas antes** de agrupar; `HAVING` filtra **grupos depois**, e por isso pode usar contas como `sum(valor_total)`.

Por que não as outras peças: `WHERE` não aceita `sum`; `ORDER BY` só ordena; `PARTITION BY` é de funções de janela; `FILTER` modifica uma agregação, não filtra grupos.

# @game id=gs-2-02 domain=2 type=blanks level=2 title="Classificar com CASE"
## Desafio
Classifique cada venda numa **faixa de valor** ("alta" a partir de 150, "média" a partir de 50, "baixa" no resto) e conte quantas vendas há em cada faixa. Complete a estrutura de decisão.
## Código
```sql
SELECT
  [[CASE]]
    [[WHEN]] valor_total >= 150 THEN 'alta'
    WHEN valor_total >= 50 THEN 'média'
    [[ELSE]] 'baixa'
  [[END]] AS faixa,
  count(*) AS vendas
FROM samples.padaria.vendas
GROUP BY ALL
ORDER BY vendas DESC
```
## Peças
IF, THEN, OTHERWISE, DONE
## Dica
A estrutura é "caso, quando... então..., senão..., fim", em inglês: CASE WHEN ... THEN ... ELSE ... END.
## Explicação
O que cada parte faz:

- `CASE`: começa a decisão.
- `WHEN valor_total >= 150 THEN 'alta'`: "quando o valor for 150 ou mais, o resultado é 'alta'".
- O segundo `WHEN`: testado só se o primeiro falhou.
- `ELSE 'baixa'`: o resultado quando nenhuma condição foi verdadeira. Sem ele, seria NULL.
- `END AS faixa`: fecha a decisão e dá o nome `faixa` à coluna.
- `count(*) AS vendas`: conta as vendas de cada faixa.
- `GROUP BY ALL`: agrupa por todas as colunas do SELECT que não são contas; aqui, a `faixa`.
- `ORDER BY vendas DESC`: da faixa com mais vendas para a com menos.

O primeiro `WHEN` verdadeiro vence. Por isso a faixa maior vem primeiro: se `>= 50` viesse antes, uma venda de 200 cairia em "média".

Por que não as outras peças: `IF` é uma função separada (`if(cond, a, b)`), não faz parte do CASE; `THEN` já está escrito no código; `OTHERWISE` é do PySpark; `DONE` não existe.

# @game id=gs-2-03 domain=2 type=write level=2 title="Agregação condicional com FILTER"
## Desafio
Numa linha só, calcule a **receita total** e a **receita só do pix**. Complete a cláusula que faz a soma considerar apenas as linhas do pix.
## Código
```sql
SELECT
  round(sum(valor_total), 2) AS receita_total,
  round(sum(valor_total) [[FILTER]] (WHERE forma_pagamento = 'pix'), 2) AS receita_pix
FROM samples.padaria.vendas
```
## Aceita
- FILTER
## Dica
Uma cláusula logo depois da agregação limita quais linhas ela usa. O nome é "filtro" em inglês, e ela recebe um WHERE entre parênteses.
## Explicação
O que cada parte faz:

- `round(sum(valor_total), 2) AS receita_total`: soma todos os valores e arredonda para 2 casas decimais.
- `sum(valor_total) FILTER (WHERE forma_pagamento = 'pix')`: soma só as linhas que passam na condição entre parênteses.
- `round(..., 2) AS receita_pix`: arredonda e dá nome.

O resultado é uma única linha com as duas colunas.

`FILTER (WHERE ...)` dá o mesmo resultado que `sum(CASE WHEN forma_pagamento = 'pix' THEN valor_total END)`, mas é mais fácil de ler. E dá para ter várias agregações, cada uma com seu filtro, na mesma consulta (receita do pix, do cartão, do dinheiro...).

# @game id=gs-2-04 domain=2 type=blanks level=3 title="Subtotais com ROLLUP"
## Desafio
Calcule a receita por forma de pagamento e produto, com uma linha de **subtotal** para cada forma de pagamento e uma de **total geral**. Complete o recurso de agrupamento que gera esses níveis.
## Código
```sql
SELECT forma_pagamento, produto, round(sum(valor_total), 2) AS receita
FROM samples.padaria.vendas
GROUP BY [[ROLLUP]] (forma_pagamento, produto)
ORDER BY forma_pagamento NULLS LAST, produto NULLS FIRST
LIMIT 8
```
## Peças
CUBE, PIVOT, WINDOW, ALL
## Dica
O recurso gera subtotais em "cascata", da esquerda para a direita. O nome lembra "enrolar" em inglês.
## Explicação
O que cada parte faz:

- `GROUP BY ROLLUP (forma_pagamento, produto)`: calcula a soma em três níveis: por (forma de pagamento, produto), só por forma de pagamento (o subtotal) e sem agrupamento (o total geral).
- Nas linhas de subtotal, a coluna que foi "somada por cima" aparece como **NULL**. Exemplo: a linha `pix, NULL` é o subtotal do pix; `NULL, NULL` é o total geral.
- `round(sum(valor_total), 2)`: soma e arredonda para 2 casas.
- `ORDER BY forma_pagamento NULLS LAST, produto NULLS FIRST`: ordena; `NULLS LAST` põe os nulos (o total geral) no fim e `NULLS FIRST` põe o subtotal de cada forma de pagamento antes dos produtos dela.
- `LIMIT 8`: mostra as 8 primeiras linhas.

Por que não as outras peças: `CUBE (a, b)` geraria também o nível só por produto, todas as combinações possíveis; `PIVOT` transforma linhas em colunas; `WINDOW` é para janelas de tempo ou funções de janela; `ALL` (em `GROUP BY ALL`) não gera subtotais.

# @game id=gs-3-01 domain=3 type=blanks level=1 title="Juntar vendas e lojas"
## Desafio
Calcule a receita por **cidade da loja**. Para isso, junte as vendas com as franquias. Complete o apelido da tabela de vendas, a palavra que junta as tabelas e a palavra que introduz a condição de ligação.
## Código
```sql
SELECT f.cidade, round(sum(t.valor_total), 2) AS receita
FROM samples.padaria.vendas [[t]]
[[JOIN]] samples.padaria.franquias f
  [[ON]] t.id_franquia = f.id_franquia
GROUP BY f.cidade
ORDER BY receita DESC
LIMIT 5
```
## Peças
WHERE, USING, UNION, AS f
## Dica
O apelido de vendas já aparece no SELECT, antes de `.valor_total`. Depois, "juntar" em inglês, e a condição vem depois da palavra "em" (de duas letras).
## Explicação
Um **JOIN** junta linhas de duas tabelas que têm algo em comum, aqui o código da franquia.

O que cada parte faz:

- `FROM samples.padaria.vendas t`: a tabela de vendas com o **apelido** `t`. O apelido é um nome curto para usar no resto da consulta.
- `JOIN samples.padaria.franquias f`: junta com as franquias, apelido `f`.
- `ON t.id_franquia = f.id_franquia`: a condição de ligação: cada venda casa com a franquia de mesmo código.
- `f.cidade` e `t.valor_total`: o apelido e o ponto dizem de qual tabela vem cada coluna. Isso evita ambiguidade, porque as duas tabelas têm `id_franquia`.
- `round(sum(t.valor_total), 2) AS receita`: soma e arredonda para 2 casas.
- `GROUP BY f.cidade`, `ORDER BY receita DESC`, `LIMIT 5`: agrupa por cidade, ordena da maior receita para a menor e mostra 5.

`JOIN` sozinho é um `INNER JOIN`: só ficam as vendas que têm uma franquia correspondente.

Por que não as outras peças: `WHERE` filtra, não junta; `USING` existe (`USING (id_franquia)`), mas exigiria outra escrita, sem a condição com `=`; `UNION` empilha linhas, não junta colunas; `AS f` já é o apelido da outra tabela.

# @game id=gs-3-02 domain=3 type=write level=2 title="Lojas sem avaliação"
## Desafio
Liste as lojas que **não têm nenhuma** avaliação. Complete o tipo de JOIN que devolve as linhas da esquerda **sem** correspondência na direita.
## Código
```sql
SELECT f.id_franquia, f.nome
FROM samples.padaria.franquias f
LEFT [[ANTI]] JOIN samples.padaria.avaliacoes r
  ON f.id_franquia = r.id_franquia
ORDER BY f.id_franquia
```
## Aceita
- ANTI
## Dica
É o oposto do SEMI JOIN. A palavra significa "contra" em inglês, e tem quatro letras.
## Explicação
O que cada parte faz:

- `FROM samples.padaria.franquias f`: a tabela da **esquerda** (a principal), as lojas.
- `LEFT ANTI JOIN samples.padaria.avaliacoes r`: compara com as avaliações (a **direita**) e mantém só as lojas que **não** aparecem lá.
- `ON f.id_franquia = r.id_franquia`: a condição de ligação.
- `ORDER BY f.id_franquia`: ordena pelo código.

O resultado tem só as colunas das lojas, uma linha por loja sem avaliação.

Os parentes: `LEFT SEMI JOIN` devolve as lojas que **têm** avaliação, sem repetir a loja e sem trazer colunas das avaliações.

Por que preferir ANTI a `NOT IN`: `WHERE id_franquia NOT IN (SELECT id_franquia FROM avaliacoes)` devolve **nenhuma linha** se a subconsulta tiver um único NULL, porque comparar com NULL dá desconhecido. O `LEFT ANTI JOIN` não tem essa armadilha.

# @game id=gs-3-03 domain=3 type=blanks level=2 title="Empilhar resultados"
## Desafio
Empilhe numa só tabela duas consultas: a **maior venda do pix** e a **maior venda em dinheiro**. Complete o operador que empilha resultados **sem remover repetições**.
## Código
```sql
SELECT 'pix' AS origem, max(valor_total) AS maior_venda
FROM samples.padaria.vendas WHERE forma_pagamento = 'pix'
[[UNION ALL]]
SELECT 'dinheiro', max(valor_total)
FROM samples.padaria.vendas WHERE forma_pagamento = 'dinheiro'
```
## Peças
UNION, JOIN, INTERSECT, EXCEPT
## Dica
O operador de "união" tem duas versões: uma remove duplicatas (e gasta mais) e a outra, com a palavra "todos" em inglês, só empilha.
## Explicação
O que cada parte faz:

- `SELECT 'pix' AS origem, max(valor_total) AS maior_venda ... WHERE forma_pagamento = 'pix'`: uma linha com o texto fixo `'pix'` e o maior valor (`max`) entre as vendas no pix.
- O segundo SELECT faz o mesmo para dinheiro.
- `UNION ALL`: coloca as linhas do segundo SELECT embaixo das do primeiro.

O resultado tem duas linhas: uma para pix, outra para dinheiro.

`UNION` sozinho remove linhas duplicadas, e para isso precisa comparar todas as linhas, o que custa um *shuffle* (troca de dados entre máquinas). `UNION ALL` só empilha. As colunas casam pela **posição**, e os nomes vêm do primeiro SELECT; por isso o segundo não precisa de `AS`.

Por que não as outras peças: `UNION` removeria repetições (o desafio pede para mantê-las); `JOIN` junta colunas lado a lado; `INTERSECT` devolve só o que aparece nos dois; `EXCEPT` devolve o que está no primeiro e não no segundo.

# @game id=gs-3-04 domain=3 type=order level=3 title="Clientes acima da média"
## Desafio
Ordene as linhas da consulta que lista os clientes cujo **gasto total** é maior que a **média de gasto por cliente**. Uma das linhas é armadilha.
## Código
```sql
SELECT id_cliente, round(sum(valor_total), 2) AS gasto
FROM samples.padaria.vendas
GROUP BY id_cliente
HAVING sum(valor_total) > (
  SELECT avg(gasto_cliente) FROM (
    SELECT sum(valor_total) AS gasto_cliente
    FROM samples.padaria.vendas
    GROUP BY id_cliente))
ORDER BY gasto DESC
LIMIT 5
```
## Peças
```sql
WHERE sum(valor_total) > (
```
## Dica
A comparação usa uma soma, então vai no HAVING, depois do GROUP BY. A média é calculada numa subconsulta, que por sua vez usa outra subconsulta com os totais de cada cliente.
## Explicação
O que cada parte faz, de dentro para fora:

- A subconsulta mais interna, `SELECT sum(valor_total) AS gasto_cliente FROM ... GROUP BY id_cliente`, calcula o gasto total de cada cliente.
- `SELECT avg(gasto_cliente) FROM (...)` tira a média (`avg`, de *average*) desses totais. Um SELECT entre parênteses usado no lugar de uma tabela se chama **subconsulta**: o resultado dele vira a tabela de onde a consulta de fora lê. O resultado é um **único número**: uma **subconsulta escalar**, que pode aparecer onde caberia um número.
- A consulta principal agrupa as vendas por cliente (`GROUP BY id_cliente`) e soma o gasto, arredondando para 2 casas (`round(..., 2)`).
- `HAVING sum(valor_total) > (...)`: mantém os clientes acima da média.
- `ORDER BY gasto DESC` e `LIMIT 5`: os 5 maiores.

Por que a linha errada falha: `WHERE sum(valor_total) > (...)` dá erro. O `WHERE` roda **antes** do `GROUP BY`, quando ainda não existe soma por cliente. Filtros sobre agregações vão no `HAVING`.

# @game id=gs-4-01 domain=4 type=blanks level=1 title="Organizar com CTE"
## Desafio
Use uma **CTE** (uma consulta com nome, definida no começo) para calcular a receita por loja, e depois filtre as lojas com receita acima de 2.000. Complete as palavras que criam a CTE e o nome usado no FROM.
## Código
```sql
[[WITH]] receita_loja [[AS]] (
  SELECT id_franquia, sum(valor_total) AS receita
  FROM samples.padaria.vendas
  GROUP BY id_franquia
)
SELECT id_franquia, round(receita, 2) AS receita
FROM [[receita_loja]]
WHERE receita > 2000
ORDER BY receita DESC
```
## Peças
VIEW, TABLE, TEMP, vendas
## Dica
A forma é: "com" (em inglês) nome "como" (em inglês) (consulta). Depois, use o nome que você deu como se fosse uma tabela.
## Explicação
Uma **CTE** (*common table expression*) dá nome a um passo intermediário, como uma tabela temporária que só existe durante esta consulta.

O que cada parte faz:

- `WITH receita_loja AS ( ... )`: cria a CTE chamada `receita_loja`, com o resultado da consulta entre parênteses: a soma das vendas por franquia.
- `SELECT id_franquia, round(receita, 2) AS receita FROM receita_loja`: usa a CTE como se fosse uma tabela, arredondando para 2 casas.
- `WHERE receita > 2000`: aqui dá para usar `WHERE`, porque a soma já foi calculada na CTE e virou uma coluna comum.
- `ORDER BY receita DESC`: da maior para a menor.

A CTE evita o `HAVING` e deixa a lógica em etapas legíveis, de cima para baixo.

Por que não as outras peças: `VIEW`, `TABLE` e `TEMP` criariam objetos com outra sintaxe (`CREATE VIEW ...`); `vendas` não é o nome dado à CTE.

# @game id=gs-4-02 domain=4 type=blanks level=2 title="O produto campeão de cada loja"
## Desafio
Para cada loja, mostre **só o produto de maior receita**. Complete o filtro de funções de janela, a função que numera as linhas e a cláusula que separa a numeração por loja.
## Código
```sql
SELECT id_franquia, produto, round(sum(valor_total), 2) AS receita
FROM samples.padaria.vendas
GROUP BY id_franquia, produto
[[QUALIFY]] [[row_number]]() OVER ([[PARTITION BY]] id_franquia ORDER BY sum(valor_total) DESC) = 1
ORDER BY id_franquia
LIMIT 5
```
## Peças
HAVING, WHERE, GROUP BY, count
## Dica
QUALIFY é o WHERE das funções de janela. A função dá o "número da linha" (em inglês, com sublinhado), e a numeração recomeça em cada loja com "particionar por".
## Explicação
Uma **função de janela** calcula algo para cada linha olhando um grupo de linhas relacionadas (a "janela"), sem juntar o grupo numa linha só.

O que cada parte faz:

- `GROUP BY id_franquia, produto` e `round(sum(valor_total), 2) AS receita`: receita de cada produto em cada loja.
- `row_number() OVER (PARTITION BY id_franquia ORDER BY sum(valor_total) DESC)`: numera 1, 2, 3... os produtos de cada loja, da maior receita para a menor. `OVER (...)` define a janela; `PARTITION BY id_franquia` faz a numeração recomeçar em cada loja.
- `QUALIFY ... = 1`: mantém só as linhas numeradas com 1, o campeão de cada loja.
- `ORDER BY id_franquia` e `LIMIT 5`: ordena e mostra 5 lojas.

Com `rank()` em vez de `row_number()`, um empate no topo daria posição 1 para os dois produtos, e a loja apareceria duas vezes.

Por que não as outras peças: `WHERE` e `HAVING` não podem usar funções de janela (elas são calculadas depois dos dois); `GROUP BY` não separa janelas; `count` não numera linhas.

# @game id=gs-4-03 domain=4 type=write level=2 title="Comparar com o dia anterior"
## Desafio
Calcule a receita de cada dia e, na mesma linha, a receita do **dia anterior**. Complete a função de janela que busca o valor da linha anterior.
## Código
```sql
WITH diaria AS (
  SELECT to_date(data_hora) AS dia, round(sum(valor_total), 2) AS receita
  FROM samples.padaria.vendas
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
A função que "olha para trás" na janela tem o nome de "atraso" em inglês, com três letras.
## Explicação
O que cada parte faz:

- `WITH diaria AS (...)`: uma CTE com a receita de cada dia.
- `to_date(data_hora)`: tira a hora e deixa só a data, para agrupar por dia.
- `GROUP BY 1`: agrupa pela **primeira coluna** do SELECT (aqui, `dia`); o número é a posição da coluna.
- `lag(receita) OVER (ORDER BY dia)`: pega o valor de `receita` da linha anterior, seguindo a ordem dos dias.
- `AS receita_anterior`: o nome da coluna nova.
- `ORDER BY dia` e `LIMIT 5`: os 5 primeiros dias.

A primeira linha recebe NULL em `receita_anterior`, porque não existe dia anterior.

`lag(col)` olha para trás; `lead(col)` olha para a frente (a próxima linha). Os dois aceitam um segundo número para pular mais linhas, como `lag(receita, 7)` para comparar com a semana anterior.

# @game id=gs-4-04 domain=4 type=order level=3 title="Receita acumulada"
## Desafio
Ordene as linhas da consulta que mostra a receita de cada dia e o **acumulado** desde o primeiro dia (a soma de todos os dias até aquele). Uma das linhas é armadilha.
## Código
```sql
WITH diaria AS (
  SELECT to_date(data_hora) AS dia, sum(valor_total) AS receita
  FROM samples.padaria.vendas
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
O acumulado soma do início até a linha atual, seguindo a ordem dos dias. Desconfie de uma linha que separa a janela por dia em vez de ordenar.
## Explicação
O que cada parte faz:

- `WITH diaria AS (...)`: a receita de cada dia (`to_date` tira a hora; `GROUP BY 1` agrupa pela primeira coluna).
- `round(receita, 2) AS receita`: a receita do dia, com 2 casas decimais.
- `sum(receita) OVER (ORDER BY dia ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`: a soma numa janela. `ORDER BY dia` ordena os dias. `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` define o **quadro** da janela: "das linhas sem limite para trás (a primeira) até a linha atual". O resultado é a soma acumulada.
- `round(..., 2) AS acumulado`: arredonda e dá nome.
- `ORDER BY dia` e `LIMIT 5`: os 5 primeiros dias.

O acumulado do quinto dia é a soma dos cinco primeiros.

Por que a linha errada falha: `sum(receita) OVER (PARTITION BY dia)` cria uma janela **por dia** e, sem ordenação, soma o próprio dia. Cada dia já é uma linha só, então o "acumulado" seria igual à receita do dia.

# @game id=gs-5-01 domain=5 type=blanks level=1 title="Vendas por mês"
## Desafio
Agrupe a receita por **mês**, mantendo meses de anos diferentes separados. Complete a função que "corta" a data e hora no início do mês.
## Código
```sql
SELECT [[date_trunc]]('MONTH', data_hora) AS mes,
       round(sum(valor_total), 2) AS receita
FROM samples.padaria.vendas
GROUP BY 1
ORDER BY mes
```
## Peças
to_date, date_add, datediff, month
## Dica
A função "trunca" (corta) a data; o nome junta "data" e "truncar" em inglês, com sublinhado.
## Explicação
O que cada parte faz:

- `date_trunc('MONTH', data_hora)`: corta a data e hora no início do mês. `2025-03-17 14:05` vira `2025-03-01 00:00`. O primeiro valor é o nível (`'YEAR'`, `'MONTH'`, `'DAY'`, `'HOUR'`...); o segundo, a coluna.
- `AS mes`: o nome da coluna.
- `round(sum(valor_total), 2) AS receita`: soma e arredonda para 2 casas.
- `GROUP BY 1`: agrupa pela primeira coluna do SELECT, a `mes`.
- `ORDER BY mes`: em ordem de calendário.

O resultado tem uma linha por mês, com a receita.

Por que não as outras peças: `month(ts)` devolveria só o número do mês (3 para março), misturando março de anos diferentes; `to_date` tira só a hora e agruparia por dia; `date_add` soma dias a uma data; `datediff` calcula a diferença em dias entre duas datas.

# @game id=gs-5-02 domain=5 type=blanks level=2 title="Limpar textos"
## Desafio
Padronize o nome do produto: **sem espaços nas pontas** e em **maiúsculas**. Mostre também o **tamanho** do texto original, em caracteres. Complete as três funções.
## Código
```sql
SELECT DISTINCT
  produto,
  [[upper]]([[trim]](produto)) AS produto_padrao,
  [[length]](produto) AS tamanho
FROM samples.padaria.vendas
ORDER BY produto
LIMIT 5
```
## Peças
lower, concat, substr, split
## Dica
Três funções de texto em inglês: "maiúsculo", "aparar" (tirar espaços) e "comprimento".
## Explicação
O que cada parte faz:

- `trim(produto)`: tira os espaços do começo e do fim (`" pão "` vira `"pão"`).
- `upper(...)`: passa para maiúsculas.
- `upper(trim(produto))`: funções **aninhadas** (uma dentro da outra) executam de dentro para fora: primeiro `trim`, depois `upper`.
- `length(produto)`: conta os caracteres do texto, incluindo espaços.
- `SELECT DISTINCT`: remove linhas repetidas, porque o mesmo produto aparece em muitas vendas.
- `ORDER BY produto` e `LIMIT 5`: ordem alfabética, 5 linhas.

Por que padronizar: na camada silver (dados limpos), padronizar texto evita que `"pix "` e `"PIX"` virem categorias diferentes em contagens e joins.

Por que não as outras peças: `lower` deixaria em minúsculas; `concat` junta textos; `substr` recorta um pedaço por posição; `split` quebra o texto numa lista.

# @game id=gs-5-03 domain=5 type=write level=2 title="Uma linha por elemento"
## Desafio
Cada evento tem um **array** (lista) de tags. Transforme essa lista em **uma linha por tag**, repetindo o número do evento.
## Código
```sql
SELECT evento, [[explode]](tags) AS tag
FROM VALUES (1, array('mobile', 'promo')), (2, array('web')) AS t(evento, tags)
```
## Aceita
- explode
## Dica
É uma função "geradora", que cria várias linhas a partir de uma. O nome é o verbo "explodir" em inglês.
## Explicação
Um **array** é uma lista de valores guardada numa única célula, como `['mobile', 'promo']`.

O que cada parte faz:

- `FROM VALUES (1, array('mobile', 'promo')), (2, array('web')) AS t(evento, tags)`: uma tabelinha com dois eventos. `array(...)` monta a lista.
- `explode(tags)`: cria uma linha para cada elemento da lista e repete as outras colunas.
- `AS tag`: o nome da coluna gerada.

O resultado tem 3 linhas: `(1, mobile)`, `(1, promo)` e `(2, web)`.

Cuidado: um array vazio ou nulo faz a linha **sumir**. Para manter a linha com NULL na tag, use `explode_outer`.

# @game id=gs-5-04 domain=5 type=blanks level=3 title="Calcular dentro do array"
## Desafio
Sem transformar a lista em linhas, calcule o **total de cada pedido** a partir do array de itens, e liste os **nomes dos produtos**. Complete a função que acumula, o símbolo das funções anônimas e a função que transforma cada item.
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
Uma função "agrega" (acumula) do valor inicial até o fim; a outra "transforma" cada elemento. As funções escritas na hora (lambdas) em SQL usam uma seta feita de traço e sinal de maior.
## Explicação
Primeiro, os termos:

- **array de structs**: uma lista em que cada item é uma "ficha" com campos. `named_struct('produto', 'pão', 'qtd', 2, 'preco', 1.5D)` cria uma ficha com três campos.
- **lambda** (função anônima): uma mini função escrita na hora. `i -> i.produto` quer dizer "para cada item `i`, devolva `i.produto`". A seta `->` separa a entrada do resultado.
- `1.5D` e `0D`: o `D` marca o número como DOUBLE (decimal).

O que cada parte faz:

- `aggregate(itens, 0D, (acc, i) -> acc + i.qtd * i.preco)`: percorre a lista acumulando um valor. Começa em `0D`. Para cada item `i`, soma `qtd * preco` ao acumulado `acc`. O resultado é o total: 2 × 1.5 + 1 × 6.0 = 9.0.
- `transform(itens, i -> i.produto)`: cria uma nova lista aplicando a lambda a cada item: `['pão', 'café']`.

Por que não explodir: essas **funções de ordem superior** (funções que recebem outra função: `transform`, `filter`, `exists`, `aggregate`) trabalham dentro do array. Assim não é preciso explodir em linhas e reagrupar, o que exigiria um *shuffle* (troca de dados entre máquinas).

Por que não as outras peças: `sum` soma uma coluna inteira, não percorre um array; `explode` cria linhas; `=>` é usado para parâmetros nomeados, não para lambdas; `filter` mantém itens que satisfazem uma condição, mas não muda cada item.

# @game id=gs-6-01 domain=6 type=blanks level=1 title="Criar uma tabela a partir de uma consulta"
## Desafio
Crie (ou recrie, se já existir) uma tabela com a receita por loja, a partir do resultado de uma consulta. Complete as palavras do comando.
## Código
```sql
[[CREATE OR REPLACE]] TABLE main.default.jogo_sql_receita_loja
[[AS]]
SELECT id_franquia, round(sum(valor_total), 2) AS receita
FROM samples.padaria.vendas
GROUP BY id_franquia
```
## Peças
INSERT INTO, CREATE VIEW, WITH, UPDATE
## Dica
É o "CTAS": criar ou substituir a tabela, e então "como" (em inglês) seguido do SELECT.
## Explicação
O que cada parte faz:

- `CREATE OR REPLACE TABLE main.default.jogo_sql_receita_loja`: cria a tabela; se ela já existir, substitui o conteúdo e o schema.
- `AS SELECT ...`: o resultado da consulta vira o conteúdo da tabela. As colunas e os tipos vêm da própria consulta.
- `round(sum(valor_total), 2) AS receita` e `GROUP BY id_franquia`: receita por loja, arredondada para 2 casas.

Essa forma se chama **CTAS** (*Create Table As Select*).

Por que `CREATE OR REPLACE` é melhor que apagar e criar de novo: ao recriar, o histórico Delta é mantido (o novo conteúdo vira mais uma versão), e quem consulta a tabela nunca a encontra inexistente. `DROP` seguido de `CREATE` perde o histórico.

Por que não as outras peças: `INSERT INTO` só acrescenta linhas a uma tabela que já existe; `CREATE VIEW` cria uma consulta salva, sem guardar dados; `WITH` define uma CTE; `UPDATE` altera linhas existentes.

# @game id=gs-6-02 domain=6 type=order level=2 title="Upsert com MERGE"
## Desafio
Ordene as linhas do script que cria uma tabela de clientes, insere dois clientes e faz um **MERGE** que atualiza os que já existem e insere os novos. Uma das linhas é armadilha.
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
Criar, popular, MERGE INTO destino USING origem ON chave, as cláusulas WHEN e, por fim, conferir com um SELECT.
## Explicação
O que cada linha faz:

- `CREATE OR REPLACE TABLE ... (id INT, cidade STRING)`: cria a tabela de destino.
- `INSERT INTO ... VALUES (1, 'Recife'), (2, 'Natal')`: dois clientes.
- `MERGE INTO main.default.jogo_sql_clientes AS t`: o destino, com apelido `t`.
- `USING (SELECT * FROM VALUES (2, 'Fortaleza'), (3, 'Olinda') AS s(id, cidade)) AS s`: a origem, com apelido `s`.
- `ON t.id = s.id`: quando uma linha da origem corresponde a uma do destino.
- `WHEN MATCHED THEN UPDATE SET cidade = s.cidade`: se o cliente já existe, troca a cidade pela da origem.
- `WHEN NOT MATCHED THEN INSERT (id, cidade) VALUES (s.id, s.cidade)`: se não existe, insere.
- `SELECT * ... ORDER BY id`: confere. O resultado: 1 Recife, 2 Fortaleza, 3 Olinda.

Por que a linha errada falha: `WHEN NOT MATCHED THEN UPDATE` é impossível. Se a linha não existe no destino, não há o que atualizar; nesse caso só cabe `INSERT`. `WHEN MATCHED` aceita `UPDATE` ou `DELETE`.

Cuidado: se a origem tiver a mesma chave repetida, o MERGE falha, porque não saberia qual linha usar.

# @game id=gs-6-03 domain=6 type=write level=2 title="Viajar no tempo"
## Desafio
Consulte a versão **1** da tabela de clientes do desafio anterior: o estado logo depois do INSERT e antes do MERGE. Complete a expressão de *time travel* (viagem no tempo).
## Código
```sql
SELECT * FROM main.default.jogo_sql_clientes [[VERSION AS OF]] 1
```
## Aceita
- VERSION AS OF
- version as of
## Dica
Três palavras em inglês, antes do número: "versão", "como" e "de".
## Explicação
Toda mudança numa tabela Delta gera uma **versão** numerada no log da tabela (a pasta `_delta_log`). Na tabela do desafio anterior: 0 = CREATE, 1 = INSERT, 2 = MERGE.

O que cada parte faz:

- `SELECT * FROM main.default.jogo_sql_clientes VERSION AS OF 1`: lê a tabela como ela estava na versão 1. O resultado: 1 Recife e 2 Natal, antes do MERGE.

Outras formas:

- `TIMESTAMP AS OF '2025-03-01 10:00:00'`: lê o estado num momento (data e hora).
- `RESTORE TABLE ... TO VERSION AS OF n`: não só consulta, mas **volta** a tabela para aquele estado.
- `DESCRIBE HISTORY tabela`: lista as versões e o que cada uma fez.

# @game id=gs-6-04 domain=6 type=blanks level=3 title="Função SQL reutilizável"
## Desafio
Crie uma **função SQL** que calcula o preço com 12% de imposto e use-a numa consulta. Complete o tipo de objeto criado, a palavra que declara o tipo devolvido e a palavra que introduz a conta.
## Código
```sql
CREATE OR REPLACE [[FUNCTION]] main.default.jogo_com_imposto(valor DOUBLE)
[[RETURNS]] DOUBLE
[[RETURN]] round(valor * 1.12, 2);
SELECT valor_total, main.default.jogo_com_imposto(valor_total) AS com_imposto
FROM samples.padaria.vendas
LIMIT 3
```
## Peças
PROCEDURE, AS, LAMBDA, UDF
## Dica
Primeiro o objeto ("função" em inglês). Depois, "devolve" o tipo (com S no fim) e, por fim, "devolva" a expressão (sem S).
## Explicação
O que cada parte faz:

- `CREATE OR REPLACE FUNCTION main.default.jogo_com_imposto(valor DOUBLE)`: cria a função, com nome de três níveis. Entre parênteses, o **parâmetro**: um número decimal chamado `valor`.
- `RETURNS DOUBLE`: declara que o resultado é um número decimal.
- `RETURN round(valor * 1.12, 2)`: a conta. Multiplicar por 1.12 acrescenta 12%; `round(..., 2)` arredonda para 2 casas decimais.
- `main.default.jogo_com_imposto(valor_total)`: usa a função na consulta, para cada linha. `LIMIT 3` mostra 3 linhas.

Funções SQL ficam guardadas no Unity Catalog, com permissões e linhagem (o registro de quem usa o quê). O motor as expande dentro da consulta, como se a conta estivesse escrita ali, sem o custo de uma UDF Python (função Python, que precisa enviar cada linha ao Python e de volta).

Por que não as outras peças: `PROCEDURE` é outro tipo de objeto, que executa comandos e não devolve valor numa expressão; `AS` não declara retorno; `LAMBDA` e `UDF` não são palavras-chave do `CREATE FUNCTION` em SQL.

# @game id=gs-7-01 domain=7 type=write level=1 title="Ver o plano"
## Desafio
Mostre o **plano de execução** da consulta (os passos que o motor vai seguir) **sem executá-la**. Escreva a palavra que vem antes da consulta.
## Código
```sql
[[EXPLAIN]]
SELECT forma_pagamento, count(*) FROM samples.padaria.vendas GROUP BY forma_pagamento
```
## Aceita
- EXPLAIN
- explain
## Dica
Uma palavra só, antes do SELECT: o verbo "explicar" em inglês.
## Explicação
O que cada parte faz:

- `EXPLAIN`: em vez de rodar a consulta, mostra o **plano físico**, a receita de passos que o motor montou.
- `SELECT forma_pagamento, count(*) ... GROUP BY forma_pagamento`: a consulta analisada, que conta as vendas por forma de pagamento.

Como ler: o plano físico se lê **de baixo para cima** (de onde os dados saem até o resultado). Procure:

- `HashAggregate` (parcial): cada pedaço dos dados conta o que tem.
- `Exchange hashpartitioning(forma_pagamento, ...)`: o *shuffle* (troca de dados entre máquinas) que junta as contagens parciais de cada forma de pagamento num mesmo lugar.
- `HashAggregate` (final): soma as contagens parciais.

Cada `Exchange` é um shuffle, o passo mais caro. Contá-los ajuda a entender o custo de uma consulta.

# @game id=gs-7-02 domain=7 type=blanks level=2 title="Forçar o broadcast"
## Desafio
Peça ao Spark para copiar a tabela pequena de lojas para todas as máquinas de trabalho, evitando mover a tabela grande de vendas. Complete com a **dica de otimização** (*hint*) escrita logo depois do SELECT.
## Código
```sql
EXPLAIN
SELECT [[/*+ BROADCAST(f) */]] f.estado, count(*) AS vendas
FROM samples.padaria.vendas t
JOIN samples.padaria.franquias f ON t.id_franquia = f.id_franquia
GROUP BY f.estado
```
## Peças
/*+ REPARTITION(f) */, -- BROADCAST, /*+ COALESCE(1) */
## Dica
Hints ficam num comentário especial que começa com `/*+` (barra, asterisco e sinal de mais) e fecha como um comentário comum. Dentro vai a palavra "transmitir" em inglês e, entre parênteses, o apelido da tabela pequena.
## Explicação
O que cada parte faz:

- O comentário especial em volta de `BROADCAST(f)` é um *hint*, um pedido ao otimizador. Ele abre com `/*+` e fecha como um comentário comum (asterisco seguido de barra). Tem forma de comentário, mas, por causa do sinal de mais logo na abertura, o Spark o lê.
- `BROADCAST(f)`: diz "copie a tabela de apelido `f` (franquias) para cada executor", ou seja, para cada máquina de trabalho.
- `EXPLAIN`: mostra o plano em vez de executar. Nele aparece `BroadcastHashJoin`.
- `JOIN ... ON t.id_franquia = f.id_franquia`: junta vendas e franquias pelo código.
- `count(*) AS vendas` e `GROUP BY f.estado`: conta vendas por estado.

Com o broadcast, as vendas ficam onde estão e não passam por *shuffle* (troca de dados pela rede); só a tabela pequena é copiada. Abaixo de 10 MB (o limite `spark.sql.autoBroadcastJoinThreshold`), o Spark já faz isso sozinho.

Por que não as outras peças: `REPARTITION(f)` redistribui com shuffle, o oposto do objetivo; `-- BROADCAST` é um comentário comum (com `--`), que o Spark ignora; `COALESCE(1)` junta tudo numa partição só, o que não ajuda o join.

# @game id=gs-7-03 domain=7 type=blanks level=2 title="Agrupar dados para ler menos"
## Desafio
Crie uma tabela com **liquid clustering** pela coluna da loja e depois reorganize e compacte os arquivos. Complete a cláusula de criação e o comando de reorganização.
## Código
```sql
CREATE OR REPLACE TABLE main.default.jogo_sql_vendas_cluster
[[CLUSTER BY]] (id_franquia)
AS SELECT * FROM samples.padaria.vendas;
[[OPTIMIZE]] main.default.jogo_sql_vendas_cluster
```
## Peças
PARTITIONED BY, VACUUM, ZORDER, ANALYZE
## Dica
A cláusula, na criação, é "agrupar por" em inglês (duas palavras). O comando que reorganiza os arquivos depois é o verbo "otimizar".
## Explicação
O que cada parte faz:

- `CREATE OR REPLACE TABLE ... CLUSTER BY (id_franquia) AS SELECT * FROM ...`: cria a tabela com as vendas, pedindo que as linhas da mesma loja fiquem juntas nos mesmos arquivos.
- `OPTIMIZE main.default.jogo_sql_vendas_cluster`: compacta arquivos pequenos e aplica a organização.

Por que isso acelera: o Delta guarda, para cada arquivo, o menor e o maior valor de cada coluna. Quando você filtra `WHERE id_franquia = 3`, ele pula arquivos inteiros que não podem conter o 3. Isso se chama *data skipping* (pular dados). Com o clustering, os valores de cada loja ficam concentrados em poucos arquivos, e o pulo é maior.

Liquid clustering substitui as técnicas antigas de partição física e ZORDER em tabelas novas, e permite trocar as colunas depois com `ALTER TABLE ... CLUSTER BY`.

Por que não as outras peças: `PARTITIONED BY` e `ZORDER` são as técnicas antigas, e não combinam com liquid clustering; `VACUUM` apaga arquivos antigos; `ANALYZE` calcula estatísticas, mas não reorganiza os arquivos.

# @game id=gs-7-04 domain=7 type=order level=3 title="Reduzir antes de juntar"
## Desafio
Ordene a consulta eficiente: primeiro **filtre e agregue** as vendas (só pix, somadas por loja) e **só depois** junte com a tabela de lojas para pegar o nome. Uma das linhas é armadilha.
## Código
```sql
WITH pix_por_loja AS (
  SELECT id_franquia, sum(valor_total) AS receita
  FROM samples.padaria.vendas
  WHERE forma_pagamento = 'pix'
  GROUP BY id_franquia
)
SELECT f.nome, round(p.receita, 2) AS receita
FROM pix_por_loja p
JOIN samples.padaria.franquias f ON p.id_franquia = f.id_franquia
ORDER BY receita DESC
LIMIT 5
```
## Peças
```sql
SELECT * FROM samples.padaria.vendas CROSS JOIN samples.padaria.franquias
```
## Dica
Uma CTE filtra e agrega; depois vem o SELECT que junta a CTE com a dimensão; por fim, ordenar e limitar.
## Explicação
O que cada parte faz:

- `WITH pix_por_loja AS (...)`: uma CTE (consulta com nome) que filtra as vendas no pix (`WHERE forma_pagamento = 'pix'`) e soma por loja (`GROUP BY id_franquia`). O resultado tem uma linha por loja.
- `SELECT f.nome, round(p.receita, 2) AS receita FROM pix_por_loja p`: usa a CTE com apelido `p`.
- `JOIN samples.padaria.franquias f ON p.id_franquia = f.id_franquia`: traz o nome de cada loja.
- `ORDER BY receita DESC` e `LIMIT 5`: as 5 lojas com mais receita no pix.

Por que é eficiente: juntar poucas linhas já agregadas (uma por loja) custa muito menos que juntar todas as vendas e só depois somar. O otimizador já "empurra" filtros para antes do join sozinho, mas agregar antes do join é uma decisão sua.

Por que a linha errada é ruim: `CROSS JOIN` combina **cada** venda com **cada** loja, sem condição. O número de linhas vira vendas × lojas, um resultado enorme e sem sentido.
