# @module n=1 title="Fundamentos da consulta" goal="SELECT, FROM, WHERE, NULL, ORDER BY, LIMIT, DISTINCT e tipos: a base de tudo, com a ordem em que o Spark realmente executa."

Neste curso você vai do primeiro `SELECT` até consultas que se escrevem em times de dados de verdade. Não é preciso saber nada de programação: a primeira lição começa do zero, explicando o que é uma tabela e como se lê um comando SQL.

O SQL usado aqui é o do **Databricks** (uma plataforma, na nuvem, para guardar e analisar grandes volumes de dados). Esse "jeito de escrever SQL", o **dialeto**, se chama **Databricks SQL** e é o mesmo do **Spark SQL** (o Spark é o motor que faz as contas por trás do Databricks). Todos os exemplos usam as tabelas de uma padaria fictícia, guardadas em `samples.padaria`.

Como estudar: rode cada exemplo no botão **Rodar**, **mude alguma coisa** (um número, uma coluna) e rode de novo. Quem aprende SQL é quem erra consultas e lê a mensagem de erro.

# @lesson id=sql-1-0 mod=1 title="Antes de tudo: tabelas, SQL e como ler um comando"

Esta lição é para quem nunca viu SQL. Se você já sabe o que é uma tabela, uma função e um texto entre aspas, pode passar rápido por ela.

## O que é uma tabela

Pense numa **planilha** do Excel ou do Google Planilhas. Uma tabela de **banco de dados** (o sistema que guarda e organiza as tabelas) é a mesma ideia:

- cada **linha** é um registro, uma "coisa" (uma venda, um cliente, uma loja);
- cada **coluna** é uma informação sobre essa coisa (o produto vendido, a quantidade, o valor);
- cada coluna tem um **tipo**: só números inteiros, só textos, só datas etc. Você verá os tipos na lição 1-3.

Um pedaço da tabela de vendas da padaria, por exemplo:

| id_transacao | produto | quantidade | valor_total | forma_pagamento |
|---|---|---|---|---|
| 1 | Queijo minas | 2 | 55.6 | pix |
| 2 | Kombucha | 1 | 15.5 | dinheiro |
| 3 | Bolo de cenoura | 1 | 32.0 | pix |

Repare que os números decimais usam **ponto**, não vírgula: `55.6` é cinquenta e cinco reais e sessenta centavos. É assim em toda a programação.

## O que é SQL

**SQL** (lê-se "ésse-quê-éle" ou "síquel") é uma linguagem para **fazer perguntas a tabelas**. Cada pergunta se chama **consulta** (*query*, em inglês). Você escreve o que quer ("me mostre o produto e o valor de cada venda acima de 100 reais"), e o sistema devolve uma nova tabela com a resposta, o **resultado**.

Neste app, cada bloco de código SQL tem um botão **Rodar**. O resultado aparece logo abaixo, também em forma de tabela.

## Sua primeira consulta

A palavra `SELECT` (em inglês, "selecione") pede ao SQL que mostre alguma coisa. A consulta mais simples possível não usa tabela nenhuma: só pede uma conta.

```sql
SELECT 2 + 3
```

O resultado é uma tabelinha com uma linha e uma coluna, contendo `5`. O nome da coluna é o próprio texto da conta: `2 + 3` aqui no app, `(2 + 3)` no Databricks.

Para dar um nome melhor à coluna, use `AS` ("como") seguido do nome. E para mostrar mais de uma coisa, separe-as com **vírgula**:

```sql
SELECT 2 + 3 AS conta, 'padaria' AS palavra
```

Agora o resultado tem duas colunas, `conta` (com 5) e `palavra` (com o texto padaria).

## Como ler um comando SQL

Algumas regras valem para todo o curso:

- **Palavras-chave** são as palavras reservadas da linguagem, como `SELECT`, `FROM`, `WHERE` e `AS`. Por costume, são escritas em MAIÚSCULAS para se destacarem, mas `select` também funciona.
- **Quebras de linha e espaços extras não importam.** Uma consulta grande costuma ser escrita em várias linhas só para ficar fácil de ler.
- **Vírgula separa itens de uma lista**, por exemplo as colunas que você quer ver. Esquecer a vírgula, ou pôr uma vírgula sobrando antes do `FROM`, é o erro mais comum de quem começa.
- **Texto vai entre aspas simples**: `'pix'`, `'Croissant'`. Sem as aspas, o SQL acha que é o nome de uma coluna. **Números vão sem aspas**: `100`, `2.5`. Um texto entre aspas é chamado de *string* em programação.
- **Comentários** começam com dois hifens `--`. Tudo o que vem depois deles, até o fim da linha, é ignorado pelo SQL: serve para explicar o código a quem lê.
- **Contas** usam `+` (somar), `-` (subtrair), `*` (multiplicar) e `/` (dividir).

## Funções: pequenas ferramentas prontas

Uma **função** é uma ferramenta pronta que recebe valores, faz um trabalho e devolve um resultado. Pense numa máquina de suco: você põe as laranjas, ela devolve o suco.

Você usa uma função escrevendo o **nome** dela e, entre **parênteses**, os valores que ela recebe. Esses valores se chamam **argumentos**. Quando há mais de um argumento, eles são separados por vírgula.

```sql
SELECT
  upper('pix')        AS maiusculas,   -- upper: põe o texto em maiúsculas
  length('padaria')   AS letras,       -- length: conta os caracteres do texto
  round(3.14159, 2)   AS arredondado   -- round: arredonda o número para 2 casas decimais
```

O resultado tem uma linha: `PIX`, `7` e `3.14`.

- `upper('pix')`: um argumento, o texto. Devolve o texto em maiúsculas.
- `length('padaria')`: conta quantos caracteres (letras, números, espaços) o texto tem.
- `round(3.14159, 2)`: dois argumentos. O primeiro é o número; o segundo, quantas casas decimais manter.

Funções podem ficar **uma dentro da outra**, como em `round(avg(valor_total), 2)`, que você verá no módulo 2 (`avg` calcula a média de uma coluna). Nesse caso, leia **de dentro para fora**: primeiro roda a função de dentro, e o resultado dela vira o argumento da de fora.

## Nomes com pontos: onde a tabela mora

As tabelas ficam organizadas como num **armário de arquivos**:

- o **catálogo** é o armário (aqui, `samples`);
- o **schema** é uma gaveta dentro do armário (aqui, `padaria`);
- a **tabela** é uma pasta dentro da gaveta (aqui, `vendas`).

O nome completo junta os três com pontos: `samples.padaria.vendas`. O ponto significa "dentro de". Você verá isso em todos os exemplos.

## Na vida real

- Profissionais de dados escrevem SQL todos os dias, para responder perguntas de negócio, montar relatórios e preparar dados para outros sistemas.
- Ler a mensagem de erro com calma resolve a maioria dos problemas. Ela costuma dizer qual nome não foi encontrado ou onde a sintaxe quebrou.

> **Pegadinha:** `'pix'` (com aspas) é um texto; `pix` (sem aspas) é o nome de uma coluna. Se você esquecer as aspas, o SQL vai procurar uma coluna chamada `pix`, não vai achar e vai dar erro.

# @lesson id=sql-1-1 mod=1 title="Como uma consulta é lida: SELECT, FROM e a ordem de execução"

Uma consulta SQL descreve **o que** você quer, não **como** buscar. Quem decide o como é o **otimizador** do Spark, chamado Catalyst: uma parte do sistema que escolhe, sozinha, o caminho mais rápido para chegar à resposta. Mas existe uma ordem lógica fixa em que as partes de uma consulta são avaliadas, e entender essa ordem resolve metade dos erros de quem está começando.

## As tabelas deste curso

Quatro tabelas da padaria fictícia, no catálogo `samples`, schema `padaria`:

| Tabela | Uma linha é… | Colunas principais |
|---|---|---|
| `vendas` | uma venda | `id_transacao`, `id_cliente`, `id_franquia`, `data_hora`, `produto`, `quantidade`, `preco_unitario`, `valor_total`, `forma_pagamento` |
| `clientes` | um cliente | `id_cliente`, `nome`, `sobrenome`, `cidade`, `estado` |
| `franquias` | uma loja | `id_franquia`, `nome`, `cidade`, `estado`, `porte` |
| `avaliacoes` | uma avaliação | `id_avaliacao`, `id_franquia`, `texto`, `data_avaliacao` |

Os nomes que começam com `id_` são **identificadores**: números que identificam cada venda, cliente ou loja. O `id_franquia` de uma venda diz em qual loja ela aconteceu.

> **No Databricks de verdade:** este conjunto de dados existe como `samples.bakehouse`, com tabelas e colunas em inglês (`sales_transactions`, `totalPrice`...). Aqui os nomes foram traduzidos para facilitar o estudo. Os comandos e funções são os mesmos.

O nome completo de uma tabela no **Unity Catalog** (o sistema do Databricks que organiza e controla o acesso às tabelas) tem **três partes**: `catálogo.schema.tabela`. Você pode encurtar com `USE CATALOG samples` e `USE SCHEMA padaria`, que dizem "a partir de agora, estou trabalhando neste armário e nesta gaveta". Depois disso, `vendas` sozinho já bastaria. Mas em código de produção (o código que roda de verdade, todo dia, para a empresa) o nome completo evita surpresas.

## SELECT e FROM

### `SELECT colunas FROM tabela`

**Para que serve:** escolher quais colunas (ou expressões) você quer de uma tabela.

**Como funciona:** o `FROM` ("de") diz de onde vêm as linhas; o `SELECT` diz o que mostrar de cada linha. O asterisco `*` logo depois do `SELECT` significa "todas as colunas".

```sql
SELECT * FROM samples.padaria.vendas LIMIT 5
```

O `LIMIT 5` no final corta o resultado nas 5 primeiras linhas (você verá detalhes na lição 1-3). Sem ele, viriam todas as vendas. O resultado mostra 5 vendas com todas as 9 colunas da tabela.

Em análise exploratória (quando você só está olhando os dados para entendê-los), `SELECT *` é ótimo. Em código que vai para produção, **liste as colunas**, separadas por vírgula:

```sql
SELECT id_transacao, produto, quantidade, valor_total
FROM samples.padaria.vendas
LIMIT 5
```

Agora o resultado tem só as 4 colunas pedidas, na ordem em que foram escritas.

Por que listar as colunas? Por dois motivos. Primeiro: se alguém adicionar uma coluna na tabela, seu resultado não muda sem você saber. Segundo: o Spark lê menos dados. Os formatos em que o Databricks guarda as tabelas (Delta e Parquet) são **colunares**: cada coluna fica guardada separada, então só as colunas pedidas são lidas do disco.

### Expressões e apelidos (`AS`)

No `SELECT` cabem **expressões**, não só colunas: contas, funções, textos. O `AS` dá um nome, um **apelido**, à coluna resultante. Vamos por partes.

**Passo 1: uma conta.** Dentro do `SELECT`, o `*` entre duas colunas é **multiplicação** (só o `*` sozinho, logo depois do `SELECT`, significa "todas as colunas").

```sql
SELECT
  produto,
  quantidade,
  preco_unitario,
  quantidade * preco_unitario AS valor_calculado   -- quantidade vezes o preço
FROM samples.padaria.vendas
LIMIT 5
```

A conta é feita **linha a linha**: para cada venda, multiplica a quantidade pelo preço daquela venda. A coluna nova se chama `valor_calculado`. Na primeira venda, 2 × 27.8 dá 55.6.

**Passo 2: uma função e um texto.** A função `upper` (vista na lição anterior) também funciona com colunas. E o operador `||` **gruda textos** (o nome técnico é *concatenar*): `'loja ' || id_franquia` junta o texto `loja ` com o número da loja (o número é convertido em texto automaticamente antes de grudar).

```sql
SELECT
  forma_pagamento,
  upper(forma_pagamento)  AS pagamento,   -- texto em maiúsculas
  'loja ' || id_franquia  AS loja         -- 'loja ' grudado ao número da loja
FROM samples.padaria.vendas
LIMIT 5
```

Na primeira linha, `pix` vira `PIX` e a loja aparece como `loja 2`. Repare no espaço dentro de `'loja '`: sem ele, sairia `loja2`.

**Tudo junto:**

```sql
SELECT
  produto,
  quantidade * preco_unitario             AS valor_calculado,
  valor_total,
  valor_total - quantidade * preco_unitario AS diferenca,
  upper(forma_pagamento)             AS pagamento,
  'loja ' || id_franquia           AS loja
FROM samples.padaria.vendas
LIMIT 5
```

A coluna `diferenca` subtrai o valor calculado do valor registrado. Ela dá `0.0` nas linhas mostradas: o valor total registrado bate com quantidade × preço. Como na matemática da escola, a multiplicação é feita antes da subtração.

Repare em três coisas:

- `||` concatena textos (o mesmo que a função `concat(a, b)`).
- O `AS` é opcional (`quantidade * preco_unitario valor_calculado` também funciona), mas deixá-lo explícito torna o código mais legível.
- Nomes com espaço ou acento precisam de **crase** (o acento grave, a tecla do `` ` ``) em volta: ``SELECT valor_total AS `valor total` ``. Evite: use `snake_case`, o padrão de escrever tudo em minúsculas, sem acento, com `_` no lugar do espaço (`valor_total`).

## A ordem lógica de execução

Uma consulta completa pode ter várias **cláusulas** (as partes que começam com uma palavra-chave). Você ainda não conhece todas, e tudo bem: cada uma terá sua lição. Por enquanto, um resumo de uma linha:

- `WHERE`: filtra linhas (lição 1-2).
- `GROUP BY`: junta as linhas em grupos para resumir, como "total por produto" (módulo 2).
- `HAVING`: filtra os grupos (módulo 2).
- `ORDER BY`: ordena o resultado (lição 1-3).
- `DISTINCT`: tira linhas repetidas (lição 1-3).
- `LIMIT` / `OFFSET`: corta o resultado (lição 1-3).
- `JOIN`: combina duas tabelas (módulo 3).

Você **escreve** nesta ordem:

```text
SELECT … FROM … WHERE … GROUP BY … HAVING … ORDER BY … LIMIT …
```

Mas o Spark **avalia** nesta:

1. `FROM` (e os `JOIN`s): monta o conjunto de linhas.
2. `WHERE`: filtra linhas.
3. `GROUP BY`: agrupa.
4. `HAVING`: filtra grupos.
5. `SELECT`: calcula as colunas e os apelidos (e as funções de janela, um tipo de cálculo que você verá no módulo 4).
6. `DISTINCT`: remove duplicatas.
7. `ORDER BY`: ordena.
8. `LIMIT` / `OFFSET`: corta.

É como uma receita de bolo: primeiro você pega os ingredientes (`FROM`), separa os que vai usar (`WHERE`), e só no fim decide como arrumar o bolo no prato (`ORDER BY`) e quantas fatias servir (`LIMIT`).

A consequência prática mais importante: **o apelido criado no SELECT ainda não existe no WHERE**, porque o WHERE roda antes. Esta consulta falha no Databricks (o bloco não roda aqui; as linhas com `--` mostram a mensagem de erro):

```sql norun
SELECT produto, quantidade * preco_unitario AS valor
FROM samples.padaria.vendas
WHERE valor > 100
-- [UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter
-- with name `valor` cannot be resolved.
```

O trecho entre colchetes `[ ]` é o código do erro, bom para pesquisar. O resto diz, em português: "uma coluna, variável ou parâmetro de função com o nome `valor` não pode ser encontrada". Variável e parâmetro são recursos que não usamos neste curso; aqui o que importa é "coluna". O `WHERE valor > 100` quer dizer "só as linhas em que `valor` é maior que 100", e o WHERE ainda não conhece `valor`.

> **Observação:** o Databricks aceita reutilizar um apelido **dentro do próprio SELECT** (o chamado *lateral column alias*, "apelido de coluna lateral": `SELECT a * 2 AS b, b + 1 AS c`), mas não no WHERE. O simulador daqui é mais permissivo e às vezes aceita o apelido no WHERE: não conte com isso. O hábito seguro é repetir a expressão no WHERE, como abaixo, ou usar uma consulta dentro de outra (subconsulta, no módulo 3, ou CTE, no módulo 4).

```sql
SELECT produto, quantidade * preco_unitario AS valor
FROM samples.padaria.vendas
WHERE quantidade * preco_unitario > 100
LIMIT 5
```

O resultado mostra 5 vendas com valor acima de 100. Pode aparecer algum valor com muitas casas decimais, como `239.39999999999998`: é um pequeno erro de arredondamento do computador com números decimais, explicado na lição 1-3.

Já no `ORDER BY` o apelido existe, porque ele roda depois do SELECT. O `DESC` pede ordem decrescente (do maior para o menor):

```sql
SELECT produto, quantidade * preco_unitario AS valor
FROM samples.padaria.vendas
ORDER BY valor DESC
LIMIT 5
```

O resultado mostra as 5 vendas de maior valor; todas são de Torta de limão.

## Descobrir o que existe

Antes de consultar uma tabela nova, olhe o **schema** dela. Aqui a palavra tem um segundo sentido: a "ficha técnica" da tabela, com o nome e o tipo de cada coluna.

```sql
DESCRIBE samples.padaria.vendas
```

O resultado tem uma linha por coluna da tabela: o nome (`col_name`), o tipo (`data_type`, como `int` e `bigint` para inteiros, `string` para texto, `double` para número decimal e `timestamp` para data com hora) e um comentário, que aqui está vazio. Os tipos serão explicados na lição 1-3.

```sql
SHOW TABLES IN samples.padaria
```

Mostra as tabelas que existem dentro do schema `padaria`: `avaliacoes`, `clientes`, `franquias` e `vendas`, uma por linha. Ao lado do nome aparecem o schema (`padaria`) e uma coluna `isTemporary` ("é temporária?"), que aqui é `false` (não) para todas.

Existem variações mais detalhadas. `DESCRIBE TABLE EXTENDED` mostra também quem é o dono da tabela, onde os arquivos estão guardados, o formato e outras configurações. `DESCRIBE DETAIL` (só para tabelas no formato Delta, o padrão do Databricks) mostra quantos arquivos a tabela tem e o tamanho total.

## Na vida real

- No Databricks você escreve SQL em três lugares, e o dialeto é o mesmo em todos:
  - no **SQL Editor**, uma tela própria para SQL, que roda num **SQL warehouse** (o conjunto de computadores que executa as consultas);
  - em **notebooks**, documentos com blocos de código, como este app, usando células que começam com `%sql` (a marca que diz "esta célula é SQL") ou o comando `spark.sql(...)` da linguagem de programação Python;
  - em **pipelines declarativos** (Lakeflow), que são processos automáticos que atualizam tabelas.
- Em times maduros, toda consulta que vira tabela fica guardada no **Git** (um sistema que registra cada versão do código e quem mudou o quê), com colunas listadas e nomes em `snake_case`.
- O SQL Editor tem limite de linhas exibidas; para "ver tudo" você grava numa tabela ou exporta, não aumenta o LIMIT.

> **Pegadinha:** `LIMIT` sem `ORDER BY` devolve linhas **quaisquer**. Num **cluster** de verdade (um grupo de computadores trabalhando juntos), os dados ficam divididos entre várias máquinas, e rodando duas vezes o resultado pode mudar. Se a ordem importa, ordene.

# @lesson id=sql-1-2 mod=1 title="Filtrar linhas: WHERE, operadores e a lógica do NULL"

O `WHERE` ("onde") recebe uma **condição** e mantém só as linhas em que ela é verdadeira. Uma condição é uma pergunta de sim ou não sobre cada linha, como "o valor é maior ou igual a 200?". O SQL testa a pergunta linha por linha: as que respondem "sim" (verdadeiro, `true`) ficam; as que respondem "não" (falso, `false`) saem.

Parece simples, e é, até aparecer o `NULL`.

## Comparações e operadores lógicos

### `=`, `<>` (ou `!=`), `>`, `>=`, `<`, `<=`

Estes símbolos são os **operadores de comparação**:

| Símbolo | Significa |
|---|---|
| `=` | igual a |
| `<>` ou `!=` | diferente de (os dois são iguais) |
| `>` | maior que |
| `>=` | maior ou igual a |
| `<` | menor que |
| `<=` | menor ou igual a |

```sql
SELECT id_transacao, produto, valor_total
FROM samples.padaria.vendas
WHERE valor_total >= 200
ORDER BY valor_total DESC
```

O resultado traz só as vendas de 200 reais ou mais, da maior para a menor (o `ORDER BY ... DESC` é detalhado na lição 1-3). A primeira é uma Torta de limão de 348.

Para comparar com texto, use aspas: `WHERE forma_pagamento = 'pix'`. A comparação de texto **diferencia maiúsculas de minúsculas**: `'pix'` não é igual a `'PIX'`.

### `AND`, `OR`, `NOT` e parênteses

Para juntar condições, use os **operadores lógicos**:

- `AND` ("e"): a linha passa se **as duas** condições forem verdadeiras.
- `OR` ("ou"): a linha passa se **pelo menos uma** for verdadeira.
- `NOT` ("não"): inverte a condição. `NOT forma_pagamento = 'pix'` pega tudo o que não é pix.

```sql
SELECT id_transacao, produto, forma_pagamento
FROM samples.padaria.vendas
WHERE NOT forma_pagamento = 'pix'
LIMIT 5
```

Aparecem só vendas em dinheiro ou cartão.

Quando você mistura `AND` e `OR`, o `AND` é resolvido primeiro (dizemos que ele tem **precedência** maior), como a multiplicação vem antes da soma na matemática. Na dúvida, **use parênteses**: o que está dentro deles é resolvido antes, e eles deixam a intenção explícita para quem lê depois.

```sql
-- vendas no pix que são grandes (5 unidades ou mais) OU que são de torta de limão
SELECT produto, quantidade, forma_pagamento
FROM samples.padaria.vendas
WHERE forma_pagamento = 'pix' AND (quantidade >= 5 OR produto = 'Torta de limão')
LIMIT 10
```

Todas as linhas do resultado são pix, e cada uma tem quantidade 5 ou mais ou é Torta de limão.

Tire os parênteses e compare os resultados: sem eles, a consulta vira `(pix AND quantidade >= 5) OR torta`, que é outra pergunta. Aí aparecem também tortas de limão pagas de outras formas (no cartão, por exemplo), porque a parte "OU é torta" passa a valer sozinha.

## Atalhos de filtro

### `IN (lista)`

Testa se o valor está numa lista. Equivale a vários `OR` com `=`: `produto IN ('Baguete', 'Croissant')` é o mesmo que `produto = 'Baguete' OR produto = 'Croissant'`.

```sql
SELECT DISTINCT produto
FROM samples.padaria.vendas
WHERE produto IN ('Baguete', 'Croissant', 'Kombucha')
```

O `DISTINCT` logo depois do `SELECT` tira as repetições (detalhes na lição 1-3): sem ele, cada venda desses produtos viraria uma linha. O resultado tem 3 linhas, uma por produto da lista.

### `BETWEEN a AND b`

"Entre a e b". Inclui **as duas pontas**: `BETWEEN 100 AND 120` é o mesmo que `>= 100 AND <= 120`. Cuidado com datas e horários (veja a pegadinha no fim).

```sql
SELECT id_transacao, valor_total
FROM samples.padaria.vendas
WHERE valor_total BETWEEN 100 AND 120
```

Aparecem só vendas com valor de 100 a 120 reais, inclusive.

### `LIKE` e `ILIKE`

Servem para buscar **padrões de texto**, como "começa com B" ou "contém 'de'". Dentro do padrão, dois símbolos têm significado especial:

- `%` corresponde a qualquer sequência de caracteres, de qualquer tamanho (inclusive nenhum caractere);
- `_` corresponde a exatamente um caractere.

```sql
SELECT DISTINCT produto
FROM samples.padaria.vendas
WHERE produto LIKE 'B%'   -- começa com B, seguido de qualquer coisa
```

O resultado traz Baguete, Bolo de cenoura e Brigadeiro gourmet. Experimente também `'%de%'` (contém "de" em qualquer lugar) e `'_olo%'` (um caractere qualquer, depois "olo", depois qualquer coisa).

O `LIKE` diferencia maiúsculas de minúsculas. O `ILIKE` faz a mesma coisa, mas **ignora** essa diferença:

```sql
SELECT DISTINCT produto
FROM samples.padaria.vendas
WHERE produto ILIKE '%ca%'
```

O resultado traz `Café especial 250g`: o `ILIKE` aceita o "Ca" maiúsculo. No Databricks, `LIKE '%ca%'` não acharia esse produto.

> **No simulador:** o `LIKE` daqui não diferencia maiúsculas de minúsculas. No Databricks de verdade, diferencia. Escreva pensando no Databricks.

Para padrões mais complexos existe `RLIKE` (ou `regexp`), com **expressões regulares** (uma mini-linguagem para descrever padrões de texto), que você verá no módulo 5.

## NULL: o valor desconhecido

`NULL` é a marca de **valor ausente**. Não é zero nem texto vazio: é **"não sei"**. Por exemplo, uma venda em que o cliente não se identificou teria `NULL` em `id_cliente`.

E qualquer comparação com "não sei" resulta em "não sei". Se eu não sei a sua idade, não sei dizer se ela é igual à minha.

O bloco abaixo, como o `SELECT 2 + 3` da primeira lição, não usa tabela: só testa expressões. Cada linha é uma pergunta, e o resultado mostra a resposta de cada uma (`true`, `false` ou `NULL`). Rode:

```sql
SELECT
  NULL = NULL               AS igual,              -- "não sei" é igual a "não sei"?
  1 = NULL                  AS um_igual_null,      -- 1 é igual a "não sei"?
  NULL IS NULL              AS eh_null,            -- "não sei" é nulo?
  NULL <=> NULL             AS igual_null_safe,    -- igualdade que trata NULL como valor
  1 IS DISTINCT FROM NULL   AS distinto,           -- 1 é diferente de NULL?
  NULL AND false            AS null_e_falso,
  NULL OR true              AS null_ou_verdadeiro
```

O que você verá:

- `igual` e `um_igual_null` dão `NULL`: comparar com `=` contra "não sei" dá "não sei".
- `eh_null`, `igual_null_safe` e `distinto` dão `true`.
- `null_e_falso` dá `false` e `null_ou_verdadeiro` dá `true` (veja o porquê abaixo).

É a **lógica de três valores**: verdadeiro, falso e desconhecido (`NULL`). O `WHERE` só deixa passar o que é **verdadeiro**: linhas em que a condição dá `NULL` somem, silenciosamente.

Regras que você vai usar sempre:

- Para testar nulo, use `IS NULL` / `IS NOT NULL`. Nunca `= NULL`.
- `<=>` é a igualdade "null-safe" (segura para nulos): ela trata dois `NULL` como iguais, então `NULL <=> NULL` é verdadeiro. O padrão SQL equivalente é `IS NOT DISTINCT FROM`; o contrário, `IS DISTINCT FROM`, quer dizer "diferente, tratando NULL como um valor comum".
- `NULL AND false` é falso, porque para o `AND` basta um lado falso: seja qual for o "não sei", o resultado é falso. `NULL OR true` é verdadeiro, porque para o `OR` basta um lado verdadeiro. Os outros casos dão `NULL`.

### `coalesce`, `nvl` e `nullif`

Três funções para lidar com nulos:

- `coalesce(a, b, c, ...)` devolve o **primeiro argumento que não é nulo**. É o jeito padrão de trocar `NULL` por um valor.
- `nvl(a, b)` é a versão de dois argumentos: devolve `a`, ou `b` se `a` for nulo.
- `nullif(a, b)` faz o caminho inverso: devolve `NULL` quando `a = b`, e `a` nos outros casos.

```sql
SELECT
  coalesce(NULL, NULL, 'terceiro') AS primeiro_nao_nulo,   -- 'terceiro'
  nvl(NULL, 0)                     AS com_padrao,          -- 0
  nullif(10, 10)                   AS vira_null,           -- NULL, porque 10 = 10
  10 / nullif(0, 0)                AS divisao_segura       -- 10 / NULL = NULL
```

O resultado é uma linha com `terceiro`, `0`, `NULL` e `NULL`.

O último caso merece atenção. Dividir por zero não tem resposta na matemática. Com `nullif(divisor, 0)`, um divisor zero vira `NULL`, e qualquer conta com `NULL` dá `NULL`. Assim, em vez de um erro, a divisão devolve "não sei". É útil para evitar divisão por zero.

## A armadilha do NOT IN com NULL

`NOT IN (lista)` é o contrário do `IN`: passa a linha se o valor **não** está na lista. Mas, se a lista tiver um `NULL`, **nenhuma linha passa**: `x NOT IN (1, NULL)` vira `x <> 1 AND x <> NULL`, e `x <> NULL` é sempre `NULL` (não sei), nunca verdadeiro.

Para ver isso, vamos contar linhas. A função `count(*)` conta quantas linhas sobraram depois do filtro (ela é explicada em detalhe no módulo 2):

```sql
SELECT count(*) AS linhas
FROM samples.padaria.vendas
WHERE id_franquia NOT IN (1, 2, NULL)
```

O resultado é uma linha com o número `0`: nenhuma venda passou no filtro. Tire o `NULL` da lista e rode de novo: a contagem vira `352` (as 400 vendas menos as das lojas 1 e 2). Quando a lista vem de outra consulta (uma subconsulta) que pode ter nulos, prefira `NOT EXISTS` (módulo 3).

## Na vida real

- Filtre **o mais cedo possível**. Em tabelas Delta, o filtro do WHERE é aplicado já na leitura dos arquivos (*predicate pushdown*, "empurrar o filtro para baixo"). O Delta guarda, para cada arquivo, o menor e o maior valor de cada coluna; se o filtro pede valores fora dessa faixa, o Spark pula o arquivo inteiro sem abrir.
- Colunas de data costumam ser o filtro mais importante de uma consulta. Em tabelas grandes, uma consulta sem filtro de data é suspeita.

> **Pegadinha:** a coluna `data_hora` guarda data **e** hora, no formato `'AAAA-MM-DD HH:MM:SS'` (por exemplo, `'2025-01-31 15:30:00'`). Quando você compara com um texto só de data, como `'2025-01-31'`, o SQL completa com meia-noite: `2025-01-31 00:00:00`. Por isso `data_hora BETWEEN '2025-01-01' AND '2025-01-31'` **perde** as vendas do dia 31 depois da meia-noite. Para intervalos de tempo, use `>= início AND < fim_exclusivo`: `data_hora >= '2025-01-01' AND data_hora < '2025-02-01'`.

# @lesson id=sql-1-3 mod=1 title="Ordenar, limitar, eliminar duplicatas e entender tipos"

## ORDER BY

`ORDER BY` ("ordenar por") ordena o resultado. `ASC` (crescente: do menor para o maior, ou de A a Z) é o padrão; `DESC` (decrescente) inverte. Dá para ordenar por várias colunas, separadas por vírgula: a segunda desempata a primeira.

```sql
SELECT produto, forma_pagamento, valor_total
FROM samples.padaria.vendas
ORDER BY produto ASC, valor_total DESC
LIMIT 10
```

O resultado vem em ordem alfabética de produto (as primeiras linhas são de Baguete); dentro do mesmo produto, as vendas maiores vêm primeiro.

### Uma tabela inventada na hora: `VALUES`

Para testar uma ideia sem depender de uma tabela real, dá para montar uma tabelinha temporária dentro da própria consulta:

```sql
SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(numero, letra)
```

- `VALUES` introduz os dados; cada par de parênteses é **uma linha**, e as linhas são separadas por vírgula.
- `AS t(numero, letra)` dá o nome `t` à tabela e os nomes `numero` e `letra` às colunas, na ordem.

O resultado tem 2 linhas e 2 colunas. Vamos usar esse truque para testar a ordenação com nulos.

### Onde ficam os NULL

No Spark, em ordem crescente os `NULL` vêm **primeiro**; em decrescente, **por último**. Você controla com `NULLS FIRST` (nulos primeiro) / `NULLS LAST` (nulos por último):

```sql
SELECT * FROM VALUES (3), (NULL), (1), (2) AS t(x)
ORDER BY x DESC NULLS FIRST
```

Aqui a tabela tem uma única coluna, `x`, com 4 linhas. O resultado vem na ordem `NULL`, 3, 2, 1: decrescente, mas com o nulo forçado para o topo. Tire o `NULLS FIRST` e o nulo vai para o fim.

### Ordenar por posição

`ORDER BY 2 DESC` ordena pela **segunda coluna** do SELECT:

```sql
SELECT produto, valor_total
FROM samples.padaria.vendas
ORDER BY 2 DESC   -- 2 = segunda coluna do SELECT, ou seja, valor_total
LIMIT 3
```

O resultado são as 3 vendas de maior valor, todas de Torta de limão a 348.0. É prático para testes rápidos, mas frágil em código: se alguém mudar a ordem das colunas, a ordenação muda junto.

## LIMIT e OFFSET

`LIMIT n` corta o resultado em `n` linhas; `OFFSET k` pula as `k` primeiras. Juntos fazem **paginação** (mostrar os resultados de pouco em pouco, como as páginas de uma busca na internet):

```sql
SELECT id_transacao, valor_total
FROM samples.padaria.vendas
ORDER BY valor_total DESC
LIMIT 3 OFFSET 3
```

Isso pula as 3 primeiras linhas da lista ordenada e traz as 3 seguintes: da 4ª à 6ª maior venda. No resultado as três têm valor 290.0, porque vários valores se repetem: há três vendas de 348.0 no topo, que foram puladas.

Para "top N por grupo" (por exemplo, as 3 maiores vendas **de cada produto**), `LIMIT` não serve, porque ele corta o resultado inteiro, não cada grupo. Para isso você vai usar funções de janela no módulo 4.

## DISTINCT

Remove linhas repetidas **considerando todas as colunas do SELECT**.

```sql
SELECT DISTINCT forma_pagamento FROM samples.padaria.vendas
```

São 400 vendas, mas só 3 formas de pagamento: o resultado tem 3 linhas (`pix`, `dinheiro` e `cartao`).

```sql
SELECT DISTINCT produto, forma_pagamento
FROM samples.padaria.vendas
ORDER BY produto
LIMIT 8
```

O segundo exemplo devolve combinações únicas de produto e pagamento, não produtos únicos: Baguete aparece 3 vezes, uma com cada forma de pagamento. E `count(DISTINCT coluna)` conta valores distintos (módulo 2).

> **Custo:** num cluster, os dados ficam espalhados entre várias máquinas. Para achar linhas iguais, o Spark precisa levar as linhas iguais para a mesma máquina e comparar. Essa troca de dados pela rede se chama **shuffle** (embaralhamento) e é uma das operações mais caras. Por isso, `DISTINCT` em tabela grande custa caro. Não use `DISTINCT` para "consertar" um JOIN (combinação de tabelas, módulo 3) que duplicou linhas; descubra por que duplicou.

## Tipos de dados

Toda coluna tem um tipo, que diz que espécie de valor ela guarda. Os principais no Databricks:

| Tipo | Exemplo | Observação |
|---|---|---|
| `INT`, `BIGINT` | `42` | números inteiros; `BIGINT` aceita números bem maiores (até cerca de 9 quintilhões) |
| `DOUBLE` | `3.14` | número decimal "aproximado" (*ponto flutuante*): rápido, mas com pequenos erros de arredondamento |
| `DECIMAL(p,s)` | `DECIMAL(10,2)` | número decimal exato: use para **dinheiro**. `p` é o total de dígitos e `s` quantos ficam depois do ponto |
| `STRING` | `'abc'` | texto, sem limite de tamanho |
| `BOOLEAN` | `true` | verdadeiro (`true`) ou falso (`false`) |
| `DATE`, `TIMESTAMP` | `DATE'2025-01-31'` | data; data com hora (`TIMESTAMP'2025-01-31 15:30:00'`) |
| `ARRAY`, `STRUCT`, `MAP` | | tipos complexos, que guardam vários valores numa célula (módulo 5) |

Escrever o tipo antes do texto, como em `DATE'2025-01-31'`, transforma o texto num valor daquele tipo. Sem o `DATE`, `'2025-01-31'` seria só um texto.

A função `typeof(valor)` diz o tipo de um valor:

```sql
SELECT typeof(1) AS a, typeof(1.5) AS b, typeof('x') AS c, typeof(DATE'2025-01-31') AS d
```

Aqui o resultado é `int`, `double`, `string` e `date`.

> **No Databricks de verdade:** um número com ponto escrito direto no código, como `1.5`, é tratado como `DECIMAL` (o `typeof` mostra `decimal(2,1)`). Para que seja `DOUBLE`, escreva `1.5D`. O simulador daqui mostra `double` nos dois casos.

### `CAST` e `try_cast`

`CAST(x AS tipo)` converte um valor para outro tipo. O atalho `x::tipo` faz o mesmo.

```sql
SELECT
  CAST('42' AS INT) + 1      AS soma,    -- o texto '42' vira o número 42; 42 + 1 = 43
  '3.5'::DOUBLE * 2          AS dobro,   -- o texto '3.5' vira o número 3.5; vezes 2 = 7.0
  CAST(data_hora AS DATE)    AS dia      -- data com hora vira só a data
FROM samples.padaria.vendas
LIMIT 3
```

Cada linha mostra `43`, `7.0` e o dia de uma venda (por exemplo, `2025-03-09`), sem a hora.

E se o texto não for um número? Aqui entra uma mudança importante. O modo **ANSI** é um conjunto de regras do padrão oficial do SQL, mais rígidas. No **Databricks Runtime 17+** (a versão do software do Databricks) **e no Spark 4.0, o modo ANSI vem ligado por padrão**, e um `CAST` inválido **gera erro** (`CAST_INVALID_INPUT`) em vez de devolver `NULL` silenciosamente. Para dados sujos, use `try_cast`, que devolve `NULL` quando não consegue converter. Do mesmo jeito, `try_divide(a, b)` divide `a` por `b` e devolve `NULL` quando `b` é zero, em vez de dar erro:

```sql
SELECT try_cast('dez' AS INT) AS invalido, try_cast('10' AS INT) AS valido, try_divide(10, 0) AS divisao
```

O resultado é `NULL`, `10` e `NULL`: `'dez'` não é um número, e não existe divisão por zero.

> **No simulador:** o motor daqui roda com o comportamento antigo (ANSI desligado), então um `CAST('dez' AS INT)` devolve `NULL` em vez de erro. Escreva sempre como se o ANSI estivesse ligado: `try_cast` e `try_divide` quando o dado pode estar errado.

## Juntando as peças

Uma consulta completa do módulo 1: as 5 vendas de maior valor no pix, de produtos que não são bebida, com o dia da venda e o valor formatado.

Há uma função nova: `format_number(número, casas)` transforma o número num **texto** formatado, com o número de casas decimais pedido e separador de milhar (`1234.5` vira `1,234.50`, no padrão americano).

```sql
SELECT
  id_transacao,
  CAST(data_hora AS DATE)          AS dia,     -- só a data, sem hora
  produto,
  quantidade                        AS qtd,     -- apelido mais curto
  format_number(valor_total, 2)    AS valor    -- texto com 2 casas decimais
FROM samples.padaria.vendas
WHERE forma_pagamento = 'pix'                               -- só pix
  AND produto NOT IN ('Kombucha', 'Suco de laranja 1L')     -- tira as bebidas
  AND valor_total IS NOT NULL                               -- ignora valores ausentes
ORDER BY valor_total DESC                                   -- maiores primeiro
LIMIT 5                                                     -- só as 5 primeiras
```

O resultado tem 5 linhas; a primeira é uma Torta de limão com valor `348.00`. Repare que o `ORDER BY` usa a coluna original `valor_total` (um número), e não o apelido `valor` (um texto), para ordenar pelo valor numérico.

## Na vida real

- Dinheiro em `DOUBLE` gera centavos fantasmas: `0.1 + 0.2` dá `0.30000000000000004`, por causa do arredondamento aproximado do ponto flutuante. Em tabelas de negócio, use `DECIMAL(18,2)` (até 18 dígitos, 2 deles depois do ponto) ou similar.
- `format_number` devolve **texto**: use só na apresentação final, nunca numa coluna que outra consulta vai somar.

> **Pegadinha:** `SELECT DISTINCT a, b` não é "DISTINCT de a e também b". O DISTINCT vale para a linha inteira do SELECT, sempre.

# @module n=2 title="Agregações e lógica condicional" goal="GROUP BY, HAVING, CASE, FILTER, GROUP BY ALL, ROLLUP, CUBE e PIVOT: transformar milhares de linhas em respostas."

Agregar é **resumir**: transformar muitas linhas em poucas. Por exemplo, de 400 vendas para "quanto vendeu cada loja". Quase todo relatório, métrica e tabela final de negócio (as tabelas *gold*, que vão para painéis e relatórios) é uma agregação. Este módulo também traz o `CASE WHEN`, o "se" do SQL, que aparece em praticamente toda consulta de negócio.

# @lesson id=sql-2-1 mod=2 title="Funções de agregação e GROUP BY"

## Agregar a tabela inteira

Uma **função de agregação** recebe **muitas linhas** e devolve **um único valor**: um total, uma contagem, uma média. Até agora, as funções que você viu (como `upper`) trabalhavam linha a linha; as de agregação olham para a coluna inteira.

Sem `GROUP BY` (que vem logo abaixo), uma função de agregação resume **todas** as linhas da tabela em uma só. Vamos conhecer uma de cada vez.

### Passo 1: `count(*)`, contar linhas

`count` significa "contar". O `*` dentro dos parênteses quer dizer "linhas inteiras, não importa a coluna".

```sql
SELECT count(*) AS vendas
FROM samples.padaria.vendas
```

O resultado é uma linha só, com `400`: a tabela tem 400 vendas.

### Passo 2: `sum`, somar

`sum(coluna)` soma todos os valores da coluna.

```sql
SELECT sum(valor_total) AS receita
FROM samples.padaria.vendas
```

O resultado é a soma de todas as vendas, a **receita** total: `32285.1` reais.

### Passo 3: `avg`, tirar a média

`avg(coluna)` (de *average*, "média") soma os valores e divide pela quantidade.

```sql
SELECT avg(valor_total) AS ticket_medio
FROM samples.padaria.vendas
```

O resultado é `80.71275`: em média, cada venda vale cerca de 80 reais. Esse valor médio por venda é o que o comércio chama de **ticket médio**.

### Passo 4: `round` em volta do `avg`

Quatro casas decimais não ajudam ninguém. Lembra do `round(número, casas)` da primeira lição? Ele pode receber o **resultado de outra função**:

```sql
SELECT round(avg(valor_total), 2) AS ticket_medio
FROM samples.padaria.vendas
```

Leia de dentro para fora: primeiro `avg(valor_total)` calcula a média (`80.71275`); depois `round(..., 2)` arredonda esse resultado para 2 casas. O resultado é `80.71`.

Cuidado com os parênteses: cada `(` aberto precisa de um `)` fechando. O `, 2` fica **fora** dos parênteses do `avg` e **dentro** dos do `round`, porque é o segundo argumento do `round`.

### Passo 5: `min` e `max`, menor e maior

`min(coluna)` devolve o menor valor; `max(coluna)`, o maior. Funcionam com números, textos (ordem alfabética) e datas (a mais antiga e a mais recente).

```sql
SELECT
  min(valor_total) AS menor_venda,
  max(valor_total) AS maior_venda,
  min(data_hora)   AS primeira_venda,
  max(data_hora)   AS ultima_venda
FROM samples.padaria.vendas
```

O resultado mostra a menor venda (4.5), a maior (348.0) e as datas da primeira e da última venda.

### Passo 6: como as agregações tratam o NULL

Nossa tabela de vendas não tem valores nulos, então vamos usar a tabelinha inventada com `VALUES` (lição 1-3), com 4 linhas: 10, `NULL`, 20 e 20.

```sql
SELECT
  count(*)          AS linhas,        -- conta linhas: 4
  count(x)          AS nao_nulos,     -- conta só valores não nulos: 3
  count(DISTINCT x) AS distintos,     -- conta valores diferentes, sem o nulo: 2 (10 e 20)
  sum(x)            AS soma,          -- 10 + 20 + 20 = 50, ignorando o nulo
  avg(x)            AS media          -- 50 / 3, e não 50 / 4
FROM VALUES (10), (NULL), (20), (20) AS t(x)
```

O resultado é `4`, `3`, `2`, `50` e `16.666666666666668` (cerca de 16.67; as casas finais são o arredondamento do computador). Repare que a média dividiu por 3, e não por 4: a linha nula foi ignorada.

### Tudo junto

Agora a consulta completa, com todas as peças que você acabou de ver:

```sql
SELECT
  count(*)                  AS vendas,
  count(id_cliente)         AS vendas_com_cliente,
  count(DISTINCT id_cliente) AS clientes_unicos,
  sum(valor_total)           AS receita,
  round(avg(valor_total), 2) AS ticket_medio,
  min(data_hora)             AS primeira_venda,
  max(data_hora)             AS ultima_venda
FROM samples.padaria.vendas
```

O resultado é uma única linha: 400 vendas, 400 com cliente identificado (não há nulos em `id_cliente`), 60 clientes diferentes, a receita, o ticket médio e as datas da primeira e da última venda.

Diferenças que caem em entrevista de emprego:

- `count(*)` conta **linhas**. `count(coluna)` conta valores **não nulos** daquela coluna.
- `count(DISTINCT x)` conta valores distintos, ignorando nulos.
- `sum`, `avg`, `min` e `max` **ignoram NULL**. `avg` de `(10, NULL, 20)` é 15, não 10.

## GROUP BY

### `GROUP BY colunas`

**Para que serve:** resumir **por grupo**: uma linha de resultado para cada combinação distinta das colunas do GROUP BY.

**Como funciona:** pense em separar notas fiscais em pilhas, uma pilha por forma de pagamento, e depois contar e somar cada pilha. O Spark faz isso: separa as linhas em grupos pela **chave** (as colunas do GROUP BY) e aplica as funções de agregação dentro de cada grupo.

Num cluster, os dados ficam divididos em pedaços chamados **partições**, espalhados por várias máquinas. Por isso a agregação acontece em duas fases: cada partição pré-agrega o que tem (agregação parcial: cada máquina faz suas próprias pilhas), as linhas são redistribuídas pela chave (o **shuffle**: todas as pilhas de "pix" vão para a mesma máquina) e uma agregação final junta os parciais. Você vai ver essas fases no **plano de execução** (o roteiro que o Spark monta para rodar a consulta) no módulo 7.

Primeiro, só a contagem por grupo:

```sql
SELECT forma_pagamento, count(*) AS vendas
FROM samples.padaria.vendas
GROUP BY forma_pagamento
```

O resultado tem 3 linhas, uma por forma de pagamento, cada uma com sua quantidade de vendas. Somando as três, dá 400.

Agora com a soma também, e ordenado pela receita:

```sql
SELECT forma_pagamento, count(*) AS vendas, sum(valor_total) AS receita
FROM samples.padaria.vendas
GROUP BY forma_pagamento
ORDER BY receita DESC
```

Mesmas 3 linhas, agora com a receita de cada forma de pagamento, da maior para a menor. O pix vem primeiro.

A regra de ouro: **toda coluna do SELECT que não está dentro de uma agregação precisa estar no GROUP BY.** Veja esta consulta, que no Databricks dá erro:

```sql norun
SELECT forma_pagamento, produto, count(*) AS vendas
FROM samples.padaria.vendas
GROUP BY forma_pagamento
```

```text
[MISSING_AGGREGATION] The non-aggregating expression "produto" is based on columns
which are not participating in the GROUP BY clause.
```

Em português: "a expressão `produto`, que não é uma agregação, usa colunas que não estão no GROUP BY". O Spark não sabe qual `produto` mostrar para o grupo "pix", que tem vários.

> **No simulador:** o motor daqui não dá esse erro e mostra um produto qualquer de cada grupo. No Databricks, a consulta falha.

Há três saídas:

- agrupar também por produto: `GROUP BY forma_pagamento, produto`;
- agregar o produto, por exemplo com `count(DISTINCT produto)` (quantos produtos diferentes) ou `collect_set(produto)` (a lista dos produtos, explicada mais abaixo);
- declarar que tanto faz com `any_value(produto)`, que devolve um valor qualquer do grupo.

### Agrupar por expressão

Você pode agrupar por qualquer expressão, como o mês de uma data. A função `date_trunc('MONTH', data_hora)` "corta" a data no início do mês: `2025-03-09 09:00:00` vira `2025-03-01 00:00:00`. Assim, todas as vendas de março ficam com o mesmo valor e caem no mesmo grupo. (Outras unidades funcionam também, como `'YEAR'`, `'DAY'` e `'HOUR'`.)

```sql
SELECT
  date_trunc('MONTH', data_hora) AS mes,       -- primeiro dia do mês da venda
  count(*)                       AS vendas,    -- quantas vendas no mês
  round(sum(valor_total), 2)     AS receita    -- soma do mês, com 2 casas
FROM samples.padaria.vendas
GROUP BY date_trunc('MONTH', data_hora)
ORDER BY mes
```

O resultado tem uma linha por mês, de janeiro a maio de 2025, com o número de vendas e a receita de cada mês. Maio aparece com uma única venda, feita à meia-noite do dia 1º.

### `GROUP BY ALL`

Atalho do Databricks: agrupa automaticamente por **todas as colunas do SELECT que não são agregações**. Reduz o erro de esquecer uma coluna.

```sql
SELECT id_franquia, forma_pagamento, count(*) AS vendas
FROM samples.padaria.vendas
GROUP BY ALL   -- o mesmo que GROUP BY id_franquia, forma_pagamento
ORDER BY id_franquia, forma_pagamento
LIMIT 6
```

O resultado tem uma linha por combinação de loja e forma de pagamento: a loja 1 com cartão, a loja 1 com dinheiro, a loja 1 com pix, depois a loja 2...

## Outras agregações úteis

Antes do exemplo, as funções novas:

- `median(coluna)`: a **mediana**, o valor do meio quando você põe todos em ordem. Metade das vendas fica abaixo dela, metade acima.
- `percentile_approx(coluna, 0.9)`: o **percentil 90** (chamado de **p90**), o valor abaixo do qual ficam 90% das vendas. O `0.9` é "90%". O "approx" (aproximado) indica que o cálculo é aproximado, para ser rápido em tabelas enormes.
- `max_by(x, y)`: devolve o `x` da linha que tem o maior `y`. Existe também `min_by`.
- `collect_set(coluna)`: junta os valores do grupo numa **lista**, sem repetidos. O nome técnico dessa lista é *array*; ela aparece entre colchetes `[ ]` no resultado. `collect_list` faz o mesmo, mas mantém os repetidos.

```sql
SELECT
  produto,
  median(valor_total)                 AS mediana,                 -- valor do meio
  percentile_approx(valor_total, 0.9) AS p90,                     -- 90% das vendas ficam abaixo
  max_by(id_cliente, valor_total)     AS cliente_da_maior_venda,  -- id_cliente da maior venda
  collect_set(forma_pagamento)         AS formas_de_pagamento     -- lista sem repetidos
FROM samples.padaria.vendas
GROUP BY produto
ORDER BY mediana DESC
LIMIT 5
```

O resultado tem uma linha por produto (os 5 de maior mediana), e a última coluna mostra uma lista como `[cartao, pix, dinheiro]`: as formas de pagamento usadas para aquele produto.

- `median` e `percentile_approx` são melhores que a média quando há valores extremos (uma venda de 348 reais puxa a média para cima, mas mexe pouco na mediana).
- `max_by(x, y)` evita um JOIN ou uma janela (técnicas dos módulos 3 e 4) só para descobrir "quem fez a maior venda".

## Na vida real

- Métricas de negócio quase sempre têm uma definição escrita: "receita" inclui cancelamentos? "Cliente ativo" é quem comprou em 30 ou 90 dias? Antes de agregar, confirme a definição.
- Agregações por chave com valores muito desiguais (uma loja com 90% das vendas) causam **skew** (desequilíbrio): a máquina que recebe o grupo enorme demora muito mais que as outras, e a consulta inteira espera por ela. Você verá como tratar no módulo 7.

> **Pegadinha:** `avg(coluna)` ignora nulos. Se nulo significa "zero" no seu negócio, use `avg(coalesce(coluna, 0))`, senão a média sai maior do que deveria.

# @lesson id=sql-2-2 mod=2 title="HAVING, CASE WHEN, FILTER e agregações condicionais"

## HAVING: filtrar grupos

O `WHERE` filtra **linhas antes** de agrupar. O `HAVING` ("tendo") filtra **grupos depois** de agrupar, e por isso pode usar agregações, como "só os produtos que **têm** 25 vendas ou mais".

```sql
SELECT produto, count(*) AS vendas, round(avg(valor_total), 2) AS ticket
FROM samples.padaria.vendas
WHERE forma_pagamento <> 'dinheiro'
GROUP BY produto
HAVING count(*) >= 25
ORDER BY ticket DESC
```

Leia na ordem de execução: tira as vendas em dinheiro (WHERE), agrupa por produto, calcula a contagem e o ticket médio de cada um, mantém só os produtos com 25 vendas ou mais (HAVING), ordena pelo ticket. O resultado tem só 4 produtos; Bolo de cenoura aparece primeiro.

> **Desempenho:** se uma condição pode ir no WHERE, ela **deve** ir no WHERE. Filtrar antes de agrupar significa menos linhas no shuffle.

## CASE WHEN: o "se" do SQL

### `CASE WHEN condição THEN valor … ELSE valor END`

**Para que serve:** criar uma coluna cujo valor depende de condições: faixas, categorias, correções de dados.

**Como funciona:** lê-se "caso, quando a condição for verdadeira, então este valor; senão, aquele valor; fim". As condições são testadas **em ordem**, e vale a primeira verdadeira. O `END` fecha o bloco. Sem `ELSE`, o resultado é `NULL` quando nenhuma condição casa.

```sql
SELECT
  id_transacao,
  valor_total,
  CASE
    WHEN valor_total >= 150 THEN 'alto'    -- testado primeiro
    WHEN valor_total >= 50  THEN 'médio'   -- só chega aqui quem é menor que 150
    ELSE 'baixo'                            -- todo o resto
  END AS faixa
FROM samples.padaria.vendas
LIMIT 8
```

O resultado tem uma coluna nova, `faixa`: a venda de 55.6 sai como `médio`, a de 15.5 como `baixo`, e assim por diante.

A ordem importa: se `>= 50` viesse primeiro, nenhuma venda seria "alto", porque uma venda de 200 já pararia no "médio".

Existe também a **forma simples**, que compara **uma coluna** com vários valores possíveis. Em vez de repetir `forma_pagamento = ...` em cada `WHEN`, você escreve a coluna uma vez, logo depois do `CASE`:

```sql
SELECT DISTINCT forma_pagamento,
  CASE forma_pagamento                 -- a coluna que vai ser comparada
    WHEN 'pix'    THEN 'instantâneo'   -- se for 'pix'
    WHEN 'cartao' THEN 'cartão'        -- se for 'cartao'
    ELSE 'outro'                       -- qualquer outro valor
  END AS tipo
FROM samples.padaria.vendas
```

O resultado tem 3 linhas: pix vira `instantâneo`, cartao vira `cartão` e dinheiro vira `outro`.

Para uma condição só, `if(condição, valor_se_sim, valor_se_não)` é mais curto:

```sql
SELECT valor_total, if(valor_total >= 100, 'grande', 'pequena') AS tamanho
FROM samples.padaria.vendas
LIMIT 8
```

Cada venda de 100 reais ou mais sai como `grande`; as outras, como `pequena`. Nas 8 linhas, a venda de 112.0 é `grande` e as demais são `pequena`.

## Agregação condicional

O padrão mais útil desta lição: **CASE dentro de uma agregação** transforma linhas em colunas.

A ideia, passo a passo. O `CASE WHEN forma_pagamento = 'pix' THEN valor_total ELSE 0 END` devolve o valor da venda quando ela é pix, e 0 quando não é. Ao somar essa coluna com `sum`, as vendas que não são pix contribuem com zero: o total é a receita **só do pix**. Repetindo com `'cartao'`, você tem a receita do cartão numa coluna ao lado.

```sql
SELECT
  id_franquia,
  count(*) AS vendas,                                                       -- todas as vendas da loja
  sum(CASE WHEN forma_pagamento = 'pix' THEN valor_total ELSE 0 END) AS receita_pix,
  sum(CASE WHEN forma_pagamento = 'cartao' THEN valor_total ELSE 0 END) AS receita_cartao
FROM samples.padaria.vendas
GROUP BY id_franquia
ORDER BY id_franquia
LIMIT 5
```

O resultado tem uma linha por loja (as 5 primeiras), com o total de vendas, a receita no pix e a receita no cartão, lado a lado.

O Databricks tem duas formas mais limpas de escrever o mesmo:

### `agregação FILTER (WHERE condição)`

O `FILTER (WHERE ...)` logo depois de uma agregação faz com que ela considere **só as linhas** que passam na condição. E `count_if(condição)` conta as linhas em que a condição é verdadeira. No exemplo, "atacado" quer dizer compras de 5 unidades ou mais.

```sql
SELECT
  id_franquia,
  count(*) FILTER (WHERE forma_pagamento = 'pix')     AS vendas_pix,       -- conta só as do pix
  sum(valor_total) FILTER (WHERE quantidade >= 5)      AS receita_atacado,  -- soma só as de 5+ unidades
  count_if(valor_total >= 150)                       AS vendas_altas       -- conta as de 150 ou mais
FROM samples.padaria.vendas
GROUP BY id_franquia
ORDER BY id_franquia
LIMIT 5
```

O resultado tem uma linha por loja com três números: quantas vendas no pix, quanto faturou em vendas de atacado e quantas vendas de 150 reais ou mais.

### Taxas e proporções

Para "percentual de vendas no pix", divida duas agregações. Há também um truque: transforme a condição em 1 (sim) ou 0 (não) e tire a **média**. Se 4 de 10 vendas são pix, a média de quatro 1 e seis 0 é 0.4, ou seja, 40%. Multiplicando por 100, vira percentual.

```sql
SELECT
  produto,
  round(100 * avg(CASE WHEN forma_pagamento = 'pix' THEN 1 ELSE 0 END), 1) AS pct_pix
  -- de dentro para fora: CASE dá 1 ou 0; avg dá a proporção; 100 * vira %; round deixa 1 casa
FROM samples.padaria.vendas
GROUP BY produto
ORDER BY pct_pix DESC
LIMIT 5
```

O resultado mostra os 5 produtos com maior percentual de vendas no pix; o primeiro, Bolo de cenoura, tem `42.9` (42,9% das vendas dele foram no pix).

## Juntando as peças

Um resumo por produto, do jeito que vai para um **painel** (uma tela com gráficos e números, acompanhada pelos gestores): volume, receita, ticket, participação do pix e uma classificação **ABC** (A para os produtos que mais faturam, C para os que menos faturam).

```sql
SELECT
  produto,
  count(*)                                             AS vendas,        -- quantas vendas
  round(sum(valor_total), 2)                            AS receita,       -- quanto faturou
  round(avg(valor_total), 2)                            AS ticket_medio,  -- valor médio por venda
  round(100 * count_if(forma_pagamento = 'pix') / count(*), 1) AS pct_pix, -- vendas pix ÷ todas, em %
  CASE WHEN sum(valor_total) >= 4000 THEN 'A'                             -- CASE sobre uma agregação:
       WHEN sum(valor_total) >= 2000 THEN 'B'                             -- classifica pela receita
       ELSE 'C' END                                    AS curva
FROM samples.padaria.vendas
GROUP BY produto
HAVING count(*) >= 20                                                     -- só produtos com 20+ vendas
ORDER BY receita DESC
```

Repare que o `CASE` testa `sum(valor_total)`, uma agregação: ele classifica cada **grupo**, não cada venda. O resultado tem uma linha por produto, do que mais fatura para o que menos fatura: Torta de limão vem primeiro, na curva A.

## Na vida real

- A "curva ABC" acima é real: compras e estoque usam para decidir onde focar.
- Em tabelas gold, prefira colunas com regra clara (`receita_pix`) a colunas genéricas (`valor1`). Quem consome não lê o seu SQL.

> **Pegadinha:** aqui `x` representa uma condição qualquer, como `forma_pagamento = 'pix'`. `count(CASE WHEN x THEN 1 ELSE 0 END)` conta **todas** as linhas, porque 0 não é nulo. Para contar com CASE, use `sum(CASE … THEN 1 ELSE 0 END)` ou `count(CASE WHEN x THEN 1 END)` (sem ELSE, vira NULL e não conta). Ou simplesmente `count_if(x)`.

# @lesson id=sql-2-3 mod=2 title="Subtotais e tabelas dinâmicas: ROLLUP, CUBE, GROUPING SETS e PIVOT"

Relatórios pedem subtotais e totais gerais, como numa nota fiscal: o total de cada seção e o total geral no fim. Sem os recursos desta lição, você rodaria três consultas e empilharia os resultados com `UNION` (um comando que junta o resultado de várias consultas, uma embaixo da outra; módulo 3). O SQL faz tudo numa só.

## GROUPING SETS

### `GROUP BY GROUPING SETS ((a, b), (a), ())`

**Para que serve:** calcular várias agregações com chaves diferentes numa única consulta.

**Como funciona:** dentro do `GROUPING SETS (...)` vai uma lista de **conjuntos** de agrupamento, separados por vírgula. Cada conjunto, entre seus próprios parênteses, é um "GROUP BY" separado: `(a, b)` agrupa por a e b; `(a)` agrupa só por a; `()`, vazio, não agrupa por nada, ou seja, é o **total geral**. Os resultados são empilhados. Nas linhas de um conjunto, as colunas que não fazem parte dele aparecem como `NULL`.

```sql
SELECT forma_pagamento, produto, count(*) AS vendas
FROM samples.padaria.vendas
GROUP BY GROUPING SETS ((forma_pagamento), (produto), ())
ORDER BY forma_pagamento NULLS LAST, produto NULLS LAST
```

O resultado empilha três blocos:

- 3 linhas por forma de pagamento (com `produto` nulo);
- 12 linhas por produto (com `forma_pagamento` nulo);
- 1 linha final com as duas colunas nulas e `400`: o total geral.

O `NULLS LAST` (lição 1-3) empurra as linhas com nulo para o fim, para o total geral ficar por último.

## ROLLUP: hierarquia de subtotais

`ROLLUP(a, b)` é o atalho para `GROUPING SETS ((a, b), (a), ())`: detalhe, subtotal por `a` e total geral. Serve para **hierarquias**, isto é, níveis que cabem um dentro do outro (ano > mês, estado > cidade).

```sql
SELECT forma_pagamento, produto, round(sum(valor_total), 2) AS receita
FROM samples.padaria.vendas
WHERE produto IN ('Baguete', 'Croissant')
GROUP BY ROLLUP (forma_pagamento, produto)
ORDER BY forma_pagamento NULLS LAST, produto NULLS LAST
```

Para cada forma de pagamento aparecem: a receita de Baguete, a de Croissant e, logo abaixo, uma linha com `produto` nulo, que é o **subtotal** daquela forma de pagamento. A última linha, com as duas colunas nulas, é o total geral.

## CUBE: todas as combinações

`CUBE(a, b)` calcula **todas** as combinações: `(a, b)`, `(a)`, `(b)` e `()`. Cresce rápido: com 4 colunas são 16 agrupamentos.

```sql
SELECT forma_pagamento, produto, count(*) AS vendas
FROM samples.padaria.vendas
WHERE produto IN ('Baguete', 'Croissant')
GROUP BY CUBE (forma_pagamento, produto)
ORDER BY forma_pagamento NULLS LAST, produto NULLS LAST
```

Comparado ao ROLLUP, aparecem linhas a mais no fim: `forma_pagamento` nulo com cada produto, que são o total de Baguete e o total de Croissant em todas as formas de pagamento.

## Como saber se o NULL é subtotal ou dado

Se a própria coluna tiver nulos, como distinguir "NULL porque é subtotal" de "NULL que veio do dado"? A função `grouping(coluna)` devolve 1 quando a coluna foi **agregada** (é subtotal) e 0 quando é valor real:

```sql
SELECT
  CASE WHEN grouping(forma_pagamento) = 1 THEN 'TOTAL' ELSE forma_pagamento END AS pagamento,
  count(*) AS vendas,
  grouping(forma_pagamento) AS eh_total
FROM samples.padaria.vendas
GROUP BY CUBE (forma_pagamento)
ORDER BY eh_total, pagamento
```

O resultado tem 4 linhas: as três formas de pagamento, com `eh_total` igual a 0, e uma linha `TOTAL` com 400 vendas e `eh_total` igual a 1. O `CASE` trocou o NULL do total pela palavra `TOTAL`.

## PIVOT: linhas viram colunas

### `PIVOT (agregação FOR coluna IN (valores))`

**Para que serve:** montar uma "tabela dinâmica", como a do Excel: os valores de uma coluna viram colunas.

**Como funciona:** é uma agregação condicional automática (como o `sum(CASE ...)` da lição anterior). Você lista os valores que viram colunas, porque o Spark precisa saber as colunas de saída antes de rodar.

O exemplo usa uma novidade: uma **subconsulta**, uma consulta entre parênteses no lugar do nome da tabela. O SQL roda primeiro a consulta de dentro, e o resultado dela serve de tabela para a de fora. Você verá subconsultas com calma no módulo 3.

```sql
SELECT * FROM (
  -- subconsulta: escolhe só as 3 colunas que interessam
  SELECT produto, forma_pagamento, valor_total
  FROM samples.padaria.vendas
)
PIVOT (
  sum(valor_total)                                      -- o que calcular em cada célula
  FOR forma_pagamento IN ('pix', 'cartao', 'dinheiro')  -- cada valor vira uma coluna
)
ORDER BY produto
```

O resultado tem uma linha por produto e três colunas de receita, `pix`, `cartao` e `dinheiro`, lado a lado. Algum valor pode aparecer como `1306.6000000000001`: é o arredondamento do `DOUBLE` (lição 1-3); um `round(..., 2)` resolveria.

Cada valor da lista vira uma coluna com esse nome (dá para renomear com `'pix' AS pix_total`). A subconsulta escolhe só as colunas que importam: toda coluna que sobra nela e não aparece no PIVOT (aqui, `produto`) vira chave de agrupamento, como se estivesse num GROUP BY. Esqueça isso e o PIVOT agrupa por colunas que você não queria.

O inverso, colunas virando linhas, é o `UNPIVOT`, usado para normalizar planilhas largas (transformar uma tabela com muitas colunas parecidas numa tabela com mais linhas e menos colunas). O exemplo abaixo não roda aqui, porque a tabela `receitas_por_pagamento` é imaginária: ela teria as colunas `pix`, `cartao` e `dinheiro`, e o UNPIVOT as transformaria em duas colunas, `pagamento` (com o nome da forma) e `receita` (com o valor).

```sql norun
SELECT * FROM receitas_por_pagamento
UNPIVOT (receita FOR pagamento IN (pix, cartao, dinheiro))
```

## Na vida real

- Ferramentas de **BI** (*business intelligence*, programas de painéis e relatórios, como o Databricks AI/BI e o Power BI) fazem pivot e subtotal na tela. No SQL, use para **tabelas de relatório** que precisam ser exportadas prontas, ou para gerar colunas de entrada para modelos de ciência de dados (as *features*).
- `GROUPING SETS` substitui várias consultas e UNIONs, e lê a tabela uma vez só.

> **Pegadinha:** com `ROLLUP`, o total geral aparece como uma linha com **todas** as colunas de agrupamento nulas. Se outra consulta ler esse resultado e filtrar `WHERE forma_pagamento IS NOT NULL`, ela some com o total geral sem perceber.
# @module n=3 title="Combinar tabelas: joins, conjuntos e subconsultas" goal="INNER, LEFT, FULL, SEMI e ANTI JOIN, UNION, INTERSECT, EXCEPT, IN, EXISTS e subconsultas correlacionadas."

Dados de verdade vivem espalhados: as vendas numa tabela, os clientes noutra, as lojas noutra. Para responder "quanto vendeu cada cidade?" é preciso **juntar** essas tabelas. Este módulo ensina a fazer isso sem duplicar nem perder linhas. É justamente aí que mora a maioria dos erros (os *bugs*) das consultas que rodam todo dia nas empresas.

# @lesson id=sql-3-1 mod=3 title="JOINs: como juntar tabelas sem duplicar nem perder linhas"

## A ideia

Pense em duas planilhas. Na planilha de vendas, cada linha diz "venda 1, loja 2, R$ 55,60". Na planilha de lojas, cada linha diz "loja 2, Padaria Trigo Dourado, Belo Horizonte". Para saber **em que cidade** foi a venda 1, você procura a loja 2 na outra planilha e copia a cidade. Um **JOIN** (junção) faz exatamente isso, para todas as linhas de uma vez.

Dois termos que você vai ver o tempo todo:

- **Chave**: a coluna que liga as duas tabelas. Aqui é `id_franquia`, que existe nas vendas e nas lojas.
- **Par**: uma linha da outra tabela que combina com a linha atual pela chave. A venda da loja 2 tem como par a linha da loja 2.

Um JOIN combina linhas das duas tabelas que satisfazem uma condição, quase sempre "a chave de uma é igual à chave da outra". Juntando vendas e lojas, cada venda ganha o nome e a cidade da sua loja.

## Duas tabelinhas para enxergar o JOIN

Com 400 vendas fica difícil ver o que acontece com cada linha. Então vamos criar duas tabelas minúsculas, com 3 lojas e 4 vendas:

```sql
-- tabela de lojas de brincadeira: 3 linhas, 2 colunas
CREATE OR REPLACE TEMP VIEW lojas_demo AS
SELECT * FROM VALUES
  (1, 'Centro'),
  (2, 'Praia'),
  (3, 'Serra')
AS t(id_loja, nome_loja)
```

```sql
-- tabela de vendas de brincadeira: 4 linhas, 3 colunas
CREATE OR REPLACE TEMP VIEW vendas_demo AS
SELECT * FROM VALUES
  (101, 1, 30.0),
  (102, 1, 12.5),
  (103, 2, 50.0),
  (104, 9, 8.0)
AS t(id_venda, id_loja, valor)
```

Cada bloco só responde "OK": ele cria a tabela, mas não mostra nada. O que cada parte faz:

- `--` começa um **comentário**: tudo o que vem depois dele na mesma linha é ignorado pelo SQL. Serve para explicar o código a quem lê.
- `VALUES (...), (...)` escreve linhas "à mão": cada par de parênteses é uma linha, e os valores ficam na ordem das colunas.
- `AS t(id_loja, nome_loja)` dá um nome provisório (`t`) a esse conjunto de linhas e um nome para cada coluna, na mesma ordem dos valores.
- `CREATE OR REPLACE TEMP VIEW nome AS consulta` guarda a consulta com um nome, para você usar depois como se fosse uma tabela. `TEMP` (temporária) quer dizer que ela some quando a sessão termina (a sessão é o período em que o seu notebook ou editor fica conectado); `OR REPLACE` deixa rodar o bloco de novo sem erro. Você verá views com calma no módulo 4.

Repare em duas linhas "problemáticas", de propósito:

- A loja 3 (`Serra`) **não tem nenhuma venda**.
- A venda 104 aponta para a loja 9, que **não existe** na tabela de lojas.

Confira as lojas:

```sql
SELECT * FROM lojas_demo
```

## INNER JOIN

### `A JOIN B ON condição`

**Para que serve:** manter só as linhas que **têm par** nas duas tabelas.

**Como funciona:** para cada linha de A, o Spark procura em B as linhas em que a condição do `ON` é verdadeira. Cada combinação encontrada vira uma linha do resultado, com as colunas das duas tabelas lado a lado. `INNER` quer dizer "interno": só fica o que está nas duas.

```sql
SELECT v.id_venda, v.valor, l.nome_loja
FROM vendas_demo AS v            -- tabela da esquerda, apelidada de v
JOIN lojas_demo AS l             -- tabela da direita, apelidada de l
  ON v.id_loja = l.id_loja       -- condição: a loja da venda é a mesma loja
```

O resultado tem 3 linhas: as vendas 101 e 102 com `Centro` e a 103 com `Praia`. Sumiram a venda 104 (a loja 9 não existe) e a loja `Serra` (não tem venda). É isso que o INNER JOIN faz: descarta quem não tem par.

O que cada parte faz:

- `FROM vendas_demo AS v`: até aqui o `AS` dava nome a uma **coluna**. Aqui ele dá um **apelido à tabela**. Como nas colunas, o `AS` é opcional: `FROM vendas_demo v` funciona igual.
- `v.id_venda`: o ponto liga a tabela à coluna. Leia como "a coluna `id_venda` da tabela `v`". Isso é obrigatório quando as duas tabelas têm uma coluna com o mesmo nome (as duas têm `id_loja`), e recomendado sempre, porque deixa claro de onde vem cada coluna.
- `ON`: a condição de junção. É uma condição como as do WHERE.
- `JOIN` sozinho é o mesmo que `INNER JOIN`.

### Agora na tabela da padaria

```sql
SELECT t.id_transacao, t.produto, t.valor_total, f.nome AS loja, f.cidade
FROM samples.padaria.vendas AS t
JOIN samples.padaria.franquias AS f
  ON t.id_franquia = f.id_franquia
LIMIT 5
```

Você verá 5 vendas, cada uma com o nome e a cidade da loja onde aconteceu (por exemplo, a venda 1 de Queijo minas, na Padaria Trigo Dourado Belo Horizonte).

- Os apelidos `t` e `f` deixam o código curto e evitam ambiguidade: as duas tabelas têm `id_franquia` e `cidade`, então `cidade` sem prefixo seria ambíguo (o Spark não saberia qual das duas você quer e daria erro).
- `f.nome AS loja` renomeia a coluna para o resultado ficar claro: "nome" sozinho poderia ser o nome do cliente ou da loja.

### `USING`: atalho quando a chave tem o mesmo nome

Quando a coluna de ligação tem o mesmo nome dos dois lados, `USING (coluna)` substitui o `ON` e devolve a coluna uma vez só:

```sql
SELECT *
FROM vendas_demo
JOIN lojas_demo USING (id_loja)
```

O resultado traz as colunas das duas tabelas, com `id_loja` uma única vez. Com `ON` e `SELECT *`, `id_loja` apareceria duas vezes (uma de cada tabela).

## LEFT JOIN

### `A LEFT JOIN B ON condição`

**Para que serve:** manter **todas** as linhas da tabela da esquerda (a que vem no FROM). As que não têm par recebem `NULL` nas colunas da direita.

"Esquerda" é a tabela escrita antes do `JOIN`; "direita" é a escrita depois. `LEFT JOIN` também aparece como `LEFT OUTER JOIN`; *outer* (externo) quer dizer que linhas sem par também ficam.

```sql
SELECT l.id_loja, l.nome_loja, v.id_venda, v.valor
FROM lojas_demo l              -- esquerda: não pode perder nenhuma loja
LEFT JOIN vendas_demo v
  ON l.id_loja = v.id_loja
ORDER BY l.id_loja
```

Agora aparecem 4 linhas: Centro duas vezes (tem duas vendas), Praia uma vez e **Serra com `NULL`** em `id_venda` e `valor`. A loja sem venda continua lá. A venda 104 não aparece, porque ela está na tabela da direita e não tem par.

**Pergunta típica:** "quais lojas **não** tiveram avaliação?" Comece pela tabela que não pode perder linhas (lojas) e faça LEFT JOIN na outra:

```sql
SELECT f.id_franquia, f.nome, count(r.id_avaliacao) AS avaliacoes
FROM samples.padaria.franquias f
LEFT JOIN samples.padaria.avaliacoes r
  ON f.id_franquia = r.id_franquia
GROUP BY f.id_franquia, f.nome
ORDER BY avaliacoes, f.id_franquia
LIMIT 6
```

As três primeiras linhas são as lojas 7, 8 e 17, com **0** avaliações. Depois vêm lojas com 1 avaliação.

Repare no `count(r.id_avaliacao)`: como `count(coluna)` ignora `NULL` (módulo 2), ele conta só os pares reais. `count(*)` daria 1 para lojas sem avaliação, porque a linha da loja existe (com `NULL` nas colunas de `r`).

`RIGHT JOIN` é o espelho (mantém tudo da direita). Quase ninguém usa: inverta a ordem das tabelas e use LEFT, que é mais fácil de ler.

### A armadilha do filtro no LEFT JOIN

Um filtro sobre a tabela da direita no **WHERE** desfaz o LEFT JOIN. O motivo está na ordem de execução do módulo 1: o JOIN acontece primeiro (no FROM) e o WHERE vem depois. Nas lojas sem par, `r.texto` é `NULL`; `NULL ILIKE '%perfeito%'` dá `NULL`; e o WHERE só deixa passar o que é verdadeiro. Resultado: as lojas sem par somem. Compare:

```sql
-- filtro no ON: toda loja continua aparecendo,
-- com NULL nas colunas de r quando não tem avaliação com "perfeito"
SELECT count(*) AS linhas
FROM samples.padaria.franquias f
LEFT JOIN samples.padaria.avaliacoes r
  ON f.id_franquia = r.id_franquia AND r.texto ILIKE '%perfeito%'
```

```sql
-- filtro no WHERE: virou INNER JOIN sem você perceber
SELECT count(*) AS linhas
FROM samples.padaria.franquias f
LEFT JOIN samples.padaria.avaliacoes r
  ON f.id_franquia = r.id_franquia
WHERE r.texto ILIKE '%perfeito%'
```

A primeira dá **22** linhas: todas as 20 lojas aparecem (as sem "perfeito" com `NULL`), e as que têm mais de uma avaliação com "perfeito" aparecem uma vez por avaliação. A segunda dá **8**: só sobraram as linhas com avaliação "perfeito"; as lojas sem par sumiram.

Regra: condições sobre a tabela "opcional" de um LEFT JOIN vão no `ON`.

## FULL OUTER JOIN

Mantém tudo dos **dois** lados, com `NULL` onde falta par. Nas tabelinhas:

```sql
SELECT l.id_loja, l.nome_loja, v.id_venda, v.id_loja AS loja_da_venda
FROM lojas_demo l
FULL OUTER JOIN vendas_demo v
  ON l.id_loja = v.id_loja
```

São 5 linhas: as 3 combinações com par, a Serra sem venda (colunas de `v` nulas) e a venda 104 sem loja (colunas de `l` nulas).

É a ferramenta de **reconciliação**, ou seja, de conferência entre duas fontes que deveriam bater: ela mostra o que só existe de um lado. Na padaria, contando quem ficou sem par de cada lado:

```sql
SELECT
  count(*) AS total,
  count_if(f.id_franquia IS NULL) AS so_em_avaliacoes,
  count_if(r.id_avaliacao IS NULL)   AS lojas_sem_avaliacao
FROM samples.padaria.franquias f
FULL OUTER JOIN samples.padaria.avaliacoes r
  ON f.id_franquia = r.id_franquia
```

Como ler as duas contagens: quando uma avaliação não acha loja, as colunas de `f` ficam `NULL`; então `f.id_franquia IS NULL` marca "avaliação sem loja". Do mesmo jeito, `r.id_avaliacao IS NULL` marca "loja sem avaliação".

Resultado: 43 linhas no total, 0 avaliações de lojas que não existem, e 3 lojas sem avaliação. As 43 são as 40 avaliações (todas com loja) mais as 3 lojas sem par.

## Cardinalidade: o JOIN que multiplica linhas

*Cardinalidade* é "quantas linhas de um lado combinam com quantas do outro". Nas tabelinhas você já viu isso: a loja Centro tem duas vendas, então ela apareceu **duas vezes** no resultado. Isso está certo quando você quer uma linha por venda. Fica errado quando a chave **se repete dos dois lados**.

O bug mais comum: se um cliente tem 5 vendas e 3 avaliações, o JOIN por cliente gera 5 × 3 = 15 linhas (cada venda combina com cada avaliação), e qualquer `sum` depois disso sai inflado.

Antes de juntar, pergunte: **a chave é única em pelo menos um dos lados?** "Única" quer dizer que cada valor aparece uma vez só na tabela. Confira contando as repetições:

```sql
-- mostra os id_franquia que aparecem mais de uma vez
SELECT id_franquia, count(*) AS n
FROM samples.padaria.franquias
GROUP BY id_franquia
HAVING count(*) > 1
```

O resultado vem vazio, sem nenhuma linha. Isso é a boa notícia: `id_franquia` é único nas lojas, então juntar vendas com lojas não multiplica as vendas (cada venda encontra no máximo uma loja). Faça essa checagem sempre que juntar uma tabela que você não conhece.

## CROSS JOIN

Combina **cada** linha de A com **cada** linha de B, sem condição. O nome matemático é *produto cartesiano*: 3 lojas e 4 vendas dão 3 × 4 = 12 linhas.

```sql
SELECT l.nome_loja, v.id_venda
FROM lojas_demo l
CROSS JOIN vendas_demo v
```

Você verá Centro com as vendas 101, 102, 103 e 104, depois Praia com as mesmas 4, depois Serra com as mesmas 4.

É útil para gerar combinações (todas as lojas com todos os meses, para preencher com zero os meses sem venda) e perigoso por acidente: 1 milhão de linhas cruzadas com 1 milhão dá 1 trilhão.

Na padaria, quantas combinações loja e produto existem:

```sql
SELECT count(*) AS combinacoes
FROM (SELECT DISTINCT id_franquia FROM samples.padaria.franquias)  -- as 20 lojas
CROSS JOIN (SELECT DISTINCT produto FROM samples.padaria.vendas)   -- os 12 produtos
```

O resultado é 240, que é 20 × 12. Aqui aparece uma novidade: uma **consulta entre parênteses dentro do FROM**. O resultado dela (a lista de lojas, a lista de produtos) é usado como se fosse uma tabela. Isso se chama *subconsulta*, e a lição sql-3-3 trata dela em detalhe.

## Juntando as peças

Você pode encadear vários JOINs: cada um acrescenta as colunas de mais uma tabela ao resultado que já existe. Receita por cidade da loja e estado do cliente:

```sql
SELECT
  f.cidade  AS cidade_loja,           -- cidade vem da tabela de lojas
  c.estado AS uf_cliente,             -- estado (UF) vem da tabela de clientes
  count(*) AS vendas,
  round(sum(t.valor_total), 2) AS receita
FROM samples.padaria.vendas t
JOIN samples.padaria.franquias f ON t.id_franquia = f.id_franquia  -- 1º: vendas + lojas
JOIN samples.padaria.clientes  c ON t.id_cliente  = c.id_cliente   -- 2º: + clientes
GROUP BY f.cidade, c.estado
ORDER BY receita DESC
LIMIT 8
```

O que cada parte faz:

- O primeiro JOIN junta cada venda à sua loja; o segundo junta o resultado ao cliente da venda. Por ser INNER, uma venda sem cliente cadastrado ficaria de fora (aqui todas as 400 têm cliente).
- `uf_cliente`: UF é a sigla de "unidade da federação", o estado.
- `round(x, 2)` arredonda o número `x` para 2 casas decimais: `round(12.345, 2)` dá `12.35`. O segundo número diz quantas casas manter; `round(x, 0)` arredonda para inteiro. Aqui ele vai **em volta** do `sum`: primeiro soma, depois arredonda.

O resultado tem uma linha por combinação de cidade da loja e estado do cliente, da maior receita para a menor. A primeira é São Paulo (loja) com clientes da BA.

## Na vida real

- Muitas bases são organizadas em **modelo dimensional** (também chamado *estrela*, pelo desenho): uma tabela **fato** grande, com os eventos (as vendas), e várias tabelas **dimensão** pequenas, com as descrições (lojas, clientes, produtos), cada uma com chave única. Esse formato existe justamente para ser consultado com JOIN.
- Num *cluster* (um grupo de computadores que trabalham juntos na mesma consulta), juntar uma tabela grande com uma pequena é barato: a pequena é copiada para todas as máquinas, o que se chama *broadcast join* (junção por difusão). Juntar duas grandes exige *shuffle* (embaralhamento: as linhas trocam de máquina para que as de mesma chave fiquem juntas) dos dois lados. Você verá isso no módulo 7, ao ler o *plano de execução* (o passo a passo que o Spark monta para rodar a consulta).

> **Pegadinha:** `NULL = NULL` não é verdadeiro, então linhas com chave nula **nunca** encontram par num JOIN. Se precisar casar nulos, use o igual "null-safe" do módulo 1: `ON a.chave <=> b.chave` (onde `a` e `b` são os apelidos das duas tabelas).

# @lesson id=sql-3-2 mod=3 title="SEMI e ANTI JOIN, IN e EXISTS: existe ou não existe?"

Muitas perguntas não precisam das colunas da outra tabela, só de saber **se existe** correspondência: "clientes que compraram", "lojas sem avaliação". Para isso há ferramentas melhores que o JOIN comum.

Vamos usar de novo as tabelinhas da lição anterior. Rode os dois blocos (é seguro rodar de novo: o `OR REPLACE` substitui):

```sql
CREATE OR REPLACE TEMP VIEW lojas_demo AS
SELECT * FROM VALUES (1, 'Centro'), (2, 'Praia'), (3, 'Serra')
AS t(id_loja, nome_loja)
```

```sql
CREATE OR REPLACE TEMP VIEW vendas_demo AS
SELECT * FROM VALUES (101, 1, 30.0), (102, 1, 12.5), (103, 2, 50.0), (104, 9, 8.0)
AS t(id_venda, id_loja, valor)
```

## LEFT SEMI JOIN

### `A LEFT SEMI JOIN B ON condição`

**Para que serve:** manter as linhas de A (a tabela da **esquerda**, por isso o `LEFT`) que **têm** pelo menos um par em B, sem trazer colunas de B e **sem duplicar** A, mesmo que haja vários pares.

Primeiro veja o problema com um JOIN comum. "Quais lojas venderam?":

```sql
SELECT l.id_loja, l.nome_loja
FROM lojas_demo l
JOIN vendas_demo v ON l.id_loja = v.id_loja
```

Centro aparece **duas vezes**, porque tem duas vendas. Agora com SEMI JOIN:

```sql
SELECT l.id_loja, l.nome_loja
FROM lojas_demo l
LEFT SEMI JOIN vendas_demo v ON l.id_loja = v.id_loja
```

Centro e Praia, uma vez cada. O SEMI JOIN só pergunta "tem par?" e devolve a linha da esquerda uma vez.

Na padaria:

```sql
SELECT f.id_franquia, f.nome
FROM samples.padaria.franquias f
LEFT SEMI JOIN samples.padaria.avaliacoes r
  ON f.id_franquia = r.id_franquia
ORDER BY f.id_franquia
LIMIT 5
```

Você verá as lojas 1 a 5, cada uma uma vez só. Com um JOIN comum, uma loja com 4 avaliações apareceria 4 vezes. O SEMI JOIN responde a pergunta certa: "quais lojas têm avaliação".

## LEFT ANTI JOIN

### `A LEFT ANTI JOIN B ON condição`

**Para que serve:** o contrário: linhas de A que **não têm** par em B. É a forma mais clara de achar registros "soltos": uma venda que aponta para uma loja que não existe, um cadastro que ainda não foi processado, uma linha nova que ainda não foi copiada para a tabela de destino (a tabela que recebe os dados).

```sql
-- lojas sem nenhuma venda
SELECT l.id_loja, l.nome_loja
FROM lojas_demo l
LEFT ANTI JOIN vendas_demo v ON l.id_loja = v.id_loja
```

Resultado: só a Serra. Invertendo a ordem das tabelas, a pergunta muda:

```sql
-- vendas cuja loja não existe
SELECT v.id_venda, v.id_loja
FROM vendas_demo v
LEFT ANTI JOIN lojas_demo l ON v.id_loja = l.id_loja
```

Resultado: a venda 104, da loja 9. Na padaria, as lojas sem avaliação:

```sql
SELECT f.id_franquia, f.nome
FROM samples.padaria.franquias f
LEFT ANTI JOIN samples.padaria.avaliacoes r
  ON f.id_franquia = r.id_franquia
ORDER BY f.id_franquia
```

São as lojas 7, 8 e 17, as mesmas que tinham 0 avaliações no LEFT JOIN da lição anterior.

## IN e EXISTS com subconsulta

O SQL padrão expressa o mesmo com **subconsultas**: uma consulta entre parênteses dentro de outra. A de dentro é chamada de subconsulta; a de fora, de consulta principal. Você vai encontrar os dois estilos (JOIN e subconsulta) em código alheio.

### `WHERE coluna IN (SELECT …)`

Você já conhece `IN (lista)` do módulo 1. Aqui a lista não é escrita à mão: ela é o resultado de uma consulta.

```sql
SELECT id_cliente, nome, cidade
FROM samples.padaria.clientes
WHERE id_cliente IN (
  -- a subconsulta devolve a lista de clientes com alguma venda de 300 ou mais
  SELECT id_cliente FROM samples.padaria.vendas WHERE valor_total >= 300
)
```

Leia de dentro para fora: a subconsulta acha os clientes que fizeram alguma compra de 300 reais ou mais (são os clientes 5, 10 e 58); a consulta principal mostra o cadastro desses clientes. O resultado tem 3 linhas: Fábio, Karina e Isabela.

### `WHERE EXISTS (SELECT … correlacionado)`

O `EXISTS` (existe) testa se a subconsulta devolve **alguma** linha: se devolver ao menos uma, a condição é verdadeira.

Dentro de um EXISTS se costuma escrever `SELECT 1`. É só uma convenção: o EXISTS não olha as colunas, só se há linha, então tanto faz o que vem depois do SELECT. `SELECT 1` devolve o número 1 em cada linha encontrada.

```sql
SELECT c.id_cliente, c.nome, c.cidade
FROM samples.padaria.clientes c
WHERE EXISTS (
  SELECT 1 FROM samples.padaria.vendas t
  WHERE t.id_cliente = c.id_cliente   -- c vem da consulta de fora
    AND t.valor_total >= 300
)
```

Essa subconsulta é **correlacionada**: ela usa uma coluna da consulta de fora (`c.id_cliente`). Pense assim: para **cada** cliente `c`, o Spark pergunta "existe alguma venda deste cliente com valor de 300 ou mais?". Se existe, o cliente fica.

O resultado é igual ao do `IN`: os mesmos 3 clientes. São dois jeitos de escrever a mesma pergunta.

### NOT EXISTS em vez de NOT IN

Você viu no módulo 1 que `NOT IN` com um `NULL` na lista devolve zero linhas. `NOT EXISTS` (não existe) não tem esse problema e expressa a intenção sem armadilha:

```sql
SELECT count(*) AS clientes_sem_compra_no_pix
FROM samples.padaria.clientes c
WHERE NOT EXISTS (
  SELECT 1 FROM samples.padaria.vendas t
  WHERE t.id_cliente = c.id_cliente AND t.forma_pagamento = 'pix'
)
```

O resultado é 5: há 5 clientes que nunca pagaram com pix.

> **Desempenho:** antes de rodar uma consulta, o Spark passa o texto por um *otimizador*, que monta o **plano de execução** (o passo a passo que ele realmente vai seguir). No Spark, `IN`/`EXISTS` com subconsulta viram um SEMI JOIN nesse plano, e `NOT EXISTS` vira um ANTI JOIN. Escreva o que for mais legível para o seu time: o plano fica igual.

## Na vida real

- **Carga incremental** (carregar só o que é novo, em vez de copiar tudo de novo): "linhas da tabela de origem (de onde os dados vêm) que ainda não estão na de destino (para onde vão)" é um ANTI JOIN pela chave. (O MERGE do módulo 6 faz isso e mais.)
- **Qualidade de dados**: vendas cujo `id_cliente` não existe na tabela de clientes são um ANTI JOIN. Essa regra ("toda venda aponta para um cliente que existe") se chama *integridade referencial*, e em muitos bancos ela é garantida por uma *chave estrangeira*. O Delta (o formato de tabela do Databricks) não garante chave estrangeira, então essa checagem é sua.

> **Pegadinha:** SEMI e ANTI só devolvem colunas da tabela **da esquerda**. Com `f` e `r` sendo lojas e avaliações (como nos exemplos acima), `SELECT r.texto FROM ... f LEFT SEMI JOIN ... r ON ...` dá erro, porque as colunas de `r` não estão disponíveis depois do semi join.

# @lesson id=sql-3-3 mod=3 title="UNION, INTERSECT, EXCEPT e subconsultas"

## Operações de conjunto

JOIN junta tabelas **lado a lado** (mais colunas). As operações de conjunto empilham resultados **um embaixo do outro** (mais linhas), como colar uma planilha embaixo da outra.

As regras para empilhar:

- as consultas precisam ter o **mesmo número de colunas**;
- os tipos precisam ser **compatíveis** (número com número, texto com texto);
- as colunas são casadas **por posição** (primeira com primeira, segunda com segunda), não por nome. O nome das colunas do resultado vem da **primeira** consulta.

### `UNION ALL` e `UNION`

```sql
SELECT 'cliente' AS origem, cidade FROM samples.padaria.clientes
UNION ALL
SELECT 'loja', cidade FROM samples.padaria.franquias
LIMIT 5
```

O que cada parte faz:

- `'cliente' AS origem`: um texto fixo no SELECT vira uma coluna em que **todas** as linhas têm aquele valor. Serve para marcar de onde veio cada linha.
- A segunda consulta não tem `AS`: o nome `origem` já foi dado na primeira, e vale para a coluna inteira.
- O resultado empilha as 60 cidades de clientes e as 20 de lojas (80 linhas). Como o `LIMIT 5` corta no começo, você só vê linhas com origem `cliente`.

A diferença entre os dois:

- `UNION ALL` mantém tudo, inclusive repetidos. É rápido.
- `UNION` (sem ALL) remove duplicatas, o que exige um shuffle (as linhas trocam de máquina para que as iguais se encontrem). Use só quando quiser deduplicar de propósito.

Veja com o menor exemplo possível. O SELECT sem FROM devolve uma linha só, com o valor escrito:

```sql
-- UNION remove o repetido: 1 linha
SELECT 'a' AS x UNION SELECT 'a'
```

```sql
-- UNION ALL mantém os dois: 2 linhas
SELECT 'a' AS x UNION ALL SELECT 'a'
```

Quando há vários, eles são aplicados da esquerda para a direita:

```sql
SELECT 'a' AS x UNION SELECT 'a' UNION ALL SELECT 'a'
```

Resultado: 2 linhas. O primeiro `UNION` junta os dois primeiros `'a'` em um só; o `UNION ALL` acrescenta o terceiro sem remover nada.

### `INTERSECT` e `EXCEPT`

- `INTERSECT` (interseção): linhas que aparecem nos dois resultados.
- `EXCEPT` (exceto), também escrito `MINUS`: linhas do primeiro que não aparecem no segundo.

Como o `UNION`, os dois devolvem cada linha **uma vez só**, sem repetidos.

```sql
-- cidades que têm loja E clientes
SELECT cidade FROM samples.padaria.franquias
INTERSECT
SELECT cidade FROM samples.padaria.clientes
```

O resultado tem 10 cidades, cada uma uma vez, mesmo que várias lojas e clientes sejam da mesma cidade.

```sql
-- produtos vendidos no pix que nunca foram vendidos em dinheiro
SELECT produto FROM samples.padaria.vendas WHERE forma_pagamento = 'pix'
EXCEPT
SELECT produto FROM samples.padaria.vendas WHERE forma_pagamento = 'dinheiro'
```

O resultado vem **vazio**. Não é erro: significa que todo produto vendido no pix também foi vendido em dinheiro pelo menos uma vez. Uma resposta vazia também é uma resposta.

`EXCEPT` é ótimo para **testar** se duas consultas dão o mesmo resultado. Chame as duas consultas de A e B: se "A EXCEPT B" vier vazio (nada de A falta em B) e "B EXCEPT A" também vier vazio (nada de B falta em A), elas têm as mesmas linhas.

## Subconsultas

Uma subconsulta é uma consulta entre parênteses dentro de outra. Você já viu duas: no FROM (no CROSS JOIN) e no WHERE (no `IN (SELECT …)` e no `EXISTS`). A seguir, três formas que você vai encontrar: a subconsulta no FROM, a subconsulta que devolve um valor só e a subconsulta correlacionada.

### No FROM (tabela derivada)

O resultado da subconsulta vira uma tabela temporária, que a consulta de fora usa como se fosse uma tabela comum:

```sql
SELECT faixa, count(*) AS vendas
FROM (
  -- passo 1: classifica cada venda em 'alto' ou 'normal'
  SELECT CASE WHEN valor_total >= 100 THEN 'alto' ELSE 'normal' END AS faixa
  FROM samples.padaria.vendas
) AS v
-- passo 2: conta quantas vendas há em cada faixa
GROUP BY faixa
```

Resultado: 122 vendas "alto" e 278 "normal". O `AS v` dá um apelido à tabela derivada, como você fez com as tabelas no JOIN.

Isso resolve o problema do apelido do módulo 1: o apelido `faixa`, criado dentro, pode ser usado fora, porque para a consulta de fora ele já é uma coluna pronta.

### Escalar (devolve um único valor)

Uma subconsulta *escalar* devolve **um valor só**: uma linha e uma coluna. Por isso ela pode ser usada no lugar de um número. Primeiro, ela sozinha:

```sql
SELECT avg(valor_total) FROM samples.padaria.vendas
```

Isso dá a média geral das vendas (cerca de 80,71). Agora a mesma consulta, entre parênteses, dentro de uma conta:

```sql
SELECT
  produto,
  valor_total,
  round(valor_total - (SELECT avg(valor_total) FROM samples.padaria.vendas), 2) AS acima_da_media
FROM samples.padaria.vendas
ORDER BY acima_da_media DESC
LIMIT 3
```

Leia os parênteses de dentro para fora:

1. `(SELECT avg(valor_total) FROM …)`: a média geral, um número só.
2. `valor_total - (…)`: quanto esta venda está acima (ou abaixo, se negativo) da média.
3. `round(…, 2)`: arredonda para 2 casas.

O resultado mostra três vendas de Torta de limão de 348 reais, cada uma 267,29 acima da média (348 menos 80,71). São três vendas diferentes com o mesmo valor.

Se a subconsulta escalar devolver mais de uma linha, a consulta falha, porque o Spark não sabe qual valor usar.

### Correlacionada

Referencia a consulta de fora e, conceitualmente, roda "para cada linha". Aqui: vendas acima da média **do próprio produto**.

```sql
SELECT t.id_transacao, t.produto, t.valor_total
FROM samples.padaria.vendas t              -- t: a venda que está sendo testada
WHERE t.valor_total > (
  SELECT avg(t2.valor_total)               -- média...
  FROM samples.padaria.vendas t2           -- ...da mesma tabela, com outro apelido
  WHERE t2.produto = t.produto             -- ...só das vendas do mesmo produto de t
)
ORDER BY t.produto
LIMIT 5
```

A tabela de vendas aparece duas vezes, com apelidos diferentes: `t` é a venda testada e `t2` são as vendas usadas para calcular a média. Sem apelidos distintos, o Spark não saberia qual `produto` é qual. Para cada venda `t`, a subconsulta calcula a média do produto dela, e a venda fica se estiver acima.

O resultado mostra vendas de Baguete de 40 e 48 reais, acima da média da Baguete (cerca de 31).

Funciona, mas fica difícil de ler e de otimizar quando cresce. O módulo 4 mostra o mesmo com CTE e com **função de janela** (`avg(valor_total) OVER (PARTITION BY produto)`), que é a forma que você vai usar no dia a dia.

## Na vida real

- `UNION ALL` é a forma padrão de juntar a mesma tabela vinda de fontes diferentes (vendas da loja física + vendas online) antes de padronizar.
- No PySpark (o Spark escrito em Python, assunto da outra trilha), há um jeito de empilhar tabelas casando as colunas por **nome**, e não por posição: o `unionByName`. Em SQL, liste as colunas na mesma ordem dos dois lados.

> **Pegadinha:** `UNION` casa colunas por posição. Se a primeira consulta tem `(id, nome)` e a segunda `(nome, id)`, o resultado mistura tudo sem erro quando os tipos são compatíveis.

# @module n=4 title="CTEs e funções de janela" goal="WITH para organizar consultas, ROW_NUMBER, RANK, QUALIFY, LAG, LEAD, acumulados e médias móveis."

Este é o módulo que separa quem "sabe SQL" de quem resolve problema de dados. As funções de janela respondem perguntas como "a maior venda de cada loja", "quanto cresceu em relação ao mês anterior" e "qual o registro mais recente de cada cliente", sem precisar de vários JOINs e subconsultas encadeados.

# @lesson id=sql-4-1 mod=4 title="CTEs: consultas legíveis, passo a passo"

## WITH

### `WITH nome AS (consulta) SELECT … FROM nome`

**Para que serve:** dar um nome a uma subconsulta e usá-la depois pelo nome, como se fosse uma tabela. Uma consulta complexa vira uma sequência de passos que se lê de cima para baixo, como uma receita: "primeiro calcule isto, depois use isto para calcular aquilo".

**Como funciona:** CTE é a sigla de *Common Table Expression* (expressão de tabela comum). Ela só existe durante aquela consulta: terminou a consulta, o nome some. O Spark não a "executa e guarda": o otimizador (a parte do Spark que monta o plano de execução) junta tudo num plano só, como se você tivesse escrito subconsultas. Então CTE é uma ferramenta de **legibilidade**, sem custo de desempenho.

Repare que aqui o `AS` tem um terceiro uso: depois de dar nome a coluna e a tabela, ele dá nome a uma consulta inteira (`media_produto AS (…)`).

Compare com a subconsulta correlacionada do módulo anterior. Mesma pergunta (vendas acima da média do próprio produto), escrita em passos:

```sql
-- passo 1: a média de cada produto, guardada com o nome media_produto
WITH media_produto AS (
  SELECT produto, avg(valor_total) AS media
  FROM samples.padaria.vendas
  GROUP BY produto
)
-- passo 2: cada venda junto com a média do seu produto, ficando só as acima
SELECT t.id_transacao, t.produto, t.valor_total, round(m.media, 2) AS media_do_produto
FROM samples.padaria.vendas t
JOIN media_produto m ON t.produto = m.produto
WHERE t.valor_total > m.media
ORDER BY t.produto, t.valor_total DESC
LIMIT 6
```

O resultado mostra vendas de Baguete de 48 reais, todas com a média da Baguete (31,04) ao lado. A vantagem sobre a versão correlacionada: agora a média aparece numa coluna, e cada passo pode ser lido sozinho.

## Várias CTEs em sequência

Separe por vírgula, escrevendo `WITH` uma vez só. Cada CTE pode usar as anteriores. Este é o formato de quase todo SQL de transformação bem escrito:

```sql
WITH
vendas AS (                       -- 1. só o que interessa, já limpo
  SELECT id_franquia, valor_total
  FROM samples.padaria.vendas
  WHERE valor_total IS NOT NULL
),
por_loja AS (                     -- 2. agrega: uma linha por loja
  SELECT id_franquia, count(*) AS vendas, sum(valor_total) AS receita
  FROM vendas
  GROUP BY id_franquia
),
media_geral AS (                  -- 3. referência: a receita média das lojas (uma linha só)
  SELECT avg(receita) AS media FROM por_loja
)
SELECT                            -- 4. resultado final
  f.nome AS loja,
  p.vendas,
  round(p.receita, 2) AS receita,
  round(100 * (p.receita / m.media - 1), 1) AS pct_vs_media
FROM por_loja p
CROSS JOIN media_geral m
JOIN samples.padaria.franquias f ON f.id_franquia = p.id_franquia
ORDER BY p.receita DESC
LIMIT 5
```

O que vale notar:

- A primeira CTE se chama `vendas`, igual à tabela. Dentro desta consulta, `vendas` sozinho é a CTE; a tabela original continua acessível pelo nome completo `samples.padaria.vendas`. Na prática, prefira nomes diferentes para não confundir.
- `100 * (p.receita / m.media - 1)` é a variação percentual: se a loja tem 1,5 vez a média, `1,5 - 1 = 0,5`, e vezes 100 dá 50%. Um número negativo quer dizer abaixo da média.
- O resultado mostra as 5 lojas de maior receita. A primeira, Padaria Massa Mãe Campinas, está 49,2% acima da média das lojas.

Repare no `CROSS JOIN` com uma CTE de **uma linha só**: como cada loja combina com essa única linha, ele "cola" o valor de referência em todas as linhas, sem multiplicar nada.

## Boas práticas que times cobram

- Uma CTE, uma responsabilidade: filtrar, depois juntar, depois agregar.
- Nomes que dizem o que a CTE contém (`vendas_validas`, `receita_por_loja`), não `t1`, `aux`, `temp`.
- Para achar um erro (*depurar*), troque o SELECT final por `SELECT * FROM nome_da_cte` e veja um passo de cada vez.

## CTE ou view ou tabela?

Uma **view** é uma consulta guardada com nome, que roda de novo toda vez que é usada (você criou views temporárias no módulo 3). Uma **tabela** guarda os dados prontos, já calculados (*materializados*). A **sessão** é o período em que seu notebook ou editor fica conectado.

| | Vive até | Quando usar |
|---|---|---|
| CTE | o fim da consulta | organizar uma consulta |
| `TEMP VIEW` | o fim da sessão | reaproveitar entre várias consultas do mesmo notebook |
| `VIEW` | até ser apagada | lógica compartilhada, com controle de quem pode ver no Unity Catalog |
| tabela | até ser apagada | resultado materializado, caro de recalcular |

```sql
-- guarda a consulta com o nome vendas_limpas até o fim da sessão
CREATE OR REPLACE TEMP VIEW vendas_limpas AS
SELECT id_transacao, id_franquia, produto, valor_total, CAST(data_hora AS DATE) AS dia
FROM samples.padaria.vendas
WHERE valor_total > 0
```

Esse bloco só responde "OK". Agora a view pode ser usada em qualquer consulta da sessão, como uma tabela:

```sql
SELECT dia, count(*) AS vendas FROM vendas_limpas GROUP BY dia ORDER BY vendas DESC LIMIT 3
```

O resultado mostra os 3 dias com mais vendas: dois dias empatados com 8 vendas e um com 7.

## Na vida real

- Ferramentas como **dbt** (muito usada para organizar transformações em SQL) e os **pipelines declarativos do Lakeflow** (do Databricks) são basicamente "uma CTE por arquivo": cada passo vira uma tabela ou view com nome, testada separadamente.
- Quando um colega revisa seu SQL antes de ele entrar em uso (o *code review*, revisão de código), quase sempre pede "quebra em CTEs". Uma consulta de 80 linhas sem CTE é difícil de revisar.

> **Pegadinha:** uma CTE usada duas vezes na mesma consulta pode ser **calculada duas vezes**, porque o Spark não materializa CTEs por padrão (não guarda o resultado pronto). Se ela for cara e reutilizada muitas vezes, materialize numa tabela.

# @lesson id=sql-4-2 mod=4 title="Funções de janela de ranking: ROW_NUMBER, RANK e QUALIFY"

## O que é uma janela

Uma agregação com `GROUP BY` **colapsa** as linhas: de 400 vendas para 12 produtos. Uma **função de janela** calcula sobre um grupo de linhas, mas **mantém todas as linhas**. Cada venda continua lá, e ganha uma coluna nova calculada olhando para as "vizinhas". A "janela" é justamente esse conjunto de linhas que a função enxerga.

### Passo 1: `OVER ()`, a janela é a tabela inteira

A palavra `OVER` transforma uma agregação comum numa função de janela. Com os parênteses vazios, a janela é a tabela toda:

```sql
SELECT
  id_transacao,
  produto,
  valor_total,
  round(avg(valor_total) OVER (), 2) AS media_geral   -- média de todas as vendas, em cada linha
FROM samples.padaria.vendas
LIMIT 3
```

Você verá 3 vendas, cada uma com `media_geral` = 80,71. Sem `OVER`, o `avg` colapsaria tudo numa linha só; com `OVER`, a média aparece ao lado de cada venda.

### Passo 2: `PARTITION BY`, uma janela por grupo

`PARTITION BY coluna` divide as linhas em grupos, chamados **partições** da janela, e a função calcula dentro de cada grupo. É como o GROUP BY, mas sem colapsar. (Não confunda com as partições de dados de um cluster ou de uma tabela, que você verá mais adiante: aqui "partição" é só o grupo da janela.)

```sql
SELECT
  id_transacao,
  produto,
  valor_total,
  round(avg(valor_total) OVER (PARTITION BY produto), 2) AS media_do_produto,
  count(*) OVER (PARTITION BY produto)                  AS vendas_do_produto
FROM samples.padaria.vendas
ORDER BY produto
LIMIT 6
```

O resultado mostra 6 vendas de Baguete. Todas têm `media_do_produto` = 31,04 e `vendas_do_produto` = 25: são a média e a contagem **das Baguetes**, repetidas em cada linha de Baguete.

A sintaxe completa: `função(...) OVER (PARTITION BY … ORDER BY … frame)`. As três partes são opcionais:

- `PARTITION BY`: divide em grupos. Sem ele, a janela é a tabela inteira.
- `ORDER BY`: ordena as linhas dentro de cada grupo. Obrigatório para ranking e para `lag`/`lead` (funções da próxima lição). Este `ORDER BY` fica **dentro** do `OVER` e não muda a ordem do resultado final; para isso continua valendo o `ORDER BY` do fim da consulta.
- *frame* (moldura): quais linhas do grupo entram no cálculo. Fica para a próxima lição.

## Funções de ranking

Funções de ranking dão uma **posição** a cada linha, conforme a ordem do `ORDER BY` da janela. Elas não recebem coluna nos parênteses: `row_number()`. No exemplo, cada coluna recebe como apelido o nome da própria função, só para você saber qual é qual na tela.

```sql
SELECT
  produto,
  valor_total,
  row_number() OVER (ORDER BY valor_total DESC) AS row_number,
  rank()       OVER (ORDER BY valor_total DESC) AS rank,
  dense_rank() OVER (ORDER BY valor_total DESC) AS dense_rank
FROM samples.padaria.vendas
ORDER BY valor_total DESC
LIMIT 6
```

As 3 maiores vendas são de 348 reais (empatadas) e as 3 seguintes de 290. Olhe como cada função trata o empate:

- `row_number()`: 1, 2, 3, 4… sempre único. Empates recebem números diferentes, **em ordem arbitrária**: não há regra para qual das três vendas de 348 fica com o 1.
- `rank()`: empatados recebem o mesmo número, e o próximo **pula**: 1, 1, 1, 4 (como no pódio: se três empatam em 1º, o próximo é o 4º).
- `dense_rank()`: empatados recebem o mesmo número, sem pular: 1, 1, 1, 2.

Também existem:

- `ntile(n)`: divide as linhas em `n` faixas de tamanho parecido e diz em qual faixa cada linha caiu. Com `ntile(4)` você tem os *quartis*: faixa 1 são os 25% maiores (na ordem DESC), faixa 4 os 25% menores.
- `percent_rank()`: a posição relativa, de 0 (primeiro) a 1 (último).

Veja os dois numa tabelinha de 4 valores:

```sql
SELECT
  x,
  ntile(2)       OVER (ORDER BY x DESC) AS metade,    -- 1 = metade de cima, 2 = metade de baixo
  percent_rank() OVER (ORDER BY x DESC) AS posicao_relativa
FROM VALUES (40), (30), (20), (10) AS t(x)
ORDER BY x DESC
```

O 40 e o 30 caem na faixa 1, o 20 e o 10 na faixa 2. Em `posicao_relativa`, o 40 (primeiro) recebe 0, o 10 (último) recebe 1, e os do meio ficam entre os dois (cerca de 0,33 e 0,67).

## Top N por grupo

A pergunta clássica: as 2 maiores vendas **de cada produto**. Numere dentro de cada produto e filtre:

```sql
WITH numeradas AS (
  -- passo 1: numera as vendas de cada produto, da maior para a menor
  SELECT produto, id_transacao, valor_total,
         row_number() OVER (PARTITION BY produto ORDER BY valor_total DESC) AS posicao
  FROM samples.padaria.vendas
)
-- passo 2: fica só com as posições 1 e 2
SELECT * FROM numeradas
WHERE posicao <= 2
ORDER BY produto, posicao
LIMIT 8
```

O `PARTITION BY produto` faz a numeração **recomeçar do 1** em cada produto. O resultado tem duas linhas por produto (posição 1 e 2): duas Baguetes de 48, dois Bolos de cenoura de 192, e assim por diante.

Por que a CTE? Porque funções de janela são calculadas na fase do SELECT, **depois** do WHERE (lembre a ordem de execução do módulo 1). Não dá para escrever `WHERE row_number() OVER (…) <= 2`: quando o WHERE roda, a numeração ainda não existe.

## QUALIFY: o WHERE das janelas

O Databricks tem uma cláusula feita para isso. O `QUALIFY` filtra **depois** que as janelas foram calculadas, e dispensa a CTE:

```sql
SELECT produto, id_transacao, valor_total
FROM samples.padaria.vendas
QUALIFY row_number() OVER (PARTITION BY produto ORDER BY valor_total DESC) = 1
ORDER BY valor_total DESC
```

O resultado tem 12 linhas, uma por produto: a maior venda de cada um, da Torta de limão (348) até o Brigadeiro gourmet (27).

## Deduplicação: o uso número 1 em engenharia de dados

Dados chegam duplicados: a mesma venda reenviada, o mesmo cliente com várias versões do cadastro. *Deduplicar* é ficar com uma linha só por chave. Vamos criar um cadastro com problemas:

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

É a mesma técnica das tabelinhas do módulo 3 (`VALUES` com linhas escritas à mão, guardadas numa view temporária). A novidade é `TIMESTAMP'2025-01-01 10:00:00'`: um valor do tipo data e hora escrito diretamente, no formato ano-mês-dia hora:minuto:segundo (como o `DATE'2025-01-31'` do módulo 1, mas com horário).

Os problemas: a Ana tem duas versões (mudou de Recife para Olinda em março) e o Bruno aparece duas vezes, idêntico. O padrão para ficar com **a versão mais recente de cada chave** é:

```sql
SELECT id_cliente, nome, cidade, atualizado_em
FROM cadastro_bruto
QUALIFY row_number() OVER (PARTITION BY id_cliente ORDER BY atualizado_em DESC) = 1
ORDER BY id_cliente
```

Leia assim: para cada cliente (`PARTITION BY id_cliente`), numere as versões da mais nova para a mais antiga (`ORDER BY atualizado_em DESC`) e fique com a número 1. O resultado tem 3 linhas: Ana em Olinda (a versão de março), Bruno uma vez só e Caio.

Use `row_number()` (e não `rank`) para garantir **exatamente uma** linha por chave, mesmo com empate total, como o Bruno duplicado: com `rank`, as duas linhas do Bruno receberiam 1 e as duas ficariam.

## Na vida real

- Os pipelines costumam organizar os dados em camadas: *bronze* (dado bruto, como chegou), *silver* (limpo e deduplicado) e *gold* (pronto para relatório). Esse padrão de dedup aparece na camada **silver** de quase todo pipeline, normalmente antes de um MERGE (o comando que atualiza uma tabela com dados novos, módulo 6).
- Num cluster, `PARTITION BY x` faz um **shuffle** por `x` (as linhas de mesmo `x` são levadas para a mesma máquina). Uma janela **sem** PARTITION BY manda a tabela inteira para uma única máquina processar sozinha: em tabela grande, isso trava o processamento. O Spark até avisa no registro de mensagens (o *log*): "No Partition Defined for Window operation!".

> **Pegadinha:** com empate no ORDER BY, `row_number()` escolhe uma das linhas empatadas de forma **não determinística**: rodando duas vezes, pode escolher linhas diferentes. Se a escolha importa, acrescente um critério de desempate no ORDER BY, por exemplo `ORDER BY atualizado_em DESC, id_versao DESC` (supondo que a tabela tenha uma coluna `id_versao`, que aqui é só ilustração).

# @lesson id=sql-4-3 mod=4 title="Janelas de análise: LAG, LEAD, acumulados e médias móveis"

## LAG e LEAD: olhar a linha anterior e a próxima

### `lag(coluna, n, padrão) OVER (…)` e `lead(…)`

**Para que serve:** comparar uma linha com a anterior (`lag`, "atraso") ou a seguinte (`lead`, "dianteira") na ordem definida pelo `ORDER BY` da janela. É a base de variação mês a mês, tempo entre eventos e detecção de mudança.

**Como funciona:** os três argumentos (os valores entre parênteses, separados por vírgula):

- `coluna`: de qual coluna pegar o valor;
- `n`: quantas linhas olhar para trás (ou para a frente, no `lead`). Se omitido, vale 1;
- `padrão`: o que devolver quando essa linha não existe. Se omitido, vale `NULL`.

Antes do exemplo, duas peças que ele usa:

- `date_trunc('MONTH', data_hora)` "corta" a data no começo do mês: `2025-03-17 14:30` vira `2025-03-01 00:00`. Assim todas as vendas do mesmo mês ficam com o mesmo valor e podem ser agrupadas.
- `GROUP BY 1` agrupa pela **primeira coluna do SELECT** (aqui, o mês). É o mesmo atalho por posição do `ORDER BY 2` do módulo 1, com o mesmo risco: se a ordem das colunas mudar, o agrupamento muda junto.

Primeiro, só o `lag` e o `lead`, para ver o que eles devolvem:

```sql
WITH mensal AS (
  -- uma linha por mês, com a receita do mês
  SELECT date_trunc('MONTH', data_hora) AS mes, round(sum(valor_total), 2) AS receita
  FROM samples.padaria.vendas
  GROUP BY 1
)
SELECT
  mes,
  receita,
  lag(receita) OVER (ORDER BY mes)       AS mes_anterior,      -- receita da linha de cima
  lag(receita, 1, 0) OVER (ORDER BY mes) AS anterior_ou_zero,  -- idem, mas 0 em vez de NULL
  lead(receita) OVER (ORDER BY mes)      AS mes_seguinte       -- receita da linha de baixo
FROM mensal
ORDER BY mes
```

São 5 linhas, de janeiro a maio. Em `mes_anterior`, cada mês mostra a receita do mês de cima, e janeiro mostra `NULL`, porque não tem anterior. Em `anterior_ou_zero`, janeiro mostra 0, o padrão que você escolheu. Em `mes_seguinte` acontece o espelho: maio, o último, fica com `NULL`.

Agora o uso real, a variação percentual contra o mês anterior:

```sql
WITH mensal AS (
  SELECT date_trunc('MONTH', data_hora) AS mes, round(sum(valor_total), 2) AS receita
  FROM samples.padaria.vendas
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

A conta `100 * (atual / anterior - 1)` é a mesma variação percentual da lição de CTEs. Fevereiro mostra -12,1 (caiu 12,1% em relação a janeiro) e março 25,0 (subiu 25%). Janeiro fica com `NULL`, porque qualquer conta com `NULL` dá `NULL`. Maio mostra -99,4 porque os dados terminam em 1º de maio: só há uma venda nesse mês.

### Tempo entre compras do mesmo cliente

`datediff(data_fim, data_inicio)` devolve quantos **dias de calendário** há entre duas datas: `datediff(DATE'2025-01-10', DATE'2025-01-07')` dá 3. Duas compras no mesmo dia dão 0, mesmo com horas diferentes.

```sql
SELECT
  id_cliente,
  data_hora,
  -- a compra anterior DESTE cliente
  lag(data_hora) OVER (PARTITION BY id_cliente ORDER BY data_hora) AS compra_anterior,
  -- dias entre esta compra e a anterior
  datediff(data_hora, lag(data_hora) OVER (PARTITION BY id_cliente ORDER BY data_hora)) AS dias_desde_anterior
FROM samples.padaria.vendas
WHERE id_cliente IN (1, 2)
ORDER BY id_cliente, data_hora
LIMIT 8
```

O `PARTITION BY id_cliente` garante que o "anterior" seja do mesmo cliente. O cliente 1 tem 17 compras, então as 8 linhas do `LIMIT` são todas dele. A primeira tem `NULL` (não há compra anterior); as seguintes mostram intervalos de 3, 8, 0, 0, 1… dias. O 0 aparece em compras no mesmo dia (uma delas até no mesmo horário).

## Agregações com ORDER BY: acumulados

Quando você põe `ORDER BY` numa janela de agregação (`sum`, `avg`, `count`…), ela passa a ser **acumulada**: em cada linha, soma do início do grupo até a linha atual. É o "saldo até aqui" de um extrato bancário.

```sql
WITH diario AS (
  -- uma linha por dia, com a receita do dia
  SELECT CAST(data_hora AS DATE) AS dia, sum(valor_total) AS receita
  FROM samples.padaria.vendas
  GROUP BY 1
)
SELECT
  dia,
  round(receita, 2) AS receita,
  -- acumulado desde o primeiro dia
  round(sum(receita) OVER (ORDER BY dia), 2) AS receita_acumulada,
  -- acumulado que recomeça a cada mês
  round(sum(receita) OVER (PARTITION BY date_trunc('MONTH', dia) ORDER BY dia), 2) AS acumulada_no_mes
FROM diario
ORDER BY dia
LIMIT 8
```

Na coluna `receita_acumulada`, cada dia soma a sua receita ao total do dia anterior: 213,0, depois 213,0 + 101,8 = 314,8, e assim por diante.

A coluna `acumulada_no_mes` usa `PARTITION BY date_trunc('MONTH', dia)`: a partição pode ser uma expressão, não só uma coluna. Aqui o grupo é o mês, então o acumulado recomeça em cada mês. Nas 8 linhas acima, todas de janeiro, as duas colunas são iguais. Para ver a diferença, olhe a virada de janeiro para fevereiro:

```sql
WITH diario AS (
  SELECT CAST(data_hora AS DATE) AS dia, sum(valor_total) AS receita
  FROM samples.padaria.vendas
  GROUP BY 1
),
acumulados AS (
  -- calcula as janelas sobre TODOS os dias
  SELECT
    dia,
    round(receita, 2) AS receita,
    round(sum(receita) OVER (ORDER BY dia), 2) AS receita_acumulada,
    round(sum(receita) OVER (PARTITION BY date_trunc('MONTH', dia) ORDER BY dia), 2) AS acumulada_no_mes
  FROM diario
)
-- só depois filtra os dias que queremos ver
SELECT * FROM acumulados
WHERE dia BETWEEN '2025-01-29' AND '2025-02-04'
ORDER BY dia
```

Em 31 de janeiro as duas colunas valem 8273,4 (a receita de janeiro inteiro). Em 1º de fevereiro, `receita_acumulada` continua crescendo (8845,4), mas `acumulada_no_mes` recomeça: vale só a receita do dia (572,0).

Por que filtrar numa CTE e não direto no WHERE? Porque o WHERE roda **antes** das janelas: se o filtro estivesse junto, o acumulado só somaria os dias filtrados, e não o mês inteiro.

## O frame: quais linhas entram na conta

O *frame* (moldura) escolhe, dentro do grupo, quais linhas entram no cálculo de cada linha. Ele "desliza" junto com a linha atual, por isso se fala em janela deslizante. A forma explícita (os sinais `<` e `>` só marcam onde você escreve uma das opções da lista):

```text
ROWS BETWEEN <início> AND <fim>
  UNBOUNDED PRECEDING   desde a primeira linha do grupo
  n PRECEDING           n linhas antes
  CURRENT ROW           a linha atual
  n FOLLOWING           n linhas depois
  UNBOUNDED FOLLOWING   até a última linha do grupo
```

Média móvel de 7 dias (a linha atual e as 6 anteriores), que suaviza o sobe e desce diário:

```sql
WITH diario AS (
  SELECT CAST(data_hora AS DATE) AS dia, sum(valor_total) AS receita
  FROM samples.padaria.vendas
  GROUP BY 1
)
SELECT
  dia,
  round(receita, 2) AS receita,
  -- média desta linha e das 6 anteriores
  round(avg(receita) OVER (ORDER BY dia ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS media_movel_7
FROM diario
ORDER BY dia
LIMIT 10
```

Na primeira linha, a média é a própria receita (213,0), porque não há linhas anteriores. Na segunda, é a média das duas primeiras: (213,0 + 101,8) / 2 = 157,4. A partir da sétima linha, a conta sempre usa 7 linhas. Repare como `media_movel_7` varia bem menos que `receita`.

`ROWS` conta **linhas**. Se um dia não teve vendas, ele não tem linha, e "6 linhas antes" pode cobrir 8 dias de calendário (no resultado, de 1º para 3 de janeiro falta o dia 2). Para janelas por **valor** (os últimos 7 dias de calendário), o SQL tem `RANGE BETWEEN INTERVAL 6 DAYS PRECEDING AND CURRENT ROW`, em que `INTERVAL 6 DAYS` é um período de tempo de 6 dias. Outra saída é preencher os dias faltantes antes (com um CROSS JOIN com o calendário).

> **Padrão escondido:** com `ORDER BY` e sem frame explícito, o padrão é `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` ("do início do grupo até a linha atual"). A diferença para `ROWS`: com `RANGE`, linhas **empatadas** no ORDER BY contam como a mesma posição e entram juntas. Duas vendas no mesmo horário recebem o mesmo acumulado, já somando as duas. Se isso surpreender, escreva `ROWS` explicitamente.

Veja numa tabelinha com um empate (dois valores 20):

```sql
SELECT
  x,
  sum(x) OVER (ORDER BY x) AS padrao_range,   -- sem frame: vale o RANGE
  sum(x) OVER (ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS com_rows
FROM VALUES (10), (20), (20), (30) AS t(x)
ORDER BY x
```

Em `com_rows`, o acumulado cresce linha a linha: 10, 30, 50, 80. Em `padrao_range`, as duas linhas de 20 contam como a mesma posição e as duas recebem 50 (10 + 20 + 20): o resultado é 10, 50, 50, 80.

## Participação no total

Uma janela sem PARTITION BY e sem ORDER BY, ou seja `OVER ()`, enxerga a tabela inteira, como no passo 1 da lição anterior. Isso dá participação percentual numa linha só, inclusive **por cima de um GROUP BY**:

```sql
SELECT
  produto,
  round(sum(valor_total), 2) AS receita,
  round(100 * sum(valor_total) / sum(sum(valor_total)) OVER (), 1) AS pct_do_total
FROM samples.padaria.vendas
GROUP BY produto
ORDER BY receita DESC
LIMIT 5
```

O `sum(sum(valor_total)) OVER ()` parece estranho. Leia por partes:

1. O `sum(valor_total)` de dentro é a agregação do GROUP BY: a receita de cada produto.
2. O `sum(…) OVER ()` de fora é a janela: soma as receitas de **todos** os produtos, ou seja, a receita total, e repete esse número em cada linha.
3. `100 * receita do produto / receita total` dá a porcentagem.

O resultado mostra os 5 produtos de maior receita; a Torta de limão lidera, com 18,1% do total.

## Juntando as peças

Painel mensal por loja: receita, posição no mês, variação contra o mês anterior e acumulado no ano.

```sql
WITH mensal AS (
  SELECT id_franquia, date_trunc('MONTH', data_hora) AS mes, sum(valor_total) AS receita
  FROM samples.padaria.vendas
  GROUP BY ALL
)
SELECT
  id_franquia,
  mes,
  round(receita, 2) AS receita,
  dense_rank() OVER (PARTITION BY mes ORDER BY receita DESC) AS posicao_no_mes,
  round(receita - lag(receita) OVER (PARTITION BY id_franquia ORDER BY mes), 2) AS dif_mes_anterior,
  round(sum(receita) OVER (PARTITION BY id_franquia ORDER BY mes), 2) AS acumulado
FROM mensal
WHERE id_franquia IN (1, 2)
ORDER BY id_franquia, mes
```

O que cada janela faz:

- `mensal`: uma linha por loja e mês (`GROUP BY ALL` agrupa por loja e mês, as colunas que não são agregação).
- `posicao_no_mes`: dentro de cada mês (`PARTITION BY mes`), ordena as lojas pela receita e dá a posição. `dense_rank` para que empates dividam a posição.
- `dif_mes_anterior`: dentro de cada loja (`PARTITION BY id_franquia`), a receita menos a do mês anterior. Fica `NULL` em janeiro.
- `acumulado`: dentro de cada loja, a soma desde janeiro até o mês da linha.

O resultado tem 8 linhas: 4 meses da loja 1 e 4 da loja 2 (de janeiro a abril; a única venda de maio é de outra loja). Agora olhe com atenção a coluna `posicao_no_mes`: ela só vale 1 ou 2. O motivo é a ordem de execução: o `WHERE id_franquia IN (1, 2)` roda **antes** das janelas, então o ranking comparou apenas as lojas 1 e 2 entre si.

Se a pergunta for "qual a posição de cada loja entre **todas** as lojas", calcule as janelas numa CTE e filtre depois, como na virada do mês:

```sql
WITH mensal AS (
  SELECT id_franquia, date_trunc('MONTH', data_hora) AS mes, sum(valor_total) AS receita
  FROM samples.padaria.vendas
  GROUP BY ALL
),
painel AS (
  -- janelas calculadas com todas as lojas
  SELECT
    id_franquia,
    mes,
    round(receita, 2) AS receita,
    dense_rank() OVER (PARTITION BY mes ORDER BY receita DESC) AS posicao_no_mes,
    round(receita - lag(receita) OVER (PARTITION BY id_franquia ORDER BY mes), 2) AS dif_mes_anterior,
    round(sum(receita) OVER (PARTITION BY id_franquia ORDER BY mes), 2) AS acumulado
  FROM mensal
)
-- o filtro vem só no fim
SELECT * FROM painel
WHERE id_franquia IN (1, 2)
ORDER BY id_franquia, mes
```

Agora a loja 1 aparece em 3º lugar em janeiro e em 18º em fevereiro, entre todas as lojas. As colunas `dif_mes_anterior` e `acumulado` não mudam, porque já eram calculadas dentro de cada loja.

## Na vida real

- Métricas de produto como *retenção* (quantos clientes voltam a comprar), *churn* (quantos deixam de comprar) e tempo até a segunda compra são quase todas `lag`/`lead` e acumulados.
- **SCD tipo 2** (*slowly changing dimension*: guardar todas as versões de um cadastro, cada uma com data de início e de fim) usa `lead(data_inicio) OVER (PARTITION BY chave ORDER BY data_inicio)` (aqui `chave` e `data_inicio` são nomes de exemplo, que não existem nas nossas tabelas) para calcular a data de fim de cada versão: uma versão termina quando a próxima começa.

> **Pegadinha:** `lag` olha a linha anterior **na ordem da janela**, não na ordem do resultado. Se você esquecer o `PARTITION BY id_cliente`, o "anterior" do primeiro registro de um cliente é o último registro do cliente anterior.
# @module n=5 title="Datas, textos e tipos complexos" goal="Funções de data e hora, strings e regex, ARRAY, STRUCT, MAP, JSON e funções de ordem superior."

Limpeza de dados é 80% deste módulo: datas em formatos diferentes, textos sujos (com espaço sobrando, maiúsculas misturadas) e dados "dentro de dados", como uma lista de itens guardada numa única célula.

Três palavras que vão aparecer bastante:

- **Função**: um comando com nome que recebe valores entre parênteses e devolve um resultado. Em `upper('pão')`, `upper` é a função, `'pão'` é o **argumento** (o valor que ela recebe) e o resultado é `'PÃO'`. Quando há vários argumentos, eles são separados por vírgula, e a **ordem importa**.
- **String**: o nome técnico de "texto". Em SQL, todo texto fixo vai entre aspas simples: `'Recife'`.
- **Regex** (*regular expression*, expressão regular): uma pequena linguagem para descrever **padrões** de texto, como "um ou mais dígitos". Você vai aprender o básico na lição 2.

As funções deste módulo são as que você vai pesquisar menos depois de praticar: rode os exemplos, troque os valores e veja o que muda.

# @lesson id=sql-5-1 mod=5 title="Datas e horários"

## Tipos: DATE e TIMESTAMP

Antes das funções, três ideias:

- **Fuso horário**: a mesma hora é diferente em cada lugar do mundo. Quando são 12h em São Paulo, são 15h em **UTC** (o "horário universal", a referência mundial, sem horário de verão).
- **Sessão**: a sua conexão com o Databricks, do momento em que você começa a rodar comandos até fechar. Ela tem configurações próprias, como o fuso.
- **Configuração**: um ajuste com nome, como `spark.sql.session.timeZone` (o fuso da sessão). Os pontos no nome só organizam as configurações em grupos.

Agora os tipos:

- `DATE`: só o dia (`2025-03-09`). O formato é sempre ano-mês-dia.
- `TIMESTAMP`: dia e hora, com fuso. No Databricks, o valor é guardado em UTC e **mostrado** no fuso da sessão (`spark.sql.session.timeZone`).
- `TIMESTAMP_NTZ`: dia e hora **sem** fuso (NTZ vem de *no time zone*), para quando o dado já vem "na hora local" e não deve ser convertido.

### Literais de data

Um **literal** é um valor escrito direto no código, em vez de vir de uma coluna. `'abc'` é um literal de texto e `42` é um literal numérico. Para datas, escreva o tipo colado ao texto:

- `DATE'2025-01-31'`: a data 31 de janeiro de 2025.
- `TIMESTAMP'2025-01-31 08:30:00'`: o mesmo dia, às 8h30.

Sem o `DATE` na frente, `'2025-01-31'` seria só um texto que parece data.

Duas funções sem argumentos devolvem o "agora": `current_date()` (a data de hoje) e `current_timestamp()` (data e hora deste instante). Os parênteses vazios são obrigatórios: indicam que é uma função.

```sql
SELECT current_date() AS hoje, current_timestamp() AS agora
```

Você verá uma linha com a data de hoje e a data e hora do momento em que rodou.

## Extrair partes

A coluna `data_hora` das vendas é um `TIMESTAMP`. Comece com três funções simples, que recebem uma data e devolvem um pedaço dela como número:

```sql
SELECT
  data_hora,
  year(data_hora)  AS ano,   -- o ano: 2025
  month(data_hora) AS mes,   -- o mês, de 1 a 12
  hour(data_hora)  AS hora   -- a hora, de 0 a 23
FROM samples.padaria.vendas
LIMIT 3
```

O resultado tem 3 vendas, cada uma com a data e hora original e, ao lado, o ano, o mês e a hora separados.

Agora o conjunto completo:

```sql
SELECT
  data_hora,
  CAST(data_hora AS DATE)        AS dia,             -- só a data, sem a hora
  year(data_hora)                AS ano,
  month(data_hora)               AS mes,
  dayofweek(data_hora)           AS dia_semana_num,  -- 1 = domingo ... 7 = sábado
  date_format(data_hora, 'EEEE') AS dia_semana,      -- nome do dia, em texto
  hour(data_hora)                AS hora,
  quarter(data_hora)             AS trimestre,       -- 1 a 4
  extract(YEAR FROM data_hora)   AS ano_extract      -- outra forma de pegar o ano
FROM samples.padaria.vendas
LIMIT 3
```

O que cada parte faz:

- `CAST(data_hora AS DATE)`: converte para `DATE`, ou seja, joga fora a hora (você viu o `CAST` no módulo 1).
- `dayofweek`: o dia da semana como número. Devolve 1 para **domingo** e 7 para sábado. Confira sempre: cada sistema numera de um jeito.
- `date_format(data_hora, 'EEEE')`: transforma a data num texto, seguindo um **padrão** (o segundo argumento). `'EEEE'` significa "nome do dia da semana". Os nomes saem em inglês (`Sunday`, `Tuesday`). A próxima seção explica os padrões.
- `quarter`: o trimestre (janeiro a março é 1).
- `extract(YEAR FROM data_hora)`: a forma do SQL padrão de fazer o mesmo que `year`. Troque `YEAR` por `MONTH`, `DAY` ou `HOUR` para outras partes.

Na primeira linha, por exemplo, uma venda de `2025-03-09 09:00:00` mostra dia `2025-03-09`, mês 3, dia da semana 1 e `Sunday` (9 de março de 2025 foi um domingo), hora 9 e trimestre 1.

## Formatar e converter texto

Duas direções:

- `date_format(data, padrão)`: data **vira texto**, no formato que você escolher.
- `to_date(texto, padrão)` e `to_timestamp(texto, padrão)`: texto **vira data**. O padrão descreve como o texto está escrito, para o Spark saber onde estão o dia, o mês e o ano.

As letras de padrão mais usadas:

| Letra | Significa | Exemplo |
|---|---|---|
| `yyyy` | ano com 4 dígitos | `2025` |
| `MM` | mês (maiúsculo) | `03` |
| `dd` | dia | `09` |
| `HH` | hora, de 0 a 23 | `14` |
| `mm` | minuto (minúsculo) | `05` |
| `ss` | segundo | `00` |
| `EEEE` | nome do dia da semana | `Sunday` |

Qualquer outro caractere do padrão, como `/`, `-`, `:` ou espaço, aparece igual no resultado.

```sql
SELECT
  date_format(TIMESTAMP'2025-03-09 14:05:00', 'dd/MM/yyyy HH:mm') AS formato_br,    -- data vira texto
  to_date('31/01/2025', 'dd/MM/yyyy')                           AS de_texto_br,   -- texto vira DATE
  to_timestamp('2025-01-31 08:30', 'yyyy-MM-dd HH:mm')          AS de_texto_ts,   -- texto vira TIMESTAMP
  to_date('2025-13-45')                                         AS data_invalida  -- mês 13 não existe
```

Você verá `09/03/2025 14:05` (texto no jeito brasileiro), `2025-01-31`, `2025-01-31 08:30:00` e `NULL` na última coluna.

Sobre a última: sem padrão, `to_date` espera o formato `yyyy-MM-dd`, e "mês 13, dia 45" não é uma data. Aqui no simulador (modo ANSI desligado), o resultado é `NULL`. No Databricks atual, com o ANSI ligado, a mesma linha **gera erro**; para dados sujos, use `try_to_timestamp`, que devolve `NULL` em vez de erro, como o `try_cast` do módulo 1.

> **Pegadinha clássica:** `mm` é **minuto** e `MM` é **mês**. `date_format(d, 'dd/mm/yyyy')` produz algo como `09/05/2025` com o minuto no lugar do mês, sem erro.

## Aritmética de datas

"Aritmética" aqui é somar, subtrair e medir distâncias entre datas. São dois grupos de funções.

### Andar no calendário

```sql
SELECT
  date_add(DATE'2025-01-31', 1)       AS mais_um_dia,    -- soma dias
  add_months(DATE'2025-01-31', 1)     AS mais_um_mes,    -- soma meses
  last_day(DATE'2025-02-10')          AS fim_do_mes,     -- último dia do mês da data
  DATE'2025-01-31' + INTERVAL 1 MONTH AS com_interval    -- soma um intervalo
```

O resultado: `2025-02-01`, `2025-02-28`, `2025-02-28` e `2025-02-28`.

- `date_add(data, n)`: soma `n` dias. Com `n` negativo, subtrai (`date_sub` faz o mesmo no sentido contrário).
- `add_months(data, n)`: soma `n` meses.
- `last_day(data)`: o último dia daquele mês.
- `INTERVAL 1 MONTH`: um **intervalo**, uma quantidade de tempo. Dá para somar e subtrair de datas com `+` e `-`, e as unidades incluem `DAY`, `HOUR`, `MONTH` e `YEAR`.

Repare: `add_months(DATE'2025-01-31', 1)` dá **28 de fevereiro**, não 31 nem 3 de março. Fevereiro não tem dia 31, e o Spark ajusta para o último dia válido do mês.

### Medir a distância

```sql
SELECT
  datediff(DATE'2025-03-01', DATE'2025-01-01')       AS dias_entre,   -- fim, início
  months_between(DATE'2025-03-01', DATE'2025-01-01') AS meses_entre,
  timestampdiff(HOUR, TIMESTAMP'2025-01-01 08:00:00', TIMESTAMP'2025-01-02 10:00:00') AS horas
```

O resultado: `59` dias, `2.0` meses e `26` horas.

- `datediff(fim, início)`: dias entre duas datas. A data **mais recente vem primeiro**; invertendo, o número sai negativo.
- `months_between(fim, início)`: meses entre as datas, com casas decimais quando não é um número inteiro de meses.
- `timestampdiff(unidade, início, fim)`: a diferença na unidade pedida (`SECOND`, `MINUTE`, `HOUR`, `DAY`, `MONTH`, `YEAR`). Atenção: aqui a ordem é **início, fim**, o contrário do `datediff`.

## Truncar: agrupar por período

`date_trunc(unidade, data)` "arredonda para baixo" até o início do período. A data pode ser `DATE` ou `TIMESTAMP`, e a unidade vai **entre aspas**, como texto (`'YEAR'`, `'MONTH'`, `'WEEK'`, `'DAY'`, `'HOUR'`).

Atenção às aspas: em `date_trunc` a unidade é um texto, com aspas; em `extract(YEAR FROM …)`, `timestampdiff(HOUR, …)` e `INTERVAL 1 MONTH` ela é uma palavra-chave, sem aspas. Cada função tem o seu jeito; na dúvida, copie dos exemplos.

Veja com uma data só, 9 de março de 2025 às 14h05 (um domingo):

```sql
SELECT
  date_trunc('YEAR',  TIMESTAMP'2025-03-09 14:05:00') AS inicio_do_ano,
  date_trunc('MONTH', TIMESTAMP'2025-03-09 14:05:00') AS inicio_do_mes,
  date_trunc('WEEK',  TIMESTAMP'2025-03-09 14:05:00') AS inicio_da_semana,
  date_trunc('HOUR',  TIMESTAMP'2025-03-09 14:05:00') AS inicio_da_hora
```

Você verá `2025-01-01 00:00:00`, `2025-03-01 00:00:00`, `2025-03-03 00:00:00` e `2025-03-09 14:00:00`. A semana começou em 3 de março porque, no Spark, a semana começa na **segunda-feira**.

Isso é a forma padrão de agrupar por mês, semana ou hora: todas as vendas da mesma semana viram a mesma data de início, e o `GROUP BY` junta as iguais.

```sql
SELECT
  date_trunc('WEEK', data_hora) AS semana,
  count(*) AS vendas
FROM samples.padaria.vendas
GROUP BY 1   -- 1 = a primeira coluna do SELECT (semana)
ORDER BY 1
LIMIT 4
```

O `GROUP BY 1` funciona como o `ORDER BY 2` do módulo 1: o número é a **posição** da coluna no SELECT. Aqui, `GROUP BY 1` é o mesmo que `GROUP BY date_trunc('WEEK', data_hora)`, só que mais curto. É prático, mas frágil se alguém mudar a ordem das colunas.

O resultado tem 4 linhas, uma por semana, com a data da segunda-feira e a quantidade de vendas. A primeira semana aparece como `2024-12-30`: 1º de janeiro de 2025 foi uma quarta-feira, e a segunda-feira daquela semana ainda era em dezembro.

## Gerar um calendário

Relatórios precisam mostrar dias **sem venda** com zero. Se nenhuma venda aconteceu no dia 2, a tabela de vendas simplesmente não tem o dia 2. A solução é gerar uma lista com todos os dias e juntar as vendas nela. Duas funções novas:

- `sequence(início, fim)`: gera uma **lista** com todos os valores do início ao fim. Com datas, gera um dia por elemento. Essa lista é um **array**, um tipo que guarda vários valores numa única célula (você vai estudá-lo na lição 3).
- `explode(lista)`: faz o caminho inverso, transformando **cada elemento da lista numa linha**.

Primeiro, a lista numa célula só:

```sql
SELECT sequence(DATE'2025-01-01', DATE'2025-01-05') AS dias
```

Uma linha, com `[2025-01-01, 2025-01-02, 2025-01-03, 2025-01-04, 2025-01-05]`. Os colchetes `[ ]` indicam que é uma lista.

Agora, com `explode`, cada dia vira uma linha:

```sql
SELECT explode(sequence(DATE'2025-01-01', DATE'2025-01-05')) AS dia
```

Cinco linhas, de `2025-01-01` a `2025-01-05`. Com o calendário pronto, faça LEFT JOIN nas vendas (módulo 3) e troque a falta de venda por zero com `coalesce` (módulo 1):

```sql
WITH calendario AS (                 -- todos os dias, de 1 a 10 de janeiro
  SELECT explode(sequence(DATE'2025-01-01', DATE'2025-01-10')) AS dia
),
vendas AS (                          -- quantas vendas houve em cada dia
  SELECT CAST(data_hora AS DATE) AS dia, count(*) AS n
  FROM samples.padaria.vendas
  GROUP BY 1
)
SELECT c.dia, coalesce(v.n, 0) AS vendas   -- dia sem par no LEFT JOIN: n é NULL, vira 0
FROM calendario c
LEFT JOIN vendas v ON c.dia = v.dia
ORDER BY c.dia
```

O resultado tem exatamente 10 linhas, uma por dia. O dia `2025-01-02` aparece com `0` vendas: sem o calendário, ele simplesmente sumiria do relatório.

## Na vida real

- Guarde datas como `DATE`/`TIMESTAMP`, nunca como texto. Texto `'09/03/2025'` não ordena direito (ele compara letra a letra, então `'10/01'` vem antes de `'09/03'`), não filtra por intervalo e não serve para organizar a tabela por data (módulo 7).
- Defina o fuso da sessão no início dos notebooks que geram relatórios, com `SET TIME ZONE 'America/Sao_Paulo'`. Esse comando muda o `spark.sql.session.timeZone` da sua sessão, para que "o dia" seja o dia do negócio, e não o dia em UTC.

> **Pegadinha:** `CAST(data_hora AS DATE)` pega o dia **no fuso da sessão**. Uma venda às 23h em São Paulo é dia seguinte em UTC. Se o relatório "perdeu" vendas da noite, desconfie do fuso.

# @lesson id=sql-5-2 mod=5 title="Textos e expressões regulares"

## As funções de texto do dia a dia

Vamos em quatro grupos, um bloco por grupo. Todos usam a tabela de clientes.

### 1. Maiúsculas e minúsculas

```sql
SELECT
  nome,
  upper(nome)                AS maiusculo,     -- tudo maiúsculo
  lower(nome)                AS minusculo,     -- tudo minúsculo
  initcap(lower('ANA MARIA')) AS capitalizado  -- primeira letra de cada palavra maiúscula
FROM samples.padaria.clientes
LIMIT 3
```

Na primeira linha você verá `Bruno`, `BRUNO`, `bruno` e `Ana Maria`. A última coluna usa um texto fixo, `'ANA MARIA'`, em vez de uma coluna, só para mostrar a conversão de um nome todo em maiúsculas; por isso ela sai igual em todas as linhas. Repare no `initcap(lower(...))`: uma função **dentro** de outra. O Spark resolve de dentro para fora: primeiro `lower('ANA MARIA')` dá `'ana maria'`, e depois `initcap` transforma em `'Ana Maria'`.

### 2. Juntar e medir

```sql
SELECT
  nome,
  sobrenome,
  concat(nome, ' ', sobrenome)    AS com_concat,     -- cola os textos na ordem
  concat_ws(' ', nome, sobrenome) AS com_concat_ws,  -- cola usando ' ' como separador
  length(nome)                    AS tamanho         -- quantos caracteres
FROM samples.padaria.clientes
LIMIT 3
```

Na primeira linha: `Bruno Souza` nas duas colunas do meio e tamanho `5`.

- `concat(a, b, …)`: cola os textos. É o mesmo que `a || b` do módulo 1.
- `concat_ws(separador, a, b, …)`: cola os textos pondo o separador entre eles (*ws* vem de *with separator*).
- `length(texto)`: o número de caracteres, contando espaços.

A diferença entre os dois "colas" aparece com nulos: `concat` devolve `NULL` se **qualquer** parte for nula. `concat_ws` **ignora** os nulos. Prefira `concat_ws` para montar nomes e endereços, em que um pedaço vazio não deve apagar o resto.

### 3. Recortar

```sql
SELECT
  email,
  substring(email, 1, 5)    AS primeiros_5,     -- a partir da posição 1, 5 caracteres
  instr(email, '@')         AS posicao_arroba,  -- em que posição está o '@'
  split(email, '@')         AS pedacos,         -- corta no '@' e devolve uma lista
  split_part(email, '@', 2) AS dominio          -- o 2º pedaço depois do corte
FROM samples.padaria.clientes
LIMIT 3
```

Para `bruno1@email.com`, você verá `bruno`, `7`, `[bruno1, email.com]` e `email.com`.

- `substring(texto, início, tamanho)`: um pedaço do texto. As posições começam em **1**, não em 0.
- `instr(texto, procurado)`: a posição onde o trecho procurado aparece pela primeira vez (0 se não aparecer).
- `split(texto, sep)`: corta o texto em todo lugar onde aparece o separador e devolve um **array**, uma lista de pedaços (os colchetes no resultado). Atenção: o separador é lido como uma **regex** (seção "Expressões regulares", abaixo). Com `'@'` não faz diferença, mas com alguns símbolos faz; veja a pegadinha no fim da lição.
- `split_part(texto, sep, n)`: corta do mesmo jeito, mas devolve direto o n-ésimo pedaço, contando a partir de 1. Aqui o separador é texto comum, não regex.

### 4. Preencher e substituir

```sql
SELECT
  id_cliente,
  lpad(CAST(id_cliente AS STRING), 6, '0') AS codigo,      -- completa com '0' à esquerda até 6 caracteres
  cidade,
  replace(cidade, ' ', '_')                AS sem_espaco   -- troca todo ' ' por '_'
FROM samples.padaria.clientes
LIMIT 3
```

Na primeira linha: `1`, `000001`, `Rio de Janeiro` e `Rio_de_Janeiro`.

- `lpad(texto, tamanho, preenchimento)`: completa o texto **à esquerda** (*left pad*) até o tamanho pedido. `rpad` faz o mesmo à direita. O `CAST(… AS STRING)` transforma o número em texto antes, porque `lpad` trabalha com texto.
- `replace(texto, procurado, novo)`: troca **todas** as ocorrências do trecho procurado.

## Limpeza: trim, lower e comparação

Dados digitados por pessoas chegam com espaço sobrando e maiúsculas aleatórias. Para o computador, `'Recife'`, `' recife'` e `'RECIFE'` são três textos diferentes. Normalize **antes** de comparar ou agrupar:

```sql
SELECT
  trim('  Recife ')                      AS sem_espacos,              -- tira espaços das pontas
  lower(trim('  RECIFE ')) = 'recife'    AS iguais_depois_de_limpar,  -- compara já limpo
  translate('São João', 'ãÃ', 'aA')      AS sem_til                   -- troca letra por letra
```

O resultado: `Recife`, `true` e `Sao Joao`.

- `trim(texto)`: remove os espaços do começo e do fim (os do meio ficam). `ltrim` e `rtrim` limpam só um dos lados.
- A segunda coluna é uma **comparação** dentro do SELECT: o resultado é `true` (verdadeiro) ou `false` (falso).
- `translate(texto, de, para)`: troca **caractere por caractere**, pela posição. O 1º caractere de `de` (`ã`) vira o 1º de `para` (`a`), o 2º (`Ã`) vira o 2º (`A`). Diferente do `replace`, que troca trechos inteiros.

## Expressões regulares

Quando o padrão é complexo ("um ou mais dígitos", "algo, depois @, depois algo com ponto"), use **regex**. Uma regex é um texto em que alguns símbolos têm significado especial. Os principais:

| Símbolo | Significa | Exemplo |
|---|---|---|
| `.` | qualquer caractere | `a.c` casa com `abc` e `a7c` |
| `\d` | um dígito (0 a 9) | `\d\d` casa com `42` |
| `\w` | letra, dígito ou `_` | `\w\w` casa com `a7` e com `b_` |
| `\s` | espaço em branco (também a tabulação e a quebra de linha) | `a\sb` casa com `a b` |
| `[abc]` | um caractere da lista | `[aeiou]` é uma vogal |
| `[^abc]` | um caractere **fora** da lista | `[^0-9]` é "não dígito" |
| `[0-9]`, `[a-z]` | uma faixa de caracteres | |
| `*` | o anterior, 0 ou mais vezes | `ab*` casa com `a`, `ab` e `abbb` |
| `+` | o anterior, 1 ou mais vezes | `\d+` é "um número inteiro" |
| `?` | o anterior é opcional (0 ou 1 vez) | `cores?` casa com `core` e `cores` |
| `^` e `$` | início e fim do texto | `^a` casa com textos que começam com `a` |
| `( )` | um **grupo**: marca um trecho para extrair | |

"Casar" (*match*) é o termo para "o texto se encaixa no padrão".

**Barra dobrada:** no SQL do Databricks, a barra invertida dentro de uma string precisa ser **dobrada**. Para a regex `\d`, escreva `'\\d'`.

### `regexp_extract(texto, padrão, grupo)`

Extrai o trecho que casa com um **grupo** do padrão. Os grupos são contados pelos parênteses, da esquerda para a direita, a partir de 1.

```sql
SELECT
  regexp_extract('Pedido #12345 entregue', '#(\\d+)', 1)                     AS numero_pedido,
  regexp_extract('cliente: ana@exemplo.com', '([\\w.]+)@([\\w.]+)', 2)        AS dominio
```

O resultado: `12345` e `exemplo.com`.

- `#(\\d+)`: um `#` seguido de um ou mais dígitos. O grupo 1 (entre parênteses) é só a parte dos dígitos, sem o `#`.
- `([\\w.]+)@([\\w.]+)`: um ou mais caracteres que sejam letra, dígito, `_` ou ponto, depois `@`, depois mais um bloco igual. Dentro de colchetes, o ponto é um ponto mesmo, e não "qualquer caractere". O grupo 1 é o que vem antes do `@` (`ana`), e o grupo 2 é o que vem depois (`exemplo.com`).

### `regexp_replace(texto, padrão, substituto)`

Troca **todo trecho que casa** com o padrão pelo substituto.

```sql
SELECT
  regexp_replace('(81) 99999-0000', '[^0-9]', '')   AS so_digitos,      -- apaga tudo que não é dígito
  regexp_replace('a   b    c', '\\s+', ' ')          AS espacos_unicos   -- vários espaços viram um
```

O resultado: `81999990000` e `a b c`. Na primeira coluna, cada caractere que não é dígito (parênteses, espaço, hífen) foi trocado por `''`, um texto vazio, ou seja, apagado.

### `RLIKE` / `regexp_like`: testar

Às vezes você só quer saber **se** o texto casa com o padrão: a resposta é `true` ou `false`. Há duas formas de escrever:

- como operador, entre o texto e o padrão: `texto RLIKE padrão` (parecido com o `LIKE` do módulo 1);
- como função: `regexp_like(texto, padrão)`.

```sql
SELECT regexp_like('Pedido 123', '\\d+') AS tem_numero, 'abc' RLIKE '\\d' AS abc_tem_digito
```

O resultado: `true` e `false`. Um teste mais útil, validar e-mails:

```sql
SELECT email, email RLIKE '^[^@]+@[^@]+\\.[a-z]+$' AS email_valido
FROM samples.padaria.clientes
LIMIT 3
```

Leia o padrão por partes: `^` início, `[^@]+` um ou mais caracteres que não são `@`, `@`, `[^@]+` mais caracteres sem `@`, `\\.` um ponto de verdade (a barra tira o significado especial do ponto), `[a-z]+` letras minúsculas, `$` fim. Os três e-mails da tabela saem `true`.

## Hash e mascaramento

Um **hash** é uma "impressão digital" de um texto: uma função embaralha o texto e devolve um código de tamanho fixo. Duas propriedades importam:

- o mesmo texto gera **sempre** o mesmo código;
- a partir do código, não dá para descobrir o texto original.

Para criar um código de identificação a partir de um texto, ou para não expor um dado pessoal, use `sha2`:

```sql
SELECT
  email,
  sha2(lower(trim(email)), 256) AS email_hash   -- limpa o e-mail e calcula o hash
FROM samples.padaria.clientes
LIMIT 2
```

O resultado tem duas linhas: o e-mail e, ao lado, um código de 64 caracteres com números e letras de `a` a `f`. O `256` escolhe a variante SHA-256 do algoritmo (os outros valores aceitos são 224, 384 e 512).

Como o mesmo e-mail gera sempre o mesmo hash, dá para juntar tabelas pelo hash sem ver o e-mail. O `lower(trim(...))` antes garante que `'Ana@X.com '` e `'ana@x.com'` gerem o mesmo código.

## Juntando as peças

Para os exemplos com dados inventados, existe uma forma de escrever uma tabela pequena direto na consulta:

```sql
SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(num, letra)
```

O resultado tem 2 linhas e 2 colunas. Cada par de parênteses depois de `VALUES` é uma linha, e `AS t(num, letra)` dá o nome `t` à tabela e os nomes `num` e `letra` às colunas, na ordem.

Agora, padronizar um cadastro sujo:

```sql
WITH bruto AS (                      -- duas linhas digitadas de qualquer jeito
  SELECT * FROM VALUES
    ('  ANA maria  ', 'ANA@Exemplo.com ', '(81) 98888-1111'),
    ('bruno SOUZA',   'bruno@exemplo',    '81 3333 2222')
  AS t(nome, email, telefone)
)
SELECT
  initcap(lower(trim(nome)))                                    AS nome,          -- tira espaços e capitaliza
  lower(trim(email))                                            AS email,         -- tira espaços e põe em minúsculas
  lower(trim(email)) RLIKE '^[^@]+@[^@]+\\.[a-z]+$'             AS email_valido,  -- tem formato de e-mail?
  regexp_replace(telefone, '[^0-9]', '')                        AS telefone       -- só os dígitos
FROM bruto
```

O resultado tem 2 linhas: `Ana Maria`, `ana@exemplo.com`, `true`, `81988881111`; e `Bruno Souza`, `bruno@exemplo`, `false`, `8133332222`. O e-mail do Bruno é inválido porque não tem ponto depois do `@`.

## Na vida real

- Em engenharia de dados é comum organizar as tabelas em camadas (a **arquitetura medalhão**): **bronze** guarda o dado bruto como chegou, **silver** guarda o dado limpo e padronizado, e **gold** guarda os resumos para relatórios. A limpeza desta lição fica na silver. Guarde também o valor bruto na bronze: se a regra de limpeza estiver errada, você reprocessa.
- Regex é lenta em volumes enormes. Se `LIKE 'abc%'` resolve, prefira.

> **Pegadinha:** `split('a.b.c', '.')` **não** separa por ponto: o segundo argumento é uma regex, e `.` significa "qualquer caractere". Use `split('a.b.c', '\\.')`.

# @lesson id=sql-5-3 mod=5 title="ARRAY, STRUCT, MAP, JSON e funções de ordem superior"

Até aqui, cada célula de uma tabela guardou **um** valor: um número, um texto, uma data. O Delta também guarda tipos **aninhados** (um valor dentro de outro), em que uma única célula contém:

- uma **lista** de valores (`ARRAY`): como a lista de compras de um pedido;
- uma **ficha** com campos nomeados (`STRUCT`): como um endereço, com cidade e UF;
- um **dicionário** de chave → valor (`MAP`): como uma agenda, em que você procura pelo nome (a chave) e acha o telefone (o valor).

Dados de sistemas externos, eventos de aplicativos e logs (registros automáticos do que um sistema fez) costumam chegar assim.

## ARRAY: uma lista na célula

Crie uma lista com `array(...)` e meça com `size`:

```sql
SELECT
  array(10, 20, 30)       AS lista,
  size(array(10, 20, 30)) AS tamanho
```

O resultado: `[10, 20, 30]` e `3`.

Para pegar **um** elemento, há duas formas, e elas contam de jeitos diferentes:

```sql
SELECT
  array(10, 20, 30)[0]             AS primeiro_base_0,  -- colchetes: começa em 0
  array(10, 20, 30)[1]             AS segundo_base_0,
  element_at(array(10, 20, 30), 1) AS primeiro_base_1   -- element_at: começa em 1
```

O resultado: `10`, `20` e `10`. `lista[0]` é o primeiro elemento, porque os colchetes contam a partir de **0**; `element_at(lista, 1)` também é o primeiro, porque conta a partir de **1**. Sim, é confuso. Escolha um e use sempre.

Outras funções úteis:

```sql
SELECT
  array_contains(array('a', 'b'), 'b')     AS contem,       -- a lista tem 'b'?
  array_distinct(array(1, 1, 2))           AS sem_repetir,  -- remove repetidos
  array_join(array('a', 'b', 'c'), ' | ')  AS como_texto    -- junta tudo num texto
```

O resultado: `true`, `[1, 2]` e `a | b | c`.

Arrays aparecem muito como resultado de agregação. O `collect_set` (módulo 2) junta os valores do grupo numa lista sem repetidos:

```sql
SELECT
  id_cliente,
  collect_set(produto)       AS produtos,      -- lista dos produtos que o cliente comprou
  size(collect_set(produto)) AS qtd_produtos   -- quantos produtos diferentes
FROM samples.padaria.vendas
GROUP BY id_cliente
ORDER BY qtd_produtos DESC
LIMIT 3
```

O resultado mostra os 3 clientes que compraram a maior variedade de produtos, cada um com a lista de produtos e o tamanho dela. A ordem dos itens dentro da lista não é garantida.

### `explode`: uma linha por elemento

O caminho inverso: transformar cada elemento do array numa linha.

```sql
SELECT 'pedido 1' AS pedido, explode(array('Baguete', 'Croissant', 'Café')) AS item
```

O resultado tem 3 linhas: `pedido 1` com `Baguete`, `pedido 1` com `Croissant` e `pedido 1` com `Café`. Repare que as outras colunas (aqui, `pedido`) **se repetem** em cada linha nova.

Se o array estiver vazio ou nulo, `explode` **some com a linha**. `explode_outer` mantém a linha, com `NULL` no lugar do elemento.

## STRUCT: um objeto com campos

Um STRUCT é uma ficha: vários campos com nome, guardados juntos numa célula. `named_struct` recebe pares **nome, valor**: `named_struct('cidade', cidade, 'uf', estado)` cria um campo chamado `cidade` com o valor da coluna `cidade` e um campo `uf` com o valor da coluna `estado`.

Para ver na prática, vamos gravar uma tabela. O comando `CREATE OR REPLACE TABLE nome AS SELECT …` cria (ou recria, se já existir) uma tabela com o resultado da consulta; o módulo 6 detalha. `main.default` é o catálogo `main` com o schema `default`, que existe em todo workspace (o ambiente de trabalho do Databricks).

```sql
CREATE OR REPLACE TABLE main.default.clientes_struct AS
SELECT
  id_cliente,
  named_struct('cidade', cidade, 'uf', estado) AS endereco,  -- ficha com 2 campos
  array(nome, sobrenome)              AS nomes               -- lista com 2 textos
FROM samples.padaria.clientes
```

```sql
DESCRIBE main.default.clientes_struct
```

O `DESCRIBE` mostra o tipo de cada coluna: `id_cliente` é `int`, `endereco` é `struct<cidade:string,uf:string>` (uma ficha com dois campos de texto) e `nomes` é `array<string>` (uma lista de textos). O que vem entre `< >` descreve o conteúdo.

Acesse campos de um STRUCT com ponto, `coluna.campo`, e elementos do array com colchetes:

```sql
SELECT id_cliente, endereco.cidade, endereco.uf, nomes[0] AS primeiro_nome
FROM main.default.clientes_struct
WHERE endereco.uf = 'PE'
```

O resultado lista os clientes de Pernambuco: cada linha tem o id, `Recife`, `PE` e o primeiro nome (por exemplo, `Gabriela`).

## MAP: chave → valor

Um MAP guarda pares chave → valor. A função `map` recebe os itens alternados: chave, valor, chave, valor. Para ler um valor, ponha a chave entre colchetes: `m['pix']`.

```sql
SELECT
  m['pix']      AS valor_pix,   -- o valor da chave 'pix'
  map_keys(m)   AS chaves,      -- lista de todas as chaves
  map_values(m) AS valores      -- lista de todos os valores
FROM (SELECT map('pix', 10, 'cartao', 5) AS m)   -- subconsulta que cria o MAP
```

O resultado: `10`, `[pix, cartao]` e `[10, 5]`. A subconsulta no `FROM` (módulo 3) só serve para criar a coluna `m` uma vez e usar três vezes.

Use MAP quando as chaves variam de linha para linha: por exemplo, as características de um produto, em que um bolo tem `sabor` e `cobertura` e um café tem `torra` e `origem`. Quando os campos são fixos, STRUCT é melhor: tem um tipo para cada campo e é mais eficiente.

## JSON em texto

**JSON** é o formato de texto mais usado para trocar dados entre sistemas. Ele usa as mesmas ideias que você acabou de ver:

- `{ }` é um **objeto**, como um STRUCT: pares `"chave": valor` separados por vírgula;
- `[ ]` é uma **lista**, como um ARRAY;
- um valor pode ser texto entre aspas duplas, número, ou outro objeto ou lista (por isso "aninhado").

Exemplo, em várias linhas para facilitar a leitura:

```text
{
  "cliente": {"nome": "Ana", "uf": "PE"},
  "itens": [
    {"sku": "A1", "qtd": 2},
    {"sku": "B2", "qtd": 5}
  ]
}
```

Um objeto com duas chaves: `cliente` (outro objeto, com nome e UF) e `itens` (uma lista com dois objetos). `sku` é o código do produto.

Muita coisa chega como **texto JSON**, numa coluna `STRING`. Nos exemplos, essa coluna se chama `payload` (em inglês, "carga": o conteúdo que uma mensagem transporta), um nome comum para isso. Há três formas de ler:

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

O resultado: `Ana`, `5` e `PE`.

1. **`coluna:caminho`**: sintaxe do Databricks, a mais curta. Depois dos dois-pontos vem o caminho: `cliente.nome` é "entre em `cliente` e pegue `nome`". Em `itens[1].qtd`, `itens[1]` é o **segundo** item da lista (os colchetes contam a partir de 0) e `.qtd` pega o campo `qtd` dele. O resultado é sempre texto; converta com `::tipo` (o atalho do `CAST` do módulo 1), como em `::INT`.
2. **`get_json_object(coluna, '$.caminho')`**: o padrão do Spark. O `$` representa o documento inteiro, e o resto do caminho é igual.
3. **`from_json(coluna, schema)`**: converte o texto num STRUCT com tipos. É o melhor quando você vai usar vários campos ou gravar numa tabela.

O `from_json` precisa de um **schema**: a lista de campos e tipos, escrita como texto no formato `'campo TIPO, campo TIPO'`.

```sql
WITH eventos AS (
  SELECT '{"nome":"Ana","idade":30}' AS payload
),
lido AS (
  SELECT from_json(payload, 'nome STRING, idade INT') AS p FROM eventos   -- p é um STRUCT
)
SELECT p.nome, p.idade + 1 AS idade_ano_que_vem FROM lido
```

O resultado: `Ana` e `31`. Como `idade` virou `INT`, a conta `+ 1` funciona de verdade.

O caminho inverso e uma ajuda para descobrir o schema:

```sql
SELECT
  schema_of_json('{"nome":"Ana","idade":30}')      AS schema_sugerido,  -- sugere o schema
  to_json(named_struct('nome', 'Ana', 'idade', 30)) AS como_json         -- STRUCT vira texto JSON
```

A primeira coluna mostra algo como `STRUCT<nome: STRING, idade: BIGINT>`, um ponto de partida para o seu schema. A função não sabe se os números serão pequenos, por isso sugere `BIGINT` (o inteiro grande) para todo número inteiro; se você sabe que cabe num `INT`, como a idade, pode usar `INT`, como no exemplo anterior. A segunda é um texto JSON com os campos `nome` e `idade`.

## Funções de ordem superior

Para mexer **dentro** de um array sem explodir e reagrupar, use funções que recebem uma **lambda**: uma mini-função sem nome, escrita na hora.

A sintaxe é `x -> expressão`, e se lê "para cada elemento, que vou chamar de `x`, calcule a expressão". O nome `x` é livre (`item -> item * 10` funciona igual).

### `transform`: transformar cada elemento

```sql
SELECT transform(array(1, 2, 3), x -> x * 10) AS vezes_dez
```

O resultado é `[10, 20, 30]`: a lambda rodou para cada elemento, e a lista nova tem os resultados.

### `filter`, `exists` e `forall`: testar elementos

Aqui a lambda devolve verdadeiro ou falso. Um símbolo novo: `%` é o **resto da divisão**. `4 % 2` é 0 (4 dividido por 2 não deixa resto) e `3 % 2` é 1. Por isso, `x % 2 = 0` significa "x é par".

```sql
SELECT
  filter(array(1, 2, 3, 4), x -> x % 2 = 0)  AS pares,              -- só os que passam no teste
  exists(array(1, 2, 3), x -> x > 2)         AS algum_maior_que_2,  -- pelo menos um passa?
  forall(array(1, 2, 3), x -> x > 0)         AS todos_positivos     -- todos passam?
```

O resultado: `[2, 4]`, `true` e `true`.

### `aggregate`: resumir a lista num valor

`aggregate(lista, valor_inicial, (acc, x) -> expressão)` percorre a lista guardando um **acumulador** (`acc`), como quem soma uma conta de supermercado item a item. A lambda tem dois nomes entre parênteses: o acumulador e o elemento atual.

```sql
SELECT aggregate(array(1, 2, 3), 0, (acc, x) -> acc + x) AS soma
```

O resultado é `6`. Passo a passo: `acc` começa em 0; com `x = 1`, vira 1; com `x = 2`, vira 3; com `x = 3`, vira 6.

Essas funções são mais rápidas e mais legíveis que `explode` + `GROUP BY` + `collect_list`, porque não multiplicam linhas.

## Juntando as peças

Pedidos com itens em JSON: o total de cada pedido calculado dentro do array.

```sql
WITH pedidos AS (                    -- 2 pedidos, com os itens num texto JSON
  SELECT * FROM VALUES
    (1, '[{"sku":"A1","qtd":2,"preco":8.0},{"sku":"B2","qtd":1,"preco":39.9}]'),
    (2, '[{"sku":"A1","qtd":10,"preco":8.0}]')
  AS t(id_pedido, itens_json)
),
tipado AS (                          -- texto JSON vira lista de fichas com tipo
  SELECT id_pedido, from_json(itens_json, 'ARRAY<STRUCT<sku: STRING, qtd: INT, preco: DOUBLE>>') AS itens
  FROM pedidos
)
SELECT
  id_pedido,
  size(itens)                                                AS qtd_itens,  -- quantos itens
  aggregate(itens, 0D, (acc, i) -> acc + i.qtd * i.preco)    AS total,      -- soma qtd x preço
  transform(itens, i -> i.sku)                               AS skus        -- lista só dos códigos
FROM tipado
```

O que cada parte faz:

- `'ARRAY<STRUCT<sku: STRING, qtd: INT, preco: DOUBLE>>'`: o schema, lido de fora para dentro: "uma lista de fichas, e cada ficha tem `sku` (texto), `qtd` (inteiro) e `preco` (decimal)".
- Na lambda, `i` é um item da lista, isto é, uma ficha. Por isso `i.qtd` e `i.preco` acessam os campos com ponto, como no STRUCT.
- `0D` é o literal zero do tipo `DOUBLE` (número com casas decimais). O acumulador precisa ter o mesmo tipo do resultado: `i.qtd * i.preco` dá `DOUBLE`, então o valor inicial também precisa ser. Com um `0` inteiro, o Spark recusaria a consulta por tipos incompatíveis.

O resultado tem 2 linhas: o pedido 1 com 2 itens, total `55.9` (2 × 8,0 + 1 × 39,9) e `[A1, B2]`; o pedido 2 com 1 item, total `80.0` e `[A1]`.

## Na vida real

- Na bronze, guarde o JSON como chegou (texto ou `VARIANT`, o tipo do Databricks feito para dados **semiestruturados**, isto é, com estrutura flexível, em que cada registro pode ter campos diferentes, como JSON). Na silver, converta para STRUCT/colunas com `from_json`, com schema explícito.
- `explode` em array grande multiplica linhas: 1 milhão de pedidos × 20 itens = 20 milhões de linhas. Às vezes é o que você quer (tabela de itens); às vezes `aggregate`/`filter` resolvem sem explodir.

> **Pegadinha:** o operador `:` devolve **texto**. `payload:qtd > 10` compara texto com número e pode dar resultado estranho ('9' > '10' em texto, porque a comparação é letra a letra e '9' vem depois de '1'). Converta: `payload:qtd::INT > 10`.

# @module n=6 title="Criar e alterar dados no Databricks" goal="CREATE TABLE, CTAS, constraints, views, INSERT, UPDATE, DELETE, MERGE, time travel, funções SQL e parâmetros."

Até aqui você só leu dados. Engenharia de dados é **escrever**: criar tabelas, carregar, corrigir e manter histórico.

No Databricks, toda tabela gerenciada (o tipo padrão, explicado no fim da lição 6-1) usa o formato **Delta**. Na prática, isso garante duas coisas:

- **Cada escrita vira uma versão** numerada da tabela, como o histórico de versões de um documento. Dá para consultar ou voltar a uma versão antiga ("voltar no tempo").
- **Cada escrita é uma transação ACID**: ou entra inteira, ou não entra nada. A sigla reúne quatro garantias: **A**tomicidade (tudo ou nada), **C**onsistência (as regras da tabela são respeitadas), **I**solamento (quem lê não vê uma escrita pela metade) e **D**urabilidade (o que foi gravado não se perde).

Os comandos se dividem em dois grupos: **DDL** (*Data Definition Language*), que cria e altera a **estrutura** (tabelas, colunas, views), e **DML** (*Data Manipulation Language*), que mexe nos **dados** (inserir, atualizar, apagar).

# @lesson id=sql-6-1 mod=6 title="Criar tabelas e views: DDL no Unity Catalog"

## Onde criar

Tudo mora em `catálogo.schema.objeto` (módulo 1). Pense num arquivo de escritório: o catálogo é o armário, o schema é a gaveta e a tabela é a pasta. Crie uma gaveta sua para os exercícios deste módulo:

```sql
CREATE SCHEMA IF NOT EXISTS main.curso_sql COMMENT 'Exercícios do curso de SQL'
```

- `CREATE SCHEMA main.curso_sql`: cria o schema `curso_sql` dentro do catálogo `main`.
- `IF NOT EXISTS`: se já existir, não faz nada (sem isso, rodar de novo daria erro).
- `COMMENT '…'`: uma descrição, que fica guardada junto com o schema.

```sql
USE main.curso_sql
```

Depois do `USE`, nomes curtos (`produtos`) são resolvidos em `main.curso_sql`. Mesmo assim, os exemplos deste módulo usam o nome completo, que é mais seguro.

## CREATE TABLE com schema explícito

Para criar uma tabela vazia, você lista as colunas, uma por linha, no formato `nome TIPO`:

```sql
CREATE OR REPLACE TABLE main.curso_sql.produtos (
  id            INT NOT NULL,                -- inteiro, obrigatório
  nome          STRING,                      -- texto
  preco         DECIMAL(10,2),               -- número exato: até 10 dígitos, 2 depois do ponto
  categoria     STRING,
  atualizado_em TIMESTAMP,                   -- data e hora
  CONSTRAINT preco_positivo CHECK (preco > 0)   -- regra: preço tem que ser maior que zero
)
COMMENT 'Catálogo de produtos da padaria'
```

O comando não mostra dados: a tabela foi criada vazia.

- `CREATE OR REPLACE` recria a tabela se ela já existir, **mantendo o histórico** do Delta (a substituição vira uma nova versão). `CREATE TABLE IF NOT EXISTS` não mexe se já existir.
- `NOT NULL`: a coluna não aceita valor vazio.
- `CONSTRAINT nome CHECK (condição)`: uma **restrição**, uma regra com nome que toda linha precisa cumprir.
- `NOT NULL` e `CHECK` são **garantidos** pelo Delta: uma escrita que viola a regra falha inteira. Você vai ver isso acontecer na próxima lição.
- `COMMENT` em tabela e colunas não é enfeite: aparece no **Catalog Explorer** (a tela do Databricks para navegar por catálogos e tabelas) e é usado pelo assistente de IA do Databricks para entender seus dados.

## CTAS: criar a partir de uma consulta

`CREATE TABLE … AS SELECT` (sigla **CTAS**) cria e preenche numa só instrução. Você não lista as colunas: o Spark **deduz** os nomes e tipos a partir da consulta (diz-se que o schema é "inferido"). É a forma mais comum de criar tabelas derivadas (silver, gold):

```sql
CREATE OR REPLACE TABLE main.curso_sql.receita_diaria AS
SELECT CAST(data_hora AS DATE) AS dia, id_franquia, round(sum(valor_total), 2) AS receita, count(*) AS vendas
FROM samples.padaria.vendas
GROUP BY ALL
```

A tabela tem uma linha por dia e loja, com a receita e o número de vendas. Veja os tipos que o Spark escolheu:

```sql
DESCRIBE main.curso_sql.receita_diaria
```

Você verá `dia` como `date`, `id_franquia` como `int`, `receita` como `double` (porque `sum` de valores com decimais dá `DOUBLE`) e `vendas` como `bigint` (o `count` sempre devolve um inteiro grande).

Para escolher outro tipo no CTAS, faça `CAST` na consulta: `CAST(sum(valor_total) AS DECIMAL(18,2)) AS receita`.

## Colunas de identidade

Muitas tabelas precisam de uma **chave substituta**: um número de identificação criado pelo sistema, sem significado de negócio, como a senha numerada de uma fila de banco. O Delta gera esse número sozinho:

```sql
CREATE OR REPLACE TABLE main.curso_sql.eventos (
  id   BIGINT GENERATED ALWAYS AS IDENTITY,   -- o Delta preenche sozinho
  tipo STRING,
  em   TIMESTAMP
)
```

`GENERATED ALWAYS AS IDENTITY` quer dizer "sempre gerado pelo sistema como identidade": você não informa o `id`, e nem pode.

Para testar, insira duas linhas. O `INSERT INTO tabela (colunas) VALUES (…), (…)` acrescenta linhas, e a próxima lição o detalha. `current_timestamp()` é a data e hora do momento:

```sql
INSERT INTO main.curso_sql.eventos (tipo, em) VALUES ('login', current_timestamp()), ('compra', current_timestamp())
```

O resultado informa quantas linhas entraram (2).

```sql
SELECT * FROM main.curso_sql.eventos
```

Duas linhas, com `id` 1 e 2 preenchidos automaticamente. Os valores são únicos e crescentes, mas **não necessariamente consecutivos**. O motivo: o Databricks processa os dados num **cluster** (várias máquinas trabalhando juntas, módulo 7), e cada pedaço do trabalho (uma *tarefa*) reserva um bloco de números para não precisar combinar com os outros.

## Alterar uma tabela

`ALTER TABLE` muda a estrutura de uma tabela que já existe. Para acrescentar uma coluna:

```sql
ALTER TABLE main.curso_sql.produtos ADD COLUMN estoque INT COMMENT 'unidades em estoque'
```

As linhas que já existem ficam com `NULL` na coluna nova. Para trocar o comentário da tabela:

```sql
COMMENT ON TABLE main.curso_sql.produtos IS 'Produtos ativos da padaria'
```

Outros comandos úteis:

- `ALTER TABLE … RENAME COLUMN antigo TO novo`: renomeia uma coluna. Exige *column mapping*, um recurso do Delta que separa o nome que você vê do nome guardado nos arquivos. Ele é ligado por uma **propriedade da tabela** (um ajuste com nome guardado junto com a tabela, definido com `ALTER TABLE … SET TBLPROPERTIES`).
- `ALTER TABLE … ALTER COLUMN … SET NOT NULL`: passa a exigir valor na coluna.
- `ALTER TABLE … DROP CONSTRAINT nome`: remove uma restrição.

## Views

Uma **view** guarda a **consulta**, não os dados: toda leitura reexecuta a consulta sobre os dados atuais. É como uma receita de bolo guardada no caderno: o bolo é feito na hora, com os ingredientes que estiverem na despensa.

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

O resultado tem os 5 dias de maior receita (somando todas as lojas), do maior para o menor. Se a tabela `receita_diaria` mudar, a view mostra os números novos na próxima leitura.

| | Guarda | Atualiza | Uso típico |
|---|---|---|---|
| `VIEW` | a consulta | sempre na leitura | expor um recorte com permissão própria |
| `TEMP VIEW` | a consulta, só na sessão | sempre na leitura | passos intermediários de um notebook |
| `MATERIALIZED VIEW` | o resultado | no refresh (incremental quando possível) | agregações caras consultadas muitas vezes |
| tabela (CTAS) | o resultado | quando você reescreve | camadas silver e gold |

Termos da tabela:

- **Permissão própria**: no Unity Catalog, você dá acesso à view separadamente da tabela de origem.
- **Materialized view**: uma view que guarda o resultado pronto. O **refresh** é a atualização desse resultado; "incremental" quer dizer que ele recalcula só o que mudou, quando consegue.

## Na vida real

- **Tabela gerenciada × externa:** gerenciada (o padrão) tem os arquivos no armazenamento do Unity Catalog, que cuida de tudo, inclusive apagar os arquivos quando a tabela é apagada (`DROP TABLE`, próxima lição). Externa aponta para uma pasta sua na nuvem, com `LOCATION 's3://…'` (S3 é o armazenamento de arquivos da Amazon; no Azure e no Google há equivalentes), e o `DROP` só remove o registro, deixando os arquivos.
- Views são a ferramenta de **governança** (controle de quem acessa o quê) mais simples: dê permissão de leitura na view para analistas (com o comando `GRANT SELECT`), sem dar acesso à tabela de origem.

> **Pegadinha:** `CREATE OR REPLACE TABLE` e `DROP` + `CREATE` não são iguais. O `REPLACE` mantém o histórico e as permissões; o `DROP` apaga tudo e quem lia a tabela perde o acesso.

# @lesson id=sql-6-2 mod=6 title="INSERT, UPDATE, DELETE e MERGE: mudar dados com segurança"

Prepare a tabela desta lição. `DROP TABLE IF EXISTS` apaga a tabela, se ela existir. O `DROP` antes garante um histórico novo, começando na versão 0, para os números de versão do fim da lição baterem:

```sql
DROP TABLE IF EXISTS main.curso_sql.produtos
```

```sql
CREATE TABLE main.curso_sql.produtos (
  id INT NOT NULL, nome STRING, preco DECIMAL(10,2), categoria STRING, atualizado_em TIMESTAMP,
  CONSTRAINT preco_positivo CHECK (preco > 0)
)
```

É a mesma tabela da lição anterior, escrita de forma compacta, sem a coluna `estoque`.

## INSERT

`INSERT INTO tabela VALUES (…), (…)` acrescenta linhas. Cada par de parênteses é uma linha, com os valores **na ordem das colunas** da tabela:

```sql
INSERT INTO main.curso_sql.produtos VALUES
  (1, 'Baguete',   8.00, 'pães', current_timestamp()),   -- id, nome, preco, categoria, atualizado_em
  (2, 'Croissant', 9.50, 'pães', current_timestamp())
```

O resultado mostra `num_affected_rows` (linhas afetadas) e `num_inserted_rows` (linhas inseridas), os dois com 2.

Listar as colunas entre parênteses, depois do nome da tabela, deixa o INSERT imune a mudanças na ordem e permite omitir colunas (que ficam nulas):

```sql
INSERT INTO main.curso_sql.produtos (id, nome, preco) VALUES (3, 'Kombucha', 15.50)
```

Uma linha entra; `categoria` e `atualizado_em` ficam `NULL`.

A constraint em ação: esta escrita falha **inteira**, nenhuma linha entra, nem a do Café, que estava correta. Rode e leia o erro:

```sql
INSERT INTO main.curso_sql.produtos (id, nome, preco) VALUES (4, 'Brinde', 0), (5, 'Café', 39.90)
```

Você verá um erro `DELTA_VIOLATE_CONSTRAINT_WITH_VALUES`, dizendo que a restrição `preco_positivo (preco > 0)` foi violada por uma linha com preço 0. É o "tudo ou nada" da transação.

### Inserir o resultado de uma consulta, ou substituir

- `INSERT INTO tabela SELECT …`: em vez de `VALUES`, acrescenta as linhas que a consulta devolver.
- `INSERT OVERWRITE tabela SELECT …`: **substitui** todo o conteúdo da tabela pelo resultado da consulta.
- `INSERT INTO tabela REPLACE WHERE condição SELECT …`: substitui só as linhas que atendem à condição (por exemplo, um mês), e mantém o resto.

```sql norun
-- recalcula a tabela inteira: o conteúdo antigo é trocado pelo novo
INSERT OVERWRITE main.curso_sql.receita_diaria
SELECT CAST(data_hora AS DATE) AS dia, id_franquia, round(sum(valor_total), 2) AS receita, count(*) AS vendas
FROM samples.padaria.vendas
GROUP BY ALL
```

```sql norun
-- recalcula só março: as linhas de março são trocadas, os outros meses ficam como estão
INSERT INTO main.curso_sql.receita_diaria
REPLACE WHERE dia >= DATE'2025-03-01' AND dia < DATE'2025-04-01'
SELECT CAST(data_hora AS DATE) AS dia, id_franquia, round(sum(valor_total), 2) AS receita, count(*) AS vendas
FROM samples.padaria.vendas
WHERE data_hora >= DATE'2025-03-01' AND data_hora < DATE'2025-04-01'
GROUP BY ALL
```

Esses dois blocos não estão marcados para rodar aqui só para não mexer nas tabelas do curso; a sintaxe é a do Databricks.

## UPDATE e DELETE

`UPDATE tabela SET coluna = valor WHERE condição` muda valores nas linhas que atendem à condição:

```sql
UPDATE main.curso_sql.produtos SET categoria = 'bebidas' WHERE id = 3
```

`DELETE FROM tabela WHERE condição` apaga as linhas que atendem à condição:

```sql
DELETE FROM main.curso_sql.produtos WHERE id = 2
```

Cada um informa quantas linhas afetou (1). Confira o estado da tabela:

```sql
SELECT id, nome, preco, categoria FROM main.curso_sql.produtos ORDER BY id
```

Sobram 2 linhas: a Baguete (id 1) e a Kombucha (id 3), agora com categoria `bebidas`. O Croissant foi apagado.

Sem `WHERE`, o UPDATE e o DELETE atingem **todas** as linhas. Antes de rodar um em produção, rode o `SELECT … WHERE` com a mesma condição e confira quantas linhas vêm.

## MERGE: o upsert

**Upsert** junta *update* e *insert*: atualizar a linha se ela já existe, inserir se é nova.

### `MERGE INTO destino USING origem ON chave WHEN MATCHED … WHEN NOT MATCHED …`

**Para que serve:** aplicar um lote de mudanças: atualizar o que já existe, inserir o que é novo e, opcionalmente, apagar o que sumiu da origem. Numa transação só.

**Como funciona:** o Delta junta destino e origem pela condição do `ON` (como um JOIN), decide para cada linha qual cláusula vale e reescreve só os arquivos afetados (uma tabela Delta é guardada em vários arquivos, como você verá no módulo 7).

Primeiro, a origem: uma view temporária (módulo 4) com as mudanças que chegaram. O produto 1 já existe (vai ser atualizado) e o 5 é novo (vai ser inserido):

```sql
CREATE OR REPLACE TEMP VIEW atualizacoes AS
SELECT * FROM VALUES
  (1, 'Baguete tradicional', 8.50, 'pães'),
  (5, 'Café especial 250g', 39.90, 'mercearia')
AS t(id, nome, preco, categoria)
```

Agora o MERGE, linha a linha:

```sql
MERGE INTO main.curso_sql.produtos AS p              -- destino, com apelido p
USING atualizacoes AS a                               -- origem, com apelido a
  ON p.id = a.id                                      -- como casar as linhas
WHEN MATCHED THEN UPDATE SET                          -- achou o id nos dois: atualiza
  p.nome = a.nome, p.preco = a.preco, p.atualizado_em = current_timestamp()
WHEN NOT MATCHED THEN INSERT (id, nome, preco, categoria, atualizado_em)   -- id só na origem: insere
  VALUES (a.id, a.nome, a.preco, a.categoria, current_timestamp())
```

- `WHEN MATCHED`: a linha da origem encontrou par no destino.
- `WHEN NOT MATCHED`: a linha da origem não tem par no destino.
- `UPDATE SET coluna = valor, …`: as colunas a trocar, separadas por vírgula.
- `INSERT (colunas) VALUES (valores)`: como no INSERT comum, usando os valores da origem.

O resultado do MERGE mostra quatro números: `num_affected_rows` 2 (linhas afetadas no total), `num_updated_rows` 1, `num_deleted_rows` 0 e `num_inserted_rows` 1.

```sql
SELECT id, nome, preco, categoria FROM main.curso_sql.produtos ORDER BY id
```

Três linhas: `Baguete tradicional` a 8,50 (atualizada), a Kombucha (intocada, porque não estava na origem) e o `Café especial 250g` (inserido).

Variações que você vai usar:

- `WHEN MATCHED AND a.preco <> p.preco THEN UPDATE …`: só atualiza o que mudou (menos escrita).
- `WHEN MATCHED AND a.excluido = true THEN DELETE`: aplica exclusões vindas da origem (supondo que a origem tenha uma coluna `excluido`).
- `WHEN NOT MATCHED BY SOURCE THEN DELETE`: apaga do destino o que **não veio** na origem (sincronização completa).
- `UPDATE SET *` e `INSERT *`: o `*` aqui significa "todas as colunas", com os valores da origem. Use quando origem e destino têm o mesmo schema.

### A regra de ouro do MERGE

**A origem não pode ter a mesma chave duas vezes.** Se duas linhas da origem casarem com a mesma linha do destino, o MERGE falha com `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`, porque não sabe qual aplicar. Deduplique a origem antes, com o padrão `QUALIFY row_number() … = 1` do módulo 4.

## Time travel: o histórico do Delta

Cada escrita criou uma versão. Para ver a lista:

```sql
DESCRIBE HISTORY main.curso_sql.produtos
```

Cada linha do resultado é uma versão, da mais recente para a mais antiga. As colunas mais úteis:

- `version`: o número da versão;
- `timestamp`: quando aconteceu;
- `operation`: o que aconteceu (`CREATE TABLE`, `WRITE` para INSERT, `UPDATE`, `DELETE`, `MERGE`);
- `operationMetrics`: números da operação, como quantas linhas foram inseridas ou atualizadas.

No Databricks, se você rodou os blocos desta lição na ordem, as versões são: 0 criação, 1 primeiro INSERT, 2 INSERT da Kombucha, 3 UPDATE, 4 DELETE e 5 MERGE. O INSERT que falhou não gerou versão: transação que falha não deixa rastro.

> **No simulador:** o motor daqui registra uma linha `WRITE` a mais para o INSERT que falhou (as linhas dele não aparecem na tabela), então, a partir do UPDATE, os números aparecem uma unidade acima. Guie-se pela coluna `operation`. As versões 1 e 2, usadas abaixo, são as mesmas nos dois.

Dá para ler qualquer versão antiga com `VERSION AS OF número`. A versão 1 tem só os dois primeiros produtos:

```sql
SELECT id, nome, preco FROM main.curso_sql.produtos VERSION AS OF 1 ORDER BY id
```

Você verá a Baguete a 8,00 e o Croissant a 9,50, como logo depois do primeiro INSERT.

E dá para voltar a tabela inteira para uma versão, se alguém fez besteira. A versão 2 é o estado antes do UPDATE e do DELETE:

```sql
RESTORE TABLE main.curso_sql.produtos TO VERSION AS OF 2
```

O `RESTORE` responde com uma linha de métricas da restauração, como o tamanho da tabela e quantos arquivos foram removidos e restaurados. Para ver o efeito, consulte a tabela:

```sql
SELECT id, nome, preco, categoria FROM main.curso_sql.produtos ORDER BY id
```

Três linhas: Baguete, Croissant (de volta) e Kombucha, com a categoria `NULL` de novo. O UPDATE, o DELETE e o MERGE foram desfeitos.

O `RESTORE` também vira uma versão nova: dá para "desfazer o desfazer".

## Na vida real

- O MERGE é o coração das cargas incrementais (carregar só o que mudou desde a última vez) e do **CDC** (*Change Data Capture*, captura de mudanças): a origem traz inserções, atualizações e exclusões feitas num sistema, e o MERGE aplica tudo no destino.
- O histórico não é eterno: o comando `VACUUM` apaga os arquivos que nenhuma versão recente usa (por padrão, mais velhos que 7 dias). Depois dele, o time travel para versões antigas deixa de funcionar.

> **Pegadinha:** `INSERT INTO` não deduplica. Rodar o mesmo INSERT duas vezes duplica os dados. Cargas que podem ser reexecutadas (e toda carga em produção pode) devem usar MERGE ou `INSERT OVERWRITE`/`REPLACE WHERE`, que são **idempotentes**: rodar uma ou dez vezes deixa a tabela no mesmo estado.

# @lesson id=sql-6-3 mod=6 title="Funções SQL, parâmetros e variáveis"

## Funções definidas pelo usuário (SQL UDF)

Você já usou muitas funções prontas (`upper`, `round`, `date_trunc`). Também dá para criar as suas: são as **UDFs** (*user-defined functions*, funções definidas pelo usuário).

Quando uma regra de negócio se repete em várias consultas, transforme-a numa função no Unity Catalog. Ela fica guardada com nome, permissão e comentário, e todo mundo usa a mesma regra.

```sql
CREATE OR REPLACE FUNCTION main.curso_sql.faixa_ticket(valor DOUBLE)   -- nome e parâmetro
RETURNS STRING                                                       -- tipo do resultado
COMMENT 'Classifica uma venda pelo valor: alto, médio ou baixo'
RETURN CASE WHEN valor >= 150 THEN 'alto' WHEN valor >= 50 THEN 'médio' ELSE 'baixo' END   -- o cálculo
```

O que cada parte faz:

- `main.curso_sql.faixa_ticket`: o nome completo da função, no mesmo esquema catálogo.schema.nome das tabelas.
- `(valor DOUBLE)`: o **parâmetro**, o "espaço" que recebe o argumento quando a função for chamada, com nome e tipo. Dentro da função, `valor` é o número recebido.
- `RETURNS STRING`: declara o tipo do resultado.
- `RETURN …`: a expressão que calcula o resultado. Aqui, o `CASE WHEN` do módulo 2.

Agora use como qualquer função:

```sql
SELECT main.curso_sql.faixa_ticket(valor_total) AS faixa, count(*) AS vendas
FROM samples.padaria.vendas
GROUP BY 1
ORDER BY 1
```

O resultado tem 3 linhas, em ordem alfabética: `alto`, `baixo` e `médio`, cada uma com a quantidade de vendas da faixa.

Com dois parâmetros, separados por vírgula:

```sql
CREATE OR REPLACE FUNCTION main.curso_sql.com_imposto(valor DOUBLE, aliquota DOUBLE)
RETURNS DOUBLE
RETURN round(valor * (1 + aliquota), 2)
```

```sql
SELECT main.curso_sql.com_imposto(100, 0.12) AS preco_final
```

O resultado é `112.0`: 100 mais 12% de imposto. Os argumentos entram na ordem dos parâmetros: 100 vai para `valor` e 0,12 para `aliquota`.

```sql
DESCRIBE FUNCTION main.curso_sql.com_imposto
```

O `DESCRIBE FUNCTION` mostra a ficha da função: o nome, os parâmetros com tipos, o tipo de retorno e o corpo (`round(valor * (1 + aliquota), 2)`).

Funções escritas em SQL são **inline**: o otimizador (a parte do Spark que decide como executar a consulta) cola o corpo da função dentro da consulta, como se você tivesse escrito a conta ali, sem custo extra. Funções em Python (`LANGUAGE PYTHON`) são mais flexíveis, mas mais lentas, porque cada linha sai do motor do Spark para o Python e volta.

Funções também são a base de **filtros de linha** (cada usuário vê só as linhas que pode) e **máscaras de coluna** (esconder parte de um valor, como o CPF) no Unity Catalog (`ALTER TABLE … SET ROW FILTER`), que você vê na trilha da certificação.

## Parâmetros

Consultas reutilizáveis recebem valores de fora com **marcadores nomeados**: um nome precedido de dois-pontos, como `:pagamento`. No lugar do marcador entra um valor informado na hora de rodar. No SQL Editor e nos painéis do Databricks, cada `:nome` vira um campo para o usuário preencher.

Em notebooks, os valores são passados por código Python. Este é o único bloco Python da trilha de SQL; leia com a explicação abaixo:

```python
resultado = spark.sql(
    """
    SELECT produto, count(*) AS vendas
    FROM samples.padaria.vendas
    WHERE forma_pagamento = :pagamento AND valor_total >= :minimo
    GROUP BY produto
    ORDER BY vendas DESC
    """,
    args={"pagamento": "pix", "minimo": 50},
)
display(resultado)
```

O que cada parte faz:

- `spark.sql(…)`: roda uma consulta SQL a partir do Python. `spark` é a conexão com o Spark, que já existe em todo notebook.
- `""" … """`: aspas triplas permitem escrever um texto de várias linhas em Python. Dentro dele está a consulta, com os marcadores `:pagamento` e `:minimo`.
- `args={…}`: o segundo argumento de `spark.sql`, passado **pelo nome** (`args=`) em vez de só pela posição. Ele traz os valores dos marcadores. As chaves `{ }` formam um **dicionário** Python, pares `"nome": valor`: `:pagamento` recebe `'pix'` e `:minimo` recebe `50`. A vírgula depois do `}` é opcional em Python; ela só facilita acrescentar outro argumento depois.
- `resultado = …`: guarda o resultado com o nome `resultado`.
- `display(resultado)`: mostra o resultado como tabela.

O resultado lista os produtos vendidos no pix com valor de pelo menos 50, do mais vendido para o menos vendido.

Parâmetros são **seguros**: o valor nunca vira parte do texto SQL, então não há *SQL injection*. *SQL injection* é um ataque em que alguém digita, num campo, um pedaço de SQL que muda a consulta (por exemplo, `' OR '1'='1`). Ele acontece quando o programa **cola** o texto digitado dentro do SQL, como em `f"… WHERE nome = '{entrada}'"` (em Python, um texto com `f` na frente substitui `{entrada}` pelo conteúdo da variável). Nunca monte SQL assim com valores vindos de usuário.

Para nomes de tabela variáveis, use `IDENTIFIER(…)`, que transforma um texto em nome de tabela. No exemplo, o parâmetro `:catalogo` traz o nome do catálogo, e o `||` (módulo 1) cola o resto do nome; com `:catalogo` igual a `'samples'`, a consulta lê `samples.padaria.vendas`:

```sql norun
SELECT count(*) FROM IDENTIFIER(:catalogo || '.padaria.vendas')
```

## Variáveis de sessão

O Databricks SQL tem variáveis: valores com nome que duram até o fim da sessão, úteis em scripts.

```sql norun
DECLARE OR REPLACE VARIABLE data_corte DATE DEFAULT DATE'2025-03-01';
SET VAR data_corte = DATE'2025-04-01';
SELECT count(*) FROM samples.padaria.vendas WHERE data_hora >= data_corte;
```

- `DECLARE … VARIABLE nome TIPO DEFAULT valor`: cria a variável com um valor inicial.
- `SET VAR nome = valor`: troca o valor.
- Depois, a variável é usada pelo nome, como uma coluna.
- O `;` separa comandos quando há vários no mesmo bloco.

E, no Databricks Runtime 16.3 ou mais novo (o *Runtime* é a versão do software que roda no cluster) e nos SQL warehouses, há **SQL scripting**: blocos `BEGIN … END` com `IF` (se), `WHILE` (enquanto) e `FOR` (para cada), para escrever lógica passo a passo sem sair do SQL.

> **No simulador:** variáveis, `IDENTIFIER` e scripting não estão disponíveis. Os blocos acima não rodam aqui, mas a sintaxe é a do Databricks.

## Na vida real

- Painéis (AI/BI Dashboards) e alertas usam os mesmos parâmetros `:nome`.
- Em **jobs** (tarefas agendadas que rodam notebooks e consultas sozinhas), o valor costuma vir de um parâmetro do job, escrito como `{{job.parameters.data}}`, que o Databricks troca pelo valor na hora de rodar.

> **Pegadinha:** uma SQL UDF que faz uma **consulta** (`RETURN SELECT … FROM outra_tabela`) é executada como subconsulta para cada linha e pode ficar muito lenta. Para enriquecer dados com outra tabela, use JOIN.

# @module n=7 title="Desempenho e boas práticas" goal="Como o Spark executa uma consulta, EXPLAIN, estratégias de join, shuffle, data skipping, liquid clustering e um checklist de revisão."

Escrever uma consulta que **funciona** é metade do trabalho. A outra metade é escrever uma que **escala**, isto é, que continua rápida quando os dados crescem: que roda em minutos com bilhões de linhas e não custa uma fortuna em *compute* (o poder de processamento das máquinas, que você paga por tempo de uso). Este módulo ensina a ler o que o Spark vai fazer e a organizar os dados para ele fazer menos.

# @lesson id=sql-7-1 mod=7 title="Como o Spark executa sua consulta: EXPLAIN, shuffle e joins"

## Antes: o que é um cluster

O Spark não roda numa máquina só. Ele usa um **cluster**: um grupo de máquinas trabalhando juntas. Pense na cozinha de um restaurante:

- o **driver** é o chefe: recebe o pedido (a sua consulta), monta o plano e distribui o trabalho;
- os **executores** são os cozinheiros: cada um processa uma parte dos dados;
- uma **partição** é um pedaço dos dados (um lote de linhas), e uma **tarefa** (*task*) é o trabalho de processar uma partição. Cada executor roda várias tarefas.

Enquanto cada cozinheiro trabalha só com o que tem na bancada, tudo é rápido. O caro é quando eles precisam **trocar ingredientes**: isso é o **shuffle** (embaralhamento), em que os dados são gravados em disco e trafegam pela rede de uma máquina para outra.

No SQL Editor, quem roda as consultas é um **SQL warehouse**, um tipo de cluster feito para SQL. A lógica é a mesma.

## Do SQL ao plano

Quando você roda uma consulta, o Spark:

1. **Analisa** o texto e confere tabelas e colunas no catálogo.
2. **Otimiza** com o Catalyst (o otimizador do Spark, módulo 1). Por exemplo, ele empurra os filtros para perto da leitura (*predicate pushdown*, para ler menos linhas), lê só as colunas usadas (*column pruning*, "poda de colunas") e simplifica expressões.
3. Gera um **plano físico**: a lista dos operadores (passos) que vão rodar de verdade no cluster.
4. Durante a execução, o **AQE** (*Adaptive Query Execution*, execução adaptativa) ajusta o plano com o que descobre dos dados reais: troca o tipo de join, junta partições pequenas, divide partições enormes.

`EXPLAIN` antes de uma consulta mostra o plano físico **sem rodar** a consulta:

```sql
EXPLAIN
SELECT produto, sum(valor_total) AS receita
FROM samples.padaria.vendas
WHERE forma_pagamento = 'pix'
GROUP BY produto
```

O resultado é um texto em forma de árvore. Aqui no simulador, ele fica parecido com isto (no Databricks real há mais detalhes em cada linha):

```text
AdaptiveSparkPlan isFinalPlan=false
+- Project [produto, sum(valor_total) AS receita]
   +- HashAggregate(keys=[produto], functions=[sum(...)])
      +- Exchange hashpartitioning(..., 200)
         +- HashAggregate(partial, keys=[produto], functions=[sum(...)])
            +- Filter (forma_pagamento = 'pix')
               +- FileScan parquet samples.padaria.vendas PushedFilters: [forma_pagamento = 'pix']
```

Leia **de baixo para cima**: a leitura está embaixo, o resultado em cima. Linha a linha:

- `FileScan … PushedFilters`: lê os arquivos da tabela, e o filtro já chegou na leitura (*predicate pushdown*). Bom sinal.
- `Filter`: aplica o `WHERE`.
- `HashAggregate(partial, …)`: cada tarefa soma o que tem na sua partição (o "pré-resumo" de cada cozinheiro).
- `Exchange hashpartitioning(..., 200)`: o **shuffle**. As linhas são redistribuídas para que o mesmo `produto` fique na mesma partição. O 200 é o número de partições de saída (o padrão do Spark, que o AQE ajusta).
- `HashAggregate(keys=[produto], …)`: junta os pré-resumos num total por produto.
- `Project`: escolhe as colunas finais.
- `AdaptiveSparkPlan isFinalPlan=false`: o AQE ainda pode mudar este plano durante a execução.

Esse padrão `HashAggregate(partial)` → `Exchange` → `HashAggregate` é a agregação em duas fases, com um shuffle no meio. Sempre que vir `Exchange`, há shuffle: a operação mais cara.

## O que causa shuffle

| Operação | Shuffle? |
|---|---|
| `WHERE`, `SELECT` de colunas, funções linha a linha | não |
| `GROUP BY`, `DISTINCT`, `count(DISTINCT)` | sim, pela chave |
| `JOIN` entre duas tabelas grandes | sim, dos dois lados |
| `JOIN` com tabela pequena (broadcast) | não, a pequena é copiada |
| janela com `PARTITION BY` | sim, pela coluna do `PARTITION BY` |
| `ORDER BY` global | sim, por faixas de valor |

Cuidado com a palavra: o `PARTITION BY` das janelas (módulo 4) define **grupos** de linhas para o cálculo, e não é o mesmo que as partições de dados desta lição. Mas, para calcular a janela, as linhas do mesmo grupo precisam ficar juntas, e por isso há shuffle.

A regra por trás da tabela: operações que olham **uma linha de cada vez** não precisam de shuffle. Operações que precisam **juntar linhas iguais** (mesmo produto, mesma chave) precisam, porque essas linhas podem estar em máquinas diferentes.

Menos shuffle, consulta mais rápida. Filtrar e selecionar colunas **antes** dessas operações reduz o volume que trafega.

## Estratégias de join

```sql
EXPLAIN
SELECT f.cidade, sum(t.valor_total) AS receita
FROM samples.padaria.vendas t
JOIN samples.padaria.franquias f ON t.id_franquia = f.id_franquia
GROUP BY f.cidade
```

No plano, procure a linha `BroadcastHashJoin` e, abaixo dela, `BroadcastExchange` sobre a leitura de `franquias`: o Spark escolheu copiar a tabela de lojas para todas as máquinas. As duas estratégias principais:

- **Broadcast hash join** (*broadcast*: transmitir para todos): se um lado é pequeno, ele é copiado inteiro para cada executor, e o lado grande não se move. "Pequeno" é abaixo do limite da configuração `spark.sql.autoBroadcastJoinThreshold`, 10 MB (megabytes) por padrão; o AQE pode decidir pelo broadcast em tempo de execução, quando vê que um lado ficou pequeno. É o join mais barato. Fato × dimensão (módulo 3) quase sempre vira broadcast.
- **Sort merge join**: os dois lados são grandes. Ambos passam por shuffle pela chave e são ordenados. Mais caro, mas escala para qualquer tamanho.

Você pode forçar o broadcast com uma *hint* (dica para o otimizador), quando sabe que o lado é pequeno e o Spark não sabe (por exemplo, depois de um filtro forte). A hint vai logo depois do `SELECT`, dentro de `/*+ … */`, e recebe o apelido da tabela:

```sql
SELECT /*+ BROADCAST(f) */ f.cidade, count(*) AS vendas
FROM samples.padaria.vendas t
JOIN samples.padaria.franquias f ON t.id_franquia = f.id_franquia
GROUP BY f.cidade
ORDER BY vendas DESC
LIMIT 3
```

O resultado são as 3 cidades com mais vendas, com a quantidade (a primeira é Campinas). A hint não muda o resultado, só o jeito de calcular. O `/* … */` é a sintaxe de comentário de várias linhas; com o `+` logo depois de `/*`, o Spark lê o conteúdo como hint.

Cuidado: forçar broadcast de algo grande estoura a memória do driver e dos executores.

## Skew: quando uma chave domina

**Skew** (assimetria) é quando poucos valores da chave concentram a maioria das linhas. Se 80% das vendas são de uma loja, o shuffle por `id_franquia` manda 80% dos dados para **uma** tarefa. As outras terminam em segundos e a consulta inteira espera a lenta, como uma fila de banco em que um único caixa atende quase todo mundo.

- Na **Spark UI** (a página de acompanhamento da execução, aberta a partir do cluster ou do notebook), isso aparece como uma tarefa com duração muito maior que a **mediana** (o tempo da tarefa "do meio").
- O AQE trata skew em joins automaticamente (configuração `spark.sql.adaptive.skewJoin.enabled`), dividindo a partição gigante.
- Em agregações, uma técnica manual é o *salting* ("salgar"): acrescentar à chave um número aleatório (por exemplo, de 0 a 9), agregar por chave + número, e depois agregar de novo só pela chave. A loja gigante é dividida em 10 pedaços na primeira etapa.

## Na vida real

- No SQL warehouse, o **Query Profile** (no histórico de consultas) mostra o plano com tempos e linhas reais por operador. É o `EXPLAIN` com números: use para achar o operador que domina o tempo.
- A maioria dos problemas de desempenho que você vai ver é: leitura sem filtro, join que multiplica linhas, e `SELECT *` de tabela larga.

> **Pegadinha:** `EXPLAIN` não roda a consulta: mostra o que o Spark **pretende** fazer. Com AQE, o plano final pode ser diferente (o `isFinalPlan=false` no topo avisa isso). Para o plano real, veja o Query Profile ou a Spark UI depois de rodar.

# @lesson id=sql-7-2 mod=7 title="Organizar os dados para ler menos: data skipping, liquid clustering e boas práticas"

O jeito mais rápido de processar dados é **não ler** o que não precisa.

Para entender como, saiba como uma tabela Delta é guardada: ela é uma **pasta** com vários **arquivos de dados** (no formato Parquet), cada um com um pedaço das linhas, mais um **log de transações** (`_delta_log`), o "diário" que registra cada versão e quais arquivos fazem parte dela.

## Data skipping

*Data skipping* significa "pular dados". Para cada arquivo, o Delta guarda no log as **estatísticas** das primeiras colunas da tabela (por padrão, 32): o valor mínimo, o valor máximo e a quantidade de nulos.

Numa consulta `WHERE dia = DATE'2025-03-09'`, o Spark consulta essas estatísticas e **pula** os arquivos cujo intervalo não contém o dia. Se um arquivo vai de 1º a 15 de janeiro, ele nem é aberto.

Só funciona bem se os valores estiverem **agrupados** nos arquivos: se cada arquivo tem um pouco de todos os dias, todo arquivo vai de janeiro a dezembro, e nenhum é pulado. É como um fichário: se as fichas estão separadas por mês, você abre só a gaveta de março.

## Liquid clustering

### `CLUSTER BY (colunas)`

**Para que serve:** organizar fisicamente a tabela pelas colunas mais usadas em filtros e joins, para que o data skipping funcione.

**Como funciona:** o Delta reorganiza os dados de forma incremental (aos poucos, só o que ainda não está organizado) quando você roda `OPTIMIZE`, ou automaticamente, com *predictive optimization* (manutenção automática, explicada abaixo). Diferente do particionamento antigo (próxima seção), as chaves podem ser **trocadas** sem reescrever a tabela, e não há problema com colunas de muitos valores distintos.

```sql
CREATE OR REPLACE TABLE main.curso_sql.vendas_cluster
CLUSTER BY (dia)                       -- organizar os arquivos pela coluna dia
AS SELECT CAST(data_hora AS DATE) AS dia, id_franquia, produto, valor_total
FROM samples.padaria.vendas
```

É um CTAS (lição 6-1) com a cláusula `CLUSTER BY` antes do `AS`.

```sql
OPTIMIZE main.curso_sql.vendas_cluster
```

O resultado mostra o caminho da tabela e métricas como `numFilesAdded` e `numFilesRemoved` (arquivos criados e removidos). Numa tabela tão pequena, os números ficam em zero: não há nada para reorganizar.

```sql
DESCRIBE DETAIL main.curso_sql.vendas_cluster
```

O `DESCRIBE DETAIL` mostra a ficha física da tabela, numa linha: `format` (`delta`), `clusteringColumns` (`[dia]`), `numFiles` (quantos arquivos) e `sizeInBytes` (tamanho), entre outras.

Para mudar as chaves depois: `ALTER TABLE … CLUSTER BY (nova_coluna)`. Com `CLUSTER BY AUTO`, o Databricks escolhe as chaves sozinho a partir do histórico de consultas.

### E o particionamento (`PARTITIONED BY`)?

É o mecanismo antigo: uma subpasta para cada valor da coluna (uma pasta por dia, por exemplo). Funciona para colunas de **poucos valores** em tabelas **muito grandes** (mais de 1 TB, ou seja, mil gigabytes). Quando a coluna tem muitos valores, gera o problema dos **arquivos pequenos**: milhares de pastas, cada uma com arquivos minúsculos, e abrir cada arquivo tem um custo fixo. A recomendação atual da Databricks para tabelas novas é **liquid clustering**.

## OPTIMIZE, VACUUM e estatísticas

- `OPTIMIZE`: compacta arquivos pequenos em arquivos maiores (e aplica o clustering). Muitos arquivos pequenos deixam qualquer leitura lenta.
- `VACUUM`: apaga arquivos que não pertencem mais às versões recentes. Libera armazenamento e encerra o time travel para versões antigas (lição 6-2).
- `ANALYZE TABLE … COMPUTE STATISTICS FOR ALL COLUMNS`: calcula estatísticas (quantidade de linhas, valores distintos por coluna) para o otimizador escolher melhor os joins.

```sql
ANALYZE TABLE main.curso_sql.vendas_cluster COMPUTE STATISTICS FOR ALL COLUMNS
```

O comando não mostra dados: as estatísticas ficam guardadas para o otimizador usar.

Em contas com **predictive optimization** ligado (padrão em tabelas gerenciadas do Unity Catalog), o Databricks roda `OPTIMIZE`, `VACUUM` e `ANALYZE` sozinho, nos momentos que julgar úteis.

## Escrever consultas que facilitam a vida do otimizador

Filtre pela coluna **como ela está guardada**. Funções sobre a coluna no WHERE podem impedir o data skipping:

```sql
-- difícil de pular arquivos: a função é aplicada em cada linha
SELECT count(*) FROM main.curso_sql.vendas_cluster WHERE date_format(dia, 'yyyy-MM') = '2025-03'
```

```sql
-- fácil: intervalo direto na coluna do CLUSTER BY
SELECT count(*) FROM main.curso_sql.vendas_cluster WHERE dia >= DATE'2025-03-01' AND dia < DATE'2025-04-01'
```

Os dois dão o mesmo número (as vendas de março). A diferença está no caminho: as estatísticas guardam o mínimo e o máximo de `dia`, não de `date_format(dia, 'yyyy-MM')`. No primeiro, o Spark precisa calcular a função em cada linha de cada arquivo para saber se ela serve; no segundo, compara o intervalo direto com o mínimo e o máximo e pula os arquivos de fora. Numa tabela grande, o segundo lê muito menos.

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
