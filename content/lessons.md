# @lesson id=d1-fundamentos domain=1 title="Do zero: dados, tabelas, schemas e SQL"

Antes de falar de Databricks, vale construir a base. Tudo o que um engenheiro de dados faz gira em torno de uma ideia simples: **guardar fatos de forma organizada para que alguém consiga fazer perguntas sobre eles depois**. Esta lição explica essa base com calma, sem supor que você já programou. Se algo já for familiar, leia mesmo assim: os termos aqui vão aparecer em todas as outras lições.

## Como usar os exemplos

Ao longo do app, os trechos de código aparecem em caixas chamadas **células**. Cada célula tem o botão **Rodar**: ao tocar nele, o simulador executa o código e mostra o resultado logo abaixo. Rode cada exemplo e compare com a explicação. Errar ou mudar o código para ver o que acontece também é uma ótima forma de aprender.

## O que é um "dado"

Um dado é um **fato registrado**. "A Ana comprou 3 croissants às 9h12 na loja de Curitiba, pagou com cartão" é um fato. Sozinho ele vale pouco. Milhões deles, organizados, respondem perguntas como "qual loja vende mais croissant de manhã?" ou "clientes que pagam com cartão compram mais?".

O problema é que fatos chegam bagunçados: texto livre, planilhas diferentes, sistemas que escrevem datas de jeitos diferentes. O trabalho do engenheiro de dados é **pegar fatos bagunçados e transformá-los em tabelas confiáveis**.

## O que é uma tabela (de verdade)

Pense numa planilha, mas com regras rígidas. Uma tabela tem:

- **Colunas**: cada uma é um *atributo* do fato, com um **nome** e um **tipo**. Exemplo: `quantidade` do tipo inteiro.
- **Linhas** (ou *registros*): cada uma é **um fato**. Uma linha = uma venda.
- **Schema**: o "contrato" da tabela, ou seja, a lista de colunas com seus tipos. É ele que garante que a coluna `quantidade` nunca vai receber o texto "três".

A diferença para a planilha está nas regras. Numa planilha você pode escrever "três" no meio de uma coluna de números, misturar datas em formatos diferentes, deixar uma célula com um comentário. Numa tabela, o schema **proíbe** isso. Essa rigidez parece chata, mas é o que permite que 50 pessoas e 200 relatórios confiem no mesmo dado.

### Sua primeira consulta

Veja uma tabela real do simulador. Ela registra vendas de uma rede de padarias (cada linha é uma venda). O pedido abaixo está escrito em **SQL**, a linguagem usada para conversar com tabelas. Ela é quase inglês:

```sql
SELECT * FROM samples.padaria.vendas LIMIT 5
```

Leia em voz alta: "selecione tudo da tabela de vendas, limitado a 5 linhas".

- `SELECT`: "selecione". Diz **quais colunas** você quer ver.
- `*` (asterisco): atalho para "todas as colunas".
- `FROM`: "de". Diz **de qual tabela** os dados vêm.
- `samples.padaria.vendas`: o nome completo da tabela. Os pontos separam um endereço em três partes, como pasta, subpasta e arquivo: `samples` é o catálogo, `padaria` é o schema e `vendas` é a tabela. O fim desta lição detalha isso.
- `LIMIT 5`: mostra no máximo 5 linhas. Útil para espiar uma tabela grande sem trazer tudo.

O resultado é uma grade com 5 linhas e 9 colunas: `id_transacao`, `id_cliente`, `id_franquia`, `data_hora`, `produto`, `quantidade`, `preco_unitario`, `valor_total` e `forma_pagamento`.

> **Convenção:** as palavras de comando do SQL (`SELECT`, `FROM`...) costumam ser escritas em maiúsculas só para facilitar a leitura. O SQL não diferencia maiúsculas de minúsculas nos comandos: `select` também funciona.

### O schema da tabela

Agora veja o **schema** dela, isto é, o contrato. O comando `DESCRIBE TABLE` ("descreva a tabela") não mostra as linhas: mostra as colunas e os tipos.

```sql
DESCRIBE TABLE samples.padaria.vendas
```

O resultado tem uma linha por coluna da tabela. A primeira coluna do resultado (`col_name`) traz o nome, a segunda (`data_type`) traz o tipo e a terceira (`comment`) traz um comentário, aqui vazio.

Leia com atenção. `id_transacao` é `bigint` (inteiro grande), `data_hora` é `timestamp` (data e hora), `preco_unitario` é `double` (número com casas decimais), `produto` é `string` (texto). Cada tipo diz **o que pode entrar** e **o que dá para fazer** com a coluna: dá para somar `double`, dá para extrair o mês de um `timestamp`, mas não dá para somar texto.

### Os tipos que você mais vai usar

| Tipo | Guarda | Exemplo |
|---|---|---|
| `INT` / `BIGINT` | inteiros (BIGINT para valores enormes, como IDs, os identificadores) | `3`, `98213409` |
| `DOUBLE` | números com casas decimais (aproximados) | `4.75` |
| `DECIMAL(10,2)` | números decimais exatos, usados para dinheiro | `1999.90` |
| `STRING` | texto | `'Croissant'` |
| `DATE` | só a data | `2025-03-14` |
| `TIMESTAMP` | data e hora | `2025-03-14 09:12:00` |
| `BOOLEAN` | verdadeiro ou falso | `true` |
| `ARRAY`, `STRUCT`, `MAP` | dados aninhados (lista, objeto, dicionário) | `['a','b']` |

Como ler a tabela acima:

- Em SQL, **texto vai entre aspas simples**: `'Croissant'`. Sem aspas, o SQL acharia que `Croissant` é o nome de uma coluna.
- Números usam **ponto** como separador decimal (`4.75`), nunca vírgula. A vírgula tem outro papel no SQL: separar itens de uma lista.
- `DECIMAL(10,2)` quer dizer: até 10 dígitos no total, 2 deles depois do ponto.
- "Aninhado" quer dizer **um valor que guarda outros valores dentro**. `ARRAY` é uma lista (`['a','b']`). `STRUCT` é um pequeno registro com campos nomeados, como um endereço com rua e número. `MAP` é um conjunto de pares "chave → valor", como um dicionário. Eles aparecem em lições mais adiante.

> **Na prática:** `DOUBLE` guarda os números de forma **aproximada**, em binário, e alguns decimais não têm representação exata. Por isso 0.1 + 0.2 dá 0.30000000000000004. Para dinheiro, esse "quase" gera erros de centavos acumulados. Em sistemas financeiros, use `DECIMAL`.

### Nulo: quando falta o valor

Às vezes uma célula da tabela não tem valor: o cliente não informou o e-mail, o sistema não mandou a cidade. Esse "vazio" se chama **nulo** (`NULL`). Nulo não é zero nem texto vazio: é "valor desconhecido". Por isso ele tem regras próprias, que você vai ver nas lições de PySpark (`isNull`, `coalesce`). Quando um schema diz que uma coluna "aceita nulo" (*nullable*), quer dizer que ela pode ter células vazias.

## SQL: perguntando coisas às tabelas

**SQL** (*Structured Query Language*, linguagem estruturada de consulta) é a linguagem para fazer perguntas a tabelas. Cada pergunta se chama **consulta** (*query*). Você já viu `SELECT`, `FROM` e `LIMIT`. Agora vamos montar consultas mais úteis, **uma peça nova por vez**.

### Passo 1: escolher colunas

Em vez de `*`, você pode listar as colunas que quer, **separadas por vírgula**:

```sql
SELECT produto, quantidade
FROM samples.padaria.vendas
LIMIT 3
```

O resultado tem só as duas colunas pedidas, na ordem pedida, com 3 linhas. Quebrar a consulta em várias linhas não muda nada: é só para ler melhor.

### Passo 2: calcular uma coluna e dar nome a ela com `AS`

No `SELECT` você também pode fazer contas com as colunas. Os sinais são os da calculadora: `+`, `-`, `*` (vezes) e `/` (dividido). Repare que aqui o `*` significa multiplicação, porque está entre duas colunas; o `*` sozinho do `SELECT *` significa "todas as colunas".

```sql
SELECT produto,
       quantidade,
       preco_unitario,
       quantidade * preco_unitario AS total_calculado
FROM samples.padaria.vendas
LIMIT 3
```

- `quantidade * preco_unitario`: para **cada linha**, multiplica a quantidade pelo preço daquela venda.
- `AS total_calculado`: dá um **nome** (um *apelido*, ou *alias*) para a coluna calculada. Sem o `AS`, o nome da coluna seria a própria conta, `(quantidade * preco_unitario)`, feio e difícil de usar depois.

O resultado mostra 4 colunas. A última, `total_calculado`, bate com o `valor_total` que a tabela já guarda (por exemplo, 2 × 27.8 = 55.6).

### Passo 3: filtrar linhas com `WHERE`

`WHERE` ("onde") mantém só as linhas que satisfazem uma condição. As comparações são:

| Sinal | Significa |
|---|---|
| `=` | igual |
| `<>` ou `!=` | diferente |
| `>` / `>=` | maior / maior ou igual |
| `<` / `<=` | menor / menor ou igual |

Para juntar duas condições, use `AND` (as duas precisam ser verdadeiras) ou `OR` (basta uma).

```sql
-- vendas no pix com 5 ou mais unidades
SELECT produto, quantidade, forma_pagamento
FROM samples.padaria.vendas
WHERE forma_pagamento = 'pix' AND quantidade >= 5
LIMIT 5
```

A primeira linha, que começa com `--`, é um **comentário**: um recado para quem lê. O SQL ignora tudo o que vem depois de `--` até o fim da linha. Repare também que `'pix'` está entre aspas simples, porque é texto. O resultado mostra só vendas no pix com quantidade 5 ou 6.

### Passo 4: ordenar com `ORDER BY`

`ORDER BY` ("ordene por") ordena o resultado. O padrão é crescente (do menor para o maior), que também pode ser escrito `ASC`. Para decrescente, escreva `DESC` depois da coluna.

```sql
-- as 3 maiores vendas em valor
SELECT produto, valor_total
FROM samples.padaria.vendas
ORDER BY valor_total DESC
LIMIT 3
```

O resultado começa pelas vendas de maior `valor_total`. As três primeiras são de Torta de limão, com 348.0 cada.

### Passo 5: o que é uma função

Até aqui, cada linha do resultado correspondia a uma linha da tabela. Para perguntas como "quantas vendas existem?" ou "quanto faturamos?", você precisa de **funções**.

Uma **função** é um cálculo pronto que tem um nome. Você escreve o nome, abre parênteses e coloca dentro o que a função deve usar. Esse "o que usar" se chama **argumento**. Exemplo: em `sum(valor_total)`, `sum` é a função e `valor_total` é o argumento. Leia como "a soma de valor_total".

### Passo 6: contar com `count(*)`

```sql
SELECT count(*) AS total_de_vendas
FROM samples.padaria.vendas
```

`count(*)` conta **quantas linhas** existem. O `*` dentro dos parênteses quer dizer "conte linhas inteiras, não importa a coluna". O resultado é **uma única linha** com o número 400: a tabela tem 400 vendas.

Repare na mudança: a tabela tem 400 linhas, mas o resultado tem uma só. Funções que **resumem muitas linhas num único valor** se chamam **funções de agregação** (agregar = juntar). As principais:

| Função | O que devolve |
|---|---|
| `count(*)` | quantas linhas existem |
| `count(coluna)` | quantas linhas têm valor **não nulo** na coluna |
| `sum(coluna)` | a soma dos valores |
| `avg(coluna)` | a média (*average*) |
| `min(coluna)` / `max(coluna)` | o menor / o maior valor |

### Passo 7: somar, tirar média, mínimo e máximo

Você pode pedir várias agregações no mesmo `SELECT`, separadas por vírgula:

```sql
SELECT sum(valor_total) AS faturamento,
       avg(valor_total) AS ticket_medio,
       min(valor_total) AS menor_venda,
       max(valor_total) AS maior_venda
FROM samples.padaria.vendas
```

O resultado é uma linha com quatro números: a soma de todas as vendas, a média por venda (o *ticket médio*), a menor e a maior venda. A média sai com muitas casas decimais (80.71275). É aí que entra a próxima função.

### Passo 8: arredondar com `round`, uma função dentro da outra

`round(valor, casas)` arredonda um número. Ela recebe **dois argumentos**, separados por vírgula: o número e quantas casas decimais manter.

```sql
SELECT round(3.14159, 2) AS arredondado
```

O resultado é `3.14`. (Esta consulta nem tem `FROM`: ela só calcula um valor fixo.)

Agora o truque que mais confunde quem começa: **o argumento de uma função pode ser outra função**.

```sql
SELECT round(avg(valor_total), 2) AS ticket_medio
FROM samples.padaria.vendas
```

Leia **de dentro para fora**, como numa conta com parênteses na escola:

1. `avg(valor_total)` calcula a média: 80.71275.
2. `round(..., 2)` recebe esse resultado e arredonda para 2 casas: 80.71.

O mesmo vale para `round(sum(valor_total), 2)`: primeiro soma, depois arredonda a soma.

### Passo 9: agrupar com `GROUP BY`

Até agora a agregação resumia a tabela **inteira** numa linha. `GROUP BY` ("agrupe por") separa as linhas em **grupos** com o mesmo valor numa coluna e calcula a agregação **para cada grupo**.

```sql
SELECT forma_pagamento,
       count(*) AS vendas
FROM samples.padaria.vendas
GROUP BY forma_pagamento
```

Pense em separar um monte de notas fiscais em três pilhas, uma por forma de pagamento, e contar cada pilha. O resultado tem **uma linha por forma de pagamento**: cartao 129, dinheiro 135 e pix 136. A ordem das linhas pode variar de uma execução para outra: sem `ORDER BY`, o SQL não garante ordem nenhuma.

Regra importante: no `SELECT` de uma consulta com `GROUP BY`, toda coluna que **não** está dentro de uma função de agregação precisa estar no `GROUP BY`. Faz sentido: cada linha do resultado é um grupo, então só dá para mostrar o que é igual no grupo inteiro (a forma de pagamento) ou um resumo dele (a contagem).

### Passo 10: filtrar grupos com `HAVING`

O `WHERE` filtra **linhas** antes de agrupar. Para filtrar **grupos** pelo resultado da agregação, use `HAVING` ("tendo"):

```sql
-- produtos com mais de 35 vendas
SELECT produto,
       count(*) AS vendas
FROM samples.padaria.vendas
GROUP BY produto
HAVING count(*) > 35
```

O resultado mostra só os produtos cujo grupo tem mais de 35 vendas: Bolo de cenoura, Kombucha e Suco de laranja 1L. Não daria para escrever isso no `WHERE`, porque o `WHERE` olha uma venda de cada vez e ainda não sabe quantas vendas o produto tem.

### Juntando tudo: a ordem lógica

Uma consulta completa se **escreve** na ordem `SELECT`, `FROM`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`. Mas o banco a **executa** numa ordem lógica diferente, que vale decorar, porque explica muitos erros:

1. `FROM`: de qual tabela os dados vêm.
2. `WHERE`: quais linhas entram (filtra **antes** de agrupar).
3. `GROUP BY`: junta linhas em grupos.
4. `HAVING`: filtra **grupos** (depois de agrupar).
5. `SELECT`: quais colunas e cálculos aparecem.
6. `ORDER BY`: ordena o resultado.
7. `LIMIT`: corta o número de linhas.

Exemplo: "quanto cada produto faturou, considerando só vendas com 2 ou mais unidades, mostrando os que passaram de 100?" Cada peça já foi vista acima:

```sql
SELECT produto,                                  -- a coluna do grupo
       count(*)                   AS vendas,       -- quantas vendas no grupo
       round(sum(valor_total), 2) AS faturamento   -- soma do grupo, arredondada
FROM samples.padaria.vendas                      -- tabela de origem
WHERE quantidade >= 2                            -- só vendas com 2+ unidades
GROUP BY produto                                 -- um grupo por produto
HAVING sum(valor_total) > 100                    -- só grupos que faturaram mais de 100
ORDER BY faturamento DESC                        -- maior faturamento primeiro
```

Siga a ordem lógica: primeiro o `FROM` pega todas as vendas; o `WHERE` descarta as de 1 unidade; o `GROUP BY` cria um grupo por produto; o `HAVING` descarta grupos pequenos; o `SELECT` calcula as colunas e dá os nomes `vendas` e `faturamento`; o `ORDER BY` ordena.

O resultado tem **uma linha por produto**, com três colunas (`produto`, `vendas`, `faturamento`), começando pela Torta de limão, que é a que mais faturou. Os espaços extras para alinhar as colunas são só estética.

Dois detalhes que essa ordem explica:

- **Não dá para usar `faturamento` no `WHERE`**: quando o `WHERE` roda, essa coluna ainda não existe, porque o `SELECT` vem depois.
- **No `ORDER BY` dá**: ele roda depois do `SELECT`, quando o nome `faturamento` já existe. No `HAVING`, repetimos a conta `sum(valor_total)`, que é a forma que funciona em qualquer banco SQL.

## Chaves: como uma tabela "conversa" com outra

Repare que a tabela de vendas tem `id_cliente` e `id_franquia`, mas não tem o nome do cliente nem a cidade da loja. Isso é proposital. Os dados do cliente ficam em **outra** tabela, e a venda só guarda o identificador.

- **Chave primária**: a coluna que identifica uma linha de forma única. Em `clientes`, é `id_cliente`.
- **Chave estrangeira**: uma coluna que aponta para a chave de outra tabela. Em `vendas`, `id_cliente` aponta para o cliente.

Por que separar? Se o cliente muda de e-mail, você altera **uma** linha em `clientes`, e não as 300 vendas dele. Para juntar as informações de novo na hora da consulta, usa-se um **JOIN** ("junção"):

```sql
SELECT t.id_transacao, t.produto, t.quantidade, c.nome, c.cidade
FROM samples.padaria.vendas t
JOIN samples.padaria.clientes c ON t.id_cliente = c.id_cliente
LIMIT 5
```

O que cada parte faz:

- `FROM samples.padaria.vendas t`: a letra `t` depois do nome é um **apelido curto** para a tabela de vendas, para não repetir o nome inteiro. É o mesmo `AS` do Passo 2, só que para tabela; aqui o `AS` é opcional, e `vendas AS t` daria no mesmo.
- `JOIN samples.padaria.clientes c`: traz também a tabela de clientes, com o apelido `c`.
- `ON t.id_cliente = c.id_cliente`: a regra da junção. Leia como "junte cada venda com o cliente cujo `id_cliente` é igual ao da venda".
- `t.produto`, `c.nome`: o ponto aqui quer dizer "a coluna `produto` da tabela `t`", "a coluna `nome` da tabela `c`". Isso evita confusão quando as duas tabelas têm colunas com o mesmo nome, como `id_cliente`.

O resultado tem 5 vendas, cada uma ao lado do nome e da cidade do cliente que comprou.

E se uma venda tivesse um `id_cliente` que não existe em `clientes`? Com o `JOIN` simples, ela **some** do resultado: só ficam as linhas que encontram par nos dois lados. Esse é o tipo padrão, chamado `INNER JOIN`. Os outros tipos, que mantêm as linhas sem par, aparecem na lição de PySpark e nas lições de SQL adiante.

## Dois mundos: sistemas que operam e sistemas que analisam

Um **banco de dados** é um programa que guarda tabelas e responde consultas. Existem dois tipos, e entender a diferença explica por que o Databricks existe:

- **OLTP** (transacional): o banco do sistema da loja. Faz milhares de operações pequenas por segundo ("registre esta venda", "atualize o estoque deste item"). Exemplos: PostgreSQL, MySQL, SQL Server. É otimizado para mexer em **poucas linhas por vez**.
- **OLAP** (analítico): onde se fazem as perguntas grandes ("faturamento por mês nos últimos 5 anos"). Lê **milhões de linhas, mas poucas colunas**. É aqui que o Databricks atua.

Rodar relatórios pesados direto no banco OLTP deixaria o sistema da loja lento. Por isso os dados são **copiados** do OLTP para uma plataforma analítica. Esse transporte e essa organização são o trabalho do engenheiro de dados: a sigla clássica é **ETL** (*Extract, Transform, Load*: extrair, transformar, carregar), ou **ELT** quando você primeiro carrega o dado bruto e transforma depois, dentro da plataforma, que é o padrão no Databricks.

## Catálogo, schema e tabela: o endereço completo

Num ambiente real há milhares de tabelas. Para organizar, o Databricks usa um endereço de **três partes**, como pasta, subpasta e arquivo:

```text
catalogo.schema.tabela
samples.padaria.vendas
```

- **Catálogo** (`samples`): o nível mais alto. Empresas costumam ter um por ambiente (`dev`, `prod`) ou por área.
- **Schema** (`padaria`), também chamado de *database*: agrupa tabelas de um assunto.
- **Tabela** (`vendas`).

> **No Databricks de verdade:** este *dataset* (conjunto de dados) de exemplo se chama `samples.bakehouse` ("bakehouse" é padaria em inglês), com tabelas e colunas em inglês, como `sales_transactions` e `totalPrice`. Aqui os nomes foram traduzidos para facilitar o estudo; comandos, funções e termos da plataforma continuam em inglês, como na prova.

Atenção à palavra "schema": ela tem **dois sentidos**. Pode ser o *contrato de colunas* de uma tabela ou o *segundo nível do endereço*. O contexto diz qual é.

Para saber onde você "está", existem funções que não precisam de argumento. Elas são escritas com os parênteses vazios, `()`, porque continuam sendo funções:

```sql
SELECT current_catalog(), current_schema(), current_user()
```

O resultado é uma linha com o catálogo atual, o schema atual e o seu usuário (no Databricks, o e-mail com que você entrou). No simulador, o catálogo atual é `main` e o schema atual é `default`.

Se você não escrever o endereço completo, o Databricks usa o catálogo e o schema atuais. Em código de produção, **sempre** escreva o nome completo: evita gravar na tabela errada.

## Resumo

- Tabela = linhas (fatos) + colunas (atributos) + schema (contrato de tipos). Nulo = valor desconhecido.
- `SELECT` escolhe colunas, `FROM` diz a tabela, `WHERE` filtra linhas, `ORDER BY` ordena, `LIMIT` corta, `AS` dá nome.
- Funções de agregação (`count`, `sum`, `avg`, `min`, `max`) resumem muitas linhas; `GROUP BY` faz um resumo por grupo; `HAVING` filtra grupos; `round` arredonda; funções aninhadas se leem de dentro para fora.
- SQL tem ordem lógica: FROM, WHERE, GROUP BY, HAVING, SELECT, ORDER BY, LIMIT.
- Chaves ligam tabelas; o JOIN junta de volta na consulta.
- OLTP opera o negócio; OLAP analisa. O engenheiro de dados leva o dado de um para o outro.
- Endereço completo: `catalogo.schema.tabela`.

## Na vida real

A primeira tarefa de quem chega num time de dados quase sempre é **explorar**: `SELECT * ... LIMIT`, `DESCRIBE`, um `count(*)`, um `GROUP BY` para ver como os valores se distribuem. Essas poucas peças já respondem boa parte das perguntas do dia a dia.

> **Pegadinha de prova:** a prova assume que você domina SQL e o básico de PySpark. Ela não pergunta "o que é uma tabela", mas cobra, por exemplo, que `HAVING` filtra depois do agrupamento e que o *namespace* (o sistema de nomes) do Unity Catalog, o catálogo central do Databricks, tem três níveis: catálogo, schema e tabela.

# @lesson id=d1-python-basico domain=1 title="Python mínimo para PySpark"

No Databricks você também manipula tabelas em **Python**, uma linguagem de programação muito usada com dados. As próximas lições usam Python o tempo todo, então esta lição ensina **só o necessário** para ler e escrever esses códigos. Se você já programa em Python, passe rápido pelas seções e vá direto a "Python e DataFrames".

## Mostrar coisas na tela: `print`

```python
print("Olá, padaria!")
print(3 + 4)
```

`print(...)` mostra na tela o que estiver dentro dos parênteses. O resultado são duas linhas: `Olá, padaria!` e `7`.

- Texto em Python vai **entre aspas**, simples ou duplas (`"Olá"` ou `'Olá'`). Um texto se chama **string**.
- Números vão sem aspas. A casa decimal usa **ponto**: `9.5`.

## Comentários: `#`

Tudo o que vem depois de `#` numa linha é **comentário**: o Python ignora. Serve para explicar o código a quem lê. (Em SQL, o equivalente é `--`.)

## Variáveis: dar nome a um valor

```python
produto = "Croissant"   # um texto (string)
quantidade = 3          # um número inteiro
preco = 9.5             # um número com casas decimais
total = quantidade * preco

print(produto, total)
print(type(produto), type(quantidade), type(preco))
```

- Uma **variável** é um nome que guarda um valor, como uma etiqueta numa caixa. O sinal `=` quer dizer "guarde o valor da direita no nome da esquerda". Ele **não** é comparação.
- Depois de criada, a variável pode ser usada no lugar do valor: `quantidade * preco` vale `3 * 9.5`.
- `print(a, b)` mostra vários valores na mesma linha, separados por espaço.
- `type(...)` diz o **tipo** de um valor.

O resultado é `Croissant 28.5` e, na linha de baixo, `<class 'str'> <class 'int'> <class 'float'>`. Ignore o `<class '...'>` em volta: o que importa é o nome do tipo, `str` (texto), `int` (inteiro) e `float` (número com casas decimais).

Nas células de um notebook, as variáveis **continuam existindo** depois que a célula termina. Por isso algumas lições pedem "rode a célula de cima primeiro": ela cria as variáveis que as próximas usam.

## Comparações, verdadeiro e falso

```python
quantidade = 3
print(quantidade == 3)   # igual?
print(quantidade != 3)   # diferente?
print(quantidade >= 5)   # maior ou igual?
```

- Para **comparar**, Python usa `==` (dois sinais de igual). Um sinal só (`=`) é para guardar valor. Confundir os dois é um erro clássico.
- `!=` é "diferente"; `>`, `>=`, `<`, `<=` funcionam como na matemática.
- O resultado de uma comparação é `True` (verdadeiro) ou `False` (falso), com a primeira letra maiúscula. Esse tipo se chama **booleano**.

O resultado é `True`, `False` e `False`.

Python também tem um valor especial, `None`, que quer dizer "nada, sem valor". É o equivalente do **nulo** das tabelas.

## Listas, tuplas e dicionários

```python
formas = ["pix", "cartao", "dinheiro"]    # lista
print(formas[0])       # primeiro item
print(formas[:2])      # do começo até antes da posição 2
print(len(formas))     # quantos itens

par = ("Croissant", 9.5)                  # tupla
print(par[1])

loja = {"cidade": "Curitiba", "estado": "PR"}   # dicionário
print(loja["cidade"])
```

- **Lista**: vários valores em ordem, entre colchetes `[ ]` e separados por vírgula.
- `formas[0]`: pega o item na posição 0. Em Python, **a contagem começa em 0**: o primeiro item é `[0]`, o segundo é `[1]`.
- `formas[:2]`: uma **fatia**, do começo até antes da posição 2, ou seja, os dois primeiros itens.
- `len(...)`: o tamanho (*length*) da lista.
- **Tupla**: como uma lista, mas entre parênteses `( )` e sem poder ser alterada depois. Muito usada para pares de valores.
- **Dicionário**: pares **chave: valor** entre chaves `{ }`, como um verbete de dicionário (palavra: significado). Você busca o valor pela chave: `loja["cidade"]`.

O resultado: `pix`, `['pix', 'cartao']`, `3`, `9.5` e `Curitiba`. Repare que um texto sozinho aparece sem aspas (`pix`), mas uma lista aparece com colchetes e aspas em volta de cada texto: é o jeito do Python mostrar que aquilo é uma lista de strings.

## Funções e argumentos

Em Python, como em SQL, uma **função** é um cálculo pronto com nome, chamado com parênteses: `print(...)`, `len(...)`, `type(...)`, `round(...)`. O que vai dentro dos parênteses são os **argumentos**, separados por vírgula.

```python
print(round(3.14159, 2))           # função dentro de função: de dentro para fora
print("a", "b", "c", sep=" - ")    # argumento com nome
```

- `round(3.14159, 2)`: arredonda para 2 casas, dando `3.14`. O resultado vai direto para o `print`.
- `sep=" - "`: alguns argumentos são passados **pelo nome**, no formato `nome=valor`. Aqui, `sep` diz o que colocar entre os valores. Você vai ver muito isso, como `header=True` ou `truncate=False`.

O resultado: `3.14` e `a - b - c`.

Você também pode **criar** funções com `def` (de *define*, "definir"):

```python
def dobro(numero):
    return numero * 2

print(dobro(21))
```

- `def dobro(numero):` cria uma função chamada `dobro`. `numero` é o nome que o valor recebido vai ter **dentro** da função (chama-se *parâmetro*). Os dois-pontos `:` no fim avisam que o corpo da função vem a seguir.
- O corpo fica **recuado** (com espaços no começo da linha). É o recuo que diz ao Python o que faz parte da função.
- `return` diz o que a função devolve.
- `dobro(21)`: chama a função; dentro dela, `numero` vale 21.

O resultado é `42`. Nas lições de certificação você vai mais usar funções prontas do que criar as suas.

## Objetos e métodos: o ponto

Em Python, muitos valores são **objetos**: além do valor, eles trazem ações próprias, chamadas **métodos**. Um método é chamado com **ponto**: `objeto.metodo(argumentos)`.

```python
texto = "Croissant"
print(texto.upper())              # versão em maiúsculas
print(texto.startswith("Cro"))    # começa com "Cro"?
print(texto.lower().startswith("cro"))   # métodos encadeados
```

- `texto.upper()`: o método `upper` do texto devolve o texto em maiúsculas, `CROISSANT`.
- `texto.startswith("Cro")`: pergunta se o texto começa com "Cro" e devolve `True`.
- `texto.lower().startswith("cro")`: **encadeamento**. Primeiro `lower()` devolve `"croissant"`; depois `startswith` é chamado sobre esse novo texto. Lê-se da esquerda para a direita.

Alguns nomes depois do ponto **não** levam parênteses: são **propriedades**, valores que o objeto já tem guardados, e não ações. Você vai ver isso em `spark.version` e `df.columns`.

O ponto também separa partes de um nome maior, como em `pyspark.sql.functions` (o módulo `functions` dentro de `pyspark.sql`), do mesmo jeito que em `samples.padaria.vendas`.

## `import`: trazer ferramentas prontas

Python vem com o básico. Ferramentas extras ficam em **módulos** (pacotes de funções) que você precisa **importar** antes de usar:

```python
from pyspark.sql import functions as F
```

Leia como: "do pacote `pyspark.sql`, traga o módulo `functions` e chame-o de `F`". O `as F` cria um apelido curto, que é a convenção usada no mundo todo. Daqui em diante, `F.sum`, `F.col`, `F.round` etc. são funções desse módulo.

Essa célula não mostra nada: ela só prepara o terreno. Se o nome do módulo estivesse errado, apareceria uma mensagem de erro.

## f-string: montar textos com valores

```python
produto = "Croissant"
preco = 9.5
print(f"{produto} custa {preco} reais")
```

Um texto com `f` antes das aspas é uma **f-string**: o que estiver entre `{ }` é trocado pelo valor da variável. O resultado é `Croissant custa 9.5 reais`.

## Python e DataFrames: a mesma ideia em código

Agora sim, PySpark. **PySpark** é o jeito de usar o Spark, o motor de processamento do Databricks, a partir do Python. A estrutura central é o **DataFrame**: uma tabela (linhas, colunas e schema) que você manipula com **métodos** em vez de escrever SQL.

`spark` é a **SparkSession**, a porta de entrada para tudo: ler tabelas, rodar SQL, criar DataFrames. Ela já vem pronta em todo notebook do Databricks, como uma variável que você não precisou criar.

Vamos refazer, passo a passo, a pergunta da lição anterior: "quanto cada produto faturou, considerando só vendas com 2 ou mais unidades, mostrando os que passaram de 100?"

**Passo 1: ler a tabela e olhar.**

```python
vendas = spark.table("samples.padaria.vendas")   # guarda a tabela na variável vendas
display(vendas.limit(3))                         # mostra 3 linhas
```

- `spark.table(...)` recebe o nome da tabela (um texto, por isso entre aspas) e devolve um DataFrame.
- `vendas.limit(3)`: o método `limit` fica só com as 3 primeiras linhas, como o `LIMIT 3` do SQL.
- `display(...)`: função que o Databricks oferece nos notebooks (não faz parte do Python puro). Mostra o DataFrame como uma grade, igual ao resultado de um `SELECT`.

O resultado são 3 vendas com as 9 colunas.

**Passo 2: filtrar, agrupar e contar.**

```python
from pyspark.sql import functions as F

vendas = spark.table("samples.padaria.vendas")
grupos = (vendas
    .filter(F.col("quantidade") >= 2)            # WHERE quantidade >= 2
    .groupBy("produto")                          # GROUP BY produto
    .agg(F.count("*").alias("vendas")))          # count(*) AS vendas
display(grupos)
```

- Os **parênteses de fora**, `( ... )`, deixam o Python aceitar o código quebrado em várias linhas. Cada linha começa com `.` porque é um método chamado sobre o resultado da linha de cima (encadeamento).
- `F.col("quantidade")`: aponta para a coluna `quantidade`, para poder compará-la com `>=`. Escrever `"quantidade" >= 2` compararia o **texto** "quantidade" com o número 2, e não a coluna; `F.col` diz "isto é uma coluna".
- Já em `.groupBy("produto")` o nome entre aspas basta. Regra prática: onde o Spark só precisa saber **qual coluna** usar (`groupBy`, `select`, `orderBy`, `F.sum`...), o nome como texto basta; para **fazer conta ou comparar** com a coluna, use `F.col`.
- `.filter(...)`: o `WHERE`.
- `.groupBy("produto")`: o `GROUP BY`.
- `.agg(...)`: "agregue", ou seja, calcule os resumos de cada grupo. Dentro dele, `F.count("*")` é o `count(*)` (em Python o `*` vai entre aspas, como texto, porque sozinho ele seria o sinal de multiplicação), e `.alias("vendas")` é o `AS vendas`.

O resultado tem uma linha por produto, com a coluna `vendas`.

**Passo 3: a consulta completa.**

```python
from pyspark.sql import functions as F

vendas = spark.table("samples.padaria.vendas")

resultado = (vendas
    .filter(F.col("quantidade") >= 2)                    # WHERE
    .groupBy("produto")                                  # GROUP BY
    .agg(F.count("*").alias("vendas"),
         F.round(F.sum("valor_total"), 2).alias("faturamento"))
    .filter(F.col("faturamento") > 100)                  # HAVING
    .orderBy(F.desc("faturamento")))                     # ORDER BY

resultado.printSchema()
display(resultado)
```

O que mudou em relação ao passo 2:

- `.agg(...)` agora recebe **duas** agregações, separadas por vírgula.
- `F.round(F.sum("valor_total"), 2)`: o mesmo `round(sum(valor_total), 2)` do SQL, lido de dentro para fora: soma, depois arredonda.
- O segundo `.filter(...)` vem **depois** do `.agg(...)`, então ele filtra grupos: é o `HAVING`. Aqui dá para usar o nome `faturamento`, porque ele já foi criado na linha de cima.
- `.orderBy(F.desc("faturamento"))`: ordena de forma decrescente (`desc`), como o `ORDER BY faturamento DESC`.
- `resultado.printSchema()`: mostra o schema do resultado em forma de árvore.

O resultado tem duas partes. Primeiro, o schema:

```text
root
 |-- produto: string (nullable = true)
 |-- vendas: long (nullable = true)
 |-- faturamento: double (nullable = true)
```

`root` (raiz) é o topo da árvore, e cada `|--` é uma coluna com seu tipo. `long` é o mesmo que `bigint`, e `nullable = true` quer dizer "aceita nulo". Depois vem a mesma grade do SQL da lição anterior, começando pela Torta de limão.

SQL e PySpark produzem **exatamente o mesmo plano de execução**, isto é, o Spark transforma os dois na mesma sequência de passos internos. Não existe "o mais rápido": escolha o que deixa o código mais claro. No mercado, é comum usar SQL para transformações simples e Python quando há lógica (repetições, funções próprias, testes automatizados, leitura de dados de outros sistemas pela internet).

## Resumo

- `print` mostra valores; `#` é comentário; texto (string) vai entre aspas; decimal usa ponto.
- `=` guarda um valor numa variável; `==` compara; comparações dão `True` ou `False`; `None` é "sem valor".
- Lista `[ ]` (posição começa em 0), tupla `( )`, dicionário `{chave: valor}`.
- Função: `nome(argumentos)`, às vezes com argumentos nomeados (`nome=valor`). Método: `objeto.metodo()`. Propriedade: `objeto.nome`, sem parênteses.
- `from pyspark.sql import functions as F` traz as funções do Spark com o apelido `F`.
- DataFrame é a tabela em Python; SQL e PySpark geram o mesmo plano.

## Na vida real

Ninguém decora todos os métodos. No trabalho, você reconhece a estrutura (variável, método encadeado, argumento nomeado) e consulta a documentação para o detalhe. É essa leitura que esta lição treina.

> **Pegadinha:** em Python, `=` guarda e `==` compara. E a contagem de posições começa em 0: `lista[0]` é o primeiro item, não o segundo.

# @lesson id=d1-spark domain=1 title="Como o Spark funciona por dentro"

O Databricks foi criado pelos autores do **Apache Spark**. Entender como o Spark trabalha explica por que algumas consultas voam e outras travam, e isso é o que separa quem "escreve código que roda" de quem é contratado como engenheiro de dados.

## O problema: dado demais para um computador

Um notebook pessoal tem uns 16 GB de memória (a área de trabalho rápida do computador, onde ficam os dados em uso). Uma tabela de vendas de uma rede varejista pode ter 5 TB, ou seja, uns 5.000 GB. Não cabe. A solução do Spark é **dividir o trabalho entre muitas máquinas**, que juntas formam um **cluster** (agrupamento de computadores que trabalham como um só).

Analogia: você precisa contar 10 milhões de votos. Sozinho, levaria semanas. Com 100 pessoas, você divide as urnas, cada uma conta as suas, e no fim alguém soma os resultados parciais. O Spark faz exatamente isso.

## Driver e executors

- **Driver**: o "coordenador". É onde seu código Python roda. Ele não processa os dados pesados: ele **planeja** o trabalho e distribui tarefas.
- **Executors**: os "contadores". Ficam nas máquinas *worker* (trabalhadoras) do cluster e processam os pedaços de dados em paralelo, isto é, ao mesmo tempo.

```text
          seu notebook
               │
           [ DRIVER ]  planeja, divide em tarefas, junta resultados
          /    │     \
   [EXECUTOR][EXECUTOR][EXECUTOR]  processam partições em paralelo
```

## Partições: os pedaços dos dados

O Spark divide um DataFrame em **partições**, pedaços de linhas. Cada partição é processada por uma **tarefa** (*task*) num executor. Mais partições = mais paralelismo, até o limite de **núcleos** disponíveis (cada núcleo do processador executa uma tarefa por vez).

```python
vendas = spark.table("samples.padaria.vendas")
print("linhas:", vendas.count())                       # quantas linhas
print("partições:", vendas.rdd.getNumPartitions())     # em quantos pedaços

redistribuido = vendas.repartition(8)                  # redivide em 8 pedaços
print("depois do repartition:", redistribuido.rdd.getNumPartitions())
```

O que cada parte faz:

- `vendas.count()`: conta as linhas do DataFrame.
- `vendas.rdd.getNumPartitions()`: `rdd` é a estrutura de baixo nível que existe por trás de todo DataFrame; o método `getNumPartitions()` dela diz em quantas partições os dados estão. Você raramente vai usar `rdd` para outra coisa.
- `vendas.repartition(8)`: devolve um **novo** DataFrame com os mesmos dados, redivididos em 8 partições.

O resultado no simulador: 400 linhas, 4 partições, e 8 depois do `repartition`. Num cluster real, o número inicial depende do tamanho e da quantidade de arquivos da tabela.

## Lazy evaluation: o Spark só trabalha quando precisa

Esta é a ideia mais importante da lição. *Lazy* quer dizer "preguiçoso". Quando você escreve um `filter` ou um `select`, o Spark **não executa nada**. Ele só anota o que você quer, como quem anota uma receita antes de ir para a cozinha. Existem dois tipos de operação:

- **Transformações** (*lazy*): descrevem um novo DataFrame. `select`, `filter`, `withColumn`, `groupBy`, `join`, `orderBy`. Retornam na hora, sem processar dados.
- **Ações**: pedem um resultado concreto e **disparam** o processamento. `count()`, `show()`, `display()`, `collect()`, `write...`.

Você ainda não conhece todos esses comandos: cada um é apresentado nas lições "comando a comando" logo adiante. Por enquanto, basta saber em qual dos dois grupos cada um cai.

Por que isso é bom? Porque, ao ver o pedido inteiro, o Spark consegue **otimizar**. Se você filtra depois de ler, ele empurra o filtro para dentro da leitura e lê menos dados. Esse otimizador se chama **Catalyst**.

```python
from pyspark.sql import functions as F

# Nada é processado aqui: só se monta o plano
caros = (spark.table("samples.padaria.vendas")
         .filter(F.col("preco_unitario") > 20)       # só preço acima de 20
         .select("produto", "preco_unitario"))       # só estas duas colunas

# explain() mostra o plano que o Spark montou
caros.explain()

# Agora sim: count() é uma ação e dispara o trabalho
print(caros.count())
```

O resultado tem duas partes. Primeiro, o **plano físico** (*Physical Plan*), a lista de passos que o Spark vai executar. No simulador ele aparece assim (no Databricks real, com mais detalhes):

```text
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- Project [produto, preco_unitario]
   +- Filter (preco_unitario > 20)
      +- FileScan parquet samples.padaria.vendas
```

Depois vem o número 199: a quantidade de vendas com preço unitário acima de 20.

Como ler o plano:

- Cada `+-` é um passo. Quanto mais recuado, mais cedo ele acontece, por isso o plano se lê **de baixo para cima**: primeiro `FileScan` (lê os arquivos da tabela, gravados no formato de arquivo `parquet`), depois `Filter` (filtra), depois `Project` (escolhe colunas).
- `AdaptiveSparkPlan` indica que o Spark pode ajustar o plano durante a execução; `isFinalPlan=false` diz que o plano ainda pode mudar. Por enquanto, pode ignorar essa linha.

## Shuffle: a operação cara

Algumas transformações precisam que linhas com a mesma chave fiquem **na mesma máquina**. Para somar o faturamento por produto, todas as vendas de "Croissant" precisam se encontrar. Se estão espalhadas, o Spark **move dados pela rede** (a conexão entre as máquinas) de um executor para outro. Isso se chama **shuffle** (embaralhamento) e é a parte mais cara de quase todo job (trabalho que o Spark executa).

- **Narrow** (estreita, sem shuffle): `filter`, `select`, `withColumn`. Cada partição se resolve sozinha.
- **Wide** (larga, com shuffle): `groupBy`, `join` (na maioria dos casos), `orderBy`, `distinct`, `repartition`.

```python
por_produto = spark.table("samples.padaria.vendas").groupBy("produto").count()
por_produto.explain()
```

Este código descreve a contagem de vendas de cada produto (o mesmo que `GROUP BY produto` com `count(*)`) e mostra o plano, sem executar a contagem. Atenção: este `.count()`, logo depois de `groupBy`, **não** é a ação `count()` vista acima. Ele é uma transformação que descreve um novo DataFrame, com uma linha por produto e uma coluna `count`. A lição de agrupamento volta a esse ponto.

O plano que aparece no simulador (no Databricks real ele traz mais detalhes):

```text
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- HashAggregate(keys=[produto], functions=[count])
   +- Exchange hashpartitioning(..., 200), ENSURE_REQUIREMENTS, [plan_id=1]
      +- HashAggregate(partial, keys=[produto], functions=[count])
         +- FileScan parquet samples.padaria.vendas
```

No plano, `keys=[produto]` é a coluna do agrupamento e `functions=[count]` é a agregação. O que vem depois do `200` (`ENSURE_REQUIREMENTS`, `plan_id`) é detalhe interno e pode ser ignorado.

`Exchange hashpartitioning` **é o shuffle**: as linhas são redistribuídas pelo valor de `produto`. *Hash* é uma conta que transforma o valor num número; linhas com o mesmo produto dão o mesmo número e por isso vão para a mesma partição. O `200` é o número de partições criadas depois do shuffle, que é o padrão do Spark (configuração `spark.sql.shuffle.partitions`).

Repare também nos dois `HashAggregate`. O de baixo, marcado `partial`, conta parcialmente em cada partição antes de mover os dados (como os contadores de votos que somam a própria urna antes de entregar ao coordenador). O de cima junta as contagens parciais. Assim o Spark move bem menos dados.

## Jobs, stages e tasks

Quando uma ação roda, o Spark cria um **job**. O job é dividido em **stages** (etapas) a cada shuffle, e cada stage em **tasks** (uma por partição). Você verá isso na **Spark UI**, a tela de acompanhamento do Spark (no Laboratório, em "Spark UI").

- 1 ação → 1 ou mais jobs.
- Cada shuffle → fronteira entre stages.
- Cada partição → 1 task.

## Por que isso importa no trabalho

- Um `collect()` (ação que traz **todas** as linhas para o Python) numa tabela de 1 bilhão de linhas tenta trazer tudo para o **driver**, estoura a memória dele e derruba o trabalho com erro de memória (*out of memory*). Use `display()`, `limit()` ou grave em tabela.
- Um job lento quase sempre é culpa de shuffle grande ou de uma partição muito maior que as outras (*skew*, desequilíbrio). Você aprende a diagnosticar isso mais adiante, no domínio 6 (monitoramento e otimização).
- Escrever um `filter` cedo ou tarde dá no mesmo: o Catalyst reorganiza. Mas uma **UDF** Python (*user-defined function*, função escrita por você em Python e aplicada linha a linha) no meio do caminho atrapalha a otimização, porque o Catalyst não enxerga o que acontece dentro dela.

## Na vida real

Quando alguém diz "o job está lento", as primeiras perguntas são: quantos shuffles ele faz e se alguma partição ficou gigante. A Spark UI responde as duas.

> **Pegadinha de prova:** saiba classificar operações em transformação ou ação, e saiba que `groupBy`, `join` e `orderBy` causam shuffle. "Por que meu código não deu erro, mas só falhou no `count()`?" Porque a transformação só roda na ação.

# @lesson id=d1-cmd1 domain=1 title="PySpark comando a comando 1: ler, olhar e escolher colunas"

Esta é a primeira de três lições que apresentam os comandos do PySpark **um de cada vez**. Para cada comando você vai ver:

- **Para que serve**: o problema que ele resolve.
- **Como funciona**: o que o Spark faz por dentro.
- **Em SQL**: o equivalente, quando existe, para você ligar ao que já conhece.
- **Exemplo isolado**: só aquele comando, para rodar e observar.

No fim de cada lição, os comandos são **combinados** num código maior, do jeito que aparecem no trabalho. Todos os exemplos usam a tabela de vendas da padaria (`samples.padaria.vendas`): cada linha é uma venda.

Antes de começar, duas ideias das lições anteriores que explicam quase tudo:

1. Um **DataFrame** é uma tabela distribuída: linhas, colunas e schema, espalhados em partições por várias máquinas.
2. Comandos são **transformações** (só descrevem um novo DataFrame, sem processar nada) ou **ações** (disparam o processamento e devolvem um resultado). Em cada comando abaixo, você verá qual é o caso.

Nos títulos, `df` é só um nome genérico para "um DataFrame qualquer". Nos exemplos, o DataFrame costuma se chamar `vendas`.

## spark: a porta de entrada

### `spark`

**Para que serve:** é a **SparkSession**, o objeto que dá acesso a tudo: ler tabelas e arquivos, rodar SQL, criar DataFrames e configurar a sessão.

**Como funciona:** no Databricks ela já vem criada em todo notebook, com o nome `spark`. Fora do Databricks, você mesmo a criaria com `SparkSession.builder.getOrCreate()` ("crie uma sessão, ou pegue a que já existe"); no Databricks isso não é necessário.

```python
print(spark.version)                     # propriedade: sem parênteses
print(spark.catalog.currentCatalog())    # método: com parênteses
```

- `spark.version` é uma **propriedade** (um valor guardado): a versão do Spark.
- `spark.catalog` dá acesso ao catálogo; `.currentCatalog()` é um **método** que pergunta qual é o catálogo atual, como o `current_catalog()` do SQL.

O resultado no simulador: `3.5.2` e `main`.

## Ler dados

### `spark.table("nome")`

**Para que serve:** ler uma **tabela do catálogo** como DataFrame.

**Como funciona:** consulta o Unity Catalog (o catálogo central do Databricks, que guarda o endereço e o schema de cada tabela; ele é detalhado na lição sobre Lakehouse, logo depois desta série) para descobrir onde a tabela está e qual o schema, e devolve um DataFrame que **ainda não leu nenhum dado** (é lazy). A leitura só acontece quando uma ação pedir.

**Em SQL:** `SELECT * FROM nome`.

```python
vendas = spark.table("samples.padaria.vendas")
print(type(vendas))
```

Repare que nenhuma linha foi mostrada: `vendas` é só a "receita" de uma tabela. O `type` confirma que é um DataFrame. No simulador aparece `<class 'dbx_df.DataFrame'>`; no Databricks real, o nome da classe é o do PySpark, como `pyspark.sql.dataframe.DataFrame`.

### `spark.read`

**Para que serve:** ler **arquivos** que ainda não são tabela. Os formatos mais comuns:

- **CSV**: texto com valores separados por vírgula, como uma planilha exportada.
- **JSON**: texto com pares `"chave": valor` entre chaves, muito usado por sistemas que trocam dados pela internet (as APIs).
- **Parquet**: formato binário otimizado para análise, que guarda os dados **coluna por coluna**.

**Como funciona:** devolve um *leitor* que você configura com `.format()`, `.option()` e `.schema()` e finaliza com `.load(caminho)`, ou usa um atalho como `.csv(caminho)` e `.json(caminho)`. O **caminho** é o endereço do arquivo ou da pasta. Caminhos que começam com `/Volumes/` apontam para um **Volume**, uma área de arquivos controlada pelo Unity Catalog, e seguem o padrão `/Volumes/catalogo/schema/volume/pasta`. No exemplo abaixo, `main` é o catálogo, `default` o schema, `raw` o volume e `clientes` a pasta com os arquivos.

A forma longa e o atalho fazem a mesma coisa. O bloco abaixo é só para comparar (não é para rodar):

```python norun
# forma longa: escolhe o formato, configura opções, carrega
spark.read.format("csv").option("header", True).load("/Volumes/main/default/raw/clientes")
# atalho equivalente
spark.read.csv("/Volumes/main/default/raw/clientes", header=True)
```

**Em SQL:** `SELECT * FROM read_files('caminho')`.

```python
clientes = spark.read.csv("/Volumes/main/default/raw/clientes", header=True, inferSchema=True)
print(clientes.columns)
```

- `header=True`: a primeira linha do arquivo é o **cabeçalho**, com os nomes das colunas.
- `inferSchema=True`: o Spark examina os valores para **adivinhar os tipos** (inteiro, texto...). Sem isso, todas as colunas viriam como texto.
- `clientes.columns`: a lista com os nomes das colunas (explicada mais abaixo).

O resultado é a lista de colunas do arquivo: `id_cliente`, `nome`, `email`, `cidade`, `uf`, `data_cadastro` e `segmento`. Repare que é um arquivo bruto, diferente da tabela `samples.padaria.clientes`.

### `spark.sql("consulta")`

**Para que serve:** rodar SQL e receber o resultado como DataFrame, para continuar em Python.

**Como funciona:** a consulta vai **dentro das aspas**, como texto, e o Spark a executa. O SQL vira o mesmo plano que o PySpark geraria. Não há diferença de desempenho.

```python
por_pagamento = spark.sql("SELECT forma_pagamento, count(*) AS vendas FROM samples.padaria.vendas GROUP BY forma_pagamento")
display(por_pagamento)
```

É a consulta de contagem por forma de pagamento da lição de SQL. O resultado tem 3 linhas: cartao 129, dinheiro 135 e pix 136.

## Olhar os dados

### `display(df)` e `df.show()`

**Para que serve:** ver as linhas.

**Como funciona:** são **ações**: disparam o processamento e trazem algumas linhas para o driver. `display` é do Databricks e mostra uma tabela interativa (até 1.000 linhas por padrão). `show(n)` é do Spark puro e imprime texto (20 linhas por padrão).

```python
vendas = spark.table("samples.padaria.vendas")
vendas.show(3)
```

O resultado é uma tabela desenhada com caracteres de texto (`+`, `-`, `|`), com o cabeçalho e as 3 primeiras vendas.

Textos longos são cortados na exibição. `show(3, truncate=False)` não corta: `truncate` ("cortar") é um argumento nomeado, e `False` desliga o corte.

### `df.printSchema()`

**Para que serve:** ver o **contrato** do DataFrame: nomes, tipos e se aceitam nulo.

**Como funciona:** só lê **metadados** (dados sobre os dados, como nomes e tipos), sem processar as linhas. É o primeiro comando a rodar depois de ler algo novo.

**Em SQL:** `DESCRIBE nome`.

```python
spark.table("samples.padaria.vendas").printSchema()
```

O resultado é uma árvore que começa em `root` (raiz), com uma linha por coluna, por exemplo `|-- quantidade: integer (nullable = true)`. `nullable = true` quer dizer "aceita nulo". Os nomes de tipo aparecem no estilo do Python: `long` é o mesmo que `bigint` e `integer` é o mesmo que `int` do SQL.

### `df.columns` e `df.dtypes`

**Para que serve:** obter a lista de colunas (e tipos) **como lista Python**, para usar no código.

**Como funciona:** são propriedades, sem parênteses. Não processam dados.

```python
vendas = spark.table("samples.padaria.vendas")
print(vendas.columns)        # lista de nomes
print(vendas.dtypes[:3])     # pares (nome, tipo) das 3 primeiras colunas
```

O resultado: primeiro a lista com os 9 nomes de coluna; depois uma lista de **tuplas** `(nome, tipo)`, cortada nos 3 primeiros itens pela fatia `[:3]`: `('id_transacao', 'bigint')`, `('id_cliente', 'int')` e `('id_franquia', 'int')`.

Uso prático: escolher colunas pelo nome. O código abaixo monta uma lista só com as colunas cujo nome começa com `id_`:

```python
vendas = spark.table("samples.padaria.vendas")
colunas_id = [c for c in vendas.columns if c.startswith("id_")]
print(colunas_id)
```

Leia `[c for c in vendas.columns if c.startswith("id_")]` assim: "para cada nome `c` da lista de colunas, guarde `c` se ele começar com `id_`". Essa forma compacta de montar listas se chama *list comprehension*. O resultado é `['id_transacao', 'id_cliente', 'id_franquia']`.

### `df.count()`

**Para que serve:** contar as linhas.

**Como funciona:** é uma **ação**. Em tabelas Delta (o formato de tabela padrão do Databricks, apresentado na lição sobre Lakehouse, logo depois desta série), o Spark muitas vezes responde só com as estatísticas guardadas no *log* da tabela (o registro de alterações que o Delta mantém ao lado dos dados), sem ler os arquivos de dados.

**Em SQL:** `SELECT count(*) FROM nome`.

```python
print(spark.table("samples.padaria.vendas").count())
```

O resultado é `400`.

### `df.limit(n)`

**Para que serve:** ficar só com as primeiras `n` linhas.

**Como funciona:** é uma **transformação** (devolve outro DataFrame). Útil para testar um código pesado num pedaço pequeno.

**Em SQL:** `LIMIT n`.

```python
display(spark.table("samples.padaria.vendas").limit(2))
```

O resultado é uma grade com 2 vendas. Aqui, quem dispara o trabalho é o `display`, que é ação.

### `df.first()`, `df.take(n)` e `df.collect()`

**Para que serve:** trazer linhas **para o Python**, como objetos `Row` (linha), para usar valores no código.

**Como funciona:** são ações que copiam os dados para a memória do **driver**. `first()` traz uma linha, `take(n)` traz uma lista com `n` linhas, `collect()` traz uma lista com **todas**. Por isso, `collect()` em tabela grande derruba o driver.

```python
vendas = spark.table("samples.padaria.vendas")
primeira = vendas.first()
print(primeira)
print("Produto da primeira venda:", primeira["produto"])
```

O resultado: primeiro a linha inteira, no formato `Row(id_transacao=1, id_cliente=42, ..., produto='Queijo minas', ...)`; depois `Produto da primeira venda: Queijo minas`. Repare que um `Row` funciona como um dicionário: `primeira["produto"]` pega o valor pelo nome da coluna.

Na linha inteira, a data aparece como `data_hora=datetime.datetime(2025, 3, 9, 9, 0)`. É o jeito do Python mostrar data e hora: ano, mês, dia, hora e minuto, ou seja, 9 de março de 2025, 9h00.

### `df.describe()`

**Para que serve:** estatísticas rápidas para explorar colunas numéricas.

**Como funciona:** é uma transformação que devolve um pequeno DataFrame de estatísticas; o `display` dispara o cálculo.

```python
display(spark.table("samples.padaria.vendas").select("quantidade", "valor_total").describe())
```

O resultado tem 5 linhas, uma por estatística. A primeira coluna, `summary` ("resumo"), diz qual é a estatística, e há uma coluna para cada coluna escolhida:

- `count`: quantos valores não nulos (400).
- `mean`: a média.
- `stddev`: o **desvio padrão**, que mede o quanto os valores se espalham em torno da média.
- `min` e `max`: o menor e o maior valor.

## Escolher colunas

### `df.select(...)`

**Para que serve:** escolher **quais colunas** ficam, em que ordem, e calcular colunas novas no caminho.

**Como funciona:** transformação. Recebe nomes de coluna como texto (`"produto"`) ou expressões de coluna, que você aprende logo abaixo com `F.col`. Escolher só o que precisa reduz os dados lidos: como Parquet e Delta guardam cada coluna separada, as colunas não selecionadas nem saem do disco.

**Em SQL:** a lista do `SELECT`.

```python
vendas = spark.table("samples.padaria.vendas")
display(vendas.select("produto", "quantidade", "valor_total").limit(3))
```

O resultado são 3 linhas com só as 3 colunas pedidas.

### `F.col("nome")`

**Para que serve:** referir-se a uma coluna **como objeto**, para fazer contas e comparações com ela.

**Como funciona:** `F` é o módulo `pyspark.sql.functions`, importado por convenção como `from pyspark.sql import functions as F` (veja a lição de Python). `F.col("quantidade") * 2` não calcula nada na hora: descreve uma expressão que o Spark vai aplicar em cada linha. Sem o `F.col`, `"quantidade" * 2` seria só um texto multiplicado, e não uma conta com a coluna.

```python
from pyspark.sql import functions as F

vendas = spark.table("samples.padaria.vendas")
display(vendas.select("produto", F.col("quantidade") * 10).limit(3))
```

O resultado tem 2 colunas: o produto e a quantidade multiplicada por 10. Repare no nome feio da coluna calculada: `(quantidade * 10)`. Para isso existe o próximo comando.

### `.alias("nome")`

**Para que serve:** dar nome a uma coluna calculada.

**Como funciona:** é um método da expressão de coluna. Por isso a conta fica entre parênteses antes do ponto: `(F.col("quantidade") * 10).alias(...)` dá o nome ao resultado da conta inteira.

**Em SQL:** `AS nome`.

```python
from pyspark.sql import functions as F

vendas = spark.table("samples.padaria.vendas")
display(vendas.select("produto", (F.col("quantidade") * 10).alias("qtd_vezes_10")).limit(3))
```

O resultado é o mesmo do exemplo anterior, mas a segunda coluna agora se chama `qtd_vezes_10`.

### `F.lit(valor)`

**Para que serve:** criar uma coluna com um **valor fixo**, igual em todas as linhas.

**Como funciona:** "lit" vem de *literal* (o valor escrito ao pé da letra). `lit` transforma um valor Python em coluna. Ele é necessário porque, dentro de `select` e de muitas funções, um texto é entendido como **nome de coluna**: `select("produto", "BRL")` procuraria uma coluna chamada `BRL` e daria erro. `F.lit("BRL")` diz "isto é um valor, não um nome".

```python
from pyspark.sql import functions as F

display(spark.table("samples.padaria.vendas").select("produto", F.lit("BRL").alias("moeda")).limit(2))
```

O resultado são 2 linhas, cada uma com o produto e a coluna `moeda` valendo `BRL`.

### `df.drop(...)` e `df.withColumnRenamed(antigo, novo)`

**Para que serve:** remover colunas e renomear colunas.

**Como funciona:** transformações. `drop` de uma coluna que não existe **não dá erro** (é ignorado), o que pode esconder um nome digitado errado.

```python
vendas = spark.table("samples.padaria.vendas")
enxuto = vendas.drop("id_cliente", "id_franquia").withColumnRenamed("forma_pagamento", "pagamento")
print(enxuto.columns)
```

Lendo da esquerda para a direita: `drop` devolve um DataFrame sem as duas colunas, e `withColumnRenamed` é chamado sobre esse resultado para trocar o nome `forma_pagamento` por `pagamento`. O resultado é a lista com 7 colunas, terminando em `pagamento`.

## Juntando as peças

Agora um código como os do trabalho, usando só os comandos desta lição. Leia os comentários e tente prever o resultado antes de rodar:

```python
from pyspark.sql import functions as F

# 1. lê a tabela (transformação: nada processado ainda)
vendas = spark.table("samples.padaria.vendas")

# 2. confere o contrato antes de mexer
vendas.printSchema()

# 3. escolhe, calcula e dá nomes de negócio
relatorio = vendas.select(
    F.col("id_transacao").alias("id_venda"),     # renomeia na seleção
    "produto",
    "quantidade",
    (F.col("quantidade") * F.col("preco_unitario")).alias("valor_calculado"),
    F.lit("BRL").alias("moeda"),                 # valor fixo
).withColumnRenamed("quantidade", "qtd")

# 4. ações: só aqui o Spark trabalha
print("Linhas:", relatorio.count())
display(relatorio.limit(5))
```

Dois detalhes de escrita:

- Os argumentos do `select` foram postos um por linha, para ler melhor. A vírgula depois do último (`F.lit("BRL").alias("moeda"),`) é permitida em Python e não muda nada.
- O `.withColumnRenamed(...)` depois do `)` é chamado sobre o resultado do `select`.

O resultado tem três partes: o schema da tabela de vendas; a linha `Linhas: 400`; e uma grade com 5 linhas e as colunas `id_venda`, `produto`, `qtd`, `valor_calculado` e `moeda`.

O padrão **ler → conferir schema → escolher e nomear → ação** aparece no começo de quase todo notebook. Na próxima lição, você aprende a filtrar linhas, ordenar e criar colunas com regras.

## Na vida real

Ao receber uma tabela ou arquivo novo, todo engenheiro faz o mesmo ritual: `printSchema()` para ver o contrato, `count()` para ter noção do tamanho e um `display(...limit(...))` para ver alguns valores. Só depois começa a transformar.

> **Pegadinha de prova:** `printSchema`, `columns`, `select`, `limit`, `drop` e `withColumnRenamed` não processam dados. `show`, `display`, `count`, `first`, `take` e `collect` são ações. `collect()` traz tudo para o driver.

# @lesson id=d1-cmd2 domain=1 title="PySpark comando a comando 2: filtrar, ordenar e criar colunas"

Na lição anterior você leu dados e escolheu colunas. Agora vai escolher **linhas**, **ordenar** e **criar colunas** com regras. Mesmo formato: um comando de cada vez, depois tudo junto.

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
```

Rode a célula acima primeiro: ela cria `F` e `vendas`, que os exemplos abaixo usam. Como as variáveis continuam existindo no notebook, não é preciso repetir essas linhas em cada célula. Essa célula não mostra nada, porque só guarda valores.

## Filtrar linhas

### `df.filter(condição)` e `df.where(condição)`

**Para que serve:** manter só as linhas que satisfazem uma condição.

**Como funciona:** transformação. `filter` e `where` são **o mesmo comando** com dois nomes. A condição pode ser uma expressão de coluna (`F.col("quantidade") > 3`) ou um texto com SQL (`"quantidade > 3"`). O Spark **empurra o filtro para a leitura** (*predicate pushdown*, "empurrar a condição para baixo"): com Delta e Parquet, arquivos que não podem conter linhas válidas nem são lidos.

**Em SQL:** `WHERE`.

```python
grandes = vendas.filter(F.col("quantidade") > 3)
print(grandes.count(), "vendas com mais de 3 unidades")
```

O `print` recebe dois argumentos, o número e o texto, e mostra os dois lado a lado: `187 vendas com mais de 3 unidades`.

O mesmo em texto SQL, que às vezes é mais legível:

```python
print(vendas.where("quantidade > 3").count())
```

O resultado é o mesmo número, 187.

### Comparações: `==`, `!=`, `>`, `>=`, `<`, `<=`

**Como funciona:** em Python, igualdade é `==` (dois sinais) e diferença é `!=`. Um só (`=`) é atribuição e, dentro do `filter`, dá erro de sintaxe. Texto vai entre aspas.

**Em SQL:** `=`, `<>` (ou `!=`), `>`, `>=`, `<`, `<=`.

```python
print(vendas.filter(F.col("forma_pagamento") == "pix").count(), "vendas no pix")
```

O resultado é `136 vendas no pix`.

### Combinar condições: `&` (e), `|` (ou), `~` (não)

**Para que serve:** filtros com mais de uma regra.

**Como funciona:** no PySpark **não** se usa `and`, `or` e `not` do Python, e sim `&`, `|` e `~`. Cada **comparação** precisa estar **entre parênteses**. O motivo é a *precedência*, a ordem em que o Python resolve os sinais (como a multiplicação antes da soma na matemática): o Python resolve `&` antes de `>` e `==`. Sem parênteses, `F.col("a") == 1 & F.col("b") > 2` seria lido como `F.col("a") == (1 & F.col("b")) > 2`, que não é o que você quis. Esquecer os parênteses é o erro mais comum de quem começa.

**Em SQL:** `AND`, `OR`, `NOT`.

```python
# pix E quantidade >= 4
pix_grande = vendas.filter((F.col("forma_pagamento") == "pix") & (F.col("quantidade") >= 4))
print(pix_grande.count())

# NÃO pix: o ~ inverte a condição entre parênteses
nao_pix = vendas.filter(~(F.col("forma_pagamento") == "pix"))
print(nao_pix.count())
```

O resultado: `71` vendas no pix com 4 ou mais unidades, e `264` vendas que não foram no pix (400 menos as 136 do pix).

### `.isin(...)`, `.between(a, b)`, `.contains(...)`, `.startswith(...)`

**Para que serve:** atalhos para condições comuns. São **métodos** da coluna: você os chama com ponto depois do `F.col(...)`.

- `isin("a", "b")`: o valor está na lista? (SQL: `IN`)
- `between(2, 3)`: entre 2 e 3, **inclusive** nas duas pontas. (SQL: `BETWEEN`)
- `contains("Bolo")`, `startswith("Café")`: busca em texto, "contém" e "começa com". (SQL: `LIKE '%Bolo%'`, `LIKE 'Café%'`. No `LIKE`, o `%` quer dizer "qualquer sequência de caracteres, inclusive nenhuma".)

```python
display(vendas
    .filter(F.col("produto").startswith("Café") & F.col("quantidade").between(2, 3))
    .select("produto", "quantidade", "forma_pagamento")
    .limit(3))
```

Repare que aqui não foi preciso pôr cada condição entre parênteses extras. A regra dos parênteses vale para comparações com sinais (`==`, `>`...). Uma chamada de método como `.startswith(...)` já é resolvida antes do `&`. Na dúvida, pôr os parênteses nunca atrapalha.

O resultado são 3 vendas de "Café especial 250g", com quantidade 2 ou 3.

### `.isNull()` e `.isNotNull()`

**Para que serve:** testar nulos.

**Como funciona:** `F.col("x") == None` **não funciona**, porque qualquer comparação com nulo dá nulo (nem verdadeiro, nem falso), e o filtro descarta a linha. Use sempre `isNull()` ou `isNotNull()`.

**Em SQL:** `IS NULL`, `IS NOT NULL`.

Para ver o efeito, o exemplo cria um DataFrame pequeno na hora, com `spark.createDataFrame(linhas, schema)`:

- `linhas` é uma lista de tuplas, uma tupla por linha: `(1, 10.0)` e `(2, None)`. O `None` do Python vira nulo na tabela.
- `schema` é um texto com nome e tipo de cada coluna, separados por vírgula: `"id INT, valor DOUBLE"`.

```python
df = spark.createDataFrame([(1, 10.0), (2, None)], "id INT, valor DOUBLE")
display(df.filter(F.col("valor").isNull()))
```

O resultado é só a linha de `id` 2, cujo `valor` é nulo.

## Remover repetidos

### `df.distinct()` e `df.dropDuplicates([...])`

**Para que serve:** eliminar linhas repetidas.

**Como funciona:** `distinct()` compara **todas** as colunas. `dropDuplicates(["col"])` recebe uma **lista** com os nomes das colunas a considerar e mantém **uma** linha por combinação (qual delas não é garantido). Os dois causam **shuffle**, porque linhas iguais precisam se encontrar na mesma partição.

**Em SQL:** `SELECT DISTINCT`.

```python
display(vendas.select("forma_pagamento").distinct())
print(vendas.dropDuplicates(["id_cliente"]).count(), "clientes diferentes compraram")
```

O resultado: uma grade com as 3 formas de pagamento, cada uma uma vez só (pix, dinheiro e cartao, numa ordem que pode variar, porque não houve `orderBy`); depois `60 clientes diferentes compraram`, porque sobra uma venda por cliente.

## Ordenar

### `df.orderBy(...)` (ou `df.sort(...)`)

**Para que serve:** ordenar as linhas.

**Como funciona:** transformação **cara**: para ordenar globalmente, o Spark redistribui os dados por faixas de valores (shuffle). Por padrão a ordem é crescente; use `F.desc("col")` ou `F.col("col").desc()` para decrescente. Você pode passar várias colunas: a segunda só é usada para **desempatar** quando a primeira tem valores iguais.

**Em SQL:** `ORDER BY`.

```python
display(vendas
    .orderBy(F.desc("valor_total"), "id_transacao")   # maior valor primeiro; empate: menor id primeiro
    .select("id_transacao", "produto", "valor_total")
    .limit(5))
```

O resultado são as 5 maiores vendas, todas de Torta de limão. As três de 348.0 aparecem em ordem crescente de `id_transacao`, por causa do desempate.

Ordenar só faz sentido no **fim** (para mostrar ou gravar um ranking). Ordenar no meio do pipeline (a sequência de passos de processamento) gasta um shuffle à toa.

## Criar e alterar colunas

### `df.withColumn(nome, expressão)`

**Para que serve:** criar uma coluna nova ou **substituir** uma existente (se o nome já existir).

**Como funciona:** transformação que devolve um novo DataFrame com todas as colunas anteriores mais a nova. O DataFrame original não muda: DataFrames são **imutáveis** (não se alteram depois de criados). Por isso o resultado é guardado numa variável nova, como `com_bruto`.

**Em SQL:** `SELECT *, expressão AS nome`.

```python
com_bruto = vendas.withColumn("bruto", F.col("quantidade") * F.col("preco_unitario"))
display(com_bruto.select("quantidade", "preco_unitario", "bruto").limit(3))
```

O resultado são 3 linhas em que `bruto` é a quantidade vezes o preço, por exemplo 2 × 27.8 = 55.6.

### `.cast("tipo")`

**Para que serve:** converter o tipo de uma coluna.

**Como funciona:** é um método da coluna. Se a conversão for impossível (texto "abc" para número), o resultado depende do **modo ANSI**, uma configuração que segue o padrão oficial do SQL de forma estrita. Com o modo desligado, o valor vira nulo; com o modo ligado, que é o padrão em versões novas do Databricks, dá erro. O simulador roda com o modo desligado.

**Em SQL:** `CAST(col AS tipo)`.

```python
com_data = vendas.withColumn("data", F.col("data_hora").cast("date"))
display(com_data.select("data_hora", "data").limit(3))
```

O resultado mostra, lado a lado, a data e hora original (`2025-03-09 09:00:00`) e só a data (`2025-03-09`).

### `F.when(...).when(...).otherwise(...)`

**Para que serve:** criar uma coluna com **regras**: "se isto, então aquilo".

**Como funciona:** `F.when(condição, valor)` diz "quando a condição for verdadeira, use este valor". Você pode encadear mais `.when(...)` e terminar com `.otherwise(valor)` ("caso contrário"). As condições são testadas **em ordem**, e a primeira verdadeira vence. Sem `otherwise`, as linhas que não caírem em nenhuma regra ficam com nulo.

**Em SQL:** `CASE WHEN ... THEN ... ELSE ... END`.

```python
com_faixa = vendas.withColumn("faixa",
    F.when(F.col("valor_total") >= 100, "alta")     # 1ª regra
     .when(F.col("valor_total") >= 40, "média")     # só chega aqui se a 1ª falhou
     .otherwise("baixa"))                           # nenhuma regra valeu
display(com_faixa.select("valor_total", "faixa").limit(5))
```

As linhas que começam com `.` continuam a expressão da linha de cima. O resultado mostra cada valor com sua faixa: 55.6 fica "média" e 15.5 fica "baixa", por exemplo.

### `F.coalesce(a, b, ...)` e `df.fillna(...)`

**Para que serve:** substituir nulos. `coalesce` devolve o primeiro valor não nulo da lista; `fillna` preenche nulos de várias colunas de uma vez.

**Como funciona:**

- `F.coalesce("valor", F.lit(0.0))`: para cada linha, usa `valor`; se ele for nulo, usa `0.0`. `coalesce` só aceita colunas: o texto `"valor"` é entendido como nome de coluna, mas um número solto como `0.0` não é coluna nenhuma. Por isso o valor fixo vai dentro de `F.lit`, que o transforma em coluna.
- `df.fillna({"uf": "N/D"})`: recebe um **dicionário** `{coluna: valor de troca}`. Aqui, nulos da coluna `uf` viram `N/D` ("não disponível").

```python
df = spark.createDataFrame([(1, None, "SP"), (2, 5.0, None)], "id INT, valor DOUBLE, uf STRING")
display(df.withColumn("valor_ok", F.coalesce("valor", F.lit(0.0))))
display(df.fillna({"uf": "N/D"}))
```

O resultado são duas grades. Na primeira, a nova coluna `valor_ok` vale 0.0 na linha 1 (onde `valor` era nulo) e 5.0 na linha 2. Na segunda, o `uf` nulo da linha 2 virou `N/D`.

## Juntando as peças

Um pedido real: "liste as 5 maiores vendas pagas no cartão ou no pix, com mais de uma unidade, mostrando a faixa de valor e a data". Cada linha do código usa um comando desta lição:

```python
from pyspark.sql import functions as F

vendas = spark.table("samples.padaria.vendas")

top = (vendas
    .filter(F.col("forma_pagamento").isin("cartao", "pix"))          # só cartão e pix
    .filter(F.col("quantidade") > 1)                                  # mais de uma unidade
    .withColumn("data", F.col("data_hora").cast("date"))            # timestamp → data
    .withColumn("faixa",                                            # regra de negócio
        F.when(F.col("valor_total") >= 100, "alta")
         .when(F.col("valor_total") >= 40, "média")
         .otherwise("baixa"))
    .select("id_transacao", "data", "produto", "quantidade", "valor_total", "faixa")
    .orderBy(F.desc("valor_total"), "id_transacao")                # ordenar só no fim
    .limit(5))

display(top)
```

O resultado é uma grade com 5 vendas de Torta de limão, todas na faixa "alta", da maior (348.0) para a menor.

Repare na ordem: **filtrar cedo** (menos dados nos passos seguintes), **criar colunas**, **selecionar** o que será mostrado e **ordenar no fim**. O Catalyst otimizaria mesmo que a ordem fosse outra, mas escrever assim deixa a intenção clara para quem lê.

## Na vida real

Boa parte das regras de negócio de uma empresa vira `filter` e `F.when`: "venda válida é a que tem quantidade maior que zero", "cliente premium é quem gastou mais de X". Escrever essas regras de forma clara, com nomes de negócio, é metade do trabalho.

> **Pegadinha de prova:** `filter` = `where`. Condições combinadas usam `&`, `|`, `~`, com parênteses. Para nulos, `isNull()`, nunca `== None`. `orderBy` e `distinct` causam shuffle. `when` sem `otherwise` gera nulo.

# @lesson id=d1-cmd3 domain=1 title="PySpark comando a comando 3: agrupar, juntar e gravar"

Última parte da série: **agrupar** (resumir muitas linhas), **juntar** tabelas e **gravar** o resultado. Com estas três lições, você conhece os comandos que aparecem em praticamente todo pipeline.

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
lojas = spark.table("samples.padaria.franquias")
```

Rode a célula acima primeiro. Ela cria `F`, `vendas` e `lojas` (a tabela de franquias, ou seja, as lojas da rede, com `id_franquia`, `nome`, `cidade`, `estado`, `pais` e `porte`).

## Agrupar

### `df.groupBy(colunas)`

**Para que serve:** separar as linhas em **grupos** que têm o mesmo valor nas colunas indicadas, para resumir cada grupo. É o `GROUP BY` da lição de SQL.

**Como funciona:** sozinho, `groupBy` não devolve um DataFrame, e sim um objeto `GroupedData` ("dados agrupados"), que **espera uma agregação**, ou seja, um resumo como `count` ou `agg`. Por dentro, o Spark faz em duas etapas:

1. **Agregação parcial:** cada partição resume as próprias linhas ("nesta partição, Croissant aparece 12 vezes").
2. **Shuffle e agregação final:** os resumos parciais de cada grupo são enviados para a mesma partição e somados.

Por isso um `groupBy` custa um shuffle, mas move bem menos dados do que se mandasse cada linha.

**Em SQL:** `GROUP BY`.

```python
display(vendas.groupBy("forma_pagamento").count())
```

`count()` aqui é a forma curta para "quantas linhas em cada grupo". Cuidado: depois de `groupBy`, o `count()` **não** é a ação da lição 1, que devolvia um número. Ele é uma transformação que devolve um DataFrame com uma linha por grupo; quem dispara o trabalho aqui é o `display`. O resultado tem uma linha por forma de pagamento, com a coluna `count`: cartao 129, dinheiro 135 e pix 136.

### `.agg(...)` com funções de agregação

**Para que serve:** calcular **várias** métricas por grupo de uma vez.

**Como funciona:** recebe, separadas por vírgula, expressões de agregação do módulo `F`. São as mesmas funções da lição de SQL, com `F.` na frente. As mais usadas:

| Função | Calcula | SQL |
|---|---|---|
| `F.count("*")` | linhas do grupo | `count(*)` |
| `F.count("col")` | valores **não nulos** | `count(col)` |
| `F.countDistinct("col")` | valores distintos (sem repetição) | `count(DISTINCT col)` |
| `F.sum`, `F.avg`, `F.min`, `F.max` | soma, média, mínimo, máximo | iguais |
| `F.collect_set("col")` | lista de valores distintos do grupo, numa só célula, como `["pix", "cartao"]` | `collect_set` |

E `F.round(expressão, casas)` arredonda, como o `round` do SQL.

```python
por_produto = vendas.groupBy("produto").agg(
    F.count("*").alias("vendas"),                         # quantas vendas
    F.sum("quantidade").alias("unidades"),                # quantas unidades no total
    F.round(F.avg("valor_total"), 2).alias("ticket_medio"),  # média por venda, 2 casas
    F.countDistinct("id_cliente").alias("clientes"))      # quantos clientes diferentes
display(por_produto.limit(5))
```

O resultado tem uma linha por produto (5 aparecem, por causa do `limit`) e as colunas `produto`, `vendas`, `unidades`, `ticket_medio` e `clientes`. Por exemplo, Bolo de cenoura: 42 vendas, 141 unidades, ticket médio 107.43 e 33 clientes diferentes.

Sem `alias`, as colunas ficam com nomes como `sum(quantidade)`, difíceis de usar depois.

### Filtrar depois de agrupar (o `HAVING` do PySpark)

**Como funciona:** não existe um comando `having`. Basta fazer um `filter` **depois** do `agg`, usando o nome que você deu à métrica.

```python
populares = por_produto.filter(F.col("vendas") > 30)
display(populares.orderBy(F.desc("vendas")))
```

O resultado mostra só os produtos com mais de 30 vendas, do mais vendido (Bolo de cenoura, 42) para o menos.

## Juntar tabelas

### `df.join(outro, on, how)`

**Para que serve:** combinar as colunas de duas tabelas, ligando linhas pela chave. É o `JOIN` da lição de SQL.

**Como funciona:** três argumentos:

- `outro`: o DataFrame da **direita**. O DataFrame em que você chama o `.join` é o da **esquerda**.
- `on`: a chave. Como texto (`"id_franquia"`) quando o nome é igual dos dois lados, o que deixa **uma** coluna de chave no resultado; ou como expressão (`vendas.id_franquia == lojas.id_franquia`). Nessa forma, `vendas.id_franquia` é outro jeito de escrever "a coluna `id_franquia` do DataFrame `vendas`", e o resultado fica com as duas colunas de chave.
- `how`: o tipo de junção.

| `how` | O que sobra no resultado |
|---|---|
| `"inner"` (padrão) | só as linhas que têm par nos dois lados |
| `"left"` | todas da esquerda; sem par, as colunas da direita ficam nulas |
| `"right"` | todas da direita; sem par, as da esquerda ficam nulas |
| `"full"` | todas dos dois lados; onde não há par, as colunas do outro lado ficam nulas |
| `"left_semi"` | só as linhas da esquerda que **têm** par, sem trazer colunas da direita |
| `"left_anti"` | só as linhas da esquerda que **não têm** par |

Por dentro, se uma tabela é pequena, o Spark a copia inteira para todos os executors (**broadcast join**, "junção por difusão"), e a tabela grande não precisa de shuffle. Senão, faz shuffle dos dois lados e ordena pela chave (**sort-merge join**, "ordenar e intercalar").

**Em SQL:** `JOIN ... ON` ou `JOIN ... USING (coluna)`. O `USING` é o atalho para quando a coluna tem o mesmo nome dos dois lados, como o `on` em texto.

```python
com_loja = vendas.join(lojas, "id_franquia", "inner")
display(com_loja.select("id_transacao", "produto", "nome", "cidade").limit(3))
```

O resultado são 3 vendas, cada uma com o nome e a cidade da loja onde aconteceu (por exemplo, "Padaria Trigo Dourado Belo Horizonte", Belo Horizonte). As colunas `nome` e `cidade` vieram de `lojas`.

### `df.union(outro)` e `df.unionByName(outro)`

**Para que serve:** **empilhar** linhas de dois DataFrames com as mesmas colunas (por exemplo, vendas de dois meses).

**Como funciona:** `union` casa as colunas **pela posição**; `unionByName`, **pelo nome** (mais seguro). Nenhum dos dois remove repetidos: para isso, `.distinct()` depois.

**Em SQL:** `UNION ALL` (e `UNION` remove repetidos).

```python
pix = vendas.filter("forma_pagamento = 'pix'").select("id_transacao", "forma_pagamento")
cartao = vendas.filter("forma_pagamento = 'cartao'").select("id_transacao", "forma_pagamento")
print(pix.unionByName(cartao).count(), "vendas no pix ou cartão")
```

Os filtros aqui usam a forma em texto SQL. O texto inteiro vai entre aspas duplas e, dentro dele, `'pix'` vai entre aspas simples, porque é texto **para o SQL**. Usar os dois tipos de aspas evita que o Python ache que o texto terminou no meio.

O resultado é `265 vendas no pix ou cartão` (136 do pix mais 129 do cartão).

## Gravar

### `df.write.mode(...).saveAsTable("nome")`

**Para que serve:** gravar o DataFrame como **tabela Delta** no catálogo, para que outras pessoas e jobs usem. Delta é o formato de tabela padrão do Databricks, que guarda o histórico de cada alteração em **versões** (a próxima lição detalha).

**Como funciona:** `df.write` devolve um *gravador*; `.mode(...)` configura; `.saveAsTable(...)` grava. É uma **ação**: dispara todo o processamento acumulado. O `mode` decide o que fazer se a tabela já existir:

| mode | Comportamento |
|---|---|
| `"errorifexists"` (padrão) | Falha se a tabela existir |
| `"overwrite"` | Substitui todo o conteúdo (gera nova versão Delta) |
| `"append"` | Acrescenta linhas |
| `"ignore"` | Não faz nada se existir |

**Em SQL:** `CREATE OR REPLACE TABLE ... AS SELECT` (overwrite) ou `INSERT INTO` (append).

```python
resumo = vendas.groupBy("forma_pagamento").count()
resumo.write.mode("overwrite").saveAsTable("main.default.resumo_pagamento")   # grava
display(spark.table("main.default.resumo_pagamento"))                         # lê de volta
```

O nome `main.default.resumo_pagamento` segue o endereço de três partes: catálogo `main`, schema `default`, tabela `resumo_pagamento`. O resultado é a tabela recém-gravada, lida de volta: as 3 formas de pagamento com suas contagens.

Para gravar **arquivos** em vez de tabela: `df.write.format("parquet").save("/Volumes/...")`, informando o caminho de um Volume.

## Juntando as peças: um pipeline completo

Agora as três lições juntas. Pedido do negócio: "faturamento e ticket médio por estado, só das vendas com mais de uma unidade, gravado numa tabela gold e mostrando os estados que faturaram mais de 1.000".

"Gold" (ouro) é o nome da camada de tabelas **prontas para relatório**, já limpas e resumidas. Ela faz parte da arquitetura medalhão (bronze, silver e gold), que você conhece mais adiante.

```python
from pyspark.sql import functions as F

# ler (lição 1)
vendas = spark.table("samples.padaria.vendas")
lojas = spark.table("samples.padaria.franquias")

# filtrar e preparar (lição 2)
vendas_validas = (vendas
    .filter(F.col("quantidade") > 1)
    .select("id_franquia", "id_transacao", "valor_total"))

# juntar e agrupar (lição 3)
por_estado = (vendas_validas
    .join(lojas.select("id_franquia", "estado"), "id_franquia")   # traz o estado da loja
    .groupBy("estado")
    .agg(F.count("*").alias("vendas"),
         F.round(F.sum("valor_total"), 2).alias("faturamento"),
         F.round(F.avg("valor_total"), 2).alias("ticket_medio")))

# gravar (ação: só aqui tudo roda)
por_estado.write.mode("overwrite").saveAsTable("main.default.gold_faturamento_uf")

# consultar o resultado, filtrando depois de agregar
display(spark.table("main.default.gold_faturamento_uf")
        .filter(F.col("faturamento") > 1000)
        .orderBy(F.desc("faturamento")))
```

O resultado é uma grade com uma linha por estado que faturou mais de 1.000, com as colunas `estado`, `vendas`, `faturamento` e `ticket_medio`, começando por SP, o estado de maior faturamento.

Repare em dois hábitos de quem trabalha com isso: selecionar **só as colunas necessárias antes do join** (`lojas.select("id_franquia", "estado")`) e dar **nomes de negócio** às métricas. A partir daqui, os módulos seguintes usam esses comandos o tempo todo, e você vai reconhecer cada um.

## Na vida real

Um pipeline de produção é exatamente este esqueleto, só que maior: ler, filtrar, juntar com tabelas de apoio, agregar e gravar numa tabela que alimenta painéis e relatórios. Ele costuma rodar agendado, todo dia, sem ninguém apertar botão.

> **Pegadinha de prova:** `groupBy` sozinho não é DataFrame: precisa de `count()` ou `agg()`. Não existe `having`: use `filter` depois do `agg`. `join` por nome de coluna evita coluna duplicada. `union` é por posição; `unionByName`, por nome. `write` é ação; o modo padrão falha se a tabela existir.
# @lesson id=d1-lakehouse domain=1 title="Lakehouse, Delta Lake e Unity Catalog"

Agora que você sabe o que é uma tabela e como o Spark processa dados, dá para entender **o problema que o Databricks resolve** e as três peças que aparecem em toda pergunta da prova: lakehouse, Delta Lake e Unity Catalog.

Esta lição é longa e tem bastante vocabulário novo. Cada termo é explicado na primeira vez em que aparece. Vá com calma e rode os exemplos na ordem, porque um usa a tabela criada pelo anterior.

## A história em três atos

Antes, duas palavras que aparecem na história toda:

- **Transação**: um conjunto de mudanças que acontece **por inteiro ou não acontece**. Pense numa transferência bancária: o dinheiro sai de uma conta e entra na outra. Se o sistema cair no meio, o banco desfaz tudo, e o dinheiro não some.
- **Nuvem**: computadores e discos alugados de empresas como Amazon (AWS), Microsoft (Azure) e Google. Você paga pelo uso, em vez de comprar máquinas.

**Ato 1: o data warehouse (anos 1990 em diante).** *Data warehouse* (armazém de dados) é um banco de dados feito para análise. Empresas copiavam seus dados para produtos desse tipo, caros (Teradata, Oracle, depois Redshift, Snowflake). Era confiável: tabelas com schema, transações, SQL rápido. Mas tinha três problemas:

- o armazenamento era caro;
- o formato era fechado: só o próprio banco conseguia ler os dados;
- não servia bem para dados **não estruturados** (imagens, textos livres e *logs*, que não cabem em linhas e colunas). Um **log** é um registro, linha após linha, de eventos que aconteceram, como o diário de bordo de um navio nem para *machine learning* (aprendizado de máquina: programas que aprendem padrões a partir de muitos exemplos).

**Ato 2: o data lake (anos 2010).** Com a nuvem, guardar arquivos ficou baratíssimo. Os serviços de armazenamento de arquivos das nuvens são o **Amazon S3**, o **Azure ADLS** e o **Google GCS**: funcionam como um "disco gigante" alugado. As empresas jogavam **tudo** em arquivos nesse disco (o *data lake*, lago de dados) e processavam com Spark.

Era barato e flexível, mas sem regras:

- não havia transação: um *job* (um programa que roda sozinho, sem ninguém olhando) que caía no meio deixava metade dos arquivos escritos;
- não havia controle de schema: qualquer arquivo, com qualquer coluna, entrava;
- não dava para alterar uma linha com `UPDATE` (o comando SQL que muda valores de linhas existentes, que você vai usar daqui a pouco).

Muitos lakes viraram "pântanos de dados": ninguém confiava neles.

**Ato 3: o lakehouse.** O nome junta *lake* e *warehouse*. A ideia do Databricks: manter os dados em **arquivos abertos e baratos no armazenamento da nuvem** (como no lake) e adicionar por cima uma camada que traz **as garantias do warehouse** (transações, schema, SQL rápido, governança). *Governança* é o conjunto de regras de quem pode ver e mudar cada dado, e o registro de quem fez o quê.

- A camada de garantias é o **Delta Lake**.
- A camada de governança é o **Unity Catalog**.

## Parquet: o formato dos arquivos

Os dados de uma tabela Delta ficam em arquivos **Parquet**. Para entender por que, compare com **CSV** (*comma-separated values*, valores separados por vírgula), o formato de texto mais simples: cada linha do arquivo é uma linha da tabela, e as vírgulas separam as colunas.

Imagine uma tabela de alunos com as colunas id, nome e nota:

- **CSV** é *orientado a linhas*: guarda `1,Ana,8.5` (o aluno 1 inteiro) e depois `2,Bruno,6.0` (o aluno 2 inteiro). Para somar só a coluna de notas, você precisa ler o arquivo inteiro.
- **Parquet** é *colunar*: guarda todos os IDs juntos, depois todos os nomes, depois todas as notas. Para somar as notas, lê só aquele bloco.

Como consultas analíticas leem **poucas colunas de muitas linhas**, o formato colunar lê muito menos dados. Além disso:

- valores parecidos lado a lado **comprimem** muito bem (a compressão é o que um arquivo .zip faz: guarda a mesma informação ocupando menos espaço);
- o Parquet guarda dentro dele o **schema** (nomes e tipos das colunas);
- e guarda **estatísticas**, como o mínimo e o máximo de cada coluna em cada bloco. Se você procura notas acima de 9 e um bloco tem máximo 7, o Spark pula esse bloco sem ler.

Veja um arquivo Parquet de verdade. O texto entre aspas é o **caminho** do arquivo, o "endereço" dele, como as pastas do seu computador. Caminhos que começam com `/Volumes/` apontam para um **volume**, uma pasta de arquivos registrada no catálogo (você vai ver volumes de novo mais abaixo).

```python
# lê os arquivos Parquet da pasta indicada e guarda o DataFrame na variável produtos
produtos = spark.read.parquet("/Volumes/main/default/raw/parquet/produtos")
produtos.printSchema()   # o schema veio de dentro do arquivo, sem precisar inferir
display(produtos)
```

O que cada parte faz:

- O texto depois de `#` é um **comentário**: uma anotação para quem lê. O Python ignora tudo da `#` até o fim da linha.
- `spark.read.parquet(caminho)` é o atalho de `spark.read` (visto na lição "PySpark comando a comando 1") para arquivos Parquet, assim como `.csv(...)` é o atalho para CSV.
- `printSchema()` mostra as colunas e tipos. Repare que não precisamos de `inferSchema=True`, como no CSV: o tipo de cada coluna já está gravado no arquivo.

O resultado mostra primeiro o schema (`id_produto` integer, isto é, inteiro; `nome` e `categoria` string, texto; `preco` double, número com casas decimais) e depois uma tabela com os produtos da padaria, um por linha.

Mas Parquet sozinho é só um arquivo. Uma tabela grande é gravada em **vários** arquivos Parquet (cada partição do Spark costuma gravar o seu, lembra da lição sobre como o Spark funciona?). Sozinho, o Parquet não sabe que "estes 40 arquivos formam uma tabela", não sabe se uma escrita terminou e não permite alterar uma linha. É isso que o Delta resolve.

## Delta Lake por dentro: o log de transações

Uma tabela Delta é uma **pasta** com duas coisas:

1. Arquivos **Parquet** com os dados.
2. Uma subpasta **`_delta_log/`** com arquivos **JSON** numerados. É o **log de transações**: o diário da tabela, que anota cada mudança feita nela.

**JSON** é um formato de texto para guardar informações como pares "nome: valor", entre chaves. Por exemplo, `{"nome": "Ana", "nota": 8.5}` diz que o nome é Ana e a nota é 8.5. Um valor pode conter outro par de chaves dentro, formando blocos aninhados.

Os arquivos do log se chamam `00000000000000000000.json` (versão 0), `00000000000000000001.json` (versão 1), e assim por diante: o número da versão, completado com zeros até 20 dígitos. Cada arquivo é um **commit**: o registro de uma operação que mudou a tabela.

O log é a **fonte da verdade**. Um leitor não olha a pasta para saber quais arquivos existem: ele lê o log, que diz "a versão atual da tabela é formada pelos arquivos A, B e C".

### Passo 1: criar a tabela

Vamos ver isso acontecendo, um comando SQL por vez. Primeiro, criar uma tabela vazia de alunos:

```sql
CREATE OR REPLACE TABLE main.default.alunos (id INT, nome STRING, nota DOUBLE)
```

O que cada parte faz:

- `CREATE TABLE nome (...)`: cria uma tabela com esse endereço completo (`catalogo.schema.tabela`).
- `OR REPLACE`: se a tabela já existir, substitui. Assim você pode rodar o exemplo de novo sem erro.
- Entre parênteses, a lista de colunas, cada uma com **nome e tipo**, separadas por vírgula. É o schema da tabela.

No Databricks, toda tabela criada assim é Delta, sem precisar dizer. A tabela nasce vazia.

### Passo 2: inserir linhas

```sql
INSERT INTO main.default.alunos VALUES (1, 'Ana', 8.5), (2, 'Bruno', 6.0)
```

- `INSERT INTO tabela VALUES ...`: acrescenta linhas.
- Cada par de parênteses é **uma linha**, com os valores na mesma ordem das colunas (id, nome, nota).
- Em SQL, texto vai entre **aspas simples**: `'Ana'`. Números vão sem aspas.

O resultado é uma tabelinha com duas colunas, `num_affected_rows` (linhas afetadas) e `num_inserted_rows` (linhas inseridas), as duas com o valor 2.

Confira o que entrou:

```sql
SELECT * FROM main.default.alunos
```

Você verá duas linhas: Ana com 8.5 e Bruno com 6.0.

### Passo 3: alterar uma linha

```sql
UPDATE main.default.alunos SET nota = 7.0 WHERE id = 2
```

- `UPDATE tabela`: vou mudar linhas desta tabela.
- `SET nota = 7.0`: a coluna `nota` passa a valer 7.0.
- `WHERE id = 2`: só nas linhas em que `id` é 2. Sem o `WHERE`, **todas** as linhas mudariam.

O resultado é uma linha curta informando quantas linhas foram alteradas: 1, a do Bruno.

### Passo 4: ver o histórico

```sql
DESCRIBE HISTORY main.default.alunos
```

`DESCRIBE HISTORY` lê o log e mostra uma linha por versão da tabela, **da mais nova para a mais antiga**. As colunas mais importantes são `version` (o número da versão), `timestamp` (quando), `userName` (quem) e `operation` (o que foi feito).

Três operações, três versões: `0` (`CREATE OR REPLACE TABLE`), `1` (`WRITE`, que é como o log chama o INSERT) e `2` (`UPDATE`). O `SELECT` não aparece, porque ler não muda a tabela. As outras colunas (`operationParameters`, `operationMetrics` e mais algumas) trazem detalhes técnicos de cada operação; por enquanto, pode ignorá-las.

> **Atenção:** se você rodar os exemplos de novo a partir do Passo 1, o `CREATE OR REPLACE` não apaga o histórico: ele cria versões novas (3, 4, 5...). Os números de versão citados daqui em diante valem para a primeira execução.

> **Dica:** você também pode escrever vários comandos SQL na mesma célula, separados por ponto e vírgula (`;`). Aqui separamos para ver um de cada vez.

### Passo 5: abrir a pasta e ler um commit

Agora vamos olhar a pasta da tabela com Python. Este bloco usa algumas peças novas, explicadas logo abaixo:

```python
# 1. pergunta onde a tabela está guardada
local = spark.sql("DESCRIBE DETAIL main.default.alunos").first()["location"]
print("A tabela mora em:", local)

# 2. lista os arquivos da subpasta _delta_log
display(dbutils.fs.ls(local + "/_delta_log"))

# 3. mostra o começo (700 bytes) do commit da versão 1
print(dbutils.fs.head(local + "/_delta_log/00000000000000000001.json", 700))
```

O que cada parte faz:

- `DESCRIBE DETAIL tabela`: devolve **uma linha** com detalhes da tabela (formato, quantidade de arquivos, tamanho e `location`, o caminho da pasta onde ela mora).
- `.first()` traz essa linha para o Python, e `["location"]` pega o valor da coluna `location`, como você fez com `primeira["produto"]` na lição "PySpark comando a comando 1". O caminho fica guardado na variável `local`.
- `print("A tabela mora em:", local)`: o `print` mostra na tela os valores separados por vírgula, um depois do outro, com um espaço entre eles.
- `local + "/_delta_log"`: com textos, o `+` **emenda** um texto no outro. Se `local` é `s3://.../tabela`, o resultado é `s3://.../tabela/_delta_log`.
- `dbutils` é uma caixa de ferramentas do Databricks para arquivos e outras tarefas (você vai conhecê-la melhor na lição sobre o dia a dia no Databricks). `dbutils.fs.ls(caminho)` lista o conteúdo de uma pasta, e `dbutils.fs.head(caminho, 700)` lê os primeiros 700 *bytes* do arquivo (mais ou menos 700 letras).

O que você vai ver:

1. Uma linha com o caminho da tabela. Ele começa com `s3://`: a tabela mora no armazenamento da nuvem, não dentro do Databricks.
2. Uma tabela com os três arquivos do log (`...000.json`, `...001.json`, `...002.json`), com nome e tamanho de cada um.
3. O texto do commit 1, em JSON.

Nesse JSON, o bloco `"commitInfo"` diz quem fez (`userName`) e qual operação (`"operation": "WRITE"`). O bloco `"add"` diz qual arquivo Parquet foi **adicionado** à tabela (`"add": {"path": "part-0000…parquet"}`).

### Como isso entrega as garantias

Os bancos de dados confiáveis prometem quatro garantias, resumidas na sigla **ACID**: **A**tomicidade, **C**onsistência, **I**solamento e **D**urabilidade. Veja como o log entrega cada uma:

- **Atomicidade.** Uma escrita primeiro grava os arquivos Parquet novos e só no final grava o JSON do commit. Se o job cair no meio, o commit nunca é escrito. Os arquivos que ficaram para trás são **órfãos**: estão na pasta, mas nenhum commit aponta para eles, então ninguém os enxerga. Ou a operação aparece inteira, ou não aparece.
- **Consistência.** Toda escrita precisa respeitar as regras da tabela, como o schema. Escritas que quebram as regras são recusadas (você vai ver isso no *schema enforcement*, logo abaixo).
- **Isolamento.** Quem lê a tabela usa a versão que existia quando começou a ler. Uma escrita acontecendo ao mesmo tempo não mistura nada.
- **Durabilidade.** Depois que o commit é gravado, a mudança fica salva no armazenamento da nuvem, mesmo que o cluster seja desligado.

E duas consequências práticas:

- **UPDATE em arquivos que não mudam.** Um arquivo Parquet não pode ser editado. Então um `UPDATE` **reescreve** o arquivo que contém a linha alterada e grava no log: "remova o arquivo antigo, adicione o novo". O arquivo antigo continua no disco, só que fora da versão atual.
- **Time travel** (viagem no tempo). Como os arquivos antigos continuam lá e o log guarda cada versão, dá para ler a tabela como ela era antes. Basta acrescentar `VERSION AS OF` e o número da versão:

```sql
SELECT * FROM main.default.alunos VERSION AS OF 1
```

O Bruno aparece com 6.0, a nota antes do `UPDATE` (que criou a versão 2).

Isso salva empregos. Se alguém roda um `UPDATE` errado em **produção** (o ambiente "de verdade", que o negócio usa), você consulta a versão anterior ou desfaz com `RESTORE TABLE nome_da_tabela TO VERSION AS OF 1`. O `RESTORE` não apaga o histórico: ele cria uma **nova** versão com o conteúdo da versão escolhida.

### Schema enforcement: o contrato é respeitado

*Schema enforcement* significa "imposição do schema": o Delta **recusa** escritas que não batem com o schema da tabela. Vamos tentar acrescentar um aluno com uma coluna que a tabela não tem (`turma`).

Primeiro, uma peça nova: `spark.createDataFrame(linhas, schema)` cria um DataFrame pequeno direto no código, útil para testes.

- `linhas` é uma **lista** Python, escrita entre colchetes `[...]`. Cada item da lista é uma linha.
- Cada linha é uma **tupla**, escrita entre parênteses `(...)`, com os valores na ordem das colunas.
- `schema` é um texto com nome e tipo de cada coluna, no mesmo formato do `CREATE TABLE`.

```python
# um aluno novo, com uma coluna a mais: turma
novos = spark.createDataFrame([(3, "Caio", 9.0, "2B")], "id INT, nome STRING, nota DOUBLE, turma STRING")

# tenta acrescentar na tabela (que só tem id, nome e nota)
novos.write.mode("append").saveAsTable("main.default.alunos")
```

Este bloco **dá erro de propósito**. A mensagem começa com `AnalysisException` (o tipo de erro que o Spark usa quando o pedido não faz sentido para as tabelas envolvidas, antes de processar qualquer dado) e fala em *schema mismatch* (schema que não bate) ao gravar na tabela Delta. Ela mesma sugere a saída: `.option("mergeSchema", "true")`.

Isso é bom: evita que um arquivo mal formado contamine a tabela. Quando a coluna nova é **desejada**, você autoriza explicitamente com a opção `mergeSchema` (isso se chama **schema evolution**, evolução do schema):

```python
# mesma escrita, agora autorizando a tabela a ganhar a coluna nova
novos.write.mode("append").option("mergeSchema", "true").saveAsTable("main.default.alunos")
display(spark.table("main.default.alunos"))
```

- `.option(nome, valor)` ajusta um detalhe da escrita, do mesmo jeito que ajusta a leitura em `spark.read`.
- O valor vai como texto (`"true"`, verdadeiro), porque as opções de leitura e escrita são passadas como texto.

O resultado tem três linhas: Ana (8.5), Bruno (7.0, já com o UPDATE) e Caio (9.0, turma 2B). As linhas antigas recebem `null` (nulo, sem valor) na coluna `turma`, porque não tinham essa informação.

## Unity Catalog: quem pode ver o quê

Com centenas de pessoas acessando milhares de tabelas, surgem perguntas: quem pode ler a tabela de salários? De onde veio esta coluna? Quem apagou aquela tabela?

O **Unity Catalog (UC)** é a camada de **governança** que responde isso em um lugar só, para todos os **workspaces** da empresa. Um *workspace* (espaço de trabalho) é o ambiente do Databricks que você abre no navegador, com seus notebooks, jobs e clusters. Uma empresa costuma ter vários: um por time ou um por ambiente.

O que o Unity Catalog oferece:

- **Namespace de três níveis**: `catalogo.schema.objeto`, o endereço completo que você viu na primeira lição da trilha. Os objetos podem ser:
  - **tabelas**;
  - **views** (uma consulta salva com nome, que você usa como se fosse tabela, mas que não guarda dados próprios);
  - **volumes** (pastas de arquivos, como `/Volumes/main/default/raw`);
  - **funções** (cálculos reutilizáveis salvos no catálogo);
  - **modelos de ML** (modelos de machine learning treinados).
- **Permissões** em SQL. Exemplo: `GRANT SELECT ON TABLE main.default.alunos TO analistas`. Lê-se "conceda (`GRANT`) o direito de ler (`SELECT`) na tabela tal ao grupo `analistas`". Você estuda isso a fundo no módulo 7.
- **Linhagem** (*lineage*): rastreia automaticamente de quais tabelas e colunas cada tabela foi derivada.
- **Auditoria**: registra quem acessou o quê.
- **Descoberta**: busca, comentários e etiquetas (*tags*) em tabelas e colunas.

Acima dos catálogos fica o **metastore**: o "cadastro geral" que guarda a lista de catálogos, schemas, tabelas e permissões. Normalmente existe **um metastore por região de nuvem** (região é o local físico dos *data centers*, os prédios cheios de computadores da nuvem, como "São Paulo" ou "Leste dos EUA"), compartilhado pelos workspaces daquela região.

Para ver os catálogos que você pode acessar:

```sql
SHOW CATALOGS
```

O resultado é uma lista com um catálogo por linha. No simulador, aparecem `main` e `samples`.

Para ver as tabelas de um schema, use `SHOW TABLES IN catalogo.schema`. Aqui o comando SQL roda de dentro do Python, com `spark.sql` (que você já usou nas lições de PySpark):

```python
display(spark.sql("SHOW TABLES IN samples.padaria"))
```

Você verá uma linha por tabela do schema `padaria` (`avaliacoes`, `clientes`, `franquias` e `vendas`), com o nome do schema, o nome da tabela e uma coluna `isTemporary` que diz se ela é temporária.

O catálogo `hive_metastore`, que às vezes aparece, é o **legado**: o jeito antigo de cadastrar tabelas, herdado do Apache Hive (uma ferramenta de dados mais antiga) e usado antes do UC. Cada workspace tinha o seu, sem governança central. Projetos novos usam Unity Catalog.

## Control plane e compute plane

A prova pergunta onde cada coisa fica. Pense numa empresa de entregas: o **escritório** (control plane) recebe pedidos e organiza rotas; os **caminhões** (compute plane) fazem o trabalho pesado; a **mercadoria** (seus dados) fica no seu próprio depósito.

- **Control plane** (plano de controle): gerenciado pelo Databricks. Inclui a interface web, os notebooks, o agendador de jobs (que dispara programas nos horários marcados), o Unity Catalog e as APIs (*API* é o conjunto de comandos que um sistema oferece para outros programas o usarem: a "porta" por onde eles conversam com o Databricks).
- **Compute plane** (plano de computação): onde o Spark processa dados. Há dois tipos, que você vai ver em detalhe na próxima lição:
  - no **serverless**, as máquinas ficam na conta de nuvem do Databricks, e ele cuida de tudo;
  - no **clássico**, as máquinas ficam na **sua** conta de nuvem.
- **Dados**: no armazenamento em nuvem da sua empresa (S3, ADLS, GCS), em formato aberto. Se um dia a empresa sair do Databricks, os arquivos Parquet e o log Delta continuam lá, e outras ferramentas conseguem ler.

## Na vida real

Em entrevistas para engenheiro de dados, "explique o que é o Delta Lake" é pergunta clássica. Uma boa resposta tem três frases: "É uma camada de armazenamento sobre Parquet que adiciona um log de transações. Esse log dá ACID, time travel e controle de schema. Por isso dá para fazer MERGE, UPDATE e DELETE de forma confiável em um data lake."

(`DELETE` apaga linhas; `MERGE` junta numa só operação o "atualize se existir, insira se não existir". Os dois aparecem com calma no módulo 3.)

> **Pegadinha de prova:** o `_delta_log` é a fonte da verdade. Apagar arquivos Parquet "na mão" corrompe a tabela; use `DELETE`, `VACUUM` (o comando que apaga com segurança arquivos antigos fora da versão atual, visto no módulo 3) e `RESTORE`. E lembre: os dados ficam no armazenamento do cliente; o control plane guarda **metadados** (informações sobre os dados, como nomes de tabelas, schemas e permissões) e a interface, não os seus dados.

# @lesson id=d1-compute domain=1 title="Escolhendo o compute certo"

"Compute" é o conjunto de máquinas que roda seu código: o **cluster** que você conheceu na lição sobre como o Spark funciona (um driver coordenando vários executors). No Databricks você não compra máquinas. Você escolhe **um tipo de compute** e paga pelo tempo de uso, medido em **DBUs** (*Databricks Units*, unidades de processamento consumidas por hora; cada tipo de compute tem um preço por DBU).

Escolher o tipo errado é o erro mais caro que um engenheiro júnior comete, e a prova cobra isso diretamente.

Alguns termos que aparecem na lição:

- **Notebook**: o documento onde você escreve e roda código em células, como os exemplos deste app. A próxima lição fala dele em detalhe.
- **Job**: um programa (por exemplo, um notebook) agendado para rodar sozinho, sem ninguém clicando.
- **Pipeline**: uma sequência de etapas que leva o dado da origem até a tabela final, normalmente rodando como job.
- **Dashboard**: um painel com gráficos e números, atualizado a partir das tabelas.
- **Biblioteca**: código pronto, escrito por outras pessoas, que você instala e usa no seu programa.

## A pergunta certa: quem vai usar e como?

Antes de escolher, responda três perguntas:

1. **É interativo ou automático?** Uma pessoa explorando dados num notebook é diferente de um job que roda sozinho às 3h da manhã.
2. **É SQL puro ou Python/Spark?** Dashboards e analistas (quem faz perguntas de negócio aos dados) usam SQL; pipelines costumam usar PySpark.
3. **Quanto controle preciso?** Bibliotecas específicas, configurações do Spark, acesso a GPU (placa de vídeo, usada para acelerar machine learning)?

## Os tipos de compute

### Serverless (notebooks, jobs e pipelines)

*Serverless* quer dizer "sem servidor" do seu ponto de vista: as máquinas existem, mas quem cuida delas é o Databricks. Ele mantém um conjunto de máquinas sempre prontas. Seu código começa em **segundos**, sem configurar nada, e você paga só pelo uso. É o **padrão recomendado** hoje para quase tudo.

Limitações que caem na prova:

- Não tem **init scripts** (pequenos programas que rodam em cada máquina quando o cluster liga, para instalar ou configurar algo) nem bibliotecas **JAR** arbitrárias instaladas no cluster (JAR é o formato de pacote de bibliotecas escritas em Java ou Scala, duas outras linguagens de programação; o próprio Spark é escrito em Scala).
- Sem acesso completo ao `sparkContext` e à **API RDD** (lembre: API é o conjunto de comandos que um sistema oferece). RDD é a forma antiga e de baixo nível de trabalhar no Spark, anterior ao DataFrame; `sparkContext` é a porta de entrada dessa API antiga.
- Só algumas configurações do Spark (`spark.conf`, você vai ver logo abaixo) podem ser alteradas.
- Bibliotecas Python entram pelo ambiente do notebook ou com o comando `%pip install nome_da_biblioteca` (explicado na próxima lição).

### All-purpose compute (interativo)

*All-purpose* quer dizer "para todo uso". É um cluster que você cria, liga e compartilha com o time para **desenvolver**. Fica ligado enquanto alguém usa. É o **mais caro por DBU**. Use para explorar e desenvolver, nunca para produção agendada.

### Job compute

Um cluster **criado automaticamente quando o job começa e destruído quando termina**. Custa bem menos por DBU que o all-purpose. Era o padrão de produção antes do serverless e ainda é muito usado quando o job precisa de configurações que o serverless não permite.

### SQL Warehouse

Compute **só para SQL**: dashboards, ferramentas de **BI** (*Business Intelligence*, programas de relatórios e gráficos como Power BI e Tableau), o editor SQL do Databricks e analistas. É feito para atender muitas consultas ao mesmo tempo (consultas **concorrentes**).

Vem em três tipos: **Serverless** (recomendado: as máquinas ficam na conta do Databricks e ligam em segundos), **Pro** e **Classic** (as máquinas ficam na sua conta de nuvem e levam alguns minutos para ligar; o Pro tem mais recursos de desempenho que o Classic). Usa o motor **Photon** por padrão (o Photon é explicado mais abaixo).

### Compute de pipelines

Os Lakeflow Declarative Pipelines são um jeito de montar pipelines dizendo **o que** cada tabela deve conter, e deixando o Databricks cuidar de **como** executar (módulo 3). Eles gerenciam o próprio compute. Serverless é o recomendado.

## Resumo em uma tabela

| Situação | Escolha | Por quê |
|---|---|---|
| Explorar dados num notebook | Serverless ou all-purpose | Interativo; serverless liga em segundos |
| Job agendado de produção | Serverless jobs ou **job compute** | Paga só durante a execução; mais barato |
| Dashboard, BI, analista com SQL | **SQL Warehouse** | Feito para SQL concorrente e rápido |
| Job que precisa de JAR, init script ou config especial | Job compute clássico | Serverless não permite |
| Pipeline declarativo | Serverless do pipeline | Gerenciado automaticamente |

## Configurações do compute clássico

Quando você cria um cluster clássico (all-purpose ou job), estas opções importam:

- **Access mode** (modo de acesso):
  - *Standard* (antes chamado *shared*): vários usuários no mesmo cluster, com isolamento entre eles (um não enxerga os dados nem o código do outro). Funciona com Unity Catalog. É o padrão.
  - *Dedicated* (antes *single user*): atribuído a um usuário ou grupo. Necessário para alguns tipos de trabalho, como RDD, certas bibliotecas de machine learning e GPU.
- **Databricks Runtime (DBR)**: o "pacote" instalado no cluster, com uma versão do Spark e de várias bibliotecas. Em produção, use versões **LTS** (*Long Term Support*, suporte de longo prazo), que recebem correções por mais tempo.
- **Photon**: um motor de execução do Databricks, escrito na linguagem C++ (que roda direto no processador, sem a camada da JVM, a *Java Virtual Machine*, o programa que executa código Java e Scala e sobre o qual o Spark roda) e **vetorizado** (processa vários valores de uma coluna de uma vez, em vez de um por um). Acelera SQL e DataFrames sem mudar o código. Custa mais DBU por hora, mas costuma terminar tão mais rápido que sai mais barato.
- **Autoscaling** (escala automática): você define o mínimo e o máximo de *workers* (as máquinas que rodam os executors), e o Databricks adiciona ou remove máquinas conforme a carga.
- **Auto termination** (desligamento automático): desliga o cluster depois de X minutos sem uso. Sem isso, um cluster esquecido ligado no fim de semana vira conta alta na segunda.
- **Pools**: máquinas pré-aquecidas que reduzem o tempo de início de clusters clássicos (de minutos para segundos).
- **Cluster policies**: regras do administrador que limitam o que cada usuário pode criar (tamanho máximo, tipos de máquina, *tags* de custo obrigatórias para saber qual área pagou).

Dá para consultar parte disso direto do código. As configurações do Spark ficam em `spark.conf`, como um quadro de "nome da configuração → valor". O comando `spark.conf.get("nome")` lê o valor de uma delas:

```python
print("Versão do Spark:", spark.version)   # versão do Apache Spark
print("Runtime:", spark.conf.get("spark.databricks.clusterUsageTags.sparkVersion"))   # versão do Databricks Runtime
print("Partições de shuffle:", spark.conf.get("spark.sql.shuffle.partitions"))       # partições depois de um shuffle
```

Você verá três linhas: a versão do Spark, a versão do Databricks Runtime (algo como `16.4.x-scala2.12`, em que `16.4` é a versão e `scala2.12` é a versão da linguagem Scala usada por baixo) e o número de partições de shuffle, `200`. Os números exatos mudam conforme o cluster.

`spark.sql.shuffle.partitions` (padrão 200) é **quantas partições o Spark cria depois de um shuffle**: aquele `Exchange hashpartitioning(..., 200)` que você viu no plano da lição sobre o Spark. Ou seja, depois de um `groupBy`, o resultado fica dividido em 200 pedaços. No Databricks atual, um recurso chamado AQE (*Adaptive Query Execution*, execução adaptativa de consultas) ajusta esse número sozinho durante a execução (você o verá no módulo 3).

## Na vida real

Um cenário comum em empresa: o time desenvolve no all-purpose, agenda o notebook como job **no mesmo all-purpose** e esquece. O job roda todo dia num cluster caro que fica ligado 24 horas. A correção é mover o job para serverless ou job compute e ligar o auto termination no cluster interativo. Saber apontar isso numa entrevista mostra maturidade.

> **Pegadinha de prova:** job agendado em produção → **job compute** ou **serverless**, nunca all-purpose. Dashboard ou BI → **SQL Warehouse**. Precisa de init script ou JAR → **não** é serverless.

# @lesson id=d1-workspace domain=1 title="O dia a dia no Databricks: notebooks, dbutils e widgets"

Esta lição é sobre as ferramentas que você usa **todo dia** num emprego com Databricks: o notebook, os comandos mágicos, o `dbutils` e os widgets. A prova cobra pouco disso diretamente, mas quem não domina perde horas com coisas simples.

## O notebook

Um notebook é uma sequência de **células**. Cada célula:

- tem uma linguagem padrão (a do notebook, normalmente Python);
- roda separadamente, quando você clica para rodar;
- mostra a saída logo abaixo.

Todas as células de um notebook compartilham a mesma **sessão**, isto é, a mesma "memória". Uma **variável** (um nome que guarda um valor, criado com `=`, como `vendas = spark.table(...)`) criada na célula 1 continua existindo na célula 5.

Isso é ótimo para explorar e perigoso para produção. Se você rodar as células fora de ordem, o notebook pode funcionar na sua tela e falhar quando o job rodar de cima para baixo. **Antes de agendar um notebook, rode tudo do início numa sessão limpa.** No Databricks, isso é *Run all* depois de reiniciar o Python (reiniciar apaga todas as variáveis da memória, como se o notebook acabasse de abrir).

## Comandos mágicos

Os comandos mágicos começam com `%` e ficam na **primeira linha** de uma célula. Eles trocam a linguagem ou o comportamento daquela célula:

| Comando | O que faz |
|---|---|
| `%sql` | A célula vira SQL |
| `%python`, `%scala`, `%r` | Troca a linguagem da célula (Scala e R são outras linguagens de programação) |
| `%md` | Texto formatado em *Markdown* (um jeito simples de marcar títulos, negrito e listas), para documentar dentro do notebook |
| `%fs` | Atalho para comandos de arquivos (`%fs ls /Volumes/...`) |
| `%sh` | Comando de terminal (a "tela preta" do sistema operacional) no driver |
| `%pip` | Instala bibliotecas Python na sessão |
| `%run ./outro` | Executa outro notebook dentro deste, compartilhando as variáveis (`./outro` = o notebook `outro` que está na mesma pasta) |

### `%sql` passo a passo

Num notebook Python, basta pôr `%sql` na primeira linha e escrever SQL abaixo. Comece pelo mais simples: contar linhas.

```python
%sql
SELECT count(*) AS lojas
FROM samples.padaria.franquias
```

- `count(*)` é uma **função de agregação**: conta quantas linhas existem. O `*` quer dizer "linhas inteiras, sem olhar uma coluna específica".
- `AS lojas` dá o nome `lojas` à coluna do resultado. Sem ele, a coluna se chamaria `count(1)` ou parecido.

O resultado tem uma linha e uma coluna, `lojas`, com o total de franquias.

Agora, a mesma contagem **por estado**:

```python
%sql
SELECT estado, count(*) AS lojas
FROM samples.padaria.franquias
GROUP BY estado
ORDER BY lojas DESC
```

- `GROUP BY estado` separa as franquias em grupos, um por estado. O `count(*)` passa a contar as linhas **de cada grupo**.
- `ORDER BY lojas DESC` ordena pela coluna `lojas`, do maior para o menor (`DESC` = decrescente; sem ele, a ordem seria crescente).

O resultado tem uma linha por estado, com o número de lojas, começando pelo estado com mais lojas (no simulador, SP, com 4).

### `%fs` para olhar arquivos

```python
%fs ls /Volumes/main/default/raw
```

`ls` (de *list*) lista o conteúdo de uma pasta. O resultado é uma tabela com uma linha por item da pasta e as colunas `path` (caminho completo, que aparece com o prefixo `dbfs:`, o sistema de arquivos do Databricks), `name` (nome), `size` (tamanho em bytes; pastas aparecem com 0) e `modificationTime` (quando foi alterado, como um número de milissegundos).

Um notebook bem feito para o time começa com uma célula `%md` explicando o que ele faz, de onde lê, onde grava e quem é o responsável.

## dbutils: o canivete suíço

`dbutils` é um **objeto** (um "pacote" de comandos acessados com ponto, como `spark`) disponível em todo notebook do Databricks. Ele reúne utilitários que não fazem parte do Spark:

- `dbutils.fs`: arquivos (listar, copiar, mover, apagar, ler o começo de um arquivo).
- `dbutils.widgets`: parâmetros do notebook (explicados abaixo).
- `dbutils.secrets`: credenciais (senhas e chaves de acesso) guardadas com segurança, sem aparecer no código.
- `dbutils.jobs.taskValues`: passar valores entre as tarefas (etapas) de um job.
- `dbutils.notebook`: rodar outro notebook e sair com um valor.

### Trabalhando com arquivos num volume, passo a passo

Antes, uma peça de Python que vamos usar: a **f-string**. Um texto com a letra `f` antes das aspas pode ter variáveis entre chaves `{}`, que são trocadas pelo valor delas:

```python
pasta = "/Volumes/main/default/raw/tmp_aula"
print(f"{pasta}/ola.txt")   # o {pasta} vira o valor da variável pasta
```

Você verá `/Volumes/main/default/raw/tmp_aula/ola.txt`.

**Passo 1: criar a pasta e um arquivo.**

```python
dbutils.fs.mkdirs(pasta)                                     # cria a pasta (e as pastas do caminho, se faltarem)
dbutils.fs.put(f"{pasta}/ola.txt", "olá, arquivo", True)   # grava o texto no arquivo; True = sobrescrever se existir
```

- `mkdirs` vem de *make directories*, "crie pastas".
- `put(caminho, conteúdo, sobrescrever)` grava um texto num arquivo. O terceiro argumento é `True` (verdadeiro, em Python): se o arquivo já existir, ele é substituído. Com `False`, daria erro.

A saída é a mensagem `Wrote 13 bytes.` ("gravei 13 bytes", o tamanho do texto gravado: são 12 caracteres, mas letras acentuadas como o `á` ocupam 2 bytes) seguida de `True`, que confirma que a gravação deu certo.

**Passo 2: ler o arquivo.**

```python
print(dbutils.fs.head(f"{pasta}/ola.txt"))   # mostra o começo do arquivo
```

Você verá `olá, arquivo`.

**Passo 3: copiar e listar.**

```python
dbutils.fs.cp(f"{pasta}/ola.txt", f"{pasta}/copia.txt")   # cp = copy: copia de (origem) para (destino)
display(dbutils.fs.ls(pasta))                              # lista o que há na pasta
```

O resultado é uma tabela com dois arquivos, `copia.txt` e `ola.txt`, cada um com 13 bytes.

**Passo 4: apagar tudo.**

```python
dbutils.fs.rm(pasta, True)   # rm = remove; True = recursivo (apaga a pasta e tudo dentro dela)
```

A saída é `True`, que indica que a remoção deu certo.

`dbutils.fs.rm(pasta, True)` apaga a pasta e tudo dentro dela, **sem lixeira**: não dá para desfazer. Em volumes de produção, confira o caminho duas vezes.

## Widgets: notebooks com parâmetros

Um **parâmetro** é um valor que muda a cada execução sem você editar o código, como a data a processar. **Widgets** são campos de entrada que aparecem no topo do notebook para receber esses valores. Servem para duas coisas:

- deixar alguém escolher um valor ao rodar à mão;
- receber os **parâmetros de um job**: o job preenche o widget que tem o mesmo nome.

```python
# cria os campos no topo do notebook
dbutils.widgets.text("data_ref", "2025-03-01", "Data de referência")   # campo de texto livre
dbutils.widgets.dropdown("ambiente", "dev", ["dev", "prod"])           # lista de opções

# lê o valor atual de cada campo
data_ref = dbutils.widgets.get("data_ref")
ambiente = dbutils.widgets.get("ambiente")
print(f"Processando {data_ref} em {ambiente}")
```

O que cada parte faz:

- `dbutils.widgets.text(nome, valor_padrao, rotulo)`: cria um campo de texto. O **nome** (`data_ref`) é como o código e o job se referem a ele. O **valor padrão** é usado quando ninguém informa outro. O **rótulo** é o texto que aparece na tela, ao lado do campo.
- `dbutils.widgets.dropdown(nome, valor_padrao, opcoes)`: cria uma lista de escolha. As opções vão numa **lista** Python, entre colchetes: `["dev", "prod"]`.
- `dbutils.widgets.get(nome)`: lê o valor atual do campo, sempre como texto.
- `dev` e `prod` são nomes comuns de **ambientes**: *dev* (desenvolvimento, onde se testa) e *prod* (produção, o de verdade).

Você verá `Processando 2025-03-01 em dev`, porque ninguém informou outros valores e valeram os padrões. Com isso, o mesmo notebook roda em dev (padrão) e em prod (quando o job envia `ambiente = prod`).

## SQL com parâmetros, sem concatenar texto

**Concatenar** é emendar textos. Um erro comum é montar o SQL emendando um valor no meio do texto, por exemplo com uma f-string:

```python
uf = "SP"
consulta = f"SELECT nome, cidade FROM samples.padaria.franquias WHERE estado = '{uf}'"
print(consulta)   # mostra o texto que seria enviado ao banco
```

Você verá a consulta montada: `... WHERE estado = 'SP'`. Funciona, mas tem dois problemas:

- **Quebra com aspas no valor.** Se o valor for `D'Ávila`, a aspa do meio fecha o texto SQL antes da hora, e a consulta dá erro.
- **Abre espaço para SQL injection** (injeção de SQL). Se o valor vem de alguém de fora, a pessoa pode digitar um pedaço de SQL e mudar o sentido da consulta. Se ela digitar `' OR '1'='1`, o filtro montado vira `WHERE estado = '' OR '1'='1'`. `OR` quer dizer "ou": basta uma das condições ser verdadeira. Como `'1'='1'` é sempre verdadeiro, toda linha passa no filtro, e a consulta devolve tudo.

A forma certa é usar **marcadores de parâmetro**:

```python
uf = "SP"
display(spark.sql(
    "SELECT nome, cidade FROM samples.padaria.franquias WHERE estado = :uf",   # :uf é um marcador
    args={"uf": uf}))                                                           # valor de cada marcador
```

O que cada parte faz:

- `:uf` dentro do SQL é um **marcador**: um lugar reservado para um valor, que o Spark preenche depois.
- `args=...` é um **argumento nomeado**: em vez de depender da posição, você diz o nome do argumento (`args`) antes do `=`.
- `{"uf": uf}` é um **dicionário** Python: pares `"chave": valor` entre chaves. Aqui ele diz "o marcador `uf` vale o que está na variável `uf`".
- A chamada foi quebrada em várias linhas só para caber na tela. O Python entende que o comando continua enquanto houver um parêntese aberto.

O Spark troca `:uf` pelo valor de forma segura, tratando-o sempre como um **valor** (aqui, o texto `SP`), nunca como pedaço de SQL. O resultado tem 4 linhas, uma por franquia do estado de São Paulo (SP), com o nome e a cidade de cada uma.

## Na vida real

Um notebook de produção típico tem esta forma:

1. célula `%md` com a descrição;
2. célula de widgets com valores padrão;
3. célula de *imports* (as linhas `from ... import ...`, que trazem bibliotecas, como o `F` das lições anteriores) e de configuração;
4. células de transformação;
5. uma célula final que grava o resultado e registra quantas linhas foram processadas.

Quem lê entende em um minuto o que ele faz.

> **Pegadinha de prova:** `%run` executa outro notebook **no mesmo contexto**: as variáveis e funções dele passam a existir no seu notebook. `dbutils.notebook.run` roda o outro notebook **separado**, numa execução própria, e só devolve um valor de saída. Parâmetros de job chegam como widgets. `%pip` reinicia o Python, e as variáveis criadas antes se perdem: por isso, ponha o `%pip` no começo do notebook.
# @lesson id=d2-arquivos domain=2 title="Lendo arquivos: spark.read, read_files e consultas diretas"

Quase todo pipeline começa do mesmo jeito: **arquivos brutos** chegam de algum lugar (exportação de um sistema, um parceiro, um app) e você precisa transformá-los em tabelas. Esta lição ensina a ler arquivos com segurança e a entender o que pode dar errado.

Três palavras que vão aparecer o tempo todo neste domínio:

- **Pipeline** (em português, "tubulação"): a sequência de passos que leva o dado da origem até a tabela final, como uma linha de montagem.
- **Ingestão**: o primeiro passo do pipeline, que é trazer o dado de fora para dentro da plataforma.
- **Bronze, silver e gold**: os nomes que o Databricks dá às camadas de um pipeline (a chamada *arquitetura medalhão*). A **bronze** guarda o dado como chegou, sem mexer. A **silver** guarda o dado limpo e com tipos corretos. A **gold** guarda os resumos prontos para relatórios. Este domínio cuida principalmente da bronze.

## Os dois formatos de arquivo mais comuns: CSV e JSON

Antes de ler arquivos, vale saber como eles são por dentro. Os dois formatos de texto que você mais vai ver são estes.

**CSV** (*comma-separated values*, "valores separados por vírgula") é uma planilha escrita em texto puro. Cada linha do arquivo é uma linha da tabela, e os valores são separados por um caractere, normalmente a vírgula. A primeira linha costuma trazer os nomes das colunas (o **cabeçalho**, ou *header*):

```text
id_cliente,nome,cidade
1,Bruno Almeida,Rio de Janeiro
2,Carla Pereira,Belo Horizonte
```

**JSON** (*JavaScript Object Notation*) é um formato de texto para guardar **objetos**: conjuntos de pares `"campo": valor`, entre chaves `{ }`. Os valores podem ser texto (entre aspas), números, `true`/`false`, `null` (que significa "sem valor") ou até outras estruturas:

```text
{"id": 1, "nome": "Ana", "endereco": {"cidade": "Recife"}, "tags": ["promo", "app"]}
```

Leia esse exemplo assim: o objeto tem um `id` (número 1), um `nome` (texto "Ana"), um `endereco` que é **outro objeto** dentro do primeiro (com o campo `cidade`) e `tags`, que é uma **lista** de valores, entre colchetes `[ ]`. Essas estruturas uma dentro da outra são chamadas de **aninhadas**. É isso que o CSV não consegue representar e o JSON consegue.

## Onde os arquivos ficam: volumes

No Unity Catalog, arquivos que **não são tabelas** (CSV, JSON, imagens, PDFs) ficam em **volumes**. Um volume é uma pasta governada: tem dono e permissões próprias (`READ VOLUME` para ler, `WRITE VOLUME` para gravar, concedidas com `GRANT`, como as permissões de tabela) e um endereço no mesmo padrão de três níveis:

```text
/Volumes/<catalogo>/<schema>/<volume>/<caminho dentro do volume>
/Volumes/main/default/raw/clientes/clientes.csv
```

A primeira linha é o molde: cada trecho entre `<` e `>` deve ser trocado pelo nome real. A segunda linha é um exemplo preenchido: catálogo `main`, schema `default`, volume `raw`, e dentro dele a pasta `clientes` com o arquivo `clientes.csv`.

Neste simulador, o volume `main.default.raw` já tem arquivos de exemplo. `dbutils.fs.ls` (de *list*, listar) mostra o que há dentro de uma pasta:

```python
display(dbutils.fs.ls("/Volumes/main/default/raw"))
```

O resultado é uma tabela com uma linha por item da pasta: o caminho completo (`path`), o nome (`name`, com `/` no fim quando é uma subpasta), o tamanho em bytes (`size`) e a data da última modificação (`modificationTime`, contada em milissegundos desde 1970, o jeito padrão dos computadores guardarem datas).

Antes de ler um arquivo com Spark, **olhe o conteúdo bruto**. Isso evita metade dos problemas: você descobre o separador, se há cabeçalho, como as datas estão escritas.

```python
print(dbutils.fs.head("/Volumes/main/default/raw/clientes/clientes.csv", 300))
```

O que cada parte faz:

- `dbutils.fs.head(caminho, 300)`: lê o **começo** do arquivo (*head* é "cabeça"). O segundo valor, `300`, é o máximo de bytes a ler (um byte é, grosso modo, uma letra). Sem ele, o padrão é 65.536 bytes.
- `print(...)`: escreve um texto na saída da célula, do jeito que ele é. Use `print` para textos e `display` para tabelas e DataFrames.

Você verá a primeira linha com os nomes das colunas (`id_cliente,nome,email,...`) e algumas linhas de clientes, separadas por vírgula. O aviso `[Truncated to first 300 bytes]` só diz que a leitura foi cortada nos 300 bytes pedidos.

## Ler arquivos com o DataFrameReader

`spark.read` devolve um **DataFrameReader**, um "configurador de leitura". Pense num formulário: você preenche o formato, marca as opções e, no fim, entrega o endereço do arquivo. Em código, cada passo é um **método** (um comando ligado a um objeto, chamado com ponto):

- `.format("csv")`: qual é o tipo do arquivo.
- `.option("nome", "valor")`: uma opção de leitura. Pode haver várias, uma depois da outra.
- `.load(caminho)`: onde está o arquivo. É aqui que a configuração termina e o DataFrame é criado.

Vamos montar a leitura aos poucos, para ver o efeito de cada opção.

### Passo 1: só o formato

```python
cru = spark.read.format("csv").load("/Volumes/main/default/raw/clientes/clientes.csv")
display(cru.limit(3))
```

Repare no resultado: as colunas se chamam `_c0`, `_c1`, `_c2`… (de *column* 0, 1, 2), e a primeira linha da tabela é o próprio cabeçalho (`id_cliente`, `nome`…), tratado como se fosse um cliente. O Spark não sabe que a primeira linha é especial.

### Passo 2: avisar que há cabeçalho

```python
com_header = (spark.read
    .format("csv")
    .option("header", "true")     # a 1ª linha tem os nomes das colunas
    .load("/Volumes/main/default/raw/clientes/clientes.csv"))

com_header.printSchema()
```

Os parênteses em volta de tudo servem só para poder quebrar o comando em várias linhas, um método por linha, o que facilita a leitura. O texto depois de `#` é um **comentário**: o Python ignora, é só uma anotação para quem lê.

Agora as colunas têm nome. Mas o `printSchema` mostra **todas** como `string`, até `id_cliente` e `data_cadastro`. Isso acontece porque CSV é texto puro e não carrega tipos.

### Passo 3: pedir para adivinhar os tipos

```python
clientes = (spark.read
    .format("csv")                  # tipo de arquivo
    .option("header", "true")       # a 1ª linha tem os nomes das colunas
    .option("inferSchema", "true")  # o Spark tenta adivinhar os tipos
    .load("/Volumes/main/default/raw/clientes/clientes.csv"))

clientes.printSchema()
display(clientes.limit(5))
```

Agora o schema mostra `id_cliente: integer` (número inteiro) e `data_cadastro: date` (data), e o resto como `string`. O `nullable = true` ao lado de cada coluna quer dizer "esta coluna aceita valores vazios (nulos)". Abaixo, a tabela mostra os cinco primeiros clientes.

Resumo das duas opções, e por que importam:

- `header`: sem ele, o Spark trata a linha de cabeçalho como dado e chama as colunas de `_c0`, `_c1`…
- `inferSchema`: sem ele, **todas** as colunas de um CSV viram `string`, porque CSV é texto puro e não carrega tipos. Com ele, o Spark lê os dados uma vez a mais para adivinhar os tipos.

Por que `"true"` está entre aspas? Porque o Spark guarda todas as opções de leitura como texto, e o costume no `.option` é escrevê-las assim. Você vai ver logo abaixo outro jeito de escrever, em que se usa `True` (sem aspas, com T maiúsculo), que é o valor verdadeiro do próprio Python.

### Por que, em produção, você declara o schema

`inferSchema` é cômodo para explorar, mas tem três problemas: lê os dados duas vezes (lento em arquivos grandes), pode adivinhar errado (um CEP `01310` vira o número `1310`), e o schema pode mudar sem aviso de um dia para o outro. Em produção, você **declara** o schema.

A forma mais simples é uma **string DDL**: um texto com a lista `nome TIPO`, separada por vírgulas, no mesmo formato das colunas de um `CREATE TABLE`. (DDL, *Data Definition Language*, é o nome da parte do SQL que define estruturas, como `CREATE TABLE`.)

Este arquivo de produtos usa `;` como separador (comum em sistemas brasileiros, porque a vírgula é separador decimal):

```python
# 1. o schema como texto, guardado numa variável chamada schema
schema = "id_produto INT, nome STRING, categoria STRING, preco DOUBLE"

# 2. leitura com o atalho .csv(...), passando as opções pelo nome
produtos = spark.read.csv(
    "/Volumes/main/default/raw/produtos",   # caminho de uma PASTA
    schema=schema,                          # usa o schema declarado acima
    sep=";",                                # separador é ponto e vírgula
    header=True)                            # há cabeçalho (True do Python)

produtos.printSchema()
display(produtos)
```

O que cada parte faz:

- `schema = "..."`: guarda o texto numa **variável** (um nome que aponta para um valor), para usar logo abaixo.
- `spark.read.csv(...)`: é um **atalho** para `spark.read.format("csv").load(...)`. Existe também `.json(...)` e `.parquet(...)`.
- `schema=schema`, `sep=";"`, `header=True`: são **argumentos nomeados**, no formato `nome=valor`. O nome à esquerda é o da opção; o valor à direita é o que você passa. Em `schema=schema`, o da esquerda é o nome da opção e o da direita é a variável criada na linha 1.

O resultado é a tabela de 12 produtos, com `id_produto` inteiro e `preco` decimal, exatamente como você declarou.

Repare que o caminho é a **pasta**, não o arquivo. O Spark lê todos os arquivos dentro dela como uma tabela só. É assim que se lê um dia inteiro de exportações de uma vez.

### JSON

O Spark espera, por padrão, **um objeto JSON por linha** do arquivo (formato chamado *JSON Lines*), como no exemplo do começo da lição. Muitos sistemas, porém, exportam um JSON "bonito", com um objeto espalhado em várias linhas:

```text
[
  {
    "evento_id": "ev-001",
    "usuario": {"id": 1, "nome": "Bruno"}
  }
]
```

Para esse caso, use a opção `multiLine` ("várias linhas"):

```python
eventos = spark.read.option("multiLine", "true").json("/Volumes/main/default/raw/eventos/eventos.json")
eventos.printSchema()
```

Note no schema que JSON **traz estrutura**:

- `usuario: struct`: virou um **struct** (estrutura), uma coluna com campos dentro (`id`, `nome` e até outro struct, `dispositivo`). As linhas com `|--` mais para a direita são os campos de dentro.
- `tags: array`: virou um **array** (lista); `element: string` diz que cada item da lista é um texto.
- `long`: é o nome que o `printSchema` usa para inteiro grande, o mesmo que `BIGINT`.

Você aprende a navegar nisso na lição de dados semiestruturados.

## Ler arquivos em SQL

Em SQL há dois jeitos.

**`read_files`** é a função recomendada. Aceita as mesmas opções e infere o schema:

```sql
SELECT * FROM read_files('/Volumes/main/default/raw/pedidos', format => 'json') LIMIT 5
```

O que cada parte faz:

- `read_files(...)`: uma função que lê arquivos e se comporta como uma tabela, por isso aparece no lugar do nome da tabela, depois do `FROM`.
- O primeiro valor é o caminho (aqui, uma pasta).
- `format => 'json'`: um **argumento nomeado** em SQL. A seta `=>` liga o nome da opção ao valor, como o `=` dos argumentos nomeados em Python.

Você verá 5 pedidos, com colunas como `id_pedido`, `status`, `valor_total` e `itens`. A coluna `itens` é uma lista, entre colchetes, e cada item aparece entre chaves só com os valores, sem os nomes dos campos: `[{1, 3, 18.9}]` quer dizer "um item: produto 1, quantidade 3, preço 18.9".

**Consulta direta pelo caminho**, com o formato antes do caminho, que fica entre **crases** (o acento grave, `` ` ``). Útil para uma olhada rápida. Primeiro, o jeito mais simples:

```sql
SELECT count(*) AS linhas
FROM json.`/Volumes/main/default/raw/pedidos`
```

`json.` diz o formato; o caminho vai entre crases porque tem barras, que não são permitidas num nome comum de tabela. O resultado é uma linha com o total de pedidos de todos os arquivos da pasta.

Agora, quantas linhas vieram de **cada arquivo**:

```sql
SELECT _metadata.file_name AS arquivo, count(*) AS linhas
FROM json.`/Volumes/main/default/raw/pedidos`
GROUP BY ALL
```

O resultado tem uma linha por arquivo (`pedidos_001.json`, `pedidos_002.json`) e quantas linhas cada um tem.

O que há de novo aqui:

- `_metadata` é uma **coluna oculta** disponível em toda leitura de arquivo: traz o nome do arquivo (`file_name`), o caminho (`file_path`), o tamanho (`file_size`) e a data de modificação (`file_modification_time`). Ela só aparece se você pedir pelo nome.
- O ponto em `_metadata.file_name` quer dizer "o campo `file_name` de dentro de `_metadata`" (a mesma ideia de navegar num struct).
- `GROUP BY ALL` agrupa por todas as colunas do `SELECT` que não são agregações (aqui, só `arquivo`). Economiza digitação: é o mesmo que escrever `GROUP BY _metadata.file_name`.

Na prática, guardar `_metadata.file_path` na tabela bronze é um hábito valioso: quando um dado estranho aparecer, você sabe de qual arquivo ele veio.

## Quando o arquivo vem quebrado

Arquivos reais vêm com problemas: um valor de texto onde deveria haver número, uma linha cortada, JSON inválido. Veja este arquivo propositalmente sujo:

```python
print(dbutils.fs.head("/Volumes/main/default/raw/sujos/registros.json"))
```

Há um `"valor": "abc"` (texto onde se esperava número), uma data em formato brasileiro (`06/01/2025`), uma linha com um campo a mais (`"extra"`) e uma linha que nem é JSON válido (`{id: 5, valor: 1}`, sem as aspas obrigatórias nos nomes dos campos). O Spark tem três **modos** para lidar com linhas que não consegue ler, escolhidos com `.option("mode", ...)`:

| Modo | O que faz com a linha ruim | Quando usar |
|---|---|---|
| `PERMISSIVE` (padrão) | Mantém a linha, põe `null` no que não deu e guarda o texto original em `_corrupt_record` | Bronze: nunca perder dado |
| `DROPMALFORMED` | Descarta a linha silenciosamente | Raramente; você perde dados sem saber |
| `FAILFAST` | Interrompe a leitura com erro | Quando dado ruim deve parar tudo |

```python
sujo = spark.read.option("mode", "PERMISSIVE").json("/Volumes/main/default/raw/sujos")
display(sujo)
```

Como ler o resultado:

- As colunas aparecem em ordem alfabética (`data`, `extra`, `id`, `valor`), porque o Spark montou o schema juntando os campos de todas as linhas, mais a coluna `_corrupt_record`.
- `extra` existe para todas as linhas, mas só a linha do id 4 tem valor; nas outras, `null`.
- Como uma linha trazia `"abc"`, o Spark concluiu que `valor` precisa ser **texto** (é o único tipo em que cabem `10.5` e `"abc"`), e por isso o `abc` aparece como está. A data brasileira também aparece como texto.
- A linha inválida (`{id: 5, valor: 1}`) aparece com tudo `null`, exceto `_corrupt_record`, que guarda o texto original.
- O id 6 aparece duas vezes, uma delas com `valor` nulo. Não é erro de leitura: o arquivo traz assim (o `null` está escrito no próprio JSON). Duplicatas e nulos são problemas de **qualidade**, que a leitura não resolve; você os trata depois, ao montar a silver.

Você pode separar essas linhas numa tabela de **quarentena** (uma tabela à parte, só para dados suspeitos) e investigar depois, sem travar o pipeline.

## Na vida real

O fluxo típico de quem recebe um arquivo novo:

1. Olhar o bruto (`dbutils.fs.head`).
2. Ler com `inferSchema` só para explorar.
3. Escrever o schema definitivo à mão.
4. Ler com schema explícito e modo `PERMISSIVE`, guardando `_metadata.file_path`.
5. Gravar como tabela bronze.

> **Pegadinha de prova:** CSV sem `inferSchema` e sem schema → tudo `string`. `inferSchema` lê os dados duas vezes. JSON com vários objetos formatados em várias linhas precisa de `multiLine`. `_metadata` só aparece se for selecionada.

# @lesson id=d2-ctas-copy domain=2 title="CTAS e COPY INTO (ingestão em lote incremental)"

Ler um arquivo num DataFrame é temporário: quando o notebook fecha, o DataFrame some. Para que o dado fique disponível para todo mundo, você grava numa **tabela**. Esta lição mostra dois jeitos de fazer isso em SQL e, principalmente, o problema que o segundo resolve.

## CTAS: criar uma tabela a partir de uma consulta

**CTAS** é a sigla de `CREATE TABLE AS SELECT`. Você escreve uma consulta e o resultado vira uma tabela nova. O schema da tabela vem **da consulta**.

```sql
CREATE OR REPLACE TABLE main.default.clientes_bronze AS   -- cria (ou substitui) a tabela
SELECT *,                                                 -- todas as colunas do arquivo
       current_timestamp()      AS ingerido_em,           -- + data e hora de agora
       _metadata.file_name      AS arquivo_origem         -- + nome do arquivo de origem
FROM read_files('/Volumes/main/default/raw/clientes/clientes.csv',
                format => 'csv', header => true)          -- lê o CSV, com cabeçalho
```

Em SQL, o texto depois de `--` é um comentário: o banco ignora.

O que cada parte faz:

- `CREATE OR REPLACE TABLE nome AS`: cria a tabela; se ela já existir, substitui o conteúdo.
- `SELECT *,`: o `*` quer dizer "todas as colunas". A vírgula depois dele indica que vêm mais colunas além dessas.
- `current_timestamp()`: uma função que devolve a data e a hora do momento em que o comando roda. Os parênteses ficam vazios porque ela não precisa de nenhum valor de entrada.
- `read_files(..., format => 'csv', header => true)`: lê o arquivo, com dois argumentos nomeados: o formato e o aviso de que há cabeçalho.

A célula não mostra linhas: ela só responde que deu certo. Repare nas duas colunas extras. `ingerido_em` registra quando o dado entrou; `arquivo_origem` registra de onde veio. Essas colunas de **auditoria** (que servem para rastrear a origem do dado) são padrão em tabelas bronze.

Para conferir o schema que a tabela ganhou:

```sql
DESCRIBE TABLE main.default.clientes_bronze
```

O resultado lista uma linha por coluna da tabela, com o nome (`col_name`), o tipo (`data_type`) e um comentário (`comment`, vazio aqui). No fim da lista aparecem as colunas de auditoria: `ingerido_em` como `timestamp` e `arquivo_origem` como `string`.

Neste simulador, a lista também traz uma linha `_metadata`, com um tipo `struct<...>` comprido. É uma diferença do simulador: no Databricks real, `SELECT *` **não** inclui a coluna oculta `_metadata`, como você viu na lição anterior; ela só entra na tabela se for pedida pelo nome.

Detalhes que a prova cobra:

- CTAS **não** aceita declarar colunas (`CREATE TABLE t (id INT) AS SELECT…` é erro). Para controlar tipos, use `CAST` no `SELECT`. `CAST(valor AS tipo)` converte um valor para outro tipo; por exemplo, `CAST(id_cliente AS BIGINT) AS id_cliente`.
- `CREATE OR REPLACE` substitui a tabela inteira, mas **mantém o histórico** (é uma nova versão Delta, e dá para voltar com time travel). Já `DROP TABLE` (apagar a tabela) seguido de `CREATE` apaga o histórico.
- `CREATE TABLE IF NOT EXISTS … AS SELECT` ("crie se não existir") não faz nada se a tabela já existir.

## O problema da carga incremental

Imagine: todo dia chega um arquivo novo de vendas na pasta. Você precisa carregar **só o arquivo novo**. Carga **incremental** é exatamente isso: a cada execução, trazer só o que é novo.

Que ferramentas você tem até aqui?

- CTAS todo dia: relê a pasta inteira (cada vez mais lenta).
- `INSERT INTO tabela SELECT ... FROM read_files(pasta)`, que acrescenta o resultado da consulta à tabela: como lê a pasta toda, **duplica** os dados de ontem.

Você precisaria guardar uma lista de "arquivos já carregados" e consultá-la. É exatamente isso que o `COPY INTO` faz sozinho.

## COPY INTO: carga idempotente

`COPY INTO` carrega arquivos de uma pasta para uma tabela e **lembra quais arquivos já carregou**. Rodar de novo pula os já processados. Essa propriedade tem nome: **idempotência**, ou seja, executar uma vez ou dez vezes dá o mesmo resultado. Em engenharia de dados, idempotência é ouro: se um job falha e é reexecutado, não duplica nada.

A célula abaixo tem **dois comandos**. Em SQL, o ponto e vírgula `;` separa um comando do outro, e eles rodam em sequência:

```sql
CREATE TABLE IF NOT EXISTS main.default.vendas_bronze;

COPY INTO main.default.vendas_bronze
FROM '/Volumes/main/default/raw/vendas_csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true')
```

O que cada parte faz:

- `CREATE TABLE IF NOT EXISTS main.default.vendas_bronze;`: cria a tabela de destino, vazia, só se ela ainda não existir.
- `COPY INTO tabela`: a tabela que vai receber os dados.
- `FROM 'pasta'`: a pasta de onde vêm os arquivos.
- `FILEFORMAT = CSV`: o formato dos arquivos.
- `FORMAT_OPTIONS (...)`: opções de **leitura** dos arquivos, as mesmas do `spark.read`. Cada opção é escrita como `'nome' = 'valor'`, entre aspas simples, separadas por vírgula.
- `COPY_OPTIONS (...)`: opções do **próprio comando**, no mesmo formato. Aqui, `mergeSchema`, explicado logo abaixo.

Leia o resultado: uma linha com três números. `num_affected_rows` e `num_inserted_rows` mostram quantas linhas entraram (30, dos dois primeiros arquivos), e `num_skipped_corrupt_files` mostra quantos arquivos foram pulados por estarem corrompidos (0). **Rode a célula acima de novo.** Desta vez, `num_inserted_rows = 0`: os dois arquivos já tinham sido carregados.

Agora simule a chegada do arquivo de março. `lab.chegar_arquivo` é um utilitário deste simulador (não existe no Databricks real) que move o próximo arquivo da fila para o volume:

```python
lab.chegar_arquivo("vendas_csv")
```

A saída avisa qual arquivo chegou (`vendas_2025_03.csv`) e quantos ainda estão na fila (`Pendentes`), e por fim mostra, entre colchetes, a lista com o caminho do arquivo que chegou.

Rode o `COPY INTO` mais uma vez: só as linhas do arquivo novo entram.

### Por que `mergeSchema` está ali

`CREATE TABLE IF NOT EXISTS main.default.vendas_bronze;` sem colunas cria uma tabela Delta **vazia e sem schema**. No primeiro `COPY INTO`, o schema dos arquivos precisa ser "fundido" na tabela, e isso exige `'mergeSchema' = 'true'`. Também é o que permite aceitar uma coluna nova que apareça nos arquivos meses depois.

### Opções úteis

- `PATTERN = 'vendas_2025_0[1-3].csv'`: carrega só arquivos cujo nome bate com o padrão. Os colchetes `[1-3]` significam "um caractere qualquer de 1 a 3"; então o padrão aceita `vendas_2025_01.csv`, `..._02.csv` e `..._03.csv`. Outro símbolo comum é `*`, que significa "qualquer sequência de caracteres" (`'*.csv'` pega todos os CSV).
- `FILES = ('vendas_2025_01.csv')`: lista arquivos específicos, pelo nome.
- `COPY_OPTIONS ('force' = 'true')`: ignora a memória e recarrega tudo. **Gera duplicatas**; use só se souber o que está fazendo.

`PATTERN` e `FILES` entram logo depois do `FILEFORMAT`, antes das opções. Por exemplo:

```sql
COPY INTO main.default.vendas_bronze
FROM '/Volumes/main/default/raw/vendas_csv'
FILEFORMAT = CSV
PATTERN = 'vendas_2025_0[1-3].csv'          -- só jan, fev e mar
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true')
```

O `PATTERN` só escolhe **quais** arquivos olhar; a memória de arquivos já carregados continua valendo. Por isso, se o arquivo de março ainda não tinha sido carregado, a resposta mostra as 15 linhas dele entrando; se já tinha, mostra 0.

## COPY INTO ou Auto Loader?

Os dois fazem carga incremental de arquivos. O **Auto Loader**, tema da próxima lição, é a alternativa em Python: ele observa a pasta como um **stream** (um fluxo contínuo de dados) e anota o progresso num **checkpoint** (uma pasta de controle). Os dois termos são explicados lá. Por ora, veja a diferença de escala e de modelo:

| | COPY INTO | Auto Loader |
|---|---|---|
| Linguagem | SQL | Python (ou SQL em pipelines) |
| Escala recomendada | Milhares de arquivos | Milhões de arquivos |
| Modelo | Comando em lote que você reexecuta | Stream com checkpoint |
| Evolução de schema | `mergeSchema` | Inferência e evolução automáticas |

Regra prática: começou simples e em SQL, COPY INTO resolve. Muitos arquivos, chegada contínua ou schema que muda com frequência: Auto Loader.

## Na vida real

Um uso comum: um parceiro deposita um CSV por dia num volume, e um job agendado roda o mesmo `COPY INTO` toda manhã. Se o job falhar e alguém rodar de novo, nada é duplicado. O CTAS fica para tabelas que você recria inteiras, como uma bronze de clientes reconstruída a partir de uma exportação completa.

> **Pegadinha de prova:** COPY INTO é **idempotente**: arquivos já carregados são pulados. Tabela criada sem colunas precisa de `mergeSchema` no primeiro COPY INTO. `force = true` recarrega tudo e duplica.

# @lesson id=d2-autoloader domain=2 title="Auto Loader (cloudFiles)"

O **Auto Loader** é a ferramenta do Databricks para ingerir arquivos que **chegam continuamente** numa pasta, processando só os novos, em qualquer escala. É o padrão de mercado para a camada bronze e um dos temas mais cobrados na prova.

## A ideia em uma frase

Auto Loader é um **stream** (fluxo contínuo) cuja origem é uma pasta de arquivos. Cada arquivo novo que aparece na pasta é processado **exatamente uma vez**, e o registro de quais arquivos já foram processados fica num **checkpoint**.

Analogia: pense num carteiro que passa todo dia na mesma caixa de correio. Ele leva só as cartas novas e anota num caderno quais já levou. O caderno é o checkpoint: se o carteiro faltar um dia, no seguinte ele consulta o caderno e continua de onde parou.

Você vai ver Structured Streaming (o motor de streaming do Spark) a fundo na próxima lição. Por enquanto, basta saber três coisas:

- `spark.readStream` em vez de `spark.read`: lê como fluxo, ou seja, o Spark continua de olho na origem para pegar o que chegar depois.
- `.writeStream` em vez de `.write`: grava como fluxo, acrescentando ao destino o que for chegando.
- O **checkpoint** é uma pasta onde o Spark anota o progresso. É ele que garante que nada seja processado duas vezes, nem pulado.

## Anatomia de um Auto Loader

O código abaixo é um comando só, encadeado: a primeira metade (`readStream` até `load`) descreve **de onde ler**; a segunda (`writeStream` até `toTable`) descreve **para onde gravar**. Os parênteses em volta permitem quebrar as linhas, e os números nos comentários batem com a lista logo depois.

```python
(spark.readStream
   .format("cloudFiles")                                    # 1. isto é Auto Loader
   .option("cloudFiles.format", "json")                     # 2. formato dos arquivos
   .option("cloudFiles.schemaLocation",                     # 3. onde guardar o schema inferido
           "/Volumes/main/default/raw/_chk/al_pedidos/schema")
   .load("/Volumes/main/default/raw/pedidos")               # 4. pasta monitorada
 .writeStream
   .option("checkpointLocation",                            # 5. onde guardar o progresso
           "/Volumes/main/default/raw/_chk/al_pedidos/chk")
   .option("mergeSchema", "true")                           # 6. a tabela aceita colunas novas
   .trigger(availableNow=True)                              # 7. processa o que há e para
   .toTable("main.default.al_pedidos"))                     # 8. tabela de destino
```

Linha a linha:

1. `format("cloudFiles")`: é o nome técnico do Auto Loader. Na prova, "cloudFiles" = Auto Loader.
2. `cloudFiles.format`: o formato real dos arquivos: json, csv, parquet, avro (outro formato binário, comum em sistemas de eventos), text (texto puro, uma linha por registro) e outros.
3. `cloudFiles.schemaLocation`: o Auto Loader infere o schema e **salva** nesta pasta, para não precisar inferir de novo a cada execução e para controlar a evolução. É **obrigatório** quando você não informa o schema.
4. A pasta que será observada.
5. `checkpointLocation`: o progresso do stream. Cada stream tem o **seu** checkpoint.
6. `mergeSchema` na escrita: deixa a tabela Delta de destino aceitar colunas novas quando o schema dos arquivos evoluir (é a mesma opção que você viu na escrita de tabelas Delta). Sem isso, a evolução para no destino com erro de *schema mismatch* (schema incompatível).
7. `trigger(availableNow=True)`: o *trigger* (gatilho) diz quando o stream roda. `availableNow=True` ("o que estiver disponível agora") processa todos os arquivos pendentes e **encerra**. Isso transforma o stream num "lote incremental" que você agenda num job (por exemplo, a cada hora). Sem esse trigger, o stream fica rodando para sempre, esperando arquivos.
8. `toTable`: o destino, uma tabela Delta. É este comando que **dá a partida** no stream.

A célula não mostra dados. A saída é só a descrição de um objeto `StreamingQuery` (o "stream em execução"), com `active=False` quando ele já terminou. Os dados foram para a tabela.

Confira o resultado:

```sql
SELECT count(*) AS linhas, count(DISTINCT id_pedido) AS pedidos FROM main.default.al_pedidos
```

`count(DISTINCT id_pedido)` conta quantos valores **diferentes** de `id_pedido` existem (repetidos contam uma vez só); é o equivalente SQL do `F.countDistinct`. O resultado mostra 24 linhas e 24 pedidos: os dois primeiros arquivos foram carregados, e nenhum pedido se repetiu.

## Vendo a mágica do incremental

Rode o Auto Loader acima de novo: nada muda, porque o checkpoint sabe que os dois arquivos já foram lidos. Agora traga o próximo lote:

```python
lab.chegar_arquivo("pedidos")
```

A saída avisa que chegou o `pedidos_003.json`.

Rode o Auto Loader **uma vez**. Ele vai **falhar** com o erro `UNKNOWN_FIELD_EXCEPTION` ("campo desconhecido"). Não é defeito: o arquivo 003 tem uma coluna nova, `cupom`, e esse é o comportamento padrão de evolução de schema. Entenda o porquê na seção "Evolução de schema", logo abaixo.

Depois, **rode de novo**: desta vez ele passa e a coluna aparece na tabela (graças ao `mergeSchema` da linha 6). Confira numa célula SQL com `SELECT count(cupom) FROM main.default.al_pedidos`.

Lembre que `count(coluna)` conta só os valores **não nulos**. Os pedidos antigos não têm cupom (ficam `null`), então o número mostra quantos pedidos novos vieram com cupom. Se você ainda não rodou o Auto Loader de novo, essa consulta dá erro, porque a coluna `cupom` ainda não existe na tabela.

## Inferência de schema

- Sem schema declarado, o Auto Loader **infere** a partir de uma amostra dos arquivos e grava em `schemaLocation`.
- Em JSON e CSV, por padrão, **todas as colunas são inferidas como STRING**. Parece estranho, mas é proposital: string nunca falha. Um campo que hoje vem `10` e amanhã vem `"10,5"` não quebra o pipeline.
- `cloudFiles.inferColumnTypes = true` pede a inferência de tipos de verdade.
- `cloudFiles.schemaHints = "valor_total DOUBLE, data_pedido TIMESTAMP"` ("dicas de schema") força o tipo de algumas colunas e deixa o resto inferido. O valor é uma string DDL, como a que você usou no `spark.read`.

No código, essas opções entram como qualquer outra, no lado da leitura: `.option("cloudFiles.inferColumnTypes", "true")`.

## A coluna `_rescued_data`

Quando um valor não cabe no schema (um texto numa coluna numérica, ou um campo inesperado), o Auto Loader **não descarta**: guarda o valor em `_rescued_data` (dados "resgatados"), uma coluna de texto em formato JSON com o que sobrou e o caminho do arquivo. Por exemplo, se a coluna `qtd` é inteira e chega `"qtd": "duas"`, a linha entra com `qtd` nula e `_rescued_data` fica parecido com `{"qtd": "duas", "_file_path": "..."}`. Assim, nenhum dado se perde, e você pode reprocessar depois.

## Evolução de schema

Arquivos mudam: o sistema de origem adiciona uma coluna, e o pipeline precisa reagir. A opção `cloudFiles.schemaEvolutionMode` define o comportamento. Na tabela, **retry** é a nova tentativa automática que um job faz quando uma execução falha:

| Modo | Coluna nova aparece… | Uso |
|---|---|---|
| `addNewColumns` (**padrão**) | O stream **falha**, atualiza o schema salvo e, ao **reiniciar**, já inclui a coluna | O padrão; em jobs, configure retries para reiniciar sozinho |
| `rescue` | O schema nunca muda; o campo novo vai para `_rescued_data` | Quando você quer controle total do schema |
| `failOnNewColumns` | Falha e **não** atualiza; exige ação manual | Schema rigidamente controlado |
| `none` | Ignora a coluna nova | Raro |

Por que `addNewColumns` falha de propósito? Porque um stream em execução não consegue mudar de schema no meio. Ele para, salva o schema novo e conta com um **reinício** (rodar o mesmo código de novo, que foi o que você fez acima). Em produção, o job tem retry configurado, então a falha se resolve sozinha em segundos.

## Como o Auto Loader descobre arquivos novos

- **Directory listing** (listagem da pasta, o padrão): a cada execução, lista a pasta e compara com o checkpoint. Simples, funciona em qualquer lugar.
- **File notification** (notificação de arquivo): assina eventos da nuvem. Em vez de o Auto Loader ir conferir a pasta, a própria nuvem avisa quando chega arquivo, deixando um recado numa fila. Na AWS, por exemplo, são as *S3 Event Notifications* (avisos do armazenamento S3) com uma fila *SQS* (o serviço de filas de mensagens da AWS). Escala para **milhões** de arquivos por hora. Ative com `cloudFiles.useNotifications = true`, ou use os *file events* gerenciados do Unity Catalog, em que o próprio Databricks cuida desses avisos.

## Na vida real

O padrão de mercado para a camada bronze é: Auto Loader com `availableNow`, agendado num job, gravando numa tabela bronze com colunas de auditoria (`_metadata.file_path`, horário de ingestão) e com retries no job para absorver a evolução de schema.

> **Pegadinha de prova:** `cloudFiles` = Auto Loader. `schemaLocation` é obrigatório quando o schema é inferido. JSON/CSV inferidos viram STRING por padrão. O modo padrão `addNewColumns` **falha** e evolui ao reiniciar. Apagar o checkpoint faz reprocessar tudo.

# @lesson id=d2-streaming domain=2 title="Structured Streaming: modos, triggers e checkpoints"

Até aqui, toda leitura foi em **lote** (*batch*): você roda, o Spark lê o que existe, processa e termina. **Streaming** é processar dados que não param de chegar: cliques num site, leituras de sensores, transações de cartão. Esta lição explica o modelo do Spark para isso.

## O modelo mental: uma tabela que nunca para de crescer

O **Structured Streaming** trata um fluxo como uma **tabela sem fim**. Cada evento novo é uma linha nova acrescentada no final. Você escreve a consulta como se fosse sobre uma tabela comum (`filter`, `groupBy`…) e o Spark se encarrega de rodá-la **incrementalmente**, processando só o que chegou desde a última vez.

Na prática, o Spark trabalha em **micro-batches** (minilotes): a cada intervalo, junta as linhas novas num pequeno lote, processa, grava o resultado e anota no checkpoint até onde chegou.

```text
tempo ─────────────────────────────────────────▶
chegada:  ● ●   ●  ● ● ●     ●  ●
lotes:   [ lote 0 ][  lote 1   ][ lote 2 ]
checkpoint: "processei até o arquivo X / offset Y"
```

Cada bolinha é um evento chegando. Os colchetes mostram como o Spark agrupa os eventos em lotes. A última linha é o que fica anotado no checkpoint. *Offset* é a "posição" de leitura numa fila de mensagens como o **Kafka** (um sistema muito usado para transportar eventos em tempo real): é como o número da senha numa fila de banco, que diz até onde já se atendeu.

## Lendo um stream

Os exemplos desta lição usam leituras de sensores de temperatura (IoT, *Internet of Things*, "internet das coisas": aparelhos que enviam dados sozinhos). Primeiro, veja os dados com uma leitura comum, em lote, para saber com o que está lidando:

```python
schema = "sensor STRING, temperatura DOUBLE, umidade INT, ts TIMESTAMP"

amostra = spark.read.schema(schema).json("/Volumes/main/default/raw/iot")
display(amostra.limit(5))
```

`.schema(schema)` é outro jeito de informar o schema ao leitor (equivale ao `schema=` que você usou no `spark.read.csv`). Cada linha é uma leitura: qual sensor (`s1`, `s2`…), a temperatura, a umidade e o momento da leitura (`ts`, de *timestamp*).

Agora a mesma origem, como stream. Streams de arquivos comuns (sem ser Auto Loader) **exigem o schema**, porque o Spark não pode reinferir o schema a cada lote:

```python
from pyspark.sql import functions as F   # traz o módulo de funções com o apelido F

schema = "sensor STRING, temperatura DOUBLE, umidade INT, ts TIMESTAMP"
leituras = spark.readStream.schema(schema).json("/Volumes/main/default/raw/iot")

print(leituras.isStreaming)   # True: isto é um DataFrame de streaming
```

O que cada parte faz:

- `from pyspark.sql import functions as F`: o comando `import` traz para o notebook um conjunto de funções prontas (um **módulo**); `as F` dá a ele o apelido curto `F`, que você já viu em `F.col`. Ele será usado no próximo exemplo.
- `spark.readStream...json(...)`: igual ao `spark.read`, mas como fluxo.
- `leituras.isStreaming`: uma propriedade (sem parênteses) que responde `True` (verdadeiro) se o DataFrame é de streaming.

A saída é só a palavra `True`. Repare que não usamos `display(leituras)`: um stream não tem fim, então não dá para "mostrar tudo". Para ver resultados, você grava o stream em algum destino, como nos exemplos abaixo.

## O checkpoint: a memória do stream

O checkpoint guarda duas coisas:

- **Quais dados já foram lidos**: os arquivos, ou os offsets no Kafka.
- O **estado** de agregações em andamento. Exemplo: se você conta leituras por sensor, o estado é a contagem parcial de cada sensor ("s1: 40, s2: 38"), que precisa ser lembrada para somar com o próximo lote.

Se o cluster cair, o stream reinicia de onde parou, sem perder nem duplicar dados. Essa garantia se chama **exactly-once** (exatamente uma vez).

Regras de ouro:

- Cada stream tem **o seu** checkpoint. Dois streams com o mesmo checkpoint corrompem um ao outro.
- Apagar o checkpoint = o stream "esquece" tudo e reprocessa desde o início.
- Mudanças grandes na consulta (por exemplo, mudar a chave de agregação) podem exigir um checkpoint novo.

## Output modes: o que é gravado a cada lote

O *output mode* (modo de saída) responde a pergunta: imagine que você conta leituras por sensor. A cada lote, o que deve ir para o destino?

| Modo | Grava a cada lote | Quando faz sentido |
|---|---|---|
| `append` (padrão) | Só linhas **novas e definitivas** | Eventos que não mudam depois (o caso comum) |
| `complete` | O **resultado inteiro** de novo | Agregações pequenas (ex.: um painel com totais) |
| `update` | Só as linhas que **mudaram** neste lote | Agregações; não suportado diretamente em tabela Delta (use `foreachBatch`) |

"Definitiva" quer dizer que a linha não vai mudar mais. Numa lista de eventos, toda linha é definitiva assim que chega. Numa contagem, não: o total do sensor s1 muda a cada lote. Por isso, para gravar agregações em `append`, o Spark precisa saber quando um grupo está **fechado**. É isso que o watermark, logo abaixo, informa.

## Janelas de tempo e watermark

Agregações em streaming costumam ser por **janela de tempo**: "temperatura média por sensor a cada 5 minutos". Uma janela é uma faixa fixa do relógio (10h00 a 10h05, 10h05 a 10h10…), e cada leitura cai na janela do seu horário `ts`.

O problema é que dados podem chegar **atrasados**: uma leitura das 10h02 pode chegar só às 10h09, por falha de rede. Até quando o Spark deve esperar antes de fechar a janela das 10h00–10h05?

O **watermark** (marca d'água) responde: `withWatermark("ts", "10 minutes")` diz "aceito dados até 10 minutos atrasados; depois disso, a janela está fechada e o estado pode ser descartado". Sem watermark, o Spark teria de guardar o estado de **todas** as janelas para sempre, e a memória acabaria.

Funções novas no próximo exemplo, antes de juntar tudo:

- `F.avg("temperatura")`: a média (de *average*) da coluna no grupo. É o `avg` do SQL.
- `F.round(valor, 1)`: arredonda para 1 casa decimal. Aqui, envolve a média: `F.round(F.avg("temperatura"), 1)` lê-se "a média da temperatura, arredondada para 1 casa".
- `F.window("ts", "5 minutes")`: cria a janela de 5 minutos a partir da coluna `ts`. Usada dentro do `groupBy`, faz o grupo ser "sensor + janela". No resultado, ela vira uma coluna chamada `window`, que é um struct com dois campos: `start` (início) e `end` (fim).

```python
# 1. a consulta: média por sensor a cada 5 minutos
media = (leituras
  .withWatermark("ts", "10 minutes")                       # tolera 10 min de atraso
  .groupBy(F.window("ts", "5 minutes"), "sensor")          # grupo = janela + sensor
  .agg(F.round(F.avg("temperatura"), 1).alias("media")))   # média com 1 casa

# 2. a escrita: grava num destino em memória e dá a partida
q = (media.writeStream
       .outputMode("complete")     # regrava o resultado inteiro a cada lote
       .format("memory")           # destino em memória, só para estudar
       .queryName("media_iot")     # nome da tabela em memória
       .start())                   # dá a partida e devolve o stream em execução

# 3. a leitura do resultado com SQL
display(spark.sql("SELECT sensor, window.start AS inicio, media FROM media_iot ORDER BY inicio, sensor"))
```

O que cada parte faz, além do que já foi explicado:

- `.outputMode("complete")`: o modo de saída da tabela acima.
- `.format("memory")` com `.queryName("media_iot")`: o destino é uma tabela temporária na memória, chamada `media_iot`, que se consulta com SQL. Serve para testes, nunca para produção.
- `.start()`: dá a partida no stream. A variável `q` guarda o stream em execução, para você poder controlá-lo depois.
- `window.start`: no SQL, o ponto entra no struct `window` e pega o campo `start`, o início da janela.

O resultado tem **uma linha por sensor e por janela**: o sensor, o horário de início da janela (12:00, 12:05…) e a temperatura média naquele intervalo.

No Databricks real, um stream sem trigger continua rodando depois do `start()`, esperando novos dados, e pode levar alguns segundos até a tabela em memória se encher. Para parar o stream, use o `q` guardado:

```python
q.stop()   # encerra o stream
```

Detalhe técnico: no modo `complete`, o Spark regrava o resultado inteiro, então precisa manter todas as janelas e o watermark **não** descarta estado. O watermark limpa o estado antigo nos modos `append` e `update`.

## Triggers: com que frequência rodar

| Trigger | Comportamento | Uso |
|---|---|---|
| Padrão (sem trigger) | Um micro-batch logo após o outro | Baixa latência, cluster sempre ligado |
| `processingTime="1 minute"` | Um micro-batch por minuto | Equilíbrio entre latência e custo |
| `availableNow=True` | Processa **tudo** que há (em vários lotes) e **para** | Jobs agendados; o mais usado em produção |
| `once=True` | Um lote só e para | **Obsoleto**, substituído por `availableNow` |

*Latência* é o tempo entre o dado chegar e aparecer no destino. O trigger é escrito dentro de `.trigger(...)`, como você viu no Auto Loader: por exemplo, `.trigger(processingTime="1 minute")`, em que o intervalo vai num texto em inglês ("30 seconds", "1 minute", "1 hour").

O `availableNow` merece atenção: ele combina a facilidade do streaming (incremental, checkpoint, exactly-once) com o custo do batch (o cluster desliga quando termina). Muitas empresas nunca rodam streams contínuos: rodam `availableNow` a cada 15 minutos.

## foreachBatch: lógica de lote dentro do stream

Às vezes você precisa de algo que o streaming não faz direto, como um `MERGE`. O `foreachBatch` ("para cada lote") entrega cada micro-batch como um DataFrame comum para uma **função sua**. Antes do exemplo completo, três peças novas.

### Peça 1: o que o MERGE faz

`MERGE` é o comando SQL de **upsert** (*update* + *insert*: atualizar se existe, inserir se não existe). Você o estuda a fundo no domínio 3. Aqui, basta a ideia: "para cada sensor que chegou, se ele já está na tabela, atualize a linha; se não está, insira".

### Peça 2: o cálculo que alimenta o MERGE

Queremos a **última** leitura de cada sensor. Veja o cálculo primeiro numa leitura comum, em lote, usando a `amostra` do início da lição:

```python
amostra.createOrReplaceTempView("amostra_iot")   # dá um nome SQL ao DataFrame

display(spark.sql("""
  SELECT sensor,
         max_by(temperatura, ts) AS temperatura,  -- temperatura da leitura mais recente
         max(ts)                 AS ts            -- horário da leitura mais recente
  FROM amostra_iot
  GROUP BY sensor"""))
```

O que cada parte faz:

- `createOrReplaceTempView("amostra_iot")`: cria uma **view temporária**, um nome pelo qual o SQL enxerga o DataFrame. Ela só existe nesta sessão e não grava nada.
- `"""..."""`: três aspas abrem e fecham um texto que pode ocupar **várias linhas**. É útil para escrever SQL longo dentro do Python.
- `max(ts)`: o maior valor de `ts`, ou seja, o horário mais recente do grupo.
- `max_by(temperatura, ts)`: "a `temperatura` da linha em que `ts` é o maior". Não é a maior temperatura, e sim a temperatura da leitura mais recente.

O resultado tem uma linha por sensor, com a temperatura e o horário da sua leitura mais recente.

### Peça 3: relembrando `def`

Você criou funções com `def` em d1-python-basico. Uma função é como uma receita: escrita uma vez, chamada quando precisar (por você ou pelo Spark). Esta não tem `return`: ela não devolve valor, só **faz** algo.

```python
def saudacao(nome):            # def + nome da função + (parâmetros):
    print("Olá,", nome)        # o corpo fica recuado (com espaços à esquerda)

saudacao("Ana")                # chamar a função: imprime "Olá, Ana"
```

- Entre parênteses vêm os **parâmetros**: nomes que recebem os valores passados na chamada (aqui, `nome` recebe `"Ana"`).
- Definir não executa nada. A função só roda quando é **chamada**, com o nome seguido de parênteses.

### Juntando as peças

```python
# a função que o Spark vai chamar para CADA micro-batch
def upsert(lote_df, lote_id):
    lote_df.createOrReplaceTempView("lote")   # o lote vira a view "lote"
    lote_df.sparkSession.sql("""
      MERGE INTO main.default.ultima_leitura t
      USING (SELECT sensor, max_by(temperatura, ts) AS temperatura, max(ts) AS ts
             FROM lote GROUP BY sensor) s
      ON t.sensor = s.sensor
      WHEN MATCHED THEN UPDATE SET *
      WHEN NOT MATCHED THEN INSERT *""")

# a tabela de destino precisa existir antes
spark.sql("CREATE TABLE IF NOT EXISTS main.default.ultima_leitura (sensor STRING, temperatura DOUBLE, ts TIMESTAMP)")

# o stream: cada lote é entregue à função upsert
(leituras.writeStream
   .foreachBatch(upsert)
   .option("checkpointLocation", "/Volumes/main/default/raw/_chk/upsert_iot")
   .trigger(availableNow=True)
   .start()
   .awaitTermination())      # espera o stream terminar antes de seguir

display(spark.table("main.default.ultima_leitura"))
```

O que cada parte faz:

- `def upsert(lote_df, lote_id):`: a função recebe dois valores do Spark: o DataFrame do lote (`lote_df`) e o número do lote (`lote_id`, que aqui não usamos, mas precisa estar na lista).
- `lote_df.sparkSession.sql(...)`: `sparkSession` é uma propriedade do DataFrame que aponta para a SparkSession (o mesmo tipo de objeto que `spark`) em que o lote foi criado. Dentro do `foreachBatch`, rode o SQL por ela, e não por `spark`, para que a view `lote` seja enxergada.
- `MERGE INTO main.default.ultima_leitura t`: a tabela de destino, apelidada de `t`.
- `USING (SELECT ... FROM lote GROUP BY sensor) s`: a origem é o cálculo da Peça 2, aplicado ao lote, apelidado de `s`. Uma consulta entre parênteses usada como tabela se chama **subconsulta**.
- `ON t.sensor = s.sensor`: a regra que liga uma linha da origem a uma do destino, como no `JOIN`.
- `WHEN MATCHED THEN UPDATE SET *`: se o sensor já existe, atualiza todas as colunas com os valores da origem.
- `WHEN NOT MATCHED THEN INSERT *`: se não existe, insere a linha inteira.
- `spark.sql("CREATE TABLE IF NOT EXISTS ...")`: cria a tabela de destino, com as colunas declaradas, se ainda não existir.
- `.foreachBatch(upsert)`: entrega cada lote à função. Repare que vai **sem parênteses**: você entrega a receita (`upsert`), e o Spark a chama na hora certa (`upsert(lote, número)`).
- `.awaitTermination()`: "aguarde o fim". O `.start()` só dá a partida e libera a célula na hora, com o stream ainda rodando; sem esperar, o `display` da linha seguinte poderia mostrar a tabela ainda vazia. Com `availableNow`, o stream termina sozinho, e a espera acaba.

O resultado é uma tabela com **a última leitura de cada sensor**, sempre atualizada: uma linha por sensor, com a temperatura e o horário da leitura mais recente.

## Lendo uma tabela Delta como stream

Uma tabela Delta também pode ser origem de stream: `spark.readStream.table("main.default.bronze")`. É assim que bronze alimenta silver incrementalmente.

Detalhe importante: o stream entende só **inserções** (linhas novas). Se alguém rodar `UPDATE` ou `DELETE` na origem, isso gera commits (lembre do `_delta_log`) que alteram linhas antigas, e o stream falha. Soluções:

- `.option("skipChangeCommits", "true")`: ignora esses commits (as alterações não chegam ao destino).
- **Change Data Feed** (CDF, "feed de mudanças"): um recurso do Delta que registra cada mudança linha a linha (inserida, atualizada, apagada) e entrega isso ao stream.

## Na vida real

A maioria dos pipelines "de streaming" em empresas usa `availableNow` agendado: fica mais barato e ainda tem checkpoint e exactly-once. Streams contínuos ficam para casos que pedem segundos de atraso, como detecção de fraude em cartão. E, quando algo dá errado, a primeira pergunta é sempre: "qual é o checkpoint deste stream, e alguém mexeu nele?".

> **Pegadinha de prova:** streams de arquivo comuns exigem schema. Cada stream precisa do seu próprio checkpoint. `availableNow` processa tudo e para (substitui `once`). Agregação em `append` exige watermark. `foreachBatch` é o caminho para `MERGE` em streaming.

# @lesson id=d2-connect domain=2 title="Lakeflow Connect, JDBC, APIs e como escolher"

Arquivos numa pasta são só uma das origens. Dados também vivem em **bancos de dados** (o sistema da loja), em **aplicativos SaaS** (*Software as a Service*: sistemas alugados pela internet, como Salesforce, para vendas, e Workday, para RH) e em **APIs** (portas de entrada que um sistema oferece para outros programas pedirem dados). Esta lição mostra as opções para cada caso e, o mais importante para a prova e para o trabalho, **como escolher**.

## Lakeflow Connect: ingestão pronta

**Lakeflow Connect** é o conjunto de ferramentas de ingestão do Databricks. Tem dois grupos:

- **Conectores gerenciados**: para fontes populares (Salesforce, Workday, ServiceNow, Google Analytics, SQL Server, PostgreSQL, MySQL e outros). Você escolhe a origem, o destino no Unity Catalog e a frequência, pela interface ou por API. O Databricks cuida de tudo o que é difícil: autenticação (o login no sistema de origem), leitura **incremental** (só o que mudou, usando **CDC**, *Change Data Capture*, explicado abaixo), mudanças de schema e retries. Rodam como pipelines gerenciados, ou seja, o Databricks liga, executa e monitora por você.
- **Conectores padrão**: as ferramentas que você configura no código, como Auto Loader, COPY INTO, Kafka e Kinesis (o serviço de streaming de eventos da AWS, parecido com o Kafka).

Também há o **upload pela interface** (*Add data*): você arrasta um CSV pequeno e vira tabela. Bom para dados de referência, como uma lista de metas.

### O que é CDC

Copiar uma tabela de 500 milhões de linhas todo dia é inviável. **CDC** ("captura de mudanças") lê o log de alterações do banco de origem e traz só o que mudou: "linha 42 foi atualizada, linha 87 foi apagada, linha 1001 foi inserida". O destino aplica essas mudanças. É assim que os conectores gerenciados mantêm cópias atualizadas com baixo custo.

## JDBC: conectando direto num banco

**JDBC** (*Java Database Connectivity*; Java é uma linguagem de programação, na qual o Spark se apoia) é o padrão para conversar com bancos relacionais (os bancos de tabelas, como PostgreSQL e MySQL). O Spark lê uma tabela inteira do banco e cria um DataFrame. O bloco abaixo não roda no simulador, porque não há um banco de verdade para conectar:

```python norun
pedidos_db = (spark.read.format("jdbc")
  .option("url", "jdbc:postgresql://db.empresa.com:5432/vendas")         # endereço do banco
  .option("dbtable", "public.pedidos")                                    # tabela a ler
  .option("user", dbutils.secrets.get("estudo", "jdbc-user"))             # usuário (do cofre)
  .option("password", dbutils.secrets.get("estudo", "jdbc-password"))     # senha (do cofre)
  .option("partitionColumn", "id")       # coluna usada para dividir a leitura
  .option("lowerBound", 1)               # menor valor esperado de id
  .option("upperBound", 1000000)         # maior valor esperado de id
  .option("numPartitions", 8)            # quantas leituras em paralelo
  .load())
```

O que cada parte faz:

- `url`: o endereço do banco. Lê-se: tipo do banco (`postgresql`), máquina (`db.empresa.com`), **porta** (`5432`, o "número da porta" em que o banco atende, como o ramal de um telefone) e nome do banco (`vendas`).
- `dbtable`: a tabela, no formato `schema.tabela` do banco de origem.
- `user` e `password`: o login, buscado no cofre de segredos (veja a próxima seção).
- `partitionColumn`, `lowerBound`, `upperBound`, `numPartitions`: o pedido de leitura em paralelo, explicado a seguir.

Sem as quatro últimas opções, o Spark abre **uma** conexão e lê tudo por ela, numa única tarefa: lento. Com elas, divide o intervalo de `id` em 8 faixas e abre 8 conexões em paralelo (1–125000, 125001–250000, …), uma partição por faixa.

Dois cuidados:

- `lowerBound` e `upperBound` **não filtram** linhas: só servem para calcular as faixas. Um `id` fora do intervalo continua sendo lido, na primeira ou na última faixa.
- Paralelismo demais sobrecarrega o banco de produção da empresa.

### Segredos: nunca escreva senha no código

Notebooks são compartilhados, versionados no Git (o sistema que guarda o histórico do código) e aparecem em logs. Senha escrita no código vaza. O Databricks guarda credenciais em **secret scopes** (cofres de segredos), e o código busca na hora:

```python
senha = dbutils.secrets.get("estudo", "jdbc-password")   # (cofre, nome do segredo)
print(senha)        # o Databricks esconde: aparece [REDACTED]
print(len(senha))   # mas o valor existe e funciona
```

O que cada parte faz:

- `dbutils.secrets.get(scope, key)`: o primeiro valor é o nome do cofre (`estudo`); o segundo, o nome do segredo dentro dele (`jdbc-password`).
- `len(...)`: função do Python que devolve o **tamanho** de algo; para um texto, o número de caracteres.

A primeira linha da saída é `[REDACTED]` ("censurado"): o Databricks troca o segredo por essa palavra sempre que ele seria exibido. A segunda é um número (o tamanho da senha), o que prova que o valor real está lá e pode ser usado, por exemplo, numa conexão JDBC.

## Lakehouse Federation: consultar sem copiar

Com **Lakehouse Federation**, você registra um banco externo como um **catálogo estrangeiro** (*foreign catalog*) no Unity Catalog e consulta as tabelas dele direto, com SQL, **sem copiar** os dados. As permissões do UC continuam valendo. Depois de registrado, um banco PostgreSQL aparece, por exemplo, como `pg_vendas.public.pedidos`, no mesmo endereço de três partes de qualquer tabela.

É ótimo para consultas ocasionais ou para explorar antes de decidir o que ingerir. Para cargas pesadas, históricas ou frequentes, ingira: cada consulta federada vai até o banco de origem e consome recursos dele, podendo deixar o sistema da loja lento.

## APIs REST

Muitos dados só estão disponíveis por API (o sistema de um parceiro, um serviço de clima). **REST** é o estilo mais comum de API na web: você acessa um endereço (como `https://api.exemplo.com/usuarios`) e recebe a resposta, normalmente em JSON.

O padrão é:

1. Chamar a API em Python com a biblioteca `requests` (um pacote de código pronto para acessar endereços da web).
2. Tratar a **paginação**: APIs costumam devolver os dados em "páginas" de, digamos, 100 registros, e você precisa pedir página por página até acabar.
3. Transformar a resposta em DataFrame e gravar em Delta.

Em produção, salve também o JSON bruto num volume, para poder reprocessar sem chamar a API de novo.

No exemplo, a resposta da API é simulada. Ela vem como uma **lista** (entre colchetes) de **dicionários** (entre chaves). Um dicionário do Python é um conjunto de pares `"chave": valor`, igual a um objeto JSON:

```python
# Simulando a resposta de uma API (no Databricks real viria de requests.get(...).json())
resposta = [{"id": 1, "nome": "Ana"}, {"id": 2, "nome": "Bruno"}]   # 2 registros

usuarios = spark.createDataFrame(resposta)          # cada dicionário vira uma linha
usuarios.write.mode("append").saveAsTable("main.default.api_usuarios")   # acrescenta na tabela
display(spark.table("main.default.api_usuarios"))
```

O que cada parte faz:

- `requests.get(endereco).json()` (no comentário): busca o endereço e converte o JSON da resposta em listas e dicionários do Python.
- `spark.createDataFrame(resposta)`: cria um DataFrame; as chaves dos dicionários (`id`, `nome`) viram as colunas.
- `.write.mode("append").saveAsTable(...)`: acrescenta as linhas à tabela (criando-a, se não existir).

O resultado é uma tabela com duas linhas: Ana (id 1) e Bruno (id 2). Como o modo é `append`, cada vez que você rodar a célula as duas linhas são acrescentadas de novo e aparecem repetidas. Esse é justamente o tipo de duplicação que COPY INTO e Auto Loader evitam com arquivos.

## Como escolher: a tabela que resolve questões de prova

| Situação | Escolha |
|---|---|
| Arquivos chegando continuamente, muitos arquivos | **Auto Loader** |
| Carga incremental simples em SQL, milhares de arquivos | **COPY INTO** |
| SaaS ou banco com conector disponível | **Lakeflow Connect** (gerenciado) |
| Consulta ocasional sem mover dados | **Lakehouse Federation** |
| Banco sem conector gerenciado, carga grande | **JDBC** com leitura paralela |
| Eventos em tempo real (Kafka, Kinesis, Event Hubs) | `readStream.format("kafka")` |
| CSV pequeno de referência | Upload pela interface |

(Event Hubs é o serviço de eventos da Azure, equivalente ao Kinesis da AWS.)

A lógica por trás: **prefira o gerenciado** quando existir (menos código para manter), **não mova dados** se só precisa consultar de vez em quando, e **use streaming** quando os dados não param de chegar.

## Na vida real

Um projeto típico mistura várias origens: o CRM (*Customer Relationship Management*, o sistema de relacionamento com clientes, aqui o Salesforce) entra por um conector gerenciado do Lakeflow Connect; os arquivos de parceiros, por Auto Loader; uma tabela de metas, por upload; e o banco legado da loja (antigo, mas ainda em uso), que ninguém quer tocar, é consultado por Federation até alguém decidir migrá-lo. Saber justificar cada escolha é o que se espera de um engenheiro de dados.

> **Pegadinha de prova:** "conector pronto para Salesforce com CDC" = Lakeflow Connect gerenciado. "Consultar o Postgres sem copiar" = Lakehouse Federation. Senha sempre via `dbutils.secrets.get` (aparece `[REDACTED]`). JDBC paralelo precisa de `partitionColumn`, `lowerBound`, `upperBound` e `numPartitions`.

# @lesson id=d2-semi domain=2 title="Dados semiestruturados: JSON, structs, arrays e VARIANT"

Nem todo dado cabe numa tabela "plana". Um pedido tem **vários itens**; um evento de app tem um **usuário com dispositivo dentro**. Esse dado com estrutura aninhada é chamado de **semiestruturado** e chega quase sempre como JSON. Esta lição ensina a navegar e a "achatar" esse tipo de dado.

## Os três tipos complexos

| Tipo | É como… | Exemplo | Acesso |
|---|---|---|---|
| `STRUCT` | um objeto com campos fixos | `usuario: {nome, dispositivo}` | `usuario.nome` |
| `ARRAY` | uma lista de valores do mesmo tipo | `tags: ['promo', 'mobile']` | `tags[0]`, `size(tags)` |
| `MAP` | um dicionário chave → valor | `{'cor': 'azul'}` | `atributos['cor']` |

Em palavras:

- **STRUCT**: uma "ficha" com campos de nomes fixos. Você entra num campo com **ponto**: `usuario.nome`.
- **ARRAY**: uma lista. Você pega um item pela **posição**, entre colchetes, e a contagem começa em 0: `tags[0]` é o primeiro, `tags[1]` o segundo. `size(tags)` diz quantos itens a lista tem.
- **MAP**: um dicionário, ou seja, pares "chave → valor" em que as chaves não são fixas (cada linha pode ter chaves diferentes). Você busca pelo nome da chave entre colchetes: `atributos['cor']`.

Uma consulta pequena com os três, montados à mão. A consulta de dentro (entre parênteses) cria uma linha com as colunas `u`, `tags` e `atributos`, e a de fora acessa cada uma. As funções que montam os tipos:

- `named_struct('nome', 'Ana', 'idade', 30)`: os argumentos vêm **em pares**, nome do campo e valor. Aqui, o campo `nome` vale `'Ana'` e o campo `idade` vale `30`.
- `array('promo', 'mobile')`: uma lista com os itens na ordem dada.
- `map('cor', 'azul')`: também em pares, chave e valor. Aqui, a chave `'cor'` vale `'azul'`.

```sql
SELECT u.nome             AS campo_do_struct,
       tags[0]            AS primeiro_item,
       size(tags)         AS tamanho_da_lista,
       atributos['cor']   AS valor_do_map
FROM (SELECT named_struct('nome', 'Ana', 'idade', 30) AS u,
             array('promo', 'mobile')                 AS tags,
             map('cor', 'azul')                       AS atributos)
```

O resultado é uma linha: `Ana`, `promo`, `2` e `azul`.

Veja um pedido real do simulador. Repare que `itens` é uma **lista de objetos**:

```python
print(dbutils.fs.head("/Volumes/main/default/raw/pedidos/pedidos_001.json", 400))
```

Cada linha é um pedido, em JSON. O campo `itens` vem entre colchetes (uma lista), e cada item é um objeto entre chaves, com `id_produto`, `qtd` (quantidade) e `preco_unit` (preço unitário).

## Structs e arrays em tabela

Ao ler JSON, o Spark converte objetos em `STRUCT` e listas em `ARRAY` automaticamente. A célula abaixo tem dois comandos separados por `;`: o primeiro cria a tabela a partir do arquivo de eventos; o segundo consulta:

```sql
CREATE OR REPLACE TABLE main.default.eventos AS
SELECT * FROM read_files('/Volumes/main/default/raw/eventos/eventos.json',
                         format => 'json', multiLine => true);

SELECT evento_id,
       usuario.nome              AS nome,           -- campo do struct
       usuario.dispositivo.so    AS sistema,        -- struct dentro de struct
       size(tags)                AS n_tags,         -- tamanho do array
       tags[0]                   AS primeira_tag    -- 1º item do array
FROM main.default.eventos
```

Navegue com **ponto** nos structs (`usuario.dispositivo.so`: dentro de `usuario`, entre em `dispositivo` e pegue `so`, o sistema operacional) e com **colchetes** nos arrays (`tags[0]`, o índice começa em 0).

O resultado tem uma linha por evento, com o nome do usuário, o sistema do celular (iOS ou Android), quantas tags o evento tem e qual é a primeira.

## explode: uma linha por elemento

Para responder "quais produtos foram mais vendidos", você precisa de **uma linha por item**, não uma linha por pedido. `explode` ("explodir") faz isso: pega um array e gera uma linha para cada elemento, repetindo as outras colunas.

```text
antes:  pedido 1001 | itens = [A, B]
depois: pedido 1001 | A
        pedido 1001 | B
```

Vamos em três passos. Primeiro, os pedidos como vieram, com a lista inteira numa coluna só:

```python
from pyspark.sql import functions as F

pedidos = spark.read.json("/Volumes/main/default/raw/pedidos")
display(pedidos.select("id_pedido", "itens"))
```

Cada linha é um pedido; a coluna `itens` mostra a lista entre colchetes, com um ou mais itens.

Segundo, o `explode`: uma linha por item.

```python
explodido = pedidos.select("id_pedido", F.explode("itens").alias("item"))
display(explodido)
```

`F.explode("itens")` gera uma linha por item da lista, e `.alias("item")` dá o nome `item` à nova coluna. Agora um pedido com dois itens aparece em duas linhas, com o mesmo `id_pedido`. Cada `item` ainda é um struct com os campos `id_produto`, `qtd` e `preco_unit`. A tela mostra só os valores, nessa ordem: `{2, 1, 9.5}` é o produto 2, 1 unidade, a 9.5.

Terceiro, abrir o struct em colunas comuns:

```python
itens = (pedidos
    .select("id_pedido", F.explode("itens").alias("item"))               # 1 linha por item
    .select("id_pedido", "item.id_produto", "item.qtd", "item.preco_unit"))  # abre o struct

display(itens)
```

`"item.id_produto"` é o mesmo ponto de navegação, escrito como texto: "o campo `id_produto` do struct `item`". A coluna resultante se chama só `id_produto`. O resultado é uma tabela "plana": pedido, produto, quantidade e preço, uma linha por item vendido.

Atenção ao detalhe que mais cai: se o array estiver **vazio ou nulo**, `explode` **remove a linha** (não há elemento para gerar). Um pedido sem itens desapareceria. Para manter, use **`explode_outer`**, que gera uma linha com `null`:

```python
teste = spark.createDataFrame([(1, ["a", "b"]), (2, [])], "id INT, letras ARRAY<STRING>")

display(teste.select("id", F.explode("letras").alias("letra")))         # o id 2 some
display(teste.select("id", F.explode_outer("letras").alias("letra")))   # o id 2 fica, com null
```

Aqui `createDataFrame` monta um DataFrame à mão: cada par entre parênteses é uma linha (o id 1 com a lista `["a", "b"]`, o id 2 com uma lista vazia `[]`), e o texto no fim é o schema (`ARRAY<STRING>` quer dizer "lista de textos"). A primeira tabela mostra só o id 1, em duas linhas. A segunda mostra também o id 2, com `letra` nula.

## Funções de ordem superior: trabalhar no array sem explodir

Às vezes você só quer calcular algo **dentro** de cada array, sem multiplicar linhas. As **funções de ordem superior** recebem, como argumento, uma pequena função escrita na hora, chamada **lambda**, e a aplicam a cada elemento.

A lambda se escreve `x -> expressão` e se lê "para cada `x`, calcule a expressão". O nome `x` é inventado por você: é como o "cada item" de uma frase. Nos exemplos, usamos `i` (de item). Em `i -> i.qtd * i.preco_unit`, para cada item `i`, multiplique (`*`) a quantidade pelo preço unitário.

As quatro funções:

- `transform(array, x -> …)`: transforma cada elemento e devolve uma nova lista do mesmo tamanho.
- `filter(array, x -> condição)`: mantém só os elementos que passam na condição. Não confunda com o `filter` do DataFrame, que filtra **linhas**: este filtra **itens dentro de uma lista**.
- `aggregate(array, inicial, (acc, x) -> …)`: reduz a lista a um valor só, como uma soma.
- `exists(array, x -> condição)`: verdadeiro se **algum** elemento passa na condição.

Uma de cada vez. Primeiro, `transform`: o subtotal de cada item.

```sql
SELECT id_pedido,
       transform(itens, i -> i.qtd * i.preco_unit) AS subtotais
FROM read_files('/Volumes/main/default/raw/pedidos', format => 'json')
```

Cada pedido ganha uma lista de subtotais, com um número por item. Um pedido com dois itens mostra dois valores.

Depois, `filter` e `exists`: quais itens têm mais de 2 unidades, e se o pedido tem algum.

```sql
SELECT id_pedido,
       filter(itens, i -> i['qtd'] > 2)  AS itens_grandes,     -- lista só com os itens grandes
       exists(itens, i -> i['qtd'] > 2)  AS tem_item_grande    -- true ou false
FROM read_files('/Volumes/main/default/raw/pedidos', format => 'json')
```

Aqui o campo foi escrito como `i['qtd']`, com colchetes e o nome entre aspas. Num struct, isso é o mesmo que `i.qtd`: as duas formas pegam o campo `qtd` do item. (Neste simulador, prefira a forma com colchetes nas comparações dentro de `filter` e `exists`.)

`itens_grandes` é uma lista só com os itens de mais de 2 unidades, vazia (`[]`) quando nenhum item passa; `tem_item_grande` é `true` quando o pedido tem pelo menos um item assim e `false` quando não tem. O pedido 1001 (3 unidades do produto 1) aparece com o item na lista e `true`; o 1002, com uma unidade só, aparece com `[]` e `false`.

Por fim, `aggregate`, que precisa de mais explicação:

```sql
SELECT id_pedido,
       aggregate(itens, 0D, (acc, i) -> acc + i.qtd * i.preco_unit) AS total_calculado,
       valor_total
FROM read_files('/Volumes/main/default/raw/pedidos', format => 'json')
```

Como ela funciona, passo a passo:

- `0D` é o **valor inicial**: zero, do tipo `DOUBLE` (o `D` no fim diz o tipo). Ele precisa ser `DOUBLE` porque vai somar com preços, que são `DOUBLE`; com `0` (inteiro), os tipos não batem e dá erro.
- `(acc, i) -> acc + ...` é uma lambda com **dois** parâmetros: `acc` (de *acumulador*, o total até agora) e `i` (o item da vez). Os parênteses agrupam os dois nomes.
- O Spark começa com `acc = 0`, soma o subtotal do primeiro item, depois o do segundo, e assim por diante. O valor final de `acc` é o resultado.

`total_calculado` recalcula o valor do pedido a partir dos itens. Comparar com `valor_total` é uma ótima checagem de qualidade.

Repare que alguns resultados aparecem como `56.699999999999996` em vez de `56.7`. É o arredondamento do `DOUBLE`, o mesmo do `0.1 + 0.2` da primeira lição: o valor está certo, só não é exato na última casa. Para comparar, use `round(total_calculado, 2)`.

As funções também podem aparecer juntas num só `SELECT`, como no trabalho:

```sql
SELECT id_pedido,
       transform(itens, i -> i.qtd * i.preco_unit)                    AS subtotais,
       filter(itens, i -> i['qtd'] > 2)                               AS itens_grandes,
       aggregate(itens, 0D, (acc, i) -> acc + i.qtd * i.preco_unit)   AS total_calculado
FROM read_files('/Volumes/main/default/raw/pedidos', format => 'json')
```

O resultado junta, numa linha por pedido, as três colunas que você já viu separadas: a lista de subtotais, a lista de itens grandes e o total calculado.

## JSON guardado como texto

Às vezes o JSON chega dentro de uma coluna **string** (comum em CDC, filas e logs): a coluna é um texto que, por acaso, tem formato JSON. Há duas formas de ler.

### Sintaxe `:`

A **sintaxe `:`** consulta direto na string, sem converter. Use `::tipo` para converter o resultado:

```sql
SELECT raw:cliente.nome    AS nome,           -- campo nome, dentro de cliente
       raw:itens[0].sku    AS primeiro_sku,   -- sku do 1º item da lista
       raw:total::double   AS total           -- campo total, convertido para DOUBLE
FROM VALUES ('{"cliente":{"nome":"Ana"},"itens":[{"sku":"A1"},{"sku":"B2"}],"total":"10.5"}') AS t(raw)
```

O que cada parte faz:

- `FROM VALUES ('...') AS t(raw)`: cria uma tabela na hora, sem gravar nada. `VALUES` lista as linhas (aqui, uma linha com um texto JSON); `AS t(raw)` dá o nome `t` à tabela e `raw` à coluna. É um jeito prático de testar.
- `raw:cliente.nome`: o `:` diz "entre no JSON guardado em `raw`"; depois dele, navega-se com ponto e colchetes, como em structs e arrays.
- `::double`: converte o resultado para `DOUBLE`. É uma forma curta de `CAST(... AS DOUBLE)`. Sem a conversão, o que sai do `:` é sempre texto.

O resultado é uma linha: `Ana`, `A1` e `10.5` (agora como número).

### `from_json`

**`from_json`** converte a string num struct tipado, informando o schema. `schema_of_json` descobre o schema a partir de um exemplo.

```python
from pyspark.sql import functions as F

# 1. um DataFrame de teste: uma linha, uma coluna "json" com texto
df = spark.createDataFrame([('{"id": 1, "tags": ["a","b"]}',)], ["json"])

# 2. converte o texto em struct e abre o struct em colunas
parsed = (df
    .select(F.from_json("json", "id INT, tags ARRAY<STRING>").alias("j"))
    .select("j.*"))            # "j.*" expande o struct em colunas
display(parsed)

# 3. pede ao Spark o schema de um JSON de exemplo
print(spark.sql("""SELECT schema_of_json('{"id": 1, "tags": ["a"]}') AS s""").first()[0])
```

O que cada parte faz:

- `[('...',)]`: uma lista com uma linha. Cada linha é uma **tupla** (valores entre parênteses). A vírgula antes do `)` é obrigatória quando a tupla tem um valor só; sem ela, o Python entenderia os parênteses como simples agrupamento.
- `["json"]`: a lista com o nome da coluna.
- `F.from_json("json", "id INT, tags ARRAY<STRING>")`: lê o texto da coluna `json` usando o schema DDL informado. `ARRAY<STRING>` quer dizer "lista de textos".
- `.alias("j")` e depois `.select("j.*")`: o struct ganha o nome `j`, e `j.*` quer dizer "todos os campos de `j`", cada um virando uma coluna.
- `"""..."""`: texto de várias linhas do Python, usado aqui porque o SQL tem aspas simples e duplas dentro.
- `.first()[0]`: `first()` pega a primeira linha do resultado, e `[0]` pega o primeiro valor dessa linha.

A tabela mostra as colunas `id` (1) e `tags` (`[a, b]`). Abaixo, o texto impresso é o schema descoberto, algo como `STRUCT<id: BIGINT, tags: ARRAY<STRING>>`, que você pode copiar para o `from_json`.

## VARIANT: JSON flexível e rápido

**VARIANT** é um tipo mais recente para guardar JSON cujo formato muda muito. Em vez de string (lenta, reinterpretada a cada consulta) ou struct (rígido), o VARIANT guarda o JSON num formato binário otimizado. Cria-se com `parse_json(texto)` e consulta-se com a mesma sintaxe `:` e `::tipo`. Use quando o schema é imprevisível (por exemplo, eventos de muitos apps diferentes).

```sql norun
SELECT v:cliente.nome::string AS nome,
       v:total::double        AS total
FROM (SELECT parse_json('{"cliente":{"nome":"Ana"},"total":10.5}') AS v)
```

`parse_json` transforma o texto num valor VARIANT, chamado `v`; depois, a consulta usa os mesmos `:` e `::` da seção anterior. O resultado seria uma linha com `Ana` e `10.5`. (Este bloco não roda no simulador; no Databricks real, funciona a partir do Runtime 15.3.)

## Na vida real

O padrão bronze → silver com JSON: na bronze, guarde o JSON como veio (string ou VARIANT), para nunca perder informação. Na silver, extraia as colunas que o negócio usa, com tipos corretos, e use `explode` para criar tabelas de detalhe (uma de pedidos, outra de itens).

> **Pegadinha de prova:** `explode` em array vazio ou nulo **remove** a linha; `explode_outer` mantém. `col:campo` funciona em STRING com JSON e em VARIANT; `col.campo` é para STRUCT. `from_json` precisa do schema.

# @lesson id=d3-limpeza domain=3 title="Bronze → Silver: limpeza, tipos e deduplicação"

Dados brutos raramente estão prontos para uso. Vêm com duplicatas, datas em texto, espaços sobrando, valores nulos. Esta lição apresenta a **arquitetura medallion**, que organiza esse trabalho em camadas, e as técnicas de limpeza que você vai usar todos os dias.

## A arquitetura medallion

A ideia é **não fazer tudo de uma vez**. Em vez de ler o arquivo bruto e já produzir o relatório final, o dado passa por três camadas, cada uma com um papel claro. Os nomes vêm das medalhas: bronze, prata (*silver*) e ouro (*gold*), do mais bruto para o mais valioso.

| Camada | O que tem | Quem usa | Regra de ouro |
|---|---|---|---|
| **Bronze** | O dado **como chegou**, mais colunas de auditoria (arquivo, horário) | Engenheiros | Nunca perder nada; nada de regra de negócio |
| **Silver** | Dado **limpo**: tipos corretos, sem duplicatas, nomes padronizados, tabelas ligadas | Engenheiros, cientistas de dados | Uma linha confiável por entidade |
| **Gold** | Dado **pronto para o negócio**: agregações, métricas, modelos dimensionais | Analistas, dashboards, BI | Responde perguntas do negócio |

Alguns termos da tabela:

- **Colunas de auditoria**: colunas extras que registram de qual arquivo a linha veio e quando entrou (você criou `ingerido_em` e `arquivo_origem` na lição de CTAS). Servem para rastrear a origem de um dado estranho.
- **Entidade**: a "coisa" que a tabela descreve: um pedido, um cliente, um produto.
- **Agregações e métricas**: resumos como "total vendido por mês". **Modelos dimensionais** são um jeito de organizar tabelas para análise (lição de modelagem, mais adiante neste domínio).
- **Dashboard**: painel com gráficos e números. **BI** (*Business Intelligence*) é o nome geral das ferramentas e da área de análise de negócio, como Power BI, Tableau e os dashboards do Databricks.

Por que separar? Imagine que você descobre, três meses depois, que a regra de limpeza estava errada. Se só tivesse a tabela final, os dados originais estariam perdidos. Com a bronze guardando tudo como veio, você corrige a regra e **reprocessa** (roda de novo) a silver. A bronze é o seu seguro.

## O que "limpar" significa na prática

Veja o pedido bruto como chegou. São os mesmos arquivos JSON de pedidos que você leu nas lições de ingestão:

```python
bronze = spark.read.json("/Volumes/main/default/raw/pedidos")
bronze.printSchema()
```

No schema, repare em duas coisas: `data_pedido` aparece como `string` (texto), não como data, e `itens` aparece como `array` de `struct` (uma lista de itens dentro de cada pedido).

### As ferramentas novas, uma de cada vez

A limpeza usa algumas funções do módulo `F` que você ainda não viu:

- `F.to_timestamp("coluna")`: converte texto em **timestamp** (data e hora). Texto que não parece data vira nulo.
- `F.trim("coluna")`: tira os espaços do começo e do fim do texto.
- `F.upper("coluna")`: põe o texto em MAIÚSCULAS.

Funções podem ser colocadas **uma dentro da outra**. Leia de dentro para fora: em `F.upper(F.trim("status"))`, primeiro o `trim` tira os espaços, depois o `upper` põe em maiúsculas o que sobrou.

Teste isso num DataFrame pequeno, criado na hora. `spark.createDataFrame(linhas, colunas)` monta um DataFrame a partir de uma lista Python (entre `[ ]`). Cada linha é uma **tupla** (valores entre parênteses); uma tupla de um valor só precisa da vírgula no fim, como em `(" pago ",)`, senão o Python entende os parênteses como simples agrupamento:

```python
from pyspark.sql import functions as F

exemplo = spark.createDataFrame([(" pago ",), ("Pago",), ("PAGO",)], ["status"])

display(exemplo.select(
    "status",
    F.trim("status").alias("sem_espacos"),            # só tira os espaços
    F.upper(F.trim("status")).alias("padronizado")))  # tira espaços e põe em maiúsculas
```

Você verá três linhas. Na coluna `padronizado`, as três viram exatamente `PAGO`.

### A transformação completa, passo a passo

Agora tudo junto. Os parênteses em volta de `(bronze ... )` só servem para o Python aceitar o código quebrado em várias linhas; cada linha que começa com `.` aplica mais um passo ao resultado da linha anterior:

```python
from pyspark.sql import functions as F

silver = (bronze
  .filter(F.col("id_pedido").isNotNull())                      # 1. sem chave, a linha não serve
  .withColumn("data_pedido", F.to_timestamp("data_pedido"))    # 2. texto → timestamp
  .withColumn("status", F.upper(F.trim("status")))             # 3. " pago " → "PAGO"
  .withColumn("valor_total", F.col("valor_total").cast("double"))  # 4. garante o tipo
  .dropDuplicates(["id_pedido"])                               # 5. um pedido = uma linha
  .drop("itens"))                                              # 6. itens vão para outra tabela

silver.printSchema()
display(silver)
```

O que cada passo faz:

1. **Filtrar registros inúteis.** Um pedido sem ID não pode ser ligado a nada.
2. **Converter tipos.** Com `data_pedido` como timestamp, dá para filtrar por período, extrair o mês e calcular intervalos. Como texto, a comparação é feita **letra por letra**, como num dicionário: `"2025-10-01" < "2025-9-30"` dá **verdadeiro**, porque no sexto caractere o `1` vem antes do `9`. Ou seja, o texto diria que 1º de outubro vem antes de 30 de setembro.
3. **Padronizar texto.** Sistemas diferentes escrevem "pago", "PAGO", " Pago ". Para o `GROUP BY` contar tudo no mesmo grupo, os textos precisam ficar iguais.
4. **Garantir tipos numéricos.** O `cast` (que você viu em "PySpark comando a comando 2") assegura que o valor é número com decimais.
5. **Deduplicar.** Arquivos reenviados e *retries* (novas tentativas automáticas de um job que falhou) geram cópias da mesma linha.
6. **Separar entidades.** Os itens do pedido vão para uma tabela própria (com `explode`, que você viu na lição "Dados semiestruturados: JSON, structs, arrays e VARIANT").

O que você verá: no `printSchema`, `data_pedido` agora é `timestamp` e a coluna `itens` sumiu. No `display`, uma linha por pedido, com o status em maiúsculas.

Lembre: `withColumn(nome, expressão)` cria ou substitui uma coluna e devolve um **novo** DataFrame. DataFrames são **imutáveis**: o `bronze` original continua intacto.

## Deduplicação: três ferramentas, três situações

- `distinct()` ou `SELECT DISTINCT`: remove linhas **totalmente idênticas** em todas as colunas.
- `dropDuplicates(["chave"])`: mantém **uma** linha por chave. Atenção: **qual** delas sobra não é garantido. Se as duplicatas forem diferentes entre si, o resultado pode mudar de uma execução para outra.
- **`ROW_NUMBER()` numa janela**: o jeito certo quando você precisa escolher **qual** versão manter, normalmente a mais recente.

### O padrão do ROW_NUMBER, em dois passos

A ideia: numere as linhas de cada chave, da mais recente para a mais antiga, e fique com a número 1.

Para testar sem criar tabela, o SQL permite escrever uma tabela pequena **ali mesmo**, com `VALUES`:

- `FROM VALUES (1, 'v1', DATE'2025-01-01'), (...)`: cada par de parênteses é uma linha.
- `AS t(id, versao, data)`: dá à tabela o apelido `t` e nomeia as três colunas.
- `DATE'2025-01-01'`: escreve uma data diretamente no código (um *literal* de data). Sem o `DATE`, seria só texto.

**Passo 1: numerar.** Rode e observe a coluna `rn`:

```sql
SELECT id, versao, data,
       ROW_NUMBER() OVER (PARTITION BY id ORDER BY data DESC) AS rn  -- número da linha dentro de cada id
FROM VALUES (1, 'v1', DATE'2025-01-01'),
            (1, 'v2', DATE'2025-02-01'),
            (2, 'x',  DATE'2025-01-05') AS t(id, versao, data)
```

Como ler a expressão:

- `ROW_NUMBER()`: uma **função de janela** que dá os números 1, 2, 3… às linhas.
- `OVER ( ... )`: diz **sobre quais linhas** a numeração acontece. Esse conjunto de linhas se chama **janela**.
- `PARTITION BY id`: "para cada id, separadamente". A contagem recomeça em 1 a cada id. (Aqui "partition" significa grupo lógico, não a partição física do Spark que você viu em "Como o Spark funciona por dentro".)
- `ORDER BY data DESC`: dentro de cada id, ordena da data mais nova para a mais velha. `DESC` = decrescente; sem ele, a ordem é crescente (`ASC`).
- `AS rn`: o nome da coluna nova.

Você verá o id 1 com `v2` numerada 1 e `v1` numerada 2; o id 2 tem uma linha só, numerada 1.

**Passo 2: ficar só com a número 1.** O `WHERE` não enxerga uma coluna criada no mesmo `SELECT` (lembre da ordem lógica do SQL, na primeira lição do curso). Por isso a consulta do passo 1 vai **dentro dos parênteses**, como se fosse uma tabela (uma *subconsulta*), e o `WHERE` filtra por fora:

```sql
SELECT * FROM (
  SELECT *,                                                       -- todas as colunas, mais a rn
         ROW_NUMBER() OVER (PARTITION BY id ORDER BY data DESC) AS rn
  FROM VALUES (1, 'v1', DATE'2025-01-01'),
              (1, 'v2', DATE'2025-02-01'),
              (2, 'x',  DATE'2025-01-05') AS t(id, versao, data)
) WHERE rn = 1
```

`SELECT *, expressão` significa "todas as colunas e mais esta". O resultado tem duas linhas: o id 1 com a versão `v2` (a de fevereiro) e o id 2 com `x`.

No Databricks também existe o atalho `QUALIFY`, que filtra pelo resultado de uma janela sem subconsulta (você o vê na lição de agregações). Janelas são explicadas a fundo lá.

## Nulos: o valor que não é valor

`NULL` significa "desconhecido". Não é zero, não é texto vazio. Isso tem consequências que pegam até gente experiente:

- `NULL = NULL` **não** é verdadeiro; o resultado é `NULL` (dois desconhecidos não são "iguais" com certeza). Para testar, use `IS NULL` ou o operador **null-safe** (seguro para nulos) `<=>`, que trata dois nulos como iguais.
- `count(*)` conta todas as linhas; `count(coluna)` **ignora** nulos.
- Qualquer conta com NULL dá NULL: `5 + NULL = NULL`.
- `avg` (média) ignora nulos: a média de (10, NULL, 20) é 15, não 10.

Confira cada regra:

```sql
SELECT NULL = NULL   AS igual,   -- NULL
       NULL <=> NULL AS seguro,  -- true
       5 + NULL      AS conta    -- NULL
```

```sql
SELECT count(*) AS linhas,     -- 3: conta todas as linhas
       count(x) AS nao_nulos,  -- 2: pula o NULL
       avg(x)   AS media       -- 15.0: (10 + 20) / 2
FROM VALUES (10), (NULL), (20) AS t(x)
```

Você decide o que fazer com nulos conforme o significado do campo. Em Python, duas ferramentas:

- `df.fillna({...})`: preenche nulos. Recebe um **dicionário** Python: pares `"coluna": valor_padrão` entre chaves `{ }`, separados por vírgula.
- `df.na.drop(subset=[...])`: descarta linhas com nulo. `na` agrupa os métodos de tratamento de nulos; `subset=` é um **argumento nomeado** (você escreve o nome do parâmetro, um `=` e o valor) e recebe a lista de colunas a verificar.

```python
df = spark.createDataFrame([(1, None, "SP"), (2, 5.0, None)], "id INT, valor DOUBLE, uf STRING")

display(df.fillna({"valor": 0.0, "uf": "N/D"}))   # preencher com um padrão
display(df.na.drop(subset=["valor"]))             # descartar linhas sem valor
```

No primeiro resultado, o `valor` nulo da linha 1 virou `0.0` e a `uf` nula da linha 2 virou `N/D`. No segundo, só sobra a linha 2, a única com `valor` preenchido. (`None` é como o Python escreve nulo.)

Cuidado ao preencher com zero: "valor desconhecido" e "valor zero" são coisas diferentes, e a média muda.

## Datas e conversões seguras

Datas chegam em formatos diferentes (o arquivo `sujos` da lição "Lendo arquivos" tinha "06/01/2025"). Informe o formato explicitamente, com letras que dizem onde está cada parte: `dd` é o dia, `MM` é o mês (maiúsculo), `yyyy` é o ano com 4 dígitos. Assim, `'dd/MM/yyyy'` lê "06/01/2025" como 6 de janeiro.

E quando a conversão pode falhar, use as funções com prefixo `try_`: em vez de interromper o job inteiro com erro, elas devolvem NULL só naquela linha.

```sql
SELECT to_date('06/01/2025', 'dd/MM/yyyy')  AS data_br,            -- texto → data
       try_cast('abc' AS INT)               AS numero_invalido,    -- não é número: NULL
       coalesce(NULL, 'padrão')             AS primeiro_nao_nulo   -- 'padrão'
```

Você verá uma linha: `2025-01-06`, `NULL` e `padrão`.

- `to_date(texto, formato)`: converte texto em data, usando o formato informado.
- `try_cast(valor AS tipo)`: igual ao `CAST`, mas devolve NULL quando não dá para converter. No Databricks atual (modo ANSI ligado), `CAST('abc' AS INT)` dá **erro**; `try_cast` não. Este simulador roda com ANSI desligado, então aqui até o `CAST` comum devolveria NULL.
- `coalesce(a, b, c)`: devolve o primeiro valor não nulo da lista. Muito usado para preencher lacunas com um valor alternativo (você viu `F.coalesce` em "PySpark comando a comando 2").

## Na vida real

Um bom engenheiro **conta** antes e depois de cada etapa: quantas linhas entraram, quantas foram descartadas e por quê. Se a bronze tem 10.000 pedidos e a silver tem 6.000, alguém vai perguntar onde foram parar 4.000. Guarde os descartados numa **tabela de quarentena** (uma tabela à parte só com as linhas rejeitadas, para investigar depois), ou use as *expectations* (regras de qualidade) dos pipelines declarativos, que você vê no fim deste domínio e que fazem essa contabilidade sozinhas.

> **Pegadinha de prova:** `count(*)` conta tudo; `count(col)` ignora NULL. `NULL = NULL` é NULL. `dropDuplicates` não garante qual linha fica; para manter a mais recente use `ROW_NUMBER`. `try_cast` devolve NULL em vez de erro.

# @lesson id=d3-joins domain=3 title="Joins: tipos, semi/anti e broadcast"

Na primeira lição do curso ("Do zero: dados, tabelas, schemas e SQL") você viu que tabelas se ligam por chaves, e em "PySpark comando a comando 3" viu o comando `join`. O **join** é a operação que junta essas tabelas de volta: para cada linha de uma tabela, procura as linhas da outra que têm a mesma chave e as combina numa linha só. Saber qual tipo de join usar, e o que acontece quando as chaves não batem, é uma das habilidades mais cobradas em entrevistas de emprego e na prova.

## O que um join faz

Um join compara cada linha da tabela da esquerda (a primeira) com as linhas da direita (a segunda) e combina as que satisfazem a condição (normalmente "chaves iguais"). A pergunta que diferencia os tipos de join é: **o que fazer com as linhas que não encontram par?**

Exemplo mental com pedidos e clientes:

```text
pedidos                     clientes
id_pedido | id_cliente      id_cliente | nome
1001      | 16              16         | Ana
1002      | 38              20         | Bruno   ← cliente sem pedido
1003      | 99  ← cliente que não existe no cadastro
```

Nas quatro primeiras linhas da tabela abaixo, `pedidos` está à **esquerda**. Nas linhas de `left_semi` e `left_anti`, a pergunta é sobre clientes, então `clientes` fica à esquerda.

| Tipo | Pergunta que responde | Resultado no exemplo |
|---|---|---|
| `inner` | Quais pedidos têm cliente cadastrado? | só 1001 (16 casa) |
| `left` | Todos os pedidos, com o cliente quando houver | 1001 com Ana; 1002 e 1003 com `nome` NULL |
| `right` | Todos os clientes, com pedidos quando houver | o espelho do left: Ana com 1001; Bruno com pedido NULL |
| `full` | Tudo dos dois lados | 4 linhas: 1001 com Ana; 1002 e 1003 com `nome` NULL; Bruno com pedido NULL |
| `left_semi` | Quais clientes **têm** pedido? (só colunas da esquerda) | Ana; é um filtro, não junta colunas |
| `left_anti` | Quais clientes **não têm** pedido? | Bruno |
| `cross` | Todas as combinações possíveis | linhas × linhas: 3 pedidos × 2 clientes = 6 linhas (perigoso em tabelas grandes) |

`left_semi` e `left_anti` são **filtros**: devolvem linhas da esquerda, sem trazer colunas da direita, e nunca duplicam linhas. Em SQL, a mesma ideia se escreve com `WHERE EXISTS (subconsulta)` ("existe pelo menos uma linha na outra tabela que casa?") e `WHERE NOT EXISTS (...)`; semi e anti são o jeito eficiente de fazer isso.

## Na prática

Lembre os três argumentos de `df.join(outro, on, how)`: o DataFrame da direita, a chave e o tipo. O `print` do Python aceita vários valores separados por vírgula e os imprime lado a lado:

```python
# lê os pedidos e os clientes, ficando só com as colunas necessárias
pedidos = spark.read.json("/Volumes/main/default/raw/pedidos").select("id_pedido", "id_cliente", "valor_total")
clientes = spark.read.csv("/Volumes/main/default/raw/clientes", header=True, inferSchema=True).select("id_cliente", "nome", "uf")

display(pedidos.join(clientes, "id_cliente", "inner").limit(5))                               # pedidos com o cliente ao lado
print("pedidos (left):", pedidos.join(clientes, "id_cliente", "left").count())               # todos os pedidos
print("clientes sem pedido (anti):", clientes.join(pedidos, "id_cliente", "left_anti").count())  # clientes que nunca compraram
print("clientes com pedido (semi):", clientes.join(pedidos, "id_cliente", "left_semi").count())  # clientes que compraram
```

O que você verá: uma tabela com 5 pedidos, cada um com `nome` e `uf` do cliente ao lado; depois, três contagens. A primeira é o total de pedidos (o `left` não perde nenhum). A segunda e a terceira, somadas, dão o total de clientes do cadastro: cada cliente ou tem pedido ou não tem.

Repare que, no `semi`, um cliente com 5 pedidos aparece **uma** vez. No `inner`, apareceria 5 vezes.

### O mesmo em SQL

"Quantas vendas cada franquia teve, incluindo as que não venderam nada?" pede um `LEFT JOIN`, porque um `INNER` esconderia as franquias sem vendas.

Uma novidade de escrita: depois do nome da tabela, você pode dar um **apelido** curto (`f`, `t`), com ou sem `AS`. Daí em diante, `f.nome` quer dizer "a coluna `nome` da tabela `f`". Isso evita confusão quando as duas tabelas têm colunas com o mesmo nome.

```sql
SELECT f.nome, count(t.id_transacao) AS vendas                       -- nome da franquia e nº de vendas
FROM samples.padaria.franquias f                                     -- f = franquias (esquerda)
LEFT JOIN samples.padaria.vendas t ON f.id_franquia = t.id_franquia  -- t = vendas (direita)
GROUP BY f.nome                                                      -- uma linha por franquia
ORDER BY vendas DESC                                                 -- da que mais vendeu para a que menos vendeu
LIMIT 5                                                              -- só as 5 primeiras
```

Você verá 5 franquias com o número de vendas de cada uma, da maior para a menor. Neste conjunto de dados todas as franquias venderam, então o resultado coincide com o de um `INNER JOIN`; o `LEFT` é o que protege o relatório no dia em que abrir uma franquia nova, ainda sem vendas.

Note o `count(t.id_transacao)` em vez de `count(*)`: numa franquia sem vendas, o left join gera uma linha com NULL nas colunas de vendas, e `count(*)` contaria 1 venda que não existe. `count(coluna)` ignora o NULL e dá 0.

Em SQL, semi e anti também existem como `LEFT SEMI JOIN` e `LEFT ANTI JOIN`.

## A armadilha da multiplicação

Se a chave se repete **nos dois lados**, o join multiplica as linhas. Uma chave com 3 linhas na esquerda e 4 na direita gera 3 × 4 = 12 linhas, porque cada linha da esquerda casa com cada uma da direita. Isso infla somas silenciosamente: o faturamento aparece triplicado e ninguém percebe até o diretor perguntar. Antes de juntar, confirme que pelo menos um dos lados tem a chave **única** (por exemplo, comparando `count()` com `dropDuplicates([chave]).count()`).

## Como o Spark executa um join: broadcast x shuffle

Lembre da lição "Como o Spark funciona por dentro": para juntar linhas, as que têm a mesma chave precisam estar na mesma máquina. Há duas estratégias:

- **Shuffle join** (*sort-merge*: ordenar e intercalar): os **dois** lados são redistribuídos pela rede por chave, ordenados e casados. Funciona com tabelas de qualquer tamanho, mas é caro.
- **Broadcast join** (*broadcast* = transmitir para todos): se um lado é **pequeno**, o Spark envia uma cópia inteira dele para cada executor. A tabela grande **não se move**. Muito mais rápido.

O Spark tem **configurações**: ajustes com nome e valor que mudam o comportamento da sessão (você vê como ler e mudar na lição da camada gold). Uma delas, `spark.sql.autoBroadcastJoinThreshold` (*threshold* = limite), vale 10 MB por padrão: se a tabela pequena estiver abaixo disso, o Spark escolhe broadcast sozinho.

Você também pode **pedir** o broadcast com uma **dica** (*hint*): uma sugestão ao otimizador. A dica é a função `broadcast()`. Desta vez, em vez de importar o módulo inteiro como `F`, importamos só essa função, com `from ... import broadcast`; por isso ela é usada sem o `F.` na frente:

```python
from pyspark.sql.functions import broadcast   # importa só a função broadcast

vendas = spark.table("samples.padaria.vendas")
franquias = spark.table("samples.padaria.franquias")

vendas.join(broadcast(franquias), "id_franquia").explain()   # explain() mostra o plano, sem rodar
```

No plano aparece `BroadcastHashJoin` em vez de `SortMergeJoin`. O único movimento de dados é o `BroadcastExchange`, que é a cópia da tabela pequena (franquias) indo para os executors; a tabela de vendas é lida direto (`FileScan`), sem passar por shuffle.

## Detalhe de sintaxe que gera bugs

- Join por **nome** (`"id_cliente"` em Python ou `USING (id_cliente)` em SQL): o resultado tem **uma** coluna `id_cliente`.
- Join por **expressão** (`pedidos.id_cliente == clientes.id_cliente`): o resultado tem **duas** colunas com o mesmo nome, e qualquer referência posterior a `id_cliente` dá erro de ambiguidade (o Spark não sabe qual das duas você quer).

Em Python, `pedidos.id_cliente` é outro jeito de apontar para uma coluna: "a coluna `id_cliente` do DataFrame `pedidos`". Veja o problema e as duas saídas. O `try:` / `except` é o jeito do Python de **tentar** um código e, se der erro, executar outro bloco em vez de parar. `except Exception as e:` captura qualquer erro e o guarda com o nome `e`; `str(e)[:150]` transforma o erro em texto e mostra só os primeiros 150 caracteres:

```python
pedidos = spark.read.json("/Volumes/main/default/raw/pedidos").select("id_pedido", "id_cliente", "valor_total")
clientes = spark.read.csv("/Volumes/main/default/raw/clientes", header=True, inferSchema=True).select("id_cliente", "nome", "uf")

juntos = pedidos.join(clientes, pedidos.id_cliente == clientes.id_cliente)
print(juntos.columns)                      # id_cliente aparece duas vezes

try:
    juntos.select("id_cliente").show(1)    # ambíguo: qual dos dois?
except Exception as e:
    print("Erro:", str(e)[:150])

display(juntos.drop(clientes.id_cliente).limit(2))   # saída 1: remover a cópia da direita
```

Você verá a lista de colunas com `id_cliente` duas vezes, depois a mensagem `AMBIGUOUS_REFERENCE` e, por fim, duas linhas já sem a coluna repetida. A outra saída é escolher com o nome do DataFrame: `juntos.select(pedidos.id_cliente, "nome")`. A mais simples de todas: quando a chave tem o mesmo nome dos dois lados, faça o join por nome.

## Na vida real

Antes de qualquer join importante, engenheiros experientes conferem três coisas: a chave é única em pelo menos um lado? Quantas linhas entram e quantas saem? Quantas ficaram sem par (um `left_anti` responde)? Essas três contagens pegam a maioria dos bugs de join antes que cheguem ao relatório.

> **Pegadinha de prova:** `left_anti` = linhas sem par; `left_semi` = linhas com par, sem colunas da direita. Chave duplicada nos dois lados multiplica linhas. Broadcast evita o shuffle da tabela grande; o limite automático é 10 MB.

# @lesson id=d3-colunas domain=3 title="Manipulando colunas e linhas"

Esta é a lição do "dia a dia": criar colunas calculadas, aplicar regras condicionais, renomear, filtrar, ordenar e girar tabelas. É o vocabulário básico do PySpark que você vai usar em todo notebook. Quase todos os comandos você já viu um a um nas três lições "PySpark comando a comando"; aqui eles aparecem combinados, e alguns novos entram.

## O módulo `functions`

Quase tudo vem de `pyspark.sql.functions`, importado por convenção como `F`. Ele tem centenas de funções: texto (`upper`, `trim`, `regexp_replace`), datas (`date_format`, `datediff`), números (`round`), condicionais (`when`), e muitas outras. `F.col("nome")` faz referência a uma coluna. As de texto e de datas são o assunto da próxima lição.

Uma função nova aparece no exemplo abaixo: `F.date_format(coluna, formato)`, que transforma uma data em **texto** no formato pedido. As letras do formato são as mesmas da lição anterior: `yyyy` é o ano, `MM` é o mês. Assim, `"yyyy-MM"` gera "2025-03". Atenção: `MM` (maiúsculo) é mês, `mm` (minúsculo) é minuto.

## Um exemplo completo, comentado

```python
from pyspark.sql import functions as F

vendas = spark.table("samples.padaria.vendas")

resultado = (vendas
  .select("id_transacao", "produto", "quantidade", "valor_total", "forma_pagamento", "data_hora")  # 1
  .withColumn("faixa",                                                                              # 2
      F.when(F.col("valor_total") >= 100, "alta")
       .when(F.col("valor_total") >= 40, "média")
       .otherwise("baixa"))
  .withColumn("mes", F.date_format("data_hora", "yyyy-MM"))                                         # 3
  .withColumnRenamed("forma_pagamento", "pagamento")                                                # 4
  .filter("quantidade > 1")                                                                         # 5
  .orderBy(F.desc("valor_total")))                                                                  # 6

display(resultado.limit(10))
```

1. `select`: escolhe as colunas (e a ordem delas). Escolher só o que precisa é bom hábito: menos dados trafegando.
2. `when … otherwise`: o "se/senão" do Spark, equivalente ao `CASE WHEN` do SQL. As condições são avaliadas **em ordem**: uma venda de 150 entra em "alta" e para ali, mesmo também sendo ≥ 40 (maior ou igual a 40).
3. `date_format`: cria a coluna `mes` com o texto "ano-mês" de cada venda.
4. `withColumnRenamed`: renomeia `forma_pagamento` para `pagamento`.
5. `filter` aceita uma expressão SQL em texto (`"quantidade > 1"`) ou uma coluna (`F.col("quantidade") > 1`). As duas formas são equivalentes.
6. `orderBy(F.desc(...))`: ordena do maior para o menor. Lembre: ordenar causa shuffle.

O que você verá: as 10 vendas de maior valor entre as que têm mais de uma unidade. Por serem as maiores, todas caem na faixa "alta"; a coluna `pagamento` aparece no lugar de `forma_pagamento`, e `mes` mostra textos como "2025-03".

## Misturando SQL dentro do Python

Quando uma expressão fica mais clara em SQL, você pode escrevê-la como texto dentro do Python:

- `df.selectExpr("expr1", "expr2", ...)`: um `select` em que cada texto é um item da lista do `SELECT` do SQL, com `AS` e tudo.
- `F.expr("expressão")`: transforma um texto SQL numa coluna, para usar dentro de `select`, `withColumn`, `filter` etc.

```python
display(spark.table("samples.padaria.vendas")
        .selectExpr("produto",                                 # coluna como está
                    "quantidade * preco_unitario AS bruto",    # conta escrita em SQL
                    "upper(forma_pagamento) AS pag")           # função SQL upper
        .limit(3))
```

Você verá 3 linhas com o produto, o valor bruto (quantidade vezes preço) e a forma de pagamento em maiúsculas (como `PIX`).

O mesmo cálculo com `F.expr`, dentro de um `select` comum:

```python
from pyspark.sql import functions as F

vendas = spark.table("samples.padaria.vendas")
display(vendas.select("produto", F.expr("quantidade * preco_unitario").alias("bruto")).limit(3))
```

## Pivot: transformar linhas em colunas

Um lembrete prático antes do exemplo: as células de um notebook compartilham tudo o que já foi rodado. O bloco abaixo usa `F` sem importar porque o primeiro bloco desta lição já fez o `import`. Se você abrir o notebook do zero, rode antes as células de cima.

Pergunta de negócio: "quantas unidades de cada produto foram vendidas em cada forma de pagamento?" O resultado natural é uma tabela com produtos nas linhas e formas de pagamento nas **colunas**, como uma tabela dinâmica de planilha. Isso é um **pivot** (girar):

```python
vendas = spark.table("samples.padaria.vendas")

tabela = (vendas
    .groupBy("produto")                                      # uma linha por produto
    .pivot("forma_pagamento", ["pix", "cartao", "dinheiro"]) # uma coluna para cada forma de pagamento
    .agg(F.sum("quantidade")))                               # o que vai em cada célula: soma das unidades

display(tabela)
```

Você verá uma linha por produto e as colunas `pix`, `cartao` e `dinheiro`; cada célula traz quantas unidades daquele produto foram vendidas naquela forma de pagamento.

O segundo argumento do `pivot` é uma lista Python (`["pix", "cartao", "dinheiro"]`) com os valores que viram colunas. Informar essa lista é uma boa prática: sem ela, o Spark roda uma consulta extra só para descobrir os valores distintos.

O mesmo em SQL:

```sql
SELECT * FROM (
  SELECT produto, forma_pagamento, quantidade       -- 1. só as colunas que interessam
  FROM samples.padaria.vendas
)
PIVOT (
  sum(quantidade)                                   -- 2. o que vai em cada célula
  FOR forma_pagamento                               -- 3. a coluna cujos valores viram colunas
  IN ('pix' AS pix, 'cartao' AS cartao, 'dinheiro' AS dinheiro)  -- 4. quais valores, e o nome de cada coluna
)
```

1. A subconsulta (o `SELECT` entre parênteses) entrega só as colunas usadas. As que sobram, aqui `produto`, viram as linhas do resultado.
2. A agregação calculada em cada célula.
3. A coluna que será "girada".
4. A lista de valores e o nome que cada um ganha como coluna.

O resultado é idêntico ao da versão Python.

### Unpivot: o caminho contrário

Colunas virando linhas é o **unpivot**. É comum ao receber planilhas com um mês por coluna. Em Python, `df.unpivot(ids, colunas, nome_da_coluna_de_nomes, nome_da_coluna_de_valores)`:

```python
largo = spark.createDataFrame([("Croissant", 10, 12, 9)], "produto STRING, jan INT, fev INT, mar INT")

longo = largo.unpivot("produto",                 # coluna que se repete em cada linha
                      ["jan", "fev", "mar"],     # colunas que viram linhas
                      "mes",                     # nome da coluna que guarda o antigo nome da coluna
                      "unidades")                # nome da coluna que guarda o valor
display(longo)
```

Você verá 3 linhas: Croissant/jan/10, Croissant/fev/12 e Croissant/mar/9.

Em SQL, o equivalente é a cláusula `UNPIVOT`, escrita logo depois do `FROM`. O bloco está marcado para não rodar, porque este simulador não tem `UNPIVOT` em SQL; no Databricks ele funciona:

```sql norun
SELECT *
FROM VALUES ('Croissant', 10, 12, 9) AS t(produto, jan, fev, mar)   -- a mesma tabela "larga"
UNPIVOT (
  unidades              -- nome da coluna que guarda o valor
  FOR mes               -- nome da coluna que guarda o antigo nome da coluna
  IN (jan, fev, mar)    -- colunas que viram linhas
)
```

No Databricks, o resultado é o mesmo da versão Python: 3 linhas, uma por mês. A coluna `produto`, que não aparece dentro do `UNPIVOT`, se repete em cada linha.

## Na vida real

Código de produção (o que roda todo dia, sem ninguém olhando, alimentando relatórios reais) é lido muito mais vezes do que escrito. Escreva transformações como uma sequência de passos com uma responsabilidade cada, como no exemplo acima, em vez de uma única expressão gigante. E dê nomes de negócio às colunas finais (`faturamento`, não `sum(valor_total)`): é isso que o analista vai ver no dashboard.

> **Pegadinha de prova:** DataFrames são **imutáveis** e **lazy**: `withColumn` devolve um novo DataFrame e nada roda até uma **ação** (`count`, `collect`, `show`, `display`, `write`). `when` avalia as condições em ordem.

# @lesson id=d3-funcoes domain=3 title="PySpark do dia a dia: texto, datas e tipos"

A maior parte do trabalho real de transformação é limpar **texto** e calcular com **datas**. Esta lição reúne as funções que você vai usar quase todo dia, com exemplos sobre dados de clientes. Não tente decorar: entenda o que cada família faz e volte aqui como referência.

## Preparando os dados

```python
from pyspark.sql import functions as F

clientes = spark.read.csv("/Volumes/main/default/raw/clientes", header=True, inferSchema=True)
display(clientes.limit(3))
```

Você verá 3 clientes com as colunas `id_cliente`, `nome` (nome e sobrenome juntos), `email`, `cidade`, `uf`, `data_cadastro` (já lida como data, graças ao `inferSchema`) e `segmento`. Rode esta célula antes das próximas: elas usam `F` e `clientes`.

## Texto

### Dois conceitos antes do código

**Array e posição.** `F.split(coluna, " ")` quebra o texto em pedaços onde houver espaço e devolve um **array** (uma lista): "Bruno Almeida" vira `["Bruno", "Almeida"]`. Para pegar um pedaço, use `.getItem(posição)`. Atenção: em arrays, a contagem começa em **0**. `getItem(0)` é o primeiro pedaço, `getItem(1)` o segundo.

**Expressão regular** (*regex*). É um "molde" que descreve um padrão de texto. Alguns símbolos:

| Símbolo | Significa |
|---|---|
| `.` | qualquer caractere |
| `+` | "um ou mais" do que vem antes |
| `$` | o fim do texto |
| `( )` | um **grupo**: a parte que você quer capturar |
| `[0-9]` | um caractere entre 0 e 9 (um dígito) |
| `[^0-9]` | um caractere que **não** seja dígito (o `^` dentro dos colchetes nega) |

Assim, `"@(.+)$"` lê-se: "um `@`, depois um ou mais caracteres quaisquer (guardados no grupo 1) até o fim do texto". Em `"bruno.1@exemplo.com"`, o grupo 1 é `exemplo.com`.

### O exemplo

```python
texto = (clientes
    .select("nome", "email", "cidade")
    .withColumn("primeiro_nome", F.split("nome", " ").getItem(0))        # quebra por espaço e pega o 1º pedaço (posição 0)
    .withColumn("dominio", F.regexp_extract("email", "@(.+)$", 1))        # grupo 1 da regex: o que vem depois do @
    .withColumn("nome_minusculo", F.lower("nome"))                        # tudo minúsculo
    .withColumn("cidade_maiuscula", F.upper("cidade"))                    # tudo maiúsculo
    .withColumn("tamanho_nome", F.length("nome"))                         # quantos caracteres
    .withColumn("rotulo", F.concat_ws(" - ", "nome", "cidade")))         # junta com o separador " - "

display(texto.limit(5))
```

- `F.regexp_extract(coluna, regex, grupo)`: devolve o pedaço do texto que casou com o grupo indicado. Se nada casar, devolve texto vazio.
- `F.length(coluna)`: conta os caracteres, incluindo espaços.
- `F.concat_ws(separador, col1, col2, ...)`: junta textos, pondo o separador entre eles (*ws* = *with separator*).

Você verá, para "Bruno Almeida" do Rio de Janeiro: `primeiro_nome` = Bruno, `dominio` = exemplo.com, `nome_minusculo` = bruno almeida, `cidade_maiuscula` = RIO DE JANEIRO, `tamanho_nome` = 13 e `rotulo` = "Bruno Almeida - Rio de Janeiro".

As que mais aparecem:

| Função | Faz | Exemplo |
|---|---|---|
| `trim`, `ltrim`, `rtrim` | Remove espaços nas duas pontas, só à esquerda, só à direita | `" Ana "` → `"Ana"` |
| `upper`, `lower`, `initcap` | Maiúsculas, minúsculas, iniciais maiúsculas | `initcap("são paulo")` → `"São Paulo"` |
| `split(col, padrão)` | Quebra em array | `"Ana Lima"` → `["Ana", "Lima"]` |
| `substring(col, pos, n)` | `n` caracteres a partir da posição `pos` (começa em **1**) | `substring("2025-03", 1, 4)` → `"2025"` |
| `concat`, `concat_ws` | Junta textos; `concat_ws` usa separador e **ignora nulos** | |
| `regexp_replace(col, regex, novo)` | Substitui o que casar com a regex | tirar tudo que não é dígito de um CPF |
| `regexp_extract(col, regex, grupo)` | Extrai um grupo da regex | domínio do e-mail |
| `lpad(col, tamanho, preenchimento)`, `rpad` | Completa à esquerda (ou à direita) até um tamanho | `lpad("1310100", 8, "0")` → `"01310100"` |

Repare na diferença de contagem: `getItem` (arrays) começa em 0; `substring` (texto) começa em 1.

Um caso real: CPF chega como `"123.456.789-09"`, `"12345678909"` ou `" 123 456 789 09 "`. Para padronizar, remova tudo que não for dígito, trocando cada caractere que casa com `[^0-9]` por texto vazio (`""`).

O DataFrame de teste usa a forma curta de `createDataFrame`: uma lista de tuplas de um valor só (repare na vírgula em `("...",)`) e, no lugar do schema, só a lista com o nome da coluna (`["cpf"]`); o tipo é deduzido.

```python
docs = spark.createDataFrame([("123.456.789-09",), ("12345678909",), (" 123 456 789 09 ",)], ["cpf"])
display(docs.withColumn("cpf_limpo", F.regexp_replace("cpf", "[^0-9]", "")))
```

As três linhas ficam com `cpf_limpo` igual a `12345678909`.

Cuidado com `concat`: se qualquer parte for nula, o resultado inteiro vira nulo. `concat_ws` simplesmente pula as partes nulas. Compare:

```python
pessoas = spark.createDataFrame([("Ana", "Lima"), ("Bruno", None)], "nome STRING, sobrenome STRING")

display(pessoas.select(
    F.concat("nome", F.lit(" "), "sobrenome").alias("com_concat"),   # Bruno + nulo = nulo
    F.concat_ws(" ", "nome", "sobrenome").alias("com_concat_ws")))   # pula o nulo
```

Na linha de Ana, as duas colunas dão "Ana Lima". Na de Bruno, `com_concat` fica nulo e `com_concat_ws` mostra "Bruno".

## Datas e horários

Datas são onde mais aparecem bugs silenciosos. Primeiro, garanta o **tipo**: uma data em texto não ordena nem calcula direito (você viu a comparação letra por letra na lição de limpeza).

As funções do exemplo, na ordem:

- `F.year`, `F.month`: extraem o ano e o mês (como números).
- `F.date_trunc("month", col)`: "arredonda para baixo" até o primeiro dia do mês, à meia-noite.
- `F.current_date()`: a data de hoje (sem argumentos, por isso os parênteses vazios).
- `F.datediff(fim, inicio)`: quantos dias entre duas datas.
- `F.date_add(col, n)`: soma `n` dias.
- `F.date_format(col, formato)`: data → texto, como na lição anterior.

```python
datas = (clientes
    .select("nome", "data_cadastro")
    .withColumn("ano", F.year("data_cadastro"))                                   # 2024
    .withColumn("mes", F.month("data_cadastro"))                                  # 2
    .withColumn("inicio_do_mes", F.date_trunc("month", "data_cadastro"))          # 2024-02-01 00:00:00
    .withColumn("dias_de_casa", F.datediff(F.current_date(), "data_cadastro"))    # dias desde o cadastro até hoje
    .withColumn("fim_do_teste", F.date_add("data_cadastro", 30))                  # cadastro + 30 dias
    .withColumn("ano_mes", F.date_format("data_cadastro", "yyyy-MM")))            # "2024-02"

display(datas.limit(5))
```

Para Bruno, cadastrado em 2024-02-04, você verá `ano` 2024, `mes` 2, `inicio_do_mes` 2024-02-01 00:00:00, `fim_do_teste` 2024-03-05 e `ano_mes` "2024-02". O valor de `dias_de_casa` depende do dia em que você roda, porque usa a data de hoje.

| Função | Faz |
|---|---|
| `to_date(col, formato)`, `to_timestamp(col, formato)` | Texto → data / data e hora |
| `date_format(col, formato)` | Data → texto no formato pedido |
| `year`, `month`, `dayofmonth`, `dayofweek`, `hour` | Extrai partes (em `dayofweek`, 1 é domingo e 7 é sábado) |
| `date_trunc("month", col)` | "Arredonda" para o início do mês (ou `"day"`, `"hour"`, `"year"`) |
| `datediff(fim, inicio)` | Dias entre duas datas |
| `months_between(fim, inicio)` | Meses entre duas datas (com fração, como 34.13) |
| `date_add`, `date_sub`, `add_months` | Soma dias, subtrai dias, soma meses |
| `current_date()`, `current_timestamp()` | Hoje / agora (data e hora) |

Formatos que pegam muita gente: `yyyy` é ano, `MM` é **mês**, `mm` é **minuto**, `dd` é dia, `HH` é hora de 0 a 23. Datas brasileiras precisam do formato explícito: `to_date("06/01/2025", "dd/MM/yyyy")`.

O `date_trunc` é o segredo dos relatórios mensais: agrupar por `date_trunc("month", data)` junta todas as vendas do mês numa linha, e o resultado continua sendo um valor de data e hora (*timestamp*), não texto, por isso ordena corretamente.

## Tipos e schemas explícitos

Você já viu schemas em texto DDL (`"id INT, nome STRING"`, o mesmo formato do `CREATE TABLE`). Em código de produção, também se usa a forma de **objetos**, que permite dizer, coluna a coluna, se ela aceita nulo:

- `StructType([...])`: o schema inteiro, com uma lista de colunas.
- `StructField(nome, tipo, aceita_nulo)`: uma coluna. O terceiro valor é `True` (verdadeiro: aceita nulo) ou `False` (falso: não aceita).
- `IntegerType()`, `StringType()`, `DoubleType()`: os tipos. Os parênteses vazios criam o objeto do tipo.

A primeira linha importa esses cinco nomes de uma vez, separados por vírgula:

```python
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

schema = StructType([
    StructField("id_produto", IntegerType(), False),   # False = não aceita nulo
    StructField("nome", StringType(), True),
    StructField("categoria", StringType(), True),
    StructField("preco", DoubleType(), True),
])

produtos = spark.read.csv("/Volumes/main/default/raw/produtos", schema=schema, sep=";", header=True)
produtos.printSchema()
```

Repare num detalhe do resultado: `id_produto` aparece como `nullable = true`, apesar do `False`. Isso é comportamento do Spark: **na leitura de arquivos**, ele trata todas as colunas como anuláveis, porque não tem como garantir o que vem no arquivo. Os tipos, esses sim, são respeitados. Para impedir nulos de verdade, use uma constraint `NOT NULL` na tabela Delta (lição de Delta).

Para converter tipos de colunas existentes, use `cast`: `F.col("preco").cast("decimal(10,2)")` (número exato com até 10 dígitos, 2 deles depois da vírgula). Quando o valor pode estar sujo, `try_cast` devolve nulo em vez de falhar; no Python, use-o por meio de `F.expr("try_cast(preco AS DOUBLE)")`.

## Juntando DataFrames verticalmente

Para empilhar dois DataFrames (por exemplo, vendas de janeiro e de fevereiro), use **`unionByName`**, que casa as colunas pelo **nome**. O `union` comum casa pela **posição**, e se as colunas estiverem em outra ordem, mistura dados sem dar erro:

```python
jan = spark.createDataFrame([(1, "pix")], "id INT, pagamento STRING")
fev = spark.createDataFrame([("cartao", 2)], "pagamento STRING, id INT")   # mesmas colunas, ordem trocada
display(jan.unionByName(fev))
```

Você verá duas linhas corretas: `1, pix` e `2, cartao`. Com `union`, o Spark poria "cartao" na coluna `id` e 2 na coluna `pagamento`.

`unionByName(outro, allowMissingColumns=True)` (argumento nomeado) aceita colunas que só existem de um lado, preenchendo com nulo.

## Organizando transformações em funções

Em vez de uma cadeia gigante, escreva **funções** pequenas que recebem e devolvem DataFrame. Uma função em Python é um bloco de código com nome, que você define uma vez e usa quantas vezes quiser:

- `def nome(parametro):` começa a definição; `parametro` é o valor que a função recebe.
- As linhas de dentro ficam **recuadas** (com espaços no início): é assim que o Python sabe o que pertence à função.
- `return` devolve o resultado.

`df.transform(funcao)` chama a função passando o DataFrame. Repare que se escreve o nome da função **sem parênteses**: você entrega a função para o `transform` chamar.

```python
def padronizar_texto(df):
    return df.withColumn("nome", F.initcap(F.trim("nome")))        # tira espaços e põe iniciais maiúsculas

def adicionar_auditoria(df):
    return df.withColumn("processado_em", F.current_timestamp())   # registra quando foi processado

resultado = clientes.transform(padronizar_texto).transform(adicionar_auditoria)
display(resultado.select("nome", "processado_em").limit(3))
```

Você verá 3 nomes com iniciais maiúsculas e, ao lado, a data e a hora do momento em que a célula rodou.

Cada função tem um nome que diz o que faz e pode ser **testada sozinha** (veja a lição "Código de produção: funções, testes e estrutura do projeto", no domínio 5).

## Na vida real

Texto e data sujos são a causa número um de relatórios errados: "São Paulo" e "sao paulo" viram duas cidades, e uma data lida no formato americano troca dia e mês sem dar erro. Por isso, as funções desta lição costumam ficar juntas numa etapa de padronização da silver, escritas como funções com nomes claros e testadas.

> **Pegadinha de prova:** `MM` é mês e `mm` é minuto. `concat` com nulo dá nulo; `concat_ws` ignora nulos. `union` casa colunas por posição; `unionByName`, por nome. `substring` começa em 1.

# @lesson id=d3-agg domain=3 title="Agregações e funções de janela"

Agregar é resumir muitas linhas em poucas: total por mês, média por loja, maior venda por produto. As **funções de janela** vão além: calculam sobre um grupo **sem juntar as linhas**, o que permite rankings, acumulados e comparações com o período anterior. Janelas aparecem em quase toda entrevista técnica de dados.

## Agregação: muitas linhas viram uma por grupo

Vamos montar uma consulta de agregação aos poucos, uma função de cada vez. Todas usam `GROUP BY produto`: o resultado tem **uma linha por produto**, e cada função resume as vendas daquele produto.

**Passo 1: contar.** `count(*)` conta quantas linhas há em cada grupo. `AS vendas` dá nome à coluna. `ORDER BY vendas DESC` põe as maiores contagens primeiro, e `LIMIT 3` mostra só 3 linhas.

```sql
SELECT produto,
       count(*) AS vendas        -- quantas vendas cada produto teve
FROM samples.padaria.vendas
GROUP BY produto
ORDER BY vendas DESC
LIMIT 3
```

Você verá os 3 produtos com mais vendas, cada um com seu número de vendas.

**Passo 2: somar, tirar média e arredondar.**

- `sum(coluna)`: soma os valores do grupo.
- `avg(coluna)`: a média.
- `round(valor, 2)`: arredonda para 2 casas decimais. Em `round(avg(valor_total), 2)`, leia de dentro para fora: primeiro calcula a média, depois arredonda.

```sql
SELECT produto,
       sum(quantidade)            AS unidades,       -- total de unidades
       avg(valor_total)           AS media_bruta,    -- média com todas as casas
       round(avg(valor_total), 2) AS ticket_medio    -- a mesma média, com 2 casas
FROM samples.padaria.vendas
GROUP BY produto
ORDER BY unidades DESC
LIMIT 3
```

Compare `media_bruta` (com muitas casas, como 107.42857142857143) e `ticket_medio` (107.43). *Ticket médio* é o jargão do varejo para "valor médio por venda".

**Passo 3: duas funções muito úteis.**

- `count_if(condição)`: conta só as linhas que satisfazem a condição. Evita o truque antigo `sum(CASE WHEN condição THEN 1 ELSE 0 END)` (somar 1 para cada linha que satisfaz e 0 para as outras).
- `max_by(x, y)`: o valor de `x` na linha em que `y` é máximo. "Qual franquia fez a maior venda deste produto?" numa linha só. `min_by` é o inverso.

```sql
SELECT produto,
       count_if(forma_pagamento = 'pix')  AS no_pix,               -- vendas pagas no pix
       max(valor_total)                   AS maior_venda,          -- o maior valor
       max_by(id_franquia, valor_total)   AS franquia_maior_venda  -- a franquia daquela maior venda
FROM samples.padaria.vendas
GROUP BY produto
LIMIT 3
```

Para cada produto, você verá quantas vendas foram no pix, o valor da maior venda e o `id_franquia` da franquia que a fez.

**Passo 4: tudo junto, com filtro de grupos.** `HAVING` filtra **grupos** depois de agregar (o `WHERE` filtra linhas antes):

```sql
SELECT produto,
       count(*)                                AS vendas,
       sum(quantidade)                         AS unidades,
       round(avg(valor_total), 2)              AS ticket_medio,
       count_if(forma_pagamento = 'pix')       AS no_pix,
       max_by(id_franquia, valor_total)        AS franquia_maior_venda
FROM samples.padaria.vendas
GROUP BY produto
HAVING count(*) > 20          -- só produtos com mais de 20 vendas
ORDER BY unidades DESC
```

Você verá uma linha por produto, do que mais vendeu unidades para o que menos vendeu, com as cinco métricas lado a lado. Neste conjunto de dados, todos os produtos têm mais de 20 vendas, então o `HAVING` não corta nenhum. Para vê-lo agir, troque `20` por `33` e rode de novo: só sobram os produtos com 34 vendas ou mais.

Mais uma função que vale conhecer:

- `count(DISTINCT col)`: quantos valores **diferentes** existem. Em tabelas enormes, `approx_count_distinct(col)` é muito mais rápido, ao custo de um pequeno erro (por padrão, até cerca de 5%). Em tabelas pequenas, os dois costumam dar o mesmo número.

Regra que gera erro de iniciante: **toda coluna no SELECT precisa estar no GROUP BY ou dentro de uma agregação**. Se você agrupa por produto e pede `id_franquia` solto, o Spark não sabe qual das várias franquias mostrar, e dá erro. `GROUP BY ALL` agrupa automaticamente por todas as colunas não agregadas.

## Janelas: calcular sobre um grupo sem colapsar

Compare:

- `GROUP BY id_franquia`: uma linha **por franquia**.
- Janela `PARTITION BY id_franquia`: **todas as linhas continuam**, e cada uma ganha um valor calculado sobre o grupo dela (por exemplo, sua posição no ranking da franquia).

Você já usou uma janela na lição de limpeza: `ROW_NUMBER() OVER (PARTITION BY id ORDER BY data DESC)`. Toda função de janela tem essa forma: `função() OVER ( definição da janela )`. A definição tem três partes:

- **`PARTITION BY`**: define os grupos (como o GROUP BY, mas sem juntar). Sem ele, a tabela inteira é um grupo só.
- **`ORDER BY`**: ordena as linhas dentro de cada grupo.
- **Frame** (moldura, opcional): quais linhas, em relação à atual, entram no cálculo. Por exemplo, `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW` significa "as 2 linhas anteriores e a atual".

### As três funções de ranking

Elas só diferem no **empate**. Veja com três valores, 100, 100 e 80 (sem `PARTITION BY`, então é um ranking único):

```sql
SELECT produto, valor,
       row_number() OVER (ORDER BY valor DESC) AS row_number_,  -- sempre 1, 2, 3
       rank()       OVER (ORDER BY valor DESC) AS rank_,        -- empate divide a posição e pula a seguinte
       dense_rank() OVER (ORDER BY valor DESC) AS dense_rank_   -- empate divide a posição, sem pular
FROM VALUES ('a', 100), ('b', 100), ('c', 80) AS t(produto, valor)
```

O `_` no fim dos nomes das colunas (`rank_`, por exemplo) é só para o nome da coluna não ficar igual ao nome da função, o que deixaria a leitura confusa.

| Função | Resultado | Uso |
|---|---|---|
| `row_number` | 1, 2, 3 | Deduplicação (exatamente uma linha com 1) |
| `rank` | 1, 1, 3 | Ranking esportivo (pula posições) |
| `dense_rank` | 1, 1, 2 | "Top N" sem buracos |

### Ranking: os 3 produtos mais vendidos de cada franquia

Uma pergunta clássica de entrevista, "top N por grupo", que não dá para resolver só com GROUP BY. Em PySpark, a janela é montada com o objeto `Window`, que fica num módulo próprio:

- `Window.partitionBy("id_franquia").orderBy(F.desc("receita"))`: o equivalente a `OVER (PARTITION BY id_franquia ORDER BY receita DESC)`. Guardamos essa definição na variável `janela`.
- `F.dense_rank().over(janela)`: aplica a função de ranking **sobre** essa janela.

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window          # Window vem de outro módulo

vendas = spark.table("samples.padaria.vendas")

# passo 1: receita total de cada produto em cada franquia (GROUP BY comum)
receita = vendas.groupBy("id_franquia", "produto").agg(F.sum("valor_total").alias("receita"))

# passo 2: a janela: cada franquia separada, da maior receita para a menor
janela = Window.partitionBy("id_franquia").orderBy(F.desc("receita"))

# passo 3: numerar dentro de cada franquia e ficar com as posições 1 a 3
top3 = (receita
    .withColumn("posicao", F.dense_rank().over(janela))
    .filter("posicao <= 3"))

display(top3.orderBy("id_franquia", "posicao"))
```

Você verá, para cada franquia, 3 linhas (ou mais, se houver empate) com o produto, a receita e a posição 1, 2 ou 3. Alguns valores aparecem com muitas casas, como `250.20000000000002`: é a imprecisão do tipo `DOUBLE` que você viu na primeira lição do curso. Um `F.round(..., 2)` resolveria a exibição.

### Acumulado e comparação com o período anterior

- `sum(...) OVER (ORDER BY ...)`: soma acumulada. Com `ORDER BY` na janela e sem frame, o Spark soma da primeira linha até a atual.
- `lag(col)`: valor da linha **anterior**. `lead(col)`: da **próxima**. Ótimos para "variação em relação a ontem".

Neste exemplo, `date(data_hora)` corta a hora e deixa só a data, para agrupar por dia:

```sql
SELECT date(data_hora)                                          AS dia,           -- uma linha por dia
       sum(valor_total)                                         AS receita,       -- receita do dia
       sum(sum(valor_total)) OVER (ORDER BY date(data_hora))   AS acumulado,     -- soma de todos os dias até este
       lag(sum(valor_total)) OVER (ORDER BY date(data_hora))   AS dia_anterior   -- receita da linha anterior
FROM samples.padaria.vendas
GROUP BY ALL
ORDER BY dia
LIMIT 10
```

O `sum(sum(valor_total))` parece estranho, mas faz sentido pela ordem de execução: o `GROUP BY` roda primeiro e produz `sum(valor_total)` por dia; a janela roda depois, **sobre o resultado agrupado**, somando os totais diários.

O que você verá: 10 dias. Na primeira linha, `acumulado` é igual à `receita` e `dia_anterior` é NULL, porque não existe linha anterior. Da segunda linha em diante, `acumulado` cresce e `dia_anterior` repete a receita da linha de cima.

Repare que a lista pula de 2025-01-01 para 2025-01-03: no dia 2 não houve vendas, então esse dia não tem linha. O `lag` olha a **linha** anterior, não o dia anterior do calendário; por isso o `dia_anterior` do dia 3 traz a receita do dia 1. Se precisar de todos os dias, inclusive os sem vendas, junte com uma dimensão de data (lição de modelagem).

### Frame: média móvel de 3 dias

O frame entra quando você quer só algumas linhas vizinhas. Aqui, a média da receita da linha atual e das 2 linhas anteriores (como no `lag`, são linhas, e dias sem vendas não contam). Leia a expressão de dentro para fora: `sum(valor_total)` é a receita do dia; `avg(...) OVER (...)` tira a média dessas receitas dentro do frame; `round(..., 2)` arredonda o resultado:

```sql
SELECT date(data_hora)  AS dia,
       sum(valor_total) AS receita,
       round(avg(sum(valor_total)) OVER (
             ORDER BY date(data_hora)
             ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 2) AS media_3_dias   -- linha atual + 2 anteriores
FROM samples.padaria.vendas
GROUP BY ALL
ORDER BY dia
LIMIT 5
```

Na primeira linha, a média é a própria receita (não há anteriores); na segunda, a média de 2 dias; da terceira em diante, a média de 3.

### QUALIFY: filtrar pelo resultado da janela

O `WHERE` roda antes das janelas, por isso não consegue filtrar por elas (foi por isso que a lição de limpeza usou subconsulta). O Databricks oferece `QUALIFY`, que filtra **depois** das janelas:

```sql
SELECT *
FROM VALUES (1, 'v1', DATE'2025-01-01'),
            (1, 'v2', DATE'2025-02-01'),
            (2, 'x',  DATE'2025-01-05') AS t(id, versao, data)
QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY data DESC) = 1   -- fica só a mais recente de cada id
```

O resultado é o mesmo da subconsulta da lição de limpeza: `v2` para o id 1 e `x` para o id 2.

## Subtotais: ROLLUP e CUBE

`GROUP BY ROLLUP (a, b)` gera, numa consulta só, os totais por `a` e `b`, os subtotais por `a` e o total geral. `CUBE` gera todas as combinações (inclusive subtotais só por `b`). As linhas de subtotal aparecem com NULL na coluna que foi "somada por cima".

```sql
SELECT id_franquia, forma_pagamento, count(*) AS vendas
FROM samples.padaria.vendas
WHERE id_franquia <= 2                                  -- só 2 franquias, para o resultado caber na tela
GROUP BY ROLLUP (id_franquia, forma_pagamento)
ORDER BY id_franquia, forma_pagamento
```

Você verá: uma linha com as duas colunas NULL (o total geral das duas franquias); para cada franquia, uma linha com `forma_pagamento` NULL (o subtotal da franquia) e uma linha por forma de pagamento.

## Na vida real

Janelas sem `PARTITION BY` jogam **todos os dados numa única partição** física (um único pedaço, processado por uma única task) para ordenar, e num volume grande isso trava o job. O Spark até avisa no log (o registro de mensagens da execução). Sempre que possível, particione a janela.

> **Pegadinha de prova:** `row_number` (1,2,3), `rank` (1,1,3), `dense_rank` (1,1,2). Janela não reduz o número de linhas; `GROUP BY` reduz. `HAVING` filtra grupos, `WHERE` filtra linhas. Para filtrar pelo resultado de uma janela, use subconsulta ou `QUALIFY`.

# @lesson id=d3-delta domain=3 title="Delta: MERGE, UPDATE, DELETE, time travel e manutenção"

Na lição "Lakehouse, Delta Lake e Unity Catalog" você viu **como** o Delta funciona por dentro: arquivos Parquet mais um log de commits (cada alteração vira uma nova **versão** da tabela). Esta lição usa esse conhecimento no dia a dia: alterar dados, sincronizar tabelas com `MERGE`, voltar no tempo quando algo dá errado e manter a tabela saudável.

## UPDATE e DELETE

Num data lake de arquivos puros (só arquivos numa pasta, sem o log do Delta), alterar uma linha era praticamente impossível. Com Delta, é SQL comum. Vamos por partes. Numa mesma célula, vários comandos SQL são separados por **ponto e vírgula** (`;`).

**Criar e preencher.** `CREATE OR REPLACE TABLE nome (coluna TIPO, ...)` cria uma tabela vazia com essas colunas. `INSERT INTO nome VALUES (...), (...)` acrescenta linhas, na ordem das colunas:

```sql
CREATE OR REPLACE TABLE main.default.dim_produto (id INT, nome STRING, preco DOUBLE);
INSERT INTO main.default.dim_produto VALUES (1, 'Pão', 18.9), (2, 'Croissant', 9.5);
SELECT * FROM main.default.dim_produto
```

Você verá os dois produtos.

**Alterar.** `UPDATE tabela SET coluna = novo_valor WHERE condição` muda só as linhas que satisfazem a condição. Sem `WHERE`, mudaria **todas**:

```sql
UPDATE main.default.dim_produto SET preco = preco * 1.1 WHERE id = 1;   -- aumento de 10% no produto 1
SELECT * FROM main.default.dim_produto
```

O Pão passa de 18.9 para 20.79 (18.9 × 1.1); o Croissant não muda.

**Apagar.** `DELETE FROM tabela WHERE condição` remove as linhas que satisfazem a condição:

```sql
DELETE FROM main.default.dim_produto WHERE id = 2;
SELECT * FROM main.default.dim_produto
```

Sobra uma linha: `1, Pão, 20.79`.

Lembre do que acontece por baixo: Parquet não pode ser editado, então o `UPDATE` **reescreve** o arquivo que contém a linha e registra no log "remova o arquivo antigo, adicione o novo". Em tabelas grandes, reescrever arquivos inteiros para mudar uma linha é caro. Por isso o Databricks usa **deletion vectors** (vetores de exclusão): em vez de reescrever, marca a linha antiga como apagada num pequeno arquivo à parte, e a reescrita fica para depois.

## MERGE: o comando mais importante do engenheiro de dados

Cenário real: todo dia chega um arquivo com produtos. Alguns são **novos**, outros já existem e tiveram **o preço alterado**. Você precisa atualizar os existentes e inserir os novos. Isso se chama **upsert** (update + insert), e o comando é o `MERGE`.

Aqui a "origem" é uma tabelinha escrita com `VALUES` (como na lição de limpeza), fazendo o papel do arquivo do dia. `AS destino` e `AS origem` são apelidos, para escrever `destino.id` e `origem.id`:

```sql
MERGE INTO main.default.dim_produto AS destino
USING (SELECT * FROM VALUES (1, 'Pão Italiano', 21.0), (3, 'Baguete', 8.0) AS s(id, nome, preco)) AS origem
ON destino.id = origem.id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

Leia em voz alta:

- `MERGE INTO destino USING origem`: vou aplicar a origem (o arquivo novo) no destino (a tabela).
- `ON destino.id = origem.id`: é assim que eu sei se um produto "já existe".
- `WHEN MATCHED THEN UPDATE SET *`: se existe, atualize todas as colunas com os valores da origem (o `*` quer dizer "todas as colunas"). O produto 1 vira "Pão Italiano", 21.0.
- `WHEN NOT MATCHED THEN INSERT *`: se não existe, insira com todas as colunas. A Baguete entra.

O MERGE devolve um resumo: `num_affected_rows` = 2 (linhas mexidas no total), `num_updated_rows` = 1, `num_deleted_rows` = 0 e `num_inserted_rows` = 1. Depois dele, a tabela tem o Pão Italiano a 21.0 e a Baguete a 8.0.

Tudo numa **transação** só: ou o MERGE inteiro acontece, ou nada (é o "A" de ACID, da lição "Lakehouse, Delta Lake e Unity Catalog").

Variações que a prova e o trabalho usam (ilustrações; a coluna `excluido` não existe na nossa origem):

- `WHEN MATCHED AND origem.excluido = true THEN DELETE`: apaga quando a origem marca exclusão.
- `WHEN NOT MATCHED BY SOURCE THEN DELETE`: apaga do destino o que **sumiu** da origem (sincronização completa).
- `WHEN MATCHED THEN UPDATE SET preco = origem.preco`: atualiza só algumas colunas, em vez de `*`.

**O erro mais comum de MERGE:** se duas linhas da origem casarem com a mesma linha do destino (por exemplo, o arquivo veio com o produto 1 duas vezes), o MERGE **falha**, porque não sabe qual aplicar. A solução é deduplicar a origem antes, com o `ROW_NUMBER` (ou o `QUALIFY`) da lição de limpeza.

## Histórico, time travel e RESTORE

Cada operação acima gerou uma versão:

```sql
DESCRIBE HISTORY main.default.dim_produto
```

Você verá uma linha por versão, **da mais recente para a mais antiga**: a versão 4 é o MERGE, a 3 o DELETE, a 2 o UPDATE, a 1 o INSERT (que aparece como `WRITE`) e a 0 o CREATE. Leia as colunas `version` (número da versão), `timestamp` (quando), `userName` (quem), `operation` (o quê) e `operationMetrics`, que diz quantas linhas cada operação afetou. Esse histórico é uma auditoria gratuita: quem mudou o quê e quando.

**Time travel** (viagem no tempo) é consultar uma versão antiga:

```sql
SELECT * FROM main.default.dim_produto VERSION AS OF 1
```

A versão 1 é logo depois do INSERT: você verá Pão a 18.9 e Croissant a 9.5, como se o UPDATE, o DELETE e o MERGE nunca tivessem acontecido. A tabela atual não muda.

Também dá para escolher pelo horário: `SELECT * FROM tabela TIMESTAMP AS OF '2025-03-01 10:00'` mostra a tabela como estava naquele momento. Se alguém estragou a tabela, você **restaura**:

```sql
RESTORE TABLE main.default.dim_produto TO VERSION AS OF 1
```

O resultado é um resumo de arquivos (quantos foram removidos e restaurados, e o tamanho). A partir daí, a tabela volta a ter Pão a 18.9 e Croissant a 9.5.

O `RESTORE` não apaga o histórico: ele cria uma **nova** versão (a 5) cujo conteúdo é igual ao da versão 1. Se o restore também foi um engano, dá para desfazê-lo.

## Schema enforcement e evolution, na prática

O Delta **recusa** gravar dados com colunas que a tabela não tem (*schema enforcement*, imposição do schema). Para aceitar a coluna nova de propósito, você pede *schema evolution* (evolução do schema) com a opção `mergeSchema`.

No código abaixo, o `try:` / `except` (que você viu na lição de joins) **tenta** gravar e, se der erro, imprime a mensagem em vez de parar a célula. `str(e)[:160]` mostra só os primeiros 160 caracteres do erro:

```python
# um produto com uma coluna a mais: "tipo"
novo = spark.createDataFrame([(9, "Torta", 50.0, "doce")], "id INT, nome STRING, preco DOUBLE, tipo STRING")

try:
    novo.write.mode("append").saveAsTable("main.default.dim_produto")      # 1ª tentativa: sem permissão para coluna nova
except Exception as e:
    print("Bloqueado pelo schema enforcement:", str(e)[:160])

novo.write.mode("append").option("mergeSchema", "true").saveAsTable("main.default.dim_produto")  # 2ª: aceita a coluna nova
display(spark.table("main.default.dim_produto"))
```

O que você verá: primeiro a mensagem de bloqueio (*schema mismatch*, schema incompatível). Depois, a tabela com três linhas: Pão e Croissant com `tipo` NULL (eles não tinham essa informação) e a Torta com `tipo` = doce.

As opções de escrita que você precisa distinguir:

| Comando | Dados | Schema |
|---|---|---|
| `mode("append")` | Acrescenta | Precisa bater (ou `.option("mergeSchema", "true")`) |
| `mode("overwrite")` | Substitui tudo | Precisa bater |
| `mode("overwrite")` + `.option("overwriteSchema", "true")` | Substitui tudo | Substitui também |
| `INSERT OVERWRITE tabela SELECT ...` (SQL) | Substitui tudo | Mantém o atual |
| `CREATE OR REPLACE TABLE` | Substitui tudo | Novo, mantendo o histórico |

## Manutenção: mantendo a tabela saudável

### O problema dos arquivos pequenos

Jobs de streaming e cargas frequentes criam milhares de arquivos pequenos. Ler 10.000 arquivos de 100 KB é muito mais lento que ler 10 arquivos de 100 MB, porque cada arquivo tem um custo fixo de abertura (como abrir 10.000 envelopes em vez de 10 pastas). `OPTIMIZE` **compacta** arquivos pequenos em arquivos maiores (por volta de 1 GB). O resultado é o mesmo dado, numa nova versão, mais rápida de ler:

```sql
OPTIMIZE main.default.dim_produto
```

O resultado traz `metrics`, com `numFilesAdded` e `numFilesRemoved`: quantos arquivos novos foram criados e quantos pequenos foram substituídos. Aqui você verá os poucos arquivos pequenos criados pelas gravações anteriores virarem um só.

### VACUUM: limpar arquivos que ninguém usa

Toda reescrita deixa arquivos antigos no armazenamento (é o que permite o time travel). Eles ocupam espaço e custam dinheiro. `VACUUM` apaga os arquivos que **não fazem parte da versão atual** e são mais antigos que o **período de retenção** (o tempo mínimo que os arquivos antigos são guardados), **7 dias** por padrão:

```sql
VACUUM main.default.dim_produto
```

Como os arquivos antigos desta tabela têm só alguns minutos, nada é apagado agora.

Consequência importante: depois do VACUUM, o time travel para versões cujos arquivos foram apagados **falha**. Retenção de 7 dias = você consegue voltar até 7 dias. Dá para mudar o período com `VACUUM tabela RETAIN 240 HOURS` (10 dias). Já `VACUUM t RETAIN 0 HOURS` é bloqueado por uma checagem de segurança, porque apagaria arquivos que uma consulta em andamento ainda poderia estar lendo.

### Constraints: regras que a tabela recusa violar

Uma **constraint** (restrição) é uma regra gravada na própria tabela. `ALTER TABLE tabela ADD CONSTRAINT nome_da_regra CHECK (condição)` diz: "toda linha precisa satisfazer esta condição". O bloco abaixo cria a regra "preço maior que zero" e, em seguida, tenta inserir um preço negativo. **O erro é proposital**:

```sql
ALTER TABLE main.default.dim_produto ADD CONSTRAINT preco_pos CHECK (preco > 0);
INSERT INTO main.default.dim_produto (id, nome, preco) VALUES (10, 'Erro', -1)
```

O INSERT falha com uma mensagem como esta:

```text
[DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint preco_pos (preco > 0) violated by row with values:
 - preco : -1.0
```

A tabela recusou o preço negativo, e nenhuma linha entrou. Repare também em `INSERT INTO tabela (id, nome, preco) VALUES ...`: listar as colunas entre parênteses permite inserir só algumas (a coluna `tipo` fica NULL).

Constraints `CHECK` e `NOT NULL` protegem a tabela contra qualquer escrita, venha ela de onde vier. A de nulos se cria com `ALTER TABLE tabela ALTER COLUMN coluna SET NOT NULL`.

## Na vida real

O padrão de carga incremental na silver é quase sempre **MERGE com a origem deduplicada**: o resultado não duplica se o job rodar duas vezes. E uma das primeiras coisas que você faz quando alguém diz "os números de ontem estão errados" é olhar o `DESCRIBE HISTORY` da tabela.

> **Pegadinha de prova:** MERGE falha se várias linhas da origem casarem com a mesma linha do destino. `VACUUM` remove arquivos com mais de 7 dias fora da versão atual, e time travel para essas versões deixa de funcionar. `RESTORE` cria uma nova versão. CTAS e `CREATE OR REPLACE` mantêm o histórico; `DROP` + `CREATE` não.

# @lesson id=d3-gold domain=3 title="Gold: views, materialized views, UDFs e tuning"

A camada gold é a vitrine: é o que analistas, dashboards (painéis com gráficos) e gestores consomem. Aqui a pergunta muda de "o dado está limpo?" para "o dado está **fácil e rápido** de usar?". Esta lição apresenta os objetos que você usa para entregar dados e as alavancas de desempenho mais comuns.

## Guardar o resultado ou só a consulta?

A decisão central da camada gold é essa. Pense numa pergunta como "receita por franquia":

- Você pode salvar só a **consulta**. Toda vez que alguém olha, ela roda de novo: sempre atual, mas paga o custo a cada leitura. Isso é uma **view** (visão).
- Você pode salvar o **resultado**. A leitura é instantânea, mas o resultado precisa ser atualizado quando os dados mudam. Isso é uma **materialized view** (view materializada, isto é, com o resultado gravado) ou uma tabela.

| Objeto | Guarda dados? | Quando usar |
|---|---|---|
| **View** | Não (consulta salva) | Lógica reutilizável, sempre atual, consulta barata |
| **Temp view** | Não, e só existe na sua sessão | Passos intermediários dentro de um notebook |
| **Materialized view** | Sim, pré-calculado e atualizado (incremental quando possível) | Agregações caras consultadas muitas vezes |
| **Streaming table** | Sim, só recebe linhas novas no fim (*append*), processando cada uma uma vez | Ingestão e transformações incrementais |
| **Tabela Delta** | Sim | Resultado que você mesmo gerencia (MERGE, jobs) |

### View e temp view

`CREATE OR REPLACE VIEW nome AS consulta` salva a consulta com um nome. Depois, `SELECT * FROM nome` roda essa consulta. Na view abaixo, `JOIN ... USING (id_franquia)` é o join por nome de coluna (lição de joins), e `round(sum(...), 2)` soma e arredonda (lição de agregações):

```sql
CREATE OR REPLACE VIEW main.default.v_receita_franquia AS
SELECT f.nome AS franquia, round(sum(t.valor_total), 2) AS receita   -- receita por franquia
FROM samples.padaria.vendas t
JOIN samples.padaria.franquias f USING (id_franquia)
GROUP BY f.nome;

CREATE OR REPLACE TEMP VIEW top5 AS                                  -- temporária: só nesta sessão
SELECT * FROM main.default.v_receita_franquia ORDER BY receita DESC LIMIT 5;

SELECT * FROM top5
```

Você verá as 5 franquias com maior receita, da maior para a menor.

A view `v_receita_franquia` fica no catálogo e qualquer pessoa com permissão pode usá-la. A temp view `top5` só existe enquanto seu notebook estiver ativo e não aparece para mais ninguém. Views também são uma ferramenta de **segurança**: você pode dar acesso à view sem dar acesso às tabelas de baixo (você vê isso no domínio 7, de governança).

### Materialized view

```sql
CREATE OR REPLACE MATERIALIZED VIEW main.default.mv_vendas_mes AS
SELECT date_format(data_hora, 'yyyy-MM') AS mes,       -- "2025-01", "2025-02"...
       count(*)                          AS vendas,
       round(sum(valor_total), 2)         AS receita
FROM samples.padaria.vendas
GROUP BY ALL;                                          -- agrupa por mes

SELECT * FROM main.default.mv_vendas_mes ORDER BY mes
```

Você verá uma linha por mês, com o número de vendas e a receita. O último mês, `2025-05`, tem só 1 venda porque os dados de exemplo terminam logo no começo de maio. (`date_format` em SQL funciona como o `F.date_format` do Python.)

A MV guarda o resultado e o Databricks a atualiza com `REFRESH MATERIALIZED VIEW main.default.mv_vendas_mes` ou num agendamento. Quando possível, a atualização é **incremental**: processa só o que mudou nas tabelas de origem, em vez de recalcular tudo.

## Funções reutilizáveis (UDFs)

**UDF** (*User-Defined Function*) é uma função criada por você. Se uma regra de negócio aparece em vários lugares (por exemplo, "valor com imposto"), escreva-a **uma vez** como função no catálogo. As partes da definição:

- `com_imposto(valor DOUBLE)`: o nome da função e o **parâmetro** que ela recebe (um número chamado `valor`).
- `RETURNS DOUBLE`: o tipo do resultado.
- `RETURN round(valor * 1.12, 2)`: a conta que a função faz (12% a mais, arredondado).

```sql
CREATE OR REPLACE FUNCTION main.default.com_imposto(valor DOUBLE) RETURNS DOUBLE
RETURN round(valor * 1.12, 2);

SELECT produto, valor_total, main.default.com_imposto(valor_total) AS com_imposto
FROM samples.padaria.vendas
LIMIT 3
```

Você verá 3 vendas com o valor original e, ao lado, o valor com 12% a mais (por exemplo, 55.6 vira 62.27).

Funções SQL são otimizadas como qualquer expressão. Já **UDFs Python** comuns são lentas. Elas são funções Python (`def`) com a linha `@udf` logo acima; esse `@` é um *decorador*, uma etiqueta que transforma a função comum em UDF (decoradores aparecem de novo na lição de pipelines). O motivo: o Spark roda numa **JVM** (a máquina virtual Java, onde fica o motor do Spark), e o código Python roda num processo separado. Cada linha precisa ser enviada da JVM para o Python e o resultado trazido de volta, uma por uma. Ordem de preferência:

1. Função nativa do Spark (`F.upper`, `F.regexp_replace`…). Quase sempre existe uma.
2. Função SQL no catálogo.
3. **pandas UDF** (vetorizada; *pandas* é uma biblioteca Python muito usada para tabelas na memória): processa **blocos** de linhas de uma vez, em vez de uma linha por vez, e por isso é muito mais rápida que a UDF comum.
4. UDF Python comum, só em último caso.

## Tuning: as três alavancas mais comuns

*Tuning* é ajuste de desempenho. Você não precisa decorar dezenas de configurações. Estas três aparecem na prova e no trabalho:

- **`spark.sql.shuffle.partitions`** (padrão 200): quantas partições existem depois de um shuffle. Com pouco dado, 200 partições minúsculas desperdiçam tempo; com muito dado, 200 podem ser poucas. O **AQE** (*Adaptive Query Execution*, execução adaptativa, ligado por padrão pela configuração `spark.sql.adaptive.enabled`) ajusta isso sozinho durante a execução, juntando partições pequenas e dividindo as gigantes.
- **`spark.sql.autoBroadcastJoinThreshold`** (10 MB): até que tamanho uma tabela é enviada por broadcast nos joins (lição de joins).
- **`spark.sql.files.maxPartitionBytes`** (128 MB): tamanho máximo de cada partição na leitura de arquivos.

Para ler e mudar configurações na sua sessão: `spark.conf.set(nome, valor)` muda e `spark.conf.get(nome)` lê. Os valores são passados como texto (`"64"`, entre aspas):

```python
spark.conf.set("spark.sql.shuffle.partitions", "64")    # muda de 200 para 64
print(spark.conf.get("spark.sql.shuffle.partitions"))   # lê o valor atual
print(spark.conf.get("spark.sql.adaptive.enabled"))     # o AQE está ligado?
```

Você verá `64` e `true`.

## Na vida real

Um dashboard lento quase sempre se resolve na gold, não no dashboard: uma materialized view com a agregação pronta transforma uma consulta de 40 segundos em uma de 1 segundo. E UDF Python numa tabela grande é a primeira coisa que um engenheiro experiente procura quando um job está lento.

> **Pegadinha de prova:** view não guarda dados; materialized view guarda e é atualizada. Temp view só existe na sessão. UDF Python é mais lenta que função nativa; pandas UDF é vetorizada. AQE vem ligado por padrão.

# @lesson id=d3-modelagem domain=3 title="Modelagem dimensional: fatos, dimensões e SCD"

Na gold, a pergunta é "como organizar as tabelas para que analistas respondam perguntas com facilidade?". A resposta mais usada há décadas é a **modelagem dimensional**, popularizada por Ralph Kimball. Ela aparece em entrevistas de engenharia de dados com muita frequência.

## Fatos e dimensões

Toda pergunta de negócio tem duas partes: **o que medir** e **por quais ângulos olhar**. "Faturamento por loja e por mês" mede faturamento e olha por loja e por mês.

- **Tabela fato**: guarda os **eventos mensuráveis**. Uma linha por venda, com números (quantidade, valor) e chaves para as dimensões. É a tabela grande, que cresce todo dia.
- **Tabela dimensão**: guarda o **contexto** que descreve os eventos: a loja (nome, cidade, estado), o produto (categoria, marca), o cliente, a data. São menores e mudam pouco.

A padaria do simulador já está quase assim: `vendas` é a fato; `franquias` e `clientes` são dimensões.

## O esquema estrela

Desenhando, a fato fica no centro e as dimensões em volta, formando uma estrela:

```text
              dim_cliente
                   │
 dim_produto ── fato_vendas ── dim_loja
                   │
               dim_data
```

Por que funciona bem: toda consulta segue o mesmo padrão (fato + JOIN com as dimensões necessárias + GROUP BY), as dimensões dão nomes legíveis para os filtros dos dashboards, e as ferramentas de BI entendem esse formato naturalmente.

## Construindo uma dimensão de data

Quase todo modelo tem uma **dimensão de data**, com uma linha por dia e colunas prontas (ano, mês, dia da semana, se é fim de semana). Os analistas filtram por "fins de semana de março" sem precisar de funções de data.

Duas peças novas:

- `spark.range(365)`: cria um DataFrame com uma coluna `id` e os números de 0 a 364.
- `F.date_add(F.lit("2025-01-01"), F.col("id").cast("int"))`: soma a 1º de janeiro o número de dias de cada linha (0, 1, 2…). O `cast("int")` é necessário porque o `id` do `range` é um inteiro grande (`bigint`), e `date_add` espera `int`.

```python
from pyspark.sql import functions as F

# 365 números (0 a 364) viram 365 datas a partir de 1º de janeiro
dias = spark.range(365).select(F.date_add(F.lit("2025-01-01"), F.col("id").cast("int")).alias("data"))

dim_data = (dias
    .withColumn("ano", F.year("data"))
    .withColumn("mes", F.month("data"))
    .withColumn("ano_mes", F.date_format("data", "yyyy-MM"))
    .withColumn("dia_semana", F.dayofweek("data"))                 # 1 = domingo ... 7 = sábado
    .withColumn("fim_de_semana", F.dayofweek("data").isin(1, 7)))  # true se for domingo ou sábado

dim_data.write.mode("overwrite").saveAsTable("main.default.dim_data")
display(spark.table("main.default.dim_data").limit(7))
```

Você verá a primeira semana de 2025. O dia 1º de janeiro de 2025 foi uma quarta-feira, então aparece com `dia_semana` = 4; os dias 4 (sábado, 7) e 5 (domingo, 1) aparecem com `fim_de_semana` = true.

Em SQL, a mesma lista de datas se faz com `explode(sequence(DATE'2025-01-01', DATE'2025-12-31', INTERVAL 1 DAY))`: `sequence` gera um array com as datas do início ao fim, de 1 em 1 dia (`INTERVAL 1 DAY`), e `explode` transforma o array numa linha por data.

## Uma fato e uma consulta no padrão estrela

O bloco abaixo faz duas coisas. Primeiro, um CTAS (`CREATE TABLE ... AS SELECT`, da lição de CTAS e COPY INTO) cria a fato a partir das vendas, com nomes do modelo (`id_venda`, `id_loja`, `valor`) e a data sem hora (`CAST(data_hora AS DATE)`). Depois, uma consulta junta a fato com duas dimensões: `f` é a fato, `l` é a loja (`franquias`) e `d` é a data (`dim_data`).

```sql
CREATE OR REPLACE TABLE main.default.fato_vendas AS
SELECT id_transacao            AS id_venda,
       id_cliente,
       id_franquia             AS id_loja,
       CAST(data_hora AS DATE) AS data,        -- só a data, para casar com dim_data
       produto,
       quantidade,
       valor_total             AS valor
FROM samples.padaria.vendas;

SELECT l.estado         AS estado,             -- ângulo 1: estado da loja
       d.fim_de_semana,                        -- ângulo 2: fim de semana ou não
       round(sum(f.valor), 2) AS faturamento   -- a medida, vinda da fato
FROM main.default.fato_vendas f
JOIN samples.padaria.franquias l ON f.id_loja = l.id_franquia
JOIN main.default.dim_data d               ON f.data = d.data
GROUP BY ALL
ORDER BY estado, d.fim_de_semana
```

Você verá, para cada estado, duas linhas: o faturamento de segunda a sexta (`false`) e em fins de semana (`true`).

Repare no padrão: a fato traz os números, cada dimensão traz um ângulo de análise. Para olhar por outro ângulo, basta outro JOIN.

## Granularidade: a decisão mais importante

**Granularidade** (ou *grão*) é o que **uma linha** da fato representa. "Uma linha por venda" e "uma linha por item de venda" são modelos diferentes. Defina isso antes de qualquer coisa e escreva na documentação da tabela. Misturar granularidades na mesma fato (algumas linhas por venda, outras por item) gera somas erradas.

## Quando a dimensão muda: SCD

Um cliente muda de cidade. O que fazer com a dimensão? Esse problema se chama **Slowly Changing Dimension (SCD)**, dimensão que muda devagar. Há dois tipos principais (e, na próxima lição, você vê o `AUTO CDC` gerar os dois automaticamente):

- **SCD tipo 1**: sobrescreve. A dimensão sempre mostra o valor atual. As vendas antigas passam a aparecer na cidade nova. Bom para correções (um nome digitado errado).
- **SCD tipo 2**: guarda histórico. Cada versão do cliente vira uma linha, com início e fim de **vigência** (o período em que aquela versão era a verdadeira). A venda de 2023 continua ligada à cidade onde o cliente morava em 2023.

Exemplo de uma dimensão tipo 2:

| id_cliente | cidade | inicio | fim | atual |
|---|---|---|---|---|
| 42 | Curitiba | 2022-01-10 | 2024-06-30 | false |
| 42 | São Paulo | 2024-07-01 | NULL | true |

O `fim` NULL indica a versão ainda vigente. Para saber "onde o cliente morava quando comprou", o JOIN compara a data da venda com a vigência, algo como `ON v.id_cliente = c.id_cliente AND v.data >= c.inicio AND (v.data <= c.fim OR c.fim IS NULL)`, em que `v` é o apelido da tabela de vendas e `c` o da dimensão de clientes. Em palavras: mesmo cliente, venda depois do início da versão e antes do fim dela (ou versão ainda vigente). No Databricks, o `AUTO CDC ... STORED AS SCD TYPE 2` dos pipelines declarativos gera essa estrutura sozinho (com as colunas `__START_AT` e `__END_AT`).

## Na vida real

Em entrevistas, é comum pedirem: "modele os dados de um e-commerce". Uma boa resposta começa pela granularidade da fato ("uma linha por item de pedido"), lista as dimensões (cliente, produto, data, canal) e explica qual dimensão precisa de SCD tipo 2 e por quê.

> **Pegadinha de prova:** fato = eventos mensuráveis (grande, cresce sempre); dimensão = contexto descritivo. SCD tipo 1 sobrescreve; tipo 2 guarda histórico com vigência. Granularidade é o que uma linha da fato representa.

# @lesson id=d3-pipelines domain=3 title="Lakeflow Spark Declarative Pipelines (antigo DLT)"

Até aqui você escreveu pipelines **imperativos**: você diz cada passo (leia, transforme, grave, nesta ordem) e cuida de checkpoints, retries, ordem de execução e qualidade. Os **Lakeflow Spark Declarative Pipelines** (antes chamados *Delta Live Tables*, DLT) invertem isso: você **declara o que cada tabela é**, e o Databricks descobre **como** produzi-la.

## Imperativo x declarativo

Analogia: num restaurante, o modo imperativo é você entrar na cozinha e dizer "corte a cebola, aqueça a panela, refogue por 3 minutos…". O modo declarativo é pedir "um risoto de cogumelos": a cozinha sabe a ordem, os tempos e o que fazer se algo queimar.

No pipeline declarativo você escreve apenas "a tabela silver é esta consulta sobre a bronze". O Databricks então:

- monta o **DAG** (o grafo de dependências, um desenho de "quem depende de quem") lendo as consultas: se a silver lê da bronze, a bronze roda antes;
- cria e gerencia os checkpoints e o compute (as máquinas que rodam o trabalho);
- faz retries em falhas;
- processa **incrementalmente** quando possível;
- mede a **qualidade** dos dados com *expectations*.

## Os três tipos de dataset

*Dataset* é o nome genérico para "conjunto de dados" que o pipeline produz:

- **Streaming table (ST)**: cresce por **append** (linhas novas acrescentadas no fim), e cada linha de origem é processada **uma única vez**. Ideal para ingestão (Auto Loader) e para transformar fontes que só recebem inserções.
- **Materialized view (MV)**: resultado de uma consulta **batch** (em lote), sempre correto em relação às fontes; atualizada incrementalmente quando possível. Ideal para joins, agregações e qualquer lógica em que linhas antigas podem mudar.
- **View temporária**: lógica intermediária que não é publicada no catálogo.

Como escolher: "isso só recebe linhas novas e eu quero processar cada uma uma vez?" → streaming table. "Isso é um resultado calculado que precisa refletir o estado atual das fontes?" → materialized view.

## Um pipeline completo em SQL

Os blocos desta lição estão marcados para não rodar no notebook: código de pipeline só faz efeito **dentro de um pipeline** (veja a seção "Experimente"). Leia com atenção; logo abaixo, cada peça é explicada.

```sql norun
-- 1. bronze: lê os arquivos JSON com Auto Loader
CREATE OR REFRESH STREAMING TABLE pedidos_bronze
AS SELECT *, _metadata.file_path AS arquivo
FROM STREAM read_files('/Volumes/main/default/raw/pedidos', format => 'json');

-- 2. silver: regras de qualidade + limpeza
CREATE OR REFRESH STREAMING TABLE pedidos_silver (
  CONSTRAINT valor_valido     EXPECT (valor_total > 0)       ON VIOLATION DROP ROW,
  CONSTRAINT id_obrigatorio   EXPECT (id_pedido IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT status_conhecido EXPECT (status IN ('PAGO', 'ENVIADO'))
) AS SELECT id_pedido, id_cliente,
            CAST(data_pedido AS TIMESTAMP) AS data_pedido,
            status,
            CAST(valor_total AS DOUBLE)    AS valor_total
FROM STREAM(pedidos_bronze);

-- 3. gold: resumo por status
CREATE OR REFRESH MATERIALIZED VIEW vendas_por_status AS
SELECT status, count(*) AS pedidos, round(sum(valor_total), 2) AS receita
FROM pedidos_silver
GROUP BY status;
```

Peça por peça:

- `CREATE OR REFRESH`: cria o dataset na primeira execução e, nas seguintes, atualiza (*refresh*) com os dados novos.
- `STREAM read_files(...)` é o Auto Loader dentro do pipeline. `format => 'json'` é uma opção passada pelo nome, como você viu na lição de leitura de arquivos.
- `_metadata.file_path AS arquivo`: a coluna de auditoria com o caminho do arquivo de origem.
- `CONSTRAINT nome EXPECT (condição)`: uma **expectation**, ou seja, uma regra de qualidade com nome. O `ON VIOLATION` diz o que fazer com a linha que quebra a regra (tabela mais abaixo).
- `status IN ('PAGO', 'ENVIADO')`: verdadeiro se o status for um dos valores da lista.
- `FROM STREAM(pedidos_bronze)`: a silver lê a bronze **como stream**, ou seja, só as linhas novas a cada execução.
- A MV lê `pedidos_silver` **sem** `STREAM`, porque agrega tudo.
- Você nunca escreveu a ordem de execução. O pipeline deduz: bronze → silver → MV.

### O mesmo em Python

Em Python, usa-se o módulo `pyspark.pipelines`, importado como `dp` (o módulo antigo, ainda aceito, é `import dlt`). Aqui aparece de verdade uma sintaxe que você viu de relance no `@udf` da lição gold: o **decorador**, uma linha que começa com `@` logo acima de um `def`. Ele "etiqueta" a função: `@dp.table` diz ao pipeline "esta função define uma tabela".

```python norun
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(comment="pedidos brutos")                       # declara uma tabela (com uma descrição)
def pedidos_bronze():                                     # o nome da função vira o nome da tabela
    return (spark.readStream.format("cloudFiles")         # Auto Loader, como na lição "Auto Loader (cloudFiles)"
            .option("cloudFiles.format", "json")
            .load("/Volumes/main/default/raw/pedidos"))

@dp.materialized_view                                     # declara uma materialized view...
@dp.expect_or_drop("valor_valido", "valor_total > 0")     # ...com uma expectation: descarta linhas com valor <= 0
def pedidos_validos():
    return (spark.read.table("pedidos_bronze")            # spark.read.table = spark.table
            .select("id_pedido", "canal", "valor_total"))
```

Cada função decorada **declara** um dataset; o nome da função é o nome da tabela. Uma função pode ter **vários** decoradores empilhados, um por linha: em `pedidos_validos`, o primeiro diz "é uma materialized view" e o segundo acrescenta a regra de qualidade. A expectation é conferida nas linhas que a função devolve, por isso a coluna `valor_total` precisa estar no resultado. Como `pedidos_bronze` devolve uma leitura em stream (`readStream`), vira uma streaming table. Você nunca chama essas funções: o pipeline chama. Por isso, rodar esse código num notebook comum, fora de um pipeline, **não cria nem atualiza nada**.

## Expectations: qualidade de dados embutida

Uma expectation é uma regra que cada linha deveria cumprir. Você escolhe o que acontece quando ela é violada:

| Sintaxe | O que acontece com a linha ruim | Quando usar |
|---|---|---|
| `EXPECT (cond)` / `@dp.expect` | **Mantém** e registra a violação | Monitorar sem perder dados |
| `ON VIOLATION DROP ROW` / `expect_or_drop` | **Descarta** a linha | Dado inválido não deve seguir |
| `ON VIOLATION FAIL UPDATE` / `expect_or_fail` | **Para** a atualização inteira | Violação indica problema grave |

As contagens de cada expectation (quantas linhas passaram e falharam) ficam no **event log** do pipeline, uma tabela com um registro de tudo o que o pipeline fez. Lá, a coluna `details` guarda um texto JSON, e o caminho `details:flow_progress.data_quality.expectations` aponta para o pedaço com as expectations (em SQL do Databricks, o `:` entra dentro de um texto JSON). Na interface, as contagens aparecem no gráfico do pipeline. É a contabilidade de descartes que a lição de limpeza recomendava, sem código extra.

## AUTO CDC: aplicando mudanças de um banco de origem

Lembra do CDC (captura de mudanças), da lição "Lakeflow Connect, JDBC, APIs e como escolher"? O banco de origem envia eventos como "cliente 42 atualizado", "cliente 87 apagado". Aplicar isso corretamente é difícil: eventos chegam **fora de ordem**, há exclusões, e às vezes você quer guardar o **histórico**. O `AUTO CDC` (antes `APPLY CHANGES`) faz tudo isso:

```sql norun
-- 1. declara a tabela de destino, ainda vazia
CREATE OR REFRESH STREAMING TABLE clientes;

-- 2. um "flow" (fluxo) que aplica os eventos de cdc_clientes_raw na tabela clientes
CREATE FLOW clientes_cdc AS AUTO CDC INTO clientes
FROM STREAM(cdc_clientes_raw)
KEYS (id_cliente)
APPLY AS DELETE WHEN operacao = 'DELETE'
SEQUENCE BY seq
COLUMNS * EXCEPT (operacao, _rescued_data)
STORED AS SCD TYPE 2;
```

- A primeira instrução só **declara** a tabela de destino; quem a preenche é o flow.
- `cdc_clientes_raw` é a tabela que recebe os eventos. Além das colunas do cliente, cada evento traz `operacao` (o tipo do evento, como `'DELETE'`), `seq` (a ordem do evento) e `_rescued_data` (a coluna de dados resgatados do Auto Loader).
- `KEYS`: o que identifica um cliente.
- `SEQUENCE BY`: a coluna que define a ordem real dos eventos (aqui, `seq`, um número que cresce a cada evento). Um evento antigo que chega atrasado não sobrescreve um mais novo.
- `APPLY AS DELETE WHEN`: quando o evento é uma exclusão.
- `COLUMNS * EXCEPT (...)`: grava todas as colunas, menos as listadas (que só servem para controle).
- **SCD** (*Slowly Changing Dimension*, da lição de modelagem) define como guardar mudanças:
  - **Tipo 1**: sobrescreve. Você só vê o valor atual. "Qual é o e-mail do cliente?"
  - **Tipo 2**: guarda o histórico, com uma linha por versão e as colunas `__START_AT` e `__END_AT`. "Em que cidade o cliente morava quando fez aquela compra em 2023?"

## Development mode e production mode

Todo pipeline roda num de dois modos, escolhidos na configuração:

- **Development mode** (desenvolvimento): **reutiliza** o cluster entre execuções, para você testar mudanças rápido, e **não** faz retry automático, para o erro aparecer logo.
- **Production mode** (produção): faz **retry** em falhas recuperáveis e **desliga** o cluster ao terminar, para não gastar à toa.

Mais uma regra que a prova cobra: uma materialized view **não** pode ser lida com `STREAM(...)`. Streams só leem fontes que recebem linhas novas no fim (*append-only*), e uma MV pode mudar linhas antigas a cada atualização.

## Experimente

Na aba **Laboratório → Pipelines**, o pipeline "vendas_lakeflow" já vem pronto. Rode, traga arquivos novos (com `lab.chegar_arquivo`, o utilitário do simulador que você usou na lição de COPY INTO, digitado numa célula Python), rode de novo e observe que só os dados novos são processados. Depois compare com uma **atualização completa** (*full refresh*): ela apaga as tabelas e reprocessa tudo desde o início.

## Na vida real

Pipelines declarativos reduzem muito o código de infraestrutura, e por isso vêm ganhando espaço nas empresas. Em entrevistas, saber explicar quando usar streaming table e quando usar materialized view, e como as expectations funcionam, mostra que você conhece o Databricks moderno, não só o Spark.

> **Pegadinha de prova:** **development mode** reutiliza o cluster e não faz retry (bom para iterar); **production mode** faz retry e desliga o cluster. Ler uma MV com `STREAM()` dá erro, porque MVs não são fontes append-only. Código `dlt`/`dp` rodado fora de um pipeline não materializa nada. SCD tipo 2 guarda histórico; tipo 1 sobrescreve.
# @lesson id=d4-tarefas domain=4 title="Lakeflow Jobs: tarefas, dependências e valores"

Você já sabe ingerir, limpar e agregar dados. Mas ninguém roda notebooks à mão às 3h da manhã. Em produção, o trabalho é **orquestrado**: um sistema executa as etapas na ordem certa, no horário certo, tenta de novo quando algo falha e avisa quando precisa de alguém. No Databricks, esse sistema é o **Lakeflow Jobs**.

Pense num maestro de orquestra: ele não toca nenhum instrumento, mas diz quem entra e quando. O job faz isso com os seus notebooks e consultas.

## Job, tarefa e DAG

- Um **job** é a unidade de automação: "o pipeline diário de vendas".
- Um job tem uma ou mais **tarefas** (*tasks*): cada etapa, como "ingerir bronze", "construir silver", "atualizar dashboard".
- As tarefas se ligam por **dependências**, formando um **DAG** (*Directed Acyclic Graph*, grafo direcionado sem ciclos): setas dizem "esta roda depois daquela", e nunca há um caminho que volte ao início.

```
 ingestao_pedidos ─┐
                   ├─▶ silver ─▶ gold ─▶ atualizar_dashboard
 ingestao_clientes ┘
```

Como ler o desenho: cada nome é uma tarefa, e cada seta `─▶` quer dizer "quando a da esquerda terminar, a da direita pode começar". Os traços que se juntam (`┐`, `├`, `┘`) mostram que as duas ingestões desembocam na mesma tarefa `silver`.

Aqui, as duas ingestões rodam **em paralelo** (ao mesmo tempo, porque não dependem uma da outra), e `silver` só começa quando as duas terminarem. É o DAG que permite paralelismo sem bagunça.

## Tipos de tarefa

Uma tarefa pode executar muitas coisas, e a prova pergunta qual tipo usar:

| Tipo | Executa | Exemplo de uso |
|---|---|---|
| **Notebook** | Um notebook | O caso mais comum |
| **Python script** / **Python wheel** | Código Python empacotado | Projetos com estrutura de software |
| **SQL** | Uma consulta, um arquivo `.sql`, um alerta ou um dashboard | Atualizar um dashboard no fim do pipeline |
| **Pipeline** | Um Lakeflow Spark Declarative Pipeline (módulo 3) | Bronze/silver declarativos dentro de um job maior |
| **dbt** | Um projeto dbt | Times que usam dbt para transformação |
| **JAR** | Código Scala/Java | Legado ou alto desempenho |
| **Run Job** | **Outro job** inteiro | Reaproveitar um job como etapa |
| **If/else condition** | Uma comparação que escolhe o caminho | "Só seguir se houver dados novos" |
| **For each** | Uma tarefa repetida para cada item de uma lista | "Processar cada estado do Brasil" |

Os termos menos óbvios da tabela:

- **Python script**: um arquivo de texto com código Python (terminado em `.py`), sem células de notebook.
- **Python wheel**: um "pacote" de código Python num único arquivo (extensão `.whl`), pronto para instalar, como um aplicativo empacotado. Times que tratam o código como software costumam entregar assim.
- **dbt** (*data build tool*): uma ferramenta muito usada no mercado para escrever transformações em SQL organizadas em arquivos, com testes e documentação.
- **JAR** (*Java ARchive*): o "pacote" equivalente para código escrito nas linguagens Java ou Scala. **Legado** quer dizer "código antigo que ainda precisa rodar".
- **Alerta** (no SQL): uma consulta que avisa alguém quando o resultado passa de um limite.
- **If/else** e **For each** são explicados em detalhe na próxima lição.

## Dependências e "Run if"

Por padrão, uma tarefa só roda se **todas** as suas dependências deram certo. Mas às vezes você quer outro comportamento. Por exemplo: uma tarefa que **sempre** limpa arquivos temporários, mesmo se o pipeline falhou; ou uma tarefa que **só** envia um alerta quando algo falha. Isso se configura em **Run if** ("rodar se"), um campo de cada tarefa. As opções têm nomes fixos, em inglês e maiúsculas, que é como aparecem na tela e na prova:

| Run if | A tarefa roda quando… | Uso típico |
|---|---|---|
| `ALL_SUCCESS` (padrão) | todas as dependências deram certo | O fluxo normal |
| `AT_LEAST_ONE_SUCCESS` | pelo menos uma deu certo | Fontes alternativas: basta uma ter funcionado |
| `NONE_FAILED` | nenhuma falhou (puladas ou excluídas contam como ok) | Depois de um if/else, em que um ramo foi excluído |
| `ALL_DONE` | todas terminaram, com ou sem falha | Limpeza que precisa rodar sempre |
| `AT_LEAST_ONE_FAILED` | pelo menos uma falhou | Tarefa de alerta ou de compensação |
| `ALL_FAILED` | todas falharam | Raro |

Dois termos da tabela:

- **Excluída** (*Excluded*): o status de uma tarefa que não rodou porque estava no caminho não escolhido de um if/else (veja a próxima lição). Não é uma falha.
- **Compensação**: uma tarefa que "desfaz" ou corrige o efeito de uma falha, por exemplo apagando dados parciais que ficaram pela metade.

## Passando informações entre etapas

### Parâmetros do job

Um job pode receber **parâmetros**, como `ambiente = prod` ou `data_ref = 2025-03-01`. Dentro do notebook, eles chegam como **widgets** (os campos de entrada que você viu na lição do dia a dia no Databricks), lidos com `dbutils.widgets.get("ambiente")`. Assim o mesmo notebook serve para desenvolvimento e produção, mudando só o parâmetro.

### Referências dinâmicas

Nos campos de configuração do job (na tela do job, não no código Python), você pode usar valores calculados na hora da execução. Eles são escritos entre **chaves duplas** `{{ }}`: o Databricks troca o texto inteiro pelo valor real no momento em que o job roda, como um campo "preencha aqui" num formulário. O ponto entre os nomes funciona como um endereço, do mais geral para o mais específico: `job.parameters.ambiente` é "no job, nos parâmetros, o chamado ambiente".

- `{{job.parameters.ambiente}}`: um parâmetro do job.
- `{{job.id}}`: o número que identifica o job. `{{job.run_id}}`: o número desta execução específica (cada vez que o job roda, ganha um novo). Úteis para **auditoria**, ou seja, para registrar depois qual execução produziu cada dado.
- `{{job.start_time.iso_date}}`: a data de início, no formato padrão internacional ano-mês-dia (ISO), por exemplo "2025-03-01". Muito usado para processar "o dia de hoje".
- `{{tasks.ingestao.values.linhas}}`: um valor publicado pela tarefa `ingestao` (veja abaixo).
- `{{input}}`: o item atual, dentro de um *for each* (próxima lição).

### Task values: uma tarefa conta algo para a próxima

Suponha que a tarefa `ingestao` conte quantas linhas novas chegaram, e a próxima precise saber isso para decidir se continua. A primeira **publica** um valor:

```python
# tarefa "ingestao"
n = spark.table("samples.padaria.vendas").count()     # conta as linhas e guarda em n
dbutils.jobs.taskValues.set(key="linhas", value=n)   # publica n com o nome "linhas"
print("publicado:", n)
```

O que cada parte faz:

- `count()` conta as linhas da tabela, e o resultado fica guardado na variável `n`.
- `dbutils.jobs.taskValues.set(...)` publica um valor para as próximas tarefas. Os argumentos estão escritos como `nome=valor` (**argumentos nomeados**): `key="linhas"` é a etiqueta do valor, e `value=n` é o valor em si. Escrever o nome deixa claro o papel de cada um.

O que você verá: como aqui não há um job rodando, o simulador avisa que o `set` foi ignorado (fora de um job não há para quem publicar) e depois mostra `publicado:` seguido do número de vendas.

A tarefa seguinte **lê** esse valor:

```python
# tarefa seguinte
n = dbutils.jobs.taskValues.get(taskKey="ingestao", key="linhas", debugValue=0)
print(n)
```

- `taskKey="ingestao"`: de qual tarefa ler (o nome da tarefa no job).
- `key="linhas"`: qual etiqueta ler.
- `debugValue=0`: o valor usado quando o notebook roda **fora de um job** (quando você testa o notebook sozinho). Nesse caso não existe tarefa anterior, e por isso o `debugValue` é usado no lugar.

O que você verá: `0`. Você está rodando fora de um job, então o valor que aparece é o `debugValue`. Dentro de um job de verdade, apareceria o número publicado pela tarefa `ingestao`.

Task values servem para valores **pequenos** (contagens, datas, listas curtas): o Databricks limita o tamanho de cada valor. Para passar dados de verdade entre tarefas, grave numa tabela.

## Chamando notebooks de dentro de notebooks

Há dois jeitos, e a diferença cai na prova:

- **`%run ./utils`**: executa o outro notebook **no mesmo contexto**, como se o código fosse colado ali. "Mesmo contexto" quer dizer que os dois compartilham a mesma sessão: funções e variáveis definidas em `utils` ficam disponíveis. O `./` significa "na mesma pasta deste notebook". Usado para compartilhar funções auxiliares.
- **`dbutils.notebook.run("caminho", 60, {"p": "x"})`**: executa o outro notebook como uma **execução separada**. Os três argumentos, na ordem, são:
  1. `"caminho"`: onde está o notebook a rodar;
  2. `60`: o **timeout** (tempo máximo), em segundos. Se passar disso, a chamada falha;
  3. `{"p": "x"}`: os parâmetros, escritos como um **dicionário** Python: entre chaves, pares `"nome": valor`. Aqui, o widget `p` do outro notebook recebe `"x"`.

  Nada é compartilhado; o único retorno é o valor passado em `dbutils.notebook.exit(valor)`, um comando que o notebook chamado usa para encerrar e devolver um texto a quem o chamou. Usado para orquestrar dentro do código.

Em produção, prefira tarefas de job com dependências a encadear `dbutils.notebook.run`: o job mostra cada etapa e permite **repair** (reexecutar só o que falhou) e **retries** (novas tentativas automáticas) por etapa. Os dois são detalhados na próxima lição.

## Experimente

Na aba **Laboratório → Jobs** há um job de exemplo com notebook, condição, *for each* e uma tarefa que falha de propósito, para você praticar o *repair run* da próxima lição.

## Na vida real

Um job bem desenhado tem tarefas **pequenas e com uma responsabilidade cada**. Quando a tarefa "gold" falha, você sabe exatamente onde olhar, e o repair reexecuta só ela. Um job com uma única tarefa gigante que faz tudo é difícil de **depurar** (achar a causa do erro) e caro de reexecutar.

> **Pegadinha de prova:** "rodar a limpeza mesmo se a etapa anterior falhar" → `ALL_DONE`. "Enviar alerta só quando algo falhar" → `AT_LEAST_ONE_FAILED`. `%run` compartilha o contexto; `dbutils.notebook.run` não. Task values passam valores pequenos entre tarefas.

# @lesson id=d4-controle domain=4 title="Retries, condições e repair runs"

Em produção, coisas falham: a rede oscila (a conexão entre as máquinas cai por alguns segundos), uma **API** externa demora (o sistema de outra empresa que você consulta pela internet), um arquivo chega corrompido. Um bom job **se recupera sozinho** do que é passageiro, **toma decisões** conforme os dados e, quando falha de verdade, é **barato de consertar**. Esta lição cobre as ferramentas para isso.

## Retries e timeouts

Cada tarefa pode ter:

- **Max retries**: quantas vezes tentar de novo após uma falha. *Retry* é "nova tentativa".
- **Intervalo entre tentativas**: quanto esperar antes de tentar de novo.
- **Timeout**: tempo máximo de execução. Passou disso, a tarefa é cancelada e conta como falha.
- **Retry on timeout**: se um timeout também deve gerar nova tentativa.

A distinção que importa:

- Falhas **transitórias** são as passageiras, que somem sozinhas se você tentar de novo um pouco depois: rede, cluster que demorou a subir, API temporariamente fora, a evolução de schema do Auto Loader (que falha uma vez e funciona ao reiniciar). Retries resolvem essas.
- Erros de **lógica** são defeitos no próprio código (um *bug*). Retries **não** resolvem: se o código divide por zero, vai dividir por zero nas três tentativas, e você só gastou três vezes mais.

O timeout protege contra o problema inverso: um job "travado" que nunca termina e fica consumindo compute a noite inteira.

## If/else: decidir o caminho

A tarefa **If/else condition** compara dois valores e escolhe um caminho. Os operadores de comparação são:

| Operador | Significa |
|---|---|
| `==` | igual a (dois sinais de igual, para não confundir com "atribuir valor") |
| `!=` | diferente de |
| `>` / `>=` | maior que / maior ou igual a |
| `<` / `<=` | menor que / menor ou igual a |

Normalmente um dos lados é uma referência dinâmica (as chaves duplas da lição anterior):

```
{{tasks.ingestao.values.linhas}} > 0
```

Lendo em voz alta: "o valor `linhas` publicado pela tarefa `ingestao` é maior que zero?". O resultado é verdadeiro (**true**) ou falso (**false**).

As tarefas seguintes dependem do ramo **true** ou do ramo **false**. O ramo que não foi escolhido fica com o status **Excluded** (excluído), não "falhou". Exemplo real: se não chegaram dados novos, pular o processamento caro e só registrar um log (um registro do que aconteceu).

Atenção à combinação com *Run if*: uma tarefa que vem **depois** dos dois ramos vai encontrar um deles excluído. Com o padrão `ALL_SUCCESS` ela não rodaria; use `NONE_FAILED`.

## For each: repetir para cada item

A tarefa **For each** ("para cada") recebe uma lista em formato JSON e executa uma tarefa **aninhada** (uma tarefa que fica "dentro" do for each) **uma vez por item**:

- A lista pode ser fixa ou vir de outra tarefa. Uma lista JSON fixa é escrita entre colchetes, com itens separados por vírgula e textos entre aspas: `["SP", "RJ", "MG"]` tem três itens. Vinda de outra tarefa, é uma referência como `{{tasks.listar.values.estados}}`.
- O item atual chega à tarefa aninhada como `{{input}}`, normalmente passado como parâmetro. Na primeira volta, `{{input}}` vale `SP`; na segunda, `RJ`; e assim por diante.
- A **concorrência** define quantas iterações (voltas) podem rodar ao mesmo tempo, no máximo. Com concorrência 3 e 27 estados, rodam até 3 de cada vez: quando uma termina, a próxima da fila começa, até completar as 27 (algo como 9 levas de 3, se todas durarem o mesmo).

Uso típico: processar cada cliente, cada região ou cada tabela de uma lista com o mesmo notebook.

## Repair run: consertar sem refazer tudo

Imagine um job com 10 tarefas que leva 2 horas. A tarefa 8 falhou porque uma tabela de referência estava vazia. Você corrige a tabela. E agora?

- **Rodar o job inteiro de novo**: mais 2 horas, reprocessando 7 tarefas que já tinham dado certo.
- **Repair run** (execução de reparo): reexecuta **só as tarefas que falharam e as que dependem delas**. As tarefas bem-sucedidas são reaproveitadas. Leva minutos.

No repair, você também pode **alterar parâmetros** antes de reexecutar. Na interface, ele aparece como o botão *Repair run* na página da execução que falhou.

## Notificações

Um job pode avisar por **e-mail**, **Slack** ou **Microsoft Teams** (aplicativos de mensagens usados por equipes) ou por **webhook** (um endereço na internet que recebe um aviso automático, usado para ligar o job a outros sistemas). Os avisos podem ser enviados em quatro momentos: início, sucesso, falha e quando a duração passa de um limite (*duration warning*, útil para descobrir que algo ficou lento antes de virar problema). Jobs de streaming também têm alertas de **backlog** (acúmulo: dados que chegaram e ainda não foram processados), para quando o processamento fica para trás em relação à chegada de dados.

## Na vida real

Configuração típica de uma tarefa de produção: 2 ou 3 retries com alguns minutos de intervalo, timeout de cerca do dobro da duração normal, e notificação de falha para o canal do time. Quando falha, o fluxo é: ler o erro na execução, corrigir a causa e usar **repair**, nunca "rodar tudo de novo para ver se passa".

> **Pegadinha de prova:** retries são para falhas transitórias, não para bugs. Ramo não escolhido no if/else fica **Excluded**. Repair run reexecuta só as tarefas que falharam e suas dependentes, e permite mudar parâmetros. For each recebe o item em `{{input}}`.

# @lesson id=d4-triggers domain=4 title="Agendamentos e gatilhos"

Um job precisa de um **gatilho** (*trigger*): o evento que diz "comece agora". Escolher o gatilho certo é uma decisão de custo e de atualização dos dados, e a prova costuma apresentar um cenário e perguntar qual usar.

## Os tipos de gatilho

| Gatilho | Dispara quando… | Escolha quando… |
|---|---|---|
| **Scheduled** | chega um horário definido por expressão cron | os dados têm horário previsível ("todo dia às 6h") |
| **File arrival** | chegam arquivos novos num volume ou external location | os arquivos chegam em **horários imprevisíveis** |
| **Table update** | tabelas monitoradas recebem dados novos | o job depende de tabelas que outros times atualizam |
| **Continuous** | sempre: ao terminar uma execução, a próxima começa | streaming que precisa rodar sem parar |
| **Manual / API** | alguém clica em *Run now* ("rodar agora") ou chama a API/CLI | execuções sob demanda, ou quando outra ferramenta, fora do Databricks, comanda os jobs |

Alguns termos da tabela:

- **Expressão cron**: um texto curto que descreve um horário que se repete, como "todo dia às 6h". A sintaxe está explicada logo abaixo.
- **Volume** é a pasta governada do Unity Catalog onde ficam arquivos; **external location** é um endereço de armazenamento na nuvem registrado no Unity Catalog, com permissões.
- **API/CLI**: formas de mandar comandos ao Databricks por programa, sem clicar. A **CLI** (*Command Line Interface*) é um programa em que você digita comandos de texto. As duas aparecem em detalhe no módulo 5.

Os gatilhos por **evento** (file arrival, table update) evitam dois desperdícios do agendamento fixo: rodar quando não há nada novo e esperar o próximo horário quando já há dados prontos.

## Cron no formato Quartz

Uma expressão cron é uma linha com vários **campos** separados por espaço. Cada campo diz "em que valor" daquela unidade de tempo o job dispara.

O Databricks usa a sintaxe **Quartz**, que tem **segundos** no primeiro campo. É diferente do cron clássico do Linux (o sistema operacional da maioria dos servidores), que começa nos minutos. Quem copia uma expressão da internet sem notar isso agenda o job errado.

```
segundos  minutos  horas  dia-do-mês  mês  dia-da-semana  [ano]
   0        30       2        *        *         ?
```

O `[ano]` está entre colchetes porque é **opcional**: normalmente não se escreve. As horas vão de 0 a 23 (relógio de 24 horas): 2 é duas da manhã, 14 seria duas da tarde. A linha de baixo se lê assim: no segundo 0, minuto 30, hora 2, em qualquer dia do mês, em qualquer mês, sem fixar dia da semana. Ou seja, todo dia às 02:30:00.

Os símbolos especiais:

| Símbolo | Significa | Exemplo |
|---|---|---|
| `*` | "todos os valores" do campo | `*` em mês = todo mês |
| `?` | "não importa", sem valor fixo | só em dia-do-mês ou dia-da-semana |
| `a-b` | um intervalo, de a até b | `MON-FRI` = de segunda (*Monday*) a sexta (*Friday*) |
| `a/b` | começa em a e repete a cada b | `0/15` em minutos = 0, 15, 30, 45 |

Exemplos para ler com calma:

| Expressão | Significa |
|---|---|
| `0 0 6 * * ?` | todo dia às 06:00:00 |
| `0 30 2 * * ?` | todo dia às 02:30 |
| `0 0 8 ? * MON-FRI` | 08:00 de segunda a sexta |
| `0 0/15 * * * ?` | a cada 15 minutos (0, 15, 30, 45) |
| `0 0 1 1 * ?` | à 01:00 do dia 1 de cada mês |

O `?` significa "não importa" e aparece em **dia-do-mês** ou em **dia-da-semana**, porque não dá para fixar os dois ao mesmo tempo: "dia 1" e "segunda-feira" quase nunca coincidem, então o Quartz exige que um deles fique em aberto. Repare no terceiro exemplo: o dia da semana está fixo (`MON-FRI`), e por isso o dia do mês é `?`.

O agendamento também tem um **fuso horário**. Se você pensa no horário de Brasília, mas o job ficou em UTC (o horário de referência mundial, 3 horas à frente de Brasília), ele roda 3 horas antes do esperado.

## Outras configurações do job

- **Max concurrent runs** (no arquivo de configuração, `max_concurrent_runs`; padrão 1): quantas execuções do mesmo job podem rodar ao mesmo tempo. Com 1, se a execução das 6h ainda está rodando às 7h, a das 7h espera (com a **fila**, *queue*, ativada) ou é pulada. Num job com gatilho **Continuous**, esse valor não pode passar de 1: só existe uma execução por vez, e a próxima começa quando ela termina.
- **Compute por tarefa**: cada tarefa pode usar serverless, ou um **job cluster** (o job compute que você viu no módulo 1, criado para o job e desligado ao final) compartilhado entre várias tarefas do mesmo job. Isso evita ligar um cluster por tarefa.
- **Run as**: a identidade com que o job roda. Em produção, use um **service principal** (uma identidade de máquina, módulo 5), e não o usuário de uma pessoa. Se a pessoa sair da empresa e a conta for desativada, o job continua funcionando.

## Na vida real

Um padrão muito comum: o Auto Loader com `availableNow` (módulo 2) num job com gatilho **file arrival**. Quando um arquivo cai na pasta, o job começa, processa só o que é novo e desliga. Você tem dados quase em tempo real pagando só pelos minutos de processamento.

> **Pegadinha de prova:** arquivos em horários imprevisíveis → **file arrival**. Cron do Databricks é Quartz, com segundos no primeiro campo. Continuous não aceita `max_concurrent_runs` maior que 1. Produção roda como **service principal**.

# @lesson id=d5-git domain=5 title="Git folders e fluxo de CI/CD"

Até aqui você escreveu código para aprender. Em uma empresa, o código é **produto**: várias pessoas mexem nele, ele precisa de revisão, de histórico e de um caminho seguro do seu notebook até a produção. Este módulo cobre essa disciplina, que é o que mais diferencia um engenheiro de dados contratável de alguém que "sabe Spark".

## Por que versionar código

Sem controle de versão acontecem coisas como: alguém altera o notebook de produção direto e quebra o pipeline; ninguém sabe o que mudou desde ontem; duas pessoas editam o mesmo arquivo e uma apaga o trabalho da outra.

O **Git** é a ferramenta padrão de **controle de versão**: um programa que guarda o histórico completo de um conjunto de arquivos. Pense no histórico de versões de um documento compartilhado, só que muito mais poderoso. O Git resolve os problemas acima guardando cada mudança como um **commit** (quem, quando, o quê e por quê), permitindo trabalhar em **branches** (linhas paralelas de desenvolvimento) e juntar mudanças de forma controlada.

Vocabulário mínimo:

- **Repositório**: o projeto versionado, com todos os arquivos e todo o histórico. A cópia "oficial" fica num **repositório remoto**, hospedado num site, o **provedor Git** (GitHub, GitLab, Azure DevOps ou Bitbucket). Cada pessoa trabalha numa cópia própria.
- **Clonar**: fazer a sua cópia de um repositório remoto.
- **Branch** (ramo): uma linha de trabalho separada. `main` é a oficial; você cria `feature/nova-gold` para trabalhar sem afetar a `main`. A barra no nome é só uma convenção de organização: `feature/` indica "funcionalidade nova", e `nova-gold` diz qual.
- **Commit**: um "ponto salvo" com descrição.
- **Diff**: a lista do que mudou entre duas versões (linhas adicionadas e removidas).
- **Push / pull**: enviar seus commits ao repositório remoto / trazer os dos outros.
- **Merge**: juntar as mudanças de uma branch em outra.
- **Conflito de merge**: quando duas pessoas mudaram as mesmas linhas e o Git não sabe qual versão manter. Alguém precisa escolher.
- **Pull request (PR)**: o pedido para juntar sua branch na `main`, onde colegas revisam o código antes.

## Git folders no Databricks

**Git folders** (antes chamados *Repos*) são pastas do workspace ligadas a um repositório Git. Pela interface do Databricks você pode:

- clonar um repositório;
- criar e trocar de **branch**;
- fazer **commit e push**, e **pull**;
- ver o diff das mudanças;
- resolver conflitos de merge e fazer **reset** (descartar as mudanças da sua cópia que ainda não foram salvas em commit e voltar a um estado anterior).

O que **não** se faz no Databricks: abrir, revisar e aprovar o **pull request**, e fazer o merge na `main`. Isso acontece **no provedor Git** (no site do GitHub, por exemplo). A prova gosta dessa distinção.

Um bônus prático: arquivos `.py` comuns (arquivos de texto só com código Python, sem células) dentro de um Git folder podem ser importados como **módulos**. Um módulo é simplesmente um arquivo `.py` cujas funções outros códigos podem usar. Se existe um arquivo `utils.py` com uma função `limpar_texto`, o notebook escreve:

```python norun
from utils import limpar_texto   # "do arquivo utils.py, traga a função limpar_texto"
```

e passa a usar `limpar_texto(...)` como se ela tivesse sido escrita ali. Isso permite organizar funções reutilizáveis em arquivos, em vez de copiá-las entre notebooks.

## Terminal e linha de comando

A partir daqui aparecem comandos como `databricks bundle validate`. Eles não são Python nem SQL: são digitados num **terminal** (também chamado **linha de comando**), uma janela onde você escreve uma instrução de texto, aperta Enter, e o computador executa e responde com texto. É o jeito de usar programas sem clicar em botões, e por isso é o jeito de automatizar.

Um comando tem partes separadas por espaço:

```bash norun
databricks bundle deploy -t prod
```

- `databricks`: o programa que você está chamando (a CLI do Databricks, lição d5-cli).
- `bundle deploy`: o que você quer que ele faça (implantar o bundle, próxima lição).
- `-t prod`: uma **opção** (*flag*), que começa com hífen e ajusta o comando. Aqui, `-t` é de *target* (alvo): "faça isso no ambiente prod".

**Ambientes** são cópias separadas do sistema: **dev** (desenvolvimento, onde você testa à vontade) e **prod** (produção, o que os usuários de verdade consomem). Às vezes há um intermediário, a homologação (em inglês, *staging*), para um teste final.

## O fluxo de trabalho profissional

**CI/CD** são duas automações que rodam sozinhas a cada mudança no repositório:

- **CI** (*Continuous Integration*, integração contínua): a cada pull request, um robô roda **testes** (programas que verificam se o código faz o que deveria, como você verá na lição d5-codigo) e validações. Exemplos de ferramentas: GitHub Actions, Azure Pipelines.
- **CD** (*Continuous Deployment*, implantação contínua): depois do merge, um robô **implanta** (*deploy*: instala e coloca para funcionar) o código em produção.

O fluxo completo:

1. Cada pessoa tem o **seu próprio Git folder** e trabalha numa **branch de feature**. Nunca duas pessoas na mesma pasta.
2. Terminou? Commit e push, depois abre um **pull request**.
3. Um colega **revisa** o código no provedor Git.
4. Automaticamente, o **CI** roda testes e valida a configuração com `databricks bundle validate`.
5. Aprovado, o PR é **mergeado** (juntado) na `main`.
6. O **CD** implanta em produção com `databricks bundle deploy -t prod`, usando um **service principal** (uma identidade de máquina, não a sua conta pessoal).
7. Os jobs de produção rodam o código **implantado**, nunca o notebook pessoal de alguém.

O ponto central: **ninguém edita produção à mão**. Toda mudança passa por branch, revisão, teste e deploy automatizado. Se algo der errado, você sabe exatamente qual commit causou o problema e pode **reverter** (desfazer aquele commit e voltar à versão anterior).

## Na vida real

Em entrevistas, perguntas como "como você leva um notebook do desenvolvimento para a produção?" são comuns. A resposta que mostra maturidade descreve o fluxo acima: branch, PR com revisão, CI com testes, deploy automatizado com bundles e service principal, e ambientes separados de dev e prod.

> **Pegadinha de prova:** o merge do pull request acontece no **provedor Git**, não no Databricks. Cada desenvolvedor usa o seu próprio Git folder. Arquivos `.py` em Git folders podem ser importados como módulos.

# @lesson id=d5-bundles domain=5 title="Declarative Automation Bundles (Asset Bundles)"

A lição anterior terminou com "o CD implanta com `databricks bundle deploy`". Esta lição explica o que é um **bundle** (pacote). Em uma frase: é a forma de descrever jobs, pipelines e outros recursos do Databricks **como código**, num arquivo de texto versionado no Git, em vez de criá-los clicando na interface.

## O problema que bundles resolvem

Imagine que você criou um job pela interface em dev, com 8 tarefas, parâmetros, agendamento e notificações. Agora precisa criar o mesmo job em produção. Recriar clicando? Você vai esquecer algo. E se alguém mudar uma configuração em prod, não fica registro de quem mudou nem por quê.

Com um bundle, o job é descrito num arquivo YAML. Esse arquivo vai para o Git (com histórico e revisão), e o mesmo arquivo cria o job **idêntico** em dev, homologação e produção, mudando só o que deve mudar (o catálogo de destino, por exemplo). Essa prática se chama **infraestrutura como código**: em vez de uma receita de cliques, um arquivo que descreve o resultado.

## YAML em dois minutos

**YAML** é um formato de texto para escrever configurações de um jeito fácil de ler. Não é uma linguagem de programação: ele não executa nada, só descreve. Quatro regras bastam:

1. **Chave e valor** são separados por dois-pontos: `name: vendas` quer dizer "o nome é vendas".
2. O **recuo** (espaços no começo da linha) indica "está dentro de". É como o sumário de um livro, com capítulos e subcapítulos. O recuo é feito com espaços, nunca com a tecla Tab, e precisa ser consistente.
3. Um **hífen** (`-`) no começo da linha marca um **item de lista**.
4. Tudo depois de `#` é **comentário**: anotação para pessoas, ignorada pelo Databricks.

Um exemplo pequeno, fora do Databricks:

```yaml
padaria:                 # "padaria" contém o que está recuado abaixo
  cidade: Curitiba       # chave cidade, valor Curitiba
  produtos:              # uma lista
    - pao
    - croissant
```

Lendo: a padaria tem cidade Curitiba e uma lista de produtos com dois itens, `pao` e `croissant`.

## Anatomia de um `databricks.yml`

O arquivo principal de um bundle se chama `databricks.yml`. Veja um completo e, logo abaixo, a explicação de cada parte:

```yaml
bundle:
  name: vendas                       # nome do projeto

variables:                           # valores que mudam por ambiente
  catalogo:
    description: catálogo de destino
    default: dev_catalog

targets:                             # os ambientes
  dev:
    mode: development
    default: true                    # usado quando você não informa -t
    workspace:
      host: https://dbc-dev.cloud.databricks.com
  prod:
    mode: production
    variables:
      catalogo: prod_catalog         # em prod, grava em outro catálogo
    workspace:
      host: https://dbc-prod.cloud.databricks.com

resources:                           # o que será criado
  jobs:
    job_vendas:
      name: job_vendas
      tasks:
        - task_key: ingestao
          notebook_task:
            notebook_path: ./src/01_ingestao.ipynb
            base_parameters:
              catalogo: ${var.catalogo}   # referência à variável
```

As quatro seções:

- **`bundle`**: identifica o projeto.
- **`variables`**: valores parametrizáveis. Aqui há uma variável, `catalogo`, com uma descrição e um valor padrão (`default: dev_catalog`). Ela é usada em outros pontos do arquivo com `${var.nome}`.
- **`targets`**: os ambientes (dev, prod…). Dentro de cada um, `workspace` diz em qual workspace implantar, e `variables` (se houver) troca valores de variáveis só naquele ambiente. `host` é o endereço do workspace na internet (o mesmo que você vê no navegador). `default: true` marca o target usado quando o comando não diz qual.
- **`resources`**: os recursos em si: jobs, pipelines, e outros (dashboards, schemas, volumes…). A estrutura segue a mesma da API do Databricks (a interface de programação explicada na próxima lição), então o que você configura na interface tem equivalente aqui.

Lendo a seção `resources`, de cima para baixo:

- `job_vendas:` é a **chave** do job dentro do bundle, usada nos comandos (como `databricks bundle run job_vendas`). Já `name: job_vendas` é o nome que aparece na tela de Jobs. Aqui os dois são iguais, mas poderiam ser diferentes.
- O job tem uma lista `tasks` com uma tarefa (o hífen marca o item).
- `task_key: ingestao` é o nome da tarefa dentro do job.
- `notebook_task` diz que é uma tarefa do tipo notebook, e `notebook_path` aponta para o arquivo do notebook. O `./` quer dizer "a partir da pasta do bundle", e `.ipynb` é a extensão de um arquivo de notebook.
- `base_parameters` são os parâmetros que o notebook recebe (como widgets). Aqui, o widget `catalogo` recebe `${var.catalogo}`.
- `${var.catalogo}` é uma **referência**: na hora do deploy, o texto é trocado pelo valor da variável `catalogo`. Em dev vira `dev_catalog`; em prod, `prod_catalog`.

## Os modos development e production

- **`mode: development`**: prefixa (acrescenta no começo) o nome dos recursos com `[dev seu_usuario]`, para que cada desenvolvedor tenha sua própria cópia sem colidir com os colegas; **pausa os agendamentos** (seu job de teste não roda sozinho de madrugada); permite deploys concorrentes (várias pessoas implantando ao mesmo tempo).
- **`mode: production`**: faz validações de segurança para produção, como exigir que o job rode com uma identidade adequada (`run_as`, o "Run as" da lição de gatilhos), e mantém nomes sem prefixo e agendamentos ativos.

## O ciclo de comandos

Os comandos abaixo são digitados no terminal (veja "Terminal e linha de comando" na lição anterior). Todos começam com `databricks bundle` e mudam na ação:

| Comando | O que faz |
|---|---|
| `databricks bundle init` | Cria um projeto novo a partir de um template (um modelo pronto de pastas e arquivos) |
| `databricks bundle validate -t prod` | Confere se a configuração e as variáveis estão corretas, sem implantar nada |
| `databricks bundle deploy -t dev` | Envia o código e cria ou atualiza os recursos no ambiente |
| `databricks bundle run -t dev job_vendas` | Executa um recurso implantado (aqui, o job `job_vendas`) |
| `databricks bundle destroy -t dev` | Remove tudo o que o bundle implantou |
| `--var="catalogo=x"` | Sobrescreve uma variável na linha de comando |

Lembrete: `-t` escolhe o target (dev ou prod). A última linha não é um comando sozinho: `--var` é uma opção que você acrescenta ao final de outro comando, por exemplo ao `deploy`.

O fluxo do dia a dia é `validate` → `deploy` → `run`. No CI, o `validate` roda em cada pull request; no CD, o `deploy -t prod` roda depois do merge.

## De onde vem o valor de uma variável

Se a mesma variável for definida em vários lugares, vale a ordem de precedência (do mais forte para o mais fraco):

1. `--var` na linha de comando;
2. variável de ambiente `BUNDLE_VAR_nome`;
3. valor definido no **target**;
4. o `default` em `variables`.

Uma **variável de ambiente** é um valor guardado no próprio terminal ou na máquina, que os programas conseguem ler. Ferramentas de CI usam muito esse recurso. Para a variável `catalogo`, o nome seria `BUNDLE_VAR_catalogo`.

No exemplo, `databricks bundle deploy -t prod` usa `prod_catalog` (do target), e `databricks bundle deploy -t prod --var="catalogo=teste"` usa `teste`. Já `databricks bundle deploy -t dev` usa `dev_catalog`, porque o target dev não define a variável e vale o `default`.

## Experimente

Na aba **Laboratório → Terminal** há um simulador de terminal com `databricks bundle validate`, `deploy` e `run`. Tente validar, implantar em dev e observe o prefixo `[dev …]` nos recursos criados.

## Na vida real

Bundles são o padrão atual recomendado pelo Databricks para CI/CD. Saber escrever um `databricks.yml` com dois targets e variáveis é uma habilidade que aparece em vagas de engenheiro de dados pleno.

> **Pegadinha de prova:** `mode: development` prefixa recursos com `[dev usuário]` e pausa agendamentos. `validate` não implanta nada. Precedência: `--var` > `BUNDLE_VAR_` > target > default. `destroy` remove o que foi implantado.

# @lesson id=d5-cli domain=5 title="Databricks CLI, REST API e service principals"

Tudo o que você faz clicando no Databricks também pode ser feito por código. Isso é essencial para automatizar, e é o que o CI/CD usa por baixo.

## Três camadas, uma só API

Uma **API** (*Application Programming Interface*) é a "porta de serviço" de um sistema: um conjunto de pedidos que outros programas podem fazer a ele. Pense no balcão de uma padaria: você não entra na cozinha, faz o pedido no balcão e recebe o pão.

- A **REST API** é a base: um conjunto de **endpoints** (endereços na internet, cada um para um tipo de pedido) que recebem pedidos pelo **HTTP**, o mesmo protocolo (conjunto de regras de conversa entre computadores) que o navegador usa para abrir sites. Há endpoints para criar jobs, listar clusters, gerenciar permissões, tudo.
- A **Databricks CLI** (o comando `databricks` no terminal) é uma interface amigável para a REST API: você digita um comando curto, e ela faz o pedido HTTP por você.
- Os **SDKs** (*Software Development Kits*, kits de desenvolvimento para as linguagens Python, Java e Go) fazem o mesmo de dentro de programas, como funções que você chama.

A interface web também usa a mesma API. Por isso, o que dá para fazer clicando, dá para automatizar.

## Comandos essenciais

Cada linha abaixo é um comando separado, digitado no terminal. O texto depois de `#` é um comentário explicando o comando (no terminal, como no Python, `#` inicia um comentário):

```bash norun
databricks auth login --host https://dbc-123.cloud.databricks.com   # faz login e guarda um perfil
databricks auth profiles                                            # lista os perfis configurados
databricks jobs list                                                # lista os jobs
databricks jobs run-now 123                                         # roda o job 123
databricks fs ls dbfs:/Volumes/main/default/raw                     # lista arquivos de um volume
databricks catalogs list                                            # lista os catálogos
databricks bundle deploy -t prod --profile PROD                     # deploy usando o perfil PROD
```

Detalhes que valem atenção:

- O padrão é `databricks <assunto> <ação>`: `jobs list` (jobs, listar), `catalogs list` (catálogos, listar). Em `fs ls`, `fs` é *file system* (os arquivos) e `ls` é a abreviação tradicional de *list* (listar).
- `auth login` abre o navegador para você entrar com a sua conta (o método OAuth, explicado em "Autenticação", abaixo) e guarda o resultado num **perfil**: um conjunto salvo de "qual workspace + como entrar".
- `--host https://...` é uma opção com valor: o endereço do workspace onde fazer login.
- `123` em `run-now 123` é o **ID** do job, o número que o identifica (o mesmo de `{{job.id}}`).
- `dbfs:` no começo do caminho avisa à CLI que o caminho é do Databricks, e não uma pasta do seu computador.
- `--profile PROD` escolhe qual perfil usar (veja abaixo).

**Perfis** ficam no arquivo `~/.databrickscfg`. O `~` é um atalho para a sua pasta pessoal no computador, e o ponto no começo do nome é a convenção para arquivo de configuração (fica oculto na listagem comum). Cada perfil guarda um workspace e a forma de autenticar. Com `--profile` você escolhe qual usar, o que facilita trabalhar com dev e prod na mesma máquina.

## Autenticação

**Autenticar** é provar quem você é, como mostrar o crachá na portaria.

- **OAuth** é o método recomendado: um padrão de login em que o acesso é concedido por **credenciais** (os dados que comprovam quem você é) temporárias, que expiram e são renovadas automaticamente. Tem dois sabores:
  - **U2M** (*user-to-machine*): uma pessoa faz login pelo navegador. É o `databricks auth login`.
  - **M2M** (*machine-to-machine*): um programa se autentica sozinho com um *client ID* (o "nome de usuário" do programa) e um *secret* (a "senha" do programa). É o que o CI/CD usa.
- **PAT** (*Personal Access Token*): um **token** (um código longo que funciona como senha) fixo, ligado a um usuário. É o método legado: se vazar, dá acesso até expirar, e fica preso à pessoa.

## Service principals

Um **service principal** é uma identidade criada para **máquinas**, não para pessoas. Pense numa "conta de serviço" com permissões próprias.

Por que usar em produção:

- Se o job roda com a sua conta e você sai da empresa (ou muda de área), sua conta é desativada e o job para de funcionar.
- Com a sua conta, o job tem **todas** as suas permissões, muito mais do que precisa. O service principal recebe só as permissões necessárias (princípio do **menor privilégio**).
- A auditoria mostra claramente "isto foi feito pela automação", e não por uma pessoa.

Regra prática: **pessoas** usam OAuth U2M para desenvolver; **automação** (CI/CD, jobs de produção) usa **service principal** com OAuth M2M.

## Na vida real

Um pipeline de CI no GitHub Actions tipicamente: instala a CLI, autentica com o client ID e o secret de um service principal (guardados como **secrets do GitHub**, um cofre de senhas do próprio GitHub, nunca escritos no código) e roda `databricks bundle deploy -t prod`.

> **Pegadinha de prova:** OAuth é o recomendado; PAT é legado. CI/CD usa **service principal** com OAuth M2M, nunca credenciais pessoais. Perfis ficam em `~/.databrickscfg`.

# @lesson id=d5-codigo domain=5 title="Código de produção: funções, testes e estrutura do projeto"

Notebooks são ótimos para explorar, mas código que roda todo dia em produção precisa de mais: ser **testável**, **reutilizável** e **fácil de revisar**. Esta lição mostra como engenheiros de dados profissionais organizam projetos no Databricks. É o tipo de conhecimento que diferencia um candidato pleno.

## O problema do notebook gigante

Um notebook de 40 células, com lógica misturada a leituras e escritas, tem problemas: não dá para testar uma regra sem rodar tudo; a mesma regra é copiada em três notebooks e, quando muda, alguém esquece de atualizar um deles; e o diff no Git é difícil de revisar.

A solução é separar **lógica** de **orquestração**:

- **Funções puras de transformação** ficam em arquivos `.py`. "Pura" quer dizer: a função só recebe um DataFrame e devolve outro DataFrame, sem ler nem gravar tabelas e sem depender de nada de fora. Com a mesma entrada, devolve sempre a mesma saída, como uma calculadora.
- O **notebook** (ou script) só lê, chama as funções na ordem e grava.

## Estrutura de um projeto

Uma organização comum, versionada no Git e implantada com bundle. O desenho abaixo é uma árvore de pastas: cada nível de recuo (com as linhas `├──`, `│` e `└──`) mostra o que está dentro de cada pasta, e o texto depois de `←` é um comentário:

```text
vendas/
├── databricks.yml          ← bundle: jobs, targets, variáveis
├── src/
│   ├── vendas/
│   │   ├── __init__.py
│   │   ├── limpeza.py      ← funções de transformação
│   │   └── regras.py
│   └── notebooks/
│       ├── 01_bronze.py    ← orquestra: lê, chama funções, grava
│       └── 02_silver.py
├── tests/
│   └── test_limpeza.py     ← testes das funções
└── README.md
```

- `src/` (de *source*, código-fonte) guarda o código do projeto.
- `__init__.py` é um arquivo (muitas vezes vazio) que diz ao Python "esta pasta é um **pacote**", ou seja, um conjunto de módulos. Com ele, um notebook pode escrever `from vendas.limpeza import limpar_pedidos`. O ponto funciona como a barra de um caminho: "da pasta `vendas`, arquivo `limpeza.py`, traga a função `limpar_pedidos`".
- `notebooks/01_bronze.py`: repare que os notebooks também terminam em `.py`. O Databricks consegue guardar um notebook no Git como arquivo de código-fonte `.py`, com linhas especiais que marcam onde começa cada célula. Fica mais fácil de ler no diff do que o `.ipynb`, que você viu na lição de bundles. Os dois formatos funcionam.
- `tests/` guarda os testes, explicados mais abaixo.
- `README.md` é o texto de apresentação do projeto: o que ele faz e como usar.

## Lembrete rápido: como se escreve uma função

Você já viu `def` em lições anteriores. Antes do exemplo de produção, veja as peças que ele vai usar, numa função de brinquedo:

```python
def dobrar(numero: float = 1.0) -> float:
    """Devolve o dobro do número."""
    return numero * 2

print(dobrar(5))    # chama a função com numero = 5
print(dobrar())     # sem argumento: usa o valor padrão 1.0
```

O que cada parte faz:

- `def dobrar(...):` cria uma função chamada `dobrar`. O corpo da função é o bloco recuado abaixo dos dois-pontos.
- `numero` é o **parâmetro**: o valor que a função recebe ao ser chamada.
- `: float` é uma **anotação de tipo**: avisa a quem lê que `numero` deve ser um número com casas decimais (`float`). O Python não obriga, mas editores e revisores usam essa dica.
- `= 1.0` é o **valor padrão**: se quem chama não informar nada, `numero` vale `1.0`.
- `-> float` anota o tipo do que a função **devolve**.
- A linha entre três aspas `"""..."""` é a **docstring**: a descrição da função, que aparece na ajuda dos editores.
- `return` diz o que a função devolve.

O que você verá: `10` na primeira linha e `2.0` na segunda. Repare que o primeiro saiu `10`, e não `10.0`: como `5` é um número inteiro, o dobro também é. A anotação `float` é só uma dica, e o Python não converte nada sozinho.

## Escrevendo funções testáveis

Uma boa função de transformação: recebe um DataFrame (e parâmetros), devolve um DataFrame, **não lê nem grava** tabelas, e tem um nome que diz o que faz.

Primeiro passo: uma função que limpa pedidos.

```python
from pyspark.sql import DataFrame, functions as F

def limpar_pedidos(df: DataFrame) -> DataFrame:
    """Padroniza status, converte tipos e remove pedidos sem id."""
    return (df
        .filter(F.col("id_pedido").isNotNull())                       # descarta pedidos sem id
        .withColumn("status", F.upper(F.trim("status")))              # " pago " → "PAGO"
        .withColumn("valor_total", F.col("valor_total").cast("double")))  # texto → número

pedidos = spark.read.json("/Volumes/main/default/raw/pedidos")
display(limpar_pedidos(pedidos).select("id_pedido", "status", "valor_total").limit(5))
```

O que cada parte faz:

- `from pyspark.sql import DataFrame, functions as F` importa duas coisas de uma vez, separadas por vírgula: o **tipo** `DataFrame` (usado só nas anotações) e o módulo de funções, com o apelido `F` de sempre.
- `df: DataFrame` e `-> DataFrame`: a função recebe um DataFrame e devolve um DataFrame.
- `return ( ... )`: os parênteses em volta permitem escrever a cadeia de comandos em várias linhas, um comando por linha, o que facilita a leitura.
- Os três passos já são conhecidos: `filter` com `isNotNull` (módulo 1), `upper` e `trim` (lição "PySpark do dia a dia: texto, datas e tipos") e `cast` (módulo 1).
- As duas últimas linhas leem os pedidos de exemplo em JSON, aplicam a função e mostram 5 linhas.

O que você verá: uma tabela com `id_pedido`, `status` em maiúsculas (como `PAGO` e `ENVIADO`) e `valor_total` como número.

Segundo passo: uma função com um parâmetro de regra de negócio, e as duas encadeadas com `.transform` (visto na lição "PySpark do dia a dia: texto, datas e tipos"). A célula repete a `limpar_pedidos` do passo anterior para funcionar sozinha, sem depender de você ter rodado a outra:

```python
from pyspark.sql import DataFrame, functions as F

def limpar_pedidos(df: DataFrame) -> DataFrame:
    """Padroniza status, converte tipos e remove pedidos sem id."""
    return (df
        .filter(F.col("id_pedido").isNotNull())
        .withColumn("status", F.upper(F.trim("status")))
        .withColumn("valor_total", F.col("valor_total").cast("double")))

def marcar_pedidos_grandes(df: DataFrame, limite: float = 100.0) -> DataFrame:
    """Acrescenta a coluna grande = valor_total >= limite."""
    return df.withColumn("grande", F.col("valor_total") >= limite)

pedidos = spark.read.json("/Volumes/main/default/raw/pedidos")
resultado = pedidos.transform(limpar_pedidos).transform(marcar_pedidos_grandes, 150.0)
display(resultado.select("id_pedido", "status", "valor_total", "grande").limit(5))
```

O que há de novo:

- `marcar_pedidos_grandes` tem dois parâmetros: o DataFrame e `limite`, com valor padrão `100.0`.
- `F.col("valor_total") >= limite` é uma comparação. Ela gera uma coluna de verdadeiro ou falso (`true`/`false`, tipo `BOOLEAN`), chamada `grande`.
- `.transform(marcar_pedidos_grandes, 150.0)`: o `.transform` passa o DataFrame como primeiro argumento da função, e o que vier depois (`150.0`) vai para os parâmetros seguintes. Aqui, `limite` vale `150.0` em vez do padrão.

O que você verá: as mesmas colunas de antes e mais a coluna `grande`, que fica `true` nos pedidos com `valor_total` a partir de 150 e `false` nos demais.

Note que o limite virou **parâmetro** com valor padrão: a regra de negócio muda sem mexer no código da função.

## Testando com dados pequenos e conhecidos

Um **teste** é um pedaço de código que verifica, automaticamente, se outro código faz o que deveria. Ele cria um DataFrame **pequeno**, com os casos que importam (inclusive os problemáticos), aplica a função e compara com o resultado **esperado**. O PySpark tem `assertDataFrameEqual` para isso ("assert" é "afirmar": "afirmo que estes dois DataFrames são iguais"):

- se os dois DataFrames forem iguais (mesmas colunas, mesmos tipos e mesmas linhas), ele não faz nada, e o código segue;
- se forem diferentes, ele **gera um erro** que mostra onde está a diferença.

Por padrão, a ordem das linhas não importa na comparação.

```python
from pyspark.testing import assertDataFrameEqual

def test_limpar_pedidos():
    # entrada: 3 pedidos, um deles sem id (None)
    entrada = spark.createDataFrame(
        [(1, " pago ", "10.5"), (None, "PAGO", "3.0"), (2, "Enviado", "7")],
        "id_pedido INT, status STRING, valor_total STRING")
    # esperado: o pedido sem id some, o status vira maiúsculo, o valor vira número
    esperado = spark.createDataFrame(
        [(1, "PAGO", 10.5), (2, "ENVIADO", 7.0)],
        "id_pedido INT, status STRING, valor_total DOUBLE")
    assertDataFrameEqual(limpar_pedidos(entrada), esperado)

test_limpar_pedidos()   # chama o teste
print("teste passou")
```

O que cada parte faz:

- `def test_limpar_pedidos():` define o teste como uma função sem parâmetros (os parênteses ficam vazios). O nome começa com `test_` por convenção, explicada logo abaixo.
- `None` é o jeito do Python de dizer "sem valor": vira nulo no DataFrame.
- `assertDataFrameEqual(limpar_pedidos(entrada), esperado)` aplica a função à entrada e compara com o esperado.
- `test_limpar_pedidos()` chama o teste. Se a comparação falhar, o erro interrompe a célula e o `print` nem chega a rodar.

O que você verá: `teste passou`, porque a função fez exatamente o esperado.

O teste documenta o comportamento esperado: espaços somem, o status vira maiúsculo, o pedido sem id é descartado, o valor vira número. Se alguém alterar a função e quebrar uma dessas regras, o teste falha **antes** de chegar à produção.

Veja um teste falhando. Aqui o "esperado" está propositalmente errado (status `pago` em minúsculas), para você ver como o erro aparece. Esta célula **vai mostrar um erro (em vermelho), e é de propósito**:

```python
entrada = spark.createDataFrame([(1, "pago", "5")], "id_pedido INT, status STRING, valor_total STRING")
esperado_errado = spark.createDataFrame([(1, "pago", 5.0)], "id_pedido INT, status STRING, valor_total DOUBLE")
assertDataFrameEqual(limpar_pedidos(entrada), esperado_errado)
```

A mensagem que aparece é parecida com esta:

```text
PySparkAssertionError [DIFFERENT_ROWS] Results do not match: ( 100.00 % )
*** actual | expected ***
! (1, 'PAGO', 5.0) | (1, 'pago', 5.0)
```

Como ler a mensagem:

- `PySparkAssertionError`: o nome do erro, "a afirmação falhou".
- `[DIFFERENT_ROWS]`: o motivo, as linhas são diferentes. *Results do not match* quer dizer "os resultados não batem", e `( 100.00 % )` diz que 100% das linhas divergem (aqui só há uma).
- `actual | expected`: à esquerda, o que a função produziu (*actual*, real); à direita, o que o teste esperava (*expected*).
- A linha marcada com `!` é a que diverge: `PAGO` no resultado contra `pago` no esperado.

Em projetos reais, os testes ficam em `tests/` e rodam com **pytest**, automaticamente no CI a cada pull request (módulo 5, lição de Git). O pytest é a ferramenta de testes mais usada em Python: ela procura sozinha os arquivos que começam com `test_` e, dentro deles, as funções que começam com `test_`, roda todas e mostra quais passaram e quais falharam. Por isso o nome do teste começa com `test_`, e por isso no arquivo de testes você não precisa chamar a função à mão.

## Qualidade de dados em produção

Testes verificam o **código** com dados de exemplo. Em produção, você também verifica os **dados** que chegam. Formas comuns:

- **Expectations** nos pipelines declarativos (módulo 3).
- **Constraints** nas tabelas Delta (`CHECK`, `NOT NULL`).
- **Checagens no próprio job**, que falham de propósito quando algo está muito fora do normal:

```python
total = spark.table("samples.padaria.vendas").count()
if total == 0:                      # se não houver nenhuma venda...
    raise ValueError("Nenhuma venda encontrada: a origem pode estar vazia. Abortando para não publicar relatório zerado.")
print(f"{total} vendas: ok para seguir")
```

O que cada parte faz:

- `if total == 0:` testa uma condição ("total é igual a zero?"). A linha recuada abaixo dos dois-pontos só roda se a condição for verdadeira.
- `raise ValueError("...")` **lança um erro** de propósito, com a mensagem entre aspas. `ValueError` é um tipo de erro que já vem no Python e quer dizer "valor inválido" (aqui, um total que não deveria ser zero). O código para ali. Num job, a tarefa fica marcada como **falha**: as notificações de falha disparam e as tarefas que dependem dela (com o padrão `ALL_SUCCESS`) não rodam.
- `print(f"...")` só é alcançado se não houve erro. O `f` antes das aspas permite colocar o valor de uma variável entre chaves, como `{total}`.

O que você verá: a tabela de exemplo tem vendas, então a condição é falsa, nenhum erro é lançado e aparece a mensagem com o número de vendas seguido de "vendas: ok para seguir".

Falhar cedo, com uma mensagem clara, é muito melhor do que publicar um dashboard zerado que alguém só vai notar na reunião de segunda.

## Boas práticas que aparecem em code review

*Code review* é a revisão do código por um colega, no pull request. Estes pontos são cobrados com frequência:

- Nomes completos de tabelas (`catalogo.schema.tabela`), com o catálogo vindo de parâmetro.
- Nada de credenciais (senhas, tokens) no código: `dbutils.secrets`.
- Nada de `collect()` ou `toPandas()` em dados grandes. Os dois trazem **todos** os dados para a memória do driver (`toPandas()` converte o DataFrame numa tabela da biblioteca pandas, que roda numa máquina só).
- Escritas **idempotentes** (rodar uma ou duas vezes dá o mesmo resultado): `MERGE` ou `overwrite` de partição (substituir só o pedaço da tabela que está sendo reprocessado, por exemplo o dia de hoje), para que rodar duas vezes não duplique. Aqui, "partição" é um pedaço da tabela **gravada**, separado por uma coluna como a data; não é a mesma coisa que as partições de memória do Spark que você viu no módulo 1.
- Funções pequenas com docstring; notebooks curtos que só orquestram.
- Testes para as regras de negócio que importam.

## Na vida real

Um projeto típico em empresa tem esta cara: funções em `src/`, testes em `tests/` rodando no CI a cada pull request, notebooks curtos que só orquestram, e um `databricks.yml` que implanta tudo com um service principal. Quando uma regra de negócio muda, você altera uma função, ajusta o teste e abre um PR, e o resto do caminho é automático.

> **Pegadinha de prova:** a prova cobra mais o *fluxo* (Git folders, bundles, CI/CD, service principal) do que testes. Mas em entrevistas, "como você testa código PySpark?" é pergunta comum: funções puras + DataFrames pequenos + `assertDataFrameEqual` + pytest no CI.

# @lesson id=d6-monitor domain=6 title="Monitorando jobs e pipelines"

Colocar um pipeline **em produção** (rodando de verdade, todo dia, alimentando relatórios que as pessoas usam) é metade do trabalho. A outra metade é **saber, antes do usuário reclamar**, que algo está errado ou ficando pior. Este módulo trata de observar, diagnosticar e otimizar.

## O que monitorar

Três perguntas guiam o monitoramento de qualquer pipeline:

1. **Rodou?** Sucesso ou falha, e se as falhas se repetem.
2. **Rodou no tempo esperado?** Duração crescendo é sinal de problema chegando.
3. **Os dados estão certos?** Rodar com sucesso não garante dados corretos: um arquivo vazio "processado com sucesso" gera um relatório zerado.

## Monitorando jobs

Lembre do módulo 4: um **job** é um conjunto de tarefas agendadas, e cada vez que ele roda é uma **execução** (em inglês, *run*). Na página do job:

- A lista de **runs** mostra cada execução com status (sucesso, falha, cancelada) e duração.
- A **matriz de execuções** é uma grade: cada coluna é uma execução, cada linha uma tarefa, e cada quadradinho tem a cor do resultado. Ela revela padrões: "a tarefa `gold` falha toda segunda-feira" salta aos olhos.
- Clicando numa tarefa, você vê a saída do notebook, o erro completo, os **logs** do driver e as **métricas**. *Log* é o "diário de bordo" do programa: mensagens com data e hora que ele escreve enquanto roda. Métricas são medidas numéricas, como uso de memória e de CPU (o processador, a parte da máquina que faz as contas) ao longo do tempo.

**Duração crescendo** ao longo de semanas costuma ter uma destas causas:

- o volume de dados aumentou;
- a tabela acumulou muitos arquivos pequenos (falta rodar `OPTIMIZE`, o comando que junta arquivos pequenos, visto no módulo 3);
- surgiu **skew** (dados desbalanceados: uma chave com muito mais linhas que as outras);
- uma consulta começou a ler a tabela inteira em vez de só o necessário.

As próximas lições ensinam a identificar cada uma.

Alertas úteis:

- **notificação de falha**: um e-mail ou mensagem quando o job falha;
- **duration warning** (aviso de duração): avisa quando a execução passa de um tempo limite que você define;
- alerta de **backlog** em streams: *backlog* é a "fila de espera", os dados que já chegaram e o stream ainda não processou. Backlog crescendo significa que o stream não está dando conta.

## Monitorando pipelines declarativos

Os pipelines declarativos (Lakeflow, módulo 3) têm duas ferramentas próprias:

- O **grafo** do pipeline: o desenho de caixas e setas que mostra cada dataset (tabela ou view do pipeline), de onde ele lê e quantas linhas processou, além do resultado das expectations (as regras de qualidade).
- O **event log** (registro de eventos): guarda tudo o que aconteceu, como início e fim de cada **fluxo** (*flow*, o passo que carrega um dataset), linhas processadas, métricas de qualidade e erros. Ele pode ser consultado como uma tabela comum, com SQL.

Neste simulador, o event log do pipeline de exemplo é publicado em `main.default.event_log_vendas_lakeflow`, mas **só depois** que o pipeline roda. Então, antes das duas consultas abaixo, rode o pipeline "vendas_lakeflow" em **Laboratório → Pipelines**. Se não rodar, você verá o erro `TABLE_OR_VIEW_NOT_FOUND` (tabela ou view não encontrada), que é exatamente o que acontece com qualquer tabela que ainda não existe.

Primeiro, os 20 eventos mais recentes:

```sql
SELECT timestamp, event_type, message
FROM main.default.event_log_vendas_lakeflow
ORDER BY timestamp DESC
LIMIT 20
```

O que cada coluna traz:

- `timestamp`: data e hora do evento;
- `event_type`: o tipo do evento, por exemplo `flow_progress` (andamento de um fluxo) ou `update_progress` (andamento da atualização inteira);
- `message`: uma frase legível sobre o que aconteceu.

Com `ORDER BY timestamp DESC` (do mais novo para o mais antigo) e `LIMIT 20`, você vê uma linha por evento, começando pelo último.

### Lendo as métricas de qualidade

As métricas de qualidade ficam na coluna `details`, que guarda um texto em **JSON**. Lembrando: JSON é um formato de texto com pares "nome: valor", que podem conter outros pares dentro, em camadas, como pastas dentro de pastas. Por exemplo: `{"flow_progress": {"data_quality": {"expectations": [...]}}}`. Cada par de chaves `{ }` abre uma camada; os colchetes `[ ]` guardam uma lista (aqui, uma entrada por regra de qualidade); e o `...` só indica que o conteúdo foi omitido no exemplo.

No módulo 2 você viu a sintaxe `:` para entrar num JSON guardado numa coluna de texto: `coluna:campo` pega o campo, e cada `.` desce mais uma camada.

```sql
SELECT timestamp,
       origin:flow_name AS fluxo,                                        -- nome do fluxo que gerou o evento
       details:flow_progress.data_quality.expectations AS expectations   -- desce 3 camadas no JSON
FROM main.default.event_log_vendas_lakeflow
WHERE event_type = 'flow_progress'                    -- só eventos de andamento de fluxo
  AND details:flow_progress.data_quality IS NOT NULL  -- e só os que têm métricas de qualidade
```

O que cada parte faz:

- `origin:flow_name`: a coluna `origin` (origem) também é JSON; aqui pegamos o campo `flow_name`, o nome do fluxo. `AS fluxo` dá um apelido à coluna do resultado.
- `details:flow_progress.data_quality.expectations`: entra em `details`, depois em `flow_progress`, depois em `data_quality` e pega `expectations`.
- `WHERE event_type = 'flow_progress'`: mantém só os eventos de andamento de fluxo.
- `IS NOT NULL`: "não está vazio". Descarta os eventos que não trazem métricas de qualidade.

O resultado tem uma linha por evento de fluxo com expectations, e a coluna `expectations` traz, para cada regra, o nome dela e quantas linhas passaram e falharam.

## System tables: a visão da plataforma inteira

Até aqui você olhou um job ou um pipeline de cada vez. O Databricks também expõe **tabelas de sistema** (*system tables*), no catálogo especial `system`, consultáveis com SQL, para observar **a conta inteira**. A **conta** é o nível acima dos workspaces: uma empresa tem uma conta e, dentro dela, vários workspaces (por exemplo, um por área).

| Tabela | Responde |
|---|---|
| `system.lakeflow.jobs`, `system.lakeflow.job_run_timeline` | Quais jobs existem, quando rodaram, quanto duraram |
| `system.billing.usage` | **Quanto custou** cada job, cluster e SQL warehouse |
| `system.access.audit` | Quem fez o quê (auditoria: o registro das ações de cada pessoa) |
| `system.query.history` | Consultas SQL executadas e seu desempenho |

O custo no Databricks é medido em **DBUs** (*Databricks Units*), uma unidade de consumo de processamento; a fatura é a quantidade de DBUs vezes o preço de cada uma. Um exemplo de consulta "jobs que mais consumiram DBUs nos últimos 7 dias" (só para referência: as system tables existem no Databricks real, não neste simulador):

```sql norun
SELECT usage_metadata.job_id AS job,          -- o id do job que gerou o consumo
       sum(usage_quantity)   AS dbus          -- soma do consumo
FROM system.billing.usage
WHERE usage_date >= current_date() - INTERVAL 7 DAYS
  AND usage_metadata.job_id IS NOT NULL       -- só consumo que veio de jobs
GROUP BY usage_metadata.job_id
ORDER BY dbus DESC                            -- os mais caros primeiro
LIMIT 10
```

As colunas usadas: `usage_date` é a data do consumo, `usage_quantity` é a quantidade consumida (em DBUs) e `usage_metadata` traz informações sobre a origem do consumo, como o id do job. Essa `usage_metadata` é uma coluna do tipo struct (vários campos dentro de uma coluna), e por isso usa `.` em vez de `:`. `current_date()` é a data de hoje, e `current_date() - INTERVAL 7 DAYS` é a data de 7 dias atrás; o `WHERE` fica só com o consumo da última semana. O resultado teria uma linha por job, com o total de DBUs, do maior para o menor. Com consultas assim, dá para montar um **dashboard** (painel com gráficos que se atualizam) como "jobs mais caros da semana" ou "falhas por time".

## Na vida real

Um engenheiro de dados maduro monitora **custo** além de falhas. Uma consulta em `system.billing.usage` mostrando que um job esquecido custa uma fortuna por mês é o tipo de descoberta que dá visibilidade a quem está começando num time.

> **Pegadinha de prova:** a matriz de execuções mostra falhas recorrentes e tendência de duração. O event log de pipelines guarda as métricas de expectations em `details:flow_progress.data_quality`. Custo: `system.billing.usage`; auditoria: `system.access.audit`.

# @lesson id=d6-sparkui domain=6 title="Spark UI: skew, shuffle e spill"

A **Spark UI** é uma página web que acompanha tudo o que o Spark executa. Ela é o raio-X de um job: quando algo está lento, mostra **onde** o tempo foi gasto. No Databricks, você a abre pelo compute ou pela execução do job; neste simulador, em **Laboratório → Spark UI**.

## Relembrando o módulo 1

Para ler a Spark UI, você precisa de quatro ideias da lição "Como o Spark funciona por dentro":

- **Driver**: o coordenador, onde seu código roda; ele planeja e distribui o trabalho.
- **Executors**: os trabalhadores, que processam os dados em paralelo.
- **Partição**: um pedaço das linhas de um DataFrame. Cada executor processa partições.
- **Shuffle** (embaralhamento): quando linhas com a mesma chave precisam se encontrar (num `groupBy` ou num `join`), o Spark troca dados entre as máquinas pela rede. É a parte mais cara.

E lembre que **transformações** (`filter`, `select`, `join`…) só anotam o pedido, enquanto **ações** (`count`, `display`, `write`…) disparam o trabalho de verdade.

## A hierarquia que a Spark UI mostra

- **Job**: criado por uma **ação** (`count`, `write`, `display`…).
- **Stage** (etapa): parte do job. Uma nova stage começa a cada **shuffle**.
- **Task** (tarefa): o trabalho sobre **uma partição**. Uma stage com 200 partições tem 200 tasks.

Na página de uma stage, a informação mais valiosa é a tabela de **estatísticas das tasks**. Para cada medida (duração, dados lidos, dados de shuffle), ela mostra:

- o **mínimo**: o valor da task mais rápida (ou que leu menos);
- a **mediana**: o valor do meio. Se você enfileirar as tasks da mais rápida para a mais lenta, a mediana é a do meio da fila. Ela representa a task "típica";
- o **máximo**: o valor da task mais lenta (ou que leu mais).

É comparando esses três números que os problemas aparecem.

## Os quatro problemas clássicos

### 1. Data skew (dados desbalanceados)

**Sintoma:** a maioria das tasks termina em segundos e **uma** demora minutos. Na tabela de estatísticas, o **máximo é muito maior que a mediana**.

**Causa:** uma chave tem muito mais linhas que as outras. Num join ou num `groupBy`, o Spark manda **todas as linhas da mesma chave para a mesma partição** (é assim que elas se encontram). Num join por `id_cliente`, se 30% das vendas são de um cliente genérico "consumidor final" (as vendas de balcão sem cliente cadastrado, todas registradas com o mesmo `id_cliente`), todas essas linhas caem na mesma partição, e uma única task faz o trabalho de centenas.

Chaves `NULL` (vazias) costumam causar isso: para o shuffle, todos os nulos têm "o mesmo valor", então milhares de linhas sem cliente caem juntas numa partição só.

**Correções:**

- o **AQE** (*Adaptive Query Execution*, a otimização que o Spark faz durante a execução, visto na lição de tuning do módulo 3) vem ligado por padrão e detecta partições desbalanceadas em joins, dividindo-as em pedaços menores;
- filtrar as chaves nulas antes do join;
- usar **broadcast** se um lado for pequeno (a tabela pequena é copiada para todos os executors e a grande não precisa se mover);
- em último caso, *salting* (salgar: acrescentar um sufixo aleatório à chave, como `cliente_1_a`, `cliente_1_b`, para espalhar a chave gigante por várias partições).

### 2. Shuffle grande

**Sintoma:** os valores de *shuffle read* e *shuffle write* (dados recebidos e enviados pela rede no shuffle) são enormes, às vezes maiores que os próprios dados de entrada.

**Causa:** joins e agregações movendo muitos dados pela rede.

**Correções:**

- **filtrar linhas e selecionar só as colunas necessárias antes** do join (menos dados para mover);
- broadcast da tabela pequena;
- liquid clustering nas chaves de join (técnica de organizar a tabela, explicada na próxima lição).

### 3. Spill (derramamento para disco)

**Sintoma:** aparecem as métricas *Spill (memory)* e *Spill (disk)*. A primeira mostra quanto dado estava na memória quando teve de ser despejado; a segunda, quanto espaço isso ocupou no disco.

**Causa:** uma partição não coube na memória do executor, e o Spark teve de gravar dados temporários no disco, o que é muito mais lento. É como uma mesa de trabalho pequena demais: você precisa guardar papéis na gaveta e buscá-los de novo toda hora.

**Correções:** mais partições (cada uma menor); máquinas com mais memória; reduzir os dados antes da operação pesada.

### 4. Tasks minúsculas demais

**Sintoma:** milhares de tasks que duram milissegundos.

**Causa:** muitos arquivos pequenos, ou partições demais para pouco dado. Cada task tem um custo fixo para começar, e esse custo passa a ser maior que o trabalho em si.

**Correções:** `OPTIMIZE` na tabela (junta arquivos pequenos); deixar o AQE juntar partições pequenas.

### E o driver?

Se o erro é **falta de memória no driver** (*Driver OOM*, de *Out Of Memory*, "sem memória"), a causa quase sempre é trazer dados demais para ele:

- `collect()`: copia **todas** as linhas do DataFrame para o driver;
- `toPandas()`: converte o DataFrame inteiro numa tabela do **pandas**, uma biblioteca Python que trabalha numa máquina só, no driver;
- um broadcast enorme: a tabela "pequena" que é copiada passa primeiro pelo driver.

## Resumo para consulta

Na tabela, "máx ≫ mediana" quer dizer "o máximo é **muito** maior que a mediana" (o símbolo ≫ significa "muito maior que").

| Sintoma | Causa provável | Correção |
|---|---|---|
| Uma task muito mais lenta (máx ≫ mediana) | **Data skew** | AQE, filtrar nulos, broadcast, salting |
| Shuffle read/write enorme | Joins e agregações amplos | Filtrar antes, broadcast, clustering |
| **Spill** em memória/disco | Partição grande demais | Mais partições, mais memória, menos dados |
| Muitas tasks minúsculas | Arquivos pequenos ou partições demais | OPTIMIZE, AQE |
| Driver OOM | `collect()`/`toPandas()` de muitos dados | Não trazer dados grandes ao driver |

## Na prática

Rode esta consulta, que faz um join e uma agregação:

```python
vendas = spark.table("samples.padaria.vendas")           # lê a tabela de vendas
franquias = spark.table("samples.padaria.franquias")     # lê a tabela de franquias (pequena)

# junta pela coluna id_franquia, agrupa por cidade e conta as linhas de cada cidade
por_cidade = vendas.join(franquias, "id_franquia").groupBy("cidade").count()
por_cidade.explain()    # mostra o plano de execução, sem processar dados
display(por_cidade)     # ação: agora o Spark processa e mostra o resultado
```

O que cada parte faz:

- `vendas.join(franquias, "id_franquia")`: junta as duas tabelas, linha a linha, onde o `id_franquia` é igual (assim cada venda ganha a cidade da sua franquia).
- `.groupBy("cidade").count()`: agrupa pela cidade e conta quantas vendas há em cada uma. Os comandos são encadeados com `.`: cada um trabalha sobre o resultado do anterior.
- `.explain()`: imprime o **plano**, a "receita" que o Spark montou.
- `display(...)`: dispara o processamento e mostra a tabela.

O que você vai ver:

1. **O plano**, em texto. Cada linha é um passo, e os recuos mostram quem alimenta quem. Leia **de baixo para cima**:
   - `FileScan`: a leitura de cada tabela;
   - `BroadcastExchange`: a cópia de `franquias` para todos os executors;
   - `BroadcastHashJoin`: o join;
   - `HashAggregate(partial, ...)`: uma **contagem parcial**, feita em cada partição antes de mover dados (cada partição conta as suas cidades);
   - `Exchange hashpartitioning(...)`: o shuffle, que leva os subtotais da mesma cidade para a mesma partição (o número no fim é a quantidade de partições de destino);
   - `HashAggregate` de cima: a **contagem final**, que soma os subtotais. Por isso a contagem aparece duas vezes: contar antes do shuffle faz viajar só um número por cidade, e não cada venda.

   Os pontos que mais importam:
   - o tipo de join: `BroadcastHashJoin` (a tabela pequena foi copiada para todos, sem shuffle da grande) ou `SortMergeJoin` (shuffle dos dois lados). Aqui aparece `BroadcastHashJoin`, porque `franquias` é pequena;
   - os `Exchange`: cada um é uma troca de dados entre máquinas; quanto menos, melhor;
   - `BuildRight` no join: diz que o lado direito (`franquias`) é o que foi copiado para todos;
   - `AdaptiveSparkPlan` no topo: indica que o AQE está ligado e pode ajustar o plano durante a execução.
2. **A tabela**, com uma linha por cidade e a coluna `count`, com o número de vendas daquela cidade.

Depois abra **Laboratório → Spark UI** e veja os jobs, stages e tasks que essa célula gerou.

## Na vida real

Quando alguém diz "o job ficou lento", a primeira coisa a fazer é abrir a Spark UI, achar a stage mais demorada e comparar mediana e máximo das tasks. Em poucos minutos você sabe se o problema é skew, shuffle, spill ou tasks minúsculas, e escolhe a correção certa em vez de simplesmente pedir máquinas maiores, que custam mais e muitas vezes não resolvem.

> **Pegadinha de prova:** skew aparece como "quase todas as tasks rápidas e uma lenta" (máximo ≫ mediana). Spill = partição maior que a memória. O AQE já trata skew em joins e junta partições pequenas, e vem ligado por padrão.

# @lesson id=d6-otimizacao domain=6 title="Liquid Clustering, OPTIMIZE e Predictive Optimization"

A forma mais barata de acelerar uma consulta é **ler menos dados**. Esta lição explica como o Delta consegue pular arquivos inteiros e como organizar a tabela para que isso aconteça.

## Data skipping: pular arquivos sem abri-los

Lembra do `_delta_log`, a pasta onde o Delta registra cada arquivo que faz parte da tabela? Junto com o caminho de cada arquivo, ele guarda **estatísticas**: o valor mínimo e o máximo de cada coluna naquele arquivo.

Numa consulta `WHERE id_franquia = 7`, o Spark olha essas estatísticas primeiro e **nem abre** os arquivos cujo intervalo não inclui 7. Um arquivo com `id_franquia` de 10 a 20 certamente não tem a franquia 7, então é pulado. Isso se chama *data skipping* (pular dados).

O detalhe é que isso só funciona bem se os dados estiverem **organizados**:

- se cada arquivo tem franquias de 1 a 50 misturadas, todo arquivo "pode conter" o 7, e nada é pulado;
- se os dados da franquia 7 estiverem juntos em poucos arquivos, quase tudo é pulado.

É como um fichário: se as fichas estão em ordem alfabética, você vai direto à gaveta do "M"; se estão misturadas, precisa abrir todas. Organizar a tabela pelas colunas que você filtra é o objetivo das técnicas abaixo.

## Liquid clustering (a recomendação atual)

**Liquid clustering** (agrupamento líquido) organiza os dados da tabela pelas colunas escolhidas, as **chaves de clustering**, guardando valores próximos nos mesmos arquivos:

```sql
-- 1. cria a tabela já declarando as chaves de clustering
CREATE OR REPLACE TABLE main.default.vendas_cluster CLUSTER BY (id_franquia, data_hora)
AS SELECT * FROM samples.padaria.vendas;

-- 2. reorganiza os arquivos de acordo com as chaves
OPTIMIZE main.default.vendas_cluster;

-- 3. mostra os detalhes da tabela
DESCRIBE DETAIL main.default.vendas_cluster
```

O que cada parte faz:

- `CREATE OR REPLACE TABLE ... AS SELECT * FROM ...`: o CTAS do módulo 2, que cria uma tabela a partir de uma consulta. O `*` quer dizer "todas as colunas".
- `CLUSTER BY (id_franquia, data_hora)`: diz por quais colunas a tabela deve ser organizada.
- `OPTIMIZE`: é quem efetivamente reorganiza os arquivos, juntando os pequenos e agrupando os valores próximos das chaves.
- `DESCRIBE DETAIL`: mostra uma linha com os detalhes técnicos da tabela.

A célula tem três comandos separados por `;` e roda todos em ordem, mas só mostra o resultado do **último**. Você verá uma linha do `DESCRIBE DETAIL` com colunas como `format` (delta), `location` (onde os arquivos estão), `partitionColumns` (vazia: esta tabela não usa particionamento, a técnica antiga explicada mais abaixo, que não tem a ver com as partições do Spark da lição anterior), `clusteringColumns` (com `id_franquia` e `data_hora`) e `numFiles` (quantos arquivos a tabela tem).

A grande vantagem sobre as técnicas antigas: dá para **mudar as chaves** quando o padrão de consulta muda, **sem reescrever a tabela**. Os dados novos passam a seguir as chaves novas:

```sql
ALTER TABLE main.default.vendas_cluster CLUSTER BY (produto);   -- troca a chave para produto
ALTER TABLE main.default.vendas_cluster CLUSTER BY AUTO         -- deixa o Databricks escolher
```

O resultado é só um "OK": a mudança vale para as próximas escritas e otimizações.

Com `CLUSTER BY AUTO`, o Databricks observa as consultas feitas na tabela e escolhe as chaves sozinho. Esse modo automático depende do **predictive optimization** (explicado mais abaixo) estar ligado.

Como escolher as chaves manualmente: as colunas mais usadas em **filtros** (`WHERE`) e em **joins**. Até quatro colunas.

## Particionamento (a técnica antiga)

Antes, a solução era **particionar**: `PARTITIONED BY (data)` cria uma subpasta por valor (`data=2025-03-01/`, `data=2025-03-02/`…). Atenção: essa "partição" de tabela (subpastas no armazenamento) é outra coisa, diferente das partições do Spark (pedaços de um DataFrame na memória).

Funciona bem só em casos específicos: tabelas muito grandes (na faixa de 1 TB, um terabyte, ou seja, mil gigabytes, ou mais) e colunas de **baixa cardinalidade** (poucos valores distintos, como data ou país).

O erro clássico é particionar por uma coluna com muitos valores, como `id_cliente`: milhões de pastas, cada uma com um arquivo minúsculo, e a tabela fica mais lenta do que sem partição nenhuma. E mudar a partição exige reescrever a tabela toda.

O **Z-ORDER** (`OPTIMIZE t ZORDER BY (col)`, onde `t` é a tabela e `col` a coluna) era a forma antiga de **co-localizar** dados, ou seja, guardar valores parecidos de uma coluna nos mesmos arquivos. Liquid clustering substitui os dois na maioria dos casos, e **não pode ser combinado** com `PARTITIONED BY` nem com `ZORDER` na mesma tabela.

## Predictive optimization: manutenção automática

Lembra do `OPTIMIZE` e do `VACUUM` do módulo 3? Alguém precisa rodá-los periodicamente. Com **predictive optimization** (otimização preditiva), o Databricks faz isso sozinho em **tabelas managed do Unity Catalog** (tabelas cujos arquivos o próprio Unity Catalog administra; você estuda a diferença entre managed e external na lição d7-tabelas).

Ele analisa o uso de cada tabela e roda `OPTIMIZE`, `VACUUM` e `ANALYZE` (coleta de estatísticas) quando vale a pena. Pode ser habilitado para a conta inteira, para um catálogo ou para um schema, e é a recomendação atual.

## Outros recursos que trabalham por você

- **Deletion vectors**: `DELETE` e `UPDATE` marcam linhas como apagadas em vez de reescrever arquivos inteiros (você viu no módulo 3).
- **Optimized writes** e **auto compaction**: na escrita, o Databricks já produz arquivos de tamanho adequado e compacta os pequenos depois.

## Na vida real

Uma tabela consultada sempre por data e loja, sem organização, lê tudo a cada consulta. Com liquid clustering por essas colunas, a mesma consulta pode ler uma pequena fração dos arquivos. Em entrevistas, explicar data skipping (estatísticas mínimo/máximo no log) e por que liquid clustering substituiu o particionamento mostra entendimento real de desempenho.

> **Pegadinha de prova:** tabela **managed** com predictive optimization dispensa agendar OPTIMIZE e VACUUM. Para trocar as chaves de liquid clustering, não é preciso recriar a tabela. Particionamento só para tabelas enormes e colunas de baixa cardinalidade. Liquid clustering não combina com `PARTITIONED BY` nem `ZORDER`.

# @lesson id=d6-falhas domain=6 title="Diagnosticando falhas: início, bibliotecas e memória"

Quando um job falha às 4h da manhã, a mensagem de erro é o seu ponto de partida. Esta lição organiza as falhas mais comuns em três famílias e mostra como raciocinar sobre cada uma.

## Como ler um erro do Spark

Erros do Spark são longos, com dezenas de linhas de *stack trace* (rastro da pilha: a lista de funções que estavam rodando, uma chamando a outra, no momento do erro). A regra de ouro: **leia de baixo para cima** e procure o `Caused by:` ("causado por") mais interno, ou seja, o último que aparece. As primeiras linhas costumam dizer só "o job falhou"; a causa real (um arquivo que não existe, uma coluna com nome errado, falta de memória) está no fim.

Pergunte também: **o erro é novo ou recorrente?** Se o job rodou bem por meses e falhou hoje, algo mudou: os dados, uma biblioteca, uma permissão, o volume.

## Família 1: o compute não liga

O job nem começa a processar, porque as máquinas não ficam prontas.

- **Falta de capacidade ou de cota na nuvem**: o provedor de nuvem (AWS, Azure, Google) não tem o tipo de máquina pedido disponível naquela **região** (o grupo de data centers de uma área geográfica), ou a conta atingiu a **cota** (o limite de máquinas que ela pode usar). Correções: outro tipo de máquina (**instância**) ou outra **zona** (um data center dentro da região); **pools** (máquinas pré-aquecidas, módulo 1); ou **serverless** (as máquinas ficam na conta do Databricks, então não dependem da sua cota).
- **Init script com erro**: scripts que rodam ao ligar o cluster (para instalar algo, por exemplo). Se o script falha, o cluster não sobe. Veja os logs de init script do cluster.
- **Política de cluster**: a configuração pedida viola uma *cluster policy* (regras do administrador, como "no máximo 10 máquinas"). Ajuste a configuração ou peça a política certa ao administrador.

## Família 2: bibliotecas

Uma **biblioteca** (ou pacote) é um conjunto de código pronto que alguém publicou para você reaproveitar, como o pandas. Em Python, cada biblioteca é carregada como um **módulo** com `import`. Uma biblioteca muitas vezes depende de outras (suas **dependências**).

- **`ModuleNotFoundError: No module named 'x'`** ("módulo 'x' não encontrado"): a biblioteca não está instalada naquele ambiente. Instale com `%pip install pacote==versão` no topo do notebook (o `==` aqui fixa a versão exata, por exemplo `%pip install pandas==2.2.2`), ou declare a dependência no ambiente da tarefa do job.
- **Conflito de versões**: duas bibliotecas exigindo versões diferentes da mesma dependência. Fixe versões explicitamente (`pandas==2.2.2`), em vez de deixar "a mais recente", que muda sem aviso.
- Depois de um `%pip install`, o Python **reinicia** para enxergar a biblioteca nova (o mesmo que o comando `dbutils.library.restartPython()` faz), e todas as variáveis da sessão se perdem. Por isso os `%pip` ficam na primeira célula.

## Família 3: memória

Aqui o conhecimento do módulo 1 sobre driver e executors decide tudo:

- **Driver OOM** (*Out Of Memory*, falta de memória no driver): algo trouxe dados demais para o driver. Suspeitos: `collect()`, `toPandas()`, um broadcast de tabela grande, ou exibir resultados enormes.
- **Executor OOM ou spill pesado**: partições grandes demais, skew, ou uma UDF (função Python escrita por você) que acumula dados em memória.
- **GC overhead limit exceeded**: o Spark roda numa máquina virtual Java (a **JVM**), mesmo quando você escreve em Python. O **GC** (*garbage collector*, coletor de lixo) é a parte da JVM que libera a memória que não está mais em uso. Esse erro quer dizer que ela passa mais tempo limpando memória do que trabalhando. Normalmente, objetos demais; reduza os dados cedo e prefira funções nativas a UDFs.

O hábito que evita a maioria dos problemas de driver: trazer para o driver **só o que for pequeno**.

No exemplo abaixo, `spark.range(0, 1000)` cria um DataFrame de teste com uma coluna `id` que vai de 0 a 999 (o 1000 fica de fora), muito útil para experimentar sem precisar de uma tabela.

```python
from pyspark.sql import functions as F       # funções do Spark, com o apelido F

df = spark.range(0, 1000).withColumn("x", F.col("id") * 2)   # 1000 linhas: id e x (o dobro de id)
print(df.count())                 # o resultado é um número: seguro

amostra = df.limit(5).collect()   # limite antes de trazer para o driver
print(amostra)
```

O que cada parte faz:

- `.withColumn("x", F.col("id") * 2)`: cria a coluna `x` com o valor de `id` multiplicado por 2.
- `df.count()`: conta as linhas nos executors e manda para o driver **só um número**.
- `df.limit(5).collect()`: primeiro corta o DataFrame em 5 linhas e só então traz essas 5 para o driver.

O que você vai ver: primeiro `1000`; depois uma **lista** Python (entre colchetes) com 5 itens do tipo `Row` (uma linha do DataFrame), do jeito `[Row(id=0, x=0), Row(id=1, x=2), ...]`.

Com 1 bilhão de linhas, o `count()` continuaria seguro, enquanto um `collect()` sem `limit` derrubaria o driver.

## Um roteiro de diagnóstico

1. O compute ligou? Se não, família 1.
2. O erro menciona módulo ou import? Família 2.
3. O erro menciona memória, OOM ou GC? Família 3. Descubra se é driver ou executor.
4. Nenhum dos três? Leia o `Caused by:` mais interno: costuma ser dado inesperado (coluna nova, arquivo vazio, tipo errado) ou permissão.
5. Corrigiu? Use **repair run** (módulo 4: rodar de novo só as tarefas que falharam) em vez de rodar o job inteiro.

## Na vida real

Boa parte das falhas noturnas se resolve em minutos quando você segue o roteiro acima em vez de "rodar de novo para ver se passa". Anote a causa de cada incidente: depois de alguns meses, você terá a lista dos problemas que mais se repetem no seu time, e saberá onde vale investir para evitá-los.

> **Pegadinha de prova:** `collect()` e `toPandas()` em dados grandes causam Driver OOM. Depois de `%pip install` o Python reinicia e as variáveis se perdem. Falha ao iniciar cluster: verifique cotas, tipo de instância, init scripts e políticas.

# @lesson id=d7-tabelas domain=7 title="Tabelas managed x external, volumes e locations"

O último módulo trata de **governança**: onde os dados moram, quem pode acessá-los e como proteger informações sensíveis. Na prática do mercado, é o tema que mais preocupa empresas (vazamento de dados pessoais gera multas pela **LGPD**, a Lei Geral de Proteção de Dados), e por isso quem domina Unity Catalog se destaca.

## A pergunta de fundo: quem é dono dos arquivos?

Toda tabela tem duas partes:

- os **metadados**: as informações *sobre* a tabela (nome, colunas e tipos, permissões), guardadas no Unity Catalog;
- os **dados**: os arquivos com as linhas, no armazenamento em nuvem.

A diferença entre tabela managed e external é **quem cuida dos arquivos**.

- **Managed** (gerenciada): o Unity Catalog decide onde os arquivos ficam e cuida do ciclo de vida deles (criar, otimizar, apagar). Você só pensa na tabela.
- **External** (externa): você aponta um caminho (`LOCATION`) no armazenamento da empresa. O UC governa o acesso, mas os arquivos são "seus".

| | **Managed** | **External** |
|---|---|---|
| Onde ficam os dados | No armazenamento gerenciado do UC (definido no metastore, catálogo ou schema) | No `LOCATION` que você informa |
| `DROP TABLE` | Apaga metadados **e** dados (recuperável por 7 dias com `UNDROP`) | Apaga só os metadados; os arquivos **ficam** |
| Recursos automáticos | Predictive optimization e outros ganhos de desempenho | Menos automação |
| Formatos | Delta (ou Iceberg) | Delta, CSV, JSON, Parquet e outros |

(Iceberg é outro formato aberto de tabela, parecido com o Delta; Parquet é o formato de arquivo colunar que o Delta usa por baixo.)

A recomendação atual é **usar managed por padrão**. External faz sentido quando outros sistemas, fora do Databricks, precisam ler ou escrever os mesmos arquivos naquele caminho, ou quando os dados já existem num lugar que não pode mudar.

```sql
-- managed: sem LOCATION, o UC escolhe onde guardar
CREATE TABLE IF NOT EXISTS main.default.gerenciada (id INT, nome STRING);

-- external: com LOCATION, você diz onde os arquivos ficam
CREATE TABLE IF NOT EXISTS main.default.externa (id INT, nome STRING)
LOCATION 's3://empresa-datalake/externo/tabela_externa';

DESCRIBE EXTENDED main.default.externa
```

O que cada parte faz:

- `(id INT, nome STRING)`: a lista de colunas, cada uma com seu tipo (`INT` é número inteiro, `STRING` é texto). As duas tabelas nascem vazias.
- `IF NOT EXISTS`: só cria se ainda não existir, para a célula poder rodar de novo sem erro.
- `LOCATION 's3://...'`: o endereço de uma pasta no **S3**, o armazenamento de arquivos da AWS. `s3://` é o "prefixo" que indica isso, como `https://` indica um site.
- `DESCRIBE EXTENDED`: mostra as colunas e, embaixo, um bloco "Detailed Table Information" com os detalhes da tabela.

No resultado, procure as linhas `Type` (aqui, `EXTERNAL`) e `Location` (o caminho `s3://` que você informou). A linha `Owner` mostra o dono da tabela: `igor@estudo.dev`, o usuário que você usa neste simulador (ele é apresentado na próxima lição). Se trocar por `main.default.gerenciada`, verá `MANAGED`.

O comportamento do `DROP` é o que a prova mais cobra. Veja a rede de segurança das tabelas managed:

```sql
DROP TABLE main.default.gerenciada;     -- apaga a tabela managed
UNDROP TABLE main.default.gerenciada;   -- e a traz de volta (vale por 7 dias)
SHOW TABLES IN main.default             -- lista as tabelas do schema
```

O `SHOW TABLES` mostra uma linha por tabela, com as colunas `database` (o schema), `tableName` (o nome) e `isTemporary` (se é temporária). A `gerenciada` aparece na lista: o `UNDROP` a recuperou. Numa tabela external, o `DROP` nunca apaga os arquivos: eles continuam no caminho original, e dá para recriar a tabela apontando para o mesmo `LOCATION`.

## Como o Databricks acessa o armazenamento da empresa

Os arquivos da empresa ficam num serviço de armazenamento da nuvem: **S3** (AWS), **ADLS** (Azure Data Lake Storage) ou **GCS** (Google Cloud Storage). O Databricks precisa de permissão para ler e escrever ali. Isso é configurado em duas camadas:

- **Storage credential** (credencial de armazenamento): uma identidade da nuvem com acesso ao armazenamento, como uma *IAM role* na AWS ou uma *managed identity* no Azure. Pense num crachá que a nuvem reconhece. Fica guardada no UC; ninguém vê a senha ou chave.
- **External location** (local externo): a combinação de **um caminho** + **uma storage credential**. É sobre ela que se concedem privilégios:
  - `READ FILES`: ler arquivos naquele caminho;
  - `WRITE FILES`: gravar arquivos ali;
  - `CREATE EXTERNAL TABLE`: criar tabelas external apontando para lá.

Assim, um usuário pode criar uma tabela external em `s3://empresa-datalake/vendas/` só se tiver privilégio naquela external location, sem nunca ter acesso direto às credenciais da nuvem.

## Volumes: governança para arquivos

Tabelas governam dados tabulares (em linhas e colunas). E os arquivos que não são tabela, como CSVs brutos, imagens, PDFs ou modelos? Para eles existem os **volumes** (você usa o volume `raw` desde o módulo 2):

- **Managed volume**: `CREATE VOLUME main.default.raw`. O UC escolhe onde guardar.
- **External volume**: `CREATE EXTERNAL VOLUME nome LOCATION 'caminho'`, apontando para um caminho que já existe no armazenamento.
- Privilégios: `READ VOLUME` (ler os arquivos) e `WRITE VOLUME` (gravar arquivos).
- Caminho para usar no código: `/Volumes/catalogo/schema/volume/...`, por exemplo `/Volumes/main/default/raw/clientes/clientes.csv`.

```sql
CREATE VOLUME IF NOT EXISTS main.default.landing;   -- cria um volume managed chamado landing
SHOW VOLUMES IN main.default                        -- lista os volumes do schema
```

O resultado lista os volumes do schema `main.default`, um por linha: o `landing` que você acabou de criar e o `raw` que já existia.

## Na vida real

Um incidente clássico: alguém roda `DROP TABLE` numa tabela external pensando que apagaria os dados, mas os arquivos continuam lá ocupando espaço; ou, pior, roda `DROP` numa managed achando que os arquivos ficariam. Saber a diferença, e que `UNDROP` salva managed por 7 dias, evita sustos.

> **Pegadinha de prova:** `DROP` em managed apaga os dados (com `UNDROP` por 7 dias); em external apaga só os metadados. External location = caminho + storage credential. Volumes governam arquivos não tabulares.

# @lesson id=d7-privilegios domain=7 title="GRANT, REVOKE, herança e DENY"

Controle de acesso responde à pergunta "quem pode fazer o quê, em qual objeto?". No Unity Catalog, isso é feito com comandos SQL simples. O que exige atenção é a **herança** e a necessidade de "abrir as portas" em cada nível.

## O modelo: tudo fechado por padrão

No Unity Catalog, um usuário **não pode nada** até receber permissão. Você concede privilégios com `GRANT` (conceder) e retira com `REVOKE` (revogar). Privilégios são dados preferencialmente a **grupos** (como `analistas`), não a pessoas: quando alguém entra no time, basta colocá-lo no grupo.

## As três portas

Para ler uma tabela, o usuário precisa passar por três níveis, como entrar num prédio, num andar e numa sala:

1. **`USE CATALOG`** no catálogo (entrar no prédio);
2. **`USE SCHEMA`** no schema (chegar ao andar);
3. **`SELECT`** na tabela (abrir a sala).

Ter `SELECT` na tabela **sem** `USE CATALOG` e `USE SCHEMA` não adianta: a pessoa tem a chave da sala, mas não entra no prédio.

Todo `GRANT` segue o mesmo molde: `GRANT <privilégio> ON <tipo do objeto> <nome do objeto> TO <quem recebe>`.

```sql
GRANT USE CATALOG ON CATALOG main TO analistas;                    -- porta do prédio
GRANT USE SCHEMA ON SCHEMA main.default TO analistas;              -- porta do andar
GRANT SELECT ON TABLE main.default.clientes_bronze TO analistas;   -- porta da sala
SHOW GRANTS ON TABLE main.default.clientes_bronze                  -- quem recebeu o quê nesta tabela
```

(Se a tabela não existir, rode antes a lição "CTAS e COPY INTO", que cria `main.default.clientes_bronze`.)

O `SHOW GRANTS` lista os privilégios concedidos naquela tabela, um por linha: quem recebeu (`analistas`), qual privilégio (`SELECT`), o tipo do objeto (tabela) e o nome dele. Os `USE` não aparecem ali porque foram concedidos no catálogo e no schema, não na tabela.

### Testando como outra pessoa

`lab.como` é um utilitário **deste simulador** (não existe no Databricks real) que troca o usuário atual; o seletor de usuário do notebook faz o mesmo. Você normalmente é o **Igor**, que é administrador (grupo `admins`). A **Ana** é do grupo `analistas`:

```python
lab.como("ana")      # passa a agir como a Ana
try:
    display(spark.table("main.default.clientes_bronze").limit(3))   # tenta ler 3 linhas
finally:
    lab.como("igor") # volta a ser o Igor, aconteça o que acontecer
```

O que cada parte faz:

- `try:` ("tente") abre um bloco de código; as linhas recuadas (com espaços no começo) pertencem a ele.
- `finally:` ("por fim") abre um bloco que roda **sempre** depois do `try`, mesmo se o `try` der erro. Aqui ele garante que você volte a ser o Igor, para não continuar o resto do curso como Ana sem perceber.

O que você vai ver: a mensagem "Agora executando como ana@estudo.dev (grupos: analistas)", as 3 primeiras linhas da tabela (a Ana tem as três portas abertas) e, por fim, a mensagem de volta para o Igor. Além das colunas de cliente, a tabela traz `ingerido_em`, `arquivo_origem` e uma coluna com detalhes do arquivo lido: são as colunas de auditoria criadas na lição de CTAS.

E para retirar o acesso (repare que o `REVOKE` usa `FROM` em vez de `TO`):

```sql
REVOKE SELECT ON TABLE main.default.clientes_bronze FROM analistas
```

O resultado é só "OK". Se você rodar de novo o bloco da Ana, a leitura passa a ser negada com um erro de permissão (`INSUFFICIENT_PERMISSIONS`, privilégios insuficientes). O erro aparece na tela, mas o `finally` roda mesmo assim e você volta a ser o Igor.

## Herança: conceder em cima vale para baixo

Privilégios **descem** pela hierarquia: catálogo → schema → objeto. `GRANT SELECT ON SCHEMA main.default TO analistas` dá `SELECT` em **todas** as tabelas do schema, **inclusive as que forem criadas depois**. No catálogo, vale para todos os schemas.

Isso é poderoso e perigoso. Bom para "o time de BI pode ler tudo da gold". Perigoso se alguém conceder `SELECT` no catálogo inteiro e, meses depois, uma tabela de salários for criada ali.

## Privilégios que você precisa conhecer

| Privilégio | Permite |
|---|---|
| `USE CATALOG` / `USE SCHEMA` | Acessar o que está dentro (pré-requisito) |
| `SELECT` | Ler tabelas e views |
| `MODIFY` | Inserir, alterar e apagar dados |
| `CREATE TABLE` / `CREATE SCHEMA` | Criar objetos |
| `READ VOLUME` / `WRITE VOLUME` | Ler e escrever arquivos em volumes |
| `EXECUTE` | Usar funções |
| `BROWSE` | Ver que o objeto existe (metadados), sem ler os dados |
| `MANAGE` | Gerenciar permissões do objeto sem ser dono |
| `ALL PRIVILEGES` | Todos os acima |

O **owner** (dono) do objeto, normalmente quem o criou, tem todos os privilégios e pode conceder a outros. Em produção, o dono costuma ser um grupo ou um **service principal** (uma identidade de máquina, usada por jobs e automações, como visto no módulo 5), não uma pessoa.

## E o DENY?

Quem vem de outros bancos de dados, como o SQL Server da Microsoft ou o antigo Hive, pode procurar um comando de "negar explicitamente". **O Unity Catalog não tem DENY.** Como tudo é negado por padrão, não há o que negar: você simplesmente não concede, ou revoga. O DENY existia só nas *table ACLs* (listas de controle de acesso de tabelas) legadas do **Hive metastore**, o catálogo antigo de antes do Unity Catalog.

Veja o que acontece (o erro aqui é **de propósito**):

```sql
DENY SELECT ON TABLE main.default.clientes_bronze TO analistas
```

Você verá um erro `UC_COMMAND_NOT_SUPPORTED`, dizendo que o comando DENY não é suportado no Unity Catalog.

Para esconder **parte** de uma tabela (algumas linhas ou colunas) de quem tem acesso a ela, a ferramenta certa é a da próxima lição.

## Na vida real

Pedidos como "dá acesso para a Ana na tabela X" chegam toda semana. A resposta madura é conceder ao **grupo** dela (e não a ela), conferir as três portas e evitar `SELECT` no catálogo inteiro, que abre também as tabelas que ainda vão ser criadas. Quando alguém sai do time, basta tirá-lo do grupo.

> **Pegadinha de prova:** ler uma tabela exige `USE CATALOG` + `USE SCHEMA` + `SELECT`. `SELECT` concedido no catálogo vale para todas as tabelas, atuais e futuras. Não existe DENY no Unity Catalog.

# @lesson id=d7-rls domain=7 title="Row filters, column masks e views dinâmicas"

Com `GRANT`, a decisão é tudo ou nada: ou a pessoa lê a tabela inteira, ou não lê. Mas o mundo real pede mais nuance: "o gerente de São Paulo vê só os clientes de SP" e "o analista vê a tabela, mas o e-mail aparece mascarado". Para isso existem **row filters** (filtros de linha) e **column masks** (máscaras de coluna).

## Como funcionam

Os dois usam **funções SQL** que você cria com `CREATE FUNCTION` (como a `com_imposto` da lição sobre a camada gold). O Databricks aplica essas funções **automaticamente** em toda consulta à tabela, seja de quem for, por qualquer ferramenta:

- **Row filter**: uma função que recebe valores de colunas e devolve `TRUE` (verdadeiro: a linha aparece) ou `FALSE` (falso: a linha some) para quem está consultando. Um valor que só pode ser verdadeiro ou falso é do tipo `BOOLEAN`.
- **Column mask**: uma função que recebe o valor da coluna e devolve o valor real ou uma versão mascarada.

Dentro dessas funções, `is_account_group_member('grupo')` pergunta "quem está consultando pertence a este grupo?" e devolve `TRUE` ou `FALSE`. É isso que permite respostas diferentes para pessoas diferentes.

## Um exemplo completo, passo a passo

Objetivo: administradores veem tudo; os demais veem só clientes de SP e com o e-mail mascarado.

### Passo 1: a tabela

Primeiro, uma cópia da tabela de clientes, lida do CSV no volume `raw` com `read_files` (módulo 2):

```sql
CREATE OR REPLACE TABLE main.default.clientes_rls AS
SELECT * FROM read_files('/Volumes/main/default/raw/clientes/clientes.csv', format => 'csv', header => true);

SELECT * FROM main.default.clientes_rls LIMIT 3
```

`format => 'csv'` diz o formato do arquivo e `header => true` avisa que a primeira linha do CSV tem os nomes das colunas. Você verá 3 clientes, com colunas como `nome`, `email` e `uf` (a sigla do estado). São essas duas últimas que vamos proteger.

### Passo 2: a função de filtro de linha

```sql
CREATE OR REPLACE FUNCTION main.default.filtro_uf(uf STRING) RETURNS BOOLEAN
RETURN is_account_group_member('admins') OR uf = 'SP';

SELECT main.default.filtro_uf('RJ') AS rj, main.default.filtro_uf('SP') AS sp
```

O que cada parte faz:

- `filtro_uf(uf STRING)`: a função recebe um valor de texto, que ela chama de `uf`.
- `RETURNS BOOLEAN`: ela devolve verdadeiro ou falso.
- `RETURN ... OR ...`: devolve verdadeiro se **pelo menos uma** das condições for verdadeira: a pessoa é do grupo `admins` **ou** a UF é `'SP'`.

O `SELECT` testa a função. Como você (Igor) é admin, as duas colunas dão verdadeiro: admin passa sempre. Neste simulador, verdadeiro aparece como `1` (e falso como `0`); no Databricks aparece `true` e `false`. Para a Ana, `'RJ'` daria falso e `'SP'`, verdadeiro.

### Passo 3: ligar o filtro à tabela

```sql
ALTER TABLE main.default.clientes_rls SET ROW FILTER main.default.filtro_uf ON (uf)
```

Repare no `ON (uf)`: ele diz qual coluna da tabela é passada para a função de filtro, linha a linha. A partir daqui, toda consulta à tabela passa pelo filtro.

### Passo 4: a peça da máscara, sozinha

A máscara vai trocar `bruno.1@exemplo.com` por `***@exemplo.com`. Veja primeiro as duas funções de texto que fazem isso:

```sql
SELECT split('bruno.1@exemplo.com', '@')                          AS pedacos,
       split('bruno.1@exemplo.com', '@')[1]                       AS dominio,
       concat('***@', split('bruno.1@exemplo.com', '@')[1])       AS mascarado
```

- `split(texto, '@')`: quebra o texto onde houver `@` e devolve um **array** (lista): `[bruno.1, exemplo.com]`.
- `[1]`: pega um item do array pela posição. A contagem começa em **0**: `[0]` é `bruno.1` e `[1]` é `exemplo.com`.
- `concat('***@', ...)`: junta textos, um depois do outro.

Resultado: uma linha com `pedacos` = `[bruno.1, exemplo.com]`, `dominio` = `exemplo.com` e `mascarado` = `***@exemplo.com`.

### Passo 5: a função de máscara e as permissões

```sql
-- Máscara de coluna: admins veem o e-mail; os demais, só o domínio
CREATE OR REPLACE FUNCTION main.default.mascara_email(email STRING) RETURNS STRING
RETURN CASE WHEN is_account_group_member('admins') THEN email
            ELSE concat('***@', split(email, '@')[1]) END;

-- liga a máscara à coluna email
ALTER TABLE main.default.clientes_rls ALTER COLUMN email SET MASK main.default.mascara_email;

-- Acesso à tabela para o grupo de analistas
GRANT SELECT ON TABLE main.default.clientes_rls TO analistas;
GRANT USE SCHEMA ON SCHEMA main.default TO analistas
```

O que cada parte faz:

- `CASE WHEN condição THEN valor1 ELSE valor2 END`: o "se/senão" do SQL. Se a pessoa é admin, devolve o `email` original; senão, devolve a versão mascarada do passo 4.
- `ALTER COLUMN email SET MASK ...`: liga a função à coluna `email`. Diferente do filtro, não precisa de `ON`: a própria coluna é passada para a função.
- Os dois `GRANT`: dão aos analistas o `SELECT` na tabela nova. O `USE CATALOG` e o `USE SCHEMA` já foram concedidos na lição anterior (o `REVOKE` de lá só tirou o `SELECT` de outra tabela). O `USE SCHEMA` está repetido aqui só como lembrete de que as portas de cima também precisam estar abertas; repetir um `GRANT` não dá erro.

Cada comando responde só "OK".

### Passo 6: comparando o que cada pessoa vê

Este bloco usa um **laço** `for`: ele repete as linhas recuadas abaixo dele uma vez para cada item da lista `["igor", "ana"]`. Na primeira volta, a variável `usuario` vale `"igor"`; na segunda, `"ana"`.

```python
for usuario in ["igor", "ana"]:          # repete para cada nome da lista
    lab.como(usuario)                    # troca o usuário atual
    print(usuario, "vê", spark.table("main.default.clientes_rls").count(), "linhas")   # quantas linhas aparecem
    display(spark.table("main.default.clientes_rls").select("nome", "email", "uf").limit(3))   # 3 exemplos
lab.como("igor")                         # fora do laço: volta a ser o Igor
```

O `print` com vírgulas escreve os itens lado a lado, separados por espaço, por exemplo "igor vê 40 linhas".

O que você vai ver: a cada troca, a mensagem "Agora executando como ..."; depois, o Igor (admin) vê todas as linhas (40 no simulador) e os e-mails completos. A Ana (analista) vê só as linhas de SP (8 no simulador), com `***@exemplo.com`. A tabela é **a mesma**; a proteção está nela e vale em qualquer lugar: notebook, SQL Warehouse, Power BI (ferramenta de relatórios da Microsoft).

## Views dinâmicas: a alternativa

Antes dos row filters, a forma de fazer isso era uma **view dinâmica**: uma view (consulta salva com nome, vista no módulo 3) cujo resultado depende de quem consulta:

```sql
CREATE OR REPLACE VIEW main.default.v_clientes_seguro AS
SELECT nome, uf,
       CASE WHEN is_account_group_member('admins') THEN email ELSE 'REDACTED' END AS email   -- e-mail só para admins
FROM main.default.clientes_rls
WHERE is_account_group_member('admins') OR uf = 'SP'                                          -- linhas: admins tudo, demais só SP
```

A mesma lógica dos passos anteriores, só que escrita dentro da view: o `CASE WHEN` troca o e-mail por `'REDACTED'` ("censurado", termo comum em inglês) para quem não é admin, e o `WHERE` filtra as linhas. O resultado do comando é só "OK"; quem consultar a view verá o resultado conforme o seu grupo.

Funciona, mas com uma desvantagem: a proteção está **na view**, não na tabela. Quem tiver acesso direto à tabela de baixo contorna a regra. Por isso você dá acesso só à view. Com row filters e masks, a proteção acompanha a própria tabela.

## Funções de identidade

| Função | Retorna |
|---|---|
| `current_user()` | O e-mail de quem está consultando |
| `is_account_group_member('g')` | Se a pessoa está no grupo `g` da **conta** (recomendado) |
| `is_member('g')` | Se está no grupo `g` do **workspace** (legado) |

Lembrando: a **conta** é o nível acima dos workspaces. Grupos da conta valem em todos os workspaces da empresa; grupos do workspace são antigos e valem só naquele workspace.

## Na vida real

Dados pessoais (CPF, e-mail, telefone) são protegidos pela **LGPD**, e expor isso a quem não precisa é infração. Mascarar colunas sensíveis para a maioria dos usuários é uma das primeiras tarefas de governança em qualquer empresa que adota o Unity Catalog.

> **Pegadinha de prova:** row filter devolve BOOLEAN; column mask devolve o valor (real ou mascarado). Ambos são funções SQL aplicadas com `ALTER TABLE`. Prefira `is_account_group_member` a `is_member`. View dinâmica protege só quem acessa pela view.

# @lesson id=d7-abac domain=7 title="ABAC: tags governadas e políticas"

A lição anterior protegeu **uma** coluna de **uma** tabela. Agora imagine uma empresa com 3.000 tabelas e e-mails espalhados por 200 delas. Aplicar máscara uma a uma não escala, e basta esquecer uma tabela nova para vazar dados. O **ABAC** resolve isso.

## A ideia: proteger por característica, não por nome

**ABAC** significa *Attribute-Based Access Control*, controle de acesso baseado em atributos. Em vez de dizer "mascare a coluna `email` da tabela `clientes`", você diz:

> "Mascare **toda coluna marcada como e-mail pessoal**, em qualquer tabela deste schema, para todos, exceto administradores."

Funciona em duas etapas:

1. **Classificar**: marcar colunas e tabelas com **tags governadas** (etiquetas controladas). Uma tag é um par **chave = valor**, como `pii = email`. **PII** (*Personally Identifiable Information*) quer dizer "informação que identifica uma pessoa": nome, CPF, e-mail, telefone. Só quem tem permissão pode aplicar tags governadas, e os valores possíveis são definidos com antecedência.
2. **Proteger**: criar uma **política** no catálogo ou schema que diz o que fazer com tudo o que tiver aquela tag.

Para marcar a coluna `email` com a tag `pii`, de valor `email`:

```sql
ALTER TABLE main.default.clientes_rls ALTER COLUMN email SET TAGS ('pii' = 'email');
SHOW TABLES IN main.default
```

O `ALTER TABLE` grava a etiqueta na coluna. O `SHOW TABLES` só confirma que a tabela `clientes_rls` continua no schema; ele **não** mostra as tags. No Databricks real, você vê as tags da coluna no **Catalog Explorer** (a tela que navega pelo catálogo).

A política (sintaxe para referência, não roda no simulador):

```sql norun
CREATE POLICY mascarar_pii                       -- nome da política
ON SCHEMA main.default                           -- onde ela vale
COMMENT 'Mascara e-mails para quem não é admin'  -- descrição
COLUMN MASK main.default.mascara_email           -- qual função de máscara aplicar
TO `account users` EXCEPT admins                 -- para quem: todos os usuários da conta, menos admins
FOR TABLES                                       -- vale para tabelas
MATCH COLUMNS has_tag_value('pii', 'email') AS col  -- encontra colunas com a tag pii = email e as chama de col
ON COLUMN col;                                   -- aplica a máscara nessas colunas
```

Detalhes da sintaxe:

- `` `account users` ``: as crases envolvem nomes que têm espaço. `account users` é o grupo que inclui todos os usuários da conta.
- `has_tag_value('pii', 'email')`: verdadeiro para as colunas cuja tag `pii` tenha o valor `email`.
- `AS col` dá um apelido às colunas encontradas, e `ON COLUMN col` usa esse apelido para dizer onde a máscara entra.

Lendo tudo junto: no schema `main.default`, aplique a máscara `mascara_email` para todos os usuários da conta, exceto `admins`, em toda coluna cuja tag `pii` tenha valor `email`.

## Por que isso é melhor

- **Escala**: uma política protege centenas de tabelas.
- **Proteção automática para o futuro**: uma tabela nova, com a coluna marcada, já nasce protegida. Ninguém precisa lembrar.
- **Herança**: políticas definidas no catálogo valem para todos os schemas e tabelas abaixo.
- **Separação de papéis**: o time de governança define as políticas; os engenheiros só precisam marcar as colunas corretamente. A classificação pode até ser sugerida automaticamente pelo Databricks.

## O resto da governança no Unity Catalog

Para fechar o curso, os outros pilares que aparecem na prova:

- **Lineage (linhagem)**: o UC registra automaticamente de onde cada tabela e **cada coluna** veio, como uma árvore genealógica dos dados. Se uma coluna da gold estiver errada, você segue a linhagem até a origem. Se for mudar uma tabela da bronze, vê tudo o que será afetado.
- **Audit logs** (registros de auditoria): todo acesso fica registrado em `system.access.audit`. "Quem consultou a tabela de salários este mês?" tem resposta.
- **Delta Sharing**: compartilhar dados com **outras organizações** (um parceiro, um fornecedor) sem copiá-los. Ele usa um **protocolo aberto**, ou seja, regras de comunicação públicas que qualquer ferramenta pode implementar. Por isso o parceiro lê os dados direto, mesmo sem usar Databricks, e você revoga o acesso quando quiser.

## Na vida real

Empresas grandes estão migrando de proteções tabela a tabela para ABAC, porque é a única forma de manter a conformidade com a LGPD em escala. Entender tags governadas e políticas é um diferencial em vagas de engenharia de dados em bancos, varejo e saúde.

> **Pegadinha de prova:** ABAC usa **tags governadas** + **políticas** no catálogo ou schema. Tabelas novas com a tag ficam protegidas automaticamente. Lineage é automática, por tabela e por coluna. Delta Sharing compartilha sem copiar.
