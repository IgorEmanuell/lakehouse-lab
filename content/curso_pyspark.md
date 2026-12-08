# @module n=1 title="Fundamentos: como o Spark pensa" goal="Driver, executores e partições, avaliação preguiçosa, DataFrames, schemas e expressões de coluna."

PySpark é o jeito de usar o Apache Spark escrevendo **Python**. O Spark é o motor que o Databricks usa para processar dados em paralelo, de alguns megabytes até petabytes (milhões de gigabytes). Este curso vai do primeiro **DataFrame** (uma tabela que o Spark manipula) até streaming (dados que chegam sem parar), desempenho e testes, sempre explicando **o que o Spark faz por dentro**: é isso que diferencia quem escreve PySpark que funciona de quem escreve PySpark que escala.

Você não precisa saber programar. As duas primeiras lições ensinam o Python mínimo que o curso usa. Se você já conhece Python, pule direto para "Como o Spark funciona".

Como estudar aqui:

- Cada bloco de código é uma **célula**: um pedaço de código que você roda com o botão "Rodar". Um conjunto de células é um **notebook**, o "caderno" onde se programa no Databricks.
- As células de uma mesma lição compartilham **variáveis** (nomes que guardam valores, explicados logo a seguir). Por isso, rode na ordem, de cima para baixo.
- Os exemplos usam as tabelas da padaria em `samples.padaria` (por exemplo, `samples.padaria.vendas`) e arquivos guardados na pasta `/Volumes/main/default/raw`. Os dois formatos são explicados quando aparecem pela primeira vez.

# @lesson id=py-1-0 mod=1 title="Python mínimo (parte 1): valores, variáveis, listas e dicionários"

PySpark é escrito em Python. Antes de falar de Spark, você precisa de umas poucas peças da linguagem. Esta lição e a próxima ensinam **só** o que o curso usa.

## Comentários e `print`

```python
# Esta linha é um comentário: o Python ignora tudo o que vem depois do #
print("Olá, padaria!")
print(2 + 3)
```

O que cada parte faz:

- `#` começa um **comentário**: uma anotação para humanos. O Python não executa.
- `print(...)` mostra na tela o que estiver dentro dos parênteses.
- `"Olá, padaria!"` é um texto. `2 + 3` é uma conta.

Você verá duas linhas: `Olá, padaria!` e `5`. O Python executa as linhas **de cima para baixo**, uma por vez.

## Textos (strings) e números

- Um **texto**, em programação, se chama **string**. Ele vai entre aspas: `"pix"` ou `'pix'` (aspas duplas ou simples, tanto faz).
- Números vão sem aspas. Há dois tipos principais: **inteiros** (`3`, `400`), chamados `int`, e **decimais** (`9.5`), chamados `float`. Atenção: o decimal usa **ponto**, não vírgula.
- `"5"` (com aspas) é um texto, e não o número 5. Não dá para fazer conta com ele.

Operações com números: `+` (soma), `-` (subtração), `*` (multiplicação) e `/` (divisão).

## Variáveis: dar nome a um valor

Uma **variável** é um nome que guarda um valor, como uma etiqueta colada numa caixa. Você cria com `=`:

```python
preco = 9.5                  # guarda 9.5 no nome preco
quantidade = 3
total = preco * quantidade   # usa os valores guardados
produto = "Croissant"
print(total)
print(produto, total)        # vários valores separados por vírgula
```

Você verá `28.5` e, na linha seguinte, `Croissant 28.5`. Quando o `print` recebe vários valores separados por vírgula, ele mostra todos na mesma linha, com um espaço entre eles.

O `=` em Python **não** é "igual" da matemática: é "guarde o valor da direita no nome da esquerda". Para **perguntar** se duas coisas são iguais, usa-se `==` (dois sinais).

## Comparações, `True`, `False` e `None`

```python
print(10 > 3)              # maior que
print(10 == 3)             # é igual?
print("pix" != "cartao")   # é diferente?
```

O resultado de uma comparação é `True` (verdadeiro) ou `False` (falso). As comparações são: `>`, `<`, `>=` (maior ou igual), `<=`, `==` (igual) e `!=` (diferente). Você verá `True`, `False` e `True`.

`None` é o valor especial que significa "nada", "sem valor". Quando um dado do Python vai para o Spark, `None` vira **`NULL`**, que é o "valor ausente" das tabelas.

## Listas: vários valores em ordem

Uma **lista** guarda vários valores em sequência, entre colchetes `[ ]` e separados por vírgula:

```python
produtos = ["Baguete", "Croissant", "Café", "Kombucha"]
print(produtos[0])     # o primeiro item
print(produtos[1])     # o segundo item
print(produtos[:2])    # uma fatia: do início até antes da posição 2
print(len(produtos))   # len conta quantos itens há
```

Você verá `Baguete`, `Croissant`, `['Baguete', 'Croissant']` e `4`.

- O número entre colchetes depois da lista é a **posição** (o índice). **A contagem começa em 0**: `[0]` é o primeiro, `[1]` o segundo.
- `[:2]` é uma **fatia**: pega os itens das posições 0 e 1. `[:3]` pegaria os três primeiros.
- Ao mostrar uma lista, o Python usa aspas simples nos textos (`'Baguete'`), mesmo que você tenha digitado aspas duplas. É só o jeito de exibir: o valor é o mesmo.

## Tuplas: um grupo fixo de valores

Uma **tupla** é parecida com uma lista, mas usa parênteses `( )` e não pode ser alterada depois de criada. No curso, tuplas representam **linhas de uma tabela**:

```python
cliente = (1, "Ana", 30.5)                      # uma linha: id, nome, saldo
print(cliente[1])
linhas = [(1, "Ana", 30.5), (2, "Bruno", None)] # uma lista de linhas
print(linhas[1])
```

Você verá `Ana` (posição 1 da tupla) e `(2, 'Bruno', None)` (a segunda linha da lista).

## Dicionários: pares chave e valor

Um **dicionário** guarda pares "chave: valor" entre chaves `{ }`, como uma agenda em que você procura pelo nome e acha o telefone:

```python
precos = {"Baguete": 8.0, "Croissant": 9.5}
print(precos["Croissant"])    # procura pela chave
precos["Café"] = 39.9         # acrescenta um par novo
print(precos)
```

Você verá `9.5` e depois `{'Baguete': 8.0, 'Croissant': 9.5, 'Café': 39.9}`. Repare: na lista, você busca pela **posição** (`[0]`); no dicionário, pela **chave** (`["Croissant"]`).

## Na vida real

- O Python diferencia maiúsculas de minúsculas nos nomes: `preco` e `Preco` são variáveis diferentes.
- Se você usar uma variável que ainda não existe (por exemplo, porque pulou uma célula), aparece um erro como `NameError: name 'preco' is not defined`. A última linha da mensagem de erro é a que mais ajuda.

> **Pegadinha:** a primeira posição de uma lista é `[0]`, não `[1]`. E `=` guarda um valor, enquanto `==` compara dois valores. Confundir os dois é o erro mais comum de quem começa.

# @lesson id=py-1-0b mod=1 title="Python mínimo (parte 2): funções, métodos, import e f-strings"

## Funções: pedir para algo ser feito

Uma **função** é um comando com nome que recebe valores, faz um trabalho e pode devolver um resultado. Você já usou duas: `print` e `len`. Para **chamar** (usar) uma função, escreva o nome e, entre parênteses, os valores que ela recebe, separados por vírgula. Esses valores se chamam **argumentos** (ou parâmetros).

```python
print(round(2.567, 1))     # round arredonda: 2.567 com 1 casa decimal
print(type(9.5))           # type diz o tipo de um valor
print(type("pix"))
```

Você verá `2.6`, `<class 'float'>` e `<class 'str'>`. Em Python, **classe** (*class*) é o nome técnico de um tipo de valor; `str` é o nome que o Python dá às strings. Qualquer valor (um número, um texto, uma lista, uma tabela do Spark) é chamado de **objeto**, e a classe diz que tipo de objeto ele é.

Repare em `print(round(2.567, 1))`: há uma função dentro da outra. **Leia de dentro para fora**: primeiro o `round` calcula `2.6`, depois o `print` mostra o resultado.

## Argumentos nomeados

Alguns argumentos podem ser passados **pelo nome**, no formato `nome=valor`. Isso deixa claro o que cada valor significa:

```python
print("pix", "cartao", "dinheiro", sep=" | ")   # sep: o que vai entre os valores
```

Você verá `pix | cartao | dinheiro`. No PySpark isso aparece o tempo todo, por exemplo em `header=True` ou `truncate=False`.

## Métodos: o ponto

Muitos valores trazem funções "acopladas" a eles, chamadas **métodos**. Você chama um método com um **ponto** entre o valor e o nome do método:

```python
nome = "  croissant  "
print(nome.upper())               # upper: tudo em maiúsculas
print(nome.strip())               # strip: tira espaços das pontas
print(nome.strip().upper())       # encadeado: primeiro strip, depois upper
```

Você verá `  CROISSANT  ` (ainda com espaços), `croissant` e `CROISSANT`.

- `valor.metodo()` significa "aplique este método a este valor".
- Os parênteses vazios `()` significam "chame o método sem argumentos". Eles são obrigatórios: sem eles, o método não é executado.
- **Encadear** (`.strip().upper()`) aplica um método ao resultado do anterior, da esquerda para a direita.

O ponto também serve para pegar uma **informação** guardada num valor, sem parênteses. Essa informação se chama **atributo**. Regra prática: com parênteses é uma ação (método); sem parênteses é uma informação (atributo). Você verá os dois no PySpark: `df.columns` (atributo: a lista de colunas) e `df.count()` (método: conta as linhas).

### Quebrar uma cadeia em várias linhas

Quando a cadeia de métodos fica longa, ponha tudo entre parênteses e escreva um método por linha. O Python entende que é uma coisa só:

```python
limpo = (nome
         .strip()
         .upper())
print(limpo)
```

Você verá `CROISSANT`. Esse estilo é o padrão do PySpark e aparece no curso inteiro.

## Criar suas próprias funções: `def`

```python
def com_desconto(valor, percentual):
    return valor * (1 - percentual / 100)

print(com_desconto(100, 10))
print(com_desconto(50, 20))
```

O que cada parte faz:

- `def` cria uma função. Depois vêm o nome (`com_desconto`), os parâmetros entre parênteses e **dois-pontos**.
- As linhas de dentro da função ficam com **recuo** (4 espaços). Em Python, o recuo não é enfeite: é ele que diz o que pertence à função.
- `return` devolve o resultado para quem chamou.

Você verá `90.0` e `40.0`. O `.0` aparece porque a divisão `/` sempre dá um número decimal (`float`), mesmo entre inteiros.

## Decisões e repetições: `if` e `for`

```python
for p in ["Baguete", "Café"]:      # repete o bloco para cada item da lista
    if p == "Café":                # se a condição for verdadeira...
        print(p, "é bebida")
    else:                          # ...senão
        print(p, "é comida")
```

Você verá `Baguete é comida` e `Café é bebida`. O `for` é um **loop** (laço): repete o bloco recuado uma vez para cada item, guardando o item da vez em `p`. O `if` executa o bloco só quando a condição é verdadeira; o `else` cobre o caso contrário.

Como no `def`, as linhas `for`, `if` e `else` terminam em dois-pontos, e o que pertence a cada uma vem recuado. O `print` está recuado duas vezes (8 espaços) porque está dentro do `if`, que por sua vez está dentro do `for`.

## `import`: trazer ferramentas prontas

O Python vem com poucas funções "soltas". O resto está em **módulos** (pacotes de funções) que você precisa **importar**:

```python
import math                  # traz o módulo math (matemática) inteiro
print(math.sqrt(16))         # usa: nome_do_modulo.funcao

from math import sqrt        # traz só a função sqrt
print(sqrt(25))

import math as m             # traz o módulo com um apelido curto
print(m.pi)
```

`sqrt` (de *square root*) calcula a raiz quadrada, e `pi` é o número π guardado no módulo. Você verá `4.0`, `5.0` e `3.141592653589793`.

No PySpark, a linha mais comum de todas é:

```python norun
from pyspark.sql import functions as F
```

Leia assim: "do pacote `pyspark.sql`, traga o módulo `functions` e chame-o de `F`". Depois disso, `F.col(...)`, `F.sum(...)` e outras são funções desse módulo. Os pontos em `pyspark.sql` indicam pastas dentro de pastas: o módulo `sql` está dentro do pacote `pyspark`.

## f-strings: montar textos com valores

Uma **f-string** é um texto com `f` antes das aspas. Dentro dela, o que estiver entre `{ }` é calculado e encaixado no texto:

```python
produto = "Croissant"
preco = 9.5
print(f"{produto} custa R$ {preco}")
print(f"3 unidades: R$ {preco * 3:.2f}")
```

Você verá `Croissant custa R$ 9.5` e `3 unidades: R$ 28.50`. O `:.2f` depois da conta significa "mostre com 2 casas decimais".

## `lambda`: uma função de uma linha só

Às vezes você precisa de uma função pequena só para passar a outra função. Em vez de `def`, usa-se `lambda`:

```python
dobro = lambda x: x * 2      # recebe x, devolve x * 2
print(dobro(4))
```

Você verá `8`. `lambda x: x * 2` é o mesmo que um `def` com `return x * 2`. Ela aparece mais adiante no curso, no módulo 5, com colunas que guardam listas (os *arrays*).

## Na vida real

- O recuo errado é um erro frequente: `IndentationError`. Use sempre 4 espaços dentro de `def`, `if` e `for`.
- Não decore tudo agora. Volte a esta lição quando um símbolo parecer estranho: o restante do curso lembra o significado na primeira vez que usa cada coisa.

> **Pegadinha:** `nome.upper` (sem parênteses) não executa nada; só aponta para o método. Para executar, é `nome.upper()`. No PySpark, esquecer os parênteses de `df.count()` mostra algo estranho em vez do número.

# @lesson id=py-1-1 mod=1 title="Como o Spark funciona: driver, executores, partições e avaliação preguiçosa"

## O problema que o Spark resolve

Um computador lê talvez algumas centenas de MB por segundo do disco. Uma tabela de 10 TB (terabytes, ou seja, 10 mil gigabytes) levaria horas só para ser lida. O Spark divide os dados em pedaços (**partições**) e processa os pedaços **ao mesmo tempo**, em várias máquinas. Cem máquinas, cem vezes mais rápido, desde que o trabalho possa ser dividido.

Pense numa padaria com uma encomenda de 10 mil pães: um padeiro sozinho levaria dias; dez padeiros, cada um com sua parte da massa, terminam muito antes. O Spark é o chefe que divide a massa e distribui.

## As peças de um cluster

Um **cluster** é um grupo de computadores que trabalham juntos como se fossem um só. Cada programa em execução dentro deles se chama **processo**. No Spark, os processos têm papéis:

- **Driver**: o processo onde o seu código Python roda. Ele não processa os dados: monta o **plano** (a lista de passos), divide em tarefas e coordena.
- **Executores**: processos nas máquinas de trabalho (os "padeiros"). Cada um recebe tarefas e processa partições.
- **Partição**: um pedaço dos dados. **Uma tarefa processa uma partição.** O número de partições define quanto paralelismo existe.

No Databricks, a variável `spark` já vem pronta em todo notebook. Ela guarda a **SparkSession** (sessão do Spark): o ponto de entrada para tudo, por onde você lê tabelas, roda SQL e cria DataFrames. Com *serverless compute* (computação sem servidor para gerenciar), você nem escolhe máquinas: o Databricks dimensiona o cluster sozinho.

```python
print(spark.version)                                 # atributo: a versão do Spark
df = spark.table("samples.padaria.vendas")           # abre a tabela de vendas como DataFrame
print(type(df))                                      # que tipo de objeto é df?
print("partições:", df.rdd.getNumPartitions())       # em quantos pedaços os dados estão
```

O que cada parte faz:

- `spark.version` é um atributo (sem parênteses): o texto com a versão do Spark.
- `spark.table("samples.padaria.vendas")` é um método que recebe o nome de uma tabela e devolve um **DataFrame**. O resultado fica guardado na variável `df`.
- O nome `samples.padaria.vendas` tem três partes separadas por ponto: **catálogo** (`samples`), **schema** (`padaria`, um grupo de tabelas) e **tabela** (`vendas`). É o endereço completo da tabela no Databricks.
- `df.rdd.getNumPartitions()` pega a representação interna do DataFrame (`rdd`, explicada no quadro abaixo) e pergunta quantas partições ela tem.

Você verá três linhas: a versão (por exemplo `3.5.2`), o tipo do objeto (uma classe cujo nome termina em `DataFrame`; o caminho exato varia entre o simulador e o Databricks) e o número de partições (no simulador, `4`).

> **Spark Connect:** no Databricks atual (serverless e clusters compartilhados), seu notebook só envia pedidos ao Spark, que processa tudo no cluster. Isso se chama **Spark Connect**. Uma **API** (*Application Programming Interface*) é o conjunto de comandos que uma ferramenta oferece para programadores. Com Spark Connect, algumas APIs antigas, como o `sparkContext` e o **RDD** (a estrutura antiga que existe por baixo do DataFrame), não estão disponíveis. Por isso, `df.rdd.getNumPartitions()` funciona no simulador e em clusters clássicos, mas não em serverless. Escreva sempre com a API de DataFrame: os métodos que você verá no curso.

## Transformações e ações

Esse é o conceito mais importante do curso.

- **Transformação**: descreve um novo DataFrame a partir de outro (`select` escolhe colunas, `filter` filtra linhas, `groupBy` agrupa, `join` junta duas tabelas…). **Não processa nada.** Só anota no plano.
- **Ação**: pede um resultado (`count` conta, `show` e `display` mostram, `collect` traz as linhas para o Python, `write` grava…). **Dispara** o processamento de todo o plano até ali.

É como uma receita de bolo: escrever os passos (transformações) não suja nenhuma tigela. Só quando alguém diz "agora faça" (ação) é que a cozinha trabalha.

```python
from pyspark.sql import functions as F                 # o módulo de funções, apelidado F

caras = df.filter(F.col("valor_total") > 100)          # transformação: instantânea
resumo = caras.groupBy("produto").count()              # transformação: instantânea
print("até aqui, nenhum dado foi lido")
resumo.show(5)                                         # ação: agora tudo roda
```

O que cada parte faz (cada peça é detalhada nas próximas lições):

- `F.col("valor_total")` aponta para a coluna `valor_total`. `> 100` transforma isso numa condição: "valor_total maior que 100".
- `df.filter(...)` mantém só as linhas em que a condição é verdadeira. O resultado vai para `caras`.
- `caras.groupBy("produto").count()` agrupa as linhas por produto e conta quantas há em cada grupo.
- `resumo.show(5)` imprime as 5 primeiras linhas do resultado. É a **ação**.

Você verá primeiro a frase `até aqui, nenhum dado foi lido` e só depois uma tabela com duas colunas, `produto` e `count` (quantas vendas acima de 100 cada produto teve), e o aviso `only showing top 5 rows` ("mostrando só as 5 primeiras linhas"). Produtos com nome longo aparecem cortados com `...`.

Isso se chama **avaliação preguiçosa** (*lazy evaluation*). A vantagem: como o Spark vê o plano inteiro antes de rodar, ele pode **otimizar** (reorganizar os passos para gastar menos). Se você filtra depois de selecionar, ele filtra antes, e assim carrega menos linhas; se você só usa 3 colunas, ele só lê 3 colunas do disco.

Para ver o plano que o Spark montou, use `explain()`:

```python
resumo.explain()
```

A saída é o **plano físico** (*physical plan*): os passos que o Spark vai executar de fato. Leia **de baixo para cima**: o passo de baixo é o primeiro. No simulador, você verá algo como:

- `FileScan`: ler a tabela;
- `Filter (valor_total > 100)`: filtrar;
- `HashAggregate(partial ...)`: contar parcialmente, dentro de cada partição;
- `Exchange`: trocar dados entre máquinas (o *shuffle*, explicado abaixo);
- `HashAggregate`: somar as contagens parciais e chegar ao total por produto.

Duas coisas a mais aparecem na saída. A primeira linha, `AdaptiveSparkPlan isFinalPlan=false`, avisa que o Spark ainda pode ajustar o plano durante a execução (é o *Adaptive Query Execution*, ou AQE, visto no módulo 7). E o `200` dentro do `Exchange` é o número de partições que o shuffle vai criar: 200 é o padrão, e o AQE costuma reduzir esse número quando os dados são poucos.

No Databricks real, o plano tem mais detalhes e alguns nomes diferentes, mas a leitura é a mesma.

## Jobs, stages e tasks

Cada **ação** gera um **job** (um trabalho completo). O job é dividido em **stages** (etapas) nos pontos onde os dados precisam ser redistribuídos entre máquinas. Essa redistribuição se chama **shuffle** (embaralhamento: os dados trocam de máquina). Ela acontece, por exemplo, em `groupBy`, `join` e `distinct` (remover repetidos), porque as linhas de um mesmo grupo precisam terminar na mesma máquina. Cada stage tem uma **task** (tarefa) por partição.

Veja o `resumo.show(5)` de antes (filtrar e contar por produto) dividido assim:

```text
ação show()  ->  1 job
  stage 1: ler + filtrar (uma task por partição de entrada)
  --- shuffle (junta na mesma máquina as linhas do mesmo produto) ---
  stage 2: agregar (uma task por partição do shuffle)
```

A **Spark UI** é uma tela de acompanhamento que mostra os jobs, stages e tasks de cada ação. No Databricks, você a abre pelo link que aparece embaixo da célula depois que ela roda, ou pela página do cluster. No Laboratório deste app há uma Spark UI simulada.

## A armadilha da ação repetida

Como cada ação reexecuta o plano desde a leitura, isto lê a tabela **três vezes**:

```python
caras = df.filter(F.col("valor_total") > 100)
print(caras.count())                                 # ação 1: quantas linhas
print(caras.select("produto").distinct().count())    # ação 2: quantos produtos diferentes
caras.show(2)                                        # ação 3: mostra 2 linhas
```

Na segunda linha, há três métodos encadeados: `select("produto")` fica só com a coluna `produto`, `distinct()` remove as repetições e `count()` conta o que sobrou.

Você verá dois números (quantas vendas passam de 100 e quantos produtos diferentes aparecem nelas) e uma tabela com 2 linhas e todas as colunas.

Com dados pequenos, tanto faz. Com uma tabela de 1 TB, são três leituras de 1 TB. O módulo 7 mostra quando usar `cache()` (guardar o resultado na memória) e quando gravar um resultado intermediário.

## Na vida real

- O código Python "comum" (loops `for`, `if`, variáveis) roda **só no driver**. Só o que passa pela API de DataFrame roda distribuído nos executores. Um `for` sobre linhas de um DataFrame (`for r in df.collect()`, em que `collect()` traz todas as linhas para o driver) traz tudo para uma máquina só e perde o paralelismo.
- Erros "preguiçosos" aparecem longe da causa: um nome de coluna errado no `filter` pode só estourar na ação, linhas depois. Leia a **pilha de erro** (a mensagem longa que lista, em ordem, as linhas por onde o erro passou) até achar a linha da transformação.

> **Pegadinha:** `df.filter(...)` não altera `df`. DataFrames são **imutáveis** (não mudam depois de criados): cada transformação devolve um DataFrame novo. Se você não guardar o resultado numa variável (`caras = df.filter(...)`), ele se perde.

# @lesson id=py-1-2 mod=1 title="Criar DataFrames e definir schemas"

## O que é um DataFrame

Uma tabela distribuída: linhas, colunas com nome e um **schema** (a lista das colunas com o tipo de cada uma: texto, inteiro, decimal, data…). Diferente do pandas (uma biblioteca Python popular de tabelas, que guarda tudo na memória de um computador só), o DataFrame do Spark não está na memória do seu computador: está espalhado em partições no cluster, e só existe de fato quando uma ação o materializa (calcula de verdade).

## A partir de uma tabela ou de SQL

```python
vendas = spark.table("samples.padaria.vendas")                               # pela tabela
lojas = spark.sql("SELECT id_franquia, nome, cidade FROM samples.padaria.franquias")   # por SQL
vendas.printSchema()
```

- `spark.table(nome)` abre uma tabela inteira.
- `spark.sql(texto)` roda uma consulta em **SQL** (a linguagem padrão de consultas a bancos de dados) e devolve o resultado como DataFrame. Aqui, `SELECT id_franquia, nome, cidade FROM samples.padaria.franquias` quer dizer "escolha as colunas id_franquia, nome e cidade da tabela de franquias".
- `printSchema()` imprime o schema.

Você verá uma árvore que começa com `root` (raiz) e tem uma linha por coluna, no formato `|-- nome_da_coluna: tipo (nullable = true)`. `nullable = true` quer dizer que a coluna aceita valores nulos.

Os tipos que mais aparecem:

| Tipo no Spark | O que guarda | Exemplo |
|---|---|---|
| `string` | texto | `"pix"` |
| `integer` (`int`) | número inteiro | `3` |
| `long` (`bigint`) | número inteiro grande | `400000000000` |
| `double` | número decimal (com pequena imprecisão nas casas finais) | `9.5` |
| `decimal(p,s)` | decimal exato, bom para dinheiro; `p` é o total de dígitos e `s`, quantos ficam depois da vírgula | `55.60` em `decimal(10,2)` |
| `date` | data | `2025-03-09` |
| `timestamp` | data e hora | `2025-03-09 09:00:00` |
| `boolean` | verdadeiro ou falso | `true` |

## A partir de dados em Python

Para testes, exemplos e tabelas pequenas de referência, use `createDataFrame`. Ele recebe uma **lista de tuplas** (cada tupla é uma linha) e a lista com os nomes das colunas:

```python
dados = [(1, "Ana", 30.5), (2, "Bruno", None), (3, "Caio", 12.0)]   # 3 linhas
clientes = spark.createDataFrame(dados, ["id", "nome", "saldo"])    # nomes das colunas
clientes.printSchema()
clientes.show()
```

Você verá o schema (`id: long`, `nome: string`, `saldo: double`) e uma tabela com 3 linhas. O `None` do Bruno aparece como `NULL`.

Sem schema explícito, o Spark **infere** (deduz) os tipos olhando os valores: inteiros viram `long` (bigint) e decimais viram `double`. Para controlar os tipos, passe um schema.

## Schemas explícitos

Há duas formas. A **string DDL**, curta e legível. DDL (*Data Definition Language*) é o jeito SQL de declarar colunas: nome, espaço, tipo, e vírgula entre as colunas.

```python
schema = "id INT, nome STRING, saldo DOUBLE"
clientes = spark.createDataFrame(dados, schema)
clientes.printSchema()
```

Agora o schema mostra `id: integer`, porque você pediu `INT`.

E o **StructType**, mais verboso, mas que permite controlar se a coluna aceita nulo e montar schemas por código:

```python
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

schema = StructType([                                     # o schema é uma lista de campos
    StructField("id", IntegerType(), nullable=False),     # id: inteiro, sem nulos
    StructField("nome", StringType()),                    # nome: texto (aceita nulo)
    StructField("saldo", DoubleType()),                   # saldo: decimal (aceita nulo)
])
clientes = spark.createDataFrame(dados, schema)
print(clientes.schema)
print(clientes.schema.simpleString())
```

O que cada parte faz:

- `from pyspark.sql.types import ...` traz vários nomes de uma vez, separados por vírgula.
- `StructType([...])` é o schema inteiro; recebe uma lista de `StructField`.
- `StructField("id", IntegerType(), nullable=False)` descreve uma coluna: nome, tipo e, com o argumento nomeado `nullable=False`, "não aceita nulo". Sem esse argumento, o padrão é aceitar.
- `IntegerType()` leva parênteses porque cria um objeto do tipo inteiro.
- A vírgula depois do último `StructField` é permitida em Python e facilita acrescentar linhas.

Você verá o schema na forma completa (`StructType([StructField('id', IntegerType(), False), ...])`) e depois na forma resumida `struct<id:int,nome:string,saldo:double>`.

Em produção, **defina o schema** sempre que ler dados externos, como arquivos **CSV** (texto com valores separados por vírgula, como uma planilha exportada) ou **JSON** (texto com pares `"chave": valor`, parecido com um dicionário Python). Inferir exige ler os dados uma vez a mais e pode errar o tipo (um CEP `01310` vira o número `1310`).

## Row, dicionários e range

Outras formas de criar DataFrames pequenos:

```python
from pyspark.sql import Row

a = spark.createDataFrame([Row(produto="Baguete", preco=8.0), Row(produto="Café", preco=39.9)])
b = spark.createDataFrame([{"produto": "Croissant", "preco": 9.5}])
c = spark.range(5)              # coluna id de 0 a 4: ótimo para gerar dados de teste
a.show(); b.show(); c.show()
```

- `Row(produto="Baguete", preco=8.0)` cria uma linha com argumentos nomeados: o nome do argumento vira o nome da coluna.
- `{"produto": "Croissant", "preco": 9.5}` é um dicionário: cada chave vira uma coluna.
- `spark.range(5)` cria uma coluna `id` com os números de 0 a 4 (5 números, começando do 0).
- O `;` permite escrever vários comandos numa linha só.

Você verá três tabelas: duas linhas (Baguete e Café), uma linha (Croissant) e cinco linhas com `id` de 0 a 4.

## Olhar o DataFrame

```python
print(vendas.columns)           # atributo: lista de nomes das colunas
print(vendas.dtypes[:3])        # atributo: lista de (nome, tipo); [:3] pega os 3 primeiros
print(vendas.count())           # ação: conta linhas
vendas.show(3, truncate=False)  # ação: imprime 3 linhas sem cortar textos longos
display(vendas.limit(5))        # Databricks: tabela interativa com 5 linhas
```

Você verá a lista de colunas, três tuplas como `('id_transacao', 'bigint')`, o total de linhas da tabela (400 nos dados de exemplo), um quadro com 3 linhas e, por fim, uma tabela interativa.

Repare que `dtypes` usa os nomes SQL dos tipos (`bigint`, `int`), enquanto `printSchema()` usa `long` e `integer`. São os mesmos tipos com dois nomes, como na tabela de tipos acima.

- `show()` corta textos com mais de 20 caracteres e põe `...`. Com `truncate=False`, mostra tudo.
- `limit(5)` é uma transformação que fica só com 5 linhas.
- `display()` só existe em notebooks do Databricks (e neste app). Ele desenha uma tabela que dá para ordenar e transformar em gráfico.

`first()`, `head(n)` e `take(n)` trazem linhas como objetos `Row` para o Python: `first()` traz a primeira; `head(n)` e `take(n)` trazem uma lista com as `n` primeiras.

```python
linha = vendas.first()
print(linha)                                # a linha inteira
print(linha["produto"], linha.valor_total)  # dois jeitos de ler um campo
print(linha.asDict()["forma_pagamento"])    # convertendo a linha em dicionário
```

Você verá a linha inteira no formato `Row(id_transacao=1, ..., forma_pagamento='pix')`. A data aparece como `datetime.datetime(2025, 3, 9, 9, 0)`, que é o jeito do Python representar data e hora (ano, mês, dia, hora, minuto). Depois, o produto e o valor dessa venda, e a forma de pagamento.

Um campo de `Row` pode ser lido com colchetes (`linha["produto"]`, como num dicionário) ou com ponto (`linha.valor_total`, como um atributo). `asDict()` converte a linha num dicionário Python de verdade.

## Na vida real

- `collect()` traz **todas** as linhas para o driver, como uma lista de `Row`. Numa tabela grande, derruba o driver por falta de memória (`OutOfMemoryError`). Use `limit()` antes, ou **agregue** (resuma, por exemplo somando por produto) até o resultado ficar pequeno.
- `toPandas()` também traz tudo para o driver, convertendo para o formato do pandas. Ótimo para um resultado agregado pequeno virar gráfico; perigoso em dado bruto.

> **Pegadinha:** `df.count()` numa tabela **Delta** (o formato de tabela padrão do Databricks) pode ser instantâneo, porque o Delta guarda a contagem de linhas no seu **log** (o registro de mudanças da tabela). Mas depois de um `filter` ele precisa ler os dados. Não use "o count foi rápido" como medida de quanto custa a consulta.

# @lesson id=py-1-3 mod=1 title="Colunas e expressões: col, lit, when, cast e expr"

Quase tudo em PySpark é construir **expressões de coluna**: objetos que descrevem um cálculo ("quantidade vezes preço", "valor maior que 100"), que o Spark executa depois, em paralelo. Pense numa fórmula de planilha escrita uma vez e aplicada a todas as linhas.

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
```

Convenção: importe o módulo `functions` como `F`. Ele tem centenas de funções, e várias têm nomes iguais a funções do Python (`sum`, `max`, `round`, `filter`). Com `F.` na frente, você nunca chama a errada.

## Referenciar colunas

### `F.col("nome")`

**Para que serve:** criar uma expressão que aponta para uma coluna.

**Como funciona:** não lê nada; é só uma referência. O Spark só procura a coluna (e reclama se ela não existir) quando a expressão é usada num DataFrame.

**Em SQL:** é só escrever o nome da coluna.

```python
c = F.col("valor_total")
print(c)                       # é uma expressão, não um valor
vendas.select("produto", c, vendas.quantidade, vendas["preco_unitario"]).show(3)
```

`print(c)` mostra `Column<'valor_total'>`: um objeto do tipo coluna, e não números. Os valores só aparecem quando a coluna é usada num DataFrame. O `select` escolhe quais colunas mostrar; você verá 3 linhas com `produto`, `valor_total`, `quantidade` e `preco_unitario`.

Quatro jeitos de apontar uma coluna:

- `"nome"`: a string com o nome (funciona onde o método aceita nomes);
- `F.col("nome")`;
- `df.nome`: como atributo do DataFrame;
- `df["nome"]`: com colchetes, como num dicionário.

Prefira `F.col`: funciona em qualquer DataFrame (não depende da variável `df`) e com nomes que têm espaço ou ponto.

## Dar nome ao resultado: `.alias`

Quando você calcula uma coluna, o Spark inventa um nome feio para ela (a própria fórmula). O método `.alias("novo_nome")` dá um nome ao resultado, como um apelido:

```python
vendas.select(F.col("valor_total").alias("valor")).show(2)
```

Você verá uma tabela com uma coluna chamada `valor`, e não `valor_total`. Isso não renomeia nada na tabela original: só nomeia a coluna deste resultado.

## Operadores

Colunas aceitam operadores aritméticos (`+`, `-`, `*`, `/`) e de comparação (`>`, `<`, `>=`, `<=`, `==`, `!=`), e o resultado é outra coluna:

```python
vendas.select(
    "produto",
    (F.col("quantidade") * F.col("preco_unitario")).alias("bruto"),   # conta: vira número
    (F.col("valor_total") > 100).alias("venda_alta"),                 # comparação: vira true/false
).show(4)
```

Você verá três colunas: `produto`, `bruto` (quantidade vezes preço) e `venda_alta`, que mostra `true` quando o valor passa de 100 e `false` caso contrário. Nas primeiras linhas, todas são `false`.

Repare nos parênteses em volta de cada conta antes do `.alias`: sem eles, o `.alias` se aplicaria só à última coluna da conta.

Para combinar condições, use:

- `&` significa **e**: as duas condições precisam ser verdadeiras;
- `|` (a barra vertical) significa **ou**: basta uma ser verdadeira;
- `~` (o til) significa **não**: inverte a condição.

**Sempre com parênteses** em volta de cada condição. As palavras `and`, `or` e `not` do Python não funcionam com colunas.

```python
vendas.filter((F.col("forma_pagamento") == "pix") & ~(F.col("quantidade") < 5)).select("produto", "quantidade").show(3)
```

Leia assim: "fique com as linhas em que a forma de pagamento **é igual a** pix **e não** é verdade que a quantidade é menor que 5". Ou seja, vendas no pix com 5 unidades ou mais. Você verá 3 linhas, todas com quantidade 5 ou maior.

Sem os parênteses, `F.col("a") == 1 & F.col("b") == 2` é lido pelo Python como `F.col("a") == (1 & F.col("b")) == 2`, porque o `&` tem prioridade sobre o `==`. Isso dá erro.

## Valores constantes: `F.lit`

`lit` vem de *literal*: um valor fixo, igual em todas as linhas.

```python
vendas.select("produto", F.lit("padaria").alias("origem"), F.lit(1).alias("um")).show(2)
```

Você verá a coluna `produto` e duas colunas novas: `origem`, com o texto `padaria` em todas as linhas, e `um`, com o número `1` em todas as linhas.

Quando você combina uma coluna com um número (`F.col("x") + 1`), o Spark aplica `lit` por você. `lit` é necessário quando a constante é a coluna **sozinha**, como acima, ou quando uma função exige uma coluna e você quer passar um valor fixo.

## Condicional: `F.when(...).otherwise(...)`

`F.when(condição, valor)` funciona como um "se": "quando a condição for verdadeira, use este valor". Você pode encadear vários `.when` e terminar com `.otherwise(valor)`, o "senão". É o equivalente ao `CASE WHEN` do SQL.

```python
faixa = (F.when(F.col("valor_total") >= 150, "alto")     # se >= 150: "alto"
          .when(F.col("valor_total") >= 50, "médio")     # senão, se >= 50: "médio"
          .otherwise("baixo"))                           # senão: "baixo"
vendas.select("valor_total", faixa.alias("faixa")).show(5)
```

As condições são testadas **em ordem**, e vale a primeira verdadeira. Um valor de 200 é `alto` (nem chega ao segundo `when`). Você verá cada `valor_total` ao lado da sua faixa: por exemplo, 55.6 fica `médio` e 15.5 fica `baixo`.

Sem `otherwise`, o que não casar com nenhuma condição vira `NULL`.

## Converter tipo: `cast`

`.cast("tipo")` converte uma coluna para outro tipo (veja a tabela de tipos na lição anterior):

```python
vendas.select(
    F.col("data_hora").cast("date").alias("dia"),                 # data e hora -> só data
    F.col("quantidade").cast("string").alias("qtd_texto"),        # número -> texto
    F.col("valor_total").cast("decimal(10,2)").alias("valor"),    # decimal exato
).printSchema()
```

`decimal(10,2)` é um número exato com até 10 dígitos no total, dos quais 2 depois da vírgula. Você verá o schema com `dia: date`, `qtd_texto: string` e `valor: decimal(10,2)`.

## SQL dentro do PySpark: `F.expr` e `selectExpr`

Qualquer expressão SQL, escrita como texto, pode virar coluna. Útil quando a forma SQL é mais curta:

```python
vendas.select(
    "produto",
    F.expr("CASE WHEN quantidade >= 5 THEN 'atacado' ELSE 'varejo' END AS tipo"),
).show(3)

vendas.selectExpr("produto", "valor_total * 0.9 AS com_desconto", "upper(forma_pagamento) AS pagamento").show(3)
```

O que cada parte faz:

- `F.expr("...")` transforma um texto SQL numa coluna.
- `CASE WHEN condição THEN valor ELSE outro END` é o "se/senão" do SQL (o mesmo que `F.when(...).otherwise(...)`). Em SQL, textos ficam entre aspas simples (`'atacado'`), por isso o texto Python usa aspas duplas por fora.
- `AS tipo` dá nome à coluna, como o `.alias`.
- `selectExpr(...)` é um `select` em que cada coluna é escrita como texto SQL.
- `upper(...)` põe o texto em maiúsculas.

Você verá duas tabelas: uma com `produto` e `tipo` (`varejo` ou `atacado`), e outra com `produto`, `com_desconto` (o valor com 10% a menos) e `pagamento` em maiúsculas (`PIX`, `DINHEIRO`). Um valor como `13.950000000000001` pode aparecer: é a pequena imprecisão do tipo `double` em contas com decimais, e por isso valores de dinheiro costumam usar `decimal`.

PySpark e SQL geram **o mesmo plano**. Escolha pela legibilidade, e não pelo desempenho.

## Juntando as peças

Duas funções novas aparecem aqui: `F.initcap(coluna)`, que põe a primeira letra de cada palavra em maiúscula, e `.isNotNull()`, que dá verdadeiro quando o valor **não** é nulo.

```python
resultado = (vendas
    .select(
        F.col("id_transacao").alias("id"),                                # renomeia
        F.col("data_hora").cast("date").alias("dia"),                     # só a data
        F.initcap("produto").alias("produto"),                            # "Queijo Minas"
        (F.col("quantidade") * F.col("preco_unitario")).alias("bruto"),   # conta
        F.when(F.col("forma_pagamento") == "pix", F.lit("instantâneo"))   # pix vira "instantâneo"
         .otherwise(F.col("forma_pagamento")).alias("pagamento"),         # o resto fica igual
    )
    .filter((F.col("bruto") >= 50) & F.col("dia").isNotNull())           # bruto >= 50 e dia preenchido
)
resultado.show(5)
```

No `F.when`, o valor pode ser um texto fixo ou uma **coluna**. Aqui, o `.otherwise(F.col("forma_pagamento"))` devolve o valor da própria linha. O `F.lit("instantâneo")` é opcional (o `F.when` aceitaria só `"instantâneo"`), mas deixa claro que é um texto fixo e não o nome de uma coluna.

Você verá 5 linhas com as colunas `id`, `dia`, `produto` (com iniciais maiúsculas), `bruto` (sempre 50 ou mais) e `pagamento`, em que `pix` aparece como `instantâneo`. Repare que o `filter` usa os nomes novos (`bruto`, `dia`), criados no `select` logo acima.

Repare no estilo: a cadeia entre parênteses, um método por linha. É o padrão em times de dados, porque fica legível e, quando alguém muda o código, a comparação de versões (o *diff* no Git, a ferramenta que guarda o histórico do código) mostra exatamente a linha que mudou.

## Na vida real

- `from pyspark.sql.functions import *` (o `*` significa "traga tudo") sobrescreve `sum`, `max`, `min`, `round`, `filter` e `abs` do Python pelas versões do Spark. Bugs assim são difíceis de achar. Use sempre `F.`.
- Nomes de coluna com ponto (`cliente.nome`) são interpretados como "o campo `nome` dentro da coluna `cliente`" (uma coluna composta, chamada *struct*, vista no módulo 5). Para uma coluna cujo nome tem ponto de verdade, envolva o nome em crases (o acento grave `` ` ``): ``F.col("`cliente.nome`")``.

> **Pegadinha:** `F.col("x") == None` não funciona como teste de nulo (dá sempre nulo, como no SQL, porque comparar com "nada" não dá nem verdadeiro nem falso). Use `F.col("x").isNull()` ou `.isNotNull()`.

# @module n=2 title="Transformar dados" goal="select, withColumn, filter, ordenação, duplicatas, nulos, textos, datas, leitura e escrita de arquivos e tabelas."

O dia a dia do engenheiro de dados: ler, limpar, padronizar e gravar. Este módulo cobre os comandos que aparecem em praticamente todo notebook de produção (os notebooks que rodam de verdade, todo dia, alimentando relatórios e sistemas).

# @lesson id=py-2-1 mod=2 title="Selecionar, criar, renomear e filtrar"

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
```

## Colunas

### `select` e `drop`

`select` escolhe (e pode calcular) colunas; `drop` remove as que você não quer.

```python
v = vendas.select("id_transacao", "produto", "quantidade", "valor_total")
print(v.columns)
print(vendas.drop("cardNumber", "id_cliente").columns)
```

Você verá a lista com as 4 colunas escolhidas e, depois, a lista de todas as colunas menos `id_cliente`. A tabela não tem nenhuma coluna `cardNumber`: o `drop` simplesmente ignora nomes que não existem, sem dar erro. Isso é prático, mas cuidado: um erro de digitação no `drop` passa despercebido.

Truque útil: usar o Python para montar a lista de colunas. Aqui, pegamos todas as colunas cujo nome começa com `id_`:

```python
ids = [c for c in vendas.columns if c.startswith("id_")]
print(ids)
vendas.select(*ids).show(2)
```

O que cada parte faz:

- `[c for c in vendas.columns if ...]` é uma **list comprehension** (lista por compreensão): monta uma lista nova percorrendo `vendas.columns`, um nome por vez (`c`), e guardando só os que passam no `if`. É um `for` com `if` escrito numa linha.
- `c.startswith("id_")` é um método de string que dá `True` se o texto começa com `id_`.
- `*ids` (com asterisco) "desembrulha" a lista: `select(*ids)` é o mesmo que escrever `select("id_transacao", "id_cliente", "id_franquia")`.

Você verá `['id_transacao', 'id_cliente', 'id_franquia']` e uma tabela com essas 3 colunas e 2 linhas.

### `withColumn` e `withColumns`

`withColumn(nome, expressão)` cria uma coluna (ou substitui, se o nome já existir) e mantém todas as outras. Duas funções novas no exemplo: `F.to_date(coluna)` pega só a data de uma data e hora, e `F.round(coluna, casas)` arredonda para o número de casas decimais indicado.

```python
v2 = (vendas
      .withColumn("dia", F.to_date("data_hora"))                  # coluna nova
      .withColumn("valor_total", F.round("valor_total", 1)))      # substitui a existente
v2.select("dia", "valor_total").show(2)
```

Você verá a coluna `dia` (só a data) e o `valor_total` arredondado para 1 casa decimal. Nas primeiras linhas, os valores (`55.6`, `15.5`) já tinham uma casa só, então não mudam: o arredondamento só aparece em valores com mais casas.

`withColumns` cria várias de uma vez. Ele recebe um **dicionário**: cada chave é o nome da coluna e cada valor é a expressão.

```python
v3 = vendas.withColumns({
    "bruto": F.col("quantidade") * F.col("preco_unitario"),
    "desconto": F.col("quantidade") * F.col("preco_unitario") - F.col("valor_total"),
})
v3.select("bruto", "desconto").show(2)
```

Você verá `bruto` (quantidade vezes preço) e `desconto` (bruto menos o valor cobrado). Nas primeiras linhas, `desconto` é `0.0`: o valor cobrado foi exatamente o bruto.

> **Desempenho:** cada `withColumn` acrescenta um passo ao **plano lógico** (o plano antes da otimização). Dezenas de `withColumn` num loop `for` deixam o plano gigante e a análise lenta. Para muitas colunas, use **um** `select` ou `withColumns`.

### Renomear

```python
vendas.withColumnRenamed("valor_total", "valor").select("valor").show(2)
vendas.withColumnsRenamed({"produto": "item", "quantidade": "qtd"}).select("item", "qtd").show(2)
```

- `withColumnRenamed("antigo", "novo")` renomeia uma coluna.
- `withColumnsRenamed({...})` renomeia várias; o dicionário tem o formato `{"nome antigo": "nome novo"}`.

Você verá uma tabela com a coluna `valor` e outra com `item` e `qtd`.

Para padronizar todos os nomes de uma vez, `toDF(...)` recebe os nomes novos, na mesma ordem das colunas. Um caso comum: dados de um sistema com nomes em `camelCase` (palavras coladas, cada uma começando com maiúscula, como `totalPrice`) que você quer em `snake_case` (minúsculas separadas por `_`, como `total_price`), como os nomes das tabelas da padaria.

Primeiro, a ferramenta: o módulo `re` do Python trabalha com **regex** (*regular expressions*, expressões regulares), uma minilinguagem para descrever padrões de texto. `re.sub(padrão, troca, texto)` substitui o que casar com o padrão:

```python
import re
padrao = r"(?<=[a-z0-9])(?=[A-Z])"
print(re.sub(padrao, "_", "totalPrice"))
print(re.sub(padrao, "_", "transactionID").lower())
```

Você verá `total_Price` e `transaction_id`.

- O `r` antes das aspas cria uma **raw string** (texto cru): a barra invertida `\` e outros símbolos passam intactos para a regex.
- O padrão quer dizer "a posição entre uma letra minúscula ou dígito e uma letra maiúscula". Peça por peça:
  - `[a-z0-9]` casa com **um** caractere que seja uma letra de a a z (minúscula) ou um dígito de 0 a 9; `[A-Z]` casa com uma letra maiúscula;
  - `(?<=...)` quer dizer "logo depois de ..." e `(?=...)` quer dizer "logo antes de ...". Nenhum dos dois consome letras: eles só marcam uma posição.
- Nessa posição (entre o `l` e o `P` de `totalPrice`), o `re.sub` insere `_`.
- `.lower()` põe tudo em minúsculas.

Agora, aplicado a todas as colunas de um DataFrame:

```python
origem = spark.createDataFrame([(1, 9.9, "pix")], "transactionID INT, totalPrice DOUBLE, paymentMethod STRING")
snake = [re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", c).lower() for c in origem.columns]   # lista de nomes novos
origem.toDF(*snake).printSchema()
```

Você verá o schema com `transaction_id`, `total_price` e `payment_method`.

## Linhas

### `filter` / `where`

São sinônimos. Recebem uma expressão de coluna **ou** uma string SQL:

```python
vendas.filter(F.col("forma_pagamento").isin("pix", "cartao")).count()
```

`.isin(...)` dá verdadeiro quando o valor está na lista (aqui, pix ou cartão). Você verá um número: quantas vendas foram pagas com pix ou cartão. Como é a última linha da célula, o notebook mostra o valor mesmo sem `print`.

```python
vendas.where("quantidade >= 5 AND produto LIKE 'B%'").select("produto", "quantidade").show(3)
```

A condição está escrita em SQL: `AND` é o "e"; `LIKE 'B%'` quer dizer "o texto começa com B", porque `%` significa "qualquer sequência de caracteres". Você verá 3 vendas de produtos que começam com B, todas com quantidade 5 ou mais.

Outros testes comuns:

| Teste | Verdadeiro quando |
|---|---|
| `.between(a, b)` | o valor está entre `a` e `b`, incluindo as pontas |
| `.like("%x%")` | o texto casa com o padrão SQL (`%` = qualquer sequência) |
| `.rlike("regex")` | o texto casa com a expressão regular |
| `.startswith("x")` | o texto começa com `x` |
| `.contains("x")` | o texto contém `x` |
| `.isNull()` | o valor é nulo |

### Ordenar e limitar

```python
(vendas
 .orderBy(F.col("valor_total").desc(), F.col("id_transacao"))   # maior valor primeiro; empate: menor id
 .select("id_transacao", "produto", "valor_total")
 .limit(3)                                                       # fica com 3 linhas
 .show())
```

- `orderBy(...)` ordena. Por padrão, em ordem crescente; `.desc()` inverte para decrescente (do maior para o menor).
- Com duas colunas, a segunda só desempata quando a primeira é igual.
- `limit(3)` fica com as 3 primeiras linhas.

Você verá as 3 vendas de maior valor. Nos dados de exemplo, as três têm o mesmo valor (`348.0`), e é a segunda coluna que decide a ordem: os ids aparecem do menor para o maior (77, 125, 341).

`F.desc_nulls_last("col")` (decrescente, nulos no fim) e `F.asc_nulls_first("col")` (crescente, nulos no começo) controlam onde ficam os nulos.

### Duplicatas

```python
print(vendas.select("produto").distinct().count())
print(vendas.dropDuplicates(["produto", "forma_pagamento"]).count())
```

Você verá dois números: quantos produtos diferentes existem (12 nos dados de exemplo) e quantas combinações diferentes de produto com forma de pagamento existem (36: cada um dos 12 produtos aparece com as 3 formas de pagamento).

`distinct()` considera todas as colunas. `dropDuplicates([cols])` considera só as indicadas e mantém **uma linha qualquer** de cada grupo. Se você precisa escolher **qual** (a mais recente), use uma **função de janela** (que compara cada linha com as do mesmo grupo; módulo 3).

## Juntando as peças

As tabelas de um **lakehouse** (a arquitetura do Databricks, que guarda os dados em arquivos baratos mas os trata como tabelas de banco de dados) costumam ser organizadas em camadas: **bronze** (o dado bruto, como chegou), **silver** (o dado limpo e padronizado) e **gold** (o dado resumido para relatórios). Este exemplo monta uma silver:

```python
silver = (vendas
    .filter(F.col("valor_total") > 0)                         # tira valores inválidos
    .dropDuplicates(["id_transacao"])                         # uma linha por venda
    .withColumns({
        "dia": F.to_date("data_hora"),                        # só a data
        "valor": F.col("valor_total").cast("decimal(10,2)"),  # dinheiro em decimal exato
    })
    .withColumnRenamed("forma_pagamento", "pagamento")
    .select("id_transacao", "dia", "produto", "pagamento", "quantidade", "valor")   # colunas finais
)
silver.show(5)
```

Você verá 5 linhas com as 6 colunas finais, e `valor` com duas casas decimais (por exemplo `55.60`).

## Na vida real

- O `dropDuplicates` pela **chave natural** (a coluna que identifica cada registro no mundo real, como o número da transação) é o primeiro passo de toda camada silver: fontes reenviam dados.
- Em código de produção, prefira `select` com a lista final de colunas no fim da transformação: o schema da tabela fica explícito no código.

> **Pegadinha:** `df.filter("valor > 100")` com uma coluna que não existe não falha necessariamente na própria linha. Num cluster clássico, o erro sai logo; com Spark Connect (serverless), o plano só é conferido quando vai para o servidor, em geral na ação, linhas depois. E `F.col("Valor")` funciona para uma coluna `valor`: o Spark não diferencia maiúsculas nos nomes de coluna por padrão (a configuração `spark.sql.caseSensitive` vem como `false`).

# @lesson id=py-2-2 mod=2 title="Nulos, textos e datas"

Vamos criar uma pequena tabela de clientes "suja" de propósito: nome com espaços sobrando e maiúsculas misturadas, e-mail faltando, datas em dois formatos e saldo nulo. O schema vai como string DDL, e a lista de linhas ocupa várias linhas do código (o Python aceita isso dentro de parênteses e colchetes).

```python
from pyspark.sql import functions as F
clientes = spark.createDataFrame(
    [(1, "  ana LIMA ", "ana@x.com", "2025-01-05", None),
     (2, "Bruno", None, "05/01/2025", 120.0),
     (3, None, "caio@x.com", None, 80.0)],
    "id INT, nome STRING, email STRING, cadastro STRING, saldo DOUBLE")
clientes.show()
```

Você verá 3 linhas, com `NULL` onde passamos `None`.

## Tratar nulos

```python
clientes.select(
    "id",
    F.coalesce("nome", F.lit("sem nome")).alias("nome"),                          # 1
    F.col("email").isNull().alias("sem_email"),                                   # 2
    F.when(F.col("saldo").isNull(), 0.0).otherwise(F.col("saldo")).alias("saldo"),  # 3
).show()
```

O que cada parte faz:

1. `F.coalesce(a, b, ...)` devolve o **primeiro valor não nulo** da lista. Se `nome` for nulo, usa o texto fixo `"sem nome"`. Aqui o `F.lit` é obrigatório: o `coalesce` lê qualquer texto solto como **nome de coluna**, e procuraria uma coluna chamada "sem nome".
2. `.isNull()` dá `true` quando o e-mail está vazio.
3. O `when` troca saldo nulo por `0.0` e mantém os outros. Use `0.0` (decimal), e não `0`, para combinar com o tipo da coluna `saldo`, que é `DOUBLE`.

Você verá o cliente 3 com nome `sem nome`, `sem_email` verdadeiro só para o Bruno, e saldo `0.0` no lugar do nulo da Ana.

O atalho `na` trata vários de uma vez:

```python
clientes.na.fill({"nome": "sem nome", "saldo": 0}).show()
clientes.na.drop(subset=["email"]).show()
```

- `na.fill({...})` recebe um dicionário `{"coluna": valor para pôr no lugar do nulo}`. Você verá o nome e o saldo preenchidos; o e-mail e o cadastro nulos continuam nulos, porque não estão no dicionário.
- `na.drop(subset=["email"])` remove as linhas que têm nulo nas colunas da lista. Você verá só os clientes 1 e 3; o Bruno, sem e-mail, saiu.

Resumo das opções:

- `fillna`/`na.fill` (os dois nomes fazem o mesmo) com um dicionário preenche por coluna. O tipo do valor precisa casar com o da coluna: texto para coluna de texto, número para coluna numérica.
- `dropna`/`na.drop` remove linhas com nulos. O argumento `how` escolhe a regra: `how="any"` (padrão) remove se **qualquer** coluna for nula; `how="all"` só se **todas** forem. `subset=[...]` limita a verificação às colunas da lista.

## Textos

As mesmas funções de texto do SQL, com `F.` na frente. Primeiro, as duas mais usadas, sozinhas:

```python
clientes.select("nome", F.trim("nome").alias("sem_pontas"), F.initcap(F.trim("nome")).alias("arrumado")).show()
```

`F.trim` tira os espaços do começo e do fim; `F.initcap` põe a primeira letra de cada palavra em maiúscula e o resto em minúscula. Você verá `  ana LIMA ` virar `ana LIMA` e depois `Ana Lima`. O nome nulo continua nulo: funções de texto aplicadas a `NULL` devolvem `NULL`.

Agora várias juntas:

```python
clientes.select(
    F.initcap(F.trim("nome")).alias("nome"),                  # "Ana Lima"
    F.lower("email").alias("email"),                          # tudo minúsculo
    F.split("email", "@").getItem(1).alias("dominio"),        # o que vem depois do @
    F.length(F.trim("nome")).alias("tamanho"),                # número de caracteres
    F.concat_ws(" - ", "id", "nome").alias("rotulo"),         # junta com " - " no meio
    F.regexp_replace("nome", r"\s+", " ").alias("espacos"),   # vários espaços viram um
).show()
```

O que cada parte faz:

- `F.lower` põe em minúsculas (`F.upper` faz o contrário).
- `F.split("email", "@")` corta o texto no `@` e devolve uma lista de pedaços (um *array*). `.getItem(1)` pega o pedaço da posição 1, ou seja, o **segundo**, porque a contagem começa em 0. Para `ana@x.com`, o resultado é `x.com`.
- `F.length` conta os caracteres.
- `F.concat_ws(separador, col1, col2, ...)` junta colunas com o separador no meio (`ws` vem de *with separator*). Valores nulos são pulados: por isso o cliente 3, sem nome, fica com o rótulo `3`.
- `F.regexp_replace(coluna, padrão, troca)` substitui pelo padrão de regex. `\s+` quer dizer "um ou mais espaços em branco seguidos".

Você verá uma linha por cliente com essas seis colunas. Repare que o `rotulo` e o `espacos` usam o nome original, sem `trim`, então ainda têm espaço nas pontas.

Em Python, use **raw strings** (`r"\s+"`) para regex: com o `r` antes das aspas, a barra invertida passa intacta. Sem o `r`, você teria de escrever a barra dobrada (`"\\s+"`).

## Datas: o problema dos formatos misturados

A coluna `cadastro` tem dois formatos: `2025-01-05` e `05/01/2025`. `F.to_date(coluna, formato)` converte texto em data usando um **padrão de formato**, em que cada letra representa uma parte:

| Letra | Parte | Exemplo |
|---|---|---|
| `yyyy` | ano com 4 dígitos | `2025` |
| `MM` | mês com 2 dígitos (M maiúsculo) | `01` |
| `dd` | dia com 2 dígitos | `05` |
| `HH`, `mm`, `ss` | hora, minuto (m minúsculo), segundo | `09:00:00` |

Assim, `"yyyy-MM-dd"` lê `2025-01-05`, e `"dd/MM/yyyy"` lê `05/01/2025`. Quando o texto não casa com o formato, `to_date` devolve `NULL`, e isso permite tentar vários em sequência com `coalesce`:

```python
clientes.select(
    "cadastro",
    F.coalesce(
        F.to_date("cadastro", "yyyy-MM-dd"),    # tenta o formato 1
        F.to_date("cadastro", "dd/MM/yyyy"),    # se deu nulo, tenta o formato 2
    ).alias("data_cadastro"),
).show()
```

Você verá as duas primeiras linhas com a mesma data, `2025-01-05`, apesar dos formatos diferentes. A terceira, que já era nula, continua nula.

> **ANSI:** o modo ANSI é um conjunto de regras mais rígidas do padrão SQL, em que dados inválidos geram erro em vez de virar nulo. No Databricks Runtime 17+ (a versão do ambiente do Databricks que traz o Spark 4), ele vem ligado, e `to_date` com um texto que não casa com o formato **lança erro**. Use `F.try_to_timestamp` (em PySpark) ou `try_to_date` (em SQL) quando os formatos forem incertos: as funções `try_` devolvem `NULL` em vez de erro. Como `try_to_timestamp` devolve data e hora, envolva o resultado em `F.to_date(...)` se quiser só a data. O simulador daqui roda com ANSI desligado e devolve `NULL`.

Aritmética e partes de data:

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
vendas.select(
    "data_hora",
    F.to_date("data_hora").alias("dia"),                           # só a data
    F.date_format("data_hora", "yyyy-MM").alias("mes"),            # data como texto no formato pedido
    F.dayofweek("data_hora").alias("dia_semana"),                  # 1 = domingo ... 7 = sábado
    F.date_add(F.to_date("data_hora"), 30).alias("vence_em"),      # soma 30 dias
    F.datediff(F.current_date(), "data_hora").alias("dias_atras"), # dias entre as duas datas
    F.date_trunc("week", "data_hora").alias("semana"),             # volta para o início da semana
).show(3)
```

O que cada parte faz:

- `F.date_format(coluna, formato)` faz o caminho inverso do `to_date`: transforma a data em texto, no formato pedido. Aqui, ano e mês (`2025-03`).
- `F.dayofweek` devolve o dia da semana como número, de 1 (domingo) a 7 (sábado).
- `F.date_add(data, n)` soma `n` dias.
- `F.datediff(fim, início)` conta os dias entre duas datas. `F.current_date()` é a data de hoje, por isso o resultado muda conforme o dia em que você roda.
- `F.date_trunc("week", ...)` "corta" a data para o começo da semana (segunda-feira, à meia-noite). Com `"month"`, iria para o dia 1 do mês.

Você verá 3 linhas. Por exemplo, uma venda de `2025-03-09` (um domingo) mostra `dia_semana` 1, `vence_em` `2025-04-08` e `semana` `2025-03-03 00:00:00`.

## Juntando as peças: uma função de limpeza

Em produção, regras de limpeza viram **funções** (com `def`, vistas no começo do curso) que recebem um DataFrame e devolvem outro. Elas ficam **testáveis** (dá para rodar com uma tabelinha de exemplo e conferir o resultado) e reaproveitáveis:

```python
def limpar_clientes(df):                       # recebe um DataFrame
    return (df                                  # devolve o DataFrame transformado
        .withColumn("nome", F.initcap(F.regexp_replace(F.trim("nome"), r"\s+", " ")))
        .withColumn("email", F.lower(F.trim("email")))
        .withColumn("data_cadastro", F.coalesce(F.to_date("cadastro", "yyyy-MM-dd"), F.to_date("cadastro", "dd/MM/yyyy")))
        .withColumn("saldo", F.coalesce("saldo", F.lit(0.0)))
        .drop("cadastro"))

limpar_clientes(clientes).show()
```

Leia a linha do `nome` de dentro para fora: `trim` tira os espaços das pontas, `regexp_replace` junta espaços repetidos no meio, e `initcap` arruma as maiúsculas. A linha do `saldo` usa `coalesce` para trocar nulo por `0.0`.

Você verá os clientes com nome arrumado (`Ana Lima`), e-mail em minúsculas, a coluna `data_cadastro` já como data, saldo `0.0` no lugar do nulo e sem a coluna `cadastro` original.

## Na vida real

- Nunca "conserte" um nulo sem saber o que ele significa. Saldo nulo é "zero" ou "não informado"? A resposta muda o `fillna`.
- Datas em formatos misturados são sinal de várias fontes. Guarde o texto original na bronze para poder reprocessar se a regra mudar.

> **Pegadinha:** `F.split("email", ".")` não separa pelo ponto: o segundo argumento é uma **regex**, e em regex o ponto significa "qualquer caractere". Para o ponto literal, escape com a barra invertida: `F.split("email", r"\.")`.

# @lesson id=py-2-3 mod=2 title="Ler e gravar: arquivos, opções, schemas e modos de escrita"

## O leitor: `spark.read`

`spark.read` é o leitor de arquivos. A forma completa é uma cadeia de métodos:

```text
spark.read.format("csv").option("header", True).schema(schema).load(caminho)
```

- `format("csv")`: o tipo do arquivo (`csv`, `json`, `parquet`…).
- `option("nome", valor)`: uma configuração de leitura. Pode haver várias.
- `schema(...)`: o schema esperado (opcional, mas recomendado).
- `load(caminho)`: onde estão os arquivos. Só aqui o Spark sabe o que ler.

Também há os atalhos `.csv(caminho)`, `.json(caminho)` e `.parquet(caminho)`, que já embutem o `format` e aceitam opções como argumentos nomeados. Para tabelas, use `.table(nome)`.

### CSV

Os arquivos ficam num **Volume**: uma área de arquivos do Unity Catalog (o sistema do Databricks que organiza e controla acesso a tabelas e arquivos). O caminho segue o formato `/Volumes/catálogo/schema/volume/pasta`. Aqui, `vendas_csv` é uma **pasta**: o Spark lê todos os arquivos dentro dela como uma tabela só.

```python
p = "/Volumes/main/default/raw/vendas_csv"
inferido = spark.read.csv(p, header=True, inferSchema=True)
inferido.printSchema()
```

- `header=True`: a primeira linha do arquivo é o **cabeçalho** (os nomes das colunas), e não dados.
- `inferSchema=True`: o Spark lê os dados para deduzir os tipos. Sem isso, todas as colunas viriam como `string`.

Você verá o schema com 5 colunas: `id_venda`, `data_venda` (como `date`), `id_produto`, `quantidade` (`integer`) e `valor` (`double`).

Com schema explícito (o jeito de produção: não precisa ler os dados para descobrir tipos, e o tipo não muda se um arquivo vier diferente):

```python
schema = "id_venda INT, data_venda DATE, id_produto INT, quantidade INT, valor DOUBLE"
vendas_csv = spark.read.csv(p, header=True, schema=schema)
vendas_csv.show(3)
print(vendas_csv.count())
```

Você verá as 3 primeiras linhas e o total de linhas lidas (30, nos arquivos de exemplo).

Opções comuns de CSV:

| Opção | Para que serve |
|---|---|
| `sep` | o separador entre colunas (padrão `,`; ex.: `";"`) |
| `header` | se a primeira linha é cabeçalho |
| `encoding` | a codificação dos caracteres (ex.: `"UTF-8"`, `"ISO-8859-1"`), para acentos saírem certos |
| `quote` | o caractere que envolve textos com vírgula dentro (padrão `"`) |
| `escape` | o caractere que "protege" uma aspa dentro de um texto |
| `dateFormat` | o formato das datas (as mesmas letras de `yyyy-MM-dd`) |
| `nullValue` | o texto que deve virar `NULL` (ex.: `"NA"`) |

Exemplo com `option` encadeado: um arquivo separado por ponto e vírgula, comum em planilhas exportadas no Brasil.

```python
produtos = spark.read.option("sep", ";").option("header", True).csv("/Volumes/main/default/raw/produtos")
produtos.show(3)
```

Você verá as 3 primeiras linhas com `id_produto`, `nome`, `categoria` e `preco`. Sem `inferSchema` nem schema, todas essas colunas são texto.

### JSON

Por padrão, o Spark espera **um objeto JSON por linha** (formato chamado JSON Lines), por exemplo `{"id_pedido": 1, "canal": "app"}` em cada linha do arquivo. Para um arquivo com um JSON grande, formatado em várias linhas, use `multiLine=True`.

```python
pedidos = spark.read.json("/Volumes/main/default/raw/pedidos")
pedidos.printSchema()
```

Você verá colunas simples (`canal`, `id_pedido`, `status`…) e uma coluna `itens` com tipo `array` de `struct`, escrito `array<struct<…>>`: uma **lista** de itens, em que cada item é um **grupo de campos** (`id_produto`, `preco_unit`, `qtd`). Isso é dado **aninhado** (um dado dentro do outro), e o leitor de JSON entende isso sozinho. Você vai trabalhar com isso no módulo 5.

## Dados ruins: os modos de leitura

O arquivo `/Volumes/main/default/raw/sujos` tem um valor `"abc"` onde deveria haver número e uma linha que nem é JSON válido. A opção `mode` decide o que fazer:

- `PERMISSIVE` (padrão): campos inválidos viram `NULL`, e a linha original pode ser guardada numa coluna de "registro corrompido" (`_corrupt_record`, se você a incluir no schema).
- `DROPMALFORMED`: descarta as linhas inválidas.
- `FAILFAST`: falha (dá erro) na primeira linha inválida.

```python
schema_sujo = "id INT, valor DOUBLE, data STRING"
permissivo = spark.read.schema(schema_sujo).json("/Volumes/main/default/raw/sujos")   # modo padrão
permissivo.show()
```

Você verá 8 linhas. Repare: o `"abc"` (do id 2) virou `NULL` sem aviso, e a linha que nem era JSON virou uma linha inteira de `NULL`. A data em formato diferente (`06/01/2025`) passou como texto, porque a coluna é `STRING`. É por isso que o modo permissivo sozinho é perigoso: o dado ruim some em silêncio.

O arquivo tem outras sujeiras que **nenhum** modo de leitura pega, porque o JSON delas é válido: um `valor` nulo de verdade (no primeiro id 6), o id 6 repetido e um valor negativo (`-4.0`). Isso é trabalho da limpeza, depois da leitura.

```python
descartado = spark.read.schema(schema_sujo).option("mode", "DROPMALFORMED").json("/Volumes/main/default/raw/sujos")
print(descartado.count())
```

Você verá `6`: das 8 linhas, saíram as 2 com problema (a do `"abc"` e a que não era JSON).

No Databricks, o **Auto Loader** (o leitor do Databricks que, a cada execução, lê só os arquivos novos de uma pasta) e a função SQL `read_files` guardam o que não casa com o schema na coluna `_rescued_data` ("dados resgatados"), em vez de perder em silêncio. É o recomendado para **ingestão** (trazer dados de fora para dentro do lakehouse).

## Gravar: `df.write`

`df.write` é o gravador, também em cadeia: `.mode(...)` diz o que fazer se a tabela já existir, e `.saveAsTable(nome)` grava como tabela com o nome de três partes (catálogo.schema.tabela).

```python
silver = vendas_csv.filter("quantidade > 0")        # só vendas com quantidade positiva
(silver.write
    .mode("overwrite")                              # se a tabela existir, substitui
    .saveAsTable("main.default.vendas_csv_silver"))
spark.table("main.default.vendas_csv_silver").count()
```

Você verá um número: quantas linhas a tabela nova tem (30, as mesmas do CSV, porque todas têm quantidade positiva).

Os **modos** de escrita:

| `mode` | Se a tabela já existe |
|---|---|
| `"error"` / `"errorifexists"` (padrão) | falha |
| `"append"` | acrescenta linhas |
| `"overwrite"` | substitui o conteúdo (no Delta, cria uma nova versão; dá para voltar com *time travel*, a consulta a versões antigas) |
| `"ignore"` | não faz nada |

No Databricks, `saveAsTable` grava em **Delta** (o formato de tabela padrão, que guarda versões e um log de mudanças) por padrão, registrado no Unity Catalog. Para gravar arquivos soltos num caminho, sem criar tabela, use `.save(caminho)` com `.format("parquet")` (Parquet é um formato de arquivo por colunas, compacto e rápido) ou outro formato.

### Opções de escrita que importam

```python
(silver.write
    .mode("overwrite")
    .option("overwriteSchema", "true")       # permite mudar o schema ao sobrescrever
    .clusterBy("data_venda")                 # liquid clustering
    .saveAsTable("main.default.vendas_csv_cluster"))
spark.sql("DESCRIBE DETAIL main.default.vendas_csv_cluster").select("clusteringColumns").show()
```

- `overwriteSchema`: sem ela, um `overwrite` com colunas diferentes da tabela existente dá erro. Em `.option(...)`, o valor pode ir como texto (`"true"`) ou como `True` do Python: os dois funcionam. Nos atalhos, como `csv(..., header=True)`, o costume é usar `True`.
- `clusterBy("data_venda")`: ativa o **liquid clustering**, que organiza os arquivos da tabela pela coluna indicada. Consultas que filtram por essa coluna leem menos arquivos.
- `DESCRIBE DETAIL` é um comando SQL que devolve uma linha com os detalhes da tabela (formato, local, tamanho…). Aqui, pegamos só a coluna `clusteringColumns`.

Você verá uma tabela de uma linha com `[data_venda]`: a coluna de clustering da tabela.

Outras opções:

- `.option("mergeSchema", "true")` (em `append`): aceita colunas novas na origem, adicionando-as na tabela. Sem ela, colunas novas dão erro.
- `partitionBy("col")`: **particionamento por pasta**: grava cada valor da coluna numa pasta separada. Não confunda com as partições do módulo 1 (pedaços de dados na memória durante o processamento). É o modelo antigo; para tabelas novas, prefira `clusterBy`.

## Na vida real

- **Schema explícito** em toda leitura de produção, e **schema evolution** (evolução do schema: aceitar colunas novas) controlada, com `mergeSchema` usado de forma consciente, porque um arquivo novo com uma coluna a mais não deve quebrar nem mudar a tabela sem ninguém saber.
- Em ingestão contínua de arquivos, use **Auto Loader** (`spark.readStream.format("cloudFiles")`), que lembra quais arquivos já leu. Você verá no módulo 8.

> **Pegadinha:** `mode("overwrite")` numa tabela **particionada** (com `partitionBy`) sobrescreve a tabela inteira, não só as partições presentes no DataFrame. Para trocar só um recorte, use `.option("replaceWhere", "data_venda >= '2025-02-01'")`: a condição, escrita em SQL, diz qual recorte da tabela será substituído.
# @module n=3 title="Agregações e funções de janela" goal="groupBy e agg, pivot, rollup, Window com partitionBy e orderBy, ranking, lag e lead, frames e deduplicação."

Este módulo ensina as duas operações analíticas mais importantes:

- **Agregar**: resumir muitas linhas em poucas. Por exemplo, transformar 400 vendas em 3 linhas, uma por forma de pagamento, com o total de cada uma.
- **Funções de janela**: comparar cada linha com o grupo dela **sem** perder as linhas. Por exemplo, mostrar cada venda ao lado da média do produto, ou numerar as vendas de cada produto da maior para a menor.

Vamos devagar: primeiro uma função de cada vez, depois tudo junto.

# @lesson id=py-3-0 mod=3 title="Agregar do zero: count, sum, avg, max, round e alias"

## Preparando o terreno

Toda lição começa com estas duas linhas. Elas preparam as ferramentas:

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
```

O que cada parte faz:

- `from pyspark.sql import functions as F`: traz para o notebook a "caixa de ferramentas" de funções do PySpark (`import` quer dizer "trazer") e dá a ela o apelido curto `F` (`as F`). Daqui em diante, `F.sum` quer dizer "a função `sum` dessa caixa".
- `vendas = spark.table(...)`: guarda na variável `vendas` o DataFrame da tabela de vendas da padaria (400 linhas, uma por venda).

## O que é agregar

Agregar é **resumir várias linhas em um número**. Pense numa calculadora de supermercado: você passa vários itens e ela devolve um total. As funções que fazem isso se chamam **funções de agregação**.

Para usar uma função de agregação na tabela inteira, use `vendas.agg(...)`. O `agg` (de *aggregate*, agregar) recebe uma ou mais funções de agregação e devolve um DataFrame com **uma linha só**.

### `F.count("*")`

**Para que serve:** contar linhas.

**Como funciona:** o `"*"` (asterisco) quer dizer "a linha inteira". Então `F.count("*")` conta todas as linhas, mesmo as que têm campos vazios (nulos).

```python
vendas.agg(F.count("*")).show()
```

O resultado é uma tabela de uma linha e uma coluna, com o número de vendas (400). Repare que o nome da coluna ficou `count(1)`, um nome automático e feio. Já já resolvemos isso.

Variação: `F.count("id_cliente")` conta só as linhas em que `id_cliente` **não** é nulo. A diferença importa quando a coluna tem buracos.

### `.alias("nome")`

**Para que serve:** dar um nome à coluna que você calculou.

**Como funciona:** o ponto em `F.count("*").alias("vendas")` quer dizer "pegue o resultado de `F.count("*")` e aplique nele o método `alias`". *Alias* quer dizer "apelido".

```python
vendas.agg(F.count("*").alias("vendas")).show()
```

Agora a coluna se chama `vendas`. **Sempre dê nome** às agregações: o nome automático (`sum(valor_total)`) é ruim de usar depois e vira problema ao gravar tabela.

### `F.sum("coluna")` e `F.avg("coluna")`

**Para que serve:** `sum` soma os valores de uma coluna; `avg` (de *average*, média) calcula a média.

**Como funciona:** os dois ignoram os nulos. A média é a soma dividida pela quantidade de valores não nulos.

```python
vendas.agg(
    F.sum("valor_total").alias("receita"),
    F.avg("valor_total").alias("media"),
).show()
```

Para pedir mais de um cálculo, separe com vírgula dentro do `agg`. Uma vírgula sobrando depois do último item é permitida em Python e facilita acrescentar linhas. O resultado tem uma linha com duas colunas: a receita total e o valor médio de uma venda, este último com várias casas decimais.

### `F.round(valor, casas)`

**Para que serve:** arredondar um número.

**Como funciona:** o primeiro argumento é o número (ou o cálculo) a arredondar; o segundo é quantas casas decimais manter. `F.round(x, 2)` deixa duas casas, como em dinheiro. Sem o segundo argumento, arredonda para inteiro (zero casas).

Para arredondar uma soma, **coloque uma função dentro da outra**. O Spark resolve de dentro para fora, como na matemática: primeiro soma, depois arredonda o resultado da soma.

```python
vendas.agg(
    F.round(F.sum("valor_total"), 2).alias("receita"),   # 1º soma, 2º arredonda
    F.round(F.avg("valor_total"), 2).alias("media"),
).show()
```

Agora a média aparece com no máximo duas casas.

### `F.max`, `F.min` e `F.countDistinct`

- `F.max("col")` e `F.min("col")`: o maior e o menor valor. Funcionam com números, textos (ordem alfabética) e datas (a mais recente e a mais antiga).
- `F.countDistinct("col")`: conta quantos valores **diferentes** existem. Se a mesma cliente comprou 10 vezes, ela conta uma vez só.

```python
vendas.agg(
    F.countDistinct("id_cliente").alias("clientes"),    # clientes diferentes
    F.max("data_hora").alias("ultima_venda"),           # a venda mais recente
    F.min("valor_total").alias("menor_venda"),
).show()
```

O resultado mostra quantos clientes diferentes compraram, a data e hora da última venda e o valor da menor venda.

## Na vida real

- Antes de montar um relatório, um `agg` com `count`, `min` e `max` é a forma mais rápida de conferir se os dados fazem sentido (datas no período certo, nenhum valor negativo).
- `F.sum`, `F.max` e `F.round` têm nomes iguais a funções do próprio Python. Por isso usamos sempre o `F.` na frente: com ele, você nunca chama a função errada.

> **Pegadinha:** `F.count("*")` e `F.count("coluna")` podem dar números diferentes. O primeiro conta linhas; o segundo conta só os valores não nulos da coluna.

# @lesson id=py-3-1 mod=3 title="groupBy, agg, pivot e rollup"

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
```

## groupBy + agg

Na lição anterior, cada agregação devolveu **uma linha para a tabela inteira**. Quase sempre queremos o resumo **por grupo**: receita por forma de pagamento, vendas por loja, e assim por diante. É para isso que serve o `groupBy` (agrupar por).

### `df.groupBy(chaves).agg(agregações)`

**Para que serve:** separar as linhas em grupos e calcular as agregações dentro de cada grupo. O resultado tem **uma linha por grupo**.

- **Chaves**: as colunas que definem o grupo. Com `groupBy("forma_pagamento")`, todas as vendas com o mesmo valor em `forma_pagamento` caem no mesmo grupo.
- **Agregações**: as funções da lição anterior (`F.count`, `F.sum`...), dentro do `agg`.

Pense em separar notas fiscais em montinhos, um por forma de pagamento, e depois somar cada montinho.

Primeiro, só a contagem por grupo:

```python
vendas.groupBy("forma_pagamento").agg(F.count("*").alias("vendas")).show()
```

O resultado tem três linhas (`cartao`, `dinheiro` e `pix`), cada uma com quantas vendas usaram aquela forma de pagamento. As três somadas dão 400.

**Como funciona por dentro:** os dados estão espalhados em **partições** (os pedaços que o Spark processa em paralelo, vistos no módulo 1). Cada partição primeiro faz um resumo do que tem (a *agregação parcial*: "aqui tenho 40 vendas em pix"). Depois, os resumos parciais são enviados pela rede para que todos os pedaços de um mesmo grupo se encontrem na mesma máquina. Essa troca se chama **shuffle** (embaralhamento: os dados trocam de máquina). Por fim, os parciais são combinados. Por isso agregar é mais barato do que parece: só os resumos trafegam, e não todas as linhas.

Agora várias agregações de uma vez, juntando o que você aprendeu:

```python
resumo = (vendas
    .groupBy("forma_pagamento")                              # um grupo por forma de pagamento
    .agg(
        F.count("*").alias("vendas"),                         # quantas vendas
        F.countDistinct("id_cliente").alias("clientes"),      # quantos clientes diferentes
        F.round(F.sum("valor_total"), 2).alias("receita"),    # soma, arredondada em 2 casas
        F.round(F.avg("valor_total"), 2).alias("ticket"),     # valor médio por venda
        F.max("data_hora").alias("ultima_venda"),             # a venda mais recente
    )
    .orderBy(F.desc("receita")))                             # maior receita primeiro
resumo.show()
```

O que é novo aqui:

- Os **parênteses em volta de tudo** deixam o Python aceitar o comando em várias linhas. Cada linha começa com `.` e aplica mais um passo ao resultado do anterior.
- **Ticket** (ou ticket médio) é o termo do varejo para o valor médio de uma venda.
- `.orderBy(F.desc("receita"))` ordena pela coluna `receita` de forma decrescente (do maior para o menor). `F.desc("receita")` é o mesmo que `F.col("receita").desc()`.

O resultado tem uma linha por forma de pagamento, com as cinco colunas calculadas, e o `pix` aparece primeiro porque tem a maior receita.

Atalhos como `vendas.groupBy("x").count()` ou `.sum("col")` existem. O `.count()` gera uma coluna chamada `count`; você vai vê-lo no módulo 4. Mas o `agg` é o que escala para vários cálculos e deixa dar nome a cada um.

## Agregações condicionais

Às vezes você quer somar **só uma parte** das linhas de cada grupo: por exemplo, só a receita em pix. O truque é usar o `F.when` (o "se... então" do PySpark, visto no módulo 1) **dentro** do agregado.

Uma coisa de cada vez. Primeiro, uma coluna que vale o valor da venda quando é pix e 0 nos outros casos:

```python
vendas.select(
    "forma_pagamento",
    "valor_total",
    F.when(F.col("forma_pagamento") == "pix", F.col("valor_total")).otherwise(0).alias("so_pix"),
).show(5)
```

O `show(5)` mostra só as 5 primeiras linhas. Repare que `so_pix` repete o valor nas linhas de pix e mostra `0.0` nas outras (o 0 aparece como decimal porque a mesma coluna também guarda valores de `valor_total`, que são decimais). Lembre: `==` (dois sinais de igual) **compara**; um sinal só (`=`) guarda um valor numa variável.

Somar essa coluna dá a receita só do pix. Junto com dois outros truques:

```python
(vendas
 .groupBy("id_franquia")
 .agg(
     # soma o valor quando é pix e 0 quando não é: receita só do pix
     F.sum(F.when(F.col("forma_pagamento") == "pix", F.col("valor_total")).otherwise(0)).alias("receita_pix"),
     # conta as linhas em que a condição é verdadeira
     F.count_if(F.col("quantidade") >= 5).alias("vendas_atacado"),
     # média de 1 (pix) e 0 (não pix) = proporção de pix; vezes 100 = porcentagem
     F.round(F.avg((F.col("forma_pagamento") == "pix").cast("int")) * 100, 1).alias("pct_pix"),
 )
 .orderBy("id_franquia")
 .show(5))
```

O que cada parte faz:

- `F.count_if(condição)`: conta quantas linhas do grupo cumprem a condição. Aqui, vendas com 5 itens ou mais (`>=` é "maior ou igual").
- `(F.col("forma_pagamento") == "pix")`: dá verdadeiro (`true`) ou falso (`false`) em cada linha.
- `.cast("int")`: converte verdadeiro em 1 e falso em 0.
- `F.avg(...)` dessa coluna de 0 e 1 dá a **fração** de vendas em pix. Exemplo: em 4 vendas, com 1 pix, a média de (1, 0, 0, 0) é 0,25. Vezes 100, 25%.

O resultado tem uma linha por loja (as 5 primeiras, por causa do `show(5)`), com a receita em pix, o número de vendas de atacado e a porcentagem de vendas em pix.

## Agregações de coleção e estatística

Algumas agregações não devolvem um número, e sim uma **lista** ou um valor escolhido:

- `F.collect_set("produto")`: junta numa lista os produtos **diferentes** do grupo (sem repetir, em ordem qualquer). `F.collect_list` faz o mesmo, mas mantém as repetições.
- `F.max_by("produto", "valor_total")`: devolve o `produto` da linha que tem o **maior** `valor_total`. Em português: "qual produto estava na compra mais cara?". Existe também `F.min_by`.
- `F.percentile_approx("valor_total", 0.5)`: o valor que divide o grupo ao meio, a **mediana** (metade das vendas abaixo, metade acima). O `0.5` é o percentil (50%); `0.9` daria o valor abaixo do qual estão 90% das vendas. É "approx" (aproximado) porque usa um cálculo rápido que pode errar um pouco em dados enormes.

```python
(vendas
 .groupBy("id_cliente")
 .agg(
     F.collect_set("produto").alias("produtos"),
     F.max_by("produto", "valor_total").alias("produto_da_maior_compra"),
     F.percentile_approx("valor_total", 0.5).alias("mediana"),
 )
 .orderBy("id_cliente")
 .show(3, truncate=False))
```

O resultado tem uma linha por cliente (as 3 primeiras). A coluna `produtos` aparece entre colchetes `[...]`, que é como o Spark mostra uma lista. Por padrão, o `show` corta textos com mais de 20 caracteres e põe `...` no fim; o `truncate=False` (truncar = cortar, `False` = não) manda mostrar o texto inteiro.

## pivot

**Pivotar** é transformar os **valores** de uma coluna em **colunas**. Aqui, cada valor de `forma_pagamento` (`pix`, `cartao`, `dinheiro`) vira uma coluna, e cada produto vira uma linha. É a "tabela dinâmica" das planilhas.

```python
(vendas
 .groupBy("produto")                                           # linhas: um produto por linha
 .pivot("forma_pagamento", ["pix", "cartao", "dinheiro"])      # colunas: uma por forma de pagamento
 .agg(F.sum("valor_total"))                                    # célula: soma do valor
 .orderBy("produto")
 .show(5))
```

O resultado tem as colunas `produto`, `pix`, `cartao` e `dinheiro`. Cada célula é a receita daquele produto naquela forma de pagamento. Se uma combinação não tiver nenhuma venda, a célula fica `NULL` (vazia).

O `["pix", "cartao", "dinheiro"]` é uma **lista** em Python: valores entre colchetes, separados por vírgula. Passe essa lista sempre. Sem ela, o Spark precisa rodar uma consulta extra só para descobrir os valores distintos, e a lista de colunas pode mudar sozinha quando aparece um valor novo.

## rollup e cube

`rollup` funciona como o `groupBy`, mas acrescenta linhas de **subtotal** e uma linha de **total geral**. Pense no rodapé "TOTAL" de uma planilha.

```python
(vendas
 .rollup("forma_pagamento")
 .agg(F.count("*").alias("vendas"), F.round(F.sum("valor_total"), 2).alias("receita"))
 .orderBy(F.col("forma_pagamento").asc_nulls_last())   # crescente, com os nulos no fim
 .show())
```

O resultado tem as três formas de pagamento e uma quarta linha com `NULL` em `forma_pagamento`: essa é a linha do **total geral** (400 vendas e a receita total). O `NULL` ali quer dizer "todas as formas de pagamento". O `.asc_nulls_last()` ordena em ordem crescente (*ascending*) e põe os nulos no fim, para o total ficar embaixo.

Com duas colunas, `rollup("forma_pagamento", "produto")` gera: uma linha por forma de pagamento e produto, um subtotal por forma de pagamento (com `produto` nulo) e o total geral. A ordem das colunas importa: é uma hierarquia, do mais geral para o mais detalhado.

`cube` faz o mesmo, mas com **todas** as combinações: além do que o `rollup` dá, também gera o subtotal por produto (somando todas as formas de pagamento).

```python
(vendas
 .cube("forma_pagamento", "produto")
 .agg(F.count("*").alias("vendas"))
 .filter(F.col("forma_pagamento").isNull())   # só as linhas de subtotal por produto e o total
 .orderBy(F.col("produto").asc_nulls_last())
 .show(5))
```

Aqui filtramos as linhas em que `forma_pagamento` é nulo: elas são os subtotais por produto (o total de vendas de cada produto, somando todas as formas de pagamento), que só o `cube` gera. O resultado mostra os 5 primeiros produtos em ordem alfabética, cada um com seu total. A linha do total geral (com `produto` também nulo) fica no fim e não aparece por causa do `show(5)`.

## Juntando as peças

Agora uma tabela **gold** (a camada final de um lakehouse, com dados prontos para consumo) de vendas diárias por loja, pronta para alimentar um painel de gráficos:

```python
gold = (vendas
    .withColumn("dia", F.to_date("data_hora"))          # data e hora -> só a data
    .groupBy("dia", "id_franquia")                      # um grupo por dia E loja
    .agg(
        F.count("*").alias("vendas"),
        F.round(F.sum("valor_total"), 2).alias("receita"),
        F.countDistinct("id_cliente").alias("clientes"),
        F.round(F.sum("valor_total") / F.count("*"), 2).alias("ticket_medio"),   # receita / nº de vendas
    ))
gold.orderBy("dia", "id_franquia").show(5)
```

Com duas chaves no `groupBy`, o grupo é a **combinação** das duas: cada par (dia, loja) vira uma linha. O `ticket_medio` mostra que dá para fazer contas entre agregações: soma dividida pela contagem (`/` é a divisão). O resultado começa pelos primeiros dias de janeiro de 2025, com uma linha por loja que vendeu naquele dia.

## Na vida real

- `countDistinct` exato em bilhões de linhas é caro, porque o Spark precisa guardar todos os valores distintos para contar. Para painéis, `F.approx_count_distinct(col, rsd=0.05)` dá uma contagem aproximada, com cerca de 5% de erro (`rsd` é o erro aceito), e é muito mais leve.
- Agregar **antes** de juntar com outras tabelas (o *join*, assunto do módulo 4) reduz o volume de dados que precisa ser juntado.

> **Pegadinha:** `df.groupBy("a").agg(F.sum("b"), "c")` dá erro: toda coluna no resultado de um `agg` precisa ser agregação ou chave. Se quiser um valor qualquer de `c`, use `F.first("c")` ou `F.any_value("c")` (o primeiro valor que o Spark encontrar no grupo), sabendo que a escolha não é determinística: pode mudar de uma execução para outra.

# @lesson id=py-3-2 mod=3 title="Funções de janela: Window, ranking, lag, acumulados e dedup"

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window     # traz a ferramenta Window, que descreve a janela
vendas = spark.table("samples.padaria.vendas")
```

## O que é uma função de janela

O `groupBy` **encolhe** a tabela: 400 vendas viram 3 linhas. Às vezes você quer o contrário: manter **todas** as linhas e, ao lado de cada uma, uma informação sobre o grupo dela. Exemplos:

- cada venda ao lado da média do produto dela;
- a posição de cada venda no ranking do produto (1ª maior, 2ª maior...);
- a receita de cada mês ao lado da receita do mês anterior.

Uma **função de janela** faz isso. A "janela" é o conjunto de linhas que cada linha enxerga ao fazer a conta: as do mesmo grupo, numa certa ordem. Pense numa sala de aula: cada aluno continua na lista, mas ganha ao lado a nota média da turma dele e a sua posição na turma.

## A especificação da janela

Em PySpark, você **define a janela uma vez**, guarda numa variável, e usa com `.over(janela)` ("calcule sobre esta janela"). A janela tem duas partes:

- `partitionBy("produto")`: **os grupos**. Cuidado com o nome: aqui "partition" quer dizer só "grupo", e não as partições do cluster do módulo 1 (embora, por dentro, o Spark faça um shuffle por essa chave para juntar cada grupo).
- `orderBy(...)`: **a ordem** das linhas dentro de cada grupo.

```python
# grupos por produto; dentro de cada um, do maior valor para o menor
por_produto = Window.partitionBy("produto").orderBy(F.col("valor_total").desc())
```

Esta célula não mostra nada: ela só guarda a descrição da janela na variável `por_produto`.

### Numerar: `F.row_number()` e `F.rank()`

- `F.row_number()`: numera as linhas de cada grupo 1, 2, 3... sem repetir, seguindo a ordem da janela.
- `F.rank()`: a posição no ranking. Empates recebem o **mesmo** número, e a numeração pula depois (1, 1, 3).
- `F.dense_rank()`: como o `rank`, mas sem pular (1, 1, 2).

```python
(vendas
 .withColumn("posicao", F.row_number().over(por_produto))
 .withColumn("rank", F.rank().over(por_produto))
 .withColumn("dense", F.dense_rank().over(por_produto))
 .select("produto", "valor_total", "posicao", "rank", "dense")
 .show(12))
```

Na Baguete, várias vendas empataram no maior valor (48.0). O `posicao` numera cada uma (1, 2, 3...), mas o `rank` e o `dense` dão 1 a todas. Quando aparece o próximo valor, 40.0, o `rank` vira 9 (8 vendas vieram antes dela), enquanto o `dense` vira 2 (é só o segundo valor diferente).

### Agregado do grupo em cada linha

As funções de agregação (`F.avg`, `F.sum`...) também funcionam com `.over`. Uma janela só com `partitionBy`, sem `orderBy`, olha o grupo inteiro:

```python
(vendas
 .withColumn("media_produto", F.round(F.avg("valor_total").over(Window.partitionBy("produto")), 2))
 .select("produto", "valor_total", "media_produto")
 .show(5))
```

Cada linha continua sendo uma venda, e a coluna `media_produto` repete a média do produto em todas as linhas daquele produto.

## Top N por grupo

Um uso clássico: as 2 maiores vendas de cada produto. Numere com `row_number` e fique com as posições 1 e 2:

```python
top2 = (vendas
    .withColumn("posicao", F.row_number().over(por_produto))
    .filter(F.col("posicao") <= 2)        # fica com as posições 1 e 2 de cada produto
    .drop("posicao"))                     # a coluna auxiliar não é mais necessária
top2.select("produto", "id_transacao", "valor_total").orderBy("produto", F.desc("valor_total")).show(6)
```

O resultado tem duas linhas por produto, com as duas vendas de maior valor de cada um. Se houver empate (como na Baguete), o `row_number` escolhe duas das empatadas de forma arbitrária. Para um resultado estável, acrescente uma coluna de desempate na ordem, por exemplo `orderBy(F.col("valor_total").desc(), "id_transacao")`.

## Deduplicação pela versão mais recente

O padrão mais usado em *pipelines* (as sequências de passos que levam o dado da origem até as tabelas finais). Um cadastro chega com o mesmo cliente repetido (ele mudou de cidade, ou o sistema mandou o mesmo registro duas vezes) e você quer ficar só com a **última versão** de cada `id`.

Primeiro, os dados de exemplo:

```python
cadastro = spark.createDataFrame([
    (1, "Ana", "Recife", "2025-01-01 10:00:00"),
    (1, "Ana", "Olinda", "2025-03-01 09:00:00"),     # a Ana mudou para Olinda em março
    (2, "Bruno", "Natal", "2025-02-01 08:00:00"),
    (2, "Bruno", "Natal", "2025-02-01 08:00:00"),    # registro repetido
], "id INT, nome STRING, cidade STRING, atualizado_em STRING").withColumn("atualizado_em", F.to_timestamp("atualizado_em"))
cadastro.show()
```

O que cada parte faz:

- Cada item entre parênteses, como `(1, "Ana", "Recife", ...)`, é uma linha. A lista entre colchetes junta as linhas.
- O texto `"id INT, nome STRING, ..."` é o schema: o nome e o tipo de cada coluna (módulo 1).
- `F.to_timestamp("atualizado_em")` converte o texto `"2025-01-01 10:00:00"` em data e hora de verdade, para o Spark saber ordenar como tempo.

Agora a deduplicação:

```python
# um grupo por id; dentro dele, da atualização mais recente para a mais antiga
ultima = Window.partitionBy("id").orderBy(F.col("atualizado_em").desc())
atual = (cadastro
    .withColumn("rn", F.row_number().over(ultima))   # a mais recente recebe 1
    .filter("rn = 1")                                 # fica só com ela
    .drop("rn"))
atual.show()
```

Como a ordem é decrescente, a versão mais recente de cada `id` recebe o número 1. O filtro (escrito aqui como texto SQL, `"rn = 1"`, que também é aceito) mantém só essa linha. O resultado tem duas linhas: a Ana em Olinda (a versão de março) e o Bruno uma vez só.

## lag e lead: olhar a linha anterior e a seguinte

- `F.lag("col")`: pega o valor de `col` da linha **anterior**, na ordem da janela.
- `F.lead("col")`: pega o valor da linha **seguinte**.

Exemplo: receita de cada mês comparada com a do mês anterior. Primeiro, a receita mensal:

```python
mensal = (vendas
    .groupBy(F.date_trunc("month", "data_hora").alias("mes"))   # agrupa pelo 1º dia do mês
    .agg(F.round(F.sum("valor_total"), 2).alias("receita")))
mensal.orderBy("mes").show()
```

O `F.date_trunc("month", ...)` "corta" a data e hora no início do mês (2025-03-17 14:00 vira 2025-03-01 00:00), então todas as vendas do mesmo mês caem no mesmo grupo. Repare que o `groupBy` aceita, além de nomes, uma coluna **calculada**; o `.alias("mes")` dá o nome dela no resultado. O resultado tem uma linha por mês, com a receita.

Agora a comparação:

```python
ordem = Window.orderBy("mes")     # sem partitionBy: a série inteira é um grupo só
(mensal
 .withColumn("anterior", F.lag("receita").over(ordem))          # receita do mês anterior
 .withColumn("seguinte", F.lead("receita").over(ordem))         # receita do mês seguinte
 .withColumn("variacao_pct", F.round((F.col("receita") / F.col("anterior") - 1) * 100, 1))
 .orderBy("mes")
 .show())
```

A variação percentual é `(atual / anterior - 1) * 100`. Exemplo: de 100 para 125, 125 / 100 = 1,25; menos 1 dá 0,25; vezes 100, 25%. Se caiu de 100 para 80, dá -20%.

No resultado, o primeiro mês tem `anterior` nulo (não existe mês antes dele) e, por isso, `variacao_pct` também nulo. Do mesmo jeito, o último mês tem `seguinte` nulo. O último mês da tabela tem receita bem menor porque os dados terminam no começo dele.

## Frames: acumulados e médias móveis

O **frame** (moldura) é o pedaço da janela que entra na conta de cada linha. Com ele você escolhe, por exemplo, "da primeira linha até a atual" (um acumulado) ou "as 6 linhas anteriores mais a atual" (uma média móvel de 7 dias).

`rowsBetween(início, fim)` define o frame contando **linhas**, relativas à linha atual:

- `Window.unboundedPreceding`: desde a primeira linha do grupo;
- `Window.currentRow`: a linha atual;
- `Window.unboundedFollowing`: até a última linha do grupo;
- números: `-6` quer dizer "6 linhas antes"; `1` quer dizer "1 linha depois".

Primeiro, a receita por dia (esta célula só prepara o DataFrame `diario`; não mostra nada):

```python
diario = (vendas
    .groupBy(F.to_date("data_hora").alias("dia"))
    .agg(F.sum("valor_total").alias("receita")))
```

Agora as duas janelas e o cálculo:

```python
# do primeiro dia até o dia atual: soma acumulada
acumulado = Window.orderBy("dia").rowsBetween(Window.unboundedPreceding, Window.currentRow)
# 6 linhas antes + a atual = 7 dias: média móvel de 7 dias
movel_7 = Window.orderBy("dia").rowsBetween(-6, Window.currentRow)

(diario
 .withColumn("acumulado", F.round(F.sum("receita").over(acumulado), 2))
 .withColumn("media_movel_7", F.round(F.avg("receita").over(movel_7), 2))
 .orderBy("dia")
 .show(8))
```

Na coluna `acumulado`, cada dia soma a sua receita ao total de todos os dias anteriores, como um saldo que só cresce. A **média móvel** é a média dos últimos 7 dias, que "anda" junto com a data e suaviza os altos e baixos de um dia para o outro. Nas primeiras linhas ainda não existem 6 dias anteriores, então a média usa só os que existem: na primeira linha ela é igual à própria receita; na segunda, é a média de dois dias.

Repare também que a coluna `receita` aparece com muitas casas decimais em alguns dias (algo como `195.10000000000002`). Isso é um efeito normal de como o computador guarda números com vírgula (o tipo `double`), e é por isso que arredondamos com `F.round` o que vai para o relatório.

Duas observações:

- `rangeBetween(início, fim)` funciona como o `rowsBetween`, mas conta pelo **valor** da coluna do `orderBy`, e não por linhas. Exemplo: se a coluna de ordem fosse o número do dia no ano (1, 2, 3...), `rangeBetween(-6, 0)` pegaria as linhas cujo número vai de "o dia atual menos 6" até o dia atual. Já `rowsBetween(-6, 0)` pega 7 **linhas**, que podem cobrir mais de 7 dias se faltarem dias sem venda (como 2025-01-02, que não aparece acima).
- Se a janela tem `orderBy` e você **não** define o frame, o Spark usa por padrão um `rangeBetween` do início até a linha atual. Por isso `F.sum(...).over(Window.orderBy("dia"))` já dá um acumulado.

## Na vida real

- `Window.orderBy(...)` **sem** `partitionBy` junta todos os dados numa partição só, processada por uma única máquina. Na série mensal acima não tem problema (meia dúzia de linhas), mas numa tabela de vendas brutas o processamento fica lento ou falha por falta de memória. Agregue antes ou acrescente um `partitionBy` à janela, para dividir o trabalho em grupos.
- O padrão de dedup acima, seguido de um MERGE (o comando que atualiza as linhas que já existem na tabela e insere as novas, um *upsert*), é o "upsert da silver" (a camada de dados limpos) que você vai escrever dezenas de vezes.

> **Pegadinha:** `F.row_number().over(Window.partitionBy("id"))` sem `orderBy` dá erro: funções de ranking exigem ordem. E mesmo com `orderBy`, empates escolhem uma linha arbitrária: adicione colunas de desempate.

# @module n=4 title="Joins e combinação de DataFrames" goal="Tipos de join, condições, colunas ambíguas, aliases, broadcast, union e unionByName."

Até aqui cada exemplo usou uma tabela só. Na prática, a informação está espalhada: a venda guarda só o **número** da loja (`id_franquia`), e o nome e a cidade da loja estão em outra tabela. Este módulo ensina a:

- **juntar** tabelas lado a lado pela coluna que elas têm em comum (o *join*);
- **empilhar** tabelas, uma embaixo da outra (o *union*).

Juntar DataFrames é onde mais aparecem bugs silenciosos: linhas duplicadas, linhas perdidas e colunas ambíguas. Este módulo mostra como evitar cada um.

# @lesson id=py-4-1 mod=4 title="join: tipos, chaves, ambiguidade e broadcast"

## O que é um join

Um **join** (junção) junta duas tabelas **lado a lado**, casando as linhas pelo valor de uma coluna em comum, a **chave**. É como procurar o nome de cada loja numa agenda a partir do número que está escrito na nota fiscal.

Vamos ver com duas tabelas minúsculas, para dar para conferir tudo de cabeça:

```python
lojas_mini = spark.createDataFrame(
    [(1, "Centro"), (2, "Praia"), (3, "Serra")],
    "id_loja INT, nome STRING")
vendas_mini = spark.createDataFrame(
    [(10, 1, 50.0), (11, 1, 20.0), (12, 2, 35.0), (13, 9, 10.0)],
    "id_venda INT, id_loja INT, valor DOUBLE")
vendas_mini.join(lojas_mini, "id_loja").orderBy("id_venda").show()
```

`vendas_mini.join(lojas_mini, "id_loja")` quer dizer: "junte `vendas_mini` com `lojas_mini`, casando as linhas pela coluna `id_loja`". Os detalhes dessa escrita vêm em "A assinatura", mais abaixo.

Repare em duas coisas: a loja `Serra` (3) não tem nenhuma venda, e a venda 13 é de uma loja (9) que não existe na tabela de lojas.

O resultado tem 3 linhas: as vendas 10 e 11 com o nome `Centro` e a venda 12 com `Praia`, cada uma com as colunas das duas tabelas. A venda 13 e a loja Serra **sumiram**, porque não tinham par do outro lado. Esse é o join **inner** (interno), o padrão: só ficam as linhas que casam.

## Os tipos de join

O tipo diz o que fazer com as linhas **sem par**. Em `esquerda.join(direita, ...)`, a "esquerda" é o DataFrame antes do `.join` e a "direita" é o que vai dentro dos parênteses.

| Tipo | O que fica |
|---|---|
| `"inner"` (padrão) | só as linhas que casam dos dois lados |
| `"left"` | todas as da esquerda; sem par, as colunas da direita ficam `NULL` |
| `"right"` | todas as da direita; o espelho do `left` |
| `"full"` | todas dos dois lados, com `NULL` onde faltar par |
| `"left_semi"` | as linhas da esquerda que **têm** par, só com as colunas da esquerda e sem repetir |
| `"left_anti"` | as linhas da esquerda que **não têm** par |
| `"cross"` | todas as combinações possíveis (cada linha da esquerda com cada da direita) |

Veja três deles nas tabelas pequenas:

```python
# left: todas as lojas, mesmo a Serra, que não vendeu (valor fica NULL)
lojas_mini.join(vendas_mini, "id_loja", "left").orderBy("id_loja").show()

# left_anti: lojas que NÃO têm venda
lojas_mini.join(vendas_mini, "id_loja", "left_anti").show()

# full: tudo dos dois lados
vendas_mini.join(lojas_mini, "id_loja", "full").orderBy("id_loja").show()
```

- O `left` mostra 4 linhas: Centro duas vezes (tem duas vendas), Praia uma vez e Serra com `id_venda` e `valor` nulos.
- O `left_anti` mostra só a loja Serra.
- O `full` mostra 5 linhas: as 3 que casam, a Serra sem venda e a venda 13 sem loja (com `nome` nulo).

Repare que a Centro apareceu **duas vezes** no `left`: se a chave se repete de um lado, o join repete a linha do outro lado. Isso é normal aqui (uma loja tem várias vendas), mas é a origem do bug de "linhas duplicadas" que veremos adiante.

## A assinatura

```text
esquerda.join(direita, on=chave_ou_condição, how="inner")
```

`on=` e `how=` são **parâmetros nomeados**: você pode escrever o nome antes do valor (`how="left"`) ou só passar os valores na ordem certa, como fizemos acima (`"id_loja", "left"`).

- `on` (em qual coluna casar) pode ser: o **nome** de uma coluna (`"id_franquia"`), uma **lista** de nomes (`["a", "b"]`, quando a chave tem mais de uma coluna), ou uma **condição** (`vendas.id_franquia == lojas.id_franquia`).
- `how` (como juntar) é o tipo, da tabela acima.

## As tabelas da padaria

Agora com os dados reais. A tabela de franquias guardamos na variável `lojas`, que é mais curto:

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
lojas = spark.table("samples.padaria.franquias")
clientes = spark.table("samples.padaria.clientes")
```

## Join pelo nome da coluna

Quando a chave tem o mesmo nome dos dois lados, passe o nome. O resultado tem **uma** coluna `id_franquia`, sem ambiguidade:

```python
j = vendas.join(lojas, "id_franquia", "inner")
j.select("id_franquia", "produto", "nome", F.col("cidade").alias("cidade_loja")).show(3)
```

Cada venda agora traz o `nome` e a `cidade` da loja onde aconteceu. Os nomes longos aparecem cortados com `...` porque o `show` corta textos com mais de 20 caracteres (use `truncate=False` para ver tudo).

## Join por condição e a coluna ambígua

Com uma **condição** (`vendas.id_franquia == lojas.id_franquia`, lida como "o `id_franquia` de vendas igual ao `id_franquia` de lojas"), as **duas** colunas `id_franquia` continuam no resultado. Pedir `"id_franquia"` depois dá erro de **ambiguidade**: o Spark não sabe de qual das duas você está falando.

O bloco abaixo provoca o erro de propósito e mostra a mensagem, sem parar o notebook:

```python
j2 = vendas.join(lojas, vendas.id_franquia == lojas.id_franquia)
try:
    j2.select("id_franquia").show(1)
except Exception as e:
    print(type(e).__name__, "->", str(e)[:120])
```

O que cada parte faz:

- `try:` ("tente") roda o código de dentro. Se der erro, em vez de parar tudo, o Python pula para o `except`.
- `except Exception as e:` captura o erro e guarda na variável `e`.
- `type(e).__name__` é o nome do tipo de erro; `str(e)[:120]` é o texto do erro, cortado nos primeiros 120 caracteres (`[:120]` quer dizer "do começo até a posição 120").
- `print(a, "->", b)` imprime os valores lado a lado, separados por espaço.

A saída começa com `AnalysisException` e diz que a referência `id_franquia` é ambígua (`AMBIGUOUS_REFERENCE`).

Três soluções:

```python
# 1. apontar o lado pelo DataFrame de origem
j2.select(vendas.id_franquia, lojas.nome).show(2)

# 2. usar aliases (o jeito mais legível quando há várias tabelas)
j3 = (vendas.alias("v")
      .join(lojas.alias("l"), F.col("v.id_franquia") == F.col("l.id_franquia"))
      .select("v.id_transacao", "l.nome", F.col("l.cidade").alias("cidade_loja")))
j3.show(2)

# 3. renomear antes de juntar
j4 = vendas.join(lojas.withColumnRenamed("cidade", "cidade_loja"), "id_franquia")
print(j4.columns)
```

O que cada solução faz:

1. `vendas.id_franquia` aponta a coluna **do DataFrame `vendas`**, sem dúvida possível.
2. `vendas.alias("v")` dá um apelido ao **DataFrame inteiro** (não a uma coluna, como o `.alias` das agregações). Depois, `"v.id_franquia"` quer dizer "a coluna `id_franquia` do DataFrame apelidado de `v`". Com várias tabelas, apelidos curtos deixam o código legível.
3. `withColumnRenamed("cidade", "cidade_loja")` troca o nome da coluna antes do join, então não há conflito. `j4.columns` imprime a lista de nomes das colunas do resultado.

Repare que `lojas` e `clientes` **também** têm colunas com o mesmo nome (`cidade` está nas duas, e `nome` também). Ao juntar vendas, lojas e clientes, renomeie ou use alias logo de início.

## left, semi e anti

Na tabela real: todas as lojas, com o número de avaliações de cada uma, inclusive as que não têm nenhuma:

```python
# todas as lojas, com o número de avaliações (0 quando não há)
avaliacoes = spark.table("samples.padaria.avaliacoes")
(lojas.join(avaliacoes, "id_franquia", "left")
      .groupBy("id_franquia", "nome")
      .agg(F.count("id_avaliacao").alias("avaliacoes"))
      .orderBy("avaliacoes", "id_franquia")
      .show(4))
```

Por que dá 0 para quem não tem avaliação? No `left`, a loja sem avaliação aparece uma vez, com `id_avaliacao` nulo. E `F.count("id_avaliacao")` conta só os valores **não nulos**, então dá 0. Com `F.count("*")`, daria 1 (a linha existe). O resultado começa pelas lojas com 0 avaliações.

```python
com_avaliacao = lojas.join(avaliacoes, "id_franquia", "left_semi")     # lojas que TÊM avaliação, sem duplicar
sem_avaliacao = lojas.join(avaliacoes, "id_franquia", "left_anti")     # lojas que NÃO têm
print(com_avaliacao.count(), sem_avaliacao.count(), lojas.count())
```

A saída são três números: 17 lojas com avaliação, 3 sem avaliação e 20 lojas no total (17 + 3 = 20). O `left_semi` funciona como um filtro "existe no outro lado?": mesmo que uma loja tenha 10 avaliações, ela aparece uma vez só.

## Conferir a cardinalidade antes de juntar

**Cardinalidade** é quantas linhas existem para cada valor da chave. Se a chave se repete dos **dois** lados, o join multiplica linhas: 2 linhas de um lado com a mesma chave × 3 do outro = 6 linhas. Por isso, confira que a chave é única na tabela de cadastro (a de lojas):

```python
duplicadas = lojas.groupBy("id_franquia").count().filter("count > 1").count()
print("chaves duplicadas nas lojas:", duplicadas)
assert duplicadas == 0, "id_franquia deveria ser único em lojas"
```

O que cada parte faz:

- `lojas.groupBy("id_franquia").count()` gera uma linha por loja, com uma coluna chamada `count` (quantas vezes o id aparece).
- `.filter("count > 1")` fica só com os ids repetidos, e o último `.count()` conta quantos são.
- `assert condição, "mensagem"` confere a condição. Se ela for falsa, o Python para com um erro (`AssertionError`) e mostra a mensagem. Se for verdadeira, não faz nada.

Aqui a saída é `chaves duplicadas nas lojas: 0`, e o `assert` passa em silêncio. Um `assert` assim no seu pipeline transforma um bug silencioso (receita duplicada no painel) num erro barulhento (o job falha e alguém investiga).

## Broadcast

Lembre do módulo 1: os dados ficam espalhados entre os **executores** (os processos que trabalham em paralelo). Num join comum, os dois lados precisam ser reorganizados pela chave (shuffle), para que as linhas com a mesma chave se encontrem na mesma máquina. Isso é caro.

Quando uma tabela é **pequena**, há um atalho: o **broadcast** (transmissão). A tabela pequena é copiada inteira para todos os executores, e a grande não precisa sair do lugar: cada executor junta o seu pedaço da grande com a sua cópia da pequena.

O Spark faz isso sozinho quando a tabela pequena tem menos que o valor da configuração `spark.sql.autoBroadcastJoinThreshold` (o limite, *threshold*, de 10 MB por padrão). Você também pode forçar com `F.broadcast`. Para ver qual estratégia o Spark escolheu, use `.explain()`, que imprime o **plano** de execução em vez de rodar:

```python
(vendas.join(F.broadcast(lojas), "id_franquia")
       .groupBy("cidade")
       .agg(F.round(F.sum("valor_total"), 2).alias("receita"))
       .explain())
```

Como ler o plano: ele é uma árvore, lida de baixo para cima. Embaixo ficam as leituras das tabelas (`FileScan`). Procure as palavras `BroadcastHashJoin` (o join por broadcast) e `BroadcastExchange` (a cópia da tabela pequena para todos). Num join sem broadcast, você veria `SortMergeJoin` e dois `Exchange` (o shuffle dos dois lados).

Para ver esse outro caso, desligue o broadcast automático. `spark.conf.set(nome, valor)` muda uma configuração da sessão do Spark; aqui, o valor `-1` quer dizer "desligado". Depois de ver o plano, volte ao padrão (`10485760` bytes = 10 MB):

```python
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)          # desliga
vendas.join(clientes, "id_cliente").explain()
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10485760)    # volta para 10 MB
```

Agora o plano mostra `SortMergeJoin`, com um `Sort` e um `Exchange` para cada lado.

## Na vida real

- Em modelagem de dados, a tabela de **fatos** registra acontecimentos e cresce sem parar (vendas); a tabela de **dimensão** descreve coisas e muda pouco (lojas, clientes). Fato grande × dimensão pequena: broadcast. Fato × fato (vendas × devoluções): *sort merge join* (os dois lados são ordenados pela chave e percorridos juntos), e aí vale a pena filtrar e reduzir colunas antes.
- `crossJoin` gera o **produto cartesiano**: todas as combinações de linhas (100 linhas × 100 linhas = 10 mil). Use só de propósito (gerar combinações). Num join comum, uma condição esquecida vira cross join e o job nunca termina.

> **Pegadinha:** chaves com tipos diferentes (`int` de um lado, `string` do outro) fazem o Spark converter um dos lados por conta própria, sem avisar (a *conversão implícita*). Um texto que não vira número, como `"A-7"`, vira nulo e a linha some do join em silêncio (com o modo ANSI ligado, dá erro). Padronize o tipo das chaves na silver.

# @lesson id=py-4-2 mod=4 title="union, unionByName e montar um DataFrame a partir de vários"

## union: empilhar linhas

O join junta tabelas **lado a lado**. O `union` as **empilha**: as linhas da segunda vão para baixo das linhas da primeira, como juntar duas planilhas com as mesmas colunas numa só. Ele mantém linhas repetidas (não remove duplicatas).

O detalhe perigoso: `union` casa as colunas **pela posição** (1ª com 1ª, 2ª com 2ª), e não pelo nome. Veja:

```python
from pyspark.sql import functions as F
a = spark.createDataFrame([(1, "loja")], "id INT, canal STRING")
b = spark.createDataFrame([("online", 2)], "canal STRING, id INT")    # mesmas colunas, ordem trocada
a.union(b).show()
```

Repare no estrago: o texto `"online"` foi parar na coluna `id`, e o número `2` na coluna `canal`. O Spark não reclamou, porque conseguiu converter tudo para texto. Por isso, em código de produção, use **`unionByName`**, que casa as colunas pelo **nome**:

```python
a.unionByName(b).show()
```

Agora as duas linhas ficam certas: `1, loja` e `2, online`.

Quando um lado tem colunas que o outro não tem, `allowMissingColumns=True` (permitir colunas faltando = sim) preenche com nulo:

```python
c = spark.createDataFrame([(3, "app", "promo")], "id INT, canal STRING, cupom STRING")
a.unionByName(c, allowMissingColumns=True).show()
```

O resultado tem as colunas `id`, `canal` e `cupom`. A linha que veio de `a`, que não tinha cupom, fica com `cupom` nulo.

## Juntar muitos DataFrames

Às vezes você lê um DataFrame por fonte (uma tabela por loja, um arquivo por mês) e precisa empilhar todos. Este exemplo usa três recursos de Python. Vamos ver um de cada vez, com números simples.

**1. Lista por compreensão.** Monta uma lista repetindo uma conta para cada valor:

```python
print(list(range(1, 5)))              # range(1, 5): de 1 até 4 (o 5 fica de fora); list(...) monta a lista para imprimir
print([m * 100 for m in range(1, 5)]) # para cada m de 1 a 4, calcula m * 100
```

A saída é `[1, 2, 3, 4]` e depois `[100, 200, 300, 400]`. Leia `[m * 100 for m in range(1, 5)]` como "a lista de `m * 100` para cada `m` de 1 a 4".

**2. `lambda`.** É uma forma curta de escrever uma função pequena, sem nome, numa linha só. `lambda x, y: x + y` quer dizer "uma função que recebe `x` e `y` e devolve `x + y`".

**3. `reduce`.** Aplica uma função de dois em dois ao longo de uma lista, acumulando o resultado: primeiro junta o 1º com o 2º, depois o resultado com o 3º, e assim por diante. Ele mora no módulo `functools` do Python, por isso o `import`:

```python
from functools import reduce
print(reduce(lambda x, y: x + y, [1, 2, 3, 4]))   # ((1 + 2) + 3) + 4
```

A saída é `10`.

Agora tudo junto: uma lista com um DataFrame por mês, empilhada com `reduce` e `unionByName`:

```python
from functools import reduce

meses = [
    spark.createDataFrame([(m, float(m * 100))], "mes INT, receita DOUBLE")   # um DataFrame de 1 linha
    for m in range(1, 5)                                                       # para cada mês de 1 a 4
]
todos = reduce(lambda x, y: x.unionByName(y), meses)   # (mês1 + mês2) + mês3 + mês4
todos.show()
```

O `float(...)` converte o número em decimal (100 vira 100.0), para casar com o tipo `DOUBLE` do schema. O resultado tem 4 linhas, meses 1 a 4, com receitas de 100.0 a 400.0.

Se os dados estão em arquivos de mesmo formato numa pasta, é melhor ler a pasta inteira de uma vez (`spark.read.csv("pasta/")`): o Spark paraleliza a leitura, e o plano fica menor (uma leitura só, em vez de dezenas de unions encadeados).

## Remover duplicatas depois de empilhar

`union` mantém repetidos. Se as fontes podem se sobrepor, deduplique pela chave:

```python
lote1 = spark.createDataFrame([(1, "Ana"), (2, "Bia")], "id INT, nome STRING")
lote2 = spark.createDataFrame([(2, "Bia"), (3, "Caio")], "id INT, nome STRING")
lote1.unionByName(lote2).dropDuplicates(["id"]).orderBy("id").show()
```

A Bia está nos dois lotes. Empilhados, seriam 4 linhas; depois do `dropDuplicates(["id"])`, ficam 3: Ana, Bia e Caio.

## intersect, subtract e exceptAll

Três operações de conjunto, como nos diagramas de bolinhas da escola:

- `intersect`: linhas que estão **nos dois**.
- `subtract`: linhas que estão no primeiro e **não** no segundo, sem repetições no resultado.
- `exceptAll`: o mesmo que `subtract`, mas **respeitando repetições**: se uma linha aparece 2 vezes no primeiro e 1 vez no segundo, sobra 1 cópia dela.

```python
print(lote1.intersect(lote2).collect())    # linhas nos dois
print(lote1.subtract(lote2).collect())     # em lote1 e não em lote2 (sem duplicatas)
print(lote1.exceptAll(lote2).collect())    # idem, respeitando repetições
```

O `collect()` traz as linhas para o Python como uma lista de objetos `Row` (linha). A saída é `[Row(id=2, nome='Bia')]` no primeiro (a Bia está nos dois) e `[Row(id=1, nome='Ana')]` nos outros dois (a Ana só está no lote 1). Aqui `subtract` e `exceptAll` dão o mesmo porque não há linhas repetidas.

`subtract`/`exceptAll` nos dois sentidos é um jeito rápido de comparar duas versões de um resultado durante uma refatoração (reescrever um código sem mudar o que ele produz): se as duas diferenças vierem vazias, as versões batem.

## Na vida real

- Fontes que evoluem (um sistema novo manda uma coluna a mais) fazem o `union` falhar (número de colunas diferente) ou, pior, misturar colunas sem aviso. `unionByName(allowMissingColumns=True)` + schema final explícito com `select` é o padrão robusto.
- Para comparar DataFrames em **testes**, use `assertDataFrameEqual` (módulo 9), que mostra a diferença linha a linha.

> **Pegadinha:** `union` exige o mesmo número de colunas, mas não confere nomes. Dois DataFrames com `(id, valor)` e `(valor, id)`, ambos numéricos, viram um resultado errado sem nenhum erro.

# @module n=5 title="Dados complexos e semiestruturados" goal="Structs, arrays e maps, explode, JSON aninhado, from_json e funções de ordem superior."

Até agora toda célula de tabela guardou um valor simples: um número, um texto, uma data. Mas muitos dados chegam **aninhados**, com valores dentro de valores. Isso é comum em:

- **APIs**: os serviços que sistemas usam para conversar entre si pela internet;
- **eventos**: registros de cada clique ou compra num site ou app;
- **logs**: os "diários" que os sistemas escrevem sobre o que fizeram.

Esses dados quase sempre vêm em **JSON**, e são chamados **semiestruturados**: têm estrutura, mas ela pode variar de registro para registro. Saber navegar e achatar essas estruturas é obrigatório para quem trabalha com ingestão.

# @lesson id=py-5-1 mod=5 title="Structs, arrays, maps e JSON aninhado"

## O que é JSON

JSON é um formato de texto para guardar dados. Um evento de clique, por exemplo, poderia ser assim:

```text
{
  "evento_id": "ev-001",
  "tipo": "click",
  "usuario": {"id": 101, "nome": "Bruno", "dispositivo": {"so": "iOS"}},
  "tags": ["mobile"]
}
```

- `{ ... }` (chaves) guarda um **objeto**: pares `"nome": valor`, separados por vírgula.
- `[ ... ]` (colchetes) guarda uma **lista** de valores.
- Um valor pode ser outro objeto ou outra lista. Isso é o **aninhamento**: `usuario` tem dentro `dispositivo`, que tem dentro `so` (sistema operacional).

Quando o Spark lê JSON, ele traduz isso para três tipos de coluna:

| No JSON | No Spark | O que é |
|---|---|---|
| objeto `{...}` com campos fixos | **struct** | uma "ficha" com campos nomeados dentro de uma coluna |
| lista `[...]` | **array** | uma lista de valores do mesmo tipo |
| objeto com chaves que variam | **map** | pares chave → valor, como um dicionário |

## Ler JSON aninhado

Os eventos ficam na pasta `/Volumes/main/default/raw/eventos` (um *volume* é uma pasta de arquivos gerenciada pelo Databricks). Eles estão formatados em várias linhas, como o exemplo acima, então precisam da opção `multiLine` (várias linhas) ligada: `.option("multiLine", True)`, em que `True` quer dizer verdadeiro (sim). Por padrão, o Spark espera um JSON por linha.

```python
from pyspark.sql import functions as F
eventos = spark.read.option("multiLine", True).json("/Volumes/main/default/raw/eventos")
eventos.printSchema()
```

O `printSchema()` desenha o schema como uma árvore. Como ler:

- cada `|--` é uma coluna ou um campo; o recuo mostra o que está dentro do quê;
- `usuario: struct` é uma ficha; os campos dela (`dispositivo`, `id`, `nome`) aparecem recuados embaixo. `dispositivo` é um struct dentro de outro;
- `tags: array` é uma lista; a linha `element: string` diz que cada item da lista é um texto;
- `long` é número inteiro (grande); `string` é texto;
- `nullable = true` quer dizer que o valor pode ser nulo; `containsNull = true`, na linha `element`, quer dizer que a lista pode ter itens nulos.

## Struct: navegar com ponto

Para chegar num campo dentro de um struct, escreva o caminho separado por pontos, como um endereço: `"usuario.dispositivo.so"` é "o campo `so`, dentro de `dispositivo`, dentro de `usuario`".

```python
eventos.select(
    "evento_id",
    "tipo",
    "usuario.nome",                                         # campo nome do struct usuario
    F.col("usuario.dispositivo.so").alias("sistema"),       # dois níveis para dentro
    F.col("usuario").getField("id").alias("id_usuario"),    # o mesmo que "usuario.id"
).show()
```

O resultado é uma tabela "plana", só com valores simples: uma linha por evento, com o nome do usuário, o sistema (iOS ou Android) e o id do usuário. O `getField("id")` faz o mesmo que o caminho com ponto; ele é útil quando o nome do campo vem de uma variável.

Para "achatar" todos os campos de um struct em colunas de uma vez, use `.*` (o asterisco quer dizer "todos os campos"):

```python
eventos.select("evento_id", "usuario.*").printSchema()
```

O schema agora tem `evento_id` e, ao lado, cada campo do `usuario` virou uma coluna própria: `dispositivo`, `id` e `nome`. (O `dispositivo` continua sendo struct, porque o `.*` só abre um nível.)

E para o caminho contrário, montar um struct a partir de colunas, `F.struct`:

```python
vendas = spark.table("samples.padaria.vendas")
vendas.select("id_transacao", F.struct("produto", "quantidade", "valor_total").alias("item")).printSchema()
```

O schema mostra a coluna `item` como um struct com três campos dentro: `produto`, `quantidade` e `valor_total`.

## Array: tamanho, posição e pertinência

```python
eventos.select(
    "evento_id",
    "tags",
    F.size("tags").alias("qtd_tags"),
    F.col("tags")[0].alias("primeira"),
    F.array_contains("tags", "mobile").alias("eh_mobile"),
    F.array_join("tags", ", ").alias("tags_texto"),
).show()
```

O que cada parte faz:

- `F.size("tags")`: quantos itens a lista tem.
- `F.col("tags")[0]`: o item na posição 0, ou seja, o **primeiro**. A contagem de posições começa em **zero**: `[0]` é o primeiro, `[1]` o segundo. Se a posição não existir, o simulador devolve nulo; no Databricks atual (modo ANSI ligado), dá erro, e a alternativa segura é `F.try_element_at("tags", F.lit(1))`, que conta a partir de 1.
- `F.array_contains("tags", "mobile")`: `true` se a lista tem o valor `"mobile"`, `false` se não tem.
- `F.array_join("tags", ", ")`: junta os itens num texto só, separados por vírgula e espaço.

No resultado, o evento com tags `[promo, mobile]` tem `qtd_tags` 2, `primeira` igual a `promo`, `eh_mobile` verdadeiro e `tags_texto` igual a `promo, mobile`.

## explode: uma linha por elemento

Os pedidos têm um array de itens: cada pedido é uma linha, e a coluna `itens` guarda uma lista de structs (cada um com `id_produto`, `qtd` e `preco_unit`). Para analisar os itens (o produto mais vendido, por exemplo), cada item precisa virar uma linha.

`F.explode` faz isso: um pedido com 3 itens vira 3 linhas, uma por item, repetindo as outras colunas do pedido. Vamos em dois passos. Primeiro só o explode:

```python
pedidos = spark.read.json("/Volumes/main/default/raw/pedidos")
pedidos.select("id_pedido", "canal", F.explode("itens").alias("item")).show(5)
```

Cada linha agora tem um `item`: um struct sozinho, mostrado entre chaves só com os valores, como `{1, 3, 18.9}`: produto 1, 3 unidades, preço unitário 18.9. Os valores seguem a ordem dos campos no schema (confira com `pedidos.printSchema()`); no Databricks, o leitor de JSON põe os campos em ordem alfabética, então a ordem na tela pode ser `{1, 18.9, 3}`.

Agora o segundo passo: abrir os campos do `item` e calcular o subtotal:

```python
itens = (pedidos
    .select("id_pedido", "canal", F.explode("itens").alias("item"))    # 1º: uma linha por item
    .select(                                                          # 2º: abre os campos
        "id_pedido", "canal",
        F.col("item.id_produto").alias("id_produto"),
        F.col("item.qtd").alias("qtd"),
        F.round(F.col("item.qtd") * F.col("item.preco_unit"), 2).alias("subtotal"),   # qtd × preço
    ))
itens.show(5)
print(pedidos.count(), "pedidos ->", itens.count(), "itens")
```

O resultado tem uma linha por item, com o subtotal de cada um. A última linha imprime `24 pedidos -> 46 itens`: como vários pedidos têm mais de um item, o explode criou mais linhas do que havia pedidos.

Variações:

- `explode_outer`: mantém o pedido com lista vazia ou nula, com `NULL` no item. O `explode` comum **some** com ele.
- `posexplode`: devolve também a **posição** do elemento na lista (útil quando a ordem importa). Gera duas colunas: `pos` (a posição, a partir de 0) e `col` (o elemento).

Veja a diferença numa tabela pequena, com uma lista de dois itens, uma vazia (`[]`) e uma nula (`None` é o "nulo" do Python):

```python
t = spark.createDataFrame([(1, ["a", "b"]), (2, []), (3, None)], "id INT, tags ARRAY<STRING>")
t.select("id", F.explode("tags").alias("tag")).show()         # ids 2 e 3 somem
t.select("id", F.explode_outer("tags").alias("tag")).show()   # ids 2 e 3 ficam, com NULL
t.select("id", F.posexplode("tags")).show()                   # colunas pos e col
```

No schema, `ARRAY<STRING>` quer dizer "lista de textos". O primeiro resultado tem só as duas linhas do id 1 (`a` e `b`). O segundo tem quatro linhas: as duas do id 1 e os ids 2 e 3 com `tag` nulo. O terceiro tem as duas linhas do id 1, com `pos` 0 e 1.

## JSON dentro de uma coluna de texto

Às vezes o JSON não vem num arquivo, e sim como **texto** dentro de uma coluna. É o caso de mensagens de filas como o Kafka (um sistema que transporta eventos em tempo real) e de *payloads* (o conteúdo de uma mensagem) de API gravados como string. Para o Spark, isso é só um texto comprido: ele não enxerga os campos. Para abrir, use `F.from_json` com um schema.

Primeiro, um DataFrame com uma coluna de texto:

```python
bruto = spark.createDataFrame(
    [('{"pedido": 1, "cliente": {"nome": "Ana", "uf": "PE"}, "valor": 99.9}',),
     ('{"pedido": 2, "cliente": {"nome": "Bia", "uf": "CE"}, "valor": 15.0}',)],
    ["payload"])
bruto.printSchema()
```

Detalhes de Python neste bloco:

- O texto usa aspas **simples** por fora (`'...'`) porque o JSON de dentro usa aspas **duplas**. Assim o Python não confunde onde o texto termina.
- Cada linha é uma tupla de **um** item: `('...',)`. A vírgula antes do `)` é obrigatória: sem ela, o Python entende só um texto entre parênteses, e não uma linha de tabela.
- `["payload"]` é a lista com o nome da única coluna.

O schema mostra uma coluna só, `payload`, do tipo `string`. Agora, abrindo o JSON:

```python
schema = "pedido INT, cliente STRUCT<nome: STRING, uf: STRING>, valor DOUBLE"
(bruto
 .select(F.from_json("payload", schema).alias("p"))     # texto -> struct chamado p
 .select("p.pedido", "p.cliente.nome", "p.cliente.uf", "p.valor")
 .show())
```

No schema, `STRUCT<nome: STRING, uf: STRING>` descreve o objeto `cliente`: um struct com os campos `nome` e `uf`, os dois texto. O `from_json` lê o texto e devolve um struct, que depois navegamos com ponto. O resultado tem duas linhas e quatro colunas: `pedido`, `nome`, `uf` e `valor` (1, Ana, PE, 99.9 e 2, Bia, CE, 15.0).

Outras duas funções da família:

- `F.to_json(F.struct(...))`: o caminho inverso. Junta colunas num struct e transforma em texto JSON, para mandar a uma API ou a uma fila.
- `F.get_json_object("payload", "$.cliente.uf")`: extrai **um** campo do texto, sem schema. O caminho começa com `$`, que quer dizer "a raiz do JSON", seguido dos nomes separados por ponto. Na coluna `payload` acima, `F.get_json_object("payload", "$.cliente.uf")` devolveria `"PE"` e `"CE"`.

## Map

Um **map** guarda pares chave → valor quando as chaves variam de linha para linha. Por exemplo, as vendas de cada loja por forma de pagamento, em que uma loja pode não ter alguma das formas. Em Python, esse par se escreve com um **dicionário**: `{"pix": 10, "cartao": 3}` (chaves `{}`, cada par como `chave: valor`).

```python
m = spark.createDataFrame([(1, {"pix": 10, "cartao": 3}), (2, {"pix": 4})], "loja INT, vendas MAP<STRING, INT>")
m.select("loja", F.col("vendas")["pix"].alias("pix"), F.map_keys("vendas").alias("formas")).show()
m.select("loja", F.explode("vendas")).show()
```

O que cada parte faz:

- `MAP<STRING, INT>` no schema: um map com chaves de texto e valores inteiros.
- `F.col("vendas")["pix"]`: o valor da chave `"pix"`. Se a chave não existir naquela linha, dá nulo.
- `F.map_keys("vendas")`: a lista das chaves do map (`F.map_values` dá a lista dos valores).
- `F.explode("vendas")`: uma linha por par.

O primeiro resultado mostra a loja 1 com `pix` 10 e formas `[pix, cartao]`, e a loja 2 com `pix` 4 e formas `[pix]`. No segundo, explodir um map gera as colunas `key` (chave) e `value` (valor): três linhas, uma por par.

## Juntando as peças: achatar eventos para uma tabela silver

Uma tabela silver (a camada de dados limpos e padronizados) costuma ter só colunas simples, fáceis de consultar. Juntando tudo:

```python
silver_eventos = (eventos
    .select(
        "evento_id",
        F.to_timestamp("ts").alias("ts"),                     # texto -> data e hora
        "tipo",
        F.col("usuario.id").alias("id_usuario"),               # campo de struct
        F.col("usuario.dispositivo.so").alias("so"),           # dois níveis para dentro
        F.col("propriedades.pagina").alias("pagina"),          # campo de outro struct
        F.coalesce(F.col("tags"), F.array()).alias("tags"),    # lista nula -> lista vazia
    ))
silver_eventos.show(truncate=False)
```

O `F.coalesce(a, b)` devolve o primeiro valor que não for nulo (módulo 2). Aqui, se `tags` for nulo, vira `F.array()`, uma lista vazia. Assim quem consulta a tabela não precisa tratar dois casos (nulo e vazio). O resultado tem uma linha por evento, só com colunas simples, mais a lista de tags.

## Na vida real

- Na bronze (a camada que guarda o dado bruto, como chegou), guarde o payload como chegou. Na silver, aplique `from_json` com **schema explícito** e achate o que for consultado com frequência. Campos raros podem continuar aninhados.
- O Databricks tem o tipo `VARIANT` para JSON de schema imprevisível: guarda o JSON num formato binário eficiente e é consultado em SQL com a sintaxe `coluna:campo` (por exemplo, `payload:cliente.uf`).

> **Pegadinha:** `explode` em dois arrays na mesma linha de código (`select(F.explode("a"), F.explode("b"))`) não é permitido: só pode haver um *gerador* (função que cria linhas, como o `explode`) por select. E explodir um, depois o outro, gera o **produto cartesiano** dos dois (todas as combinações: 3 itens × 3 itens = 9 linhas). Para percorrer dois arrays em paralelo (o 1º com o 1º, o 2º com o 2º), use `F.arrays_zip("a", "b")`, que junta as listas par a par, e exploda o resultado.

# @lesson id=py-5-2 mod=5 title="Funções de ordem superior: lambda, transform, filter, aggregate e exists"

## Calcular dentro da lista, sem explodir

O `explode` multiplica as linhas. Às vezes você só quer **transformar a lista** e continuar com uma linha por pedido: por exemplo, o total de cada pedido somando os itens. Para isso existem as **funções de ordem superior**: funções que recebem **outra função** como argumento e a aplicam em cada item da lista.

Essa "outra função" é escrita com `lambda`.

## lambda: uma função de uma linha

`lambda` cria uma função pequena, sem nome, numa linha só:

```text
lambda x: x * 10
```

Leia assim: "uma função que recebe `x` e devolve `x * 10`". O que vem antes dos dois-pontos são as entradas; o que vem depois é o resultado. Com duas entradas: `lambda acc, x: acc + x`.

Nas funções de ordem superior, o `x` representa **cada item da lista**, um de cada vez. Você escreve o que fazer com um item, e o Spark aplica em todos. Por dentro, a lambda é traduzida para uma expressão do Spark e roda no motor, distribuída, e não no Python.

## Uma função de cada vez, numa lista de números

Para começar, uma lista simples de números:

```python
from pyspark.sql import functions as F
nums = spark.createDataFrame([(1, [1, 5, 10])], "id INT, n ARRAY<INT>")
nums.show()
```

Uma linha, com a lista `[1, 5, 10]` na coluna `n`.

### `F.transform(lista, função)`

**Para que serve:** aplicar a função em cada item e devolver a lista nova, do mesmo tamanho.

```python
nums.select(F.transform("n", lambda x: x * 10).alias("vezes_10")).show()
```

Resultado: `[10, 50, 100]`.

### `F.filter(lista, condição)`

**Para que serve:** ficar só com os itens em que a condição é verdadeira.

```python
nums.select(F.filter("n", lambda x: x > 3).alias("maiores_que_3")).show()
```

Resultado: `[5, 10]`. O 1 saiu porque não é maior que 3.

### `F.exists(lista, condição)`

**Para que serve:** responder "algum item cumpre a condição?". Devolve `true` ou `false`. (A irmã `F.forall` responde "todos cumprem?".)

```python
nums.select(F.exists("n", lambda x: x > 7).alias("tem_maior_que_7")).show()
```

Resultado: `true`, por causa do 10.

### `F.aggregate(lista, valor_inicial, função)`

**Para que serve:** reduzir a lista a um valor só, como uma soma.

**Como funciona:** começa com o `valor_inicial` num "acumulador" (`acc`) e passa por cada item, atualizando o acumulador com a função. Para somar `[1, 5, 10]` começando de 0: 0 + 1 = 1; 1 + 5 = 6; 6 + 10 = 16.

```python
nums.select(F.aggregate("n", F.lit(0), lambda acc, x: acc + x).alias("soma")).show()
```

Resultado: `16`. O valor inicial vai dentro de `F.lit(...)` (um valor constante, módulo 1), porque o Spark precisa dele como coluna.

## Nos pedidos: listas de structs

Nos pedidos, cada item da lista é um struct. Dentro da lambda, `i["qtd"]` pega o campo `qtd` do item `i` (os colchetes com o nome do campo funcionam como o ponto em `"item.qtd"`).

```python
pedidos = spark.read.json("/Volumes/main/default/raw/pedidos")
pedidos.select(
    "id_pedido",
    "itens",
    # a lista só com o id de cada produto
    F.transform("itens", lambda i: i["id_produto"]).alias("produtos"),
    # soma de qtd × preço de cada item, começando de 0.0
    F.aggregate("itens", F.lit(0.0), lambda acc, i: acc + i["qtd"] * i["preco_unit"]).alias("total_calculado"),
).show(4, truncate=False)
```

O resultado tem uma linha por pedido (sem explodir). `produtos` é a lista dos ids, e `total_calculado` é a soma dos subtotais dos itens. O valor inicial é `0.0` (e não `0`) porque o resultado tem casas decimais: o acumulador precisa começar do mesmo tipo.

Repare que um dos totais aparece como `56.699999999999996` em vez de `56.7`. Não é erro do Spark: números com vírgula do tipo `double` são guardados em binário, e alguns valores, como 18,9, não têm representação exata. Para mostrar ou gravar valores de dinheiro, use `F.round(..., 2)` ou o tipo `decimal`.

As outras duas funções, com condições sobre os campos do item:

```python norun
pedidos.select(
    "id_pedido",
    # só os itens com 2 unidades ou mais
    F.filter("itens", lambda i: i["qtd"] >= 2).alias("itens_multiplos"),
    # algum item custa mais de 50?
    F.exists("itens", lambda i: i["preco_unit"] > 50).alias("tem_item_caro"),
).show(4, truncate=False)
```

No Databricks, o pedido 1001 (um item com 3 unidades a 18.9) fica com `itens_multiplos` contendo esse único item e `tem_item_caro` falso; o pedido 1002 (um item com 1 unidade a 58.0) fica com `itens_multiplos` vazio (`[]`) e `tem_item_caro` verdadeiro. Este bloco não roda no simulador do app, que ainda não avalia comparações com campos de struct dentro da lambda.

## Na vida real

- Prefira funções de ordem superior a `explode` + `groupBy` quando o cálculo é **por linha** (o total de cada pedido): não há shuffle e o número de linhas não muda.
- Prefira essas funções também a uma UDF (função Python sua, aplicada linha a linha, assunto do módulo 6): a lambda aqui vira expressão nativa do Spark e roda muito mais rápido.

> **Pegadinha:** a lambda de `F.transform` recebe uma **coluna**, e não um valor Python. Por isso funcionam operadores (`*`, `>`, `+`) e funções `F.`, mas não funções do próprio Python, como `round(i["qtd"])`, nem um `if` (o "se" do Python). Para condicionais, use `F.when(...)` dentro da lambda.
# @module n=6 title="UDFs, SQL e Python juntos" goal="Quando escrever UDFs, por que são lentas, alternativas nativas, pandas UDF, views temporárias e o que nunca fazer no driver."

O PySpark mistura dois mundos que rodam em programas diferentes:

- o **motor do Spark**, escrito para a **JVM** (*Java Virtual Machine*, o ambiente que roda programas em Java e Scala). É ele que lê, filtra, agrupa e junta os dados, de forma otimizada e distribuída pelas máquinas do cluster;
- o **Python**, onde você escreve o código. Na maior parte do tempo, o Python só **descreve** o que fazer, e quem trabalha é o motor.

Saber onde cada linha de código roda é a diferença entre um job de 2 minutos e um de 2 horas. Este módulo mostra os dois casos em que o Python passa a trabalhar de verdade (UDFs e dados trazidos para o driver) e como evitar que isso vire um gargalo.

# @lesson id=py-6-0 mod=6 title="O Python das UDFs: def, if, return, None e lambda"

Uma UDF é uma função Python que você mesmo escreve. Esta lição é uma **revisão rápida** do que o módulo 1 ensinou (`def`, `if`, `return`, `lambda`) e acrescenta três peças novas que as UDFs usam: o teste `is None`, o `if` numa linha só e o símbolo `@` (decorador). Os exemplos rodam sem Spark nenhum.

## Revisão: `def` e `return`

Uma função é como uma receita de bolo: tem nome, recebe ingredientes (os **parâmetros**) e devolve um resultado.

```python
def dobro(numero):          # def cria a função dobro, com o parâmetro numero
    return numero * 2       # return devolve o resultado

print(dobro(5))             # chama a função com numero = 5
print(dobro(1.5))
```

Lembre: os dois-pontos depois de `def` são obrigatórios, e o recuo de 4 espaços marca o que pertence à função. Você verá `10` e `3.0`, um em cada linha.

## Novo: testar se não veio valor, com `is None`

Você já conhece o `None`, o "valor nenhum" do Python, que vira `NULL` no Spark. Para **perguntar** se um valor é `None`, escreva `valor is None` (lê-se "valor é nada"). O resultado é `True` ou `False`, como numa comparação.

```python
def faixa(valor):
    if valor is None:        # se não veio valor nenhum...
        return None          # ...devolve "nada" também
    if valor >= 150:         # senão, compara
        return "alto"
    else:
        return "baixo"

print(faixa(200))
print(faixa(30))
print(faixa(None))
```

Você verá `alto`, `baixo` e `None`. Repare que a função termina no primeiro `return` que alcançar: com `None`, ela nem chega à comparação `valor >= 150`, que daria erro (não dá para comparar "nada" com um número).

## Novo: o `if` numa linha só

O Python tem uma forma curta de escolher entre dois valores: `A if condição else B` (lê-se "A, se a condição for verdadeira; senão, B"). Dá para encaixar uma dentro da outra, entre parênteses:

```python
valor = 80
print("alto" if valor >= 150 else "baixo")
print("alto" if valor >= 150 else ("médio" if valor >= 50 else "baixo"))   # três faixas
```

Você verá `baixo` na primeira linha e `médio` na segunda (80 não chega a 150, mas passa de 50).

## Revisão: `lambda`

`lambda` cria uma função curta sem `def`: antes dos dois-pontos ficam os parâmetros; depois, o valor devolvido (o `return` fica implícito). Ela combina bem com o `if` de uma linha:

```python
triplo = lambda n: n * 3                       # o mesmo que: def triplo(n): return n * 3
print(triplo(4))

faixa_curta = lambda v: None if v is None else ("alto" if v >= 150 else "baixo")
print(faixa_curta(170), faixa_curta(None))
```

Você verá `12` e depois `alto None`. A trilha já usou `lambda` com `F.transform` no módulo 5; aqui ela vai servir para registrar UDFs.

## Novo: o `@` antes de uma função (decorador)

Uma linha que começa com `@`, logo acima de um `def`, é um **decorador**. Ele pega a função que acabou de ser criada, "embrulha" com um comportamento extra e guarda o embrulho no mesmo nome. Daí em diante, quem chamar aquele nome usa a versão embrulhada.

Na próxima lição, `@F.udf(...)` embrulha uma função Python comum para que o Spark consiga aplicá-la a uma coluna inteira. Você não precisa saber criar decoradores, só reconhecer o símbolo e saber que ele muda o que o nome faz.

## Na vida real

- Funções pequenas, com nome claro e uma responsabilidade só, são mais fáceis de testar. O módulo 9 volta a isso.
- `lambda` é ótima para uma linha. Se a lógica precisar de vários `if`, use `def`: fica mais legível.

> **Pegadinha:** `valor == None` até funciona no Python puro, mas o jeito correto é `valor is None`. E não confunda com colunas do Spark: lá o teste de nulo é `F.col("x").isNull()`, como visto no módulo 1.

# @lesson id=py-6-1 mod=6 title="UDFs: quando usar, quanto custam e o que usar no lugar"

## O que é uma UDF

Uma **UDF** (*user-defined function*, função definida pelo usuário) é uma função Python **escrita por você** que o Spark aplica a cada linha de uma coluna. É como contratar um ajudante para conferir ficha por ficha de um fichário: funciona para qualquer regra, mas é uma ficha de cada vez.

Vamos criar uma UDF que classifica cada venda em "alto", "médio" ou "baixo":

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")

@F.udf(returnType="string")      # transforma a função abaixo numa UDF que devolve texto
def faixa_udf(valor):            # valor = o conteúdo da coluna em uma linha
    if valor is None:            # linha sem valor: devolve nulo
        return None
    return "alto" if valor >= 150 else ("médio" if valor >= 50 else "baixo")

vendas.select("valor_total", faixa_udf("valor_total").alias("faixa")).show(4)
```

O que cada parte faz:

- `@F.udf(returnType="string")` é o decorador (visto na lição anterior). Ele avisa o Spark que `faixa_udf` é uma UDF e que o resultado é do tipo `string` (texto).
- O corpo da função é Python puro: `if`, `is None`, `return` e o `if` de uma linha.
- `faixa_udf("valor_total")`: repare que aqui você **não** passa um número, e sim o **nome da coluna**. Por causa do decorador, `faixa_udf` virou uma função de colunas: ela recebe a coluna e devolve uma coluna nova. Na hora de rodar, o Spark chama a função original **uma vez por linha**, e em cada chamada `valor` é o número daquela linha.
- `.alias("faixa")` batiza a coluna nova de `faixa`.
- `.show(4)` mostra só as 4 primeiras linhas.

Você verá uma tabela com 4 linhas e as colunas `valor_total` e `faixa`. Nessas primeiras linhas os valores ficam abaixo de 150, então só aparecem "médio" e "baixo".

**Sempre declare o `returnType`.** Sem ele, o Spark assume `string`, e um número calculado pela UDF chega como texto. Outros tipos comuns: `"int"` (inteiro), `"double"` (número com casas decimais), `"boolean"` (verdadeiro ou falso), `"date"`.

## Por que UDFs são lentas

Lembre da introdução do módulo: o motor do Spark roda na JVM, e a sua função roda em Python. As linhas viajam entre os dois assim:

1. O dado sai do motor do Spark e é **serializado** (convertido em bytes num formato que o outro programa entende, como empacotar algo para mandar pelo correio).
2. Os bytes vão para um **processo Python** que o executor abre ao lado dele.
3. O Python desempacota, roda a sua função **uma vez para cada linha** e empacota as respostas.
4. As respostas voltam ao motor, que desempacota de novo.

Além disso, o **otimizador** do Spark (o *Catalyst*, a parte que reorganiza o seu plano para rodar mais rápido) **não enxerga dentro** da UDF. Para ele, é uma caixa-preta. No módulo 1 você viu que o Spark consegue, por exemplo, filtrar antes para ler menos linhas; com uma condição escondida dentro de uma UDF, ele não sabe o que ela faz e não consegue fazer esse tipo de troca.

A mesma lógica com funções nativas (as que já vêm no `F`) roda inteira no motor. Você já viu `F.when` no módulo 1:

```python
faixa_nativa = (F.when(F.col("valor_total") >= 150, "alto")     # se >= 150, "alto"
                 .when(F.col("valor_total") >= 50, "médio")     # senão, se >= 50, "médio"
                 .otherwise("baixo"))                           # senão, "baixo"
vendas.select("valor_total", faixa_nativa.alias("faixa")).show(4)
```

Os parênteses em volta de tudo só servem para poder quebrar a expressão em várias linhas. O resultado é **idêntico** ao da UDF: as mesmas 4 linhas, com as mesmas faixas. A diferença é que aqui nada sai do motor.

Regra prática: **procure primeiro em `pyspark.sql.functions`** (o módulo que você importa como `F`). Há mais de 400 funções: texto, **regex** (expressões regulares, padrões para buscar em texto), datas, arrays, JSON, **hash** (uma "impressão digital" numérica de um valor), matemática, estatística. Use UDF só quando a lógica realmente não existe nativa: uma biblioteca Python específica ou um algoritmo próprio.

## Tratar nulos e erros dentro da UDF

Quando a célula está vazia (`NULL`), a UDF recebe `None`. Se a função não tratar esse caso, o Python lança uma **exceção** (um erro que interrompe a execução) e o job inteiro falha no meio, às vezes depois de horas.

Esta UDF conta quantos dígitos há num texto:

```python
@F.udf("int")                                  # forma curta: o primeiro argumento já é o returnType
def digitos(texto):
    if texto is None:                          # sem este if, None quebraria o job
        return None
    return sum(ch.isdigit() for ch in texto)   # conta os caracteres que são dígitos

teste = spark.createDataFrame([("a1b22",), (None,)], "s STRING")   # 2 linhas, 1 coluna de texto
teste.select("s", digitos("s").alias("n")).show()
```

O que cada parte faz:

- `@F.udf("int")`: o mesmo que `returnType="int"`. A UDF devolve um inteiro.
- `ch.isdigit()` é um método de texto: responde `True` se o caractere `ch` é um dígito de 0 a 9, e `False` se não é.
- `ch.isdigit() for ch in texto` é a mesma ideia da list comprehension do módulo 2, só que sem colchetes: percorre o texto letra por letra (`ch` é cada caractere) e produz um `True` ou `False` para cada uma. Esse `for` escrito dentro dos parênteses não leva dois-pontos nem recuo.
- `sum(...)` é o `sum` do **Python** (não o `F.sum` do Spark): soma os valores que recebe. No Python, `True` vale 1 e `False` vale 0, então a soma é a quantidade de dígitos.
- `("a1b22",)`: a vírgula antes do parêntese final é o jeito do Python de escrever uma **tupla** (uma linha) com um item só. Sem a vírgula, seria só um texto entre parênteses.
- `"s STRING"` é o schema em forma de texto: uma coluna `s` do tipo texto.

Você verá duas linhas: `a1b22` com `n = 3` (os dígitos 1, 2 e 2), e `NULL` com `n = NULL`, sem erro.

## Registrar para usar em SQL

Uma UDF criada com `@F.udf` só existe no Python. Para chamá-la dentro de uma consulta SQL, **registre** com um nome:

```python
spark.udf.register(
    "faixa_py",                                                         # 1) nome que o SQL vai usar
    lambda v: None if v is None else ("alto" if v >= 150 else "baixo"),  # 2) a função (uma lambda)
    "string")                                                           # 3) o tipo do resultado

spark.sql("""
    SELECT faixa_py(valor_total) AS faixa,   -- chama a UDF registrada
           count(*) AS n                     -- conta as linhas de cada grupo
    FROM samples.padaria.vendas
    GROUP BY 1                               -- agrupa pela 1ª coluna do SELECT (a faixa)
""").show()
```

O que cada parte faz:

- `spark.udf.register(nome, função, tipo)` recebe três coisas, nessa ordem.
- `spark.sql("""...""")` roda uma consulta SQL. As **três aspas** permitem escrever um texto em várias linhas.
- `--` começa um comentário **dentro do SQL**, como o `#` no Python.
- `GROUP BY` é o `groupBy` do SQL: forma um grupo para cada valor diferente. `GROUP BY 1` é um atalho: agrupar pela **primeira** coluna do `SELECT` (a faixa), sem repetir a expressão.
- `count(*)` é o `F.count("*")` do módulo 3: conta as linhas de cada grupo. `AS n` dá o nome `n` à coluna.

Você verá uma linha por faixa com a quantidade de vendas em cada uma: `alto` com 65 e `baixo` com 335, nos dados de exemplo. Não há `médio` porque esta lambda só tem duas faixas. A ordem das linhas pode variar, porque não há `ORDER BY` (o `orderBy` do SQL).

Uma UDF registrada assim é **de sessão**: só existe enquanto o seu notebook está conectado ao Spark (a sessão, a mesma do `spark`). Para uma regra compartilhada entre equipes no Unity Catalog, há duas opções melhores:

- uma **função SQL** (`CREATE FUNCTION nome(v DOUBLE) RETURNS STRING RETURN CASE ... END`). O corpo é SQL puro, então o otimizador o copia para dentro da consulta (*inline*) e ele roda rápido como uma função nativa;
- uma **função Python governada** (`CREATE FUNCTION ... LANGUAGE PYTHON`). É Python, com o custo de UDF, mas fica guardada no catálogo, com permissões controladas pelo Unity Catalog.

```sql norun
-- exemplo de função SQL no Unity Catalog (ilustração)
CREATE OR REPLACE FUNCTION main.default.faixa_sql(v DOUBLE)
RETURNS STRING
RETURN CASE WHEN v >= 150 THEN 'alto' WHEN v >= 50 THEN 'médio' ELSE 'baixo' END;

SELECT valor_total, main.default.faixa_sql(valor_total) AS faixa FROM samples.padaria.vendas LIMIT 4;
```

O que cada parte faz:

- `CREATE OR REPLACE FUNCTION` cria a função, ou substitui a antiga se já existir uma com o mesmo nome.
- `main.default.faixa_sql` é o endereço completo, como o de uma tabela: catálogo `main`, schema `default`, função `faixa_sql`.
- `(v DOUBLE)` é o parâmetro: um número decimal chamado `v`.
- `RETURNS STRING` declara o tipo do resultado (texto); `RETURN ...` diz o que devolver. Repare: um tem **S** no fim, o outro não.
- O `CASE WHEN` é o mesmo "se/senão" do SQL que você viu com `F.expr` no módulo 1.
- `LIMIT 4` fica só com 4 linhas; o `;` separa um comando SQL do seguinte.

No Databricks, a consulta mostraria as mesmas 4 linhas e faixas da UDF do começo da lição.

## pandas UDF: a versão vetorizada

**pandas** é a biblioteca Python mais usada para tabelas na memória de um computador. Uma **Series** do pandas é uma coluna inteira de valores, guardada junto.

Uma **pandas UDF** recebe um **lote** de valores (milhares de linhas de uma vez) como uma `pandas.Series` e devolve outra Series do mesmo tamanho. Dois ganhos:

- os dados viajam entre a JVM e o Python em formato **colunar** (coluna por coluna, e não linha por linha) com o **Apache Arrow**, um formato feito para essa troca, quase sem custo de empacotar;
- a função roda **uma vez por lote**, e não uma vez por linha. Isso se chama **vetorizar**: fazer a conta na coluna inteira de uma vez.

O resultado costuma ser muitas vezes mais rápido que a UDF comum:

```python norun
import pandas as pd                                 # importa o pandas com o apelido pd
from pyspark.sql.functions import pandas_udf

@pandas_udf("double")                               # devolve números decimais
def com_imposto(valores: pd.Series) -> pd.Series:   # recebe uma Series, devolve uma Series
    return (valores * 1.12).round(2)                # multiplica a coluna inteira de uma vez

vendas.select("valor_total", com_imposto("valor_total").alias("com_imposto")).show(3)
```

O que cada parte faz:

- `import pandas as pd` carrega o pandas e o chama de `pd`, do mesmo jeito que o PySpark é carregado como `F`.
- `valores: pd.Series` e `-> pd.Series` são **anotações de tipo**: dizem que a função recebe e devolve uma Series. Numa pandas UDF elas são necessárias: no Spark atual, é por elas que o Spark sabe que tipo de pandas UDF você escreveu.
- `valores * 1.12` multiplica **todos** os valores do lote de uma só vez; `.round(2)` arredonda para 2 casas.

No Databricks, você veria 3 linhas com `valor_total` e o valor com 12% a mais.

Há também duas variações para casos maiores:

- `applyInPandas`: roda uma função pandas para cada **grupo** de um `groupBy` (útil para calcular uma previsão de vendas separada para cada loja, por exemplo);
- `mapInPandas`: roda uma função pandas sobre os lotes de cada partição, podendo devolver um número diferente de linhas.

> **No simulador:** pandas e Arrow não existem aqui, então pandas UDFs não rodam. No Databricks, funcionam em qualquer cluster.

## Na vida real

- Em code review (a revisão do código por um colega antes de ir para produção), toda UDF é questionada: "não tem função nativa para isso?". Na maioria das vezes, tem.
- Se precisar de UDF, prefira pandas UDF, e meça. Na Spark UI (a tela que mostra jobs, stages e tempos), as etapas `BatchEvalPython` (UDF comum) e `ArrowEvalPython` (pandas UDF) mostram quanto tempo foi gasto no Python.

> **Pegadinha:** o otimizador trata UDFs como **determinísticas**, isto é, supõe que a mesma entrada sempre gera a mesma saída. Por isso ele pode chamá-las mais de uma vez por linha ou mudar a ordem das chamadas. Uma UDF que gera número aleatório ou chama uma API externa (um serviço de outro sistema, acessado pela rede) precisa ser marcada com `.asNondeterministic()` (por exemplo, `minha_udf = minha_udf.asNondeterministic()`). E chamar uma API linha a linha quase sempre é má ideia: são milhões de requisições.

# @lesson id=py-6-2 mod=6 title="Python e SQL juntos, e o que nunca fazer no driver"

## Passar de um para o outro

Uma **view** é uma consulta com nome, que você usa como se fosse uma tabela, mas que não guarda dados próprios. Uma **view temporária** existe só enquanto a sua sessão (o notebook conectado) estiver ativa e só você a enxerga.

Com ela, um DataFrame do Python vira algo que o SQL consegue consultar:

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")

# 1) Python: filtra só o pix e dá o nome "vendas_pix" ao resultado
vendas.filter("forma_pagamento = 'pix'").createOrReplaceTempView("vendas_pix")

# 2) SQL: consulta a view como se fosse uma tabela
por_produto = spark.sql("""
    SELECT produto,
           count(*) AS vendas,                     -- quantas vendas
           round(sum(valor_total), 2) AS receita   -- soma dos valores, com 2 casas
    FROM vendas_pix
    GROUP BY produto
""")

# 3) Python de novo: ordena pela receita, da maior para a menor
por_produto.orderBy(F.desc("receita")).show(3)
```

O que cada parte faz:

- `createOrReplaceTempView("vendas_pix")` cria a view (ou substitui, se já existir uma com esse nome).
- `spark.sql(...)` devolve um **DataFrame** comum, então dá para continuar em Python.
- No SQL: `GROUP BY produto` forma um grupo por produto (o `groupBy` do SQL, visto na lição anterior); `count(*)` conta as vendas de cada grupo; `sum(valor_total)` soma os valores; `round(..., 2)` arredonda para 2 casas (leia de dentro para fora: primeiro soma, depois arredonda); `AS` dá nome à coluna; `--` começa um comentário.
- `F.desc("receita")` pede ordem decrescente (do maior para o menor).

Você verá os 3 produtos que mais faturaram no pix, com o número de vendas e a receita de cada um.

Use SQL para a parte que fica mais clara em SQL (agregações e funções de janela, por exemplo) e volte para o Python para o resto. Misturar não custa nada: tudo vira **um plano só**, que o otimizador analisa inteiro antes de rodar.

## Parâmetros, nunca concatenação

Muitas vezes um valor da consulta vem de uma variável Python. O jeito seguro é usar um **marcador** no SQL e passar o valor à parte:

```python
minimo = 100
seguro = spark.sql(
    "SELECT count(*) AS n FROM samples.padaria.vendas WHERE valor_total >= :minimo",
    args={"minimo": minimo})
seguro.show()
```

O que cada parte faz:

- `WHERE condição` é o filtro do SQL (o `filter` do Python): só passam as linhas em que a condição é verdadeira.
- `:minimo` (dois-pontos + nome) é o marcador: um lugar reservado na consulta.
- `args={"minimo": minimo}` é um **dicionário** (módulo 1), passado como argumento nomeado. A chave `"minimo"` diz qual marcador preencher; o valor é o da variável `minimo` (100).

Você verá uma tabela de uma linha e uma coluna `n`, com quantas vendas têm valor de pelo menos 100 (nos dados de exemplo, `122`).

Por que não montar o texto direto? Uma **f-string** (um texto com `f` antes das aspas) encaixa o valor de uma variável onde houver `{nome}`. Parece prático, mas veja o que acontece quando o valor vem de fora (de um formulário, de um arquivo):

```python
entrada = "pix' OR '1'='1"        # alguém digitou isto no lugar de uma forma de pagamento
consulta = f"SELECT * FROM samples.padaria.vendas WHERE forma_pagamento = '{entrada}'"
print(consulta)                   # só mostra o texto; não executa
```

`SELECT *` quer dizer "todas as colunas". Você verá a consulta montada com `WHERE forma_pagamento = 'pix' OR '1'='1'`. Veja o que aconteceu:

- Em SQL, um texto fica entre aspas simples. O apóstrofo que a pessoa digitou depois de `pix` **fechou** o texto antes da hora, e o resto virou comando.
- `OR` é o "ou" do SQL: basta um dos lados ser verdadeiro.
- `'1'='1'` é sempre verdadeiro. Então a condição inteira vale para **todas** as linhas, e não só para o pix.

O texto digitado mudou a lógica da consulta. Isso se chama **SQL injection** (injeção de SQL). Além do risco, um valor com aspas, como `D'Ávila`, quebra a consulta. Com `args`, o valor é sempre tratado como dado, nunca como código.

## O que roda no driver (e pode derrubá-lo)

Lembre do módulo 1: o **driver** é **uma** máquina, que coordena; os **executores** processam os dados em paralelo. Estas operações trazem dados dos executores para o driver:

| Operação | Traz para o driver |
|---|---|
| `collect()` | todas as linhas |
| `toPandas()` | todas as linhas, como uma tabela pandas |
| `take(n)`, `head(n)`, `first()` | n linhas (seguro se n for pequeno) |
| `count()` | só um número (seguro) |
| `show()`, `display()` | algumas linhas (seguro) |

Se o que chega for maior que a memória do driver, ele cai (`OutOfMemoryError`, falta de memória).

Padrão **errado** (lógica linha a linha no driver):

```python norun
total = 0                                  # começa a soma em zero
for linha in vendas.collect():             # traz TODAS as linhas para uma máquina e passa por cada uma
    if linha.forma_pagamento == "pix":     # lê a coluna forma_pagamento desta linha
        total += linha.valor_total         # += soma ao total o valor desta linha
```

`for linha in ...:` repete o bloco recuado para cada item; a cada volta, `linha` é uma linha (um objeto `Row`, visto no módulo 1). Funciona, mas todo o trabalho acontece numa máquina só, e os executores ficam parados.

Padrão **certo** (o cálculo roda distribuído, só o resultado volta):

```python
total = (vendas
         .filter("forma_pagamento = 'pix'")    # executores filtram
         .agg(F.sum("valor_total"))            # executores somam; sobra 1 linha com 1 coluna
         .first()[0])                          # traz essa linha e pega o 1º valor
print(round(total, 2))
```

O que cada parte faz:

- `.agg(F.sum("valor_total"))` soma a coluna inteira, sem `groupBy`: o resultado é um DataFrame de uma linha só.
- `.first()` traz essa única linha para o Python.
- `[0]` pega o item da **posição 0** da linha. No Python, a contagem de posições começa em zero: `[0]` é o primeiro, `[1]` o segundo.
- `round(total, 2)` é o `round` do **Python** (para um número comum), não o `F.round` (para colunas).

Você verá um único número: a receita total do pix (`11634.0` nos dados de exemplo). É o mesmo resultado do loop, mas só um número viajou até o driver.

## Coletar para controlar o fluxo, não para processar

Trazer **pouca** coisa para o driver é normal e útil: uma lista curta de valores para decidir o que fazer em seguida, ou um número para decidir se o pipeline (a sequência de passos que processa os dados) continua.

```python
# 1) Lista das formas de pagamento distintas (são poucas, então é seguro coletar)
formas = [r.forma_pagamento for r in vendas.select("forma_pagamento").distinct().collect()]
print(formas)

# 2) Uma checagem: se houver venda com valor zero ou negativo, para tudo com erro
qtd_invalidas = vendas.filter("valor_total <= 0").count()
if qtd_invalidas > 0:
    raise ValueError(f"{qtd_invalidas} vendas com valor inválido")
print("validação ok")
```

O que cada parte faz:

- `[r.forma_pagamento for r in ...]` é uma **list comprehension**: monta uma lista nova pegando, de cada linha `r`, só o campo `forma_pagamento`. Os colchetes `[ ]` indicam uma lista.
- `.distinct()` deixa só valores diferentes, então a lista tem uma entrada por forma de pagamento.
- `raise ValueError(...)` lança um erro de propósito e interrompe o notebook (ou o job). A mensagem usa uma f-string para incluir a quantidade.

Você verá uma lista com as 3 formas de pagamento (`pix`, `dinheiro` e `cartao`, numa ordem que pode variar) e, como não há vendas inválidas nesses dados, a frase `validação ok`.

## Na vida real

- Um `toPandas()` em dado bruto é a causa número 1 de "o driver morreu" (*Driver is temporarily unavailable*, o driver está temporariamente indisponível). Agregue antes.
- Em notebooks de produção, cada `display()` e `show()` no meio do pipeline é uma **ação**, e cada ação roda o plano de novo. Deixe só os que você precisa para depurar.

> **Pegadinha:** loops Python que chamam `spark.sql` ou `df.filter(...).count()` para cada valor (uma consulta por loja, por dia) disparam centenas de jobs pequenos, um por volta do loop. Quase sempre dá para resolver com **um** `groupBy`: em vez de `for loja in lojas: vendas.filter(...).count()`, use `vendas.groupBy("id_franquia").count()`, que conta todas as lojas num job só.

# @module n=7 title="Desempenho: partições, shuffle, cache e AQE" goal="Ler o plano, controlar partições, evitar shuffle, broadcast, skew, cache e boas práticas de escrita."

Desempenho em Spark é, quase sempre, sobre três coisas:

- **ler menos**: filtrar e escolher colunas cedo, para o Spark nem trazer o que não precisa;
- **mover menos**: evitar *shuffle* (embaralhamento: os dados trocam de máquina pela rede, que é a parte mais lenta);
- **dividir bem** o trabalho entre as tarefas, para nenhuma ficar com muito mais que as outras.

# @lesson id=py-7-1 mod=7 title="Partições, shuffle, repartition e coalesce"

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
```

## Quantas partições e como os dados se dividem

Relembrando: uma **partição** é um pedaço dos dados, e cada **tarefa** processa uma partição. Vamos ver quantos pedaços a tabela tem e quantas linhas há em cada um:

```python
print("partições na leitura:", vendas.rdd.getNumPartitions())

(vendas
 .groupBy(F.spark_partition_id().alias("particao"))   # agrupa as linhas pelo número da partição
 .count()                                             # conta as linhas de cada grupo
 .orderBy("particao")                                 # ordena pelo número da partição
 .show())
```

O que cada parte faz:

- `vendas.rdd.getNumPartitions()` informa quantas partições o DataFrame tem. O `.rdd` dá acesso à estrutura interna mais antiga do Spark (o *RDD*); aqui ele serve só para essa consulta. Lembre do aviso do módulo 1: `.rdd` funciona no simulador e em clusters clássicos, mas não em serverless.
- `F.spark_partition_id()` é uma coluna que diz em que partição cada linha está (0, 1, 2...).
- `groupBy` aceita uma expressão, e não só um nome de coluna: aqui agrupamos pelo número da partição.

Você verá `partições na leitura: 4` e uma tabela com 4 linhas (partições 0 a 3) e a contagem de linhas de cada uma. As contagens são parecidas, mas não iguais. Partições equilibradas significam tarefas de duração parecida.

Regras práticas para o número de partições:

- **Muito poucas**: pouco paralelismo, e cada tarefa precisa de muita memória.
- **Demais**: o custo de agendar milhares de tarefas minúsculas passa a dominar.
- Uma referência comum: partições de **100 a 200 MB**, e pelo menos 2 a 3 vezes o número de **núcleos** do cluster (cada núcleo de processador roda uma tarefa por vez).

## O shuffle e o `spark.sql.shuffle.partitions`

Toda operação que precisa juntar linhas de mesma chave que estão em máquinas diferentes faz shuffle: `groupBy`, `join`, `distinct`, funções de janela e `orderBy`. A saída do shuffle é dividida em `spark.sql.shuffle.partitions` partições: **200** por padrão.

Esse nome é uma **configuração** do Spark (um ajuste com nome e valor). `spark.conf.get("nome")` lê o valor atual:

```python
print(spark.conf.get("spark.sql.shuffle.partitions"))   # partições depois de um shuffle
print(spark.conf.get("spark.sql.adaptive.enabled"))     # o AQE está ligado?
```

Você verá `200` e `true`.

O **AQE** (*Adaptive Query Execution*, execução adaptativa de consultas) é um recurso que reajusta o plano **durante** a execução. Com ele ligado (o padrão no Databricks), o Spark junta as partições pequenas depois do shuffle (*coalesce partitions*), então as 200 viram o número que faz sentido para o volume real. Em clusters antigos ou configurados sem AQE, ajustar esse número era tarefa manual.

## repartition: redistribuir (com shuffle)

`repartition(n, "coluna")` redistribui as linhas em `n` partições, usando a coluna como chave. A partição de cada linha é escolhida por **hash**: o Spark calcula um número a partir do valor da coluna e usa esse número para decidir o destino. Valores iguais sempre vão para a mesma partição.

```python
por_hash = vendas.repartition(4, "forma_pagamento")
print(por_hash.rdd.getNumPartitions())
por_hash.groupBy(F.spark_partition_id().alias("particao")).count().orderBy("particao").show()
```

Você verá `4` e, na tabela, só as partições que receberam alguma linha: as vazias não aparecem. São 3 formas de pagamento distribuídas em 4 partições, e nada garante uma forma por partição. No simulador, por exemplo, só 2 partições recebem linhas: uma delas ficou com duas formas de pagamento, e as outras duas ficaram vazias. Se uma chave dominar os dados, a partição dela fica enorme: isso é **skew** (desequilíbrio).

`repartition(n)` **sem** coluna distribui de forma circular (*round robin*: uma linha para cada partição, em rodízio, como dar as cartas num jogo), e as partições ficam bem equilibradas:

```python
vendas.repartition(4).groupBy(F.spark_partition_id().alias("particao")).count().orderBy("particao").show()
```

Você verá 4 partições com o mesmo número de linhas (ou quase o mesmo).

## coalesce: diminuir (sem shuffle)

`df.coalesce(n)` só **junta** partições que já existem, sem redistribuir linhas. É barato, mas não equilibra e só serve para **diminuir** o número de partições.

Atenção ao nome: o método `df.coalesce(n)` (partições) não tem nada a ver com a função `F.coalesce(col1, col2)` do módulo 2, que escolhe o primeiro valor não nulo.

```python
menos = vendas.repartition(8).coalesce(2)   # 8 partições, depois junta em 2
print(menos.rdd.getNumPartitions())
```

Você verá `2`.

## Quando mexer em partições

- **Antes de gravar**, para controlar o número e o tamanho dos arquivos: cada partição vira pelo menos um arquivo. `df.coalesce(1)` gera um arquivo só, bom para um CSV pequeno de exportação e péssimo para dados grandes, porque todo o trabalho vira uma tarefa só.
- **Raramente** no meio de transformações: o AQE e o otimizador geralmente decidem melhor. Um `repartition` desnecessário é um shuffle desnecessário.
- Em tabelas Delta, deixe o tamanho dos arquivos com o próprio Delta: *optimized writes* (ajusta o tamanho dos arquivos na hora de gravar), *auto compaction* (junta arquivos pequenos depois da gravação) e o comando `OPTIMIZE` (compacta a tabela quando você pede).

## Ler o plano

O `explain()` mostra o plano físico, isto é, os passos que o Spark vai executar. É a melhor forma de contar os shuffles de uma consulta:

```python
(vendas
 .filter(F.col("forma_pagamento") == "pix")            # só pix
 .groupBy("produto")                                   # agrupa por produto (shuffle 1)
 .agg(F.sum("valor_total").alias("receita"))           # soma a receita
 .orderBy(F.desc("receita"))                           # ordena (shuffle 2)
 .explain())
```

Você verá um texto parecido com este (resumido; a saída real tem detalhes extras no fim de algumas linhas, como `ENSURE_REQUIREMENTS` e `[plan_id=1]`, que você pode ignorar):

```text
+- Sort [receita DESC]
   +- Exchange rangepartitioning(receita DESC, 200)        <- shuffle do orderBy
      +- HashAggregate(keys=[produto], ...)                <- soma final
         +- Exchange hashpartitioning(..., 200)            <- shuffle do groupBy
            +- HashAggregate(partial, keys=[produto], ...) <- soma parcial em cada partição
               +- Filter (forma_pagamento = pix)
                  +- FileScan parquet samples.padaria.vendas
```

Como ler:

- Acima da árvore, a saída real tem `== Physical Plan ==` (plano físico) e `AdaptiveSparkPlan isFinalPlan=false`: quer dizer que o AQE está ligado e ainda pode ajustar o plano durante a execução (o plano não é o final).
- **De baixo para cima**: primeiro o Spark lê os arquivos da tabela (`FileScan parquet`; Parquet é o formato de arquivo usado pelas tabelas Delta), depois filtra, e assim por diante. Cada nível recuado alimenta o de cima.
- Cada **`Exchange`** é um shuffle. Aqui há dois.
- `hashpartitioning` é o shuffle do `groupBy`: as linhas vão para a partição escolhida pelo hash do produto.
- `rangepartitioning` é o shuffle do `orderBy`: as linhas vão para partições por **faixas** de valor, para a ordem final sair certa.

## Na vida real

- "O job está lento" começa na Spark UI. Qual **stage** (etapa do job, entre dois shuffles) demora? Dentro dele, as tarefas têm duração parecida (problema de volume) ou uma demora muito mais (skew)? Há *spill* para disco (a tarefa não coube na memória e despejou dados no disco, o que é lento)?
- `orderBy` global no meio do pipeline quase nunca é necessário: ordene só no fim, ou nem isso. Uma tabela não guarda ordem: quem lê depois precisa ordenar de novo se quiser.

> **Pegadinha:** `repartition("coluna")` sem número usa `spark.sql.shuffle.partitions` (200) partições, mesmo que a coluna tenha 3 valores. Como valores iguais vão sempre para a mesma partição, no máximo 3 recebem dados (menos, se dois valores caírem na mesma, como no exemplo da lição): são pelo menos 197 partições vazias, até o AQE agir.

# @lesson id=py-7-2 mod=7 title="Broadcast, skew, cache e AQE na prática"

```python
from pyspark.sql import functions as F
vendas = spark.table("samples.padaria.vendas")
lojas = spark.table("samples.padaria.franquias")
```

## Broadcast join

Já visto no módulo 4. Num join entre uma tabela grande (as vendas, chamada de **fato**) e uma pequena de cadastro (as lojas, chamada de **dimensão**), o Spark pode fazer *broadcast* (transmissão): copia a pequena inteira para cada **executor**, e a grande não precisa se mover. Sem shuffle do lado grande.

O Spark faz isso sozinho quando a tabela pequena tem menos de 10 MB. Há duas formas de garantir:

```python
vendas.join(F.broadcast(lojas), "id_franquia").groupBy("estado").count().explain()
```

`F.broadcast(lojas)` marca o DataFrame `lojas` para ser transmitido. No plano, você verá `BroadcastHashJoin` (o join feito com a cópia) e `BroadcastExchange` (a transmissão da tabela pequena), e um único `Exchange hashpartitioning`, que é o do `groupBy`.

```python
vendas.join(lojas.hint("broadcast"), "id_franquia").groupBy("estado").count().show(3)
```

`.hint("broadcast")` faz o mesmo: um **hint** é uma dica que você dá ao otimizador. Você verá 3 estados com a quantidade de vendas de cada um.

Com AQE, o Spark também pode **trocar** um *sort merge join* (o join padrão entre duas tabelas grandes: as duas passam por shuffle e são ordenadas pela chave) por broadcast **durante** a execução, quando descobre que um lado ficou pequeno depois dos filtros.

## Skew: a chave que domina

Quando uma chave concentra boa parte dos dados (por exemplo, uma loja que vende 10 vezes mais que as outras), a tarefa que recebe essa chave tem muito mais trabalho que as outras. O stage só termina quando ela termina, e as outras ficam esperando.

Sinal na Spark UI: no stage, a duração **máxima** das tarefas é muito maior que a **mediana** (a duração "do meio", a típica).

O que fazer, em ordem:

1. **Deixar o AQE agir**: a configuração `spark.sql.adaptive.skewJoin.enabled` (padrão `true`) divide a partição gigante de um join em pedaços.
2. **Filtrar antes**: às vezes a chave dominante é lixo (`NULL`, `"desconhecido"`, `-1`) e nem deveria entrar no join.
3. **Salting** (salgar) em agregações: acrescentar um número aleatório à chave, agregar em duas etapas e somar no fim.

### Salting, passo a passo

**Passo 1: criar a coluna de sal.** `F.rand(seed=42)` gera um número aleatório entre 0 e 1 em cada linha. O `seed` (semente) fixa a sequência sorteada, para o resultado se repetir entre execuções (no Spark, desde que os dados estejam divididos nas mesmas partições; no simulador, os números podem mudar). Multiplicado por 4, fica entre 0 e 4; `.cast("int")` corta as casas decimais, e sobra 0, 1, 2 ou 3.

```python
(vendas
 .withColumn("sal", (F.rand(seed=42) * 4).cast("int"))
 .select("forma_pagamento", "valor_total", "sal")
 .show(5))
```

Você verá 5 vendas, cada uma com um `sal` entre 0 e 3.

**Passo 2: agregar em duas etapas.**

```python
com_sal = (vendas
    .withColumn("sal", (F.rand(seed=42) * 4).cast("int"))
    .groupBy("forma_pagamento", "sal")                    # etapa 1: chave + sal
    .agg(F.sum("valor_total").alias("parcial"))           #   soma parcial de cada pedaço
    .groupBy("forma_pagamento")                           # etapa 2: só a chave
    .agg(F.round(F.sum("parcial"), 2).alias("receita")))  #   soma os parciais
com_sal.orderBy("forma_pagamento").show()
```

Você verá 3 linhas, uma por forma de pagamento, com a receita total. O resultado é o mesmo de um `groupBy("forma_pagamento")` direto (a receita do pix, `11634.0`, é a mesma calculada no módulo 6). A diferença: na etapa 1, cada forma de pagamento é dividida em até 4 pedaços, que podem ir para tarefas diferentes. A etapa 2 só junta 4 números por chave, o que é leve.

## cache e persist

Lembra que cada ação reexecuta o plano desde a leitura (módulo 1)? `cache()` guarda o resultado nos executores, na memória (e no disco local, se não couber), **na primeira ação**. As ações seguintes reaproveitam o que foi guardado.

```python
caras = vendas.filter("valor_total > 100").select("id_transacao", "produto", "valor_total").cache()
print(caras.is_cached)                     # True: marcado para cache (ainda não guardou nada)
print(caras.count())                       # 1ª ação: calcula, guarda e conta as linhas
print(caras.groupBy("produto").count().count())   # 2ª ação: lê do cache; conta quantos produtos
caras.unpersist()                          # libera a memória
```

O que cada parte faz:

- `.is_cached` responde se o DataFrame está marcado para cache.
- `caras.groupBy("produto").count()` cria uma tabela com uma linha por produto. O segundo `.count()` conta as linhas dessa tabela, ou seja, quantos produtos diferentes há entre as vendas caras.
- `unpersist()` apaga o cache.

Você verá `True`, depois o número de vendas acima de 100 (`122` nos dados de exemplo) e o número de produtos diferentes entre elas (`7`). No notebook, o `unpersist()` também mostra uma linha `DataFrame[...]`: é só o DataFrame que ele devolve, pode ignorar.

`persist()` faz o mesmo que `cache()`, mas deixa você escolher onde guardar (só memória, só disco, os dois). A escolha vai como argumento, por exemplo `df.persist(StorageLevel.DISK_ONLY)` para guardar só em disco, depois de `from pyspark import StorageLevel`. Sem argumento, `persist()` é igual a `cache()`.

Quando vale a pena:

- O mesmo DataFrame é usado por **várias** ações, e calculá-lo é caro (joins, leituras grandes).
- Em análise exploratória, quando você consulta o mesmo resultado muitas vezes seguidas.

Quando **não** vale:

- Usado uma vez só: cache é só custo (memória + escrita).
- Leitura direta de uma tabela Delta: o Databricks já tem o **disk cache** automático, que guarda cópias dos arquivos nos discos rápidos (SSDs) das máquinas do cluster.
- Em **serverless** (computação em que o Databricks gerencia as máquinas por você), `cache()`/`persist()` sobre DataFrames não são suportados. Para reaproveitar um resultado caro, grave numa tabela.

## AQE: o que ele faz por você

O AQE reotimiza o plano **entre os stages**: quando um stage termina, o Spark já sabe o tamanho real dos dados que saíram dele e pode mudar o plano do próximo. Este bloco mostra as configurações principais:

```python
for k in ["spark.sql.adaptive.enabled",                      # AQE ligado
          "spark.sql.adaptive.coalescePartitions.enabled",   # juntar partições pequenas
          "spark.sql.adaptive.skewJoin.enabled",             # dividir partições com skew
          "spark.sql.autoBroadcastJoinThreshold"]:           # limite para broadcast automático
    print(k, "=", spark.conf.get(k))
```

O `for` repete o `print` para cada nome da lista: a cada volta, `k` é um dos nomes. O `print` com vírgulas mostra os itens separados por espaço.

Você verá quatro linhas: as três primeiras com `true` e a última com `10485760`, que é 10 MB escrito em bytes (o limite abaixo do qual o Spark faz broadcast sozinho).

O que o AQE faz:

1. **Junta partições pequenas** depois do shuffle (adeus, 200 partições minúsculas).
2. **Troca o tipo de join** (de sort merge para broadcast) quando um lado fica pequeno.
3. **Divide partições com skew** em joins.

É por isso que, no Databricks moderno, ajuste manual de partições raramente é a primeira coisa a fazer.

## Checklist de desempenho em PySpark

1. Filtre e selecione colunas **o mais cedo possível**.
2. Prefira funções nativas a UDFs; se precisar, pandas UDF.
3. Broadcast para dimensões pequenas.
4. Evite `collect`/`toPandas` em dado grande, e loops de jobs pequenos.
5. Cache só o que é reutilizado e caro; `unpersist` depois.
6. Não faça `repartition`/`orderBy` sem motivo.
7. Grave em Delta com *clustering* (`clusterBy`, visto no módulo 2) pelas colunas mais usadas em filtros, e deixe o `OPTIMIZE` cuidar dos arquivos.
8. Olhe a Spark UI antes de "otimizar no chute".

## Na vida real

- Numa entrevista de engenharia de dados, "como você resolveria um job lento?" espera um raciocínio: medir (Spark UI), achar o gargalo (stage, skew, spill, shuffle), e só então agir (filtro, broadcast, salting, mais memória por tarefa).
- Custo e desempenho andam juntos. Um cluster maior resolve skew? Não. Uma tarefa gigante continua sendo uma tarefa só, rodando num núcleo só.

> **Pegadinha:** `df.cache()` sozinho não guarda nada: cache também é preguiçoso. Só a primeira **ação** materializa (calcula e guarda de fato). E um `df2 = df.cache().filter(...)` reaproveita o cache de `df`, mas `df.filter(...).cache()` cria um cache novo, só daquele resultado.
# @module n=8 title="Structured Streaming" goal="readStream e writeStream, checkpoint, triggers, Auto Loader, watermark, janelas de tempo e foreachBatch com MERGE."

Até aqui, todo DataFrame tinha um fim: você lia uma tabela, ela tinha um número fixo de linhas, e o processamento terminava. Esse jeito de trabalhar se chama **processamento em lote** (*batch*): pega tudo o que existe agora e processa de uma vez.

**Streaming** (fluxo contínuo) é o caso em que os dados **não param de chegar**: vendas do caixa, leituras de sensores, cliques num site. Pense numa esteira de supermercado que nunca termina: você não espera a esteira parar para começar a registrar os produtos; vai registrando conforme eles chegam.

A boa notícia: no Spark, um stream é **o mesmo DataFrame** que você já conhece, só que sem fim. Quase tudo que você aprendeu (`filter`, `withColumn`, `groupBy`) funciona igual. O que muda são duas perguntas novas:

- **O que já foi processado?** Para não processar a mesma linha duas vezes, nem pular nenhuma.
- **O que é preciso lembrar entre um pedaço e outro?** Por exemplo, a soma parcial de uma contagem que ainda está em andamento. Isso se chama **estado**.

# @lesson id=py-8-1 mod=8 title="Streaming do zero: fontes, destinos, checkpoint e triggers"

## A ideia

O Structured Streaming (o streaming do Spark) trata um fluxo como uma **tabela que só cresce**: linhas novas vão sendo acrescentadas no fim, e as antigas não mudam.

Você escreve a consulta como se fosse em lote, e o Spark a executa **incrementalmente** (aos pouquinhos): de tempos em tempos ele pega só as linhas que chegaram desde a última vez e processa esse pedaço. Cada pedaço se chama **micro-lote** (*micro-batch*).

## Ler: readStream

Para ler em modo streaming, troque `spark.table(...)` por `spark.readStream.table(...)`:

```python
from pyspark.sql import functions as F

fluxo = spark.readStream.table("samples.padaria.vendas")   # lê a tabela como um fluxo
print(fluxo.isStreaming)                                   # pergunta: este DataFrame é um stream?
```

O que cada parte faz:

- `spark.readStream`: o "leitor de fluxos". É o irmão do `spark.read` que você viu no módulo 2.
- `.table("samples.padaria.vendas")`: diz de onde ler. Aqui, uma tabela Delta: cada linha nova gravada nela vira uma linha nova do fluxo.
- `fluxo.isStreaming`: um **atributo** (módulo 1: uma informação guardada no objeto, por isso sem parênteses) que diz se o DataFrame é um stream.

O resultado é `True` (verdadeiro). Num DataFrame comum, lido com `spark.table`, seria `False` (falso).

Assim como no lote, **nada foi lido ainda**: `readStream` só monta o plano.

`readStream` aceita várias fontes: tabelas Delta, arquivos numa pasta (`format("json")` ou o Auto Loader, que você verá adiante nesta lição) e sistemas de mensagens como **Kafka** e **Kinesis** (filas por onde outros sistemas publicam eventos em tempo real).

### Um stream não aceita `show()`

Se você tentar olhar o fluxo com `show()` ou `count()`, como faria com um DataFrame comum, o Spark recusa. Um fluxo não tem fim, então "mostrar tudo" ou "contar tudo" não faz sentido:

```python
try:
    fluxo.show()
except Exception as e:              # se der erro, cai aqui em vez de parar a célula
    print(type(e).__name__, "->", str(e)[:120])
```

O que aparece: `AnalysisException -> [STREAMING_QUERY_WITHOUT_WRITESTREAM] Queries with streaming sources must be executed with writeStream.start()`. Em português: "consultas com fontes de streaming precisam ser executadas com `writeStream.start()`". `AnalysisException` é o tipo de erro do Spark para uma consulta que ele recusa ao analisar o plano, antes de ler qualquer dado (você o viu no módulo 4, no join ambíguo).

O `try`/`except` e o `type(e).__name__`/`str(e)[:120]` são os mesmos do módulo 4: o `try` "segura" o erro para a célula não parar, e o `print` mostra o nome do tipo de erro e os primeiros 120 caracteres da mensagem.

## Gravar: writeStream

Um stream só começa a rodar quando você diz **para onde** os resultados vão. Isso é o `writeStream`, o irmão do `df.write`.

Primeiro, o exemplo inteiro, com um comentário por linha. Logo depois, cada peça é explicada com calma.

```python
q = (fluxo
     .filter("valor_total > 100")                              # transformação comum: só vendas acima de 100
     .withColumn("processado_em", F.current_timestamp())       # carimba a hora em que a linha foi processada
     .writeStream                                              # daqui em diante: como e onde gravar o fluxo
     .option("checkpointLocation", "/Volumes/main/default/chk/curso_vendas_caras")  # a "memória" do stream
     .trigger(availableNow=True)                               # processa o que houver de novo e para
     .toTable("main.default.curso_vendas_caras"))              # grava numa tabela Delta e INICIA o stream
q.awaitTermination()                                           # espera o stream terminar
print(spark.table("main.default.curso_vendas_caras").count())  # lê a tabela gravada, em modo lote
```

O resultado é um número: quantas vendas acima de 100 foram gravadas na tabela `main.default.curso_vendas_caras` (no simulador, 122). É o mesmo que você obteria com `spark.table("samples.padaria.vendas").filter("valor_total > 100").count()`, porque nessa primeira execução o stream processou todas as linhas que já existiam.

O que cada parte faz:

- `F.current_timestamp()`: devolve a data e hora atuais. Aqui serve para registrar **quando** cada linha passou pelo stream.
- `.writeStream`: transforma o DataFrame num "gravador de fluxo". A partir daqui, as chamadas configuram a gravação.
- `.option("checkpointLocation", caminho)`: a pasta onde o stream guarda o que já processou. Explicado logo abaixo.
- `.trigger(availableNow=True)`: **quando** rodar. Também explicado logo abaixo.
- `.toTable("main.default.curso_vendas_caras")`: o destino, uma tabela Delta. Esta é a chamada que **inicia** o stream.
- `q`: o que `toTable` devolve é um objeto do tipo `StreamingQuery` (consulta de streaming). Pense nele como o **controle remoto** do stream: com ele você espera, acompanha ou para o stream.
- `q.awaitTermination()`: o stream roda em segundo plano, separado da célula. Este comando faz a célula **esperar** até o stream acabar. Sem ele, a linha seguinte poderia contar a tabela antes de os dados chegarem.

Sobre o caminho `/Volumes/main/default/chk/...`: um **Volume** é uma área de arquivos do Unity Catalog, como uma pasta compartilhada. O checkpoint é um conjunto de arquivos, por isso ele mora numa pasta, e não numa tabela.

Todo stream de produção tem três peças que você precisa entender: o checkpoint, o trigger e o modo de saída.

### O checkpoint

`checkpointLocation` é a **memória** do stream. Nessa pasta, o Spark anota:

- **o que já foi lido**: em Kafka, a posição na fila (*offset*); em arquivos, quais arquivos; em tabelas Delta, até qual versão da tabela;
- **o estado** das agregações em andamento (por exemplo, a contagem parcial de uma janela de tempo que ainda não fechou, como você verá na próxima lição).

Pense no marcador de páginas de um livro: se o job parar no meio (queda, reinício do cluster) e voltar, ele continua da página marcada, sem perder nem repetir linhas. Para destinos Delta, o Spark garante **exactly-once** ("exatamente uma vez"): cada linha de entrada aparece no resultado uma única vez, mesmo depois de falhas.

- **Um checkpoint por stream. Nunca compartilhe.** Se dois streams usarem a mesma pasta, um sobrescreve as anotações do outro, e os dois passam a pular ou repetir dados.
- **Apagar o checkpoint = reprocessar tudo desde o início**, porque o stream "esquece" o que já leu.

### O trigger

O trigger (gatilho) define **quando** os micro-lotes rodam. Ele é escolhido com `.trigger(...)`, usando um **argumento nomeado**: `nome=valor` dentro dos parênteses. `True` e `False` são os valores "sim" e "não" do Python.

| Trigger | Comportamento | Uso |
|---|---|---|
| (padrão, sem `.trigger`) | um micro-lote logo depois do outro, sem parar | quando o dado precisa chegar ao destino em segundos (baixa latência, ou seja, pouca demora) |
| `.trigger(processingTime="1 minute")` | um micro-lote por minuto, sem parar | contínuo, mas com menos lotes e custo mais controlado |
| `.trigger(availableNow=True)` | processa **tudo o que há de novo** e **para** | jobs agendados que rodam de tempos em tempos |

Nos dois primeiros casos, o stream fica rodando para sempre (até alguém parar), e o cluster (as máquinas) fica ligado o tempo todo.

O `availableNow` é a forma mais comum no Databricks: um job agendado de hora em hora liga o cluster, processa só o que chegou desde a última vez, para o stream e desliga o cluster. Você paga só pelos minutos de trabalho.

### Rodar de novo: o checkpoint em ação

O bloco abaixo é o **mesmo** stream do exemplo anterior, com o **mesmo** checkpoint (a única diferença é que a leitura com `readStream` foi escrita dentro dele). Rode-o:

```python
q = (spark.readStream.table("samples.padaria.vendas")
     .filter("valor_total > 100")
     .withColumn("processado_em", F.current_timestamp())
     .writeStream
     .option("checkpointLocation", "/Volumes/main/default/chk/curso_vendas_caras")   # mesma pasta de antes
     .trigger(availableNow=True)
     .toTable("main.default.curso_vendas_caras"))
q.awaitTermination()
print(spark.table("main.default.curso_vendas_caras").count())
```

A contagem **não muda** (continua 122 no simulador). O stream abriu o checkpoint, viu que já tinha processado tudo até a última versão da tabela de vendas e, como nenhuma venda nova chegou, não gravou nada. Com uma pasta de checkpoint nova (vazia), ele começaria do zero e gravaria as mesmas 122 linhas de novo, e a tabela ficaria com 244.

### O modo de saída

O modo de saída (*output mode*) diz **o que** o stream escreve no destino a cada micro-lote. Ele é escolhido com `.outputMode("...")` depois de `.writeStream`; se você não escolher, vale `append`.

- `append` (padrão): escreve só as **linhas novas**. Serve para transformações sem agregação (como o exemplo acima) e para agregações com *watermark* (próxima lição).
- `complete`: reescreve o **resultado inteiro** a cada micro-lote. Serve para agregações pequenas, como "total por forma de pagamento".
- `update`: escreve só as linhas do resultado que **mudaram** neste micro-lote.

## Auto Loader: ingestão incremental de arquivos

O caso mais comum de ingestão (trazer dados de fora para o lakehouse) é este: outro sistema deposita arquivos numa pasta, e você precisa carregar cada arquivo novo uma única vez.

Para isso, o Databricks tem o **Auto Loader**, usado com `format("cloudFiles")`. Ele:

- descobre os arquivos novos de forma eficiente, mesmo em pastas com milhões de arquivos;
- **infere** o schema (descobre as colunas e os tipos olhando os arquivos) e o **evolui**: se um arquivo novo vier com uma coluna a mais, ela é acrescentada;
- guarda o que não casa com o schema numa coluna especial, `_rescued_data` ("dados resgatados"), em vez de perder o valor em silêncio.

```python
bronze = (spark.readStream
    .format("cloudFiles")                          # usa o Auto Loader
    .option("cloudFiles.format", "csv")            # os arquivos da pasta são CSV
    .option("header", True)                        # a 1ª linha de cada CSV tem os nomes das colunas
    .option("cloudFiles.schemaLocation", "/Volumes/main/default/chk/curso_al_schema")  # onde guardar o schema descoberto
    .load("/Volumes/main/default/raw/vendas_csv"))  # a pasta a vigiar

q = (bronze.writeStream
     .option("checkpointLocation", "/Volumes/main/default/chk/curso_al")   # checkpoint próprio deste stream
     .trigger(availableNow=True)
     .toTable("main.default.curso_vendas_bronze"))
q.awaitTermination()
print(spark.table("main.default.curso_vendas_bronze").count())
print(spark.table("main.default.curso_vendas_bronze").columns)
```

O que aparece: o número de linhas carregadas dos CSVs (30 no simulador) e a lista de colunas, com as colunas dos arquivos (`id_venda`, `data_venda`, `id_produto`, `quantidade`, `valor`) e, no fim, a `_rescued_data`.

O que é novo aqui:

- `cloudFiles.format`: o formato dos arquivos (`csv`, `json`, `parquet`…).
- `cloudFiles.schemaLocation`: uma pasta onde o Auto Loader anota o schema que descobriu e as mudanças dele ao longo do tempo. Assim, a cada execução, ele não precisa descobrir tudo de novo.
- `.load(pasta)`: a pasta de onde os arquivos vêm.
- O resto você já conhece: `writeStream`, um checkpoint **diferente** do anterior (um por stream), `availableNow` e `toTable`.

Rode a célula de novo: o checkpoint lembra quais arquivos já foram carregados, e a contagem não muda.

## Acompanhar um stream

O "controle remoto" `q` também informa como o stream está. Aqui, `q` é o stream do Auto Loader, o último que você iniciou:

```python
print(q.status)                      # situação atual do stream
print(q.lastProgress is not None)    # existe relatório do último micro-lote?
```

O que aparece:

- `q.status` mostra um dicionário (pares nome: valor) com a situação atual. Como o stream usou `availableNow` e já terminou, a mensagem é `Stopped` (parado). Os outros dois itens respondem a perguntas de sim ou não: `isDataAvailable` ("há dados novos esperando?") e `isTriggerActive` ("um micro-lote está rodando agora?"). Os dois são `False`.
- `q.lastProgress` é o relatório do último micro-lote processado. `None` é o valor "nada" do Python, e `is not None` pergunta "não está vazio?". O resultado `True` quer dizer que existe um relatório.

Esse relatório traz linhas por segundo, a duração de cada fase e qual lote foi processado. Em produção, esses números alimentam alertas ("o stream está processando bem menos linhas do que o normal").

## Na vida real

- **Lakeflow Declarative Pipelines** (antes chamados de DLT, *Delta Live Tables*) são a forma declarativa de fazer tudo isso: você escreve só **o que** quer, por exemplo `CREATE STREAMING TABLE … AS SELECT * FROM STREAM read_files(…)` (`read_files` é a função SQL que lê os arquivos de uma pasta, com o Auto Loader por baixo, e `STREAM` pede que ela seja lida como fluxo), e o Databricks cuida de checkpoint, novas tentativas após falhas (*retries*) e evolução de schema. Os conceitos desta lição continuam valendo por baixo.
- A camada **bronze** (a primeira camada, com o dado bruto como chegou) alimentada por Auto Loader + `availableNow` num job agendado é a arquitetura de ingestão mais comum em empresas.

> **Pegadinha:** mudar a consulta de um stream (por exemplo, adicionar um `groupBy`) e reiniciar com o **mesmo** checkpoint pode falhar ou dar resultado errado. Consultas com agregação guardam **estado** no checkpoint (contagens e somas parciais), e o estado salvo não corresponde à nova consulta. Mudanças de lógica com estado pedem um checkpoint novo (e reprocessamento).

# @lesson id=py-8-2 mod=8 title="Janelas de tempo, watermark e foreachBatch com MERGE"

## Agregações no tempo

Em streaming, as agregações costumam ser por **janela de tempo**: "média de temperatura por sensor a cada 5 minutos", "vendas por loja a cada hora".

O tempo usado é o **tempo do evento**: a hora em que a coisa aconteceu, registrada no próprio dado (por exemplo, a hora em que o sensor mediu). Ele é diferente da hora em que o dado **chegou** ao Spark, que pode ser bem depois, por causa de rede lenta ou de um aparelho que ficou sem sinal.

### Os dados de exemplo

A pasta `/Volumes/main/default/raw/iot` tem leituras de sensores (IoT, *Internet of Things*: aparelhos que mandam dados pela rede) em JSON. Antes de usar streaming, veja os dados em modo lote, com o `spark.read` que você já conhece:

```python
from pyspark.sql import functions as F

schema = "sensor STRING, temperatura DOUBLE, umidade INT, ts TIMESTAMP"   # string DDL (módulo 1)
spark.read.schema(schema).json("/Volumes/main/default/raw/iot").orderBy("ts").show()
```

São 10 leituras de 4 sensores (`s1` a `s4`), uma por minuto, de 12:00 a 12:09 do dia 2025-06-01. A coluna `ts` (*timestamp*, data e hora) é o tempo do evento.

### Passo 1: ler como fluxo e agrupar por janela

```python
leituras = spark.readStream.schema(schema).json("/Volumes/main/default/raw/iot")   # mesmo leitor, agora em fluxo

por_janela = (leituras
    .withWatermark("ts", "10 minutes")                      # aceita dados até 10 minutos atrasados (explicado adiante)
    .groupBy(F.window("ts", "5 minutes"), "sensor")         # um grupo por (janela de 5 min, sensor)
    .agg(F.round(F.avg("temperatura"), 1).alias("media"),   # média da temperatura, com 1 casa decimal
         F.count("*").alias("leituras")))                   # quantas leituras caíram no grupo
por_janela.printSchema()
```

O que cada parte faz:

- `spark.readStream.schema(schema).json(pasta)`: lê os arquivos JSON da pasta como um fluxo. Em streaming de arquivos, o schema é **obrigatório**: o Spark não pode ficar relendo a pasta para adivinhar tipos.
- `F.window("ts", "5 minutes")`: coloca cada linha numa "caixinha" de 5 minutos conforme o valor de `ts`: 12:00 até 12:05, 12:05 até 12:10, e assim por diante. Cada leitura cai em exatamente uma caixinha. Essas janelas fixas e sem sobreposição se chamam *tumbling* ("que vão rolando", uma atrás da outra).
- `groupBy(F.window(...), "sensor")`: agrupa por janela **e** por sensor, como um `groupBy` comum com duas chaves.
- `F.round(F.avg("temperatura"), 1)` e `F.count("*")`: as mesmas agregações do módulo 3.

O `printSchema()` mostra que a coluna `window` é um **struct** (módulo 5) com dois campos: `start` (início da janela) e `end` (fim). Por isso, mais adiante, você vai ler `window.start`.

Com um terceiro argumento, as janelas **deslizam**: `F.window("ts", "5 minutes", "1 minute")` cria janelas de 5 minutos que começam a cada minuto (12:00 a 12:05, 12:01 a 12:06…). Elas se sobrepõem, e uma mesma leitura entra em várias janelas. Útil para médias móveis.

### Passo 2: iniciar o stream e consultar o resultado

```python
q = (por_janela.writeStream
     .outputMode("complete")        # a cada micro-lote, reescreve o resultado inteiro
     .format("memory")              # destino: uma tabela na memória (só para estudo)
     .queryName("curso_iot")        # nome dessa tabela em memória
     .start())                      # inicia o stream
q.processAllAvailable()             # espera processar tudo o que já está disponível

spark.sql("""
    SELECT sensor, window.start AS inicio, media, leituras
    FROM curso_iot
    ORDER BY inicio, sensor
""").show(6, truncate=False)
q.stop()                            # desliga o stream (sem availableNow, ele ficaria esperando dados novos)
```

O que é novo:

- `.format("memory")` com `.queryName("curso_iot")`: o destino `memory` guarda o resultado numa tabela temporária, na memória, com o nome dado em `queryName`, que pode ser consultada por SQL. Serve **só para estudar e testar**: não sobrevive a um reinício e não aguenta volume.
- `.start()`: inicia o stream. É o equivalente de `.toTable(...)` quando o destino **não** é uma tabela (memória, arquivos numa pasta, Kafka).
- `q.processAllAvailable()`: espera até que todos os dados disponíveis agora tenham sido processados. Diferente de `awaitTermination()`, ele não exige que o stream termine. Aqui não há `availableNow`, então o stream continuaria rodando, esperando dados novos; o `processAllAvailable` só garante que o que já existe foi processado antes da consulta. É usado em testes e estudos.
- `spark.sql("""...""")` (módulo 6): roda SQL; as aspas triplas permitem um texto de várias linhas.
- A consulta: `window.start` é o campo `start` do struct `window` (o início da janela), e `AS inicio` dá a ele o nome `inicio`. `ORDER BY inicio, sensor` é o `orderBy` do SQL: ordena por início da janela e, dentro dela, por sensor.
- `.show(6, truncate=False)`: mostra 6 linhas sem cortar textos longos.
- `q.stop()`: desliga o stream. Sem isso, num cluster de verdade ele continuaria rodando em segundo plano, esperando arquivos novos.

O que aparece: uma linha por sensor em cada janela de 5 minutos. Na janela que começa às 12:00, o sensor `s1` tem 2 leituras (12:00 e 12:04) e `s2`, `s3` e `s4` têm 1 cada. Depois vêm as linhas da janela das 12:05.

## Watermark: até quando esperar dados atrasados

Eventos chegam fora de ordem: a leitura que o sensor fez às 10:02 pode chegar ao Spark só às 10:09.

Por isso, o Spark não pode fechar a janela das 10:00 às 10:05 assim que vê um evento das 10:05: ainda podem chegar leituras atrasadas dela. Ele mantém as janelas "abertas", com suas contagens e somas parciais guardadas. Esse material guardado é o **estado**, e ocupa memória. Sem limite, o estado cresce para sempre.

O **watermark** (marca d'água) é esse limite. `withWatermark("ts", "10 minutes")` diz: "aceite eventos até 10 minutos atrasados em relação ao maior `ts` já visto; depois disso, feche a janela e descarte o estado dela".

Um exemplo com horas:

- O maior `ts` visto até agora é 10:30. O limite é 10:30 menos 10 minutos = **10:20**.
- Uma leitura atrasada com `ts` 10:22 ainda é aceita.
- Uma leitura com `ts` 10:12 chega agora: a janela dela (10:10 a 10:15) terminou antes do limite de 10:20, já foi fechada, e a leitura é **ignorada**.

A escolha é um equilíbrio:

- Watermark curto: menos memória, mais eventos atrasados perdidos.
- Watermark longo: resultado mais completo, mais estado guardado.

### Watermark e modo de saída

Com watermark, uma agregação pode usar o modo de saída `append` (visto na lição anterior): cada janela é escrita **uma vez**, quando o watermark passa do fim dela, e nunca mais muda. Sem watermark, o Spark nunca sabe quando uma janela está "pronta", e por isso não aceita `append` numa agregação.

Então por que o exemplo acima, que tem watermark, usou `complete`? Para ver o resultado na hora. As leituras terminam às 12:09, e o limite fica em 12:09 menos 10 minutos = 11:59. Nenhuma janela termina antes disso, então em `append` nenhuma teria sido escrita, e a tabela ficaria vazia. O `complete` mostra todas as janelas, inclusive as abertas. O preço: em `complete`, o Spark guarda o estado de todas as janelas para sempre (o watermark não descarta nada), por isso ele só serve para resultados pequenos.

## foreachBatch: qualquer lógica em cada micro-lote

Até aqui, o stream sempre **acrescentou** linhas no destino. Mas às vezes você quer outra coisa:

- manter uma tabela com a **situação atual** (a última leitura de cada sensor; não confunda com o "estado" do stream, visto acima), atualizando a linha que já existe em vez de acrescentar uma nova;
- gravar num destino que não aceita escrita de streaming direta.

O `foreachBatch` ("para cada lote") resolve isso: ele entrega cada micro-lote como um DataFrame **comum** (de lote), e você faz o que quiser com ele, inclusive um MERGE.

### MERGE em um minuto

`MERGE` é um comando SQL do Delta que **junta** uma tabela de origem (as novidades) numa tabela de destino, linha a linha, pela chave:

- se a chave **já existe** no destino, atualiza a linha (*UPDATE*);
- se **não existe**, insere a linha (*INSERT*).

Essa combinação de *update* + *insert* tem o apelido de **upsert**. Pense numa agenda de contatos: se a pessoa já está na agenda, você troca o telefone; se não está, cria o contato.

### Passo 1: a tabela de destino

```python
spark.sql("CREATE TABLE IF NOT EXISTS main.default.curso_ultima_leitura (sensor STRING, temperatura DOUBLE, ts TIMESTAMP)")
```

`CREATE TABLE IF NOT EXISTS` cria a tabela vazia só se ela ainda não existir. Assim, rodar a célula de novo não dá erro nem apaga dados. A célula mostra só `DataFrame[]`: um comando como `CREATE` não devolve linhas, então o `spark.sql` devolve um DataFrame vazio.

### Passo 2: a função que trata cada lote e o stream

```python
def upsert_ultima(lote_df, lote_id):
    # 1. reduz o lote a UMA linha por sensor: a leitura mais recente
    ultimo = (lote_df.groupBy("sensor")
              .agg(F.max_by("temperatura", "ts").alias("temperatura"),   # temperatura da linha com o maior ts
                   F.max("ts").alias("ts")))                             # o maior ts
    # 2. dá um nome ao resultado, para usar no SQL
    ultimo.createOrReplaceTempView("lote_atual")
    # 3. MERGE: atualiza o sensor que já existe, insere o que é novo
    lote_df.sparkSession.sql("""
        MERGE INTO main.default.curso_ultima_leitura t
        USING lote_atual s
        ON t.sensor = s.sensor
        WHEN MATCHED AND s.ts > t.ts THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

q = (spark.readStream.schema(schema).json("/Volumes/main/default/raw/iot")
     .writeStream
     .foreachBatch(upsert_ultima)        # para cada micro-lote, chame esta função
     .option("checkpointLocation", "/Volumes/main/default/chk/curso_ultima")
     .trigger(availableNow=True)
     .start())
q.awaitTermination()
spark.table("main.default.curso_ultima_leitura").orderBy("sensor").show()
```

O que cada parte faz, na ordem:

- `def upsert_ultima(lote_df, lote_id):` define uma função (como a `limpar_clientes` do módulo 2) com **dois parâmetros** (os valores que ela recebe). Você não chama essa função: o **Spark** chama, uma vez por micro-lote, passando o lote como DataFrame (`lote_df`) e o número do lote (`lote_id`: 0, 1, 2…). O Spark sempre entrega os dois, então a função precisa receber os dois, mesmo que esta não use o `lote_id` (veja para que ele serve em "Na vida real").
- `F.max_by("temperatura", "ts")` (visto no módulo 3): devolve a `temperatura` da linha que tem o **maior** `ts`. Ou seja, a temperatura da leitura mais recente.
- `createOrReplaceTempView("lote_atual")` (módulo 6): dá ao DataFrame um nome temporário para ser usado no SQL.
- `lote_df.sparkSession`: a sessão do Spark do próprio lote. Use-a em vez da variável `spark` de fora (veja a Pegadinha).
- O MERGE, linha a linha:
  - `MERGE INTO ... t`: o destino, com o apelido `t` (de *target*, alvo).
  - `USING lote_atual s`: a origem, com o apelido `s` (de *source*, fonte).
  - `ON t.sensor = s.sensor`: a chave que liga as duas.
  - `WHEN MATCHED AND s.ts > t.ts THEN UPDATE SET *`: se o sensor já existe **e** a leitura nova é mais recente, atualiza **todas** as colunas (`*` = todas) com os valores da origem.
  - `WHEN NOT MATCHED THEN INSERT *`: se o sensor não existe no destino, insere a linha com todas as colunas.
- `.foreachBatch(upsert_ultima)`: passa a função **pelo nome, sem parênteses**. Você está entregando a receita ao Spark, não executando-a agora.
- Como a origem é uma pasta de arquivos (e não uma tabela), o stream é iniciado com `.start()`.

O que aparece: uma linha por sensor (`s1` a `s4`), cada uma com a temperatura e o `ts` da sua leitura **mais recente**. Por exemplo, `s1` aparece com 23.7 às 12:08, a última das três leituras dele.

Repare em dois cuidados:

1. O lote é **deduplicado por sensor** antes do MERGE. Essa é a regra de ouro do MERGE: **uma linha de origem por chave**. Se a origem tivesse duas linhas do mesmo sensor, o MERGE não saberia qual usar e falharia.
2. `WHEN MATCHED AND s.ts > t.ts`: um lote com dados atrasados não sobrescreve uma leitura mais nova que já está no destino.

## Na vida real

- `foreachBatch` + MERGE é o padrão para manter tabelas de "situação atual" (último status do pedido, último cadastro do cliente) a partir de um fluxo de eventos ou de **CDC** (*Change Data Capture*: o fluxo de inserções, alterações e exclusões vindo de um banco de dados de origem).
- Se uma falha acontecer no meio, o mesmo lote pode ser processado de novo. O `lote_id` ajuda a tornar a escrita **idempotente**, ou seja, rodar duas vezes dá o mesmo resultado que rodar uma. Para gravações que só acrescentam linhas, o Delta tem duas opções de escrita, `.option("txnAppId", nome_do_stream)` e `.option("txnVersion", lote_id)`: o Delta anota o par e ignora uma segunda gravação com o mesmo par, em vez de duplicar as linhas. O MERGE deste exemplo já é idempotente por natureza: atualizar um sensor com o mesmo valor duas vezes não muda nada.

> **Pegadinha:** dentro do `foreachBatch`, use o `sparkSession` do próprio lote (`lote_df.sparkSession`), não uma variável `spark` de fora. Com **Spark Connect** (o modo do Databricks atual em que o seu Python é um cliente e o processamento acontece num servidor, visto no módulo 1), a função roda num contexto diferente e referências externas podem não existir.

# @module n=9 title="PySpark de produção" goal="Organizar código em funções, parametrizar, validar qualidade, testar com assertDataFrameEqual e operar tabelas Delta pela API."

O último passo: transformar notebooks que funcionam em **código de produção**, isto é, código que roda sozinho, todo dia, sem ninguém olhando, e do qual a empresa depende. Para isso, ele precisa ser:

- **legível**: outra pessoa entende e consegue mudar;
- **testado**: há uma forma automática de saber se ele continua certo;
- **parametrizado**: datas e nomes de ambiente vêm de fora, em vez de ficarem fixos no código;
- **seguro para rodar de novo**: se o job falhar e for reexecutado, os dados não duplicam.

# @lesson id=py-9-1 mod=9 title="Código organizado: funções de transformação, parâmetros e validação"

## Uma transformação = uma função

O padrão profissional é este: cada etapa do pipeline é uma **função** que recebe um DataFrame e devolve outro.

Melhor ainda se a função for **pura**: ela só calcula e devolve o resultado, **sem efeitos colaterais**. Efeito colateral é qualquer coisa que a função faz "por fora" além de devolver o resultado: gravar uma tabela, imprimir, mandar um e-mail. Uma função pura é como uma receita de bolo escrita no papel: dá sempre o mesmo bolo com os mesmos ingredientes, e ler a receita não suja a cozinha. Por isso ela é fácil de testar e de reaproveitar.

### O Python das funções, em detalhe

Você já viu funções com `def` no módulo 2 (`limpar_clientes`). Esta lição usa algumas peças a mais. Veja todas num exemplo pequeno:

```python
def dobro(numero: int, vezes: int = 2) -> int:
    """Multiplica o número por 'vezes' (2, se nada for dito)."""
    return numero * vezes

print(dobro(5))        # usa o valor padrão de vezes
print(dobro(5, 3))     # informa vezes = 3
```

O que cada parte faz:

- `def dobro(...):` define uma função chamada `dobro`. O código dela é o bloco recuado (com espaços à esquerda) logo abaixo.
- `numero` e `vezes`: os **parâmetros**, os valores que a função recebe quando é chamada.
- `: int`: uma **anotação de tipo** (*type hint*). Diz a quem lê que `numero` deve ser um número inteiro. O Python **não** confere isso ao rodar: é documentação, que editores e ferramentas usam para avisar de erros.
- `vezes: int = 2`: um **valor padrão**. Se quem chama não informar `vezes`, vale 2.
- `-> int`: anotação do tipo que a função **devolve**.
- `"""..."""` logo na primeira linha: a **docstring**, um texto que documenta o que a função faz. Ela aparece na ajuda do editor.
- `return`: devolve o resultado para quem chamou.

O resultado é `10` (5 × 2, usando o padrão) e depois `15` (5 × 3).

### As funções do pipeline

Agora as mesmas peças, com DataFrames:

```python
from pyspark.sql import DataFrame, functions as F   # importa duas coisas do mesmo pacote, numa linha só

def apenas_validas(df: DataFrame) -> DataFrame:
    """Remove vendas com valor ou quantidade inválidos."""
    return df.filter((F.col("valor_total") > 0) & (F.col("quantidade") > 0))

def com_dia(df: DataFrame, coluna_ts: str = "data_hora") -> DataFrame:
    """Acrescenta a coluna dia a partir de um timestamp."""
    return df.withColumn("dia", F.to_date(coluna_ts))

def receita_diaria(df: DataFrame) -> DataFrame:
    """Agrega por dia e loja."""
    return (df.groupBy("dia", "id_franquia")
              .agg(F.count("*").alias("vendas"), F.round(F.sum("valor_total"), 2).alias("receita")))
```

Esta célula **não mostra nada**: ela só define as três funções (as receitas). Elas serão usadas na próxima célula.

- `DataFrame` é o **tipo** dos DataFrames do PySpark. Ele foi importado só para as anotações (`df: DataFrame`) dizerem "aqui entra e sai um DataFrame".
- `apenas_validas`: mantém só as vendas com valor e quantidade maiores que zero (o `&` "e" do módulo 1).
- `com_dia`: cria a coluna `dia` a partir de um timestamp. O nome da coluna de origem é um parâmetro com valor padrão `"data_hora"`, então a mesma função serve para outras tabelas.
- `receita_diaria`: uma linha por dia e loja, com o número de vendas e a receita (módulo 3).

### Compor as funções com `transform`

O pipeline vira uma sequência legível com `transform`:

```python
vendas = spark.table("samples.padaria.vendas")
gold = (vendas
        .transform(apenas_validas)     # 1. limpa
        .transform(com_dia)            # 2. acrescenta o dia
        .transform(receita_diaria))    # 3. agrega
gold.orderBy("dia", "id_franquia").show(5)
```

`df.transform(f)` é só `f(df)`: chama a função `f` passando o DataFrame. Repare que a função vai **sem parênteses** (`apenas_validas`, e não `apenas_validas()`): você entrega a função para o `transform` chamar.

Não confunda com o `F.transform` do módulo 5: aquele é uma função de coluna que aplica uma `lambda` a cada item de um array. Este é um **método do DataFrame** (`df.transform`) que aplica uma função ao DataFrame inteiro. Só o nome é igual.

A vantagem fica clara comparando com a forma sem `transform`, que se lê de dentro para fora: `receita_diaria(com_dia(apenas_validas(vendas)))`. Com `transform`, a ordem do código é a ordem dos passos.

O que aparece: as 5 primeiras linhas da tabela gold, com as colunas `dia`, `id_franquia`, `vendas` (quantidade de vendas) e `receita`, ordenadas por dia e loja.

## Parâmetros

Valores fixos espalhados no código (`"main"`, `"2025-01-01"`) obrigam a editar o código para rodar em outro ambiente ou outro período. O certo é recebê-los como **parâmetros**.

Nos notebooks do Databricks, os parâmetros chegam por **widgets**: pequenas caixas de entrada que aparecem no topo do notebook. Quando o notebook roda dentro de um job agendado, os parâmetros do job preenchem essas caixas.

```python
dbutils.widgets.text("catalogo", "main")             # cria a caixa "catalogo", com valor padrão "main"
dbutils.widgets.text("data_inicio", "2025-01-01")    # cria a caixa "data_inicio"

catalogo = dbutils.widgets.get("catalogo")           # lê o valor atual da caixa (sempre como texto)
data_inicio = dbutils.widgets.get("data_inicio")
print(catalogo, data_inicio)

recorte = vendas.filter(F.col("data_hora") >= F.lit(data_inicio).cast("timestamp"))
print(recorte.count())
```

O que cada parte faz:

- `dbutils`: um conjunto de utilitários que o Databricks deixa pronto em todo notebook, como o `spark`. `dbutils.widgets` cuida dos widgets.
- `dbutils.widgets.text(nome, padrão)`: cria uma caixa de texto com esse nome e esse valor inicial.
- `dbutils.widgets.get(nome)`: lê o que está na caixa. O valor vem **sempre como texto** (string), mesmo que pareça uma data ou um número.
- `F.lit(data_inicio).cast("timestamp")` (módulo 1): transforma o texto `"2025-01-01"` numa constante do tipo timestamp, para comparar com `data_hora` de forma correta.

O que aparece: `main 2025-01-01` (os valores lidos) e o número de vendas a partir dessa data (400 no simulador, ou seja, todas).

Com isso, o mesmo código roda em **dev** (o ambiente de desenvolvimento, onde você testa) e em **prod** (produção, com os dados reais), que usam catálogos diferentes, e reprocessa qualquer período sem mudar uma linha.

## Validar antes de gravar

Um pipeline que grava dado ruim é pior que um que falha: o dado ruim chega ao painel do diretor e ninguém percebe. Por isso, valide as regras de negócio e **falhe alto**: pare o job com uma mensagem de erro clara, para alguém investigar.

### As peças de Python novas

A função de validação usa um **dicionário** filtrado e o comando `raise`. Primeiro, as peças sozinhas, com números de mentira:

```python
problemas = {"receita negativa": 0, "dia nulo": 2}          # dicionário: nome da regra -> nº de linhas ruins
erros = {k: v for k, v in problemas.items() if v > 0}      # fica só com as regras que têm problema
print(erros)
print(bool({}), bool(erros))                                # dicionário vazio conta como "falso"
```

O que cada parte faz:

- `{"chave": valor, ...}`: um **dicionário**, uma coleção de pares chave e valor, como um índice remissivo: você procura pela chave e acha o valor.
- `problemas.items()`: devolve os pares `(chave, valor)` um por um.
- `for k, v in ...`: quando cada item é um par, o `for` pode separá-lo em duas variáveis de uma vez: `k` recebe a chave (`"dia nulo"`) e `v` o valor (`2`).
- `{k: v for k, v in ... if v > 0}`: uma **compreensão de dicionário**. Leia assim: "monte um dicionário novo com cada `k: v`, para cada par dos itens, **se** `v > 0`". É o mesmo jeito de montar listas com `[... for ... in ...]` que você viu no módulo 2, mas com chaves `{}`.
- `bool(...)`: mostra se um valor conta como verdadeiro ou falso. Um dicionário **vazio** conta como `False`; com qualquer item, `True`.

O que aparece: `{'dia nulo': 2}` e depois `False True`.

### A função de validação

```python
def validar(df: DataFrame) -> DataFrame:
    # 1. conta as linhas que quebram cada regra
    problemas = {
        "receita negativa": df.filter("receita < 0").count(),
        "dia nulo": df.filter("dia IS NULL").count(),
        "chave duplicada": df.groupBy("dia", "id_franquia").count().filter("count > 1").count(),
    }
    # 2. fica só com as regras quebradas
    erros = {k: v for k, v in problemas.items() if v > 0}
    # 3. se alguma regra foi quebrada, para tudo com uma mensagem clara
    if erros:
        raise ValueError(f"Validação falhou: {erros}")
    # 4. se passou, devolve o mesmo DataFrame, para o pipeline seguir
    return df

gold_validado = validar(gold)
print("validação ok:", gold_validado.count(), "linhas")
```

O que é novo:

- `df.groupBy("dia", "id_franquia").count()`: o atalho de contagem do módulo 4 (a checagem de ids duplicados). Ele cria uma coluna chamada `count`, com quantas linhas cada par (dia, loja) tem. `.filter("count > 1")` fica com os pares repetidos, e o último `.count()` diz quantos são. Na tabela gold, cada par deveria aparecer uma única vez.
- `if erros:`: "se `erros` não estiver vazio". Lembre: dicionário vazio conta como falso.
- `raise ValueError(...)`: **lança um erro** de propósito. A execução para ali, e a mensagem aparece em vermelho. Num job, isso marca a execução como falha e pode disparar um alerta. `ValueError` é o tipo de erro do Python para "valor inválido".
- `f"Validação falhou: {erros}"`: a f-string do módulo 1, que troca `{erros}` pelo valor da variável. O texto final fica, por exemplo, `Validação falhou: {'dia nulo': 2}`.

O que aparece: como a tabela gold não tem problemas, a função devolve o DataFrame e a célula imprime `validação ok:` seguido do número de linhas da gold (373 no simulador). Se alguma regra fosse quebrada, você veria algo como `ValueError: Validação falhou: {'dia nulo': 2}`.

Em pipelines declarativos do Lakeflow, essas regras viram **expectations** (expectativas): regras de qualidade escritas em cima da tabela, com métricas automáticas de quantas linhas passaram ou falharam. Em Python, elas são escritas com decoradores (o `@` antes de uma função, como o `@F.udf` do módulo 6), por exemplo `@dp.expect_or_fail` (falha o pipeline) e `@dp.expect_or_drop` (descarta a linha ruim), em que `dp` é o apelido do módulo de pipelines declarativos.

### Validar com uma ação só

Cada `count()` dentro de `validar` é uma **ação**, e cada ação recalcula o DataFrame (módulo 1). A mesma conferência pode ser feita numa **única** agregação, com `F.count_if` (módulo 3), que conta as linhas em que a condição é verdadeira:

```python
metricas = gold.agg(
    F.count_if(F.col("receita") < 0).alias("receita_negativa"),
    F.count_if(F.col("dia").isNull()).alias("dia_nulo"),
).first()                         # .first() traz a única linha do resultado para o Python
print(metricas.asDict())          # e .asDict() a mostra como dicionário
```

O que aparece: `{'receita_negativa': 0, 'dia_nulo': 0}`. É o mesmo tipo de dicionário que o `problemas` (aqui com duas das três regras), calculado com uma só leitura dos dados.

## Gravar de forma idempotente

**Idempotente** quer dizer: rodar duas vezes dá o mesmo resultado que rodar uma. Jobs são reexecutados o tempo todo (uma nova tentativa depois de falha, um reprocessamento de um período), e isso não pode duplicar dados.

Se o job fizesse `mode("append")` e rodasse duas vezes, cada dia apareceria duas vezes na tabela. Duas formas comuns de evitar isso:

**1. Substituir só o período reprocessado**, com `replaceWhere`:

```python
(gold_validado.write
    .mode("overwrite")
    .option("replaceWhere", f"dia >= '{data_inicio}'")      # substitui só o período reprocessado
    .saveAsTable("main.default.curso_receita_diaria"))
print(spark.table("main.default.curso_receita_diaria").count())
```

- `f"dia >= '{data_inicio}'"` monta o texto `dia >= '2025-01-01'`: uma condição SQL com o valor do widget. As aspas simples ficam dentro das duplas porque, no SQL, um valor de texto (aqui, a data) vai entre aspas simples.
- `mode("overwrite")` com `replaceWhere` apaga da tabela **só** as linhas que satisfazem essa condição e põe no lugar as linhas novas. O resto da tabela fica intacto. (Na primeira execução a tabela ainda não existe, e ela é simplesmente criada.)
- Rode a célula duas vezes: o número de linhas (373 no simulador) continua o mesmo, porque a segunda execução troca o período em vez de acrescentar.

**2. MERGE pela chave**, como o da lição de streaming: a linha de cada (dia, loja) é atualizada se já existe e inserida se não existe. Você verá a versão em Python na próxima lição.

E o `append` puro? Só é seguro em streaming, porque lá o **checkpoint** (módulo 8) garante que cada linha de entrada é gravada uma única vez.

## Logging

`print` serve para depurar (procurar defeitos enquanto você desenvolve). Em produção, use `logging`, o módulo de registro de mensagens do Python. Ele tem **níveis** de importância, e as mensagens vão para os **logs do driver** (o registro do processo principal, que o Databricks guarda e que você consulta depois na página do cluster ou do job):

```python
import logging                                   # traz o módulo de logging do Python
log = logging.getLogger("pipeline_vendas")       # um "registrador" com o nome do pipeline
log.setLevel(logging.INFO)                       # registra mensagens de nível INFO para cima
log.info("gold gravada com %d linhas", gold_validado.count())   # %d é trocado pelo número
print("log enviado")
```

O que cada parte faz:

- `logging.getLogger("pipeline_vendas")`: cria (ou reaproveita) um registrador com esse nome. O nome aparece nos logs e mostra de onde veio cada mensagem.
- Os níveis, do menos para o mais grave: `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`. `setLevel(logging.INFO)` diz "ignore só o `DEBUG`".
- `log.info(texto, valor)`: registra uma mensagem de nível INFO. O `%d` dentro do texto é um "espaço reservado" para um número inteiro, que é preenchido com o valor passado depois da vírgula.

O que aparece na célula: só `log enviado`. A mensagem do `log.info` não vai para a tela da célula: ela é entregue ao sistema de logs. (Mensagens de nível `WARNING` para cima costumam aparecer também na saída da célula.)

## Na vida real

- As funções de transformação vão para **arquivos `.py`** no repositório Git do time (no Databricks, nas *Git folders*, pastas ligadas a um repositório Git) e são importadas nos notebooks com `from ... import ...`. O notebook vira só a "cola": ler parâmetros, chamar funções, gravar.
- Com **Databricks Asset Bundles** (arquivos de configuração que descrevem jobs e pipelines), o mesmo código é implantado em dev e prod com parâmetros diferentes (veja o módulo 5 da trilha da certificação).

> **Pegadinha:** cada `count()` dentro de `validar` é uma ação: com 3 regras, o DataFrame é calculado 3 vezes. Em dados grandes, grave numa tabela temporária antes de validar, ou calcule as métricas numa única agregação (`agg(F.count_if(...), F.count_if(...))`, como na seção "Validar com uma ação só").

# @lesson id=py-9-2 mod=9 title="Testes com assertDataFrameEqual e a API Delta"

## Por que testar transformações

Uma função de transformação é código, e código pode ter defeito (*bug*). Um **teste automatizado** é um pequeno programa que:

1. roda a função com **dados pequenos e conhecidos**, escritos à mão;
2. compara o que saiu com o **resultado esperado**, que você calculou de cabeça;
3. avisa se forem diferentes.

Quando alguém mudar a função daqui a seis meses, o teste avisa na hora se algo quebrou, antes de o dado errado chegar à produção.

## assertDataFrameEqual

O PySpark, a partir da versão 3.5, traz utilitários de teste no pacote `pyspark.testing`. O principal é o `assertDataFrameEqual` ("afirme que os DataFrames são iguais"): se forem iguais, não acontece nada; se forem diferentes, ele lança um erro.

```python
from pyspark.sql import functions as F
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

# a função que queremos testar (a mesma da lição anterior)
def apenas_validas(df):
    return df.filter((F.col("valor_total") > 0) & (F.col("quantidade") > 0))

# 4 vendas de teste: (id, valor_total, quantidade)
entrada = spark.createDataFrame(
    [(1, 10.0, 2),     # válida
     (2, -5.0, 1),     # inválida: valor negativo
     (3, 8.0, 0),      # inválida: quantidade zero
     (4, 3.5, 1)],     # válida
    "id INT, valor_total DOUBLE, quantidade INT")

# o que deveria sobrar: só as linhas 1 e 4
esperado = spark.createDataFrame(
    [(1, 10.0, 2), (4, 3.5, 1)],
    "id INT, valor_total DOUBLE, quantidade INT")

assertDataFrameEqual(apenas_validas(entrada), esperado)   # compara o real com o esperado
print("teste passou")
```

A função é definida de novo aqui para que esta lição funcione sozinha, mesmo sem rodar a anterior.

O que aparece: `teste passou`. Se a função tivesse um defeito (por exemplo, `>= 0` no lugar de `> 0`, deixando passar a linha 3), o `assertDataFrameEqual` lançaria um erro e o `print` nem chegaria a rodar.

Por padrão, a **ordem das linhas não importa**, porque DataFrames não têm ordem garantida (as partições podem chegar em qualquer ordem).

### Quando o teste falha

Para ver como é uma falha, compare com um resultado esperado errado. O `try`/`except` segura o erro para a célula não parar:

```python
errado = spark.createDataFrame([(1, 10.0, 2)], "id INT, valor_total DOUBLE, quantidade INT")   # faltando a linha 4
try:
    assertDataFrameEqual(apenas_validas(entrada), errado)
except AssertionError as e:      # AssertionError: o tipo de erro de "afirmação falsa"
    print(str(e)[:400])          # mostra só os primeiros 400 caracteres da mensagem
```

O que é novo:

- `AssertionError`: o tipo de erro que o Python (e o `assertDataFrameEqual`) lança quando uma afirmação é falsa. O `except AssertionError as e` captura só esse tipo e guarda o erro na variável `e`.
- `str(e)[:400]`: `str(e)` transforma o erro em texto, e `[:400]` é um **fatiamento**: pega do início até o caractere 400. Serve para a mensagem não ficar enorme.

O que aparece: uma mensagem que começa com `[DIFFERENT_ROWS] Results do not match` ("os resultados não batem") e lista, lado a lado, as linhas do resultado real (*actual*) e do esperado (*expected*), para você ver onde está a diferença. Aqui, o real tem 2 linhas e o esperado só 1. O formato exato da mensagem varia um pouco entre o Databricks e este simulador.

### Parâmetros úteis

- `checkRowOrder=True`: passa a exigir a mesma ordem de linhas. Use quando a ordem faz parte do resultado (um ranking, por exemplo).
- `rtol` e `atol`: tolerância para números com casas decimais (`DOUBLE`, os números de **ponto flutuante**). O computador guarda esses números de forma aproximada, e contas simples podem sair com uma diferença minúscula:

```python
print(0.1 + 0.2)           # não dá exatamente 0.3
print(0.1 + 0.2 == 0.3)    # por isso a comparação exata falha
```

O que aparece: `0.30000000000000004` e `False`. Com `atol=1e-6` (tolerância absoluta de 0,000001) ou `rtol` (tolerância relativa, uma fração do valor), o teste aceita diferenças desse tamanho como "iguais".

### assertSchemaEqual

`assertSchemaEqual` compara só os **schemas** (nomes e tipos das colunas), sem olhar os dados. O schema esperado é escrito com `StructType` e `StructField`, que você viu no módulo 1:

```python
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType
assertSchemaEqual(entrada.schema, StructType([
    StructField("id", IntegerType()),             # coluna id, inteiro
    StructField("valor_total", DoubleType()),     # coluna valor_total, decimal
    StructField("quantidade", IntegerType())]))   # coluna quantidade, inteiro
print("schema ok")
```

O que aparece: `schema ok`, porque o schema de `entrada` tem exatamente essas três colunas, com esses tipos.

## Estrutura de testes num projeto

Num projeto de verdade, funções e testes ficam em arquivos separados, numa estrutura de pastas como esta:

```text
meu_projeto/
  src/transformacoes.py      # as funções puras
  tests/test_transformacoes.py
  notebooks/pipeline.py      # cola: parâmetros, leitura, chamadas, escrita
```

Os testes costumam ser escritos para o **pytest**, a ferramenta de testes mais usada em Python. Ela procura arquivos e funções cujo nome começa com `test_` e roda cada uma. Este bloco é só ilustração (não roda aqui, porque depende dos arquivos do projeto):

```python norun
# tests/test_transformacoes.py
import pytest                                            # a ferramenta de testes
from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual
from src.transformacoes import apenas_validas            # importa a função do arquivo src/transformacoes.py

@pytest.fixture(scope="session")                         # "fixture": algo que o pytest prepara para os testes
def spark():
    return SparkSession.builder.getOrCreate()            # cria (ou reaproveita) uma sessão do Spark

def test_remove_valores_invalidos(spark):                # o pytest roda toda função que começa com test_
    entrada = spark.createDataFrame([(1, 10.0, 2), (2, -5.0, 1)], "id INT, valor_total DOUBLE, quantidade INT")
    esperado = spark.createDataFrame([(1, 10.0, 2)], "id INT, valor_total DOUBLE, quantidade INT")
    assertDataFrameEqual(apenas_validas(entrada), esperado)
```

O que cada parte faz:

- Fora do Databricks, não existe um `spark` pronto. A função `spark()` marcada com `@pytest.fixture` cria a sessão. `SparkSession.builder.getOrCreate()` quer dizer "monte uma sessão do Spark, ou devolva a que já existe".
- `scope="session"`: a sessão é criada **uma vez** para todos os testes, e não uma vez por teste (criar uma sessão do Spark é lento).
- `def test_remove_valores_invalidos(spark):`: o pytest vê que o parâmetro se chama `spark`, igual à fixture, e entrega a sessão criada por ela.
- O corpo do teste é o mesmo padrão que você rodou acima: entrada, esperado, `assertDataFrameEqual`.

Os testes rodam no **CI** (*Continuous Integration*, integração contínua: um serviço como GitHub Actions ou Azure DevOps que roda os testes sozinho) a cada **pull request** (o pedido para juntar uma mudança ao código principal). Se um teste falhar, a mudança não entra. O Spark usado ali pode ser um Spark local ou o **Databricks Connect**, que conecta o Python da sua máquina a um cluster do Databricks.

## A API Delta em Python

Tudo o que você faz com SQL numa tabela Delta (MERGE, UPDATE, DELETE, histórico) também pode ser feito em Python, com o `DeltaTable`, que vem do pacote `delta.tables`. O exemplo abaixo faz o mesmo tipo de MERGE (upsert) da lição de streaming, agora com métodos Python em vez de SQL:

```python
from delta.tables import DeltaTable

# 1. uma tabela de clientes com 2 linhas
spark.sql("CREATE OR REPLACE TABLE main.default.curso_dim_cliente (id INT, nome STRING, cidade STRING)")
spark.sql("INSERT INTO main.default.curso_dim_cliente VALUES (1, 'Ana', 'Recife'), (2, 'Bia', 'Natal')")

# 2. um "apontador" para a tabela, e as mudanças que chegaram
destino = DeltaTable.forName(spark, "main.default.curso_dim_cliente")
mudancas = spark.createDataFrame([(2, "Bia", "Fortaleza"), (3, "Caio", "Olinda")], "id INT, nome STRING, cidade STRING")

# 3. o MERGE
(destino.alias("t")                              # destino, com apelido t
    .merge(mudancas.alias("s"), "t.id = s.id")   # origem com apelido s, e a condição que liga as duas
    .whenMatchedUpdateAll()                      # id já existe: atualiza todas as colunas
    .whenNotMatchedInsertAll()                   # id não existe: insere a linha
    .execute())                                  # só aqui o MERGE roda

# 4. conferir o resultado e o histórico
destino.toDF().orderBy("id").show()
destino.history().select("version", "operation").show()
```

O que é novo:

- `CREATE OR REPLACE TABLE`: cria a tabela, ou a recria do zero se já existir. Assim, o exemplo pode ser rodado várias vezes e sempre começa igual.
- `DeltaTable.forName(spark, nome)`: devolve um objeto que representa a tabela Delta com esse nome. Não é um DataFrame: é um "apontador" com métodos para alterar a tabela.
- `.alias("t")` e `.alias("s")`: apelidos, como os do módulo 4, usados na condição `"t.id = s.id"`.
- `whenMatchedUpdateAll()` e `whenNotMatchedInsertAll()`: os equivalentes de `WHEN MATCHED THEN UPDATE SET *` e `WHEN NOT MATCHED THEN INSERT *`.
- `.execute()`: até aqui, você só **descreveu** o MERGE. É o `execute` que o executa.
- `destino.toDF()`: transforma a tabela num DataFrame comum, para usar `orderBy` e `show`.
- `destino.history()`: o histórico de versões da tabela (o mesmo do `DESCRIBE HISTORY` em SQL), como DataFrame.

O que aparece:

- A tabela com 3 clientes: Ana continua em Recife (não estava nas mudanças), Bia passou de Natal para **Fortaleza** (atualizada) e Caio entrou, em Olinda (inserido).
- O histórico, da mais nova para a mais antiga: versão 2 (`MERGE`), versão 1 (`WRITE`, o INSERT) e versão 0 (a criação, que aparece cortada como `CREATE OR REPLACE...` porque o `show` corta textos com mais de 20 caracteres). São 3 versões na primeira execução. Se você rodar a célula de novo, o `CREATE OR REPLACE` substitui o conteúdo mas mantém o histórico, e cada execução acrescenta mais versões.

Outros métodos úteis do `DeltaTable`:

- `.update(condição, {coluna: valor})`: altera as linhas que satisfazem a condição. O segundo argumento é um dicionário "coluna → novo valor", por exemplo `destino.update("id = 1", {"cidade": "'Olinda'"})` (o valor é uma expressão SQL, por isso o texto vai entre aspas simples).
- `.delete(condição)`: apaga as linhas que satisfazem a condição.
- `.restoreToVersion(n)`: volta a tabela ao conteúdo da versão `n` do histórico (*time travel*, "viagem no tempo"). A volta em si é registrada como uma versão nova.
- `.optimize().executeCompaction()`: junta arquivos pequenos em arquivos maiores, o mesmo que `OPTIMIZE` em SQL.
- `.vacuum()`: apaga do disco os arquivos que já não fazem parte da tabela há mais tempo que o período de retenção (7 dias, por padrão), o mesmo que `VACUUM` em SQL. Depois dele, não dá mais para voltar a versões que usavam esses arquivos.

## Juntando tudo: o esqueleto de um job de produção

Este é o notebook "cola" de um job real, usando tudo o que você viu neste módulo. É só ilustração: os nomes de tabelas e o arquivo `src/transformacoes.py` são de um projeto imaginário.

```python norun
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from src.transformacoes import apenas_validas, com_dia, receita_diaria, validar   # funções testadas

# 1. parâmetros (vêm do job)
catalogo = dbutils.widgets.get("catalogo")
data_inicio = dbutils.widgets.get("data_inicio")

# 2. leitura: f-string monta o nome completo, por exemplo "prod.vendas.transacoes"
origem = (spark.table(f"{catalogo}.vendas.transacoes")
          .filter(F.col("data_hora") >= F.lit(data_inicio).cast("timestamp")))

# 3. transformações e validação, na ordem
gold = (origem
        .transform(apenas_validas)
        .transform(com_dia)
        .transform(receita_diaria)
        .transform(validar))         # se a validação falhar, o job para aqui e nada é gravado

# 4. gravação idempotente: MERGE pela chave (dia + loja)
alvo = DeltaTable.forName(spark, f"{catalogo}.gold.receita_diaria")
(alvo.alias("t")
     .merge(gold.alias("s"), "t.dia = s.dia AND t.id_franquia = s.id_franquia")
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())
```

Repare que a chave do MERGE aqui tem **duas** colunas (`dia` e `id_franquia`), ligadas por `AND`: uma linha da gold é "a mesma" quando o dia **e** a loja coincidem.

O resultado: parametrizado, validado, idempotente (MERGE pela chave) e com a lógica em funções testadas. É isso que uma vaga de engenharia de dados espera ver no seu código.

## Na vida real

- Teste as **regras de negócio** (filtros, cálculos, deduplicação), não o Spark: você não precisa testar que `groupBy` funciona.
- Dados de teste pequenos e escritos à mão, cobrindo os **casos de borda** (as situações extremas, onde os bugs se escondem): nulo, vazio, duplicado, valor negativo, data no limite.

> **Pegadinha:** `assertDataFrameEqual` compara **tipos** também. `createDataFrame([(1,)])` (uma lista com uma linha de uma coluna só; a vírgula em `(1,)` é o que faz o Python entender um grupo de um elemento, e não um número entre parênteses) gera uma coluna `bigint`, e sua função pode devolver `int`. Os valores são iguais, mas o teste falha. Defina o schema dos DataFrames de teste explicitamente, como nos exemplos.
