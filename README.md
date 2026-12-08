# Lakehouse Lab

App pessoal de estudos para a certificação **Databricks Certified Data Engineer Associate** e para trabalhar com Databricks e PySpark.

Funciona no navegador e pode ser instalado na tela inicial do iPhone (Safari → Compartilhar → Adicionar à Tela de Início).

## O que tem

- **Trilha guiada** em 7 módulos, na ordem do guia oficial da prova: lições com código executável, labs corrigidos e checkpoints.
- **Desafios de código**: completar com peças, montar o código na ordem e escrever o comando.
- **Prática**: simulado de 45 questões, quiz por seção, flashcards e revisão de erros, liberados conforme o avanço.
- **Projetos** no estilo do trabalho real (júnior e pleno).
- **Laboratório** que imita o workspace: notebooks PySpark e SQL, catálogo, jobs, pipelines Lakeflow, Spark UI e terminal com bundles.

## Como o motor funciona

Não há servidor. O Python 3.12 roda no próprio aparelho com [Pyodide](https://pyodide.org) (WebAssembly), e a pasta `engine/` simula a API do PySpark, Delta Lake e Unity Catalog sobre SQLite. O primeiro acesso baixa cerca de 12 MB; depois o service worker guarda tudo e o app funciona offline.

É um simulador para estudo: a sintaxe e os comportamentos seguem o Databricks, mas não é o Spark de verdade.
