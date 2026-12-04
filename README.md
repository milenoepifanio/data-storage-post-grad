# Armazenamento e Gestão de Dados com Data Lake e Data Lakehouse

Material de revisão técnica — Pós-graduação em Engenharia de Dados.

> Resumo elaborado a partir da ementa da Data Science Academy, complementado com conceitos técnicos e exemplos ilustrativos. Não substitui os materiais originais das aulas.

## Sumário

1. [Fundamentos de arquiteturas de dados](#1-fundamentos-de-arquiteturas-de-dados)
2. [Arquitetura de Data Lakes](#2-arquitetura-de-data-lakes)
3. [Infraestrutura e custos](#3-infraestrutura-e-custos)
4. [Data Lake local](#4-data-lake-local)
5. [Data Lake na AWS](#5-data-lake-na-aws)
6. [Gestão e governança](#6-gestão-e-governança)
7. [Arquitetura Lakehouse](#7-arquitetura-lakehouse)
8. [Databricks](#8-databricks)
9. [Delta Lake](#9-delta-lake)
10. [Formatos de tabelas](#10-formatos-de-tabelas)
11. [Pipelines de engenharia de dados](#11-pipelines-de-engenharia-de-dados)
12. [RAG e inteligência artificial](#12-rag-e-inteligência-artificial)
13. [Consultoria em dados e IA](#13-consultoria-em-dados-e-ia)
14. [Laboratórios e projeto final](#14-laboratórios-e-projeto-final)
15. [Boas práticas](#15-boas-práticas)
16. [Referências](#16-referências)

## 1. Fundamentos de arquiteturas de dados

### Data Stack

Uma **Data Stack** é o conjunto de tecnologias utilizadas para coletar, armazenar, transformar, governar e disponibilizar dados. Uma Modern Data Stack geralmente combina serviços em nuvem, armazenamento escalável, ELT e ferramentas especializadas.

```mermaid
flowchart LR
    A[Fontes] --> B[Ingestão]
    B --> C[Armazenamento]
    C --> D[Transformação]
    D --> E[BI e IA]
    F[Governança e observabilidade] -.-> C
    F -.-> D
```

### Data Warehouse

Repositório integrado e orientado à análise histórica, otimizado para consultas OLAP, relatórios e indicadores. Tradicionalmente utiliza dados estruturados, modelagem dimensional e schema-on-write.

### Data Lake

Repositório escalável que armazena dados estruturados, semiestruturados e não estruturados, frequentemente em formato original. Permite separar armazenamento e processamento e aplicar esquemas conforme a necessidade de consumo.

### Data Lakehouse

Arquitetura que combina a flexibilidade e economia do Data Lake com recursos de gerenciamento de tabelas, confiabilidade transacional e desempenho analítico associados ao Data Warehouse. Suporta BI, engenharia de dados e machine learning sobre uma base compartilhada.

| Característica | Data Warehouse | Data Lake | Data Lakehouse |
|---|---|---|---|
| Dados | Principalmente estruturados | Todos os tipos | Todos os tipos |
| Esquema típico | Schema-on-write | Schema-on-read | Ambos |
| Transações ACID | Nativas | Dependem da camada adicional | Via formato de tabela |
| Consumo | BI e SQL | Exploração e ML | BI, SQL e ML |
| Desafio | Modelagem e custos | Governança e consistência | Complexidade operacional |
| Exemplos | Redshift, BigQuery | S3, HDFS, ADLS | Databricks, plataformas com Iceberg ou Delta |

Essas categorias não são rígidas: produtos modernos podem oferecer recursos de mais de uma arquitetura.

### Schema-on-read vs. Schema-on-write

- **Schema-on-read:** a estrutura é interpretada na leitura, favorecendo flexibilidade.
- **Schema-on-write:** a estrutura é validada na gravação, favorecendo consistência.
- Um esquema rígido pode gerar tabelas esparsas quando atributos não se aplicam a muitos registros; o desperdício físico depende da compressão e do formato de armazenamento.

## 2. Arquitetura de Data Lakes

### Componentes principais

| Componente | Responsabilidade | Exemplos |
|---|---|---|
| Ingestão | Capturar dados de fontes | Kafka, Airbyte, Flume |
| Storage | Persistir arquivos | S3, ADLS, GCS, HDFS |
| Compute | Transformar e consultar | Spark, Trino, Hive |
| Catálogo | Registrar esquemas e localização | Glue Data Catalog, Hive Metastore |
| Orquestração | Agendar e coordenar dependências | Airflow, Databricks Jobs |
| Consumo | Disponibilizar informações | Power BI, notebooks, APIs |

### Processamento distribuído

Um cluster é um conjunto de máquinas (nodes) que cooperam para executar tarefas. No Spark, o driver coordena a execução e os executors processam partições dos dados. Distribuir processamento permite trabalhar com volumes maiores, mas envolve custos de comunicação, shuffle e gerenciamento.

### Batch e streaming

| Aspecto | Batch | Streaming |
|---|---|---|
| Execução | Lotes delimitados | Fluxo contínuo ou microlotes |
| Latência | Geralmente maior | Geralmente menor |
| Aplicação | Relatórios diários, backfill | Eventos, telemetria, alertas |
| Tecnologias | Spark, Hive, MapReduce | Kafka, Flink, Spark Structured Streaming |

Middleware orientado a mensagens desacopla produtores e consumidores. Kafka, por exemplo, mantém eventos em tópicos particionados, permitindo consumo independente e reprocessamento conforme a retenção.

### Formatos de arquivos

| Formato | Organização | Uso |
|---|---|---|
| CSV | Texto tabular | Intercâmbio simples |
| JSON | Texto hierárquico | APIs e eventos |
| Avro | Binário orientado a registros | Mensageria e serialização |
| Parquet | Colunar | Analytics e processamento distribuído |
| ORC | Colunar | Consultas analíticas |

Parquet permite ler apenas colunas necessárias e aproveitar estatísticas para reduzir leitura. Particionamento, compressão e tamanho adequado dos arquivos ajudam a reduzir I/O.

### Benefícios e desafios

- Benefícios: flexibilidade, escalabilidade, retenção de dados brutos e suporte a múltiplos consumidores.
- Desafios: arquivos pequenos, duplicidade, ausência de catálogo, controle de acesso, qualidade e custos de processamento.
- **Data Swamp:** Data Lake sem organização e governança suficientes para localizar e confiar nos dados.

## 3. Infraestrutura e custos

| Aspecto | On-premises | Cloud |
|---|---|---|
| Investimento | Hardware e instalação | Consumo de serviços |
| Escalabilidade | Aquisição de capacidade | Provisionamento sob demanda |
| Administração | Equipe própria | Responsabilidade compartilhada |
| Custos | CAPEX e OPEX | Predominantemente OPEX |
| Controle | Maior controle físico | Dependente do provedor |

**CAPEX** representa investimento em ativos; **OPEX**, despesas operacionais recorrentes. O custo total de propriedade (TCO) deve considerar armazenamento, compute, rede, licenças, segurança, backup e pessoal.

### Cenários da ementa

| Cenário | Ingestão mensal | Volume bruto após 12 meses* |
|---|---:|---:|
| Data Lake local | 10 TB | 120 TB |
| Data Lake cloud | 10 TB | 120 TB |
| Lakehouse cloud | 100 TB | 1.200 TB |

\* Sem exclusão, compressão ou replicação. O terceiro cenário não é diretamente comparável aos demais, pois tem volume e requisitos diferentes.

Estimativa simplificada: custo mensal = storage + compute + transferência + serviços + operação. Para on-premises, incluir amortização de hardware. Considerar retenção, crescimento, cópias e frequência de acesso. Não há valores monetários na ementa para reproduzir o orçamento original.

## 4. Data Lake local

### Planejamento e implementação

Definir fontes, volumes, latência, requisitos de disponibilidade e segurança. Preparar ambiente Linux, Windows ou macOS, preferencialmente isolado para garantir reprodutibilidade. Docker pode facilitar laboratórios; não implica alta disponibilidade em produção.

```mermaid
flowchart LR
    A[Arquivos e bancos] --> B[Ingestão]
    B --> C[Storage distribuído]
    C --> D[Spark]
    D --> E[Dados tratados]
    E --> F[Analytics]
```

Exemplo de processamento local com PySpark:

```python
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("DataLake").getOrCreate()
df = spark.read.option("header", True).csv("data/raw/vendas.csv")
clean = df.withColumn("valor", F.col("valor").cast("decimal(18,2)"))
clean = clean.filter(F.col("valor").isNotNull())
clean.write.mode("overwrite").parquet("data/processed/vendas")
```

Em produção, evitar sobrescritas indiscriminadas; definir esquema explícito, idempotência, tratamento de registros inválidos e recuperação de falhas.

### Operação

- Segurança: autenticação, autorização, criptografia e auditoria.
- Performance: particionamento, compactação de arquivos e análise de planos de execução.
- Backup: cópias independentes, testes de restauração e definição de RPO (perda aceitável de dados) e RTO (tempo aceitável de recuperação).
- Monitoramento: disponibilidade, capacidade, latência, falhas e consumo de recursos.

## 5. Data Lake na AWS

| Serviço | Finalidade |
|---|---|
| Amazon S3 | Armazenamento de objetos |
| AWS Glue | Catálogo e processamento ETL |
| Amazon Athena | Consultas SQL sobre dados no S3 |
| Amazon EMR | Processamento distribuído |
| AWS IAM | Identidades, roles e permissões |
| AWS Lake Formation | Governança e permissões sobre dados |
| AWS KMS | Gerenciamento de chaves |
| CloudWatch | Métricas, logs e alertas |

### Infrastructure as Code (IaC)

IaC permite definir infraestrutura em arquivos versionáveis, reduzindo configurações manuais e tornando ambientes reproduzíveis. Terraform utiliza configuração declarativa e mantém um estado que associa recursos definidos aos recursos provisionados.

```hcl
terraform {
  required_providers {
    aws = {
      source = "hashicorp/aws"
    }
  }
}
provider "aws" {
  region = "us-east-1"
}
variable "bucket_name" { type = string }
resource "aws_s3_bucket" "lake" {
  bucket = var.bucket_name
}
resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
```

```bash
terraform init
terraform validate
terraform plan -var="bucket_name=nome-globalmente-unico"
terraform apply -var="bucket_name=nome-globalmente-unico"
```

Exemplo mínimo: exige credenciais AWS e pode gerar custos. Em produção, adicionar versionamento, criptografia conforme política, logs, lifecycle e estado remoto protegido. Não armazenar credenciais no Git.

**IAM Policy** define permissões; **IAM Role** é uma identidade assumível que fornece credenciais temporárias. Aplicar privilégio mínimo e separar permissões de leitura, escrita e administração.

## 6. Gestão e governança

| Conceito | Definição | Exemplo |
|---|---|---|
| Data Lineage | Rastreabilidade da origem e transformações | Identificar tabelas que alimentam um dashboard |
| Data Observability | Capacidade de compreender a saúde dos dados | Alertar sobre atraso ou mudança de volume |
| Data Quality | Adequação dos dados ao uso | Validar chaves e valores obrigatórios |
| Data Enrichment | Adição de contexto ou atributos | Associar clientes a regiões |
| Data Governance | Políticas, responsabilidades e controles | Definir acesso e retenção |
| Metadados | Informações sobre os dados | Esquema, proprietário, origem e atualização |
| Catálogo | Inventário pesquisável de ativos | Descobrir tabelas certificadas |

### Qualidade e observabilidade

Dimensões de qualidade: completude, unicidade, validade, consistência, precisão e atualidade. Observabilidade acompanha também volume, distribuição, esquema e linhagem.

```sql
-- Verificar duplicidade de chave
SELECT customer_id, COUNT(*) AS quantidade
FROM customers
GROUP BY customer_id
HAVING COUNT(*) > 1;
```

Definir regras, limites, responsáveis e ações de tratamento. Uma falha pode interromper o pipeline, gerar alerta ou encaminhar registros para quarentena, conforme criticidade.

### Segurança e privacidade

- RBAC: controle de acesso baseado em papéis.
- Criptografia em trânsito e em repouso.
- Mascaramento e controles por linha ou coluna, quando disponíveis.
- Auditoria, classificação de dados sensíveis e políticas de retenção alinhadas à LGPD.

## 7. Arquitetura Lakehouse

O Lakehouse adiciona uma camada de gerenciamento de tabelas ao armazenamento de objetos, permitindo transações, evolução de esquema e otimizações sem exigir que todos os dados sejam copiados para um warehouse separado.

### Arquitetura Medalhão

```mermaid
flowchart LR
    A[Fontes] --> B[Bronze: dados brutos]
    B --> C[Silver: dados tratados]
    C --> D[Gold: dados de negócio]
    D --> E[BI e Analytics]
    C --> F[Machine Learning]
```

| Camada | Responsabilidade |
|---|---|
| Bronze | Preservar dados de origem e metadados de ingestão |
| Silver | Limpar, validar, deduplicar, integrar e enriquecer |
| Gold | Disponibilizar agregações, fatos, dimensões e produtos de dados |

A arquitetura medalhão é um padrão lógico, não uma exigência de todo Lakehouse. ETL transforma antes de carregar no destino; ELT carrega antes de transformar. Ambos podem coexistir.

## 8. Databricks

Plataforma de dados e IA que integra processamento Spark, gerenciamento de tabelas, SQL analítico, orquestração e machine learning.

| Recurso | Finalidade |
|---|---|
| Workspace | Ambiente colaborativo de desenvolvimento |
| Unity Catalog | Governança, catálogo e linhagem |
| Compute | Recursos de execução de workloads |
| Notebooks | Desenvolvimento interativo em Python, SQL, Scala e R |
| Jobs e Tasks | Orquestração de tarefas e dependências |
| SQL Warehouse | Execução de consultas SQL analíticas |
| Dashboards | Visualização de indicadores |
| Vector Search | Recuperação por similaridade vetorial |
| Model Serving | Disponibilização de modelos via endpoints |

### Unity Catalog

Organização típica: `catalog.schema.table`. Centraliza permissões e metadados. Tabelas gerenciadas e externas diferem quanto à responsabilidade pelo ciclo de vida dos arquivos.

```sql
CREATE CATALOG IF NOT EXISTS engenharia;
CREATE SCHEMA IF NOT EXISTS engenharia.silver;
SELECT * FROM engenharia.silver.clientes;
```

O SELECT pressupõe uma tabela existente. A criação de catálogos exige permissões adequadas.

## 9. Delta Lake

Formato/camada de armazenamento de tabelas que utiliza arquivos Parquet e um log transacional (`_delta_log`) para registrar alterações e oferecer snapshots consistentes.

### Propriedades ACID

| Propriedade | Significado |
|---|---|
| Atomicity | Uma transação é efetivada integralmente ou não é efetivada |
| Consistency | A transação respeita as regras de integridade aplicáveis |
| Isolation | Transações concorrentes seguem garantias de isolamento |
| Durability | Alterações confirmadas permanecem persistidas |

### CRUD e UPSERT

Exemplos em SQL com suporte a Delta:

```sql
CREATE TABLE clientes (id INT, nome STRING) USING DELTA;
INSERT INTO clientes VALUES (1, 'Ana');
SELECT * FROM clientes;
UPDATE clientes SET nome = 'Ana Silva' WHERE id = 1;
DELETE FROM clientes WHERE id = 1;
```

```sql
MERGE INTO clientes AS target
USING novos_clientes AS source
ON target.id = source.id
WHEN MATCHED THEN UPDATE SET target.nome = source.nome
WHEN NOT MATCHED THEN INSERT (id, nome) VALUES (source.id, source.nome);
```

O MERGE pressupõe uma fonte existente e sem correspondências ambíguas. UPSERT atualiza registros existentes e insere novos; não garante idempotência automaticamente.

### Schema enforcement e evolution

Enforcement valida compatibilidade do esquema na escrita. Evolution permite alterações controladas, como adicionar colunas. Mudanças incompatíveis exigem planejamento para não quebrar consumidores.

### Time Travel e VACUUM

```sql
DESCRIBE HISTORY clientes;
SELECT * FROM clientes VERSION AS OF 1;
VACUUM clientes RETAIN 168 HOURS;
```

Time Travel consulta versões anteriores enquanto logs e arquivos necessários estiverem disponíveis. VACUUM remove arquivos obsoletos conforme retenção e pode inviabilizar consultas históricas. Avaliar leitores concorrentes, streaming e requisitos de recuperação antes de executar.

### Otimização

Compactação de arquivos, data skipping, particionamento e clustering podem melhorar desempenho. `OPTIMIZE` e recursos como liquid clustering dependem do ambiente e da versão. Evitar partições de alta cardinalidade e excesso de arquivos pequenos.

**Delta Lake não é Delta Live Tables:** o primeiro gerencia tabelas; o segundo é um framework de pipelines declarativos, também conhecido como Lakeflow Declarative Pipelines/Lakeflow Spark Declarative Pipelines.

## 10. Formatos de tabelas

| Aspecto | Delta Lake | Apache Iceberg | Apache Hudi |
|---|---|---|---|
| Metadados | Transaction log | Snapshots, manifests e metadados | Timeline de commits |
| ACID | Sim | Sim | Sim, conforme configuração |
| Evolução | Esquema | Esquema e particionamento | Esquema |
| Histórico | Time Travel | Snapshots e Time Travel | Consultas históricas conforme retenção |
| Destaque | Integração Spark/Databricks | Interoperabilidade entre engines | Ingestão incremental e upserts |

Hudi oferece estratégias Copy-on-Write (reescrita de arquivos) e Merge-on-Read (combinação de arquivos base e logs). Iceberg utiliza particionamento oculto, separando a lógica de consulta da organização física. A escolha depende de engines, catálogo, concorrência, padrões de atualização e maturidade operacional; todos podem atender múltiplos casos de uso.

## 11. Pipelines de engenharia de dados

### Batch, streaming e incremental

Carga completa reprocessa todo o conjunto; carga incremental processa alterações desde um marco. CDC (Change Data Capture) captura mudanças da origem, inclusive exclusões quando suportadas. Watermarks ajudam a tratar eventos atrasados e limitar estado em streaming.

```python
# Exemplo PySpark Structured Streaming
stream = spark.readStream.schema("id INT, valor DOUBLE").json("data/events")
query = (stream.writeStream.format("delta")
         .option("checkpointLocation", "checkpoints/events")
         .outputMode("append")
         .start("data/bronze/events"))
```

Requer Spark configurado com Delta Lake. Checkpoints registram progresso; garantias de processamento dependem da fonte, do destino e da lógica empregada.

### Pipelines declarativos no Databricks

Delta Live Tables (DLT) permite declarar datasets, dependências e regras de qualidade. Streaming tables processam dados incrementalmente; materialized views mantêm resultados de consultas com atualização gerenciada.

Exemplo ilustrativo de sintaxe DLT clássica:

```sql
CREATE OR REFRESH STREAMING LIVE TABLE silver_vendas (
  CONSTRAINT valor_valido EXPECT (valor >= 0) ON VIOLATION DROP ROW
)
AS SELECT * FROM STREAM(LIVE.bronze_vendas);
```

A tabela Bronze deve existir no pipeline. A sintaxe varia conforme a geração do produto. Regras de qualidade podem registrar métricas, descartar registros ou falhar a execução.

### Orquestração e monitoramento

Organizar dependências como DAG (grafo acíclico direcionado), configurar retries, timeouts, alertas e logs. Garantir idempotência, evitar concorrência indevida e monitorar duração, throughput, freshness e qualidade.

## 12. RAG e inteligência artificial

**Retrieval Augmented Generation (RAG)** combina recuperação de informações externas com geração de respostas por um LLM. Não exige necessariamente retreinar o modelo.

```mermaid
flowchart TD
    A[Documentos] --> B[Chunking]
    B --> C[Embeddings]
    C --> D[Índice vetorial]
    E[Pergunta] --> F[Embedding da consulta]
    F --> D
    D --> G[Contexto recuperado]
    E --> H[Prompt]
    G --> H
    H --> I[LLM]
    I --> J[Resposta]
```

| Componente | Função |
|---|---|
| Chunking | Dividir documentos em trechos recuperáveis |
| Embeddings | Representar textos como vetores numéricos |
| Banco/índice vetorial | Buscar vetores por similaridade |
| Retriever | Selecionar informações relevantes |
| Prompt template | Combinar instruções, pergunta e contexto |
| LLM | Gerar resposta condicionada ao contexto |
| LangChain | Integrar componentes do pipeline |

No cenário da ementa, Google Colab atua como ambiente cliente e Databricks fornece recursos de dados e endpoints. Avaliar qualidade da recuperação, fidelidade ao contexto, latência e custo. RAG reduz, mas não elimina, alucinações. Aplicar controle de acesso também na recuperação de documentos.

## 13. Consultoria em dados e IA

Etapas de um projeto: discovery, definição do problema, avaliação das fontes, proposta técnica e comercial, implementação, validação, deploy e suporte.

| Etapa | Entregável |
|---|---|
| Discovery | Inventário de fontes e requisitos |
| Planejamento | Arquitetura, escopo, cronograma e critérios de aceite |
| Precificação | Estimativa de esforço, custos e margem |
| Implementação | Pipelines, modelos e aplicação |
| Validação | Testes e homologação |
| Entrega | Deploy, documentação e transferência de conhecimento |
| Suporte | Monitoramento e responsabilidades acordadas |

Agentes de IA podem executar tarefas com ferramentas e fluxos de decisão. Devem ter permissões limitadas, validação de resultados e supervisão proporcional ao risco. O módulo especial propõe uma aplicação de analytics em tempo real com DeepSeek via Groq, agentes e deploy AWS; disponibilidade de modelos e APIs depende do ambiente.

## 14. Laboratórios e projeto final

| Lab | Objetivo de aprendizagem |
|---|---|
| 1 | Estimar e comparar custos de Data Lake local, cloud e Lakehouse |
| 2 | Implementar armazenamento e processamento distribuído local |
| 3 | Provisionar Data Lake AWS com Terraform e IAM |
| 4 | Integrar linhagem, observabilidade, qualidade, enriquecimento e governança |
| 5 | Construir catálogo unificado e pipeline ELT no Databricks |
| 6 | Executar CRUD, MERGE, Time Travel e VACUUM em Delta Lake |
| 7 | Construir pipeline declarativo Batch e Streaming |
| 8 | Implementar pipeline RAG com embeddings e LLM |
| Final | Consolidar CSV, JSON e Parquet em arquitetura medalhão |

### Projeto final: fluxo de referência

```mermaid
flowchart LR
    A[CSV] --> D[Bronze]
    B[JSON] --> D
    C[Parquet] --> D
    D --> E[Silver: limpeza e enriquecimento]
    E --> F[Gold: consolidação]
    F --> G[Analytics]
    H[Jobs e catálogo] -.-> D
    H -.-> E
    H -.-> F
```

O projeto integra ingestão de múltiplos formatos, transformação com PySpark e SQL, persistência de tabelas, automação por Jobs e gestão de metadados. Critérios sugeridos de validação: contagem de registros, unicidade, tratamento de nulos, consistência entre camadas, reprocessamento e documentação.

## 15. Boas práticas

- Separar armazenamento e processamento quando adequado.
- Preservar dados de origem conforme políticas de retenção.
- Definir contratos de dados, esquemas e responsáveis.
- Automatizar testes de qualidade e monitoramento.
- Garantir idempotência e rastreabilidade de execuções.
- Versionar código e infraestrutura, nunca segredos.
- Aplicar privilégio mínimo e criptografia.
- Monitorar custos, arquivos pequenos e planos de execução.
- Testar recuperação e documentar dependências.
- Escolher tecnologias conforme requisitos, evitando complexidade desnecessária.

### Checklist de revisão

- [ ] Diferenciar Data Warehouse, Data Lake e Lakehouse.
- [ ] Explicar schema-on-read e schema-on-write.
- [ ] Comparar batch, streaming e CDC.
- [ ] Entender armazenamento colunar e processamento distribuído.
- [ ] Explicar CAPEX, OPEX e TCO.
- [ ] Entender Terraform, IAM e armazenamento AWS.
- [ ] Diferenciar qualidade, observabilidade, linhagem e governança.
- [ ] Explicar Bronze, Silver e Gold.
- [ ] Entender ACID, MERGE, Time Travel e VACUUM.
- [ ] Comparar Delta Lake, Iceberg e Hudi.
- [ ] Diferenciar Delta Lake de pipelines declarativos DLT.
- [ ] Explicar o fluxo completo de um RAG.

## 16. Referências

Documentações oficiais sugeridas para aprofundamento (links não verificados nesta elaboração):

- [Apache Spark](https://spark.apache.org/docs/latest/)
- [Delta Lake](https://docs.delta.io/)
- [Apache Iceberg](https://iceberg.apache.org/)
- [Apache Hudi](https://hudi.apache.org/)
- [Databricks](https://docs.databricks.com/)
- [AWS](https://docs.aws.amazon.com/)
- [Terraform](https://developer.hashicorp.com/terraform/docs)
- [Apache Kafka](https://kafka.apache.org/)
- [LangChain](https://docs.langchain.com/)

---

Material de estudo pessoal. Os exemplos são didáticos e não foram executados ou validados em ambientes reais nesta elaboração.
