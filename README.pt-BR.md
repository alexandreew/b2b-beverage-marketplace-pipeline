# B2B Beverage Marketplace Pipeline

[Read in English](README.md)

Pipeline de dados de ponta a ponta para um marketplace B2B fictício de bebidas, com PySpark, Delta Lake, Airflow, FastAPI e Terraform. Status: **em andamento** (veja o [Roteiro](#roteiro)).

> Todos os dados são sintéticos e a empresa é fictícia. Nenhum dado real de cliente, fornecedor ou empresa é usado.

## Contexto de negócio

Uma empresa de bebidas opera um app B2B em que bares, restaurantes e mercados compram, no mesmo carrinho, as marcas próprias e produtos de fornecedores parceiros. O varejista agenda uma janela de entrega e pode pagar à vista ou a prazo.

Pedidos, entregas, pagamentos e estoque ficam em sistemas separados. Hoje ninguém consegue responder, com um número confiável, quanto os parceiros vendem, quais varejistas pararam de comprar, com que frequência a entrega perde a janela, quanto do crédito está em atraso ou quais produtos faltam no estoque. Este pipeline consolida essas fontes numa camada analítica única, testada e documentada.

## Perguntas que o pipeline responde

| Área | Pergunta |
|---|---|
| Revenue Management | Que parte do valor bruto de pedidos (GMV) vem dos fornecedores parceiros? |
| Revenue Management | Qual é o ticket médio (AOV) por região e por canal? |
| Revenue Management | Quais produtos e categorias mais crescem ou caem mês a mês? |
| Revenue Management | Promoções aumentam o volume vendido ou só antecipam compras que aconteceriam de qualquer forma? |
| Vendas | Quais produtos o mesmo varejista volta a comprar em até 30 dias, por tipo de varejista? |
| Vendas | Quais varejistas pararam de comprar, sem pedido há mais de 30 dias? |
| Vendas | Qual é o mix de marcas próprias e de parceiros por tipo de varejista? |
| Logística | Quantas entregas chegam fora da janela agendada, por região? |
| Logística | Quais fornecedores parceiros têm mais entregas atrasadas? |
| Logística | Qual é o tempo médio entre o pedido e a entrega, por centro de distribuição? |
| Financeiro | Quanto das vendas a prazo está em atraso, e há quanto tempo? |
| Financeiro | Varejistas com pagamento em atraso reduzem as compras seguintes? |
| Financeiro | Qual parte do GMV é vendida a prazo, por tipo de varejista? |
| Estoque | Quais produtos ficaram sem estoque, por quanto tempo e em qual centro de distribuição? |
| Estoque | Quantos pedidos deixaram de ser atendidos por falta de estoque, próprio ou do parceiro? |
| Estoque | Quantos dias de cobertura de estoque cada produto tem, pela média de vendas recente? |
| Marketing | Qual é o ROI de cada promoção: receita adicional comparada ao custo do desconto, e quem pagou o desconto? |
| Marketing | Quais varejistas só compram em promoção? |
| Marketing | Quais promoções trouxeram varejistas de volta, entre os que estavam sem comprar? |

## Arquitetura

```mermaid
flowchart LR
  G[Gerador de dados sintéticos] --> R[Raw: CSV e JSON]
  R --> B[Bronze: Delta]
  EV[Simulador de eventos] --> K[Broker]
  K -- fluxo --> B
  B --> S[Silver: Delta]
  S --> GD[Gold: star schema]
  GD --> API[FastAPI]
  AF[Airflow] -. orquestra .-> B
  AF -. orquestra .-> S
  AF -. orquestra .-> GD
```

- **Raw**: arquivos exatamente como os sistemas de origem entregam, com erros e tudo.
- **Bronze**: dados brutos gravados em Delta do jeito que chegaram, com metadados de ingestão (arquivo de origem, horário da carga). Sem regra de negócio.
- **Silver**: dados limpos, deduplicados e validados. Registros suspeitos são marcados, não descartados em silêncio. Os identificadores de varejistas serão pseudonimizados (planejado).
- **Gold**: star schema (fatos e dimensões com chaves surrogate) pronto para BI e para a API.

## O que este projeto demonstra

| Competência | Onde |
|---|---|
| ETL/ELT e integração de várias fontes | Pedidos, entregas e pagamentos unidos na Gold |
| Python, PySpark e SQL | API de DataFrame na Bronze e na Silver, Spark SQL na Gold |
| Limpeza, transformação e agregação de dados | Camadas Silver e Gold |
| Transações ACID num data lake | Testes que mostram escrita atômica, schema enforcement, conflito entre escritas concorrentes e restauração de versão no Delta Lake |
| Modelagem de dados | Star schema com chaves surrogate e cargas idempotentes com `MERGE` |
| Performance de PySpark e SQL | Particionamento, broadcast join, compactação de arquivos e Z-ordering, com medição de antes e depois |
| Orquestração | DAG do Airflow rodando o pipeline completo |
| APIs para troca de dados | Endpoints versionados em FastAPI sobre a camada Gold |
| Versionamento, testes e documentação | Branches `feature/*`, pull requests, pytest, registros de decisão de arquitetura |
| Automação e nuvem | CI com GitHub Actions e Terraform para Azure (ADLS Gen2 e Key Vault) |
| Segurança e conformidade de dados | Nenhuma credencial no código, identificadores pseudonimizados, menor privilégio |

## Stack e motivos

| Ferramenta | Papel | Motivo |
|---|---|---|
| Python | Gerador de dados, API, testes | Linguagem principal do projeto inteiro |
| PySpark | Transformações | O mesmo código roda no notebook ou num cluster |
| Delta Lake | Formato de tabela | Transações ACID, upsert com `MERGE` e time travel sobre Parquet |
| Airflow (Docker) | Orquestração | Padrão de mercado, roda localmente sem custo |
| FastAPI | API de dados | Endpoints tipados e documentados automaticamente |
| pytest | Testes | As regras de transformação são testadas, não só executadas |
| GitHub Actions | CI | Lint e testes em todo pull request |
| Terraform | Infraestrutura como código | Recursos de nuvem versionados e destruídos depois do uso |

O núcleo do pipeline roda localmente, para qualquer pessoa reproduzir sem custo. Os recursos de nuvem são criados só pelo Terraform.

## Modelo de dados

Entidades de origem criadas pelo gerador sintético:

- `retailers`: bares, restaurantes e mercados, com tipo e região
- `suppliers`: marcas próprias da plataforma e fornecedores parceiros
- `products`: SKUs com categoria, fornecedor e preço
- `orders` e `order_items`
- `deliveries`: janela agendada e horário real da entrega
- `payments`: à vista ou a prazo, vencimento e status
- `distribution_centers`: centros de distribuição da plataforma, por região
- `inventory_snapshots`: posição diária de estoque por produto, das marcas próprias nos centros de distribuição e dos parceiros informada por eles
- `fulfillment_events`: cada tentativa de atender um item de pedido, com quantidade pedida e atendida e o motivo quando falta (como falta de estoque)
- `promotions`: produto, desconto, período de vigência e quem paga o desconto (a plataforma ou o parceiro); o item do pedido indica se a venda foi com promoção

O gerador insere erros realistas de propósito (IDs duplicados, quantidades negativas, códigos de região inconsistentes, valores ausentes) para a camada Silver ter trabalho de verdade.

## Roteiro

- [x] 1. Gerador de dados sintéticos e ingestão Raw para Bronze
- [ ] 2. Bronze para Silver em Delta Lake, com as garantias ACID demonstradas em testes (em andamento: `orders`, `order_items` e `retailers` prontas)
- [ ] 3. Star schema na Gold com `MERGE` idempotente
- [ ] 4. Otimização de performance com resultados medidos
- [ ] 5. Eventos de entrega e estoque em tempo real com Spark Structured Streaming
- [ ] 6. Orquestração com Airflow em Docker
- [ ] 7. API de dados em FastAPI
- [ ] 8. CI com GitHub Actions e infraestrutura com Terraform (CI pronto)

## Como executar

Em breve: `docker compose up`.

## Autor

**Alexandre Weirich**, engenheiro de dados com formação em FP&A e controladoria.
[LinkedIn](https://www.linkedin.com/in/alexandre-weirich) · [GitHub](https://github.com/alexandreew)
