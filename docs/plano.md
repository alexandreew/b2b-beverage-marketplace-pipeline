# Plano do projeto

Documento vivo. Registra o que foi decidido, o roteiro e o que ainda está em aberto.
Última atualização: 16/12/2026.

## Objetivo

Projeto de portfólio em engenharia de dados. O README mostra contexto, arquitetura e roteiro,
e as etapas vão sendo entregues uma a uma.

## Decisões tomadas

| Decisão | Motivo |
|---|---|
| Pelo menos 3 perguntas de negócio por área (revenue management, vendas, logística, financeiro, estoque, marketing) | Cobrir várias áreas mostra o pipeline servindo a empresa inteira |
| Estoque das marcas próprias e dos parceiros | Permite medir ruptura e pedidos não atendidos nos dois lados do marketplace |
| Promoções com área própria (marketing) e uma pergunta comercial | Análise de efeito antes, durante e depois de cada campanha |
| Tema: plataforma B2B fictícia de bebidas com marketplace (marcas próprias e fornecedores parceiros, janela de entrega, pagamento a prazo) | Reproduz a dinâmica do setor sem usar nome ou marca de empresa real |
| Nome: `b2b-beverage-marketplace-pipeline` | "Distribuidor" não descrevia o modelo; o negócio é uma plataforma com vários fornecedores |
| Dados sintéticos, empresa fictícia | Nenhum dado real de cliente, fornecedor ou empresa |
| Nenhuma empresa real citada no repositório | Evita associação indevida de marca |
| READMEs em inglês e em português | Alcance internacional sem perder o público brasileiro |
| Python e SQL para a API (FastAPI); Scala fora do escopo | Python e SQL cobrem a API de dados; Scala não acrescenta ao objetivo do projeto |
| Núcleo roda local, custo zero; nuvem só via Terraform, criada e destruída | Reprodutível por qualquer pessoa, sem gasto |
| Etapas 1 a 7 só em Docker; a Azure entra na etapa 8, numa rodada de validação com o crédito inicial de 30 dias da conta gratuita | O código de transformação é o mesmo nos dois ambientes; só mudam caminhos, credenciais e infraestrutura |
| Caminhos de dados vindos de configuração e versões de Spark e Delta alinhadas a um runtime do Databricks | A ida para a nuvem fica sem reescrita de código |
| Toda branch de trabalho (`feature/*`, `fix/*`, `docs/*`, `chore/*` ou outro prefixo) sai da `dev` e volta por PR para a `dev`; só a `dev` abre PR para a `main`; `main` é a branch padrão | Versionamento e revisão como boa prática de engenharia; a `main` só recebe o que já foi integrado na `dev` |
| Nada marcado como pronto no README antes de existir no repositório | O README reflete só o que existe no código |

Os requisitos funcionais e não funcionais estão em [requisitos.md](requisitos.md).

## Competências e onde cada uma aparece

| Competência | Etapa |
|---|---|
| ETL/ELT e integração de várias fontes | 1 e 2 |
| Transformação, limpeza e agregação | 2 e 3 |
| Python, PySpark e SQL | 1 a 7 |
| Modelagem de dados | 3 |
| Otimização de PySpark e SQL | 4 |
| Batch e streaming na mesma arquitetura | 1 a 3 (batch) e 5 (streaming) |
| Orquestração (Airflow) | 6 |
| APIs para troca de dados | 7 |
| Versionamento, testes e documentação | Todas |
| Nuvem, Terraform e GitHub Actions | 8 |
| Segurança e conformidade | 2 (pseudonimização), 7 e 8 (sem credenciais no código, Key Vault) |

## Roteiro

| # | Etapa | Destaques |
|---|---|---|
| 1 | Gerador sintético e ingestão Raw para Bronze, com metadados de ingestão | Gerador próprio com volume configurável e sujeira proposital |
| 2 | Bronze para Silver em Delta, com ACID demonstrado | Testes de atomicidade, schema enforcement, conflito entre escritas concorrentes e `RESTORE` |
| 3 | Gold em star schema | Chaves surrogate, broadcast join, `MERGE` idempotente |
| 4 | Otimização medida | Antes e depois com milhões de linhas |
| 5 | Streaming de eventos de entrega e estoque | Simulador de eventos, broker no Docker, Spark Structured Streaming gravando na mesma Bronze; alertas do RF06 |
| 6 | Orquestração com Airflow em Docker | DAG local de ponta a ponta |
| 7 | API em FastAPI | Versionada (`/api/v1`), sem credencial no código, com testes |
| 8 | CI com GitHub Actions e Terraform | Lint e pytest em todo PR; `terraform plan` sem `apply` obrigatório |

## Domínio

Entidades: `retailers`, `suppliers`, `products`, `orders`, `order_items`, `deliveries`, `payments`,
`distribution_centers`, `inventory_snapshots`, `promotions`, `fulfillment_events`.

Estoque: as marcas próprias ficam nos centros de distribuição da plataforma; os parceiros informam
a própria posição de estoque. Os dois entram em `inventory_snapshots`, com a origem identificada.

Erros inseridos de propósito pelo gerador: IDs duplicados, quantidades negativas, códigos de região
inconsistentes, valores ausentes.

Perguntas de negócio, pelo menos 3 por área:

| Área | Pergunta |
|---|---|
| Comercial | Que parte do valor bruto de pedidos (GMV) vem dos fornecedores parceiros? |
| Comercial | Qual é o ticket médio por região e por canal? |
| Comercial | Quais produtos e categorias mais crescem ou caem mês a mês? |
| Comercial | Promoções aumentam o volume vendido ou só antecipam compras que aconteceriam de qualquer forma? |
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
| Marketing | Qual é o retorno de cada promoção: receita adicional comparada ao custo do desconto, e quem pagou o desconto? |
| Marketing | Quais varejistas só compram em promoção? |
| Marketing | Quais promoções trouxeram varejistas de volta, entre os que estavam sem comprar? |

## Estrutura de pastas prevista

```
README.md, README.pt-BR.md
docs/plano.md, docs/architecture.md, docs/adr/
src/generator/, src/pipelines/, src/api/
tests/
infra/terraform/
.github/workflows/
docker-compose.yml, pyproject.toml
```

## Regras de negócio

- **Volume padrão (grande):** 12 mil varejistas e 24 meses (dez/2024 a nov/2026), que geram cerca de 1,6 milhão de pedidos, 5,9 milhões de itens e 7,4 milhões de registros de entrega (3,3 GB, cerca de 5 minutos). O volume é configurável; os testes usam amostras mínimas geradas na hora.
- **Entrega fora da janela:** entregue depois do fim da janela agendada.
- **Pagamento vencido:** venda a prazo não paga após o vencimento, em faixas de 1 a 30, 31 a 60 e mais de 60 dias.
- **Recompra:** o mesmo varejista volta a comprar o mesmo produto em até 30 dias após a compra anterior.
- **Canais de venda:** app, televendas e representante.
- **Item não atendido:** tabela própria `fulfillment_events`, com cada tentativa de atendimento de um item (quantidade pedida, quantidade atendida, motivo, como falta de estoque).
- **Formato da Raw:** cada sistema entrega no seu formato. Cadastros e pedidos em CSV; entregas, pagamentos, estoque e eventos de atendimento em JSON. Um arquivo por dia de referência, o que prepara a carga incremental.

## Em aberto

- [ ] Grão do star schema: quais fatos (pedido, item, entrega, pagamento) e quais dimensões.
- [ ] Carga incremental ou completa em cada camada (afeta o `MERGE` idempotente).
- [ ] Broker de eventos para o streaming (conferir na documentação a integração com o Spark Structured Streaming).
- [x] Versões de Spark e Delta: PySpark 4.1.0 e Delta 4.1.0, as do Databricks Runtime 18 LTS, numa imagem própria com Java 17 (`docker compose`). O PySpark fica fixo em 4.1.0 porque o Delta 4.1.0 falha com o PySpark 4.1.4.
- [ ] Como o Airflow dispara os jobs Spark (mesma imagem ou serviço separado).

## Próximos passos

1. Publicar o link do repositório no LinkedIn.
2. Etapa 1: gerador sintético na branch `feature/gerador`.
