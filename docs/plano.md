# Plano do projeto

Documento vivo. Registra o que foi decidido, o roteiro e o que ainda está em aberto.
Última atualização: 16/12/2026.

## Objetivo

Projeto de portfólio em engenharia de dados. O README mostra contexto, arquitetura e roteiro,
e as etapas vão sendo entregues uma a uma.

## Decisões tomadas

| Decisão | Motivo |
|---|---|
| Pelo menos 3 perguntas de negócio por área (comercial, vendas, logística, financeiro, estoque, marketing) | Cobrir várias áreas mostra o pipeline servindo a empresa inteira |
| Estoque das marcas próprias e dos parceiros | Permite medir ruptura e pedidos não atendidos nos dois lados do marketplace |
| Promoções com área própria (marketing) e uma pergunta comercial | Análise de efeito antes, durante e depois de cada campanha |
| Tema: plataforma B2B fictícia de bebidas com marketplace (marcas próprias e fornecedores parceiros, janela de entrega, pagamento a prazo) | Reproduz a dinâmica do setor sem usar nome ou marca de empresa real |
| Nome: `b2b-beverage-marketplace-pipeline` | "Distribuidor" não descrevia o modelo; o negócio é uma plataforma com vários fornecedores |
| Dados sintéticos, empresa fictícia | Nenhum dado real de cliente, fornecedor ou empresa |
| Nenhuma empresa real citada no repositório | Evita associação indevida de marca |
| READMEs em inglês e em português | Alcance internacional sem perder o público brasileiro |
| Python e SQL para a API (FastAPI); Scala fora do escopo | Python e SQL cobrem a API de dados; Scala não acrescenta ao objetivo do projeto |
| Núcleo roda local, custo zero; nuvem só via Terraform, criada e destruída | Reprodutível por qualquer pessoa, sem gasto |
| Toda branch de trabalho (`feature/*`, `fix/*`, `docs/*`, `chore/*` ou outro prefixo) sai da `dev` e volta por PR para a `dev`; só a `dev` abre PR para a `main`; `main` é a branch padrão | Versionamento e revisão como boa prática de engenharia; a `main` só recebe o que já foi integrado na `dev` |
| Nada marcado como pronto no README antes de existir no repositório | O README reflete só o que existe no código |

## Competências e onde cada uma aparece

| Competência | Etapa |
|---|---|
| ETL/ELT e integração de várias fontes | 1 e 2 |
| Transformação, limpeza e agregação | 2 e 3 |
| Python, PySpark e SQL | 1 a 6 |
| Modelagem de dados | 3 |
| Otimização de PySpark e SQL | 4 |
| Orquestração (Airflow) | 5 |
| APIs para troca de dados | 6 |
| Versionamento, testes e documentação | Todas |
| Nuvem, Terraform e GitHub Actions | 7 |
| Segurança e conformidade | 2 (pseudonimização), 6 e 7 (sem credenciais no código, Key Vault) |

## Roteiro

| # | Etapa | Destaques |
|---|---|---|
| 1 | Gerador sintético e ingestão Raw para Bronze, com metadados de ingestão | Gerador próprio com volume configurável e sujeira proposital |
| 2 | Bronze para Silver em Delta, com ACID demonstrado | Testes de atomicidade, schema enforcement, conflito entre escritas concorrentes e `RESTORE` |
| 3 | Gold em star schema | Chaves surrogate, broadcast join, `MERGE` idempotente |
| 4 | Otimização medida | Antes e depois com milhões de linhas |
| 5 | Orquestração com Airflow em Docker | DAG local de ponta a ponta |
| 6 | API em FastAPI | Versionada (`/api/v1`), sem credencial no código, com testes |
| 7 | CI com GitHub Actions e Terraform | Lint e pytest em todo PR; `terraform plan` sem `apply` obrigatório |

## Domínio

Entidades: `retailers`, `suppliers`, `products`, `orders`, `order_items`, `deliveries`, `payments`,
`distribution_centers`, `inventory_snapshots`, `promotions`.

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
| Vendas | Quais varejistas recompram, e com que frequência, por tipo de varejista? |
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

## Em aberto

- [ ] Volume e período dos dados sintéticos (número de varejistas, pedidos, meses). A etapa 4 precisa de milhões de linhas.
- [ ] Regras de negócio: o que conta como entrega fora da janela, quando um pagamento está vencido, o que é recompra, quais são os canais.
- [ ] Grão do star schema: quais fatos (pedido, item, entrega, pagamento) e quais dimensões.
- [ ] Carga incremental ou completa em cada camada (afeta o `MERGE` idempotente).
- [ ] Como registrar item não atendido por falta de estoque (status em `order_items` ou tabela própria).
- [ ] Versões de Spark e Delta e como o PySpark roda no Docker junto com o Airflow.

## Próximos passos

1. Revisar os READMEs, fazer commit em `feature/readme`, abrir o PR e fazer o merge.
2. Publicar o link do repositório no LinkedIn.
3. Fechar os itens em aberto da etapa 1 e começar o gerador numa branch `feature/*` nova.
