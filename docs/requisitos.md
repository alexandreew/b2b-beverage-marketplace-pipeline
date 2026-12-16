# Requisitos do projeto

Levantamento no formato de um documento real: o que o negócio precisa, antes de qualquer decisão
técnica. Cada etapa do roteiro em [plano.md](plano.md) indica quais requisitos atende.

## Contexto e stakeholders

Uma plataforma B2B fictícia de bebidas vende para bares, restaurantes e mercados as marcas próprias
e as de fornecedores parceiros. Duas perguntas orientam a plataforma de dados:

1. **"O que vendemos, entregamos e recebemos?"**: dado que chega uma vez por dia, em lote (pedidos, cadastros, pagamentos).
2. **"O que está acontecendo agora?"**: dado que chega o tempo todo (status de entrega e movimentação de estoque).

A pergunta que só a plataforma completa responde: **"este pedido vai chegar na janela agendada, e o produto ainda tem estoque para o próximo?"**

| Stakeholder | Precisa |
|---|---|
| Comercial e parcerias | GMV, ticket médio, evolução de produtos, efeito de promoções |
| Vendas | Recompra, varejistas inativos, mix de marcas |
| Logística | Entregas fora da janela e alerta antes do atraso acontecer |
| Financeiro | Crédito vencido e seu impacto nas compras |
| Estoque | Ruptura, pedidos não atendidos e alerta de estoque baixo |
| Marketing | Retorno das promoções e varejistas que só compram em promoção |
| Tecnologia | Governança, controle de acesso, histórico completo, monitoramento e custo zero |

## Requisitos funcionais (RF)

| ID | Requisito |
|---|---|
| RF01 | O sistema deve ingerir diariamente os arquivos de cadastros, pedidos, pagamentos, estoque, promoções e eventos de atendimento |
| RF02 | O sistema deve receber continuamente eventos de status de entrega e de movimentação de estoque |
| RF03 | O sistema deve registrar na Bronze a origem de cada registro (arquivo ou evento) e o horário da carga |
| RF04 | O sistema deve marcar registros suspeitos (duplicados, quantidades negativas, regiões inconsistentes, valores ausentes) em vez de descartá-los em silêncio |
| RF05 | O sistema deve calcular as métricas das perguntas de negócio do README, pelas regras definidas em [plano.md](plano.md) |
| RF06 | O sistema deve alertar, em tempo real, entregas com risco de perder a janela agendada e produtos com estoque abaixo do mínimo |
| RF07 | Cargas repetidas do mesmo dia não podem gerar duplicidade no dado final (idempotência) |
| RF08 | O sistema deve manter o histórico completo das tabelas e permitir consultar e restaurar versões anteriores |
| RF09 | O sistema deve expor uma API com: (a) indicadores comerciais e financeiros, (b) situação atual de uma entrega ou do estoque de um produto, (c) visão combinada de vendas e estoque por produto e centro de distribuição |

## Requisitos não funcionais (RNF)

| ID | Requisito |
|---|---|
| RNF01 | Eventos de entrega e de estoque devem estar disponíveis para consulta em, no máximo, poucos minutos após o evento |
| RNF02 | O dado diário consolidado deve estar disponível até o início do expediente seguinte |
| RNF03 | Nenhuma credencial deve ficar exposta em texto puro no código ou no repositório |
| RNF04 | A solução deve rodar localmente em Docker, sem custo; recursos de nuvem só via Terraform, criados e destruídos |
| RNF05 | A API deve responder consultas de resumo em menos de poucos segundos |
| RNF06 | Identificadores de varejistas devem ser pseudonimizados a partir da Silver |
| RNF07 | Toda execução de pipeline deve registrar início, fim, linhas processadas e falhas |
| RNF08 | As transformações devem ter testes automatizados, rodados em todo pull request |

## Indicadores de sucesso

- As métricas da Gold batem com cálculos feitos direto sobre os arquivos de origem, em amostras de teste.
- Um erro injetado de propósito pelo gerador aparece marcado na Silver.
- Um evento de estoque abaixo do mínimo, injetado de propósito, gera alerta.
- Rodar a carga do mesmo dia duas vezes não muda o resultado final.
- A rota combinada da API retorna vendas e estoque no mesmo payload, sem erro.
- Nenhuma senha ou chave aparece no código.

## Critério de aceite

O projeto está concluído quando a API responde, para um produto e um centro de distribuição
escolhidos, uma visão que uma pessoa de negócio consegue interpretar sem explicação adicional.

## Decisões de arquitetura

1. **Qual velocidade cada dado exige?** Pedidos, pagamentos e cadastros podem esperar o processamento noturno: **batch**. Status de entrega e estoque perdem valor se chegarem amanhã: **streaming**.
2. **Onde cada dado mora no fim?** Os dois lados gravam no mesmo lakehouse em Delta (Bronze, Silver, Gold). A Gold em star schema serve a análise e a API.
3. **Como as duas pontas se conectam?** Pelos identificadores presentes nos dois lados: `order_id`, `product_id` e `distribution_center_id`.
4. **Quem consome, e como?** Áreas de negócio e sistemas externos, pela API versionada, com rotas que respondem às perguntas acima.
