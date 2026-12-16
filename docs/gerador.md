# Gerador de dados sintéticos

Simula, dia a dia, a operação de uma plataforma B2B fictícia de bebidas e grava a camada Raw
do jeito que cada sistema de origem entregaria. Atende o RF01 e prepara o RF04 de
[requisitos.md](requisitos.md).

## Como executar

```bash
uv sync
uv run python -m generator --clean            # volume completo, em data/raw
uv run python -m generator --retailers 500 --start 2025-01-01 --end 2025-03-31
uv run python -m generator --help
```

A mesma semente (`--seed`) sempre gera os mesmos arquivos. A taxa de erros (`--dirty-rate`)
usa um gerador aleatório separado: mudar a taxa não muda os dados de negócio.

## Saída

| Sistema | Entidade | Formato | Arquivo |
|---|---|---|---|
| ERP | `distribution_centers`, `suppliers`, `products`, `retailers`, `promotions` | CSV | um arquivo, cadastro completo |
| ERP | `orders`, `order_items` | CSV | um por dia |
| Logística | `deliveries` | JSON Lines | um por dia |
| Financeiro | `payments` | JSON Lines | um por dia |
| Armazém | `inventory_snapshots`, `fulfillment_events` | JSON Lines | um por dia |

Caminho: `data/raw/<sistema>/<entidade>/<entidade>_<AAAAMMDD>.<ext>`. A pasta `data/` fica
fora do Git.

Entregas e pagamentos chegam como mudanças de estado: o registro aparece no arquivo do dia do
pedido (`scheduled`, `open`) e de novo no arquivo do dia em que muda (`delivered`, `failed`,
`paid`). A camada Silver precisa ficar com a versão mais recente de cada registro.

## Padrões simulados, por pergunta de negócio

| Área | O que o gerador cria |
|---|---|
| Comercial | Marcas próprias e parceiros, com preços por categoria; tendência anual por produto (energéticos e snacks crescem, refrigerantes caem); sazonalidade de verão e de fim de ano; ticket maior por representante e televendas |
| Vendas | Frequência de compra por tipo de varejista; preferência de categoria por tipo; afinidade com parceiros por tipo (bar mais alta, mercado mais baixa) e por varejista; recompra do mesmo produto varia por categoria; cerca de 18% dos varejistas param de comprar em algum momento |
| Logística | Atraso base por centro de distribuição (5% a 17%); parceiros com fator de atraso próprio; dezembro pior; 1,5% de entregas que falham |
| Financeiro | Venda a prazo de 14, 28 ou 45 dias para quem tem crédito; pagadores em dia, atrasados e inadimplentes; quem está com pagamento vencido compra bem menos, e segue comprando menos por um tempo depois de pagar |
| Estoque | Estoque das marcas próprias por centro de distribuição e estoque informado pelos parceiros; reposição pela média de demanda; interrupções de fornecimento que geram ruptura; parceiros menos confiáveis faltam mais e às vezes não mandam o relatório do dia |
| Marketing | Cerca de oito promoções por mês, pagas pela plataforma ou pelo parceiro; algumas só antecipam compras e derrubam a demanda depois; varejistas que só compram em promoção; promoções que trazem varejistas inativos de volta |

## Erros injetados de propósito

| Erro | Onde |
|---|---|
| Registro duplicado | pedidos, itens, entregas, pagamentos, varejistas |
| Quantidade negativa | itens de pedido, estoque |
| Estado escrito de vários jeitos (`sp`, `Sao Paulo`, ` SP`) | pedidos, varejistas |
| Valor ausente | canal do pedido, preço do item, CNPJ, horário de entrega |
| Valor monetário como texto com vírgula (`"123,45"`) | pagamentos |
| Data e hora em formato diferente (`dd/MM/yyyy HH:mm`) | entregas |
