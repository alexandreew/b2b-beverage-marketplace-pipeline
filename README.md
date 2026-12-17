# B2B Beverage Marketplace Pipeline

[Leia em português](README.pt-BR.md)

End-to-end data pipeline for a fictional B2B beverage marketplace, built with PySpark, Delta Lake, Airflow, FastAPI and Terraform. Status: **in progress** (see [Roadmap](#roadmap)).

> All data is synthetic and the company is fictional. No real customer, supplier or company data is used.

## Business context

A beverage company runs a B2B app where bars, restaurants and grocery stores order its own brands and products from partner suppliers in the same cart. Retailers schedule a delivery window and can pay upfront or on credit.

Orders, deliveries, payments and inventory live in separate systems. Today nobody can answer, with one trusted number, how much partners sell, which retailers stopped buying, how often deliveries miss the window, how much credit is overdue or which products are out of stock. This pipeline consolidates those sources into a single, tested and documented analytical layer.

## Questions this pipeline answers

| Area | Question |
|---|---|
| Revenue Management | What share of gross merchandise value (GMV) comes from partner suppliers? |
| Revenue Management | What is the average order value (AOV) by region and sales channel? |
| Revenue Management | Which products and categories grow or decline the most month over month? |
| Revenue Management | Do promotions increase sales volume, or only pull forward purchases that would happen anyway? |
| Sales | Which products does the same retailer buy again within 30 days, by retailer type? |
| Sales | Which retailers stopped buying, with no order in more than 30 days? |
| Sales | What is the mix of own brands and partner brands by retailer type? |
| Logistics | How many deliveries arrive outside the scheduled window, by region? |
| Logistics | Which partner suppliers have the most late deliveries? |
| Logistics | What is the average time from order to delivery, by distribution center? |
| Finance | What share of credit sales is overdue, and for how long? |
| Finance | Do retailers with overdue payments reduce their next purchases? |
| Finance | What share of GMV is sold on credit, by retailer type? |
| Inventory | Which products ran out of stock, for how long and in which distribution center? |
| Inventory | How many orders could not be fulfilled because of missing stock, own or partner? |
| Inventory | How many days of stock coverage does each product have, based on recent average sales? |
| Marketing | What is the ROI of each promotion: incremental revenue against the discount cost, and who paid for the discount? |
| Marketing | Which retailers only buy on promotion? |
| Marketing | Which promotions brought back retailers that had stopped buying? |

## Architecture

```mermaid
flowchart LR
  G[Synthetic data generator] --> R[Raw: CSV and JSON]
  R --> B[Bronze: Delta]
  EV[Event simulator] --> K[Broker]
  K -- streams --> B
  B --> S[Silver: Delta]
  S --> GD[Gold: star schema]
  GD --> API[FastAPI]
  AF[Airflow] -. orchestrates .-> B
  AF -. orchestrates .-> S
  AF -. orchestrates .-> GD
```

- **Raw**: files exactly as the source systems deliver them, including errors.
- **Bronze**: raw data stored as Delta tables as delivered, plus ingestion metadata (source file, load timestamp). No business rules.
- **Silver**: cleaned, deduplicated and validated data. Suspicious records are flagged, not silently dropped. Retailer identifiers will be pseudonymized (planned).
- **Gold**: star schema (facts and dimensions with surrogate keys) ready for BI and for the API.

## What this project demonstrates

| Skill | Where |
|---|---|
| ETL/ELT and integration of multiple sources | Orders, deliveries and payments joined in Gold |
| Python, PySpark and SQL | DataFrame API in Bronze and Silver, Spark SQL in Gold |
| Data cleaning, transformation and aggregation | Silver and Gold layers |
| ACID transactions in a data lake | Tests that show atomic writes, schema enforcement, concurrent write conflicts and version restore in Delta Lake |
| Data modeling | Star schema with surrogate keys and idempotent `MERGE` loads |
| PySpark and SQL performance | Partitioning, broadcast joins, file compaction and Z-ordering, with before and after measurements |
| Orchestration | Airflow DAG running the full pipeline |
| APIs for data exchange | Versioned FastAPI endpoints over the Gold layer |
| Version control, testing and documentation | `feature/*` branches, pull requests, pytest, architecture decision records |
| Automation and cloud | GitHub Actions CI and Terraform for Azure (ADLS Gen2 and Key Vault) |
| Data security and compliance | No credentials in code, pseudonymized identifiers, least privilege |

## Tech stack and why

| Tool | Role | Why |
|---|---|---|
| Python | Data generator, API, tests | Main language for the whole project |
| PySpark | Transformations | Same code runs on a laptop or on a cluster |
| Delta Lake | Table format | ACID transactions, `MERGE` upserts and time travel on top of Parquet |
| Airflow (Docker) | Orchestration | Market standard, runs locally at no cost |
| FastAPI | Data API | Typed, documented endpoints out of the box |
| pytest | Tests | Transformation rules are tested, not only executed |
| GitHub Actions | CI | Lint and tests on every pull request |
| Terraform | Infrastructure as code | Cloud resources are versioned and can be destroyed after use |

The core pipeline runs locally so anyone can reproduce it at zero cost. Cloud resources are created only through Terraform.

## Data model

Source entities generated by the synthetic generator:

- `retailers`: bars, restaurants and grocery stores, with type and region
- `suppliers`: the platform's own brands and partner suppliers
- `products`: SKUs with category, supplier and price
- `orders` and `order_items`
- `deliveries`: scheduled window and actual delivery time
- `payments`: upfront or credit, due date and status
- `distribution_centers`: the platform's distribution centers, by region
- `inventory_snapshots`: daily stock position by product, for own brands in the distribution centers and for partners as reported by them
- `fulfillment_events`: each attempt to fulfill an order item, with requested and fulfilled quantity and the reason when it falls short (such as missing stock)
- `promotions`: product, discount, validity period and who pays for the discount (the platform or the partner); each order item flags whether it was sold on promotion

The generator injects realistic errors on purpose (duplicated IDs, negative quantities, inconsistent region codes, missing values) so the Silver layer has real work to do.

## Roadmap

- [x] 1. Synthetic data generator and Raw to Bronze ingestion
- [ ] 2. Bronze to Silver in Delta Lake, with ACID guarantees demonstrated in tests (in progress: `orders`, `order_items` and `retailers` done)
- [ ] 3. Gold star schema with idempotent `MERGE`
- [ ] 4. Performance tuning with measured results
- [ ] 5. Real-time delivery and inventory events with Spark Structured Streaming
- [ ] 6. Airflow orchestration in Docker
- [ ] 7. FastAPI data API
- [ ] 8. CI with GitHub Actions and infrastructure with Terraform (CI done)

## How to run

Coming soon: `docker compose up`.

## Author

**Alexandre Weirich**, data engineer with a background in FP&A and controllership.
[LinkedIn](https://www.linkedin.com/in/alexandre-weirich) · [GitHub](https://github.com/alexandreew)
