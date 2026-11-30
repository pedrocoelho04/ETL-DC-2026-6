# ETL-DC-2026-6 — Data Warehouse AdventureWorks com Apache Airflow

Projeto individual da disciplina de Engenharia de Dados / DC 2026.6 (Unisalles).
Implementa um **Data Warehouse** sobre o conjunto de dados **AdventureWorks**, com:

- Modelagem multidimensional no padrão **Star Schema** (1 fato + 6 dimensões);
- Processos **ETL incrementais** (watermark por `ModifiedDate` + upsert idempotente);
- Orquestração com **Apache Airflow 3** (4 DAGs) sobre **PostgreSQL 16**;
- **10 indicadores (KPIs)** calculados em SQL (views);
- Ambiente completo via **Docker Compose**.

## Como executar

Pré-requisitos: Docker Desktop ativo.

```bash
docker compose up -d
```

Acesse a UI do Airflow em <http://localhost:8080> (login `admin`, senha definida no `.env`).

## Os 10 indicadores (KPIs)

| # | KPI | View SQL |
|---|-----|----------|
| 01 | Receita mensal (tendência) | `dw.v_kpi_sales_by_month` |
| 02 | Top produtos por receita | `dw.v_kpi_top_products` |
| 03 | Performance por território | `dw.v_kpi_territory_performance` |
| 04 | Performance por vendedor | `dw.v_kpi_salesperson_performance` |
| 05 | Valor do cliente (RFM-lite) | `dw.v_kpi_customer_value` |
| 06 | Lucro bruto e margem por categoria | `dw.v_kpi_profit_by_category` |
| 07 | Pedidos por mês (volume) | `dw.v_kpi_monthly_orders` |
| 08 | Padrão por dia da semana | `dw.v_kpi_weekday_pattern` |
| 09 | Impacto de descontos | `dw.v_kpi_discount_impact` |
| 10 | Frequência de recompra | `dw.v_kpi_repurchase_rate` |

Consulta rápida: `SELECT * FROM dw.v_kpi_sales_by_month ORDER BY Year, Month;`

## Estratégia de ETL incremental (resumo)

1. Toda tabela OLTP tem a coluna `ModifiedDate` (carimbo de alteração).
2. `dw.etl_watermark` guarda o maior `ModifiedDate` já processado por tabela.
3. Extração: `WHERE (wm IS NULL OR ModifiedDate > wm)` — 1ª vez carrega tudo; depois, só o novo/modificado.
4. Carga: `INSERT ... ON CONFLICT DO UPDATE` (upsert) → reexecutar não duplica.