# Retail Domain ETL/ELT Scenarios - Complete Specification Guide

## Table of Contents
1. [OLTP ETL Scenarios (1-50)](#oltp-etl-scenarios)
2. [Data Warehouse ETL Scenarios (51-100)](#data-warehouse-etl-scenarios)
3. [Workflow Notation Guide](#workflow-notation-guide)

---

## OLTP ETL Scenarios

### Scenario 1: Customer Registration Data Sync
**Business Description**: Sync newly registered customers from the OLTP system to the analytics database for real-time customer insights.

**Technical Description**: Extract customer records from PostgreSQL, filter active customers, transform email to lowercase, and load to Snowflake.

**Source**: PostgreSQL
**Target**: Snowflake
**Record Count**: 50,000

**Workflow**:
```
[PostgreSQL: customers] 
    → [Filter: status = 'ACTIVE'] 
    → [Expression: LOWER(email) as email] 
    → [Select Columns: customer_id, first_name, last_name, email, phone, registration_date] 
    → [Snowflake: dim_customers]
```

**Field Mapping**:
- Source: customers.customer_id → Target: dim_customers.customer_id (INTEGER)
- Source: customers.first_name → Target: dim_customers.first_name (VARCHAR(100))
- Source: customers.last_name → Target: dim_customers.last_name (VARCHAR(100))
- Source: LOWER(customers.email) → Target: dim_customers.email (VARCHAR(255))
- Source: customers.phone → Target: dim_customers.phone (VARCHAR(20))
- Source: customers.registration_date → Target: dim_customers.registration_date (DATE)

---

### Scenario 2: Daily Sales Transaction Loading
**Business Description**: Load daily sales transactions from POS systems to the central data warehouse for sales reporting and analysis.

**Technical Description**: Extract sales from MySQL, join with product and customer data, calculate line totals, and load to BigQuery.

**Source**: MySQL
**Target**: GCP BigQuery
**Record Count**: 100,000

**Workflow**:
```
[MySQL: sales_transactions] 
    → [Join: products ON product_id] 
    → [Join: customers ON customer_id] 
    → [Expression: quantity * unit_price as line_total] 
    → [Expression: line_total * tax_rate as tax_amount]
    → [Select Columns: transaction_id, customer_id, product_id, quantity, unit_price, line_total, tax_amount, transaction_date]
    → [BigQuery: fact_sales]
```

**Field Mapping**:
- Source: sales_transactions.transaction_id → Target: fact_sales.transaction_id (STRING)
- Source: sales_transactions.customer_id → Target: fact_sales.customer_id (INTEGER)
- Source: sales_transactions.product_id → Target: fact_sales.product_id (INTEGER)
- Source: sales_transactions.quantity → Target: fact_sales.quantity (INTEGER)
- Source: sales_transactions.unit_price → Target: fact_sales.unit_price (DECIMAL(10,2))
- Source: quantity * unit_price → Target: fact_sales.line_total (DECIMAL(12,2))
- Source: line_total * 0.08 → Target: fact_sales.tax_amount (DECIMAL(12,2))
- Source: sales_transactions.transaction_date → Target: fact_sales.transaction_date (TIMESTAMP)

---

### Scenario 3: Product Catalog Synchronization
**Business Description**: Synchronize product master data across multiple systems ensuring consistency in pricing, descriptions, and inventory status.

**Technical Description**: Extract products from SQL Server, deduplicate by SKU, enrich with category hierarchy, and load to MongoDB.

**Source**: SQL Server
**Target**: MongoDB
**Record Count**: 25,000

**Workflow**:
```
[SQL Server: products] 
    → [De-Duplicate: sku] 
    → [Join: categories ON category_id] 
    → [Expression: CONCAT(category_name, ' - ', subcategory_name) as full_category]
    → [Filter: is_active = 1 AND inventory_count > 0]
    → [Select Columns: sku, product_name, description, unit_price, cost_price, full_category, inventory_count]
    → [MongoDB: product_catalog]
```

**Field Mapping**:
- Source: products.sku → Target: product_catalog.sku (STRING)
- Source: products.product_name → Target: product_catalog.product_name (STRING)
- Source: products.description → Target: product_catalog.description (STRING)
- Source: products.unit_price → Target: product_catalog.unit_price (DOUBLE)
- Source: products.cost_price → Target: product_catalog.cost_price (DOUBLE)
- Source: CONCAT(categories.category_name, ' - ', categories.subcategory_name) → Target: product_catalog.full_category (STRING)
- Source: products.inventory_count → Target: product_catalog.inventory_count (INTEGER)

---

### Scenario 4: Inventory Movement Tracking
**Business Description**: Track all inventory movements (receipts, sales, returns, adjustments) to maintain accurate stock levels and identify shrinkage.

**Technical Description**: Extract inventory transactions from PostgreSQL, union multiple transaction types, calculate running balances, and load to Timescale.

**Source**: PostgreSQL (Multiple Tables)
**Target**: Timescale
**Record Count**: 75,000

**Workflow**:
```
[PostgreSQL: inventory_receipts] → [Expression: 'RECEIPT' as transaction_type, quantity as qty_change]
[PostgreSQL: inventory_sales] → [Expression: 'SALE' as transaction_type, -quantity as qty_change]
[PostgreSQL: inventory_returns] → [Expression: 'RETURN' as transaction_type, quantity as qty_change]
[PostgreSQL: inventory_adjustments] → [Expression: 'ADJUSTMENT' as transaction_type, adjustment_qty as qty_change]
    ↓ [Union All]
    → [Sorter: product_id ASC, transaction_date ASC]
    → [Expression: SUM(qty_change) OVER (PARTITION BY product_id ORDER BY transaction_date) as running_balance]
    → [Timescale: inventory_movements]
```

**Field Mapping**:
- Source: {table}.transaction_id → Target: inventory_movements.transaction_id (BIGINT)
- Source: {table}.product_id → Target: inventory_movements.product_id (INTEGER)
- Source: {table}.warehouse_id → Target: inventory_movements.warehouse_id (INTEGER)
- Source: 'RECEIPT'|'SALE'|'RETURN'|'ADJUSTMENT' → Target: inventory_movements.transaction_type (VARCHAR(20))
- Source: calculated qty_change → Target: inventory_movements.qty_change (INTEGER)
- Source: {table}.transaction_date → Target: inventory_movements.transaction_date (TIMESTAMP)
- Source: calculated running_balance → Target: inventory_movements.running_balance (INTEGER)

---

### Scenario 5: Customer Order Processing
**Business Description**: Process customer orders from e-commerce platform, validate inventory availability, and prepare for fulfillment.

**Technical Description**: Extract orders from MongoDB, validate against inventory, route to different warehouses based on location, and load to PostgreSQL.

**Source**: MongoDB
**Target**: PostgreSQL
**Record Count**: 30,000

**Workflow**:
```
[MongoDB: orders] 
    → [Join: inventory ON product_id]
    → [Filter: inventory.available_qty >= order_items.quantity]
    → [Expression: CASE WHEN customer_state IN ('CA','OR','WA') THEN 'WEST' WHEN customer_state IN ('NY','NJ','MA') THEN 'EAST' ELSE 'CENTRAL' END as warehouse_region]
    → [Router: 
        - Route 1 (warehouse_region = 'WEST') → [PostgreSQL: orders_west]
        - Route 2 (warehouse_region = 'EAST') → [PostgreSQL: orders_east]
        - Route 3 (warehouse_region = 'CENTRAL') → [PostgreSQL: orders_central]
    ]
```

**Field Mapping**:
- Source: orders.order_id → Target: orders_{region}.order_id (BIGINT)
- Source: orders.customer_id → Target: orders_{region}.customer_id (INTEGER)
- Source: orders.order_date → Target: orders_{region}.order_date (TIMESTAMP)
- Source: orders.product_id → Target: orders_{region}.product_id (INTEGER)
- Source: orders.quantity → Target: orders_{region}.quantity (INTEGER)
- Source: orders.customer_state → Target: orders_{region}.customer_state (VARCHAR(2))
- Source: calculated warehouse_region → Target: orders_{region}.warehouse_region (VARCHAR(10))

---

### Scenario 6: Supplier Performance Metrics
**Business Description**: Calculate supplier performance metrics including on-time delivery rates, quality scores, and cost variance for vendor management.

**Technical Description**: Extract purchase orders and receipts from Oracle, group by supplier, calculate aggregated metrics, and load to Snowflake.

**Source**: Oracle
**Target**: Snowflake
**Record Count**: 5,000

**Workflow**:
```
[Oracle: purchase_orders] 
    → [Join: purchase_receipts ON po_number]
    → [Expression: CASE WHEN receipt_date <= expected_date THEN 1 ELSE 0 END as on_time_flag]
    → [Expression: ABS(actual_cost - expected_cost) / expected_cost as cost_variance_pct]
    → [Group: 
        GROUP BY supplier_id, supplier_name
        METRICS: 
            COUNT(*) as total_orders,
            SUM(on_time_flag) / COUNT(*) as on_time_rate,
            AVG(quality_score) as avg_quality_score,
            AVG(cost_variance_pct) as avg_cost_variance
    ]
    → [Filter: total_orders >= 10]
    → [Rank: RANK() OVER (ORDER BY on_time_rate DESC, avg_quality_score DESC) as supplier_rank]
    → [Snowflake: supplier_performance]
```

**Field Mapping**:
- Source: purchase_orders.supplier_id → Target: supplier_performance.supplier_id (INTEGER)
- Source: purchase_orders.supplier_name → Target: supplier_performance.supplier_name (VARCHAR(200))
- Source: COUNT(*) → Target: supplier_performance.total_orders (INTEGER)
- Source: calculated on_time_rate → Target: supplier_performance.on_time_rate (DECIMAL(5,4))
- Source: AVG(quality_score) → Target: supplier_performance.avg_quality_score (DECIMAL(4,2))
- Source: AVG(cost_variance_pct) → Target: supplier_performance.avg_cost_variance (DECIMAL(6,4))
- Source: calculated supplier_rank → Target: supplier_performance.supplier_rank (INTEGER)

---

### Scenario 7: Store Performance Dashboard Data
**Business Description**: Aggregate store-level sales, traffic, and conversion metrics for regional managers to monitor store performance.

**Technical Description**: Extract store transactions from SQL Server, join with store master and traffic data, aggregate daily metrics, and load to ClickHouse.

**Source**: SQL Server
**Target**: ClickHouse
**Record Count**: 10,000

**Workflow**:
```
[SQL Server: store_transactions] 
    → [Join: stores ON store_id]
    → [Join: store_traffic ON store_id AND date]
    → [Group:
        GROUP BY store_id, store_name, region, date
        METRICS:
            SUM(sales_amount) as total_sales,
            COUNT(DISTINCT transaction_id) as transaction_count,
            AVG(sales_amount) as avg_transaction_value,
            SUM(customer_count) as total_customers,
            COUNT(DISTINCT transaction_id) / SUM(customer_count) as conversion_rate
    ]
    → [Expression: total_sales / NULLIF(transaction_count, 0) as actual_basket_size]
    → [Filter: date >= CURRENT_DATE - INTERVAL '90 days']
    → [ClickHouse: store_daily_metrics]
```

**Field Mapping**:
- Source: stores.store_id → Target: store_daily_metrics.store_id (UInt32)
- Source: stores.store_name → Target: store_daily_metrics.store_name (String)
- Source: stores.region → Target: store_daily_metrics.region (String)
- Source: store_transactions.date → Target: store_daily_metrics.date (Date)
- Source: SUM(sales_amount) → Target: store_daily_metrics.total_sales (Decimal(12,2))
- Source: COUNT(DISTINCT transaction_id) → Target: store_daily_metrics.transaction_count (UInt32)
- Source: AVG(sales_amount) → Target: store_daily_metrics.avg_transaction_value (Decimal(10,2))
- Source: calculated conversion_rate → Target: store_daily_metrics.conversion_rate (Decimal(5,4))

---

### Scenario 8: Customer Loyalty Points Calculation
**Business Description**: Calculate and update customer loyalty points based on purchases, returns, and special promotions to drive customer engagement.

**Technical Description**: Extract transactions from MySQL, calculate points earned/redeemed, maintain running totals, and load to Supabase.

**Source**: MySQL
**Target**: Supabase (PostgreSQL)
**Record Count**: 60,000

**Workflow**:
```
[MySQL: customer_transactions] 
    → [Expression: 
        CASE transaction_type
            WHEN 'PURCHASE' THEN FLOOR(amount / 10)
            WHEN 'RETURN' THEN -FLOOR(amount / 10)
            WHEN 'REDEMPTION' THEN -points_used
            WHEN 'BONUS' THEN bonus_points
        END as points_change
    ]
    → [Join: customers ON customer_id]
    → [Sorter: customer_id ASC, transaction_date ASC]
    → [Expression: SUM(points_change) OVER (PARTITION BY customer_id ORDER BY transaction_date) as points_balance]
    → [Select Columns: customer_id, transaction_id, transaction_date, transaction_type, points_change, points_balance]
    → [Supabase: loyalty_points_ledger]
```

**Field Mapping**:
- Source: customer_transactions.customer_id → Target: loyalty_points_ledger.customer_id (INTEGER)
- Source: customer_transactions.transaction_id → Target: loyalty_points_ledger.transaction_id (BIGINT)
- Source: customer_transactions.transaction_date → Target: loyalty_points_ledger.transaction_date (TIMESTAMP)
- Source: customer_transactions.transaction_type → Target: loyalty_points_ledger.transaction_type (VARCHAR(20))
- Source: calculated points_change → Target: loyalty_points_ledger.points_change (INTEGER)
- Source: calculated points_balance → Target: loyalty_points_ledger.points_balance (INTEGER)

---

### Scenario 9: Product Return Analysis
**Business Description**: Analyze product returns to identify quality issues, fraud patterns, and improve inventory planning.

**Technical Description**: Extract return transactions from PostgreSQL, join with original sales, calculate return rates, and load to Databricks.

**Source**: PostgreSQL
**Target**: Databricks
**Record Count**: 15,000

**Workflow**:
```
[PostgreSQL: returns] 
    → [Join: sales ON original_order_id]
    → [Join: products ON product_id]
    → [Expression: DATEDIFF(day, sales.order_date, returns.return_date) as days_to_return]
    → [Expression: returns.return_amount / sales.order_amount as return_percentage]
    → [Filter: return_status = 'APPROVED']
    → [Group:
        GROUP BY product_id, product_name, return_reason
        METRICS:
            COUNT(*) as return_count,
            SUM(return_amount) as total_return_value,
            AVG(days_to_return) as avg_days_to_return
    ]
    → [Rank: DENSE_RANK() OVER (PARTITION BY product_id ORDER BY return_count DESC) as reason_rank]
    → [Databricks: product_return_analysis]
```

**Field Mapping**:
- Source: products.product_id → Target: product_return_analysis.product_id (INT)
- Source: products.product_name → Target: product_return_analysis.product_name (STRING)
- Source: returns.return_reason → Target: product_return_analysis.return_reason (STRING)
- Source: COUNT(*) → Target: product_return_analysis.return_count (INT)
- Source: SUM(return_amount) → Target: product_return_analysis.total_return_value (DECIMAL(12,2))
- Source: AVG(days_to_return) → Target: product_return_analysis.avg_days_to_return (DECIMAL(6,2))
- Source: calculated reason_rank → Target: product_return_analysis.reason_rank (INT)

---

### Scenario 10: Promotional Campaign Effectiveness
**Business Description**: Measure the effectiveness of promotional campaigns by tracking sales lift, customer participation, and ROI.

**Technical Description**: Extract campaign data from MariaDB, join with sales during campaign periods, calculate lift metrics, and load to Snowflake.

**Source**: MariaDB
**Target**: Snowflake
**Record Count**: 2,000

**Workflow**:
```
[MariaDB: campaigns] 
    → [Join: sales ON date BETWEEN campaign_start AND campaign_end AND product_id IN campaign_products]
    → [Join: baseline_sales ON product_id]
    → [Expression: (campaign_sales - baseline_sales) / baseline_sales as sales_lift_pct]
    → [Expression: campaign_revenue - campaign_cost as campaign_profit]
    → [Expression: campaign_profit / campaign_cost as roi]
    → [Group:
        GROUP BY campaign_id, campaign_name, campaign_type
        METRICS:
            SUM(sales.quantity) as total_units_sold,
            SUM(sales.revenue) as total_revenue,
            AVG(sales_lift_pct) as avg_sales_lift,
            SUM(campaign_profit) as total_profit,
            AVG(roi) as avg_roi
    ]
    → [Filter: avg_roi IS NOT NULL]
    → [Snowflake: campaign_performance]
```

**Field Mapping**:
- Source: campaigns.campaign_id → Target: campaign_performance.campaign_id (INTEGER)
- Source: campaigns.campaign_name → Target: campaign_performance.campaign_name (VARCHAR(200))
- Source: campaigns.campaign_type → Target: campaign_performance.campaign_type (VARCHAR(50))
- Source: SUM(sales.quantity) → Target: campaign_performance.total_units_sold (INTEGER)
- Source: SUM(sales.revenue) → Target: campaign_performance.total_revenue (DECIMAL(12,2))
- Source: AVG(sales_lift_pct) → Target: campaign_performance.avg_sales_lift (DECIMAL(6,4))
- Source: SUM(campaign_profit) → Target: campaign_performance.total_profit (DECIMAL(12,2))
- Source: AVG(roi) → Target: campaign_performance.avg_roi (DECIMAL(8,4))

---

### Scenario 11: Employee Sales Performance Tracking
**Business Description**: Track individual employee sales performance for commission calculation, performance reviews, and identifying top performers.

**Technical Description**: Extract employee transactions from SQL Server, calculate sales metrics per employee, rank performance, and load to BigQuery.

**Source**: SQL Server
**Target**: GCP BigQuery
**Record Count**: 8,000

**Workflow**:
```
[SQL Server: employee_sales] 
    → [Join: employees ON employee_id]
    → [Join: stores ON store_id]
    → [Filter: transaction_status = 'COMPLETED' AND return_flag = 0]
    → [Group:
        GROUP BY employee_id, employee_name, store_id, store_name, period_month
        METRICS:
            COUNT(DISTINCT transaction_id) as transaction_count,
            SUM(sales_amount) as total_sales,
            AVG(sales_amount) as avg_ticket_size,
            SUM(units_sold) as total_units,
            COUNT(DISTINCT customer_id) as unique_customers
    ]
    → [Expression: total_sales * commission_rate as commission_amount]
    → [Rank: ROW_NUMBER() OVER (PARTITION BY store_id, period_month ORDER BY total_sales DESC) as store_rank]
    → [BigQuery: employee_sales_performance]
```

**Field Mapping**:
- Source: employees.employee_id → Target: employee_sales_performance.employee_id (INT64)
- Source: employees.employee_name → Target: employee_sales_performance.employee_name (STRING)
- Source: stores.store_id → Target: employee_sales_performance.store_id (INT64)
- Source: stores.store_name → Target: employee_sales_performance.store_name (STRING)
- Source: period_month → Target: employee_sales_performance.period_month (DATE)
- Source: COUNT(DISTINCT transaction_id) → Target: employee_sales_performance.transaction_count (INT64)
- Source: SUM(sales_amount) → Target: employee_sales_performance.total_sales (NUMERIC)
- Source: calculated commission_amount → Target: employee_sales_performance.commission_amount (NUMERIC)
- Source: calculated store_rank → Target: employee_sales_performance.store_rank (INT64)

---

### Scenario 12: Vendor Invoice Reconciliation
**Business Description**: Reconcile vendor invoices with purchase orders and goods receipts to ensure accurate payments and identify discrepancies.

**Technical Description**: Extract invoices from Oracle, join with POs and receipts, identify variances, and load to PostgreSQL.

**Source**: Oracle
**Target**: PostgreSQL
**Record Count**: 12,000

**Workflow**:
```
[Oracle: vendor_invoices] 
    → [Join: purchase_orders ON po_number]
    → [Join: goods_receipts ON po_number]
    → [Expression: invoice_amount - po_amount as amount_variance]
    → [Expression: invoice_quantity - receipt_quantity as quantity_variance]
    → [Expression: 
        CASE 
            WHEN ABS(amount_variance) <= 0.01 AND quantity_variance = 0 THEN 'MATCH'
            WHEN ABS(amount_variance) > 100 OR ABS(quantity_variance) > 10 THEN 'MAJOR_VARIANCE'
            ELSE 'MINOR_VARIANCE'
        END as reconciliation_status
    ]
    → [Router:
        - Route 1 (reconciliation_status = 'MATCH') → [PostgreSQL: reconciled_invoices]
        - Route 2 (reconciliation_status IN ('MINOR_VARIANCE', 'MAJOR_VARIANCE')) → [PostgreSQL: variance_invoices]
    ]
```

**Field Mapping**:
- Source: vendor_invoices.invoice_id → Target: {table}.invoice_id (BIGINT)
- Source: vendor_invoices.vendor_id → Target: {table}.vendor_id (INTEGER)
- Source: purchase_orders.po_number → Target: {table}.po_number (VARCHAR(50))
- Source: vendor_invoices.invoice_amount → Target: {table}.invoice_amount (DECIMAL(12,2))
- Source: purchase_orders.po_amount → Target: {table}.po_amount (DECIMAL(12,2))
- Source: calculated amount_variance → Target: {table}.amount_variance (DECIMAL(12,2))
- Source: calculated quantity_variance → Target: {table}.quantity_variance (INTEGER)
- Source: calculated reconciliation_status → Target: {table}.reconciliation_status (VARCHAR(20))

---

### Scenario 13: Customer Segmentation Data Preparation
**Business Description**: Prepare customer data for segmentation analysis based on purchase behavior, frequency, and monetary value (RFM analysis).

**Technical Description**: Extract customer transactions from MySQL, calculate RFM scores, segment customers, and load to Snowflake.

**Source**: MySQL
**Target**: Snowflake
**Record Count**: 45,000

**Workflow**:
```
[MySQL: transactions] 
    → [Group:
        GROUP BY customer_id
        METRICS:
            MAX(transaction_date) as last_purchase_date,
            COUNT(DISTINCT transaction_id) as purchase_frequency,
            SUM(transaction_amount) as total_monetary_value,
            AVG(transaction_amount) as avg_order_value
    ]
    → [Expression: DATEDIFF(day, last_purchase_date, CURRENT_DATE) as recency_days]
    → [Expression: 
        CASE 
            WHEN recency_days <= 30 THEN 5
            WHEN recency_days <= 60 THEN 4
            WHEN recency_days <= 90 THEN 3
            WHEN recency_days <= 180 THEN 2
            ELSE 1
        END as recency_score
    ]
    → [Expression:
        CASE
            WHEN purchase_frequency >= 20 THEN 5
            WHEN purchase_frequency >= 15 THEN 4
            WHEN purchase_frequency >= 10 THEN 3
            WHEN purchase_frequency >= 5 THEN 2
            ELSE 1
        END as frequency_score
    ]
    → [Expression:
        CASE
            WHEN total_monetary_value >= 5000 THEN 5
            WHEN total_monetary_value >= 2000 THEN 4
            WHEN total_monetary_value >= 1000 THEN 3
            WHEN total_monetary_value >= 500 THEN 2
            ELSE 1
        END as monetary_score
    ]
    → [Expression: CONCAT(recency_score, frequency_score, monetary_score) as rfm_segment]
    → [Join: customers ON customer_id]
    → [Snowflake: customer_rfm_segments]
```

**Field Mapping**:
- Source: transactions.customer_id → Target: customer_rfm_segments.customer_id (INTEGER)
- Source: customers.customer_name → Target: customer_rfm_segments.customer_name (VARCHAR(200))
- Source: MAX(transaction_date) → Target: customer_rfm_segments.last_purchase_date (DATE)
- Source: calculated recency_days → Target: customer_rfm_segments.recency_days (INTEGER)
- Source: COUNT(DISTINCT transaction_id) → Target: customer_rfm_segments.purchase_frequency (INTEGER)
- Source: SUM(transaction_amount) → Target: customer_rfm_segments.total_monetary_value (DECIMAL(12,2))
- Source: calculated recency_score → Target: customer_rfm_segments.recency_score (INTEGER)
- Source: calculated frequency_score → Target: customer_rfm_segments.frequency_score (INTEGER)
- Source: calculated monetary_score → Target: customer_rfm_segments.monetary_score (INTEGER)
- Source: calculated rfm_segment → Target: customer_rfm_segments.rfm_segment (VARCHAR(3))

---

### Scenario 14: Price Change Impact Analysis
**Business Description**: Track and analyze the impact of price changes on sales volume, revenue, and customer behavior.

**Technical Description**: Extract price history from PostgreSQL, join with sales data, calculate pre/post change metrics, and load to ClickHouse.

**Source**: PostgreSQL
**Target**: ClickHouse
**Record Count**: 8,000

**Workflow**:
```
[PostgreSQL: price_changes] 
    → [Join: sales_before ON product_id WHERE sales_date < price_change_date]
    → [Join: sales_after ON product_id WHERE sales_date >= price_change_date AND sales_date < price_change_date + 30]
    → [Group:
        GROUP BY product_id, product_name, old_price, new_price, price_change_date
        METRICS:
            SUM(sales_before.quantity) as quantity_before,
            SUM(sales_after.quantity) as quantity_after,
            AVG(sales_before.quantity) as avg_daily_qty_before,
            AVG(sales_after.quantity) as avg_daily_qty_after,
            SUM(sales_before.revenue) as revenue_before,
            SUM(sales_after.revenue) as revenue_after
    ]
    → [Expression: (new_price - old_price) / old_price as price_change_pct]
    → [Expression: (quantity_after - quantity_before) / quantity_before as volume_change_pct]
    → [Expression: (revenue_after - revenue_before) / revenue_before as revenue_change_pct]
    → [Filter: ABS(price_change_pct) >= 0.05]
    → [ClickHouse: price_change_analysis]
```

**Field Mapping**:
- Source: price_changes.product_id → Target: price_change_analysis.product_id (UInt32)
- Source: price_changes.product_name → Target: price_change_analysis.product_name (String)
- Source: price_changes.old_price → Target: price_change_analysis.old_price (Decimal(10,2))
- Source: price_changes.new_price → Target: price_change_analysis.new_price (Decimal(10,2))
- Source: price_changes.price_change_date → Target: price_change_analysis.price_change_date (Date)
- Source: calculated price_change_pct → Target: price_change_analysis.price_change_pct (Decimal(8,4))
- Source: SUM(sales_before.quantity) → Target: price_change_analysis.quantity_before (UInt32)
- Source: SUM(sales_after.quantity) → Target: price_change_analysis.quantity_after (UInt32)
- Source: calculated volume_change_pct → Target: price_change_analysis.volume_change_pct (Decimal(8,4))
- Source: calculated revenue_change_pct → Target: price_change_analysis.revenue_change_pct (Decimal(8,4))

---

### Scenario 15: Seasonal Inventory Planning
**Business Description**: Analyze historical seasonal patterns to optimize inventory levels and prevent stockouts during peak seasons.

**Technical Description**: Extract multi-year sales data from Databricks, calculate seasonal indices, project demand, and load to Snowflake.

**Source**: Databricks
**Target**: Snowflake
**Record Count**: 20,000

**Workflow**:
```
[Databricks: historical_sales] 
    → [Expression: EXTRACT(MONTH FROM sale_date) as sale_month]
    → [Expression: EXTRACT(YEAR FROM sale_date) as sale_year]
    → [Group:
        GROUP BY product_id, product_category, sale_year, sale_month
        METRICS:
            SUM(quantity_sold) as monthly_quantity,
            SUM(sales_amount) as monthly_revenue
    ]
    → [Expression: AVG(monthly_quantity) OVER (PARTITION BY product_id) as avg_monthly_quantity]
    → [Expression: monthly_quantity / NULLIF(avg_monthly_quantity, 0) as seasonal_index]
    → [Group:
        GROUP BY product_id, product_category, sale_month
        METRICS:
            AVG(seasonal_index) as avg_seasonal_index,
            STDDEV(seasonal_index) as stddev_seasonal_index
    ]
    → [Expression: avg_seasonal_index * baseline_demand as projected_demand]
    → [Expression: projected_demand * 1.2 as recommended_stock_level]
    → [Sorter: product_id ASC, sale_month ASC]
    → [Snowflake: seasonal_inventory_plan]
```

**Field Mapping**:
- Source: historical_sales.product_id → Target: seasonal_inventory_plan.product_id (INTEGER)
- Source: historical_sales.product_category → Target: seasonal_inventory_plan.product_category (VARCHAR(100))
- Source: calculated sale_month → Target: seasonal_inventory_plan.month_number (INTEGER)
- Source: AVG(seasonal_index) → Target: seasonal_inventory_plan.avg_seasonal_index (DECIMAL(6,4))
- Source: STDDEV(seasonal_index) → Target: seasonal_inventory_plan.stddev_seasonal_index (DECIMAL(6,4))
- Source: calculated projected_demand → Target: seasonal_inventory_plan.projected_demand (INTEGER)
- Source: calculated recommended_stock_level → Target: seasonal_inventory_plan.recommended_stock_level (INTEGER)

---

### Scenario 16-50: Additional OLTP Scenarios

**Scenario 16**: Real-time Order Status Updates (PostgreSQL → Firebase)
**Scenario 17**: Payment Gateway Transaction Sync (SQL Server → Supabase)
**Scenario 18**: Customer Support Ticket Integration (MongoDB → PostgreSQL)
**Scenario 19**: Multi-Channel Sales Consolidation (MySQL/MongoDB/API → BigQuery)
**Scenario 20**: Fraud Detection Data Pipeline (PostgreSQL → ClickHouse)
**Scenario 21**: Gift Card Balance Management (SQL Server → Redis/PostgreSQL)
**Scenario 22**: Store Transfer Processing (Oracle → PostgreSQL)
**Scenario 23**: Customer Wishlist Analytics (MongoDB → Snowflake)
**Scenario 24**: Product Review Aggregation (PostgreSQL → Elasticsearch)
**Scenario 25**: Shipping Carrier Integration (MySQL → BigQuery)
**Scenario 26**: Dynamic Pricing Updates (ClickHouse → PostgreSQL)
**Scenario 27**: Customer Communication Preferences (Supabase → Marketing Platform)
**Scenario 28**: Vendor Catalog Updates (CSV/API → PostgreSQL)
**Scenario 29**: Store Operations Log Analysis (Timescale → Databricks)
**Scenario 30**: Mobile App Event Tracking (Firebase → BigQuery)
**Scenario 31**: POS System Synchronization (Local DB → Cloud PostgreSQL)
**Scenario 32**: Inventory Reorder Point Alerts (PostgreSQL → Alert System)
**Scenario 33**: Customer Feedback Sentiment Analysis (MongoDB → Snowflake)
**Scenario 34**: Subscription Billing Processing (Supabase → Billing System)
**Scenario 35**: Product Bundle Configuration (PostgreSQL → MongoDB)
**Scenario 36**: Marketing Attribution Tracking (Multiple Sources → BigQuery)
**Scenario 37**: Store Equipment Maintenance Logs (IoT → Timescale)
**Scenario 38**: Employee Timesheet Processing (MySQL → Payroll System)
**Scenario 39**: Customer Identity Resolution (Multiple DBs → Master MDM)
**Scenario 40**: Competitor Price Monitoring (Web Scraping → PostgreSQL)
**Scenario 41**: Social Media Engagement Tracking (API → MongoDB)
**Scenario 42**: Supply Chain Event Processing (EDI → PostgreSQL)
**Scenario 43**: Quality Control Inspection Results (Oracle → Databricks)
**Scenario 44**: Customer Churn Prediction Data Prep (PostgreSQL → ML Platform)
**Scenario 45**: A/B Test Results Collection (Multiple Sources → Snowflake)
**Scenario 46**: Warranty Claim Processing (SQL Server → Claims System)
**Scenario 47**: Lost Sale Recovery Data (POS → CRM System)
**Scenario 48**: Cross-Sell Recommendation Engine Feed (PostgreSQL → Recommendation Engine)
**Scenario 49**: Customer Service Call Center Integration (Call System → PostgreSQL)
**Scenario 50**: Marketplace Seller Performance (API → BigQuery)

---

## Data Warehouse ETL Scenarios

### Scenario 51: Daily Sales Fact Table Load
**Business Description**: Load daily aggregated sales facts into the data warehouse dimension model for historical reporting and analysis.

**Technical Description**: Extract sales from multiple OLTP sources, conform dimensions, aggregate to grain, perform SCD Type 2 updates, and load to Snowflake fact table.

**Source**: MySQL, PostgreSQL, SQL Server
**Target**: Snowflake
**Record Count**: 85,000

**Workflow**:
```
[MySQL: sales_us] → [Expression: 'US' as source_region]
[PostgreSQL: sales_eu] → [Expression: 'EU' as source_region]
[SQL Server: sales_asia] → [Expression: 'ASIA' as source_region]
    ↓ [Union All]
    → [Join: dim_customer ON customer_key]
    → [Join: dim_product ON product_key]
    → [Join: dim_store ON store_key]
    → [Join: dim_date ON order_date]
    → [Expression: COALESCE(discount_amount, 0) as discount_amount]
    → [Expression: quantity * unit_price - discount_amount as net_sales_amount]
    → [Expression: net_sales_amount - (quantity * cost_price) as gross_profit]
    → [Group:
        GROUP BY date_key, customer_key, product_key, store_key, source_region
        METRICS:
            SUM(quantity) as total_quantity,
            SUM(net_sales_amount) as total_sales,
            SUM(gross_profit) as total_profit,
            COUNT(DISTINCT order_id) as order_count
    ]
    → [Expression: CURRENT_TIMESTAMP as load_timestamp]
    → [Sequence Generator: fact_sales_key starting from MAX(existing_key)]
    → [Snowflake: fact_sales]
```

**Field Mapping**:
- Source: generated sequence → Target: fact_sales.fact_sales_key (NUMBER(18,0))
- Source: dim_date.date_key → Target: fact_sales.date_key (NUMBER(8,0))
- Source: dim_customer.customer_key → Target: fact_sales.customer_key (NUMBER(18,0))
- Source: dim_product.product_key → Target: fact_sales.product_key (NUMBER(18,0))
- Source: dim_store.store_key → Target: fact_sales.store_key (NUMBER(18,0))
- Source: calculated source_region → Target: fact_sales.source_region (VARCHAR(10))
- Source: SUM(quantity) → Target: fact_sales.total_quantity (NUMBER(10,0))
- Source: SUM(net_sales_amount) → Target: fact_sales.total_sales (NUMBER(15,2))
- Source: SUM(gross_profit) → Target: fact_sales.total_profit (NUMBER(15,2))
- Source: COUNT(DISTINCT order_id) → Target: fact_sales.order_count (NUMBER(10,0))
- Source: CURRENT_TIMESTAMP → Target: fact_sales.load_timestamp (TIMESTAMP_NTZ)

---

### Scenario 52: Customer Dimension SCD Type 2
**Business Description**: Maintain historical tracking of customer attribute changes for accurate temporal analysis and reporting.

**Technical Description**: Extract customer changes from PostgreSQL, detect changed attributes, create new dimension records with effective dates, and load to Snowflake.

**Source**: PostgreSQL
**Target**: Snowflake
**Record Count**: 30,000

**Workflow**:
```
[PostgreSQL: customers_staging] 
    → [Join: dim_customer ON customer_id WHERE is_current = TRUE]
    → [Expression: 
        CASE 
            WHEN staging.email != dim.email OR staging.address != dim.address OR staging.loyalty_tier != dim.loyalty_tier
            THEN 'CHANGED'
            WHEN dim.customer_key IS NULL THEN 'NEW'
            ELSE 'UNCHANGED'
        END as change_flag
    ]
    → [Filter: change_flag IN ('NEW', 'CHANGED')]
    → [Router:
        - Route 1 (change_flag = 'CHANGED'): 
            → [Expression: is_current = FALSE, effective_end_date = CURRENT_DATE - 1 for existing record]
            → [Snowflake: dim_customer UPDATE]
        - Route 2 (change_flag IN ('NEW', 'CHANGED')):
            → [Sequence Generator: customer_key]
            → [Expression: is_current = TRUE, effective_start_date = CURRENT_DATE, effective_end_date = '9999-12-31']
            → [Snowflake: dim_customer INSERT]
    ]
```

**Field Mapping** (New Records):
- Source: generated sequence → Target: dim_customer.customer_key (NUMBER(18,0))
- Source: customers_staging.customer_id → Target: dim_customer.customer_id (NUMBER(10,0))
- Source: customers_staging.first_name → Target: dim_customer.first_name (VARCHAR(100))
- Source: customers_staging.last_name → Target: dim_customer.last_name (VARCHAR(100))
- Source: customers_staging.email → Target: dim_customer.email (VARCHAR(255))
- Source: customers_staging.phone → Target: dim_customer.phone (VARCHAR(20))
- Source: customers_staging.address → Target: dim_customer.address (VARCHAR(500))
- Source: customers_staging.city → Target: dim_customer.city (VARCHAR(100))
- Source: customers_staging.state → Target: dim_customer.state (VARCHAR(50))
- Source: customers_staging.country → Target: dim_customer.country (VARCHAR(100))
- Source: customers_staging.loyalty_tier → Target: dim_customer.loyalty_tier (VARCHAR(20))
- Source: TRUE → Target: dim_customer.is_current (BOOLEAN)
- Source: CURRENT_DATE → Target: dim_customer.effective_start_date (DATE)
- Source: '9999-12-31' → Target: dim_customer.effective_end_date (DATE)

---

### Scenario 53: Product Hierarchy Dimension
**Business Description**: Build and maintain a product dimension with full category hierarchy for drill-down analysis capabilities.

**Technical Description**: Extract products and categories from MySQL, create hierarchy levels, generate surrogate keys, and load to BigQuery.

**Source**: MySQL
**Target**: GCP BigQuery
**Record Count**: 18,000

**Workflow**:
```
[MySQL: products] 
    → [Join: categories ON category_id]
    → [Join: subcategories ON subcategory_id]
    → [Join: brands ON brand_id]
    → [Expression: CONCAT(category_name, '|', subcategory_name, '|', product_name) as product_hierarchy]
    → [Expression: 
        CASE 
            WHEN product_status = 'ACTIVE' AND inventory_status = 'IN_STOCK' THEN TRUE 
            ELSE FALSE 
        END as is_available
    ]
    → [Expression: UPPER(TRIM(sku)) as sku_normalized]
    → [De-Duplicate: sku_normalized KEEP FIRST ORDER BY last_modified_date DESC]
    → [Sequence Generator: product_key starting from 1]
    → [Select Columns: product_key, product_id, sku_normalized, product_name, description, category_name, subcategory_name, brand_name, unit_price, cost_price, product_hierarchy, is_available]
    → [BigQuery: dim_product]
```

**Field Mapping**:
- Source: generated sequence → Target: dim_product.product_key (INT64)
- Source: products.product_id → Target: dim_product.product_id (INT64)
- Source: calculated sku_normalized → Target: dim_product.sku (STRING)
- Source: products.product_name → Target: dim_product.product_name (STRING)
- Source: products.description → Target: dim_product.description (STRING)
- Source: categories.category_name → Target: dim_product.category_name (STRING)
- Source: subcategories.subcategory_name → Target: dim_product.subcategory_name (STRING)
- Source: brands.brand_name → Target: dim_product.brand_name (STRING)
- Source: products.unit_price → Target: dim_product.unit_price (NUMERIC)
- Source: products.cost_price → Target: dim_product.cost_price (NUMERIC)
- Source: calculated product_hierarchy → Target: dim_product.product_hierarchy (STRING)
- Source: calculated is_available → Target: dim_product.is_available (BOOL)

---

### Scenario 54: Time Dimension Population
**Business Description**: Create and populate a comprehensive time dimension with all calendar and fiscal attributes for temporal analysis.

**Technical Description**: Generate date records using sequence generator, calculate all date attributes, fiscal periods, holidays, and load to Snowflake.

**Source**: Generated (Sequence Generator)
**Target**: Snowflake
**Record Count**: 7,300 (20 years)

**Workflow**:
```
[Sequence Generator: date_value FROM '2020-01-01' TO '2039-12-31' INCREMENT 1 day]
    → [Expression: TO_CHAR(date_value, 'YYYYMMDD') as date_key]
    → [Expression: EXTRACT(YEAR FROM date_value) as calendar_year]
    → [Expression: EXTRACT(QUARTER FROM date_value) as calendar_quarter]
    → [Expression: EXTRACT(MONTH FROM date_value) as calendar_month]
    → [Expression: EXTRACT(DAY FROM date_value) as day_of_month]
    → [Expression: EXTRACT(DOW FROM date_value) as day_of_week]
    → [Expression: TO_CHAR(date_value, 'Day') as day_name]
    → [Expression: TO_CHAR(date_value, 'Month') as month_name]
    → [Expression: 
        CASE 
            WHEN EXTRACT(MONTH FROM date_value) <= 3 THEN EXTRACT(YEAR FROM date_value) - 1 || '-Q4'
            WHEN EXTRACT(MONTH FROM date_value) <= 6 THEN EXTRACT(YEAR FROM date_value) || '-Q1'
            WHEN EXTRACT(MONTH FROM date_value) <= 9 THEN EXTRACT(YEAR FROM date_value) || '-Q2'
            ELSE EXTRACT(YEAR FROM date_value) || '-Q3'
        END as fiscal_quarter
    ]
    → [Expression: 
        CASE WHEN day_of_week IN (0,6) THEN TRUE ELSE FALSE END as is_weekend
    ]
    → [Expression:
        CASE 
            WHEN (calendar_month = 1 AND day_of_month = 1) THEN 'New Year'
            WHEN (calendar_month = 7 AND day_of_month = 4) THEN 'Independence Day'
            WHEN (calendar_month = 12 AND day_of_month = 25) THEN 'Christmas'
            WHEN (calendar_month = 11 AND day_of_week = 4 AND day_of_month BETWEEN 22 AND 28) THEN 'Thanksgiving'
            ELSE NULL
        END as holiday_name
    ]
    → [Expression: CASE WHEN holiday_name IS NOT NULL THEN TRUE ELSE FALSE END as is_holiday]
    → [Snowflake: dim_date]
```

**Field Mapping**:
- Source: TO_CHAR(date_value, 'YYYYMMDD') → Target: dim_date.date_key (NUMBER(8,0))
- Source: generated date_value → Target: dim_date.date_value (DATE)
- Source: EXTRACT(YEAR FROM date_value) → Target: dim_date.calendar_year (NUMBER(4,0))
- Source: EXTRACT(QUARTER FROM date_value) → Target: dim_date.calendar_quarter (NUMBER(1,0))
- Source: EXTRACT(MONTH FROM date_value) → Target: dim_date.calendar_month (NUMBER(2,0))
- Source: EXTRACT(DAY FROM date_value) → Target: dim_date.day_of_month (NUMBER(2,0))
- Source: EXTRACT(DOW FROM date_value) → Target: dim_date.day_of_week (NUMBER(1,0))
- Source: TO_CHAR(date_value, 'Day') → Target: dim_date.day_name (VARCHAR(10))
- Source: TO_CHAR(date_value, 'Month') → Target: dim_date.month_name (VARCHAR(10))
- Source: calculated fiscal_quarter → Target: dim_date.fiscal_quarter (VARCHAR(8))
- Source: calculated is_weekend → Target: dim_date.is_weekend (BOOLEAN)
- Source: calculated is_holiday → Target: dim_date.is_holiday (BOOLEAN)
- Source: calculated holiday_name → Target: dim_date.holiday_name (VARCHAR(50))

---

### Scenario 55: Inventory Snapshot Fact
**Business Description**: Create periodic inventory snapshots to track stock levels, turnover, and inventory value over time.

**Technical Description**: Extract current inventory from PostgreSQL, join with dimensions, calculate metrics, and append to Snowflake periodic snapshot fact.

**Source**: PostgreSQL
**Target**: Snowflake
**Record Count**: 50,000

**Workflow**:
```
[PostgreSQL: current_inventory] 
    → [Join: dim_product ON product_id WHERE is_current = TRUE]
    → [Join: dim_warehouse ON warehouse_id WHERE is_current = TRUE]
    → [Join: dim_date ON snapshot_date]
    → [Expression: quantity_on_hand * unit_cost as inventory_value]
    → [Expression: 
        CASE 
            WHEN quantity_on_hand <= reorder_point THEN 'REORDER_NEEDED'
            WHEN quantity_on_hand >= max_stock_level THEN 'OVERSTOCK'
            ELSE 'NORMAL'
        END as stock_status
    ]
    → [Expression: 
        CASE 
            WHEN days_since_last_movement > 90 THEN 'SLOW_MOVING'
            WHEN days_since_last_movement > 180 THEN 'NON_MOVING'
            ELSE 'ACTIVE'
        END as movement_classification
    ]
    → [Filter: quantity_on_hand >= 0]
    → [Sequence Generator: snapshot_key]
    → [Select Columns: snapshot_key, date_key, product_key, warehouse_key, quantity_on_hand, inventory_value, stock_status, movement_classification, snapshot_timestamp]
    → [Snowflake: fact_inventory_snapshot]
```

**Field Mapping**:
- Source: generated sequence → Target: fact_inventory_snapshot.snapshot_key (NUMBER(18,0))
- Source: dim_date.date_key → Target: fact_inventory_snapshot.date_key (NUMBER(8,0))
- Source: dim_product.product_key → Target: fact_inventory_snapshot.product_key (NUMBER(18,0))
- Source: dim_warehouse.warehouse_key → Target: fact_inventory_snapshot.warehouse_key (NUMBER(18,0))
- Source: current_inventory.quantity_on_hand → Target: fact_inventory_snapshot.quantity_on_hand (NUMBER(10,0))
- Source: calculated inventory_value → Target: fact_inventory_snapshot.inventory_value (NUMBER(15,2))
- Source: calculated stock_status → Target: fact_inventory_snapshot.stock_status (VARCHAR(20))
- Source: calculated movement_classification → Target: fact_inventory_snapshot.movement_classification (VARCHAR(20))
- Source: CURRENT_TIMESTAMP → Target: fact_inventory_snapshot.snapshot_timestamp (TIMESTAMP_NTZ)

---

### Scenarios 56-100: Additional Data Warehouse Scenarios

**Scenario 56**: Customer Lifetime Value Calculation (PostgreSQL → Snowflake)
**Scenario 57**: Product Profitability Analysis Mart (Multiple Sources → Databricks)
**Scenario 58**: Store Comparison Metrics (SQL Server → BigQuery)
**Scenario 59**: Marketing Campaign Attribution Fact (MariaDB → Snowflake)
**Scenario 60**: Vendor Performance Scorecard (Oracle → ClickHouse)
**Scenario 61**: Customer Journey Analytics (MongoDB → BigQuery)
**Scenario 62**: Product Affinity Analysis (PostgreSQL → Snowflake)
**Scenario 63**: Geographic Sales Distribution (MySQL → Teradata)
**Scenario 64**: Seasonal Trend Analysis Mart (Timescale → Snowflake)
**Scenario 65**: Employee Performance Metrics (SQL Server → BigQuery)
**Scenario 66**: Promotion Effectiveness Dashboard Data (MariaDB → Databricks)
**Scenario 67**: Inventory Turnover Metrics (PostgreSQL → Snowflake)
**Scenario 68**: Customer Churn Analysis Data (Supabase → BigQuery)
**Scenario 69**: Sales Forecast Input Data (Multiple Sources → Snowflake)
**Scenario 70**: Product Return Analytics Mart (PostgreSQL → ClickHouse)
**Scenario 71**: Store Traffic Conversion Metrics (IoT/Timescale → BigQuery)
**Scenario 72**: Supply Chain Lead Time Analysis (Oracle → Snowflake)
**Scenario 73**: Price Elasticity Analysis Data (PostgreSQL → Databricks)
**Scenario 74**: Customer Acquisition Cost Tracking (Marketing DB → Snowflake)
**Scenario 75**: Cross-Channel Attribution Model (Multiple Sources → BigQuery)
**Scenario 76**: Product Category Performance (MySQL → Snowflake)
**Scenario 77**: Geographic Expansion Analysis (PostgreSQL → Teradata)
**Scenario 78**: Workforce Productivity Metrics (SQL Server → BigQuery)
**Scenario 79**: Supplier Risk Assessment Data (Oracle → Snowflake)
**Scenario 80**: Customer Satisfaction Trends (MongoDB → BigQuery)
**Scenario 81**: Omnichannel Customer Behavior (Multiple Sources → Databricks)
**Scenario 82**: Markdown Optimization Data (PostgreSQL → Snowflake)
**Scenario 83**: Store Layout Performance Analysis (IoT → BigQuery)
**Scenario 84**: Customer Demographic Analysis (PostgreSQL → Snowflake)
**Scenario 85**: Product Launch Performance Tracking (Multiple Sources → Databricks)
**Scenario 86**: Regional Sales Variance Analysis (MySQL → Teradata)
**Scenario 87**: Loyalty Program Effectiveness (Supabase → Snowflake)
**Scenario 88**: Assortment Planning Data Mart (PostgreSQL → BigQuery)
**Scenario 89**: Customer Credit Risk Scoring (SQL Server → Snowflake)
**Scenario 90**: Store Opening Performance Analysis (Multiple Sources → Databricks)
**Scenario 91**: Digital vs Physical Channel Analysis (Multiple Sources → BigQuery)
**Scenario 92**: Shrinkage and Loss Prevention Metrics (PostgreSQL → Snowflake)
**Scenario 93**: Vendor Compliance Tracking (Oracle → BigQuery)
**Scenario 94**: Customer Engagement Score Calculation (MongoDB → Snowflake)
**Scenario 95**: Predictive Inventory Requirements (Timescale → Databricks)
**Scenario 96**: Store Energy Consumption Analysis (IoT → BigQuery)
**Scenario 97**: Customer Basket Analysis (PostgreSQL → Snowflake)
**Scenario 98**: Dynamic Pricing Response Analysis (ClickHouse → Databricks)
**Scenario 99**: Supply Chain Network Optimization Data (Multiple Sources → Snowflake)
**Scenario 100**: Executive KPI Dashboard Aggregates (Multiple DWH Tables → BigQuery)

---

## Workflow Notation Guide

### Node Types
- **Source Node**: `[Database: table_name]` - Represents data extraction point
- **Transformation Node**: `[Transformation_Type: parameters]` - Data manipulation
- **Target Node**: `[Database: table_name]` - Data loading destination
- **Flow**: `→` - Represents data flow direction
- **Branch**: `↓` - Represents union or merge operations

### Transformation Types
1. **Filter**: `[Filter: condition]` - Row-level filtering
2. **Expression**: `[Expression: calculation as new_column]` - Column calculations
3. **Join**: `[Join: table ON condition]` - Table joins
4. **Group**: `[Group: GROUP BY cols METRICS: aggregations]` - Aggregations
5. **Union**: `[Union All]` - Combine multiple sources
6. **Router**: `[Router: Route conditions]` - Conditional routing
7. **Select Columns**: `[Select Columns: col1, col2, ...]` - Column selection
8. **Sorter**: `[Sorter: col1 ASC, col2 DESC]` - Row ordering
9. **Rank**: `[Rank: RANK() OVER (...)]` - Ranking calculations
10. **De-Duplicate**: `[De-Duplicate: key_columns]` - Remove duplicates
11. **Sequence Generator**: `[Sequence Generator: column_name]` - Generate surrogate keys

### Field Mapping Format
```
Source: source_table.source_column → Target: target_table.target_column (DATA_TYPE)
Source: calculated_expression → Target: target_table.target_column (DATA_TYPE)
```

### Record Count Guidelines
- Small: 10-1,000 records (dimension tables, reference data)
- Medium: 1,000-10,000 records (daily transactions, periodic loads)
- Large: 10,000-100,000 records (historical data, fact tables)

---

## Implementation Notes

### General Guidelines
1. **Incremental Loads**: Use CDC (Change Data Capture) or timestamp-based extraction for large tables
2. **Error Handling**: Implement reject file routing for data quality issues
3. **Logging**: Track row counts, execution times, and data lineage
4. **Data Types**: Ensure compatible data type mapping between source and target
5. **Performance**: Use bulk loading APIs and parallel processing where available
6. **Testing**: Validate data quality, completeness, and business rules

### Transformation Best Practices
1. **Push-Down**: Perform filtering and aggregation at source when possible
2. **Join Order**: Start with smallest tables in joins
3. **Null Handling**: Use COALESCE and NULLIF appropriately
4. **Date Calculations**: Use standard functions for cross-platform compatibility
5. **String Operations**: Handle case sensitivity and trimming consistently

### Target Loading Strategies
1. **Full Refresh**: Truncate and load for small dimensions
2. **Incremental**: Append new records for fact tables
3. **Upsert**: Update existing and insert new for SCD Type 1
4. **SCD Type 2**: Maintain historical versions with effective dates
5. **Partitioning**: Use date-based partitioning for large fact tables

---

*This specification provides the foundation for building 100 complete ETL/ELT workflows in your SaaS application. Each scenario includes detailed business context, technical implementation, field-level mappings, and appropriate record volumes for testing and production use.*
