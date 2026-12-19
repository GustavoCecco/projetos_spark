# Kaggle Raw Data Inspection Report

- Source dir: `data\raw_kaggle`
- Generated at: `2026-12-18T09:48:11`
- Files inspected: **13**

## Summary

| File | Table | Rows | Cols | PK candidate(s) | Composite grain | Bad rows | Embedded segments |
|---|---|---:|---:|---|---|---:|---|
| `ABC_SEGMENT_v22.csv` | `abc_segment` | 267 | 5 | `abc_id` | - | 0 | - |
| `CALENDAR.csv` | `calendar` | 1,096 | 5 | `date` | - | 0 | - |
| `CUSTOMER_COMPANY.csv` | `customer_company` | 120 | 4 | `customer_id`, `customer_name` | - | 0 | - |
| `DAILY_STOCK.csv` | `daily_stock` | 43,800 | 5 | - | `product_id` + `date` | 0 | - |
| `PRODUCT.csv` | `product` | 120 | 10 | `product_id`, `product_code`, `product_name` | - | 0 | - |
| `PRODUCT_SUPPLIER.csv` | `product_supplier` | 306 | 5 | `product_supplier_id` | - | 0 | - |
| `PURCHASING.csv` | `purchasing` | 3,159 | 10 | `po_line_id` | - | 0 | - |
| `SALES.csv` | `sales` | 42,204 | 9 | `sales_id` | - | 0 | - |
| `SALES_CHANNEL.csv` | `sales_channel` | 4 | 5 | `channel_id`, `channel_name`, `fulfillment_type`, `sla_days` | - | 0 | - |
| `SPECIAL_EVENTS.csv` | `special_events` | 153 | 6 | `event_id` | - | 0 | - |
| `SUPPLIER.csv` | `supplier` | 12 | 5 | `supplier_id`, `supplier_name` | - | 0 | - |
| `SUPPLY_ROUTE.csv` | `supply_route` | 28 | 8 | `route_id` | - | 0 | - |
| `WEATHER_CLEAN.csv` | `weather_clean` | 3,285 | 5 | - | `city` + `date` | 0 | ⚠️ line 3287: `ABC_SEGMENT_v22.csv` (+267 rows) |

## ⚠️ Structural issues detected

- `WEATHER_CLEAN.csv`: header of `ABC_SEGMENT_v22.csv` found at physical line 3287 followed by 267 rows (`abc_id,product_id,period_start,period_end,abc_class`). Only the first 3,285 rows were profiled; loaders must stop at line 3286.

## `ABC_SEGMENT_v22.csv` → `abc_segment`

Rows: **267** · encoding `utf-8` · delimiter `','`

| # | Column | Inferred | Postgres | Spark | Nulls | Distinct | Min | Max | Samples / Domain |
|---:|---|---|---|---|---:|---:|---|---|---|
| 1 | `abc_id` 🔑 | integer | `INTEGER` | `IntegerType()` | 0 | 267 | 1 | 267 | 1, 2, 3, 4, 5 |
| 2 | `product_id` | integer | `INTEGER` | `IntegerType()` | 0 | 120 | 1 | 120 | 1, 2, 3, 4, 5 |
| 3 | `period_start` | date | `DATE` | `DateType()` | 0 | 12 | 2025-01-01 | 2025-12-01 | 2025-01-01, 2025-02-01, 2025-03-01, 2025-06-01, 2025-07-01 |
| 4 | `period_end` | date | `DATE` | `DateType()` | 0 | 12 | 2025-01-31 | 2025-12-31 | 2025-01-31, 2025-02-28, 2025-05-31, 2025-06-30, 2025-11-30 |
| 5 | `abc_class` | string | `VARCHAR(16)` | `StringType()` | 0 | 3 | A | C | A, B, C |

**FK candidates:**

- `product_id` → `product.product_id` (✅ 0 orphans)

## `CALENDAR.csv` → `calendar`

Rows: **1,096** · encoding `utf-8` · delimiter `','`

| # | Column | Inferred | Postgres | Spark | Nulls | Distinct | Min | Max | Samples / Domain |
|---:|---|---|---|---|---:|---:|---|---|---|
| 1 | `date` 🔑 | date | `DATE` | `DateType()` | 0 | 1096 | 2024-01-01 | 2026-12-31 | 2024-01-01, 2024-01-02, 2024-01-03, 2024-01-04, 2024-01-05 |
| 2 | `dow` | integer | `INTEGER` | `IntegerType()` | 0 | 7 | 0 | 6 | 0, 1, 2, 3, 4 |
| 3 | `week_of_year` | integer | `INTEGER` | `IntegerType()` | 0 | 53 | 1 | 53 | 1, 2, 3, 4, 5 |
| 4 | `month` | integer | `INTEGER` | `IntegerType()` | 0 | 12 | 1 | 12 | 1, 2, 3, 4, 5 |
| 5 | `is_weekend` | boolean | `BOOLEAN` | `BooleanType()` | 0 | 2 | false | true | false, true |

## `CUSTOMER_COMPANY.csv` → `customer_company`

Rows: **120** · encoding `utf-8` · delimiter `','`

| # | Column | Inferred | Postgres | Spark | Nulls | Distinct | Min | Max | Samples / Domain |
|---:|---|---|---|---|---:|---:|---|---|---|
| 1 | `customer_id` 🔑 | integer | `INTEGER` | `IntegerType()` | 0 | 120 | 1 | 120 | 1, 2, 3, 4, 5 |
| 2 | `customer_city` | string | `VARCHAR(16)` | `StringType()` | 0 | 5 | Ankara | Izmir | Ankara, Antalya, Bursa, Istanbul, Izmir |
| 3 | `customer_name` 🔑 | string | `VARCHAR(48)` | `StringType()` | 0 | 120 | Customer_Corp_1 | Customer_Corp_99 | Customer_Corp_1, Customer_Corp_2, Customer_Corp_3, Customer_Corp_4, Customer_Corp_5 |
| 4 | `customer_segment` | string | `VARCHAR(32)` | `StringType()` | 0 | 3 | Enterprise | SME | Enterprise, Key_Account, SME |

## `DAILY_STOCK.csv` → `daily_stock`

Rows: **43,800** · encoding `utf-8` · delimiter `','`

| # | Column | Inferred | Postgres | Spark | Nulls | Distinct | Min | Max | Samples / Domain |
|---:|---|---|---|---|---:|---:|---|---|---|
| 1 | `product_id` | integer | `INTEGER` | `IntegerType()` | 0 | 120 | 1 | 120 | 1, 2, 3, 4, 5 |
| 2 | `date` | date | `DATE` | `DateType()` | 0 | 365 | 2025-01-01 | 2025-12-31 | 2025-01-01, 2025-01-02, 2025-01-03, 2025-01-04, 2025-01-05 |
| 3 | `on_hand_qty` | integer | `INTEGER` | `IntegerType()` | 0 | 1934 | 0 | 2454 | 179, 361, 107, 235, 31 |
| 4 | `in_transit_qty` | integer | `INTEGER` | `IntegerType()` | 0 | 71 | 0 | 1000 | 200, 0, 187, 400, 50 |
| 5 | `reserved_qty` | integer | `INTEGER` | `IntegerType()` | 0 | 45 | 0 | 57 | 0, 1, 5, 2, 3 |

**FK candidates:**

- `product_id` → `product.product_id` (✅ 0 orphans)

## `PRODUCT.csv` → `product`

Rows: **120** · encoding `utf-8` · delimiter `','`

| # | Column | Inferred | Postgres | Spark | Nulls | Distinct | Min | Max | Samples / Domain |
|---:|---|---|---|---|---:|---:|---|---|---|
| 1 | `product_id` 🔑 | integer | `INTEGER` | `IntegerType()` | 0 | 120 | 1 | 120 | 1, 2, 3, 4, 5 |
| 2 | `product_code` 🔑 | string | `VARCHAR(16)` | `StringType()` | 0 | 120 | PRD-0001 | PRD-0120 | PRD-0001, PRD-0002, PRD-0003, PRD-0004, PRD-0005 |
| 3 | `product_name` 🔑 | string | `VARCHAR(48)` | `StringType()` | 0 | 120 | Product_CAT_01_1 | Product_CAT_30_120 | Product_CAT_01_1, Product_CAT_01_2, Product_CAT_01_3, Product_CAT_01_4, Product_CAT_02_5 |
| 4 | `category` | string | `VARCHAR(16)` | `StringType()` | 0 | 30 | CAT_01 | CAT_30 | CAT_01, CAT_02, CAT_03, CAT_04, CAT_05 |
| 5 | `uom` | string | `VARCHAR(16)` | `StringType()` | 0 | 2 | EA | KG | EA, KG |
| 6 | `is_active` | boolean | `BOOLEAN` | `BooleanType()` | 0 | 2 | False | True | False, True |
| 7 | `pro_currency` | string | `VARCHAR(16)` | `StringType()` | 0 | 3 | EUR | USD | EUR, TRY, USD |
| 8 | `base_price` 🔑 | decimal | `NUMERIC(12,2)` | `DecimalType(18,2)` | 0 | 120 | 51.6 | 492.91 | 92.45, 492.87, 291.33, 94.06, 124.84 |
| 9 | `base_cost` | decimal | `NUMERIC(12,2)` | `DecimalType(18,2)` | 0 | 119 | 37.28 | 379.59 | 66.08, 283.21, 170.44, 67.07, 83.82 |
| 10 | `holding_cost_rate` | decimal | `NUMERIC(12,2)` | `DecimalType(18,2)` | 0 | 17 | 0.15 | 0.35 | 0.19, 0.18, 0.2, 0.15, 0.17 |

## `PRODUCT_SUPPLIER.csv` → `product_supplier`

Rows: **306** · encoding `utf-8` · delimiter `','`

| # | Column | Inferred | Postgres | Spark | Nulls | Distinct | Min | Max | Samples / Domain |
|---:|---|---|---|---|---:|---:|---|---|---|
| 1 | `product_supplier_id` 🔑 | integer | `INTEGER` | `IntegerType()` | 0 | 306 | 1 | 306 | 1, 2, 3, 4, 5 |
| 2 | `product_id` | integer | `INTEGER` | `IntegerType()` | 0 | 120 | 1 | 120 | 1, 2, 3, 4, 5 |
| 3 | `supplier_id` | integer | `INTEGER` | `IntegerType()` | 0 | 12 | 1 | 12 | 12, 6, 11, 2, 7 |
| 4 | `is_primary` | boolean | `BOOLEAN` | `BooleanType()` | 0 | 2 | False | True | False, True |
| 5 | `min_order_qty` | integer | `INTEGER` | `IntegerType()` | 0 | 4 | 50 | 500 | 100, 50, 200, 500 |

**FK candidates:**

- `product_id` → `product.product_id` (✅ 0 orphans)
- `supplier_id` → `supplier.supplier_id` (✅ 0 orphans)

## `PURCHASING.csv` → `purchasing`

Rows: **3,159** · encoding `utf-8` · delimiter `','`

| # | Column | Inferred | Postgres | Spark | Nulls | Distinct | Min | Max | Samples / Domain |
|---:|---|---|---|---|---:|---:|---|---|---|
| 1 | `po_line_id` 🔑 | integer | `INTEGER` | `IntegerType()` | 0 | 3159 | 1 | 3159 | 8, 23, 25, 26, 27 |
| 2 | `product_id` | integer | `INTEGER` | `IntegerType()` | 0 | 120 | 1 | 120 | 13, 50, 52, 55, 56 |
| 3 | `supplier_id` | integer | `INTEGER` | `IntegerType()` | 0 | 12 | 1 | 12 | 5, 3, 7, 8, 2 |
| 4 | `route_id` | integer | `INTEGER` | `IntegerType()` | 0 | 28 | 1 | 28 | 12, 7, 16, 17, 8 |
| 5 | `order_date` | date | `DATE` | `DateType()` | 0 | 366 | 2024-12-17 | 2025-12-31 | 2024-12-17, 2025-01-01, 2025-01-02, 2025-01-03, 2025-01-04 |
| 6 | `receipt_date` | date | `DATE` | `DateType()` | 0 | 388 | 2025-01-03 | 2026-01-30 | 2025-01-03, 2025-01-04, 2025-01-05, 2025-01-06, 2025-01-07 |
| 7 | `qty_ordered` | integer | `INTEGER` | `IntegerType()` | 0 | 25 | 50 | 1000 | 1000, 400, 100, 200, 88 |
| 8 | `qty_received` | integer | `INTEGER` | `IntegerType()` | 0 | 117 | 25 | 1000 | 1000, 400, 100, 200, 88 |
| 9 | `unit_cost` | decimal | `NUMERIC(12,2)` | `DecimalType(18,2)` | 0 | 3003 | 34.34 | 722.67 | 89.93, 198.9, 284.19, 88.08, 242.81 |
| 10 | `purch_currency` | string | `VARCHAR(16)` | `StringType()` | 0 | 1 | USD | USD | USD |

**FK candidates:**

- `product_id` → `product.product_id` (✅ 0 orphans)
- `supplier_id` → `supplier.supplier_id` (✅ 0 orphans)
- `route_id` → `supply_route.route_id` (✅ 0 orphans)

## `SALES.csv` → `sales`

Rows: **42,204** · encoding `utf-8` · delimiter `','`

| # | Column | Inferred | Postgres | Spark | Nulls | Distinct | Min | Max | Samples / Domain |
|---:|---|---|---|---|---:|---:|---|---|---|
| 1 | `sales_id` 🔑 | integer | `INTEGER` | `IntegerType()` | 0 | 42204 | 1 | 42204 | 1, 2, 3, 4, 5 |
| 2 | `product_id` | integer | `INTEGER` | `IntegerType()` | 0 | 120 | 1 | 120 | 1, 2, 3, 4, 5 |
| 3 | `customer_id` | integer | `INTEGER` | `IntegerType()` | 0 | 120 | 1 | 120 | 50, 109, 35, 25, 62 |
| 4 | `channel_id` | integer | `INTEGER` | `IntegerType()` | 0 | 4 | 1 | 4 | 2, 4, 1, 3 |
| 5 | `order_date` | date | `DATE` | `DateType()` | 0 | 365 | 2025-01-01 | 2025-12-31 | 2025-01-01, 2025-01-02, 2025-01-03, 2025-01-04, 2025-01-05 |
| 6 | `qty` | integer | `INTEGER` | `IntegerType()` | 0 | 52 | 1 | 72 | 3, 11, 10, 5, 7 |
| 7 | `unit_price` | decimal | `NUMERIC(12,2)` | `DecimalType(18,2)` | 0 | 27035 | 46.45 | 542.15 | 93.51, 507.33, 310.52, 85.4, 129.12 |
| 8 | `discount_rate` | decimal | `NUMERIC(19,10)` | `DecimalType(18,6)` | 0 | 42124 | 0.0000012804107066166638 | 0.4944614472070819 | 0.1124771899173818, 0.0485717032179171, 0.0742154987044095, 0.0754335949922679, 0.160930123570109 |
| 9 | `sale_currency` | string | `VARCHAR(16)` | `StringType()` | 0 | 3 | EUR | USD | EUR, TRY, USD |

**FK candidates:**

- `product_id` → `product.product_id` (✅ 0 orphans)
- `customer_id` → `customer_company.customer_id` (✅ 0 orphans)
- `channel_id` → `sales_channel.channel_id` (✅ 0 orphans)

## `SALES_CHANNEL.csv` → `sales_channel`

Rows: **4** · encoding `utf-8` · delimiter `','`

| # | Column | Inferred | Postgres | Spark | Nulls | Distinct | Min | Max | Samples / Domain |
|---:|---|---|---|---|---:|---:|---|---|---|
| 1 | `channel_id` 🔑 | integer | `INTEGER` | `IntegerType()` | 0 | 4 | 1 | 4 | 1, 2, 3, 4 |
| 2 | `channel_name` 🔑 | string | `VARCHAR(32)` | `StringType()` | 0 | 4 | B2B Express | Wholesale | B2B Express, Online, Retail, Wholesale |
| 3 | `fulfillment_type` 🔑 | string | `VARCHAR(32)` | `StringType()` | 0 | 4 | Bulk | Store-Pickup | Bulk, Priority, Ship-to-Home, Store-Pickup |
| 4 | `ship_mode` | string | `VARCHAR(16)` | `StringType()` | 1 | 3 | Air | Truck | Air, Courier, Truck |
| 5 | `sla_days` 🔑 | integer | `INTEGER` | `IntegerType()` | 0 | 4 | 0 | 7 | 2, 0, 7, 1 |

## `SPECIAL_EVENTS.csv` → `special_events`

Rows: **153** · encoding `utf-8` · delimiter `','`

| # | Column | Inferred | Postgres | Spark | Nulls | Distinct | Min | Max | Samples / Domain |
|---:|---|---|---|---|---:|---:|---|---|---|
| 1 | `event_id` 🔑 | integer | `INTEGER` | `IntegerType()` | 0 | 153 | 1 | 153 | 1, 2, 3, 4, 5 |
| 2 | `date` | date | `DATE` | `DateType()` | 0 | 105 | 2025-01-20 | 2025-12-31 | 2025-01-20, 2025-01-21, 2025-01-22, 2025-01-23, 2025-01-24 |
| 3 | `event_name` | string | `VARCHAR(64)` | `StringType()` | 0 | 20 | Black Friday Week | Thanksgiving/Black Friday | Chinese New Year, Labor Day, Golden Week, Singles Day, Tet Holiday |
| 4 | `event_type` | string | `VARCHAR(64)` | `StringType()` | 0 | 6 | HOLIDAY | REGIONAL_EVENT_BOTTLENECK | HOLIDAY, HOLIDAY_SHUTDOWN, LOGISTICS_RESTRICTION, PROMO, PROMO_LOGISTICS_BOTTLENECK, REGIONAL_EVENT_BOTTLENECK |
| 5 | `city` | string | `VARCHAR(32)` | `StringType()` | 0 | 9 | busan | tokyo | busan, california, ho chi minh, istanbul, milano, munich, ningbo, stuttgart, tokyo |
| 6 | `impact_level` | decimal | `NUMERIC(12,2)` | `DecimalType(18,2)` | 0 | 8 | 0.2 | 0.6 | 0.6, 0.3, 0.55, 0.4, 0.25 |

## `SUPPLIER.csv` → `supplier`

Rows: **12** · encoding `utf-8` · delimiter `','`

| # | Column | Inferred | Postgres | Spark | Nulls | Distinct | Min | Max | Samples / Domain |
|---:|---|---|---|---|---:|---:|---|---|---|
| 1 | `supplier_id` 🔑 | integer | `INTEGER` | `IntegerType()` | 0 | 12 | 1 | 12 | 1, 2, 3, 4, 5 |
| 2 | `supplier_name` 🔑 | string | `VARCHAR(48)` | `StringType()` | 0 | 12 | Supplier 10 | Supplier Y (Slow/Chp) | Supplier 10, Supplier 11, Supplier 12, Supplier 3, Supplier 4, Supplier 5, Supplier 6, Supplier 7, Supplier 8, Supplier 9, Supplier X (Fast/Exp), Supplier Y (Slow/Chp) |
| 3 | `supplier_city` | string | `VARCHAR(32)` | `StringType()` | 0 | 9 | busan | tokyo | busan, california, ho chi minh, istanbul, milano, munich, ningbo, stuttgart, tokyo |
| 4 | `supplier_country` | string | `VARCHAR(32)` | `StringType()` | 0 | 8 | China | Vietnam | China, Germany, Italy, Japan, South Korea, Turkey, USA, Vietnam |
| 5 | `is_active` | boolean | `BOOLEAN` | `BooleanType()` | 0 | 1 | True | True | True |

## `SUPPLY_ROUTE.csv` → `supply_route`

Rows: **28** · encoding `utf-8` · delimiter `','`

| # | Column | Inferred | Postgres | Spark | Nulls | Distinct | Min | Max | Samples / Domain |
|---:|---|---|---|---|---:|---:|---|---|---|
| 1 | `route_id` 🔑 | integer | `INTEGER` | `IntegerType()` | 0 | 28 | 1 | 28 | 1, 2, 3, 4, 5 |
| 2 | `supplier_id` | integer | `INTEGER` | `IntegerType()` | 0 | 12 | 1 | 12 | 1, 2, 3, 4, 5 |
| 3 | `origin_city` | string | `VARCHAR(32)` | `StringType()` | 0 | 9 | busan | tokyo | busan, california, ho chi minh, istanbul, milano, munich, ningbo, stuttgart, tokyo |
| 4 | `destination_city` | string | `VARCHAR(16)` | `StringType()` | 0 | 1 | istanbul | istanbul | istanbul |
| 5 | `transport_mode` | string | `VARCHAR(16)` | `StringType()` | 0 | 4 | air | truck | air, rail, sea, truck |
| 6 | `lead_time_mean_days` | integer | `INTEGER` | `IntegerType()` | 0 | 15 | 1 | 34 | 2, 13, 12, 11, 3 |
| 7 | `lead_time_std_days` | integer | `INTEGER` | `IntegerType()` | 0 | 5 | 1 | 5 | 1, 5, 4, 3, 2 |
| 8 | `shipment_cost` 🔑 | decimal | `NUMERIC(12,2)` | `DecimalType(18,2)` | 0 | 28 | 250.48 | 2952.31 | 1041.08, 487.77, 1078.13, 307.91, 1516.93 |

**FK candidates:**

- `supplier_id` → `supplier.supplier_id` (✅ 0 orphans)

## `WEATHER_CLEAN.csv` → `weather_clean`

Rows: **3,285** · encoding `utf-8` · delimiter `','`

| # | Column | Inferred | Postgres | Spark | Nulls | Distinct | Min | Max | Samples / Domain |
|---:|---|---|---|---|---:|---:|---|---|---|
| 1 | `date` | date | `DATE` | `DateType()` | 0 | 365 | 2025-01-01 | 2025-12-31 | 2025-01-01, 2025-01-02, 2025-01-03, 2025-01-04, 2025-01-05 |
| 2 | `city` | string | `VARCHAR(32)` | `StringType()` | 0 | 9 | busan | tokyo | busan, california, ho chi minh, istanbul, milano, munich, ningbo, stuttgart, tokyo |
| 3 | `temp_c` | decimal | `NUMERIC(12,2)` | `DecimalType(18,2)` | 0 | 512 | -22.0 | 33.3 | 3.7, 5.3, 2.2, 1.9, 4.4 |
| 4 | `precip_mm` | decimal | `NUMERIC(12,2)` | `DecimalType(18,2)` | 0 | 419 | 0.0 | 1160.8 | 0.0, 0.5, 6.9, 21.2, 13.2 |
| 5 | `is_extreme` | boolean | `BOOLEAN` | `BooleanType()` | 0 | 2 | 0 | 1 | 0, 1 |
