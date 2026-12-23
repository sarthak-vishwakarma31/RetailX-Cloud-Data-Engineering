# RetailX – Data Dictionary

## 1. Sales Dataset

| Column | Description |
|---|---|
| transaction_id | Unique sales transaction identifier |
| transaction_ts | Date and time of transaction |
| customer_id | Customer identifier |
| product_id | Product identifier |
| store_id | Store identifier |
| quantity | Number of units sold |
| unit_price | Price per unit |
| discount | Discount applied |
| channel | Sales channel |
| payment_method | Payment method |

## 2. Customers Dataset

| Column | Description |
|---|---|
| customer_id | Unique customer identifier |
| customer_name | Customer name |
| email | Customer email |
| phone | Customer phone number |
| city | Customer city |

## 3. Products Dataset

| Column | Description |
|---|---|
| product_id | Product identifier |
| product_name | Product name |
| category | Product category |
| price | Product price |
| supplier_id | Supplier identifier |

## 4. Stores Dataset

| Column | Description |
|---|---|
| store_id | Unique store identifier |
| store_name | Store name |
| city | Store location |
| manager | Store manager |

## 5. Product Updates Dataset

Contains updated product information used to maintain product history through SCD Type 2.

## 6. Suppliers Dataset

Contains supplier information and supplier identifiers.

## 7. Inventory Movements Dataset

Contains inventory movement records, including product, store, movement type and quantity changes.

## 8. Customer Activity Dataset

Contains customer activity events in JSON Lines format.

## 9. Warehouse Tables

| Table | Purpose |
|---|---|
| fact_sales_final | Central sales transaction fact table |
| dim_date | Date attributes |
| dim_customer | Customer attributes |
| dim_product | Current and historical product attributes |
| dim_store | Store attributes |
| dim_channel | Sales channel attributes |
| dim_payment | Payment method attributes |

Note: Confirm source column names and data types against the actual Glue Data Catalog schemas before final submission.