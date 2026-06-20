# pandas-etl-sales

> Pandas — Full ETL Sales Data Pipeline

`Pandas` `ETL` `Data Cleaning` `CSV` `Automation`

---

## Overview

Create a comprehensive ETL pipeline using pandas.

Requirements:
- GENERATE 500 rows of messy raw sales data with these intentional issues:
  * Mixed date formats: 'MM/DD/YYYY', 'DD-MM-YYYY', 'Month DD YYYY', 'YYYY/MM/DD'
  * Prices as strings with '$' prefix on 20% of rows
  * Null values in: price (8%), quantity (6%), region (10%), category (5%)
  * 30 exact duplicate rows
  * Discounts entered as percentage (50) instead of decimal (0.5) on 15% of rows
  * Quantity as float (3.0) instead of int on 20% of rows
  * Negative prices on 3 rows

- EXTRACT: read from raw_sales.csv (generate and sav

## Features

- GENERATE 500 rows of messy raw sales data with these intentional issues:
- Mixed date formats: 'MM/DD/YYYY', 'DD-MM-YYYY', 'Month DD YYYY', 'YYYY/MM/DD'
- Prices as strings with '$' prefix on 20% of rows
- Null values in: price (8%), quantity (6%), region (10%), category (5%)
- 30 exact duplicate rows
- Discounts entered as percentage (50) instead of decimal (0.5) on 15% of rows
- Quantity as float (3.0) instead of int on 20% of rows
- Negative prices on 3 rows
- EXTRACT: read from raw_sales.csv (generate and save it first)
- TRANSFORM:
- Fix all date formats → YYYY-MM-DD
- Clean price strings → float
- Fix discount normalization
- Fill nulls: price/quantity/discount → median, region/category → mode
- Remove duplicates
- Remove negative prices
- Add: revenue = quantity * price * (1 - discount)
- Add: month, quarter, day_of_week columns
- Validate: revenue must be >= 0
- LOAD:

---

## Tech Stack

| Library | Purpose |
|---|---|
| `numpy` | Data processing |
| `pandas` | Data processing |

---

## Quick Start

```bash
git clone https://github.com/makino-p/pandas-etl-sales.git
cd pandas-etl-sales
pip install numpy pandas
python solution.py
```

## Dependencies

```bash
pip install numpy pandas
```

## Key Functions

- `generate_raw_data()`
- `extract_data()`
- `transform_data()`
- `load_data()`
- `print_quality_report()`
- `main()`
- `introduce_nulls()`
- `clean_price()`

## Output Files

| File | Description |
|---|---|
| `.git` | Generated output |
| `raw_sales.csv` | Generated output |
| `sales_by_category.csv` | Generated output |
| `sales_by_month.csv` | Generated output |
| `sales_by_region.csv` | Generated output |
| `sales_clean.csv` | Generated output |

---

## Project Stats

- **Lines of code**: 305
- **Functions**: 8
- **Output files**: 6

---

## Skills Demonstrated

`Pandas` `ETL` `Data Cleaning` `CSV` `Automation`

---

## License

MIT
