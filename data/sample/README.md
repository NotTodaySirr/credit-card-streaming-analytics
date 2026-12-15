# S1-03 — Sample Datasets & Hand-Calculated Reconciliation Cases

- **Owner:** TV3 (`S1-03`, supported by TV4)
- **Contract Basis:** Aligned with `S1-02` (`schemas/silver.schema.json`, `schemas/gold.schema.json`, `schemas/acceptance_cases.json`)
- **Fixed Test FX Rate:** `25,000 VND/USD` (for sample verification only; production uses Vietcombank daily FX from `S1-07`)

---

## 1. Files in `data/sample/`

| File | Schema / Purpose | Consumers |
| :--- | :--- | :--- |
| `sample_pos_transactions.csv` | 13 raw POS CSV rows (exact 15 HD10 columns): 8 valid + 2 `FRAUD` + 1 `POS_ERROR` + 2 `INVALID_RECORD` | TV1 (`S1-05` producer test), TV2 (`S1-08`/`S1-09` streaming test) |
| `sample_silver.csv` | 8 valid Silver transactions matching `silver.schema.json` at `25,000 VND/USD` | TV3 (`S1-10` Spark Batch unit/local & HDFS sample runs) |
| `sample_quarantine_expected.csv` | 7 excluded/quarantined cases (5 from CSV + 2 Kafka JSON-level cases from `S1-02`) | TV2 & TV3 (exclusion verification & reconciliation) |
| `sample_gold_merchant_totals.csv` | 18 expected Gold rows (`day`: 7, `month`: 6, `year`: 5), UTF-8 CSV with header matching `gold.schema.json` | TV4 (`S1-11` Power BI Desktop report), TV3 (`S1-10` automated assertions) |

> To materialize `sample_silver.csv` as typed Silver Parquet (`decimal(28,0)`) for Spark Batch testing, run `spark/batch/generate_sample_silver_parquet.py`.

---

## 2. Hand-Calculated Conversion & Exclusion Summary

### Valid Transactions (8 Silver Rows)

| # | Case ID | Card | Date (`dd/MM/yyyy`) | Time (`HH:mm:ss`) | Merchant Name | Merchant City | Raw USD | Amount VND (`@25,000`) |
| :-: | :--- | :---: | :---: | :---: | :--- | :--- | ---: | ---: |
| 1 | `success_csv_first_row` | `0` | `01/09/2002` | `06:21:00` | `3527213246127876953` | La Verne | `$134.09` | `3,352,250` |
| 2 | `success_csv_second_row` | `0` | `01/09/2002` | `06:42:00` | `-727612092139916043` | Monterey Park | `$38.48` | `962,000` |
| 3 | `success_synthetic_same_merchant_day` | `0` | `01/09/2002` | `06:45:07` | `-727612092139916043` | Monterey Park | `1.00` | `25,000` |
| 4 | `success_csv_next_day` | `0` | `02/09/2002` | `06:22:00` | `-727612092139916043` | Monterey Park | `$120.34` | `3,008,500` |
| 5 | `success_csv_next_month` | `0` | `01/10/2002` | `06:56:00` | `-727612092139916043` | Monterey Park | `$30.90` | `772,500` |
| 6 | `success_csv_next_year` | `0` | `03/01/2003` | `05:32:00` | `-727612092139916043` | Monterey Park | `$123.66` | `3,091,500` |
| 7 | `success_csv_online_blank_state_zip` | `0` | `05/09/2002` | `20:41:00` | `-9092677072201095172` | ONLINE | `$53.91` | `1,347,750` |
| 8 | `success_csv_negative_amount` | `0` | `11/09/2002` | `13:17:00` | `2027553650310142703` | Mira Loma | `$-99.00` | `-2,475,000` |
| | **Total Valid** | | | | **4 distinct merchants** | | **`$403.38`** | **`10,084,500`** |

### Excluded / Quarantine Cases (7 Cases — Must NOT Enter Silver or Gold)

- `FRAUD`: **2** (`fraud_csv`, `fraud_synthetic_takes_priority_over_pos_error`)
- `POS_ERROR`: **1** (`pos_error_csv_multiple_reasons`)
- `INVALID_RECORD`: **3** (`invalid_synthetic_calendar_date`, `invalid_synthetic_amount`, `invalid_synthetic_missing_keys`)
- `MALFORMED_JSON`: **1** (`invalid_synthetic_json_syntax`)

---

## 3. Expected Gold Totals (`SUM` & `COUNT` by Grain)

Every grain (`day`, `month`, `year`) must independently reconcile to **`SUM(total_amount_vnd) = 10,084,500`** and **`SUM(transaction_count) = 8`**.

### Day Grain (7 rows)
| `period_start` | `merchant_name` | `total_amount_vnd` | `transaction_count` | Calculation |
| :---: | :--- | ---: | ---: | :--- |
| `2002-09-01` | `-727612092139916043` | `987,000` | `2` | `962,000 + 25,000` |
| `2002-09-01` | `3527213246127876953` | `3,352,250` | `1` | `3,352,250` |
| `2002-09-02` | `-727612092139916043` | `3,008,500` | `1` | `3,008,500` |
| `2002-09-05` | `-9092677072201095172` | `1,347,750` | `1` | `1,347,750` |
| `2002-09-11` | `2027553650310142703` | `-2,475,000` | `1` | `-2,475,000` (negative preserved) |
| `2002-10-01` | `-727612092139916043` | `772,500` | `1` | `772,500` |
| `2003-01-03` | `-727612092139916043` | `3,091,500` | `1` | `3,091,500` |
| **Total (`day`)** | | **`10,084,500`** | **`8`** | |

### Month Grain (6 rows)
| `period_start` | `merchant_name` | `total_amount_vnd` | `transaction_count` | Calculation |
| :---: | :--- | ---: | ---: | :--- |
| `2002-09-01` | `-727612092139916043` | `3,995,500` | `3` | `987,000 + 3,008,500` |
| `2002-09-01` | `-9092677072201095172` | `1,347,750` | `1` | `1,347,750` |
| `2002-09-01` | `2027553650310142703` | `-2,475,000` | `1` | `-2,475,000` |
| `2002-09-01` | `3527213246127876953` | `3,352,250` | `1` | `3,352,250` |
| `2002-10-01` | `-727612092139916043` | `772,500` | `1` | `772,500` |
| `2003-01-01` | `-727612092139916043` | `3,091,500` | `1` | `3,091,500` |
| **Total (`month`)** | | **`10,084,500`** | **`8`** | |

### Year Grain (5 rows)
| `period_start` | `merchant_name` | `total_amount_vnd` | `transaction_count` | Calculation |
| :---: | :--- | ---: | ---: | :--- |
| `2002-01-01` | `-727612092139916043` | `4,768,000` | `4` | `3,995,500 + 772,500` |
| `2002-01-01` | `-9092677072201095172` | `1,347,750` | `1` | `1,347,750` |
| `2002-01-01` | `2027553650310142703` | `-2,475,000` | `1` | `-2,475,000` |
| `2002-01-01` | `3527213246127876953` | `3,352,250` | `1` | `3,352,250` |
| `2003-01-01` | `-727612092139916043` | `3,091,500` | `1` | `3,091,500` |
| **Total (`year`)** | | **`10,084,500`** | **`8`** | |

---

## 4. Power BI Notes for TV4 (`S1-11` & `S1-14`)

1. Load `merchant_name` explicitly as **Text** (not Whole Number) so 19-digit and negative IDs such as `-727612092139916043` do not lose precision.
2. Load `period_start` as **Date** (`yyyy-MM-dd`), `total_amount_vnd` as **Whole Number / Fixed Decimal**, and `transaction_count` as **Whole Number**.
3. Always filter visuals by a single `period_grain` (`day`, `month`, or `year`) to avoid triple-counting across grains.
4. Parameterize the CSV path in Power Query so switching from `data/sample/sample_gold_merchant_totals.csv` (`S1-11`) to WebHDFS `http://localhost:9870/webhdfs/v1/credit_card/gold/merchant_totals.csv?op=OPEN` (`S1-14`) requires only changing the parameter.
