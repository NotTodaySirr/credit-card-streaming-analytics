# S1-11 — Power BI Report on Sample Gold CSV

- **Owner:** TV4 (`S1-11`)
- **Input:** `data/sample/sample_gold_merchant_totals.csv` (S1-03, contract `schemas/gold.schema.json`)
- **Output:** `powerbi/S1-11-merchant-gold-report.pbix` + screenshots in `powerbi/evidence/`
- **Next:** `S1-14` switches the same report to HDFS Gold (`/credit_card/gold/merchant_totals.csv`) by changing one parameter.

---

## 1. Gold contract (input columns)

| Column | Power BI type | Notes |
| :--- | :--- | :--- |
| `period_grain` | Text | `day` / `month` / `year` — every visual must be filtered to ONE grain |
| `period_start` | Date | ISO `yyyy-MM-dd` (day = that date, month = 1st of month, year = 1 Jan) |
| `merchant_name` | **Text** | 19-digit hashed IDs, may be negative — never Whole Number (precision loss) |
| `total_amount_vnd` | Whole Number | Can be negative (refunds are preserved in SUM) |
| `transaction_count` | Whole Number | Successful transactions only |

---

## 2. Parameter

Home → Transform data → **Manage Parameters → New**:

| Name | Type | Current value |
| :--- | :--- | :--- |
| `GoldSource` | Text | S1-11: full local path, e.g. `D:\...\credit-card-streaming-analytics\data\sample\sample_gold_merchant_totals.csv` |
| | | S1-14: full WebHDFS **file** URL, `http://localhost:9870/webhdfs/v1/credit_card/gold/merchant_totals.csv?op=OPEN` |

---

## 3. Power Query (query name: `gold_merchant_totals`)

Home → Get data → **Blank query** → Advanced Editor → paste:

```powerquery
let
    Source   = if Text.StartsWith(GoldSource, "http")
               then Table.SelectRows(Hdfs.Files(GoldSource), each [Name] = "merchant_totals.csv"){0}[Content]
               else File.Contents(GoldSource),
    Csv      = Csv.Document(Source, [Delimiter = ",", Columns = 5, Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Csv, [PromoteAllScalars = true]),
    Typed    = Table.TransformColumnTypes(
                   Promoted,
                   {
                       {"period_grain", type text},
                       {"period_start", type date},
                       {"merchant_name", type text},
                       {"total_amount_vnd", Int64.Type},
                       {"transaction_count", Int64.Type}
                   },
                   "en-US")
in
    Typed
```

> **Use this query for the local S1-11 file only.** S1-14 tested the HDFS branch on 2027-01-01. It loads in Desktop when the folder URL includes `/webhdfs/v1`, but Power BI Service refuses to refresh it ("dynamic data source").
>
> For HDFS, set `GoldSource` to the file URL in §2 and replace the whole `Source` step with the line below. The other steps stay the same. This version refreshed in Service through the `odap-gw-laptop` gateway. It needs the `127.0.0.1 namenode datanode` hosts entry.
>
> ```powerquery
>     Source   = Web.Contents(GoldSource),
> ```

---

## 4. Model: calculated column & measures

**Calculated column** (table `gold_merchant_totals` → New column):
```dax
Period =
SWITCH (
    gold_merchant_totals[period_grain],
    "day",   FORMAT ( gold_merchant_totals[period_start], "dd/MM/yyyy" ),
    "month", FORMAT ( gold_merchant_totals[period_start], "MM/yyyy" ),
    "year",  FORMAT ( gold_merchant_totals[period_start], "yyyy" )
)
```
Column tools → **Sort by column → `period_start`**.

**Measures** (New measure; each returns BLANK unless exactly one grain is selected, to prevent triple counting):
```dax
Total VND =
IF ( HASONEVALUE ( gold_merchant_totals[period_grain] ),
     SUM ( gold_merchant_totals[total_amount_vnd] ) )

Transactions =
IF ( HASONEVALUE ( gold_merchant_totals[period_grain] ),
     SUM ( gold_merchant_totals[transaction_count] ) )

Merchants =
IF ( HASONEVALUE ( gold_merchant_totals[period_grain] ),
     DISTINCTCOUNT ( gold_merchant_totals[merchant_name] ) )

Avg VND per Transaction =
DIVIDE ( [Total VND], [Transactions] )

Selected Grain =
SELECTEDVALUE ( gold_merchant_totals[period_grain], "⚠ Select one grain" )
```
Format `Total VND` and `Avg VND per Transaction` as Whole Number with thousands separator (`#,0`).

**Card-only measures** (text output, so the card cannot abbreviate the value to `10M`; do not use them in charts or tables):
```dax
Total VND (card) = FORMAT ( [Total VND], "#,0" )

Avg VND (card) = FORMAT ( [Avg VND per Transaction], "#,0" )
```

> Create each measure separately (New measure → paste one formula → Enter).

---

## 5. Report page layout — "Merchant Totals (VND)"

| Area | Visual | Fields |
| :--- | :--- | :--- |
| Top-left | **Slicer** (single select, Tile style), default `day` | `period_grain` |
| Top-middle | **Slicer** (dropdown) — pick a specific day / month / year | `Period` |
| Top-right | Slicer (dropdown, optional) | `merchant_name` |
| Row 1 | 4 **Cards** | `Total VND (card)`, `Transactions`, `Merchants`, `Avg VND (card)` |
| Row 2 left | **Clustered bar chart** — Total VND by merchant | Y: `merchant_name`, X: `Total VND`, tooltip: `Transactions` |
| Row 2 right | **Clustered column chart** — Total VND over time | X: `Period` (sorted by `period_start`), Y: `Total VND` |
| Row 3 | **Table** — reconciliation | `Period`, `merchant_name`, `Total VND`, `Transactions` (totals row ON) |
| Title | Text box | "Merchant Totals — " + card bound to `Selected Grain` |

`period_grain` slicer → Format → Selection → **Single select ON** (prevents mixing grains).

The `Period` slicer lists only the values of the selected grain. Clear it after switching grain, and leave it cleared when checking the totals in §6.

Before taking screenshots, make sure no bar or column is selected in the charts: a selected bar cross-filters the cards and table.

---

## 6. Verification against hand-calculated totals (`data/sample/README.md` §3)

| Grain | Rows in table | Card `Total VND` | Card `Transactions` | Result |
| :--- | :-: | :-: | :-: | :--- |
| `day` | 7 | 10,084,500 | 8 | ☑ [screenshot](evidence/S1-11-day.png) |
| `month` | 6 | 10,084,500 | 8 | ☑ [screenshot](evidence/S1-11-month.png) |
| `year` | 5 | 10,084,500 | 8 | ☑ [screenshot](evidence/S1-11-year.png) |
| Negative merchant `2027553650310142703` | — | −2,475,000 | 1 | ☑ |
| `merchant_name` shows all digits (e.g. `-727612092139916043`) | — | — | — | ☑ |

Verified 2027-01-01 in Power BI Desktop: every table row matches the expected Gold rows for its grain.
