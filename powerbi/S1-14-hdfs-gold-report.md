# S1-14 — Power BI Report on HDFS Gold

- **Owner:** TV4 (`S1-14`)
- **Input:** `/credit_card/gold/merchant_totals.csv` on HDFS, read over WebHDFS
- **Output:** `powerbi/S1-14-merchant-gold-report.pbix` + evidence in `powerbi/evidence/`
- **Depends on:** `S1-04` ([access check](S1-04-access-check.md)), `S1-11` ([report build](S1-11-report-build.md)), `S1-12`
- **Next:** `S1-15` triggers this refresh from Airflow

---

## 1. Result

| Done criterion | Status |
| :--- | :--- |
| PBIX reads the real Gold | ☑ Refreshed in Power BI Service on 2027-01-03 |
| Total VND (`SUM`) and transactions (`COUNT`) match the CSV | ☑ Grand totals match at all three grains |
| Totals by merchant match the CSV | ◐ 33 visible table rows match. The remaining rows were not exported |
| Filters match the CSV | ◐ `period_grain` checked. `Period` and `merchant_name` not checked on the real Gold |

---

## 2. Connection

| Item | Value |
| :--- | :--- |
| Connector | `Web.Contents(GoldSource)`, query in [S1-11 §3](S1-11-report-build.md) |
| `GoldSource` | `http://localhost:9870/webhdfs/v1/credit_card/gold/merchant_totals.csv?op=OPEN` |
| Gateway | `odap-gw-laptop` (standard mode) on the TV4 laptop |
| Gateway connection | `hdfs-gold-merchant-totals`: Web, Anonymous, Organizational, Skip test connection |

The test connection is skipped because Power BI tests the URL without `?op=OPEN`, and WebHDFS answers that with HTTP 400.

---

## 3. Gold used for the check

Built on the TV4 laptop on 2027-01-01 with the team's Spark jobs, from the 19,963 records of User 0.

| Item | Value |
| :--- | :--- |
| FX rate | 25,820 VND/USD (`api`) |
| Silver / Quarantine | 19,362 / 601 records |
| Gold rows | `day` 17,299, `month` 6,735, `year` 2,067 |
| Gold total | 40,319,325,833 VND, 19,362 transactions, 542 merchants |
| SHA-256 | `a0288a685936b7db2de9c1b253353016192f5547bee1939d3c3838f88c48301b` |

The Gold file is byte-identical to a separate calculation from the raw CSV.

The records were loaded into Kafka in bulk, without the producer's 1–5 second delay. This run is therefore not evidence for the delay requirement (`S1-05`).

---

## 4. Refresh in Power BI Service

| Time (UTC+7) | Data | Result |
| :--- | :--- | :--- |
| 2027-01-01 20:53 | Test file, 9 transactions | ☑ Completed. [History](evidence/S1-14-refresh-history.png), [report](evidence/S1-14-refresh-test-report.png) |
| 2027-01-01 21:14 | Real Gold, 1.2 MB | ☒ Gateway read HDFS in about 1 second, then stalled sending to the Service for over 30 minutes |
| 2027-01-03 01:00 and 01:06 | Real Gold | ☒ "Gateway is offline". Neither request appears in the gateway log |
| 2027-01-03 01:13 | Real Gold | ☑ Completed. The gateway read HDFS at 01:13:17 and finished sending at 01:13:25 |

The report changed from 11,084,500 VND (test file) to 40,319,325,833 VND (real Gold), so a refresh picks up new data.

---

## 5. Check against Gold

Report pages exported from Power BI Service on 2027-01-03, 01:18–01:20, after the refresh. No `Period` or `merchant_name` filter was selected.

| Grain | Total VND | Transactions | Visible rows matching Gold | Evidence |
| :--- | ---: | ---: | :-: | :--- |
| `day` | 40,319,325,833 | 19,362 | 11 / 11 | [PDF](evidence/S1-14-gold-day.pdf) |
| `month` | 40,319,325,833 | 19,362 | 11 / 11 | [PDF](evidence/S1-14-gold-month.pdf) |
| `year` | 40,319,325,833 | 19,362 | 11 / 11 | [PDF](evidence/S1-14-gold-year.pdf) |

The merchant count (542), the average (2,082,395 VND) and the order of the six merchants visible in the bar chart also match.

The last visible row of each table is partly cut off in the PDF.

### Row-by-row check (not run on Power BI data yet)

Export the bottom table once per grain (⋯ → Export data → Summarized data → .csv), then run from the repository root:

```sh
python tests/check_s114_powerbi.py day.csv month.csv year.csv
```

Values to expect when checking the filters with grain `month` and period `09/2002`:

| `merchant_name` | Total VND | Transactions |
| :--- | ---: | ---: |
| `5817218446178736267` | 18,778,886 | 6 |
| `-727612092139916043` | 22,550,672 | 10 |

---

## 6. Known issues

- **The refresh can stall or report the gateway offline.** The root cause was not found. The 01:13 refresh worked about 10 minutes after the gateway service was restarted. To recover, run `Restart-Service PBIEgwService` as administrator, wait until the gateway shows **Running** in the semantic model settings, then refresh once.
- **The laptop must be awake**, with Docker, HDFS and the gateway running. The gateway lost its connection while the laptop slept on 2027-01-02. This matters for the 06:00 DAG and the 07:00 scheduled refresh.
- **`merchant_name` is a hashed ID**, as in the source data. It must stay Text, because numeric types lose digits.
