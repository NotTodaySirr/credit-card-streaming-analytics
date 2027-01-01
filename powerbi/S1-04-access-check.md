# S1-04 — Power BI × HDFS/WebHDFS Access & Permission Check

- **Owner:** TV4 (`S1-04`)
- **Deadline:** 2026-12-17 18:00 (UTC+7)
- **Feeds into:** `S1-11` (Power BI on sample CSV), `S1-14` (Power BI on HDFS Gold), `S1-15` (Airflow refresh task)
- **Test file:** `/credit_card/gold/smoke_test/smoke_test_gold.csv` (uploaded by `infra/hadoop/init-hdfs.sh`)

> Do NOT write passwords, client secrets, or tokens in this file. Record only *which* account/role was used and the result.

---

## 1. Chosen HDFS/WebHDFS access approach

| Option | Power BI connector | URL | Status |
| :--- | :--- | :--- | :--- |
| A (Desktop only) | **Hadoop File (HDFS)** | `http://localhost:9870/webhdfs/v1` + folder `/credit_card/gold/...` | Desktop OK. The parameterised S1-11 query was refused by Service refresh (2027-01-01) |
| B (primary) | **Web** + `Csv.Document` | `http://localhost:9870/webhdfs/v1/credit_card/gold/smoke_test/smoke_test_gold.csv?op=OPEN` | ☑ OK (Desktop + Service refresh via gateway) |

> **Correction from S1-14 (2027-01-01):** this file originally recorded option A as the source of the successful 2026-12-18 refreshes. The gateway log shows source kind `Web` for those runs, which is option B. Use option B for anything that must refresh in Service.

**Prerequisite on the Windows host (Administrator):** add to `C:\Windows\System32\drivers\etc\hosts`:
```text
127.0.0.1 namenode datanode
```
Reason: WebHDFS `op=OPEN` redirects from `namenode:9870` to `datanode:9864`; without this entry the redirect fails (`Could not resolve host: datanode`).

### Power Query (M) snippets

Option A — folder via Hadoop File connector (handles Spark `part-*.csv` output):
```powerquery
let
    HdfsUrl   = "http://localhost:9870/webhdfs/v1",            // without /webhdfs/v1: 404 Not Found
    GoldPath  = "/credit_card/gold/smoke_test",                 // parameter: GoldFolder
    Files     = Hdfs.Files(HdfsUrl & GoldPath),
    CsvFiles  = Table.SelectRows(Files, each Text.EndsWith([Name], ".csv")),
    Content   = CsvFiles{0}[Content],
    Csv       = Csv.Document(Content, [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted  = Table.PromoteHeaders(Csv, [PromoteAllScalars = true])
in
    Promoted
```

Option B — single file via Web connector:
```powerquery
let
    Url      = "http://localhost:9870/webhdfs/v1/credit_card/gold/smoke_test/smoke_test_gold.csv?op=OPEN",
    Csv      = Csv.Document(Web.Contents(Url), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Csv, [PromoteAllScalars = true])
in
    Promoted
```

---

## 2. Accounts & licences (no secrets)

| Item | Value | Notes |
| :--- | :--- | :--- |
| Power BI account type | ☐ School (HCMUS) ☐ Personal work ☐ Trial | |
| Licence | ☐ Free ☐ Pro ☐ Pro trial ☐ PPU | Pro/PPU required to share workspace & use Refresh API |
| Workspace name | | Not "My workspace" (service principal can't access it) |
| Workspace role of TV4 | ☐ Admin ☐ Member ☐ Contributor | |
| Other members added | | |
| Gateway type | ☑ Personal mode ☐ Standard ☐ Not needed | Needed because source is `localhost`. A standard-mode gateway (`odap-gw-laptop`) was registered as a fallback. S1-14 uses it with the Web connection `hdfs-gold-merchant-totals` (2027-01-01) |
| Gateway host machine | TV4 laptop | Must be ON, Docker stack running, gateway running during refresh |
| Entra ID app registration | ☐ Created ☐ Not allowed by tenant ☑ Not attempted | Skipped by decision (school tenant); Refresh API to be tested with user account via `MicrosoftPowerBIMgmt` |
| Service principal enabled for Power BI APIs (tenant admin setting) | ☐ Yes ☐ No ☐ Unknown | |

---

## 3. Verification log

| # | Check | Command / Action | Expected | Result | Time (UTC+7) |
| :- | :--- | :--- | :--- | :--- | :--- |
| 1 | WebHDFS LISTSTATUS from host | `curl.exe -s "http://localhost:9870/webhdfs/v1/credit_card/gold/smoke_test?op=LISTSTATUS"` | JSON lists `smoke_test_gold.csv` | HTTP 200 ✅ | 2026-12-17 |
| 2 | WebHDFS OPEN from host (before hosts edit) | `curl.exe -fsSL "http://localhost:9870/webhdfs/v1/credit_card/gold/smoke_test/smoke_test_gold.csv?op=OPEN"` | CSV content | ❌ `Could not resolve host: datanode` | 2026-12-17 |
| 3 | WebHDFS OPEN from host (after hosts edit) | same as #2 | 6 data rows + header | ✅ CSV returned | 2026-12-17 |
| 4 | Power BI Desktop loads CSV (Option A or B) | Get Data → Hadoop File (HDFS) | 6 rows, 5 columns | ✅ Option A; totals match (Coffee 2.5M, Market 5M) | 2026-12-17 |
| 5 | Publish `.pbix` to workspace | Publish → workspace | Dataset visible in Service | ✅ Semantic model `smoke_test_gold` published | 2026-12-17 |
| 6 | Gateway installed & data source mapped | Dataset settings → Gateway connection | Status "Online", source mapped | ✅ Personal gateway "Running on" TV4 laptop; credentials Anonymous / Organizational | 2026-12-18 |
| 7 | Manual refresh in Service | Dataset → Refresh now | Refresh history: Completed | ✅ 2× On demand Completed (09:22:40–09:22:52, 09:23:52–09:23:55) | 2026-12-18 |
| 8 | Scheduled refresh configurable | Dataset settings → Scheduled refresh | Can set daily time (UTC+7) | ✅ Daily 07:00, (UTC+07:00) Bangkok, Hanoi, Jakarta; failure email to owner (final time to align with TV1 DAG) | 2026-12-18 |
| 9 | Refresh API token | `Connect-PowerBIServiceAccount` (module `MicrosoftPowerBIMgmt`, user account, no app registration) | Signed in | ✅ Signed in to `Public` environment, school tenant | 2026-12-18 09:37 |
| 10 | Refresh API trigger | `Invoke-PowerBIRestMethod -Method Post -Url "groups/{workspaceId}/datasets/{datasetId}/refreshes" -Body '{}'` | HTTP 202 Accepted | ✅ No error (202) | 2026-12-18 09:43 |
| 11 | Refresh API status | `Invoke-PowerBIRestMethod -Method Get -Url "groups/{workspaceId}/datasets/{datasetId}/refreshes?$top=1"` | `status: Completed` | ✅ `refreshType: ViaApi`, `status: Completed` (09:43:37–09:43:46) | 2026-12-18 09:43 |

---

## 4. Blockers / escalation (report to team immediately)

| Blocker / incident | Impact | Resolution / fallback |
| :--- | :--- | :--- |
| Docker Desktop port proxy got stuck after containers restarted (`Empty reply from server` on 9870/9864/8080 from host while NameNode was healthy inside) | Power BI: "HDFS cannot connect to server 'localhost'" | `docker compose --profile hdfs --profile spark up -d --force-recreate` |
| Personal gateway configurator showed "Gateway was not found"; Service showed "Not reachable". Log: service returned 0 personal gateways for the user → configurator re-created the gateway on every sign-in → old relay invalidated (`RelayNotFoundException`) | Service could not reach gateway | Stop opening/re-configuring the configurator; leave gateway running and wait 3–5 min → Service showed "Running on" |
| Personal gateway "Not reachable" again on 2027-01-01, although its process was running | Service refresh failed: "Your data gateway is offline or couldn't be reached" | Map the semantic model to the standard gateway `odap-gw-laptop`. When adding the connection, tick **Skip test connection**, because Service drops `?op=OPEN` from the URL and WebHDFS then returns 400 |
| Docker Desktop not running after machine restart | Credentials test: "Unable to connect to the remote server" (HTTP 400) | Start Docker Desktop + recreate containers; enable "Start Docker Desktop when you sign in" |
| Refresh depends on TV4 laptop being ON with Docker + gateway running | Scheduled/API refresh fails if laptop is off | Keep laptop on during scheduled window / demo; check `docker compose ps` before refresh |

Fallback options if Refresh API is not permitted:
1. Scheduled refresh in Power BI Service set shortly after the Airflow DAG's batch step (Pro: up to 8/day).
2. Airflow `refresh_powerbi_dataset` task logs a "skipped — manual refresh" message; demo uses Power BI Desktop manual refresh.

---

## 5. Conclusion

- **Chosen approach:** Power BI **Web** connector → WebHDFS file URL with `?op=OPEN` (hosts entry `127.0.0.1 namenode datanode` required), refreshed in Service through a gateway on the TV4 laptop. S1-04 used the personal-mode gateway. S1-14 uses the standard gateway `odap-gw-laptop`.
- **Gateway required:** ☑ Yes ☐ No — source is `localhost`; the personal gateway worked on 2026-12-18 (On-demand, Scheduled and API refresh all Completed).
- **Refresh API usable:** ☑ Yes, with a **signed-in user account** (`MicrosoftPowerBIMgmt`). ☐ No service principal (app registration not attempted on school tenant) → Airflow cannot call the API unattended. Recommended for `S1-15`: rely on **Scheduled refresh** timed after the DAG's batch step, and have `refresh_powerbi_dataset` log/verify only; revisit if a service principal becomes available.
- **Operational constraint:** refresh succeeds only while the TV4 laptop is on, Docker Desktop + `odap-*` containers are up, and the gateway used by the semantic model is running.
- **Handed off to:** TV1 (`S1-13` DAG hook), TV4 (`S1-11`, `S1-14`, `S1-15`)
