# Fundamentals query table

This reference describes the derived Compustat fundamentals tables built by `pipelines/fundamentals_query.py`. They are Polars/Parquet query tables with annual and quarterly frequency variants. A row is a stock (`barrid`) mapped to a Compustat company (`gvkey`) for a reported fiscal period (`datadate`); it is not a daily point-in-time panel. Values can be null when Compustat did not report a field.

The materializer uses the validated `INDL` / `C` / `D` / `STD` series. Annual and quarterly rows are stored separately. See `pipelines/utils/fundamentals_schema.py` for the canonical field names and Polars types.

## Current development availability

The active development scope currently contains **27,196 annual rows** and
**114,137 quarterly rows**. The resolved quarterly view also has **114,137
rows** and retains the same quarterly source keys. Current development query
tables are available now. The historical-version reconciliation is still
running; current-table availability does not mean the older archive has been
fully reconciled.

The active build uses the Compustat/Barra membership snapshot dated
**2026-08-31**. This is a current-vintage dataset, not a historical-universe or
point-in-time dataset. Mapping and current company/security metadata can
reflect information unavailable at an earlier report date. `rdq` is the
Compustat report date, not an SEC filing/publication timestamp.

Only reviewed SEC fills may populate a null quarterly `oancfy`. The active
development scope has no approved SEC fills: unapproved, unresolved, or
rejected candidates remain null, and original Compustat values are retained.
Do not interpret a null as zero.

Research and production fundamentals have **not** been activated. These
instructions read `development` only. The `sf_quant.data` package does not yet
expose fundamentals; this document does not add or promise such an API.

> **Reader-code dependency:** these `Database` examples use the development
> scope routing and table-root support in the pending `pipelines/utils/tables.py`
> changes in this checkout. That reader code has not been pushed with this
> documentation. Another quant needs that code change in their checkout before
> these examples can access the active development scope. Documentation alone
> does not enable access.

## Compact source layout

The compact Compustat archive stores each report under its fiscal year and
GVKEY:

```text
<compact-root>/<fiscal-year>/gvkey_<GVKEY>/annual.parquet
<compact-root>/<fiscal-year>/gvkey_<GVKEY>/q1.parquet
<compact-root>/<fiscal-year>/gvkey_<GVKEY>/q2.parquet
<compact-root>/<fiscal-year>/gvkey_<GVKEY>/q3.parquet
<compact-root>/<fiscal-year>/gvkey_<GVKEY>/q4.parquet
```

The query tables are derived Parquet tables; use `Database` below rather than
reading archive partitions directly for ordinary research queries.

## Columns shared by both tables

| Column(s) | Polars type | Meaning |
|---|---|---|
| `barrid`, `gvkey` | `String` | Barra security identifier and Compustat company identifier. |
| `datadate`, `rdq` | `Date` | Fiscal period end and report date, respectively. |
| `fyr` | `Int32` | Compustat fiscal year end month. |
| `currency` | `String` | Report currency. |
| `indfmt`, `consol`, `popsrc`, `datafmt` | `String` | Compustat format selectors (materialized as `INDL`, `C`, `D`, `STD`). |
| `mapping_status`, `barra_mapping_status` | `String` | Status of company and Barra mapping. |
| `mapping_date` | `Date` | Date associated with the selected mapping. |
| `compustat_efffrom`, `compustat_effthru` | `Date` | Effective interval for the Compustat mapping. |
| `barra_start_date`, `barra_end_date` | `Date` | Effective interval for the Barra mapping. |
| `mapping_snapshot_id`, `mapping_snapshot_path`, `mapping_provenance`, `mapping_relationships_json` | `String` | Mapping snapshot identity, location, provenance and relationship details. |
| `source_snapshot_id`, `source_report_path`, `source_balance_sheet_path`, `source_income_statement_path`, `source_cash_flow_path`, `source_capital_metrics_path` | `String` | Source snapshot and archived input paths. |
| `source_field_definitions_json` | `String` | Source definitions/metadata for fields. |
| `materialization_id` | `String` | ID of the derived table build. |

Annual additionally has `fyear: Int32`. Quarterly additionally has `fyearq: Int32` and `fqtr: Int32`.

## Financial fields

Financial values are `Float64`. Names follow Compustat mnemonics. The lists below are the exact fields materialized, not every field available in Compustat.

| Topic | Annual columns | Quarterly columns |
|---|---|---|
| Balance sheet and liquidity | `at`, `act`, `che`, `rect`, `invt`, `ppent`, `lct`, `dlc`, `dltt`, `lt`, `seq` | `atq`, `actq`, `cheq`, `rectq`, `invtq`, `ppentq`, `lctq`, `dlcq`, `dlttq`, `ltq`, `seqq` |
| Income statement and earnings | `sale`, `cogs`, `gp`, `xrd`, `xsga`, `oiadp`, `xint`, `txt`, `ni`, `epspx`, `epsfx`, `pi`, `dp` | `saleq`, `cogsq`, `gpq`, `xrdq`, `xsgaq`, `oiadpq`, `xintq`, `txtq`, `niq`, `epspxq`, `epsfxq`, `piq`, `dpq` |
| Cash flow and investment | `oancf`, `ivncf`, `fincf`, `capx`, `dpc`, `chech` | `oancfy`, `ivncfy`, `fincfy`, `capxy`, `dpcy`, `chechy` |
| Dividends and stock repurchases | `cdvc`, `pdvc`, `dltis`, `dltr`, `dlcch`, `prstkc`, `prstkcc`, `prstkpc`, `dvpsp_f`, `dvpsx_f`, `dvc`, `dvp`, `dvt`, `dvpd` | `cdvcy`, `pdvcy`, `dltisy`, `dltry`, `dlcchy`, `prstkcy`, `prstkccy`, `prstkpcy`, `dvpspq`, `dvpsxq`, `dvpq` |
| Shares | `csho`, `cshpri`, `cshfd` | `cshoq`, `cshprq`, `cshfdq` |

### What the financial fields mean

The descriptions below apply to both frequencies. A quarterly name ending in `q` is the quarterly version of the matching annual field where one exists; `y` fields are described separately because they are year-to-date. Values in millions are in the row's `currency`; per-share values are in that currency per share. Share counts are in millions of shares.

| Field | Meaning |
|---|---|
| `at` / `atq` | Total assets at period end. |
| `act` / `actq` | Current assets at period end. |
| `che` / `cheq` | Cash and short-term investments at period end. |
| `rect` / `rectq` | Receivables at period end. |
| `invt` / `invtq` | Inventories at period end. |
| `ppent` / `ppentq` | Net property, plant, and equipment at period end. |
| `lct` / `lctq` | Current liabilities at period end. |
| `dlc` / `dlcq` | Debt in current liabilities at period end. |
| `dltt` / `dlttq` | Long-term debt at period end. |
| `lt` / `ltq` | Total liabilities at period end. |
| `seq` / `seqq` | Stockholders' equity at period end. |
| `sale` / `saleq` | Net sales or turnover during the period. |
| `cogs` / `cogsq` | Cost of goods sold during the period. |
| `gp` / `gpq` | Gross profit during the period. |
| `xrd` / `xrdq` | Research and development expense during the period. |
| `xsga` / `xsgaq` | Selling, general, and administrative expense during the period. |
| `oiadp` / `oiadpq` | Operating income after depreciation during the period. |
| `xint` / `xintq` | Interest and related expense during the period. |
| `txt` / `txtq` | Income taxes during the period. |
| `ni` / `niq` | Net income or loss during the period. |
| `epspx` / `epspxq` | Basic earnings per share, excluding extraordinary items. |
| `epsfx` / `epsfxq` | Diluted earnings per share, excluding extraordinary items. |
| `pi` / `piq` | **Pretax income**: operating and nonoperating income before income tax expense and minority interest, subject to Compustat's item rules. |
| `dp` / `dpq` | Depreciation and amortization during the period. |
| `oancf` | Net cash flow from operating activities for the fiscal year. |
| `oancfy` | Net cash flow from operating activities, fiscal year to date. |
| `ivncf` | Net cash flow from investing activities for the fiscal year. |
| `ivncfy` | Net cash flow from investing activities, fiscal year to date. |
| `fincf` | Net cash flow from financing activities for the fiscal year. |
| `fincfy` | Net cash flow from financing activities, fiscal year to date. |
| `capx` | Capital expenditures for the fiscal year. |
| `capxy` | Capital expenditures, fiscal year to date. |
| `dpc` | Depreciation and amortization from the annual cash-flow statement. |
| `dpcy` | Depreciation and amortization from the cash-flow statement, fiscal year to date. |
| `chech` | Increase or decrease in cash and cash equivalents for the fiscal year. |
| `chechy` | Increase or decrease in cash and cash equivalents, fiscal year to date. |
| `cdvc` | Cash dividends on common stock from the annual cash-flow statement. |
| `cdvcy` | Cash dividends on common stock, fiscal year to date. |
| `pdvc` | Cash dividends on preferred stock from the annual cash-flow statement. |
| `pdvcy` | Cash dividends on preferred stock, fiscal year to date. |
| `dltis` | Long-term debt issuance during the fiscal year. |
| `dltisy` | Long-term debt issuance, fiscal year to date. |
| `dltr` | Long-term debt reduction during the fiscal year. |
| `dltry` | Long-term debt reduction, fiscal year to date. |
| `dlcch` | Net change in current debt; issuance and repayment are not split. |
| `dlcchy` | Net change in current debt, fiscal year to date; issuance and repayment are not split. |
| `prstkc` | Purchases of common and preferred stock, combined source item. |
| `prstkcy` | Purchases of common and preferred stock, fiscal year to date. |
| `prstkcc` | Purchases of common stock from the cash-flow statement. |
| `prstkccy` | Purchases of common stock from the cash-flow statement, fiscal year to date. |
| `prstkpc` | Purchases of preferred stock from the cash-flow statement. |
| `prstkpcy` | Purchases of preferred stock from the cash-flow statement, fiscal year to date. |
| `csho` / `cshoq` | Common shares outstanding at period end; excludes treasury shares. |
| `cshpri` / `cshprq` | Weighted-average common shares used to calculate basic EPS; not period-end shares outstanding. |
| `cshfd` / `cshfdq` | Shares used to calculate diluted EPS, including dilutive potential shares where applicable; not period-end shares outstanding. |
| `dvpsp_f` | Annual dividends per share based on payable date. |
| `dvpsx_f` | Annual dividends per share based on ex-date. |
| `dvpspq` | Quarterly dividends per share based on payable date. |
| `dvpsxq` | Quarterly dividends per share based on ex-date. |
| `dvc` | Common dividends declared during the year, as reported on the stockholders' equity statement. |
| `dvp` | Preferred dividend requirements and dividends paid on noncumulative preferred stock, as reported on the stockholders' equity statement. |
| `dvt` | Compustat total dividends item; distinct from cash dividends paid. |
| `dvpq` | Quarterly preferred dividend item; distinct from cash-flow dividends paid. |
| `dvpd` | Total cash dividends paid for common and preferred stock during the fiscal year. |

For quarterly cash flow/dividend/investing fields ending in `y` (for example `oancfy`, `capxy`, `dltisy`), the source field is year-to-date. The table retains those source values; use care when comparing them to discrete-quarter income statement values.

Monetary statement values are in **millions of the row's `currency`**. EPS
and dividend-per-share fields are in reported currency per share. Share-count
fields are in millions of shares. Balance-sheet values are period-end
amounts; income-statement values are period-duration amounts; quarterly
cash-flow fields ending in `y` are fiscal year-to-date amounts. The tables
retain source nulls: missing, unavailable, or inapplicable values are not
filled with zero. The materialized coverage is the fields listed above for
`INDL/C/D/STD`; it is not every Compustat item or format.

## Resolved quarterly table

`fundamentals_quarterly_resolved_<scope>` is an immutable development view
built from the quarterly Compustat table and explicit SEC review decisions.
It retains every source column and row. The original `oancfy` is never
overwritten; `original_oancfy` copies it and `resolved_oancfy` contains either
that original value or an accepted SEC value for a source-null row. The
`selected_source` value is `compustat`, `sec`, or `unresolved`.

The resolved table keeps the same quarterly logical key as the Compustat
quarterly table. SEC candidate reviews are at company-period level, but mapping
expansion can produce more than one Barra row for a reviewed company-period.
The resolved row count therefore remains tied to the original table and is not
the accepted company-period count.

| Field group | Fields | Meaning |
|---|---|---|
| Resolution | `original_oancfy`, `resolved_oancfy`, `selected_source`, `selection_reason` | Original value, selected value, source choice, and decision reason. |
| SEC definition | `sec_value_raw`, `sec_unit`, `sec_currency`, `sec_taxonomy`, `sec_tag`, `sec_definition` | Raw SEC fact and its reported unit, currency, taxonomy, concept, and definition. |
| SEC period | `sec_period_start`, `sec_period_end`, `sec_period_semantics`, `sec_fiscal_year`, `sec_fiscal_period` | Exact fiscal YTD duration and fiscal labels. SEC cash-flow YTD is converted into Compustat currency millions for `resolved_oancfy`; raw USD remains in `sec_value_raw`. |
| Filing provenance | `sec_accession`, `sec_form`, `sec_filing_time`, `sec_acceptance_time`, `sec_source_url`, `sec_filing_archive_path` | Filing identity, public filing/acceptance times, URL, and archived filing location. |
| Review and mapping provenance | `candidate_evidence_json`, `sec_mapping_provenance`, `sec_mapping_snapshot_path`, `sec_mapping_snapshot_sha256` | Serialized accepted review checks and mapping evidence. |
| Source hashes | `sec_companyfacts_sha256`, `sec_submissions_sha256`, `sec_filing_html_sha256` | SHA-256 values for archived evidence used by the decision. |
| Build provenance | `sec_extraction_id`, `sec_extraction_version`, `policy_version`, `policy_cutoff`, `policy_cutoff_basis` | Input/policy scope and explicit timezone-aware comparison cutoff. |

Null `oancfy` values remain null unless a review passes issuer identity,
consolidation scope, operating-cash-flow definition, exact YTD dates, unit and
sign conversion, filing cutoff, amendment/conflict, and current-null checks.
An unresolved or rejected review does not change the original Compustat
value. Each scope has a manifest with input and yearly Parquet hashes; existing
scope outputs are verified and never overwritten.

## Query with Polars

Read the saved development tables through the project's `Database` helper. `read()` returns a lazy Polars frame; call `collect()` to load it:

```python
from pipelines.utils.enums import DatabaseName
from pipelines.utils.tables import Database

db = Database(DatabaseName.DEVELOPMENT)
annual = db.fundamentals_annual_table.read().collect()
quarterly = db.fundamentals_quarterly_table.read().collect()
```

For `development`, each `Database` instance reads `fundamentals_scope.json` once
and routes annual, quarterly, and resolved fundamentals through that active
scope. Other tables, including assets and Barra tables, keep their existing
database paths. To read the active resolved quarterly table:

```python
import json
from pathlib import Path

active_root = Path(db.fundamentals_quarterly_table._base_path)
resolved_manifest_path = next(active_root.glob("fundamentals_quarterly_resolved_*/manifest.json"))
scope_id = json.loads(resolved_manifest_path.read_text())["scope_id"]
resolved_quarterly = db.fundamentals_quarterly_resolved_table(scope_id).read()
```

`read()` returns a lazy Polars frame. Filter before collecting bounded rows;
the supported identifiers are `barrid`, `gvkey`, and `datadate` (a Polars
`Date`):

```python
from datetime import date
import polars as pl

one_barra_id = quarterly.filter(pl.col("barrid") == "USA06Z1")
one_company = quarterly.filter(pl.col("gvkey") == "178157")
one_report_date = quarterly.filter(pl.col("datadate") == date(2016, 3, 31))

sample = (
    resolved_quarterly
    .filter(
        (pl.col("barrid") == "USA06Z1")
        & (pl.col("gvkey") == "178157")
        & (pl.col("datadate") == date(2016, 3, 31))
    )
    .select("barrid", "gvkey", "datadate", "fyearq", "fqtr", "currency",
            "oancfy", "original_oancfy", "resolved_oancfy", "selected_source")
    .collect()
)
```

`barrid` and `gvkey` are strings; keep leading zeros in GVKEYs. Filters can
return multiple rows when distinct fiscal identities or mappings exist;
retain `fyear` or `fyearq`/`fqtr`, `fyr`, and mapping fields rather than
assuming one row per company/date.

The normal development refresh is submitted with
`sbatch scripts/refresh_development_fundamentals.sh`. It collects and audits
the compact archive layout, builds query tables under the active fundamentals
scope, and writes the resolved table under that same scope. Configure
`FUNDAMENTALS_ACCEPTANCE_CUTOFF` with an explicit timezone-aware cutoff before
submission; WRDS credentials must also be available through the project
environment or `~/.pgpass`.

Example: inspect available columns, then get a stock's annual history:

```python
import polars as pl

print(annual.columns)

history = (
    annual
    .filter(pl.col("barrid") == "YOUR_BARRA_ID")
    .select("barrid", "gvkey", "datadate", "fyear", "currency", "sale", "ni", "at", "oancf")
    .sort("datadate")
)
```

Example: find each stock's **lowest annual net profit margin** in the latest ten years in the saved table. Net profit margin is net income divided by sales. This excludes missing values and nonpositive sales, keeps losses as negative margins, and returns the fiscal year that had the low:

```python
cutoff = annual.select(pl.col("datadate").max()).item().replace(year=annual.select(pl.col("datadate").max()).item().year - 9)

lowest_margin = (
    annual
    .filter(
        (pl.col("datadate") >= cutoff)
        & pl.col("sale").is_not_null()
        & (pl.col("sale") > 0)
        & pl.col("ni").is_not_null()
    )
    .with_columns((pl.col("ni") / pl.col("sale")).alias("net_profit_margin"))
    .sort(["barrid", "net_profit_margin", "datadate"])
    .group_by("barrid", maintain_order=True)
    .first()
    .select("barrid", "gvkey", "datadate", "fyear", "currency", "sale", "ni", "net_profit_margin")
    .sort("net_profit_margin")
)

print(lowest_margin.head(10))  # Ten stocks with the lowest observed margin
```

Example: filter by period and compute a simple ratio:

```python
margin = (
    annual
    .filter(pl.col("datadate") >= pl.date(2020, 1, 1))
    .with_columns((pl.col("ni") / pl.col("sale")).alias("net_margin"))
    .select("barrid", "datadate", "sale", "ni", "net_margin")
)
```

This is an example calculation, not a precomputed table field. It uses the latest date present in the saved data as its anchor, so rerunning it after a refresh moves the window forward. For a selected universe, filter `barrid` to those IDs before sorting. Multiple rows may exist for a stock over time, so retain fiscal labels when grouping. The canonical logical keys are available from `fundamentals_table_keys("annual")` or `fundamentals_table_keys("quarterly")`.

## How the tables link

```mermaid
erDiagram
    ASSETS ||--o{ FUNDAMENTALS_ANNUAL : "barrid; align dates"
    ASSETS ||--o{ FUNDAMENTALS_QUARTERLY : "barrid; align dates"
    FUNDAMENTALS_QUARTERLY ||--|| RESOLVED_QUARTERLY : "same quarterly logical key"
    FUNDAMENTALS_ANNUAL ||--o{ FUNDAMENTALS_QUARTERLY : "barrid + gvkey; compare fiscal periods"

    ASSETS {
        Date date PK
        String barrid PK
        String ticker
        Float64 price
        Float64 market_cap
    }
    FUNDAMENTALS_ANNUAL {
        String barrid FK
        String gvkey
        Date datadate
        Int32 fyear
        Float64 sale
        Float64 ni
    }
    FUNDAMENTALS_QUARTERLY {
        String barrid FK
        String gvkey
        Date datadate
        Int32 fyearq
        Int32 fqtr
        Float64 saleq
        Float64 niq
    }
    RESOLVED_QUARTERLY {
        String barrid
        String gvkey
        Date datadate
        Int32 fyearq
        Float64 original_oancfy
        Float64 resolved_oancfy
    }
```

`assets` is the daily security table, keyed by (`date`, `barrid`); it provides identifiers such as ticker and market data. The fundamentals tables are separate frequency-specific histories. Both carry `barrid` and `gvkey`, but their rows are reported fiscal periods and should not be joined to each other as if they were one-to-one. Match fundamentals to a daily asset row by `barrid` and an explicitly chosen date rule, usually the latest fundamentals `datadate` on or before the asset date. This is a date alignment convenience, not proof the report was public on that date: these tables contain current Compustat data, not point-in-time filing availability.

The annual table's logical key includes `barrid`, `gvkey`, `datadate`, format fields, `fyear`, `fyr`, mapping/snapshot IDs, and `materialization_id`. The quarterly key substitutes `fyearq` and `fqtr` for `fyear`. These keys allow multiple fiscal identities or mappings to be retained; don't assume `barrid` alone uniquely identifies one row.

Each fundamentals row also carries mapping and source provenance. `mapping_snapshot_id` points to the mapping snapshot represented in the build; `source_snapshot_id` and the `source_*_path` columns identify the Compustat report and statement artifacts. They are lineage fields embedded in the query table, not foreign keys to another table in `Database`.

Example: join the latest annual fundamentals on or before one asset snapshot date:

```python
from datetime import date

asset_date = date(2025, 12, 31)
assets = db.assets_table.read(asset_date.year).collect().filter(pl.col("date") == asset_date)

fundamentals_asof = (
    annual
    .filter(pl.col("datadate") <= asset_date)
    .sort(["barrid", "datadate"])
    .group_by("barrid", maintain_order=True)
    .last()
)

stock_snapshot = assets.join(
    fundamentals_asof.select("barrid", "gvkey", "datadate", "fyear", "sale", "ni", "at"),
    on="barrid",
    how="left",
)
```

For production joins, check fiscal identities and mapping multiplicity before collapsing rows; if a `barrid` has more than one `gvkey` or multiple rows for the selected period, resolve that ambiguity explicitly.
