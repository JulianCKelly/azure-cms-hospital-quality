# CMS hospital quality on Azure

**How do you compare hospital ratings when almost 42% of facilities have no rating?** Keep the hospitals in the population, expose rating coverage, and calculate the average and share of high ratings over rated facilities only.

This portfolio project processes [CMS Hospital General Information](https://data.cms.gov/provider-data/dataset/xubh-q36u) using Azure Data Factory, ADLS Gen2 and Databricks. The offline version runs in Python with five fictional records.

## Run it locally

Use Python 3.10 or newer. No package installation or cloud credentials are needed.

```bash
python demo.py
python -m unittest -v
```

| Sample state or territory | Facilities | Rated | Unrated | Mean stars | Rated 4–5 stars |
|---|---:|---:|---:|---:|---:|
| CA | 2 | 1 | 1 | 4.00 | 100% |
| IL | 2 | 2 | 0 | 4.00 | 50% |
| PR | 1 | 0 | 1 | null | null |

California illustrates the denominator choice. One hospital has four stars and the other is unrated. Dividing by every hospital would report 50% and hide the missing rating. Puerto Rico illustrates a group without a usable denominator.

To try a full CMS CSV, download the dataset linked above and supply its snapshot date. Run the same command twice to exercise the replay guard.

```bash
python demo.py --csv Hospital_General_Information.csv --date 2026-12-17 --db demo.sqlite
```

## Pipeline

```mermaid
flowchart LR
    A[CMS CSV] -->|Stage file| B[ADLS landing]
    B -->|ADF binary copy| C[Dated bronze files]
    C -->|Validate and merge| D[Delta silver]
    D --> E[Gold by state]
    D --> F[Gold by ownership]
```

| Layer | Key and behavior |
|---|---|
| Landing | The CMS request returned HTTP 403 from the Azure environment during development. A downloaded file was staged manually. An automated design would need an approved network route or integration runtime. |
| Bronze | A parameterized binary dataset copies the original bytes to a dated folder. The copy activity retries twice. Preserve the original file for replay. |
| Silver | One latest-known record per facility ID. Keep IDs as strings, trim dimensions, normalize ratings and fail on conflicting records. |
| Gold | Rebuild both summaries from the same silver version. Reconcile facility and rated counts against silver. Each output carries its source version. |

## Original project results

The December 17, 2026 development run produced these counts. The small fixture above has its own expected results. The cloud templates here are **reconstructions from project notes** and have not been re-executed in the original workspace.

| Measure | Recorded value |
|---|---:|
| Facilities in silver | 5,435 |
| Null or duplicate facility IDs | 0 |
| Rated | 3,166 |
| Unrated | 2,269 |
| State and territory groups | 56 |
| Ownership groups | 11 |

The original notebooks used ROW_NUMBER to select the latest load per facility and a Delta MERGE for replay. The reconstruction processes one dated partition at a time and updates a facility only for a newer date. The SQLite demo uses ROW_NUMBER across stored dates.

## Cloud setup

1. Use a development storage account with hierarchical namespace enabled. Create landing and bronze containers. Stage the CSV at `landing/cms/hospital_general_information/Hospital_General_Information.csv`.
2. Configure an ADLS Gen2 linked service named `ls_adls_managed_identity` with the factory managed identity. Scope read access to landing and write access to bronze. Review and validate [the dataset](adf_dataset.json) and [copy pipeline](adf_pipeline.json) in ADF before deploying. These are authoring definitions, not an ARM deployment.
3. Set `load_date` to an ISO date, run the ADF copy and verify byte counts against landing. Reuse a date only for an identical input. The example copy may overwrite a file at the same path.
4. In Databricks, use a dedicated development catalog and schema with permission to create Delta tables and read bronze. Import [the silver notebook](01_bronze_to_silver.py) as Databricks source. Set `bronze_root` to `abfss://bronze@<account>.dfs.core.windows.net`, `load_date` to the same date and `target_schema` to `catalog.schema`.
5. After silver succeeds, run [the gold notebook](02_silver_to_gold.py) with the same target schema. Verify that the two groupings have the same source version and reconcile to silver. Replay silver and compare counts and values. Cloud execution can incur charges.

## Failure cases and limitations

- Files must include Facility ID, State, Hospital Ownership and Hospital overall rating. Unknown values outside the 1–5 scale fail validation. Empty, Not Available and Not Rated become null.
- Identical duplicates collapse. Conflicting records within a date stop the run. The local demo also detects any changed historical snapshot. The Delta example compares incoming values with current silver, so a complete revision history would require an immutable manifest.
- Late files cannot regress a facility. Missing facilities remain in the latest-known population. For a point-in-time census, select a single complete snapshot or implement retirement rules.
- Gold writes commit independently. In production, publish a release pointer only after both validations succeed. Serialize writers and alert on stale snapshots or unexpected coverage changes.
- The [test suite](test_demo.py) exercises SQLite behavior, checks ADF references and parses notebook syntax. It does not run Spark, validate Azure permissions or deploy infrastructure.
