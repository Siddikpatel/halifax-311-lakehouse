# Halifax 311 Lakehouse

I'm building an end-to-end data pipeline on Databricks using Halifax's public service request data (the potholes, missed garbage pickups, streetlight outages and so on that residents report to the city). The goal is to take the raw export, land it reliably, clean it, check its quality, and turn it into tables that answer real questions. On top of that there's a dashboard, a Genie space for plain-English questions, and soon my own LLM agent.

**Status:** pipeline, scheduled job, dashboard and Genie space are done. Next up is a text-to-SQL agent built in code.

## Why this project

I wanted something that covers the full data engineering workflow on a real dataset instead of a tutorial one: incremental ingestion, data quality rules, deduplication, and modeling for analytics.

## Stack

- **Databricks Free Edition** (serverless compute, Unity Catalog)
- **Lakeflow Declarative Pipelines** for the bronze/silver/gold pipeline
- **SQL** for most transformations, **PySpark** for one dynamic pivot
- **Auto Loader** (`read_files`) for incremental file ingestion
- **Lakeflow Jobs** for scheduling and validation
- **AI/BI Dashboards** and **Genie** for reporting and natural-language questions
- **GitHub** linked to the workspace through a Databricks Git folder

## Data

- Source: Halifax Open Data, *Cityworks Service Requests* (CSV export)
- Size: 465,026 requests (379.*K after 2020)
- Columns include request ID, opened/closed dates, category, description, status, priority, community, council district, department, resolution, lat/long and work order

Free Edition restricts outbound internet, so I download the CSV and upload it to a Unity Catalog volume instead of calling the ArcGIS API from a notebook. I also split the export into monthly files with a small Python script (`split_by_month.py`) and upload them in batches. That way new files "arrive" over time, the way they would from a real source system, and I can test that the pipeline only processes what's new.

## Architecture

```
Monthly CSVs ──► UC Volume (raw_files)
                     │
                     ▼
          bronze_requests            streaming table, Auto Loader, raw strings
                     │
                     ▼
          silver_requests_cleaned    streaming table, typed + cleaned, expectations
                     │
                     ▼
          silver_requests            materialized view, one row per request
                     │
                     ▼
          gold_* views               materialized views for analysis
                     │
           ┌─────────┴─────────┐
           ▼                   ▼
       Dashboard          Genie space

Scheduled job: run pipeline ──► validate_gold notebook
```

Everything lives in `halifax.service_requests`.

## Pipeline

![Pipeline Graph](docs/graph.png)

### Bronze
`bronze_requests` reads new CSVs from the volume with Auto Loader. I keep every column as raw text and add `_ingested_at` and `_source_file`, so every row can be traced back to the file it came from. No cleaning happens here.

### Silver
`silver_requests_cleaned` is where the data gets typed and tidied:

- Dates come in as text like `8/20/2017 6:53:35 PM` (sometimes with a comma after the date), so I strip the comma and parse with `try_to_timestamp(..., 'M/d/yyyy h:mm:ss a')`
- District, priority and lat/long are cast with `try_cast`, so bad values become null instead of failing the run
- Text fields are trimmed and standardized
- `resolution_days` is calculated from the opened and closed dates

Data quality rules (expectations):

| Rule | Action | Result on full load |
| --- | --- | --- |
| `has_id`: request ID isn't null | drop row | 0 failed |
| `has_opened_date`: opened date isn't null | drop row | 0 failed |
| `closed_after_open`: closed date is null or after the opened date | keep, flag | 44 failed |

![Flagged items](docs/silver_rules.png)

All 465,026 rows were written and none were dropped. The 44 requests with a close date before their open date are kept but flagged, and I exclude them from resolution-time stats so negative durations don't skew the averages.

`silver_requests` then dedups on `request_id`, keeping the latest version by `_ingested_at`, so a request that shows up in more than one file is only counted once.

### Gold
Materialized views built on `silver_requests`:

- `gold_requests_by_type_month`: request volume by category and month
- `gold_resolution_by_type`: average and median days to close by category
- `gold_open_requests`: requests still open and how long they've been waiting
- `gold_requests_by_district`: total and unresolved requests by community and district
- `gold_request_types_by_district`: one column per request category, per community and district (written in PySpark, see below)

For the per-category breakdown I wanted categories as columns instead of rows. A SQL `PIVOT` needs the values typed out by hand, so I wrote this one view in Python and used Spark's `.pivot()`, which finds the categories on its own. If the city adds a new category, it gets a column on the next run without code changes. The trade-off is that the table's columns can change between runs, which is why most of gold stays in a "long" format.

## Scheduled job

The pipeline runs as a Databricks job with two tasks:

1. **run_pipeline** refreshes bronze, silver and gold.
2. **validate_gold** is a notebook that runs after the pipeline and fails the job if something looks off. It checks that each table has at least a minimum number of rows, and that `silver_requests` has exactly one row per `request_id`.

I added the validation step because of the date bug below: the pipeline showed all green while silver was actually empty. A row-count check would have turned that run red.

The job runs on a daily schedule. I pause it when I'm not working on the project to save Free Edition compute.

![Job](docs/Pipeline.png)

### Testing the incremental load

I held back the most recent months when I first uploaded the data, then dropped one of them into the volume and ran the job. Only the new file was ingested. Nothing from the earlier files was reprocessed.

![Before](docs/Before.png) ![After](docs/After.png)

The newest month added 5,831 requests, and open requests went up because recent requests are the ones that haven't been closed yet. Before the new month, `silver_requests` had the same 465,026 rows as `silver_requests_cleaned`, so the export had no duplicate request IDs and the dedup step removed nothing. I kept it anyway in case future files overlap.

## Dashboard

An AI/BI dashboard on the gold tables with:

- counters for total requests and requests still open
- requests per month, from 2020 onward
- top request categories
- slowest categories to close (median days)
- requests by community

The gold tables keep the full history back to 2017. The 2020 cutoff is only a filter on the dashboard's dataset, so older data is still there for other uses.

![Dashboard](docs/Dashboard.png)

## Genie space

I also set up a Genie space on the gold tables, so you can ask things like "which district has the most unresolved requests?" in plain English. The table comments I wrote in the pipeline double as context for Genie, so it knows what each table and column means. Genie was a quick way to try natural-language querying. Next I'm building my own agent so I can control the guardrails and measure how accurate it is.

![Genie Agent](docs/Genie%20agent%20chat.png)

## Things I ran into

- **Every row got dropped on the first run.** The date pattern was missing seconds, so every opened date parsed as null and the `has_opened_date` rule threw out all 465K rows. The data quality tab showed it right away. I fixed the pattern and checked it against bronze before rerunning.
- **Fixing the logic didn't fix the table.** Streaming tables keep a checkpoint, so after fixing silver a normal run did nothing, because the rows were already "processed." I had to do a full refresh of silver for it to reread bronze.
- **Excel lied about the dates.** The format I saw when opening the CSV in Excel wasn't the raw text in the file. Checking the values in bronze is what actually showed the format.
- **Blank strings aren't nulls.** `trim()` turns a blank cell into an empty string, which passes an `IS NOT NULL` check. I use `nullif(trim(...), '')` where it matters.
- **Dashboard filters aren't full SQL.** The filter box on a dashboard dataset wants just the condition (`request_month >= '2020-01-01'`), not a `WHERE` clause. Adding `WHERE` gave a syntax error.

## Repo layout

```
halifax-311-lakehouse/
  explore/          exploration notebook
  pipeline/
    transformations/   bronze, silver and gold pipeline files (SQL + one Python file)
  jobs/             validate_gold notebook used by the job
  docs/             Images for README
  scripts/          split_by_month.py to split big input files into chunks
  README.md
```

## How to run it

1. Create a Databricks Free Edition workspace and link this repo as a Git folder.
2. Create the catalog, schema and volume:
   ```sql
   CREATE CATALOG IF NOT EXISTS halifax;
   CREATE SCHEMA IF NOT EXISTS halifax.service_requests;
   CREATE VOLUME IF NOT EXISTS halifax.service_requests.raw_files;
   ```
3. Download *Cityworks Service Requests* as CSV from Halifax Open Data, split it with `split_by_month.py`, and upload the monthly files to the volume.
4. Create an ETL pipeline with default catalog `halifax`, schema `service_requests`, and source code path `pipeline/transformations/`.
5. Run it.
6. Optional: create a job with the pipeline as task 1 and `jobs/validate_gold` as task 2, then add a schedule.

## Next steps

- Text-to-SQL agent with guardrails, MLflow tracing and a small evaluation set