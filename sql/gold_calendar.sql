-- AdventureWorks | Azure Synapse built-in serverless SQL
-- Run in your user database (not master).
-- Prerequisites: gold schema, database master key where required,
-- Gold ADLS container, and authorized read/write access.
-- Create objects only once; skip existing objects when rerunning.

-- 1. Database-scoped credential (for managed identity authentication)
CREATE DATABASE SCOPED CREDENTIAL cred_suraj
WITH IDENTITY = 'Managed Identity';
GO

-- 2. External data sources
-- Original authentication configuration preserved: no explicit credential.
-- If the managed identity is authorized, add CREDENTIAL = cred_suraj
-- to the WITH clause (after LOCATION, separated by a comma).
CREATE EXTERNAL DATA SOURCE source_silver
WITH (
    LOCATION = 'https://advsurajstorageaccount.dfs.core.windows.net/silver/'
);
GO

CREATE EXTERNAL DATA SOURCE source_gold
WITH (
    LOCATION = 'https://advsurajstorageaccount.dfs.core.windows.net/gold/'
);
GO

-- 3. Parquet file format
CREATE EXTERNAL FILE FORMAT format_parquet
WITH (
    FORMAT_TYPE = PARQUET,
    DATA_COMPRESSION = 'org.apache.hadoop.io.compress.SnappyCodec'
);
GO

-- 4. Calendar view over the original Silver Parquet part file
-- For a future pipeline run, consider Calendar/*.parquet instead.
CREATE VIEW gold.calendar
AS
SELECT *
FROM OPENROWSET(
    BULK 'https://advsurajstorageaccount.dfs.core.windows.net/silver/Calendar/part-00000-tid-2516730259442105247-21e36b7f-2b7b-49fd-acfb-ef43164fe5f4-48-1.c000.snappy.parquet',
    FORMAT = 'PARQUET'
) AS myquery;
GO

-- 5. Validate the source view
SELECT *
FROM gold.calendar;
GO

-- 6. Physically write Calendar to the Gold container using CETAS.
-- Target folder must not contain existing data.
CREATE EXTERNAL TABLE gold.ext_calendar
WITH (
    LOCATION = 'Calendar/',
    DATA_SOURCE = source_gold,
    FILE_FORMAT = format_parquet
)
AS
SELECT *
FROM gold.calendar;
GO

-- 7. Verify external table and compare row counts after creation
SELECT *
FROM gold.ext_calendar;

SELECT COUNT(*) AS silver_view_rows
FROM gold.calendar;

SELECT COUNT(*) AS gold_external_table_rows
FROM gold.ext_calendar;
GO
