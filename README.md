# AdventureWorks Data Engineering

An Azure data engineering project that ingests AdventureWorks CSV files into Azure Data Lake Storage Gen2 (ADLS Gen2) using a metadata-driven Azure Data Factory (ADF) pipeline, processes data with Azure Databricks / PySpark, and serves curated data through Azure Synapse serverless SQL. The Calendar dataset has reached the logical and physical Gold layers; full dataset validation and analytical modeling remain in progress.

## Project overview

The first phase builds the **Bronze layer** of a data lake. Rather than creating a separate pipeline for each CSV file, the ingestion process reads a JSON configuration, iterates through the dataset entries, and copies each file to its corresponding folder. This approach keeps ingestion logic separate from dataset-specific metadata and makes adding new files straightforward.

| Component | Technology |
| --- | --- |
| Source | GitHub (public raw CSV URLs) |
| Orchestration | Azure Data Factory |
| Configuration | JSON metadata |
| Storage | Azure Data Lake Storage Gen2 |
| Analytics serving | Azure Synapse Analytics (built-in serverless SQL) |
| Processing | Azure Databricks / PySpark |
| Bronze layer | Raw CSV files in ADLS Gen2 |
| Silver layer | Curated Parquet in ADLS Gen2 (Calendar confirmed) |
| Logical Gold layer | SQL views over Silver Parquet (Calendar confirmed) |
| Physical Gold layer | CETAS external tables and ADLS Gen2 output (Calendar demonstrated) |

## Architecture

```mermaid
flowchart LR
    C["git.json<br/>Ingestion metadata"] --> L["Lookupgit<br/>Lookup activity"]
    L --> F["ForEach1<br/>Iterate over entries"]
    F --> P["dynamic copy<br/>Parameterized Copy Data"]
    G["GitHub<br/>AdventureWorks CSV files"] --> P
    P --> B["ADLS Gen2<br/>Bronze · raw CSV"]
    B --> D["Azure Databricks<br/>PySpark transformations"]
    D --> S["ADLS Gen2<br/>Silver · Parquet"]
    S --> Q["Azure Synapse<br/>Built-in serverless SQL"]
    Q --> V["Logical Gold<br/>SQL views · gold.calendar"]
    V --> T["Synapse CETAS<br/>gold.ext_calendar"]
    T --> O["ADLS Gen2<br/>Gold · Calendar output"]
    T -.-> A["Remaining views and<br/>analytical model · planned"]
```

| Layer | Role | Evidence / progress |
| --- | --- | --- |
| Ingestion | Metadata-driven ADF Copy Data pipeline | Successful debug run |
| Bronze | Raw CSV landing | Landing demonstrated; ten-file validation pending |
| Processing | Databricks / PySpark | Storage connectivity confirmed; full transformations not yet validated |
| Silver | Curated Parquet | Calendar output confirmed |
| Serving | Synapse serverless SQL | Direct Calendar Parquet query succeeded |
| Logical Gold | Reusable analytical SQL views | `gold.calendar` query succeeded; remaining views and model pending |
| Physical Gold | CETAS output in ADLS Gen2 | Calendar output visible; row-count parity pending |

Gold now includes a logical SQL view and a physical Calendar output produced by CETAS. The remaining datasets and full row-count validation are pending.

## Phase 1 — Dynamic data ingestion

### 1. Configure the source

The ten source files are available in the [data/](data/) directory of this repository.

Create an HTTP linked service in ADF with the following settings:

- Base URL: `https://raw.githubusercontent.com/`
- Authentication: Anonymous (public repository)
- Dataset: `ds_git_dynamic` (DelimitedText)
- Relative URL: parameterized using the source dataset parameter, populated from each configuration entry.

### 2. Define ingestion metadata

Use a JSON array (for example, `git.json`) containing one object per source file. Each object specifies the source relative URL, target directory, and destination filename.

Example entry:

```json
[
  {
    "p_rel_url": "surajk15x/Adventure-Works-Data-Engineering/main/data/AdventureWorks_Calendar.csv",
    "p_sink_folder": "Calendar",
    "p_file_name": "calendar.csv"
  }
]
```

### 3. Orchestrate the pipeline

Pipeline name: `dynamic pipeline`.

| Activity | Purpose |
| --- | --- |
| `Lookupgit` | Read the JSON configuration. Disable **First row only** to return an array of entries. |
| `ForEach1` | Iterate through the lookup output using `@activity('Lookupgit').output.value`. |
| `dynamic copy` | Execute the parameterized Copy Data activity for each entry, reading from GitHub and writing to ADLS Gen2. |

Pass the following dynamic expressions to the datasets from inside the ForEach activity:

| Dataset | Parameter | Expression |
| --- | --- | --- |
| Source: `ds_git_dynamic` | Relative URL | `@item().p_rel_url` |
| Sink: `ds_sink_dynamic` | Directory | `@item().p_sink_folder` |
| Sink: `ds_sink_dynamic` | Filename | `@item().p_file_name` |

Configure the sink linked service to access ADLS Gen2 and select the `bronze` container. Use a parameterized DelimitedText dataset. If the target directory does not exist yet, skip sink schema import; it can be created during the successful copy operation. Configure CSV headers as appropriate and give the linked service write access to the container.

### 4. Pipeline execution

The following screenshot shows the ADF debug run on **26 December 2026**, with the Lookup and ForEach activities marked successful and the overall pipeline status shown as **Succeeded**. The output lists 12 activity items, consistent with the two orchestration activities and ten configured file copies.

![Azure Data Factory dynamic ingestion pipeline and successful debug run](docs/images/adf-dynamic-pipeline.webp)

## Bronze layer

The Bronze layer stores ingested CSV files in separate, dataset-specific directories. The expected layout based on the ten-file configuration is:

| Source dataset | Expected Bronze destination |
| --- | --- |
| [AdventureWorks_Calendar.csv](data/AdventureWorks_Calendar.csv) | `bronze/Calendar/calendar.csv` |
| [AdventureWorks_Customers.csv](data/AdventureWorks_Customers.csv) | `bronze/Customers/customers.csv` |
| [AdventureWorks_Product_Categories.csv](data/AdventureWorks_Product_Categories.csv) | `bronze/Product_Categories/product_categories.csv` |
| [AdventureWorks_Product_Subcategories.csv](data/AdventureWorks_Product_Subcategories.csv) | `bronze/Product_Subcategories/product_subcategories.csv` |
| [AdventureWorks_Products.csv](data/AdventureWorks_Products.csv) | `bronze/Products/products.csv` |
| [AdventureWorks_Returns.csv](data/AdventureWorks_Returns.csv) | `bronze/Returns/returns.csv` |
| [AdventureWorks_Sales_2015.csv](data/AdventureWorks_Sales_2015.csv) | `bronze/Sales_2015/sales_2015.csv` |
| [AdventureWorks_Sales_2016.csv](data/AdventureWorks_Sales_2016.csv) | `bronze/Sales_2016/sales_2016.csv` |
| [AdventureWorks_Sales_2017.csv](data/AdventureWorks_Sales_2017.csv) | `bronze/Sales_2017/sales_2017.csv` |
| [AdventureWorks_Territories.csv](data/AdventureWorks_Territories.csv) | `bronze/Territories/territories.csv` |

### Storage result

The following Azure portal screenshot shows the dataset directories created in the Bronze container.

![Azure Data Lake Storage Gen2 Bronze container with ingested dataset directories](docs/images/adls-bronze-container.webp)

The storage screenshot shows nine directories at the time of capture; the expected tenth directory, `Territories`, is not visible. Refresh the container and verify the final file and row counts before treating all ten landing paths as independently validated.

## Phase 2 — Azure Databricks workspace setup

Azure Databricks has been provisioned as the planned compute platform for PySpark-based transformations of the Bronze-layer data.

### Workspace deployment

| Setting | Value |
| --- | --- |
| Resource type | Azure Databricks Service |
| Workspace | `abd-advproject` |
| Resource group | `RGazure` |
| Deployment date | 26 December 2026 |
| Initial deployment | In progress in the first screenshot |
| Workspace status | Active (confirmed by the subsequent Azure portal screenshot) |
| Region | East US |
| Workspace type | Hybrid |
| Pricing tier | Premium |
| No public IP | Enabled |

![Azure Databricks workspace deployment in progress in the Azure portal](docs/images/azure-databricks-deployment.webp)

### Workspace activation

The subsequent Azure portal overview confirms that the workspace is **Active** and the **Launch Workspace** button is available. The screenshot below documents the deployed workspace configuration. Account identifiers and the workspace URL are redacted for privacy.

![Active Azure Databricks workspace in East US, with Premium tier and no public IP enabled](docs/images/databricks-workspace-active.webp)

### Workspace access

The Databricks workspace was successfully launched, and the welcome page is accessible. The interface provides access to Workspace, Catalog, Compute, Jobs & Pipelines, and SQL tools for the upcoming data processing phase.

![Azure Databricks workspace welcome page after successful launch](docs/images/databricks-workspace-launch.webp)

### Compute configuration

A single-node interactive compute configuration has been selected for PySpark development and the planned Bronze-to-Silver transformations. The settings below are taken from the Create compute screen.

| Setting | Selected value |
| --- | --- |
| Policy | Unrestricted |
| Databricks Runtime | 18 LTS |
| Apache Spark | 4.1.0 |
| Scala | 2.13 |
| Node type | Standard_D4a_v4 |
| Capacity | 16 GB memory, 4 cores |
| Compute mode | Single node |
| Photon acceleration | Enabled |
| Data access | Unity Catalog |
| Auto-termination | 120 minutes of inactivity |
| Displayed usage estimate | 1.5 DBU/hour (not a total currency cost) |

![Databricks Create compute form with single-node PySpark runtime and Photon enabled](docs/images/databricks-compute-configuration.webp)

The initial configuration is shown before creation. The latest notebook screenshot confirms attachment to the custom compute, successful PySpark imports, and a successful ADLS listing call.

## Phase 3 — Secure Databricks-to-ADLS setup

This phase prepares an application identity and storage authorization for accessing the Bronze layer from Databricks. Authentication and authorization are separate: Microsoft Entra ID establishes the application identity, while Azure storage IAM controls its access to data.

### 1. Microsoft Entra ID app registration

Open **Microsoft Entra ID → App registrations → New registration**.

![Microsoft Entra ID App registrations page](docs/images/entra-app-registrations.webp)

The application is registered as `azure-servicePrinciple` using the single-tenant account option. A redirect URI is not needed for the intended client-credentials flow.

![Single-tenant application registration form](docs/images/entra-service-principal-registration.webp)

### 2. Application credential

Under **Certificates & secrets → Client secrets**, a client secret has been created for the application identity. The client ID, directory (tenant) ID and secret value are relevant to service-principal OAuth authentication. Keep the secret in a secure secret store (for example, Azure Key Vault or a protected Databricks secret scope); never commit it in GitHub, a notebook, or a configuration file. The screenshot masks the credential-related values and account header.

![Client secret created in Entra ID, with secret value and identifier redacted](docs/images/entra-client-secret.webp)

### 3. Storage authorization (Azure RBAC)

Open the storage account's **Access Control (IAM) → Add role assignment** to prepare the data-access permissions for the application or other chosen identity. Grant the least privileges required at the appropriate scope, rather than granting broad administrative access.

![ADLS Gen2 storage account Access Control IAM page](docs/images/adls-access-control.webp)

For a Unity Catalog deployment, the recommended alternative is an Azure Databricks access connector with a managed identity, a storage credential, and an external location. This avoids managing application secrets where possible. See [Microsoft documentation on ADLS Gen2 external locations](https://learn.microsoft.com/azure/databricks/connect/unity-catalog/cloud-storage/external-locations-adls).

The IAM screenshot shows the access-control page, not a completed role assignment. The subsequent notebook successfully lists the Bronze container, demonstrating working storage access; the exact assigned role and scope are not shown.

### 4. Organize Databricks notebooks

A project folder named `myWorkspace` has been created to organize data engineering notebooks. It is currently empty, ready for Bronze data validation and later Silver and Gold transformations.

![Databricks project folder myWorkspace](docs/images/databricks-project-folder.webp)

### 5. Silver-layer notebook and compute selection

A Python notebook named `silver_layer` has been created for the next transformation phase. The compute selector displays the custom 18 LTS compute in Recent resources with a green status indicator, alongside the Serverless option. Serverless was selected at the time of this earlier capture; the subsequent connectivity test screenshot shows the notebook attached to the custom compute.

![Silver layer Python notebook and Databricks compute selector](docs/images/databricks-silver-notebook.webp)

### 6. Successful Databricks-to-ADLS connectivity test

The `silver_layer` notebook is now attached to the custom compute. Its PySpark module imports, storage authentication configuration cell, and `dbutils.fs.ls()` call all show successful execution.

```python
bronze_path = "abfss://bronze@advsurajstorageaccount.dfs.core.windows.net/"
display(dbutils.fs.ls(bronze_path))
```

![Silver-layer notebook with successful PySpark imports and ADLS Bronze container connectivity test](docs/images/databricks-adls-connectivity.webp)

This demonstrates successful access to the Bronze container from Databricks. The authentication configuration is collapsed in the screenshot; no client secret is shown. The exact role assignment, contents of the listing, and independent validation of ten individual destination files and row counts are not established by this screenshot.

The next step is to read the files from Bronze into Spark DataFrames and validate each dataset before performing Silver-layer transformations. For example, the Calendar dataset can be read using:

```python
df_calendar = (
    spark.read.format("csv")
    .option("header", True)
    .option("inferSchema", True)
    .load(bronze_path + "Calendar/calendar.csv")
)

df_calendar.printSchema()
df_calendar.count()
```

This is an example read and validation step; its output has not yet been provided. A subsequent Synapse query confirms that Calendar data exists in the Silver layer as Parquet, but the individual Spark execution results and all-dataset row counts have not yet been documented.

## Phase 4 — Azure Synapse Analytics workspace

Azure Synapse Analytics has been deployed as the planned SQL analytics and serving platform for the curated data. The Azure portal confirms that workspace provisioning succeeded on 26 December 2026.

| Setting | Configuration |
| --- | --- |
| Workspace | `advsynpproj` |
| Resource group | `RGazure` |
| Region | Central India |
| Deployment status | Succeeded |
| Primary ADLS Gen2 filesystem | `defaultfilesystem` |
| Managed virtual network | No |

![Successful Azure Synapse Analytics workspace deployment in Central India; account identifiers and service endpoints redacted](docs/images/synapse-workspace-deployment.webp)

### Deployment troubleshooting: regional provisioning restriction

The initial workspace deployment in East US 2 failed with `SqlServerRegionDoesNotAllowProvisioning`, indicating that the subscription could not provision the SQL server dependency in that region. The existing default storage resources were created successfully during the initial attempt. Retrying the Synapse workspace deployment in Central India resolved the blocking provisioning error, and the new workspace reports **Succeeded**.

### Successful serverless SQL query over Silver-layer Parquet

Synapse Studio has been launched and the built-in serverless SQL endpoint successfully queried a Calendar Parquet part file directly from the ADLS Gen2 Silver container using `OPENROWSET` with `FORMAT = 'PARQUET'`. The results display transformed Calendar columns `Date`, `month`, and `year`, with visible sample dates from 1–5 January 2015. The query completed successfully in **9 seconds**, as reported by Synapse Studio.

![Successful serverless SQL query returning Silver Calendar Parquet data](docs/images/synapse-serverless-calendar-query.webp)

This confirms that the Silver Calendar Parquet file is accessible to the session and can be queried without first loading it into a dedicated SQL table.

## Phase 5 — Gold layer with SQL views and external tables

The first logical Gold-layer object, `gold.calendar`, has been created over the Silver Calendar Parquet data using the built-in Synapse serverless SQL endpoint. The view exposes the Calendar dataset through a reusable SQL object while leaving the underlying data in ADLS Gen2.

### Create the Gold schema and Calendar view

In a user database (for example, `AdventureWorksDB`), create the schema if it does not already exist, and execute the view definition in a separate batch.

```sql
CREATE SCHEMA gold;
```

The implemented view shown in the screenshot targets a specific Parquet part file. The following recommended example uses a wildcard instead so that the view can read matching Parquet files in the Calendar folder without depending on a generated part filename.

```sql
CREATE VIEW gold.calendar AS
SELECT *
FROM OPENROWSET(
    BULK 'https://advsurajstorageaccount.dfs.core.windows.net/silver/Calendar/*.parquet',
    FORMAT = 'PARQUET'
) AS myquery;
```

### Validate the Calendar view

```sql
SELECT * FROM gold.calendar;
```

Synapse Studio reports successful execution in **7 seconds** and displays Calendar records, including dates 1–3 January 2015, with the corresponding month and year values. The screenshot verifies the working schema-qualified view, but does not display the database name or confirm the wildcard variant was executed.

The view itself is a logical serving layer. A subsequent CETAS step materializes the Calendar data in the physical Gold container.

### Materialize the Calendar external table

The provided Synapse SQL uses `CREATE EXTERNAL TABLE AS SELECT` to write the Calendar view to `gold/Calendar/` and register `gold.ext_calendar`. The storage portal screenshot shows a 5.97 KiB non-empty blob in that Gold folder, consistent with the reported output. Full row-count parity and the external table query result remain to be verified.

- [Gold Calendar SQL script](sql/gold_calendar.sql): credential, external data sources, file format, view, CETAS, and validation queries.
- [Silver-layer notebook source](notebooks/silver_layer.py): Databricks-importable Python source.
- [Sanitized DBC notebook archive](notebooks/silver_layer.dbc): cleaned export with credentials and execution metadata removed. Re-import has not been tested.

Before running the notebook, configure the `adventureworks` Databricks secret scope with `client-id`, `client-secret`, and `tenant-id` keys. The duplicate standalone Calendar append is disabled; the remaining append-mode writes can still duplicate data if rerun. The SQL script retains the original part filename and original external data source authentication configuration; it is an example from this run, not a fully idempotent deployment script.

### Next steps

Validate remaining Silver datasets and row counts, publish and test the remaining analytical SQL views or external tables, and develop the fact and dimension model. Full Gold-layer completion and the exact storage access configuration remain unverified.

## Troubleshooting

| Error | Check |
| --- | --- |
| HTTP 404 / `HttpRequestFailedWithClientError` | Confirm the repository is public, filenames match exactly, and the relative URL joins correctly with the HTTP base URL. |
| ADLS `PathNotFound` during schema import | If the sink directory does not yet exist, skip schema import and let the copy activity create the output path. |
| OAuth HTTP 400 / `AADSTS90013` | Check the Entra application ID, tenant ID, secret value and OAuth endpoint configuration. |
| CSV decoding or parsing error | Check the source file encoding, delimiter, quoting and header settings. |
| Synapse `SqlServerRegionDoesNotAllowProvisioning` | East US 2 rejected the workspace SQL dependency. Redeployment in Central India succeeded for this project. |
| Synapse schema not found or permission denied | Select the intended user database, create the schema if missing, and verify permissions before creating its views. |
| Missing Bronze file | Inspect the relevant Copy Data activity output and confirm the resolved sink directory and filename. |

## Project status

- [x] AdventureWorks source datasets added to GitHub
- [x] Configuration-driven dynamic ADF pipeline built
- [x] ADF debug execution succeeded
- [x] Bronze-layer storage landing demonstrated
- [ ] Independently validate all ten destination files and row counts
- [x] Azure Databricks workspace provisioning initiated
- [x] Azure Databricks workspace active
- [x] Databricks workspace successfully launched
- [x] Databricks compute settings selected
- [x] Custom 18 LTS compute created and listed
- [x] Custom compute attached and PySpark imports executed
- [ ] Validate Spark DataFrame reads and transformations
- [x] Entra ID application registration and client secret created
- [x] Storage IAM page opened for role configuration
- [x] Databricks project folder created
- [x] ADLS Bronze container connectivity verified by a successful listing call
- [ ] Independently confirm the exact storage role assignment and scope
- [x] Silver-layer Python notebook created
- [x] Silver Calendar Parquet output confirmed by successful SQL query
- [ ] Complete Silver-layer cleaning and transformation for all datasets
- [x] Azure Synapse workspace deployed successfully in Central India
- [x] Synapse Studio access and built-in serverless SQL query of Silver Calendar verified
- [ ] Verify all remaining Silver datasets and create their reusable SQL objects
- [x] First logical Gold-layer view (gold.calendar) created and queried successfully
- [x] Gold Calendar storage output demonstrated
- [ ] Verify Silver-to-Gold Calendar row-count parity and external table query
- [ ] Complete Gold-layer analytical modeling and validate remaining views

## Repository structure

```text
Adventure-Works-Data-Engineering/
├── data/                    # AdventureWorks source CSV files
├── notebooks/               # Sanitized Databricks source and DBC export
├── sql/                     # Synapse Gold-layer SQL
├── docs/
│   └── images/              # ADF, Bronze, Databricks and Synapse screenshots
└── README.md
```
