# AdventureWorks Data Engineering

An Azure data engineering project that ingests the AdventureWorks CSV dataset from GitHub into Azure Data Lake Storage Gen2 (ADLS Gen2) using a reusable, configuration-driven Azure Data Factory (ADF) pipeline.

## Project overview

The first phase builds the **Bronze layer** of a data lake. Rather than creating a separate pipeline for each CSV file, the ingestion process reads a JSON configuration, iterates through the dataset entries, and copies each file to its corresponding folder. This approach keeps ingestion logic separate from dataset-specific metadata and makes adding new files straightforward.

| Component | Technology |
| --- | --- |
| Source | GitHub (public raw CSV URLs) |
| Orchestration | Azure Data Factory |
| Configuration | JSON metadata |
| Storage | Azure Data Lake Storage Gen2 |
| Processing | Azure Databricks / PySpark |
| Landing layer | Bronze |
| Format | CSV / DelimitedText |

## Architecture

```mermaid
flowchart LR
    C["git.json<br/>Ingestion metadata"] --> L["Lookupgit<br/>Lookup activity"]
    L --> F["ForEach1<br/>Iterate over entries"]
    F --> P["dynamic copy<br/>Parameterized Copy Data"]
    G["GitHub<br/>AdventureWorks CSV files"] --> P
    P --> B["ADLS Gen2<br/>Bronze container"]
```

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

The screenshot shows the configuration form before the Create action; compute creation and a successful Spark execution are not yet confirmed. Next, provision the compute, verify its running state, configure authorized ADLS Gen2 access, and validate the Bronze CSV reads before building the Silver layer.

## Troubleshooting

| Error | Check |
| --- | --- |
| HTTP 404 / `HttpRequestFailedWithClientError` | Confirm the repository is public, filenames match exactly, and the relative URL joins correctly with the HTTP base URL. |
| ADLS `PathNotFound` during schema import | If the sink directory does not yet exist, skip schema import and let the copy activity create the output path. |
| CSV decoding or parsing error | Check the source file encoding, delimiter, quoting and header settings. |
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
- [ ] Create and verify running compute
- [ ] Verify ADLS connectivity
- [ ] Silver-layer cleaning and transformation (planned)
- [ ] Gold-layer analytical modeling (planned)

## Repository structure

```text
Adventure-Works-Data-Engineering/
├── data/                    # AdventureWorks source CSV files
├── docs/
│   └── images/              # ADF, Bronze layer and Databricks screenshots
└── README.md
```
