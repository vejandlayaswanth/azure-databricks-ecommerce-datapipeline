# 🛒 E-Commerce Data Analysis — Azure End-to-End Data Engineering Pipeline

![Azure](https://img.shields.io/badge/Microsoft_Azure-0089D6?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD4?style=for-the-badge&logo=delta&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)

An end-to-end **Azure Data Engineering pipeline** that ingests raw e-commerce data with **Azure Data Factory**, processes it through the **Medallion Architecture (Bronze → Silver → Gold)** using **Azure Databricks + PySpark**, and stores every layer as **Delta Lake** tables in **Azure Data Lake Storage Gen2**.

---

## 📐 Architecture

![Full Architecture](azure-data-pipeline/full_architecture.png)

**Flow:** `E-Com Data (data.world)` → `Azure Data Factory` → `ADLS Gen2 (Landing Zone)` → `Azure Databricks (Bronze → Silver → Gold)` → `Delta Lake on ADLS` → *(Optional: Azure Synapse Analytics + Power BI / Tableau / Looker Studio)*

![Medallion Flow](azure-data-pipeline/architecture.png)

### Pipeline Flow

```mermaid
flowchart LR
    A["🌐 E-Com Data<br/>(data.world)"] --> B["🏭 Azure Data Factory<br/>Copy Pipeline"]
    B --> C["📦 ADLS Gen2<br/>Landing Zone (Parquet)"]
    C --> D["🥉 Bronze<br/>Raw Delta Tables"]
    D --> E["🥈 Silver<br/>Clean · Normalize · Enrich"]
    E --> F["🥇 Gold<br/>ecom_one_big_table"]
    F --> G["📊 Power BI / Synapse<br/>(Optional)"]

    subgraph Databricks["⚡ Azure Databricks + PySpark + Delta Lake"]
        D
        E
        F
    end

    style A fill:#e8eaf6,stroke:#3f51b5,color:#1a237e
    style B fill:#e3f2fd,stroke:#1976d2,color:#0d47a1
    style C fill:#e3f2fd,stroke:#1976d2,color:#0d47a1
    style D fill:#efebe9,stroke:#8d6e63,color:#4e342e
    style E fill:#f5f5f5,stroke:#9e9e9e,color:#424242
    style F fill:#fff8e1,stroke:#ffa000,color:#e65100
    style G fill:#fffde7,stroke:#fbc02d,color:#f57f17
```

| Stage | Service | Purpose |
|---|---|---|
| **Ingest** | Azure Data Factory | Copies source datasets (users, buyers, sellers, countries) from data.world into the ADLS landing zone |
| **Store** | ADLS Gen2 + Delta Lake | Central lakehouse storage for all layers with ACID transactions, schema enforcement & time travel |
| **Process** | Azure Databricks (PySpark) | Medallion transformations — Bronze (raw), Silver (clean/enrich), Gold (business aggregates) |
| **Govern** | Unity Catalog | Catalog & schema management (`bronze` / `silver` / `gold` schemas) |
| **Serve** *(optional)* | Azure Synapse Analytics + Power BI | Downstream analytics & dashboarding |

---

## 🧱 Medallion Architecture

```
Landing Zone (Parquet)          Bronze (Delta)            Silver (Delta)              Gold (Delta)
─────────────────────    →    ───────────────     →     ───────────────      →     ─────────────────
users-data/                    bronze/users              silver/users                gold/
buyers-data/                   bronze/buyers             silver/buyers               ecom_one_big_table
sellers-data/                  bronze/sellers            silver/sellers
countries-data/                bronze/countries          silver/countries
```

### 🥉 Bronze Layer — Raw Ingestion (`bronze-layer.py`)
- Reads raw **Parquet** files from the ADLS Gen2 landing zone (direct `abfss://` access via Service Principal)
- Writes the data **as-is** into Delta tables — no transformations, preserving the raw source of truth
- Datasets: `users`, `buyers`, `sellers`, `countries`

### 🥈 Silver Layer — Clean, Normalize & Enrich (`sliver_layer.py`)

| Dataset | Key Transformations |
|---|---|
| **Users** | Uppercase country codes • language code → full name mapping • gender standardization (M/F → Male/Female) • civility title cleanup with `regexp_replace` • derived `account_age_years` & `account_age_group` (New / Intermediate / Experienced) • composite `user_descriptor` |
| **Buyers** | Type casting (Integer) • `initcap` country normalization • `female_to_male_ratio` • `wishlist_to_purchase_ratio` • `high_engagement` flag |
| **Sellers** | Country & sex normalization • `seller_size_category` (Small / Medium / Large) • null `meansellerpassrate` imputed with the column average |
| **Countries** | Safe numeric casting with `try_cast` (avoids string → BIGINT errors) • `performance_indicator` (products sold / listed ratio) • `activity_level` classification (Highly / Moderately / Low Active) |

### 🥇 Gold Layer — Business Aggregates (`gold_layer.py`)
- Joins all four Silver tables on `country` (full outer join)
- Selects curated, business-friendly columns (`Buyers_Total`, `Sellers_MeanPassRate`, `Countries_ActivityLevel`, …)
- Writes a single analytics-ready **One Big Table**: `gold/ecom_one_big_table`

---

## 🛠️ Tech Stack

- **Azure Data Lake Storage Gen2** — hierarchical namespace storage (landing zone + lakehouse)
- **Azure Data Factory** — ingestion & orchestration
- **Azure Databricks** — Spark compute, notebooks, Unity Catalog
- **Apache Spark (PySpark)** — distributed transformations
- **Delta Lake** — ACID storage format across all layers
- **Service Principal (Microsoft Entra ID)** — secure Databricks ↔ ADLS authentication
- **Python / Pandas** — source file preparation (chunking)

---

## 📂 Repository Structure

```
azure-databricks-ecommerce-datapipeline/
└── azure-data-pipeline/
    ├── data/                     # Source dataset files / chunks
    ├── architecture.png          # Ingest / Process / Store view
    ├── full_architecture.png     # Full architecture incl. Serve layer
    ├── bronze-layer.py           # Raw Parquet → Bronze Delta tables
    ├── sliver_layer.py           # Bronze → Silver (clean, normalize, enrich)
    ├── gold_layer.py             # Silver → Gold (joined one-big-table)
    └── chunk.ipynb               # Splits the users dataset into CSV chunks for ADF ingestion
```

---

## 📊 Dataset

**Source:** [E-commerce users of a French C2C fashion store — data.world](https://data.world/jfreex/e-commerce-users-of-a-french-c2c-fashion-store)

- **users** — ~98K user profiles: social activity, products listed/sold, app usage, seniority, country (24 columns)
- **buyers** — buyer counts & purchase/wishlist behavior aggregated per country
- **sellers** — seller counts, products sold, pass rates per country
- **countries** — country-level activity & top-seller metrics

`chunk.ipynb` splits the large users CSV into 5 chunks so Azure Data Factory can ingest them incrementally into the landing zone.

---

## 🚀 Project Steps

### 1️⃣ Azure Environment Setup
- Created a **Resource Group** and an **ADLS Gen2 storage account** (hierarchical namespace enabled) with a landing-zone container
- Provisioned **Azure Data Factory** and an **Azure Databricks** workspace
- Registered a **Service Principal**, granted it the *Storage Blob Data Contributor* role on the storage account, and configured Databricks to access ADLS securely

### 2️⃣ Ingestion with Azure Data Factory
- Built an ADF **Copy pipeline** that pulls the four e-commerce datasets from the source into the ADLS landing zone as **Parquet**
- Prepared the large users dataset in chunks with `chunk.ipynb` for incremental ingestion

### 3️⃣ Bronze — Raw Delta Ingestion
- Set the Unity Catalog context and `bronze` schema
- Read landing-zone Parquet with Spark and wrote Delta tables to `bronze/` (mode: overwrite)

### 4️⃣ Silver — Cleaning & Enrichment
- Applied per-dataset cleaning, type casting, normalization, null handling, and derived business columns (see the Silver table above)
- Wrote curated Delta tables to `silver/`

### 5️⃣ Gold — Business-Level Table
- Joined all Silver entities on `country` and produced the analytics-ready `ecom_one_big_table` in `gold/`

### 6️⃣ Automation
- Chained the Bronze → Silver → Gold notebooks as a **Databricks Job**, orchestrated from **Azure Data Factory** via a Databricks linked service on a schedule / file-arrival trigger

### 7️⃣ Resource Teardown
- Deleted/stopped the Databricks workspace, ADF pipelines, and storage, and removed the Service Principal to avoid ongoing costs

---

## ▶️ How to Run

1. **Provision Azure resources** — ADLS Gen2 (+ landing-zone container), Data Factory, Databricks workspace, Service Principal with storage access
2. **Configure ADLS access in Databricks** (Unity Catalog external location or Spark OAuth configs with the Service Principal)
3. **Run the ADF pipeline** to land the raw Parquet datasets in the landing zone
4. **Execute the notebooks in order** on a Databricks cluster:
   ```
   bronze-layer.py  →  sliver_layer.py  →  gold_layer.py
   ```
5. **Query the Gold table:**
   ```python
   df = spark.read.format("delta").load(f"{path}/gold/ecom_one_big_table")
   display(df)
   ```

> 🔑 Update the storage account / container in the `abfss://` path and the catalog name to match your own Azure environment.

---

## 💡 Key Learnings

- Implementing the **Medallion Architecture** and why each layer exists (raw fidelity → trusted data → business consumption)
- **Delta Lake** benefits over plain Parquet: ACID writes, schema enforcement, and time travel
- Secure ADLS access from Databricks using a **Service Principal** instead of account keys
- Defensive casting with **`try_cast`** to survive dirty string columns (e.g., `'11.0'` → BIGINT failures)
- Null imputation (mean fill for seller pass rates) and ratio metrics with divide-by-zero protection (`+ 1` denominators)
- Orchestrating Databricks notebooks from **Azure Data Factory** for a fully automated pipeline

---

## 🔮 Future Improvements

- Incremental ingestion with **Auto Loader** / `MERGE INTO` instead of full overwrites
- Data quality checks with **Delta Live Tables expectations** or Great Expectations
- A proper **star schema** in the Gold layer instead of a one-big-table
- Serving the Gold layer through **Azure Synapse** with a **Power BI** dashboard
- CI/CD for notebooks with **Databricks Asset Bundles** + GitHub Actions

---

## 📬 Contact

**Yaswanth Vejandla** — [GitHub](https://github.com/vejandlayaswanth)

⭐ **If you found this project helpful, please give it a star!**
