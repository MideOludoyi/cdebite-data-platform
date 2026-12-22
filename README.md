# CDEBite data platform

CDEBite needs to explain the margin on each order, the cause of delivery delays and whether a promotion brings customers back. This design brings together six Supabase tables, two partitioned event feeds and four private Google Sheets for Lisbon, Porto, Braga and Coimbra.

**Project status** · The first S3 inventory covers 62 Parquet files totalling 14.20 MB. PostgreSQL connectivity, Parquet schemas and access to the four trackers through the Sheets API still need verification. The architecture below describes the planned deployment.

[Architecture](#proposed-architecture) · [Source inventory](#source-inventory) · [Data quality](#from-a-source-file-to-a-trusted-metric) · [Cost estimate](#frankfurt-cost-model)

## Proposed architecture

[![CDEBite data flow from Supabase, institute S3 and private Google Sheets into the project's S3 lake, Redshift and dbt marts for finance, operations and marketing](docs/cdebite-architecture.jpg)](docs/cdebite-architecture.jpg)

[Full-size colour JPG](docs/cdebite-architecture.jpg) · [Editable Excalidraw source](docs/cdebite-architecture.excalidraw)

**Deployment target.** The project owner’s AWS account in Frankfurt (`eu-central-1`) will host the pipeline, data lake, warehouse, container images and Terraform state. A separate source identity reads the supplied S3 feeds and retrieves the PostgreSQL login.

### Source inventory

| Source | Coverage | Discovery result |
|---|---|---|
| Supabase PostgreSQL | Users, restaurants, orders, order items, payments and couriers | Six expected tables. Access to the credential parameter was verified. |
| S3 app events | User actions and session data | 31 Parquet files, 6,731,213 bytes |
| S3 driver GPS pings | Courier locations and status | 31 Parquet files, 7,471,147 bytes |
| Google Sheets | Courier shifts, promotions, restaurant commissions and support refunds | Four private copies created and headers recorded |

### Source access and ingestion

| Input | How the pipeline reads it | How a repeat run works |
|---|---|---|
| Supabase PostgreSQL | The extractor retrieves the database login from the institute’s SSM parameter at runtime. Python and psycopg stream read-only queries over TLS. | Use an overlapping `updated_at` window and primary key for users, restaurants, orders and payments. Compare snapshots by key and row hash for order items and couriers, whose expected schemas only specify creation times. |
| Institute S3 | Boto3 lists approved Parquet prefixes and reads app events and GPS pings with the institute identity. A separate client writes the original files to project S3. | Track source key and version or checksum. Revisit recent partitions for late files and periodically compare the complete inventory to catch older arrivals. |
| Four private Google Sheets | A viewer service account reads the owner’s copies through the PyAirbyte Google Sheets connector. Preserve original headers and cell values alongside each extract. | Read a snapshot per tracker, record a content hash and skip unchanged snapshots. Verify duplicate headers and dates against the Sheets API before relying on the connector. |

The institute identity is reserved for source reads. Terraform and destination writes use the project identity. Check both account IDs before extraction and restrict Terraform to the project account. Keep credentials, raw customer data and GPS coordinates out of Git, container layers, Terraform state and task logs.

### From a source file to a trusted metric

1. **Land the batch.** Retain source values in private, encrypted S3 Parquet objects. Record the source, extraction time, run ID, object checksum and row count in a batch manifest. A retry reuses the same logical batch ID.
2. **Load the warehouse.** Validate schemas and file counts first. Use a separate load prefix for any necessary Parquet column alignment or nested event payload conversion. Generate a Redshift `COPY` manifest with file lengths from the accepted files and load into staging. The lake and warehouse share a region. [Redshift Parquet loading](https://docs.aws.amazon.com/redshift/latest/dg/copy-usage_notes-copy-from-columnar.html)
3. **Build with dbt Core.** Standardise timestamps, cities, email addresses and money types. Keep payment attempts separate from orders, match commercial terms by effective date and deduplicate events by their source IDs. Calculate business dates in `Europe/Lisbon`.
4. **Validate and publish.** Run `dbt build` against candidate models. Check key uniqueness, relationships, event gaps, row counts and payment totals. Publish passing models and advance the batch checkpoint together. On failure, keep the last successful marts available, retry transient errors and send a sanitised SNS alert. [dbt build behaviour](https://docs.getdbt.com/reference/commands/build)

| Consumer | Grain and decision |
|---|---|
| Finance | One row per order. Aggregate payment attempts, refunds and courier costs separately before joining to orders. Resolve the commission rate effective at the time of the order to avoid double counting. |
| Operations | One row per delivery attempt where the data supports it. Compare preparation and transit intervals by city, cuisine and hour. Flag missing timestamps and cancellations separately. |
| Marketing | One row per session for funnel progression and one per customer and promotion for repeat purchases. Link checkout events to orders when a valid order ID exists. |

### Compute and delivery

- **Airflow on one EC2 host.** Run a Dockerised Airflow LocalExecutor with limited parallelism, a PostgreSQL metadata database on encrypted EBS and a dbt runner. An external EventBridge schedule starts and stops the instance around agreed batch windows. The scheduler is available only while the host runs. A single host trades high availability for a smaller capstone bill. [Airflow LocalExecutor](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/executor/local.html)
- **Airbyte and Spark.** Embed PyAirbyte for the Sheets connector. The full Airbyte platform calls for 8 GB even in low-resource mode. If the connector changes source values, use the Sheets API directly for raw capture. The [S3 inventory](#source-inventory) totals 14.20 MB, so start with Boto3 and PyArrow on the existing runner. Defer Spark until profiling identifies a bottleneck worth benchmarking. [Airbyte requirements](https://docs.airbyte.com/platform/using-airbyte/getting-started/oss-quickstart) · [Sheets connector](https://docs.airbyte.com/integrations/sources/google-sheets)
- **Networking.** Use a project VPC, a private Redshift endpoint and security groups that allow database access from the runner. Give EC2 an automatically assigned public IPv4 address for outbound access to Supabase and Google, with inbound connections blocked. Reach the Airflow UI through Session Manager port forwarding. An S3 gateway endpoint handles same-region traffic without a NAT gateway. [S3 gateway endpoint](https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html) · [Session Manager](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-sessions-start.html)
- **Terraform and GitHub Actions.** Provision the project infrastructure with Terraform, including IAM roles, network, storage, compute, warehouse and alerts. Bootstrap the versioned S3 state bucket separately and enable state locking. CI lints and tests the code and DAGs. CD uses GitHub OIDC to push a commit-tagged Docker image with Python, DAGs and dbt code to private ECR. [Terraform S3 backend](https://developer.hashicorp.com/terraform/language/backend/s3) · [GitHub OIDC](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws)

### Frankfurt cost model

Planning estimates in USD as of 22 December 2026, before credits and tax. The reference demo runs one Linux `t3.large` for six hours and consumes two Redshift processing unit hours, equivalent to 30 billed minutes at four RPUs. A 30-day month is used for storage estimates.

| Cost driver | Assumption | Demo day |
|---|---|---:|
| EC2 and public IPv4 | 6 hours × ($0.096 + $0.005) | $0.606 |
| Redshift Serverless | 2 RPU-hours × $0.451 | $0.902 |
| Encrypted gp3 disk | 40 GB × $0.0952 per GB-month ÷ 30 | $0.127 |
| S3 Standard, warehouse storage and ECR | 10 GB at $0.0245, 5 GB at $0.0256 and 2 GB at $0.10 per GB-month, prorated for one day | $0.019 |
| **Estimated total** | **One demo day** | **$1.65** |

The same run with a full month of retained storage costs about **$5.89**. Running EC2 for one hour and Redshift for 15 minutes at four RPUs every day for 30 days raises that estimate to **$20.94** including storage. An always-on EC2 host and IPv4 address alone cost about **$73.73** over 730 hours. Actual spend also depends on scaling, minimum billing intervals, API calls, logs, snapshots, CPU credits and network traffic.

**Proposed safeguards.** Start Redshift at four base RPUs. Alert at four RPU-hours per day and disable further user queries at eight. The base is a starting capacity, and the usage limits govern Redshift compute only. Each additional 15 billed minutes at four RPUs adds roughly $0.45. Stop the EC2 host after the run and expire unneeded staging files and old images. [Frankfurt capacity](https://aws.amazon.com/about-aws/whats-new/2025/11/amazon-redshift-serverless-4-rpu-minimum-capacity/) · [Billing](https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-billing-on-demand.html) · [Usage limits](https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-workgroup-max-rpu.html)

Regional rate references cover [EC2](https://costfluent.com/tools/instances/aws/t3.large), [IPv4](https://aws.amazon.com/vpc/pricing/), [EBS](https://aws-pricing.com/eu-central-1.html), [Redshift](https://costfluent.com/handbook/aws/redshift-athena-and-glue-pricing), [S3](https://costfluent.com/tools/storage/aws/eu-central-1) and [ECR](https://aws.amazon.com/ecr/pricing/).
