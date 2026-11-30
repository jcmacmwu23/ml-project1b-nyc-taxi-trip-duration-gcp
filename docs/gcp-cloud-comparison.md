# AWS, Azure, and Google Cloud architecture

| AWS | Azure | Google Cloud | Design implication |
|---|---|---|---|
| S3 | Blob Storage / ADLS Gen2 | Cloud Storage | Cloud Storage uses bucket names and object generations. Use generation preconditions for create-only state and colocate the bucket with BigQuery. |
| Redshift | Synapse SQL or Fabric Warehouse | BigQuery | BigQuery's on-demand model charges by processed data; slots offer capacity pricing. The lab uses bounded on-demand queries and no warehouse cluster. |
| Glue Spark / EMR | Azure Databricks / Synapse Spark | Managed Service for Apache Spark, including Dataproc | Select serverless Spark for short jobs or managed clusters for persistent runtime and control. Use Spark tooling for PySpark parity. |
| Glue ETL | Data Factory / Azure Databricks | Dataflow or managed Spark | Use Dataflow for Apache Beam batch or event-time streaming. Use Spark for Spark libraries and transformations. Data Factory can orchestrate multiple engines. |
| Lambda | Azure Functions | Cloud Run functions | Event-triggered functions handle small steps. Container jobs suit longer, dependency-heavy scoring workloads. |
| ECS / Fargate | Azure Container Apps and Jobs | Cloud Run services and jobs | Cloud Run manages instance or task scaling and container runtime. ECS supplies broader orchestration and networking controls. |
| SNS / SQS | Event Grid / Service Bus | Pub/Sub | Pub/Sub topics and subscriptions cover fan-out and independent delivery. Confirm ordering, acknowledgments, and retry contracts when porting. |
| Step Functions | Logic Apps / Data Factory pipelines | Workflows | Workflows chains API calls and services with retries. Airflow is a fit when data intervals and backfill operations drive the design. |
| MWAA | Airflow hosting or Azure workflow orchestration | Managed Service for Apache Airflow (Cloud Composer) | A managed Airflow environment operates infrastructure and scheduling. DAG authors retain responsibility for idempotency, worker dependencies, IAM, and run recovery. |
| SageMaker | Azure Machine Learning | Vertex AI | Vertex AI provides managed training, registry, and batch prediction. The lab uses its existing MLflow version and local compute. |
| Bedrock | Microsoft Foundry | Vertex AI generative AI services | Compare model availability, throughput, safety controls, and regional data policies per offering. |
| IAM and STS | Entra ID, Azure RBAC, managed identities | Cloud IAM and service account impersonation | A project owns resources. Roles can be granted on a project or individual resources. An authorized principal can impersonate a service account with short-lived credentials. |
| KMS | Key Vault / Managed HSM | Cloud KMS | Customer-managed keys introduce key-region constraints, separate key administration, and service-agent permissions. |
| CloudWatch | Azure Monitor | Cloud Monitoring and Cloud Logging | Use Monitoring for metrics and alert policies. Use Logging for audit events and centralized logs. Use BigQuery job metadata for bytes and slot use. |

## Production evolution

For a cloud-hosted batch scorer, put pinned Python dependencies in an Artifact Registry image and run it as a Cloud Run Job with an attached runtime identity. Keep the model and any handoff artifacts in durable storage. Add Vertex AI Model Registry and batch prediction when centralized model lifecycle and managed scoring justify the change. Scale PySpark workloads with serverless Spark, or use Dataflow for Beam streaming and batch pipelines.

To migrate Airflow, deploy the DAG to Managed Service for Apache Airflow, pin a compatible Google provider, and use the environment identity and service account impersonation. Point tasks to Cloud Storage or an external scoring job so workers can retry across machines. Configure variables and connections per environment, remove the local Python path dependency, and adapt the data interval contract before enabling scheduled runs.

Use Knowledge Catalog, formerly Dataplex Universal Catalog, for discovery and governance. Add CI checks for Terraform, SQL parity, DAG imports, and scoring. Isolate development, test, and production in separate projects with independent runtime identities, state backends, quotas, and monitored deployments.

[Google Cloud product names and release notes](https://docs.cloud.google.com/knowledge-catalog/docs/release-notes) · [BigQuery audit and job telemetry](https://docs.cloud.google.com/bigquery/docs/introduction-audit-workloads)
