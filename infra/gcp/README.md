# NYC Taxi GCP lab infrastructure

This Terraform stack targets an existing, billing-enabled lab project. It manages one regional Standard Cloud Storage bucket, two on-demand BigQuery datasets, one runtime identity, resource-level IAM grants, and service enablement. The default location for the bucket and both datasets is `us-central1`.

The operator's local Application Default Credentials provision the stack. The pipeline impersonates the runtime identity for short-lived credentials. The operator can mint tokens only for that account. The runtime can submit BigQuery jobs in the lab project, manage tables in the two lab datasets, and create and read objects in the raw bucket. It cannot replace or delete raw objects with its assigned roles.

An AWS account configured in the Terraform provider and a GCP project both supply provisioning context. On GCP, the Cloud Billing account is linked separately, and Service Usage enables APIs per project. The Google provider uses ADC. The analogous AWS CLI and SDK setup commonly uses profiles or the SDK credential chain with STS.

## Provision

Create or select a dedicated project with billing enabled. Use `gcloud auth login` to sign in to the CLI, select the project with `gcloud config set project`, and use `gcloud auth application-default login` to set up Terraform's user credentials. When using a custom gcloud configuration directory, set the credentials file explicitly for Terraform. Keep that file outside the repository.

~~~bash
export TF_VAR_project_id="$(gcloud config get-value project)"
export TF_VAR_operator_email="$(gcloud config get-value account)"
export GOOGLE_APPLICATION_CREDENTIALS="${CLOUDSDK_CONFIG:-$HOME/.config/gcloud}/application_default_credentials.json"
gcloud auth application-default print-access-token >/dev/null

terraform -chdir=infra/gcp init
terraform -chdir=infra/gcp fmt -check
terraform -chdir=infra/gcp validate
terraform -chdir=infra/gcp plan -out=lab.tfplan
terraform -chdir=infra/gcp apply lab.tfplan
terraform -chdir=infra/gcp output
~~~

Terraform stores local state in this directory and locks it during operations on this machine. Preserve the state through teardown. The provider lock file belongs in version control. The state, plans, credentials, and machine-specific variable files belong outside version control. For team use, pre-provision a separate secured GCS backend with state locking and Object Versioning. The backend bucket has its own lifecycle.

The raw bucket deletes objects by lifecycle after 14 days and has soft delete disabled for this reproducible lab data. BigQuery tables inherit a 14-day expiration. The pipeline should also set `maximum_bytes_billed` for each query. Budget alerts track costs independently of Terraform and do not cap usage.

## Teardown

Stop pipeline runs and save the execution evidence. Read the exact cloud resource names from Terraform state.

~~~bash
PROJECT_ID=$(terraform -chdir=infra/gcp output -raw project_id)
REGION=$(terraform -chdir=infra/gcp output -raw region)
RAW_BUCKET=$(terraform -chdir=infra/gcp output -raw raw_bucket)
RUNTIME=$(terraform -chdir=infra/gcp output -raw runtime_service_account)

gcloud storage ls "gs://$RAW_BUCKET/raw/"
for dataset in taxi_staging taxi_predictions; do
  bq --location="$REGION" ls "$PROJECT_ID:$dataset"
done
~~~

Confirm the names in the output belong to this lab. Set `BATCH_ID` from a saved execution summary and repeat for every published batch still present. If a run stopped partway, delete the objects and tables that were actually created. The raw bucket and datasets must be empty before the destroy operation.

~~~bash
gcloud storage rm "gs://$RAW_BUCKET/raw/$BATCH_ID.jsonl"
for table in "taxi_staging.raw_$BATCH_ID" "taxi_staging.features_$BATCH_ID" \
             "taxi_predictions.predictions_$BATCH_ID" "taxi_predictions.batch_$BATCH_ID"; do
  bq --location="$REGION" rm -t "$PROJECT_ID:$table"
done

terraform -chdir=infra/gcp plan -destroy -out=destroy.tfplan
terraform -chdir=infra/gcp show destroy.tfplan
terraform -chdir=infra/gcp apply destroy.tfplan
~~~

Check that state and lab resource listings are empty. Inspect the IAM policy if the runtime account still appears in a binding.

~~~bash
terraform -chdir=infra/gcp state list
gcloud storage buckets list --project="$PROJECT_ID" --filter="name=$RAW_BUCKET"
bq --location="$REGION" --project_id="$PROJECT_ID" ls
gcloud iam service-accounts list --project="$PROJECT_ID" --filter="email=$RUNTIME"
gcloud projects get-iam-policy "$PROJECT_ID" --flatten=bindings[].members \
  --filter="bindings.members:serviceAccount:$RUNTIME" --format='table(bindings.role,bindings.members)'
~~~

The lab project, its billing link, and its $5 budget were created outside Terraform. Remove the lab budget in Cloud Billing, then unlink billing if you are finished with the project. Confirm the billing status with `gcloud billing projects describe "$PROJECT_ID" --format='value(billingEnabled)'` and review the project in Cloud Billing Reports for delayed charges. Confirm budget removal in **Budgets & alerts**. The APIs remain enabled by design. An operator can delete the dedicated project after retaining evidence if the lab will never be reused.

The project's Terraform state covers its bucket, datasets, IAM grants, service account, and API enablement. Pipeline-created data and console or CLI billing settings have independent lifecycles. If destroy fails, preserve the state and resolve the listed data, resource policies, or deletion protection before retrying.

## Verified on November 30, 2026

- The lab project had billing enabled and a separate $5 monthly budget at 50%, 90%, and 100% of gross spend. In the examples here, `example-taxi-gcp-project` stands for your project ID.
- Terraform 1.15.4 with Google provider 7.46.2 validated and applied 15 additions. A second plan found no changes. A destroy preview listed 15 removals. No destroy was run.
- Terraform provisioned the raw bucket and the `taxi_staging` and `taxi_predictions` datasets in `us-central1`, plus the runtime service account and its role bindings. For project `example-taxi-gcp-project`, the bucket would be `gs://example-taxi-gcp-project-taxi-raw`.
- The runtime service account successfully used a short-lived impersonation token after IAM propagation, listed the empty raw bucket, read both datasets' metadata, and ran `SELECT 1` in BigQuery with zero bytes billed.
- This checkpoint processed zero taxi rows. Upload, model scoring, publication, and Airflow verification are subsequent pipeline checkpoints.
