-- Dataset-level access, run in the BigQuery editor after creating dataset cab_demand.
-- Only this dataset, not the whole project.

-- Spark writes the answer tables.
GRANT `roles/bigquery.dataEditor`
ON SCHEMA `tt-labs-02.cab_demand`
TO "serviceAccount:cab-spark-sa@tt-labs-02.iam.gserviceaccount.com";

-- Airflow (the de-rec environment) only reads them, for the check task.
GRANT `roles/bigquery.dataViewer`
ON SCHEMA `tt-labs-02.cab_demand`
TO "serviceAccount:de-rec-sa@tt-labs-02.iam.gserviceaccount.com";
