databricks_host = "<your-databricks-host>"
# databricks_token: sourced from DATABRICKS_TOKEN env var
storage_account_name = "<storage-account>"
azure_sql_server     = "<your-sql-server>.database.windows.net"
azure_sql_database   = "w3c-etl-db"
unity_catalog_name   = "w3c_etl_databricks"
access_connector_id  = "<access-connector-id>"
azure_sql_user       = "sqladmin"
# storage_access_key: set via TF_VAR_storage_access_key env var (never commit plaintext)
# dlt_run_as_principal: PLACEHOLDER below — real deployments must set the DLT
# pipelines' run-as service principal app ID (granted READ_FILES on the raw-logs
# external location). The all-zeros UUID is a non-existent principal, so apply
# fails loudly instead of granting access to the wrong identity. Override via
# -var or TF_VAR_dlt_run_as_principal.
dlt_run_as_principal = "00000000-0000-0000-0000-000000000000"
