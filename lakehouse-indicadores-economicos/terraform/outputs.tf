output "catalog_name" {
  description = "Catalogo raiz do Unity Catalog utilizado pelo Lakehouse."
  value       = local.resolved_catalog_name
}

output "schema_names" {
  description = "Nomes dos schemas criados para a arquitetura Medalhao."
  value       = { for k, s in databricks_schema.medallion : k => s.name }
}

output "schema_full_names" {
  description = "Nomes totalmente qualificados (catalog.schema) dos schemas criados."
  value       = { for k, s in databricks_schema.medallion : k => "${s.catalog_name}.${s.name}" }
}

output "raw_files_volume_path" {
  description = "Caminho POSIX completo do Volume no Unity Catalog para upload dos arquivos brutos."
  value       = "/Volumes/${local.resolved_catalog_name}/${databricks_schema.medallion["landing"].name}/${databricks_volume.raw_files.name}"
}

output "raw_files_volume_full_name" {
  description = "Nome totalmente qualificado (catalog.schema.volume) do Volume raw_files."
  value       = "${local.resolved_catalog_name}.${databricks_schema.medallion["landing"].name}.${databricks_volume.raw_files.name}"
}

output "workspace_scripts_dir" {
  description = "Diretorio no Databricks Workspace onde os scripts PySpark foram publicados."
  value       = local.workspace_scripts_dir
}

output "medallion_job_id" {
  description = "ID do Databricks Job Serverless multi-task (Bronze -> Silver -> Gold)."
  value       = databricks_job.medallion_pipeline.id
}

output "medallion_job_url" {
  description = "URL direta do Databricks Job Serverless provisionado."
  value       = databricks_job.medallion_pipeline.url
}
