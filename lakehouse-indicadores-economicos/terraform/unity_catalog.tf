locals {
  resolved_catalog_name = var.create_catalog ? databricks_catalog.lakehouse[0].name : var.catalog_name

  medallion_schemas = {
    landing = "Camada de aterrissagem (Landing) para arquivos JSON brutos extraidos das APIs externas."
    bronze  = "Camada Bronze com dados brutos em Delta Lake acrescidos de metadados tecnicos de auditoria."
    silver  = "Camada Silver com dados limpos, tipados em DecimalType(18, 6), deduplicados e tabela de quarentena."
    gold    = "Camada Gold com modelo dimensional (Star Schema) e metricas analiticas prontas para consumo."
  }
}

resource "databricks_catalog" "lakehouse" {
  count = var.create_catalog ? 1 : 0

  name          = var.catalog_name
  storage_root  = var.catalog_storage_root
  comment       = "Catalogo dedicado do Lakehouse de Indicadores Economicos e Cambio (${var.project_prefix} - ${var.environment})."
  force_destroy = false

  properties = {
    project     = var.project_prefix
    environment = var.environment
    managed_by  = "terraform"
  }
}

resource "databricks_schema" "medallion" {
  for_each = local.medallion_schemas

  catalog_name  = local.resolved_catalog_name
  name          = each.key
  comment       = "${each.value} Projeto: ${var.project_prefix} (${var.environment})."
  force_destroy = false

  properties = {
    project     = var.project_prefix
    environment = var.environment
    layer       = each.key
    managed_by  = "terraform"
  }
}

resource "databricks_volume" "raw_files" {
  name         = "raw_files"
  catalog_name = databricks_schema.medallion["landing"].catalog_name
  schema_name  = databricks_schema.medallion["landing"].name
  volume_type  = "MANAGED"
  comment      = "Volume gerenciado para payloads JSON brutos de ingestao (${var.project_prefix} - ${var.environment})."
}
