variable "catalog_name" {
  description = "Nome do catalogo raiz no Unity Catalog do Databricks (padrao compativel com Free Edition)."
  type        = string
  default     = "workspace"

  validation {
    condition     = length(trimspace(var.catalog_name)) > 0
    error_message = "catalog_name nao pode ser vazio."
  }
}

variable "create_catalog" {
  description = "Define se o Terraform deve criar o catalogo no Unity Catalog. No Databricks Free Edition com Default Storage, mantenha false e crie o catalogo pela UI (ou use 'workspace')."
  type        = bool
  default     = false
}

variable "catalog_storage_root" {
  description = "URL de storage root (ex.: s3://... ou abfss://...) caso create_catalog = true em ambientes corporativos com external location."
  type        = string
  default     = null
}

variable "project_prefix" {
  description = "Prefixo identificador do projeto utilizado em metadados e recursos."
  type        = string
  default     = "indicadores_economicos"

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]*$", var.project_prefix))
    error_message = "project_prefix deve estar em snake_case (letras minusculas, numeros e underscore, iniciando por letra)."
  }
}

variable "environment" {
  description = "Ambiente de implantacao do Lakehouse (dev, staging ou prod)."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment deve ser um dos valores permitidos: dev, staging ou prod."
  }
}
