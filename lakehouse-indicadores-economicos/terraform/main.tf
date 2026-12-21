terraform {
  required_version = ">= 1.6.0"

  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.50"
    }
  }
}

# A autenticacao e lida automaticamente das variaveis de ambiente
# DATABRICKS_HOST e DATABRICKS_TOKEN (nunca hardcode credenciais aqui).
provider "databricks" {}
