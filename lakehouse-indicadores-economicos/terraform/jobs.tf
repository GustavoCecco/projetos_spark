data "databricks_current_user" "me" {}

locals {
  workspace_scripts_dir = "${data.databricks_current_user.me.home}/${var.project_prefix}/${var.environment}"

  python_project_files = toset([
    "src/__init__.py",
    "src/transformations/__init__.py",
    "src/transformations/bronze.py",
    "src/transformations/quality.py",
    "src/transformations/silver.py",
    "src/transformations/gold.py",
    "src/jobs/__init__.py",
    "src/jobs/run_bronze.py",
    "src/jobs/run_silver.py",
    "src/jobs/run_gold.py",
  ])
}

resource "databricks_workspace_file" "scripts" {
  for_each = local.python_project_files

  source = "${path.module}/../${each.value}"
  path   = "${local.workspace_scripts_dir}/${each.value}"
  md5    = filemd5("${path.module}/../${each.value}")
}

resource "databricks_job" "medallion_pipeline" {
  name        = "${var.project_prefix}_medallion_${var.environment}"
  description = "Pipeline Medalhao Serverless (Bronze -> Silver -> Gold) do Lakehouse de Indicadores Economicos e Cambio."

  parameter {
    name    = "catalog"
    default = local.resolved_catalog_name
  }

  parameter {
    name    = "execution_date"
    default = "{{job.start_time.iso_date}}"
  }

  environment {
    environment_key = "serverless_env"
    spec {
      client = "2"
    }
  }

  task {
    task_key        = "bronze"
    description     = "Le arquivos JSON do Volume Landing e grava tabelas Delta na camada Bronze."
    environment_key = "serverless_env"

    spark_python_task {
      python_file = databricks_workspace_file.scripts["src/jobs/run_bronze.py"].path
      source      = "WORKSPACE"
      parameters = [
        "--catalog", "{{job.parameters.catalog}}",
        "--execution_date", "{{job.parameters.execution_date}}",
      ]
    }
  }

  task {
    task_key        = "gold"
    description     = "Constroi Star Schema Gold (dim_calendario, dim_indicadores, fatos e spread do dolar)."
    environment_key = "serverless_env"

    depends_on {
      task_key = "silver"
    }

    spark_python_task {
      python_file = databricks_workspace_file.scripts["src/jobs/run_gold.py"].path
      source      = "WORKSPACE"
      parameters = [
        "--catalog", "{{job.parameters.catalog}}",
        "--execution_date", "{{job.parameters.execution_date}}",
      ]
    }
  }

  task {
    task_key        = "silver"
    description     = "Aplica tipagem Decimal(18, 6), validacao/quarentena e Delta MERGE INTO na Silver."
    environment_key = "serverless_env"

    depends_on {
      task_key = "bronze"
    }

    spark_python_task {
      python_file = databricks_workspace_file.scripts["src/jobs/run_silver.py"].path
      source      = "WORKSPACE"
      parameters = [
        "--catalog", "{{job.parameters.catalog}}",
        "--execution_date", "{{job.parameters.execution_date}}",
      ]
    }
  }

  tags = {
    project     = var.project_prefix
    environment = var.environment
    managed_by  = "terraform"
  }

  depends_on = [
    databricks_schema.medallion,
    databricks_volume.raw_files,
    databricks_workspace_file.scripts,
  ]
}
