# Book 2 Chapter 16 lab, draft v0.11. Not run. The grants g1 to g4 are those of fixtures/b2-ch16/grants.tf, with lab names.
terraform {
  required_version = ">= 1.9.0"

  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "= 1.149.0"
    }
  }

  backend "local" {}
}

provider "databricks" {
  # Sign-in comes from the environment or the CLI profile. No credential is stored in this file.
}

variable "analysts_group" {
  type        = string
  description = "Name of an existing account group that stands for the analysts"
}

resource "databricks_service_principal" "job" {
  for_each     = toset(["dev", "prod"])
  display_name = "b2-ch16-svc-${each.key}"
}

resource "databricks_catalog" "env" {
  for_each      = toset(["dev", "prod"])
  name          = "b2_ch16_${each.key}"
  comment       = "Spark Mastery Book 2, lab b2-ch16"
  force_destroy = true
}

resource "databricks_schema" "dev_silver" {
  catalog_name  = databricks_catalog.env["dev"].name
  name          = "silver"
  force_destroy = true
}

resource "databricks_schema" "prod_gold" {
  catalog_name  = databricks_catalog.env["prod"].name
  name          = "gold"
  force_destroy = true
}

resource "databricks_sql_endpoint" "lab" {
  name             = "b2-ch16-sql"
  cluster_size     = "2X-Small"
  max_num_clusters = 1
  auto_stop_mins   = 10
}

resource "databricks_sql_table" "appointments" {
  catalog_name = databricks_catalog.env["dev"].name
  schema_name  = databricks_schema.dev_silver.name
  name         = "appointments"
  table_type   = "MANAGED"
  warehouse_id = databricks_sql_endpoint.lab.id

  column {
    name = "appointment_id"
    type = "string"
  }
  column {
    name = "facility_code"
    type = "string"
  }
  column {
    name = "status"
    type = "string"
  }
}

resource "databricks_sql_table" "weekly_pack" {
  catalog_name = databricks_catalog.env["prod"].name
  schema_name  = databricks_schema.prod_gold.name
  name         = "weekly_pack"
  table_type   = "MANAGED"
  warehouse_id = databricks_sql_endpoint.lab.id

  column {
    name = "facility_code"
    type = "string"
  }
  column {
    name = "attended"
    type = "int"
  }
}

locals {
  principals = {
    dev      = databricks_service_principal.job["dev"].application_id
    prod     = databricks_service_principal.job["prod"].application_id
    analysts = var.analysts_group
  }

  tables = {
    dev_appointments = databricks_sql_table.appointments.id
    prod_weekly_pack = databricks_sql_table.weekly_pack.id
  }

  # One line for each grant in fixtures/b2-ch16/intended-grants.csv.
  grants = {
    g1 = { who = "dev", table = "dev_appointments", privilege = "SELECT" }
    g2 = { who = "dev", table = "dev_appointments", privilege = "MODIFY" }
    g3 = { who = "prod", table = "prod_weekly_pack", privilege = "MODIFY" }
    g4 = { who = "analysts", table = "prod_weekly_pack", privilege = "SELECT" }
  }

  # databricks_grant is authoritative for one principal on one object, so g1 and g2 must be one resource.
  grouped = { for id, g in local.grants : "${g.who}-${g.table}" => id... }

  # A table privilege is usable only together with USE CATALOG and USE SCHEMA above it.
  parents = {
    dev      = { catalog = databricks_catalog.env["dev"].name, schema = databricks_schema.dev_silver.id }
    prod     = { catalog = databricks_catalog.env["prod"].name, schema = databricks_schema.prod_gold.id }
    analysts = { catalog = databricks_catalog.env["prod"].name, schema = databricks_schema.prod_gold.id }
  }
}

resource "databricks_grant" "table" {
  for_each   = local.grouped
  principal  = local.principals[local.grants[each.value[0]].who]
  table      = local.tables[local.grants[each.value[0]].table]
  privileges = sort([for id in each.value : local.grants[id].privilege])
}

resource "databricks_grant" "use_catalog" {
  for_each   = local.parents
  principal  = local.principals[each.key]
  catalog    = each.value.catalog
  privileges = ["USE_CATALOG"]
}

resource "databricks_grant" "use_schema" {
  for_each   = local.parents
  principal  = local.principals[each.key]
  schema     = each.value.schema
  privileges = ["USE_SCHEMA"]
}

output "principals" {
  value = local.principals
}
