resource "databricks_grant" "g1" {
  principal  = "svc-healix-dev"
  table      = "healix_dev.silver.appointments"
  privileges = ["SELECT"]
}
resource "databricks_grant" "g2" {
  principal  = "svc-healix-dev"
  table      = "healix_dev.silver.appointments"
  privileges = ["MODIFY"]
}
resource "databricks_grant" "g3" {
  principal  = "svc-healix-prod"
  table      = "healix_prod.gold.weekly_pack"
  privileges = ["MODIFY"]
}
resource "databricks_grant" "g4" {
  principal  = "analysts"
  table      = "healix_prod.gold.weekly_pack"
  privileges = ["SELECT"]
}
