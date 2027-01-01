ephemeral "random_password" "app" {
  length = 32
}

# password_wo is never stored in state (requires Terraform 1.11 or later).
# Change password_wo_version to set the password to the current value of password_wo.
resource "cockroach-extra_sql_user" "app" {
  cluster_id          = var.cluster_id
  name                = "app"
  password_wo         = ephemeral.random_password.app.result
  password_wo_version = 1
}
