# Key Vault -- stocke les futurs secrets du projet (chaîne de connexion
# ADLS Gen2, identifiants Event Hubs, token Claude API...), plutôt que de
# les laisser dans des fichiers .env locaux comme aujourd'hui.

data "azurerm_client_config" "current" {}

resource "azurerm_key_vault" "sncf" {
  name                = "kv-sncf-${var.environment}"
  resource_group_name = azurerm_resource_group.sncf.name
  location            = azurerm_resource_group.sncf.location
  tenant_id           = data.azurerm_client_config.current.tenant_id
  sku_name            = "standard"

  # Désactivé en dev : la protection contre la purge empêcherait une
  # suppression définitive pendant 90 jours après un "terraform destroy" --
  # gênant pour un environnement de test/portfolio, à réactiver en prod.
  purge_protection_enabled = false

  tags = local.common_tags
}

# Autorise le Service Principal utilisé par Terraform à gérer les secrets --
# sans ça, Terraform pourrait créer le coffre mais jamais y écrire quoi que
# ce soit.
resource "azurerm_key_vault_access_policy" "terraform_sp" {
  key_vault_id = azurerm_key_vault.sncf.id
  tenant_id    = data.azurerm_client_config.current.tenant_id
  object_id    = data.azurerm_client_config.current.object_id

  secret_permissions = ["Get", "List", "Set", "Delete", "Purge"]
}

resource "azurerm_key_vault_access_policy" "franck_read" {
  key_vault_id = azurerm_key_vault.sncf.id
  tenant_id    = data.azurerm_client_config.current.tenant_id
  object_id    = "1471379d-4338-4c56-9794-4ad31d17307f"

  secret_permissions = ["Get", "List", "Set"]
}
# Journal d'audit -- qui a lu ou écrit quel secret, et quand. Rétention
# minimale (30 jours) : l'ingestion et la conservation se facturent.
resource "azurerm_log_analytics_workspace" "audit" {
  name                = "log-sncf-audit-${var.environment}"
  resource_group_name = azurerm_resource_group.sncf.name
  location            = azurerm_resource_group.sncf.location
  sku                 = "PerGB2018"
  retention_in_days   = 30

  tags = local.common_tags
}

resource "azurerm_monitor_diagnostic_setting" "keyvault_audit" {
  name                       = "kv-audit"
  target_resource_id         = azurerm_key_vault.sncf.id
  log_analytics_workspace_id = azurerm_log_analytics_workspace.audit.id

  enabled_log {
    category = "AuditEvent"
  }
}
