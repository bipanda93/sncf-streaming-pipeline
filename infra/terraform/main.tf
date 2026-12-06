terraform {
  required_version = ">= 1.9"

  # State distant : compte de stockage créé hors de ce dossier (groupe
  # rg-sncf-tfstate), pour qu'un destroy de l'infrastructure ne supprime pas
  # le state qui la décrit. Authentification : principal de service (variables
  # ARM_*), le backend récupère lui-même la clé du compte via l'API Azure.
  backend "azurerm" {
    resource_group_name  = "rg-sncf-tfstate"
    storage_account_name = "stsncftfstate93"
    container_name       = "tfstate"
    key                  = "sncf-streaming-dev.tfstate"
  }

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.81"
    }
  }
}

provider "azurerm" {
  features {}
  resource_provider_registrations = "none"
}

resource "azurerm_resource_group" "sncf" {
  name     = "rg-sncf-streaming-${var.environment}"
  location = var.location

  tags = local.common_tags
}
