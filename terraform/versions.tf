terraform {
  required_version = ">= 1.6.0"

  required_providers {
    dokploy = {
      source  = "dokploy/dokploy"
      version = "~> 0.1"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
}
