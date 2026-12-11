terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.69.1"
    }
  }

  # Partial configuration: bucket, key, region and use_lockfile come from a backend file,
  # e.g. `terraform init -backend-config=<file>.s3.tfbackend` (see ../README.md).
  backend "s3" {}
}

provider "aws" {
  region              = var.region
  profile             = var.aws_profile
  allowed_account_ids = var.allowed_account_ids

  default_tags {
    tags = local.tags
  }
}
