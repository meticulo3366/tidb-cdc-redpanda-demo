terraform {
  # 1.5 is the floor: redpanda_secret and redpanda_user.password_wo use
  # write-only attributes, which need Terraform 1.11+, so this configuration
  # avoids both (see ../create-secrets.sh and docs/AWS.md).
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.100"
    }
    redpanda = {
      source  = "redpanda-data/redpanda"
      version = "~> 2.7"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.7"
    }
    tls = {
      source  = "hashicorp/tls"
      version = "~> 4.1"
    }
  }
}
