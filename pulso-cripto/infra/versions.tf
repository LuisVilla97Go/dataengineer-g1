# Infraestructura de Pulso cripto: bucket, workgroup de Athena, bases de Glue, rol y Glue Job.
terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.74"
    }
  }
  # Estado remoto con bloqueo nativo de S3 (Terraform >= 1.10). Créalo una vez y descomenta:
  # backend "s3" {
  #   bucket       = "<bucket-de-estado>"
  #   key          = "proyecto-final/terraform.tfstate"
  #   region       = "us-east-2"
  #   use_lockfile = true
  # }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { proyecto = var.prefijo }
  }
}
