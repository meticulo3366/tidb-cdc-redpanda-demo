# Amazon MSK (optional, enable_msk): a provisioned cluster that requires TLS
# client certificates issued by an AWS Private CA, as an existing MSK estate
# with mutual TLS would. MSK Serverless supports IAM authentication only, so
# mutual TLS needs a provisioned cluster.
#
# Brokers present certificates trusted by public Amazon roots; only the
# client certificate comes from the Private CA. The Connect pipeline therefore
# needs no root_cas for MSK, only client_certs (see ../render-pipelines.sh).
#
# Cost: the Private CA is billed monthly from creation (general-purpose mode
# 400 USD/month, short-lived mode 50 USD/month; the first CA in an account
# and region has a 30-day free trial), on top of the brokers.

locals {
  msk_count = var.enable_msk ? 1 : 0
}

resource "aws_acmpca_certificate_authority" "msk" {
  count = local.msk_count

  type       = "ROOT"
  usage_mode = var.msk_pca_usage_mode

  certificate_authority_configuration {
    key_algorithm     = "RSA_2048"
    signing_algorithm = "SHA256WITHRSA"

    subject {
      common_name  = "${local.name} demo MSK client CA"
      organization = "TiDB CDC demo"
    }
  }

  permanent_deletion_time_in_days = 7

  tags = { Name = "${local.name}-msk-client-ca" }
}

resource "aws_acmpca_certificate" "msk_root" {
  count = local.msk_count

  certificate_authority_arn   = aws_acmpca_certificate_authority.msk[0].arn
  certificate_signing_request = aws_acmpca_certificate_authority.msk[0].certificate_signing_request
  signing_algorithm           = "SHA256WITHRSA"
  template_arn                = "arn:${data.aws_partition.current.partition}:acm-pca:::template/RootCACertificate/V1"

  validity {
    type  = "YEARS"
    value = 2
  }
}

# Installing the self-signed root makes the CA ACTIVE, which MSK requires.
resource "aws_acmpca_certificate_authority_certificate" "msk" {
  count = local.msk_count

  certificate_authority_arn = aws_acmpca_certificate_authority.msk[0].arn
  certificate               = aws_acmpca_certificate.msk_root[0].certificate
  certificate_chain         = aws_acmpca_certificate.msk_root[0].certificate_chain
}

# Client certificate for Redpanda Connect. Its subject becomes the Kafka
# principal User:CN=<msk_client_cert_cn>. The private key lives in Terraform
# state; in production issue it from a CSR generated where it is used.
resource "tls_private_key" "msk_client" {
  count = local.msk_count

  algorithm = "RSA"
  rsa_bits  = 2048
}

resource "tls_cert_request" "msk_client" {
  count = local.msk_count

  private_key_pem = tls_private_key.msk_client[0].private_key_pem

  subject {
    common_name = var.msk_client_cert_cn
  }
}

resource "aws_acmpca_certificate" "msk_client" {
  count = local.msk_count

  certificate_authority_arn   = aws_acmpca_certificate_authority.msk[0].arn
  certificate_signing_request = tls_cert_request.msk_client[0].cert_request_pem
  signing_algorithm           = "SHA256WITHRSA"
  template_arn                = "arn:${data.aws_partition.current.partition}:acm-pca:::template/EndEntityClientAuthCertificate/V1"

  validity {
    type  = "DAYS"
    value = var.msk_client_cert_validity_days
  }

  depends_on = [aws_acmpca_certificate_authority_certificate.msk]

  lifecycle {
    precondition {
      condition     = var.msk_pca_usage_mode != "SHORT_LIVED_CERTIFICATE" || var.msk_client_cert_validity_days <= 7
      error_message = "A SHORT_LIVED_CERTIFICATE CA issues certificates valid for at most 7 days; lower msk_client_cert_validity_days."
    }
  }
}

resource "aws_security_group" "msk" {
  count = local.msk_count

  name        = "${local.name}-msk"
  description = "MSK: TLS 9094 from the app VPC and the Redpanda network"
  vpc_id      = aws_vpc.app.id

  ingress {
    description = "Kafka over TLS with client certificates"
    from_port   = 9094
    to_port     = 9094
    protocol    = "tcp"
    cidr_blocks = local.data_client_cidrs
  }

  egress {
    description = "Responses"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = { Name = "${local.name}-msk" }
}

# Demo broker settings. allow.everyone.if.no.acl.found=true lets any client
# with a valid certificate in; production would set it to false and grant
# ACLs to User:CN=<msk_client_cert_cn>.
resource "aws_msk_configuration" "msk" {
  count = local.msk_count

  name           = "${local.name}-msk"
  kafka_versions = [var.msk_kafka_version]

  server_properties = <<-PROPERTIES
    auto.create.topics.enable=true
    num.partitions=6
    default.replication.factor=3
    min.insync.replicas=2
    allow.everyone.if.no.acl.found=true
  PROPERTIES
}

resource "aws_msk_cluster" "msk" {
  count = local.msk_count

  cluster_name           = "${local.name}-msk"
  kafka_version          = var.msk_kafka_version
  number_of_broker_nodes = var.msk_broker_count

  broker_node_group_info {
    instance_type   = var.msk_instance_type
    client_subnets  = local.private_subnet_ids
    security_groups = [aws_security_group.msk[0].id]

    storage_info {
      ebs_storage_info {
        volume_size = var.msk_ebs_volume_gb
      }
    }
  }

  client_authentication {
    unauthenticated = false

    tls {
      certificate_authority_arns = [aws_acmpca_certificate_authority.msk[0].arn]
    }
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.msk[0].arn
    revision = aws_msk_configuration.msk[0].latest_revision
  }

  tags = { Name = "${local.name}-msk" }

  depends_on = [aws_acmpca_certificate_authority_certificate.msk]
}
