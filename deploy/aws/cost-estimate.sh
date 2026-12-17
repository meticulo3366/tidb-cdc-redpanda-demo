#!/usr/bin/env bash
# Prints a rough monthly cost (730 hours) for the AWS resources this
# configuration creates, from the values in a tfvars file (defaults as in
# terraform/variables.tf). Prices are us-east-1 on-demand list prices in USD
# read from the AWS public price list on 2026-12-16; other regions differ.
# Usage-based charges (data transfer, I/O, NAT processing) are listed as
# rates, not totals. Redpanda BYOC and TiDB Cloud are priced by their
# vendors: contact Redpanda / PingCAP.
#
# Usage: deploy/aws/cost-estimate.sh [path/to/terraform.tfvars]
set -euo pipefail
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
TFVARS=${1:-$SCRIPT_DIR/terraform/terraform.tfvars}

# Scalar "name = value" from the tfvars file, else the default.
var() {
  local v=""
  if [[ -f "$TFVARS" ]]; then
    v=$(sed -n "s/^[[:space:]]*$1[[:space:]]*=[[:space:]]*//p" "$TFVARS" | tail -n 1 |
      sed -e 's/[[:space:]]*#.*$//' -e 's/^"//' -e 's/"[[:space:]]*$//')
  fi
  printf '%s' "${v:-$2}"
}

region=$(var region us-east-1)
tidb_mode=$(var tidb_mode ec2)
enable_msk=$(var enable_msk false)
aurora_class=$(var aurora_instance_class db.r7g.large)
aurora_count=$(var aurora_instance_count 1)
reporting_class=$(var reporting_instance_class db.t4g.medium)
reporting_gb=$(var reporting_storage_gb 50)
tidb_type=$(var tidb_instance_type m7i.2xlarge)
tidb_gb=$(var tidb_volume_gb 200)
runner_type=$(var runner_instance_type t3.medium)
msk_type=$(var msk_instance_type kafka.m7g.large)
msk_brokers=$(var msk_broker_count 3)
msk_gb=$(var msk_ebs_volume_gb 100)
pca_mode=$(var msk_pca_usage_mode GENERAL_PURPOSE)
endpoint_service=$(var tidb_cloud_endpoint_service_name "")

# Hourly list prices, us-east-1, on-demand (AWS price list files).
hourly() {
  case "$1" in
    ec2:m7i.2xlarge) echo 0.4032 ;;
    ec2:t3.medium) echo 0.0416 ;;
    aurora:db.r7g.large) echo 0.276 ;;
    aurora:db.r6g.large) echo 0.26 ;;
    rds:db.t4g.medium) echo 0.065 ;;
    rds:db.t4g.small) echo 0.032 ;;
    msk:kafka.m7g.large) echo 0.204 ;;
    *) echo "" ;;
  esac
}
H=730
total=0
unknown=""
line() { printf '  %-44s %12s   %s\n' "$1" "$2" "$3"; }
money() { awk -v x="$1" 'BEGIN { printf "%.2f", x }'; }
add() { total=$(awk -v a="$total" -v b="$1" 'BEGIN { printf "%.2f", a + b }'); }
compute() { # label kind type count extra_note
  local p m
  p=$(hourly "$2:$3")
  if [[ -z "$p" ]]; then
    line "$1 ($4 x $3)" "see pricing" "no list price recorded for $3"
    unknown="$unknown $3"
    return
  fi
  m=$(awk -v p="$p" -v n="$4" -v h="$H" 'BEGIN { printf "%.2f", p * n * h }')
  add "$m"
  line "$1 ($4 x $3)" "\$$m" "${p} USD/hour each${5:+; $5}"
}
fixed() { add "$2"; line "$1" "\$$(money "$2")" "$3"; }

echo "Estimated monthly AWS cost, ${H} hours, on-demand list prices (us-east-1, checked 2026-12-16)"
[[ "$region" == "us-east-1" ]] || echo "  NOTE: region is $region; these are us-east-1 prices."
echo
line "Component" "USD/month" "Basis"
line "---------" "---------" "-----"
compute "Aurora PostgreSQL" aurora "$aurora_class" "$aurora_count" "Aurora Standard"
fixed "Aurora storage (assume 10 GB)" "$(awk 'BEGIN { print 10 * 0.10 }')" "0.10 USD/GB-month; I/O 0.20 USD per million requests"
compute "RDS PostgreSQL reporting" rds "$reporting_class" 1 "Single-AZ"
fixed "RDS gp3 storage (${reporting_gb} GB)" "$(awk -v g="$reporting_gb" 'BEGIN { print g * 0.115 }')" "0.115 USD/GB-month"
if [[ "$tidb_mode" == "ec2" ]]; then
  compute "EC2 TiDB host" ec2 "$tidb_type" 1 "PD, TiKV, TiDB, TiCDC"
  fixed "EBS gp3 root (${tidb_gb} GB)" "$(awk -v g="$tidb_gb" 'BEGIN { print g * 0.08 }')" "0.08 USD/GB-month, 3000 IOPS and 125 MB/s included"
else
  compute "EC2 demo runner" ec2 "$runner_type" 1 "schema and seed loader"
  fixed "EBS gp3 root (30 GB)" "$(awk 'BEGIN { print 30 * 0.08 }')" "0.08 USD/GB-month"
  line "TiDB Cloud Dedicated (cluster and changefeed)" "contact PingCAP" "changefeeds are billed in TiCDC RCUs"
  if [[ -n "$endpoint_service" ]]; then
    fixed "Interface VPC endpoint, 3 AZs" "$(awk -v h="$H" 'BEGIN { print 3 * 0.01 * h }')" "0.01 USD/hour per AZ, plus 0.01 USD/GB"
  fi
fi
fixed "NAT gateway (1)" "$(awk -v h="$H" 'BEGIN { print 0.045 * h }')" "0.045 USD/hour, plus 0.045 USD/GB processed"
fixed "Public IPv4 for the NAT gateway" "$(awk -v h="$H" 'BEGIN { print 0.005 * h }')" "0.005 USD/hour"
fixed "Secrets Manager (4 secrets)" "1.60" "0.40 USD/secret-month (2 are RDS-managed master secrets)"
if [[ "$enable_msk" == "true" ]]; then
  compute "Amazon MSK brokers" msk "$msk_type" "$msk_brokers" "provisioned, TLS client auth"
  fixed "MSK storage (${msk_brokers} x ${msk_gb} GB)" "$(awk -v n="$msk_brokers" -v g="$msk_gb" 'BEGIN { print n * g * 0.10 }')" "0.10 USD/GB-month"
  if [[ "$pca_mode" == "SHORT_LIVED_CERTIFICATE" ]]; then
    fixed "AWS Private CA (short-lived mode)" 50 "50 USD/month per CA; 0.058 USD per certificate"
  else
    fixed "AWS Private CA (general-purpose)" 400 "400 USD/month per CA; 0.75 USD per certificate (first 1,000)"
  fi
  echo "    The first Private CA in an account and region has no CA charge for 30 days."
fi
line "Redpanda BYOC cluster" "contact Redpanda" "subscription or usage-based, set by Redpanda"
line "  AWS resources of the BYOC data plane" "contact Redpanda" "brokers, EKS, NAT, S3 run in this account and bill to it; size depends on the tier"
line "Data transfer" "usage-based" "cross-AZ 0.01 USD/GB each way; peering within one AZ is free"
echo
echo "  Total of the priced lines: \$${total} per month (excluding everything marked contact or usage-based)."
[[ -z "$unknown" ]] || echo "  Not priced here:$unknown. Check https://aws.amazon.com/pricing/ for these."
