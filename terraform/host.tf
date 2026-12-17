data "aws_ssm_parameter" "ubuntu_arm64" {
  name = "/aws/service/canonical/ubuntu/server/24.04/stable/current/arm64/hvm/ebs-gp3/ami-id"
}

resource "aws_key_pair" "host" {
  key_name   = var.name
  public_key = file(pathexpand(var.ssh_public_key_path))
}

resource "aws_instance" "host" {
  ami                    = data.aws_ssm_parameter.ubuntu_arm64.value
  instance_type          = var.host_instance_type
  subnet_id              = aws_subnet.public.id
  vpc_security_group_ids = [aws_security_group.host.id]
  key_name               = aws_key_pair.host.key_name

  metadata_options {
    http_tokens = "required"
  }

  root_block_device {
    volume_type = "gp3"
    volume_size = 300
    iops        = 6000
    throughput  = 500
    encrypted   = true
  }

  user_data = <<-EOT
    #!/bin/bash
    set -euxo pipefail
    export DEBIAN_FRONTEND=noninteractive
    apt-get update
    apt-get install -y docker.io docker-compose-v2 make git jq postgresql-client openssl python3
    usermod -aG docker ubuntu
    systemctl enable --now docker
    cat >/etc/sysctl.d/90-tidb.conf <<'SYS'
    vm.swappiness = 0
    net.core.somaxconn = 32768
    fs.file-max = 1000000
    SYS
    sysctl --system
    echo ready > /var/tmp/bootstrap-done
  EOT

  tags = { Name = "${var.name}-host" }
}
