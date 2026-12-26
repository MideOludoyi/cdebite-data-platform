#!/bin/bash
# First boot only: install Docker and the Compose plugin for the Airflow stack.
set -euo pipefail

dnf install -y docker
systemctl enable --now docker
usermod -aG docker ec2-user

# Compose is not packaged for Amazon Linux 2023. Verify the release checksum.
release=https://github.com/docker/compose/releases/latest/download
plugins=/usr/local/lib/docker/cli-plugins
curl -fsSL -o /tmp/docker-compose "$release/docker-compose-linux-x86_64"
curl -fsSL -o /tmp/docker-compose.sha256 "$release/docker-compose-linux-x86_64.sha256"
echo "$(cut -d ' ' -f 1 /tmp/docker-compose.sha256)  /tmp/docker-compose" | sha256sum -c -
install -D -m 0755 /tmp/docker-compose "$plugins/docker-compose"
