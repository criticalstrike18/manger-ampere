#!/usr/bin/env bash
# ==============================================================================
# EVINOUS: Manager-Ampere Host Provisioning Script (Run ONCE on VM)
# Target: Ubuntu 22.04 / 24.04 LTS (OCI Ampere A1 ARM64)
# ==============================================================================

set -euo pipefail

TARGET_USER="ubuntu"
TARGET_DIR="/home/${TARGET_USER}"
DB_NAME="${DB_NAME:-evinous}"
DB_USER="${DB_USER:-evinous}"
DB_PASSWORD="${DB_PASSWORD:-${AMPERE_DB_PASSWORD:-}}"
MONITOR_HUB_URL="${MONITOR_HUB_URL:-${1:-}}"
AUTH_TOKEN="${AUTH_TOKEN:-${AMPERE_AUTH_TOKEN:-}}"

if [ -z "${DB_PASSWORD}" ]; then
    echo "ERROR: DB_PASSWORD (or AMPERE_DB_PASSWORD) must be set."
    exit 1
fi
if [ -z "${AUTH_TOKEN}" ]; then
    echo "ERROR: AUTH_TOKEN (or AMPERE_AUTH_TOKEN) must be set."
    exit 1
fi

echo "=================================================================="
echo "  Provisioning Host Environment for Manager-Ampere"
echo "  Target User:      ${TARGET_USER}"
echo "  Working Dir:      ${TARGET_DIR}"
echo "  Database:         ${DB_NAME}"
echo "=================================================================="

# 1. Require Root / Sudo
if [ "$EUID" -ne 0 ]; then
    echo "Please run with sudo: sudo bash ./setup.sh"
    exit 1
fi

# 2. Setup Directories
mkdir -p "${TARGET_DIR}/bin" "${TARGET_DIR}/config" "${TARGET_DIR}/downloads"
chown -R "${TARGET_USER}:${TARGET_USER}" "${TARGET_DIR}/bin" "${TARGET_DIR}/config" "${TARGET_DIR}/downloads"

# 3. Install PostgreSQL 16 and pgvector
if ! command -v psql &> /dev/null; then
    echo ">>> Installing PostgreSQL 16 and pgvector..."
    export DEBIAN_FRONTEND=noninteractive
    apt-get update -qq
    apt-get install -y -qq curl wget jq ca-certificates gnupg lsb-release

    install -d /etc/apt/keyrings
    curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc | gpg --dearmor --yes -o /etc/apt/keyrings/postgresql.gpg
    echo "deb [signed-by=/etc/apt/keyrings/postgresql.gpg] http://apt.postgresql.org/pub/repos/apt $(lsb_release -cs)-pgdg main" | tee /etc/apt/sources.list.d/pgdg.list

    apt-get update -qq
    apt-get install -y -qq postgresql-16 postgresql-contrib-16 postgresql-16-pgvector

    systemctl enable postgresql
    systemctl start postgresql
else
    echo ">>> PostgreSQL is already installed. Ensuring service is active..."
    systemctl start postgresql
fi

# 4. Configure Database & Extensions
echo ">>> Ensuring database user '${DB_USER}' and database '${DB_NAME}'..."
sudo -u postgres psql -tc "SELECT 1 FROM pg_roles WHERE rolname = '${DB_USER}'" | grep -q 1 || \
    sudo -u postgres psql -c "CREATE USER \"${DB_USER}\" WITH PASSWORD '${DB_PASSWORD}';"
sudo -u postgres psql -c "ALTER USER \"${DB_USER}\" WITH PASSWORD '${DB_PASSWORD}';"

sudo -u postgres psql -tc "SELECT 1 FROM pg_database WHERE datname = '${DB_NAME}'" | grep -q 1 || \
    sudo -u postgres psql -c "CREATE DATABASE \"${DB_NAME}\" OWNER \"${DB_USER}\";"
sudo -u postgres psql -c "GRANT ALL PRIVILEGES ON DATABASE \"${DB_NAME}\" TO \"${DB_USER}\";"

sudo -u postgres psql -d "${DB_NAME}" -c "CREATE EXTENSION IF NOT EXISTS \"uuid-ossp\";" > /dev/null 2>&1 || true
sudo -u postgres psql -d "${DB_NAME}" -c "CREATE EXTENSION IF NOT EXISTS vector;" > /dev/null 2>&1 || true

# Apply schema if present
if [ -f "${TARGET_DIR}/schema.sql" ]; then
    echo ">>> Applying ${TARGET_DIR}/schema.sql..."
    sudo -u postgres psql -d "${DB_NAME}" -f "${TARGET_DIR}/schema.sql" > /dev/null 2>&1 || true
elif [ -f "schema.sql" ]; then
    cp schema.sql "${TARGET_DIR}/schema.sql"
    sudo -u postgres psql -d "${DB_NAME}" -f "${TARGET_DIR}/schema.sql" > /dev/null 2>&1 || true
elif [ -f "internal/db/schema.sql" ]; then
    cp internal/db/schema.sql "${TARGET_DIR}/schema.sql"
    sudo -u postgres psql -d "${DB_NAME}" -f "${TARGET_DIR}/schema.sql" > /dev/null 2>&1 || true
fi

# Ensure user has full permissions on all tables and sequences
sudo -u postgres psql -d "${DB_NAME}" -c "GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO \"${DB_USER}\"; GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO \"${DB_USER}\"; ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO \"${DB_USER}\"; ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO \"${DB_USER}\";" > /dev/null 2>&1 || true

# 5. Open Inbound Ports 50051 (gRPC) and 8081 (HTTP) in Host Firewall
echo ">>> Ensuring ports 50051 (gRPC) and 8081 (HTTP) are open in iptables..."
iptables -C INPUT -p tcp -m state --state NEW -m tcp --dport 50051 -j ACCEPT 2>/dev/null || \
    iptables -I INPUT 6 -p tcp -m state --state NEW -m tcp --dport 50051 -j ACCEPT
iptables -C INPUT -p tcp -m state --state NEW -m tcp --dport 8081 -j ACCEPT 2>/dev/null || \
    iptables -I INPUT 6 -p tcp -m state --state NEW -m tcp --dport 8081 -j ACCEPT
netfilter-persistent save 2>/dev/null || true

# 6. Install Cloudflare Tunnel (cloudflared for ARM64) & Quick Tunnel Service
if ! command -v cloudflared &> /dev/null; then
    echo ">>> Installing cloudflared (ARM64)..."
    curl -fsSL https://pkg.cloudflare.com/cloudflare-main.gpg | tee /usr/share/keyrings/cloudflare-main.gpg >/dev/null
    echo 'deb [signed-by=/usr/share/keyrings/cloudflare-main.gpg] https://pkg.cloudflare.com/cloudflared jammy main' | tee /etc/apt/sources.list.d/cloudflared.list
    apt-get update -qq
    apt-get install -y -qq cloudflared
else
    echo ">>> cloudflared is already installed."
fi

# Configure Cloudflare Quick Tunnel Service
cat <<'EOF' > /usr/local/bin/run-ampere-cloudflared.sh
#!/usr/bin/env bash
TUNNEL_URL_FILE="/home/ubuntu/tunnel_url.txt"
echo "Starting Cloudflare Quick Tunnel for localhost:8081..."

cloudflared tunnel --url http://localhost:8081 2>&1 | while IFS= read -r line; do
  echo "$line"
  if echo "$line" | grep -q "trycloudflare.com"; then
    URL=$(echo "$line" | grep -o 'https://[^ ]*trycloudflare\.com' | head -n1)
    if [ -n "$URL" ]; then
      echo "$URL" > "$TUNNEL_URL_FILE"
      chmod 644 "$TUNNEL_URL_FILE"
      echo "================================================="
      echo "  ACTIVE AMPERE CLOUDFLARE QUICK TUNNEL URL:"
      echo "  $URL"
      echo "================================================="
    fi
  fi
done
EOF
chmod +x /usr/local/bin/run-ampere-cloudflared.sh

cat <<EOF > /etc/systemd/system/ampere-cloudflared.service
[Unit]
Description=Cloudflare Quick Tunnel Service for Manager-Ampere
After=network.target manger-ampere.service
Wants=manger-ampere.service

[Service]
Type=simple
User=root
ExecStart=/usr/local/bin/run-ampere-cloudflared.sh
Restart=always
RestartSec=5s

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable --now ampere-cloudflared

# 6. Copy sources.json if present in current directory
if [ -f "config/sources.json" ] && [ ! -f "${TARGET_DIR}/config/sources.json" ]; then
    cp config/sources.json "${TARGET_DIR}/config/sources.json"
    chown "${TARGET_USER}:${TARGET_USER}" "${TARGET_DIR}/config/sources.json"
fi

# 7. Configure Environment File
cat <<EOF > "${TARGET_DIR}/.env"
AMPERE_GRPC_PORT=50051
AMPERE_HTTP_PORT=8081
DOWNLOADS_DIR=${TARGET_DIR}/downloads
AUTH_TOKEN=${AUTH_TOKEN}
DATABASE_URL=postgres://${DB_USER}:${DB_PASSWORD}@localhost:5432/${DB_NAME}?sslmode=disable
SOURCES_JSON_PATH=${TARGET_DIR}/config/sources.json
MONITOR_HUB_URL=${MONITOR_HUB_URL}
NODE_ID=ampere-master-01
EOF
chmod 600 "${TARGET_DIR}/.env"
chown "${TARGET_USER}:${TARGET_USER}" "${TARGET_DIR}/.env"

# 8. Configure Systemd Service
cat <<EOF > /etc/systemd/system/manger-ampere.service
[Unit]
Description=Evinous Manager-Ampere Master Service
After=network.target postgresql.service
Wants=postgresql.service

[Service]
Type=simple
User=${TARGET_USER}
WorkingDirectory=${TARGET_DIR}
EnvironmentFile=-${TARGET_DIR}/.env
ExecStart=${TARGET_DIR}/bin/manger-ampere
Restart=always
RestartSec=3s
LimitNOFILE=65535

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable manger-ampere

# 9. Start service if binary is already present
if [ -f "${TARGET_DIR}/bin/manger-ampere" ]; then
    chmod +x "${TARGET_DIR}/bin/manger-ampere"
    systemctl restart manger-ampere
    sleep 2
    if systemctl is-active --quiet manger-ampere; then
        echo "=================================================================="
        echo "  SUCCESS: Manager-Ampere is active and running!"
        echo "  Status:  sudo systemctl status manger-ampere"
        echo "  Logs:    journalctl -u manger-ampere -f"
        echo "=================================================================="
    else
        echo "WARNING: Service failed to start. Check logs: journalctl -u manger-ampere -n 20"
    fi
else
    echo "=================================================================="
    echo "  SUCCESS: Host environment is 100% prepared!"
    echo "  - PostgreSQL 16 & pgvector: Active"
    echo "  - Database '${DB_NAME}': Configured"
    echo "  - Systemd service 'manger-ampere': Enabled"
    echo "  - Awaiting first binary deployment from GitLab CI/CD."
    echo "=================================================================="
fi
