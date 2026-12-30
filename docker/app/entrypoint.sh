#!/bin/sh
set -eu

DAGSTER_HOME_DIR="${DAGSTER_HOME:-/app/dagster_home}"
mkdir -p "${DAGSTER_HOME_DIR}"

# Always sync dagster.yaml into DAGSTER_HOME on container start so existing persistent
# Docker volumes pick up PostgreSQL storage (`dagster_meta`) updates automatically.
if [ -n "${POSTGRES_PASSWORD:-}" ] && [ -n "${POSTGRES_HOST:-}" ]; then
  cp -f /app/orchestration/dagster.yaml "${DAGSTER_HOME_DIR}/dagster.yaml"
else
  cp -f /app/orchestration/dagster.local.yaml "${DAGSTER_HOME_DIR}/dagster.yaml"
fi

# Enforce HTTP Basic Authentication (with WebSocket /graphql upgrade support) in front of
# dagster-webserver whenever DAGSTER_UI_PASSWORD is set.
if [ "${1:-}" = "dagster-webserver" ] && [ -n "${DAGSTER_UI_PASSWORD:-}" ]; then
  UI_USER="${DAGSTER_UI_USERNAME:-admin}"
  htpasswd -bc /etc/nginx/.htpasswd "${UI_USER}" "${DAGSTER_UI_PASSWORD}" >/dev/null 2>&1
  chown root:www-data /etc/nginx/.htpasswd
  chmod 640 /etc/nginx/.htpasswd

  cat >/etc/nginx/nginx.conf <<'EOF'
user www-data;
worker_processes 1;
pid /tmp/nginx.pid;
error_log /dev/stderr warn;

events {
    worker_connections 256;
}

http {
    access_log off;
    client_max_body_size 50m;

    map $http_upgrade $connection_upgrade {
        default upgrade;
        ''      close;
    }

    server {
        listen 0.0.0.0:3000;

        location = /server_info {
            auth_basic off;
            proxy_pass http://127.0.0.1:3001/server_info;
        }

        location / {
            auth_basic "Lakehouse Dagster";
            auth_basic_user_file /etc/nginx/.htpasswd;

            proxy_pass http://127.0.0.1:3001;
            proxy_http_version 1.1;
            proxy_set_header Host $host;
            proxy_set_header X-Real-IP $remote_addr;
            proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
            proxy_set_header X-Forwarded-Proto $scheme;
            proxy_set_header Upgrade $http_upgrade;
            proxy_set_header Connection $connection_upgrade;
            proxy_read_timeout 3600s;
            proxy_send_timeout 3600s;
        }
    }
}
EOF

  nginx
  exec dagster-webserver -h 127.0.0.1 -p 3001 -m orchestration.dagster_project.definitions
fi

exec "$@"
