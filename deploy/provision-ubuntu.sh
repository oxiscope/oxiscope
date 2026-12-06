#!/usr/bin/env bash
# Reproducible Ubuntu 24.04 production provisioning script for Oxiscope (Hetzner / GCP).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

BINARY_PATH=""
DOMAIN=""
LETSENCRYPT_EMAIL=""
TLS_IP=""
HTTP_SLOTS="${OXISCOPE_MAX_CONCURRENT_HTTP_INGESTS:-128}"
DECODE_SLOTS="${OXISCOPE_MAX_CONCURRENT_DECODES:-32}"
SKIP_UFW=0

usage() {
    cat <<'EOF'
Usage: provision-ubuntu.sh [options]

Options:
  --binary <PATH>             Path to linux oxiscope release binary (or reuse /usr/local/bin/oxiscope)
  --domain <HOST>             Public domain name (with --letsencrypt-email or self-signed SAN)
  --letsencrypt-email <MAIL>  Obtain/renew Let's Encrypt certificate via certbot (requires --domain)
  --tls-ip <IPV4>             Generate ECDSA P-256 Root CA + IP-SAN leaf certificate for raw IP HTTPS
  --http-slots <N>            OXISCOPE_MAX_CONCURRENT_HTTP_INGESTS (default: 128)
  --decode-slots <N>          OXISCOPE_MAX_CONCURRENT_DECODES (default: 32)
  --skip-ufw                  Skip configuring UFW firewall rules
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --binary)
            BINARY_PATH="${2:?missing --binary value}"
            shift 2
            ;;
        --domain)
            DOMAIN="${2:?missing --domain value}"
            shift 2
            ;;
        --letsencrypt-email)
            LETSENCRYPT_EMAIL="${2:?missing --letsencrypt-email value}"
            shift 2
            ;;
        --tls-ip)
            TLS_IP="${2:?missing --tls-ip value}"
            shift 2
            ;;
        --http-slots)
            HTTP_SLOTS="${2:?missing --http-slots value}"
            shift 2
            ;;
        --decode-slots)
            DECODE_SLOTS="${2:?missing --decode-slots value}"
            shift 2
            ;;
        --skip-ufw)
            SKIP_UFW=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

if [[ $EUID -ne 0 ]]; then
    echo "provision-ubuntu.sh must be run as root" >&2
    exit 1
fi

if [[ -n "$DOMAIN" && -n "$TLS_IP" ]]; then
    echo "Specify either --domain or --tls-ip, not both" >&2
    exit 2
fi
if [[ -z "$DOMAIN" && -z "$TLS_IP" ]]; then
    echo "Specify either --domain <host> or --tls-ip <ipv4>" >&2
    exit 2
fi
if [[ -n "$LETSENCRYPT_EMAIL" && -z "$DOMAIN" ]]; then
    echo "--letsencrypt-email requires --domain" >&2
    exit 2
fi

export DEBIAN_FRONTEND=noninteractive
APT_PACKAGES=(nginx sqlite3 openssl ufw curl)
if [[ -n "$LETSENCRYPT_EMAIL" ]]; then
    APT_PACKAGES+=(certbot python3-certbot-nginx)
fi
apt-get update -qq
apt-get install -y -qq "${APT_PACKAGES[@]}"

if [[ -n "$BINARY_PATH" ]]; then
    install -m 0755 "$BINARY_PATH" /usr/local/bin/oxiscope
elif [[ ! -x /usr/local/bin/oxiscope ]]; then
    echo "Missing --binary and /usr/local/bin/oxiscope does not exist" >&2
    exit 1
fi

install -m 0755 "$SCRIPT_DIR/backup-sqlite.sh" /usr/local/bin/oxiscope-backup
install -d -m 0700 /etc/oxiscope /etc/oxiscope/tls /var/backups/oxiscope

if [[ -n "$DOMAIN" ]]; then
    SERVER_NAME="$DOMAIN"
    BASE_URL="https://$DOMAIN"
else
    SERVER_NAME="$TLS_IP"
    BASE_URL="https://$TLS_IP"
fi

cat > /etc/oxiscope/oxiscope.env <<EOF
OXISCOPE_HOST=127.0.0.1
PORT=8080
OXISCOPE_BASE_URL=${BASE_URL}
OXISCOPE_MAX_CONCURRENT_HTTP_INGESTS=${HTTP_SLOTS}
OXISCOPE_MAX_CONCURRENT_DECODES=${DECODE_SLOTS}
EOF
chmod 0600 /etc/oxiscope/oxiscope.env

install -m 0644 "$SCRIPT_DIR/systemd/oxiscope.service" /etc/systemd/system/oxiscope.service
systemctl daemon-reload
systemctl stop oxiscope || true

# Initialize database & project credentials under DynamicUser ownership.
systemd-run --pipe --wait \
    -p DynamicUser=yes \
    -p StateDirectory=oxiscope \
    -p StateDirectoryMode=0700 \
    -p UMask=0077 \
    -E OXISCOPE_BASE_URL="$BASE_URL" \
    /usr/local/bin/oxiscope --data-dir /var/lib/oxiscope config > /root/oxiscope-credentials.json
chmod 0600 /root/oxiscope-credentials.json

systemctl enable --now oxiscope

for _ in $(seq 1 30); do
    if curl -fsS http://127.0.0.1:8080/health/ready >/dev/null 2>&1; then
        break
    fi
    sleep 0.25
done
curl -fsS http://127.0.0.1:8080/health/ready >/dev/null

generate_self_signed_ca_and_leaf() {
    local san_entry="$1"
    local cn="$2"
    local tls_dir="/etc/oxiscope/tls"
    local ext_tmp
    ext_tmp="$(mktemp)"

    cat > "$ext_tmp" <<EOF
[ca_ext]
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign, cRLSign
subjectKeyIdentifier = hash

[leaf_ext]
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature
extendedKeyUsage = serverAuth
subjectAltName = ${san_entry}
EOF

    if [[ ! -f "$tls_dir/ca.key" || ! -f "$tls_dir/ca.crt" ]]; then
        openssl ecparam -name prime256v1 -genkey -noout -out "$tls_dir/ca.key"
        chmod 0600 "$tls_dir/ca.key"
        openssl req -new -x509 -sha256 -days 3650 \
            -key "$tls_dir/ca.key" \
            -subj "/CN=Oxiscope Private Root CA" \
            -extensions ca_ext -config <(cat /etc/ssl/openssl.cnf "$ext_tmp") \
            -out "$tls_dir/ca.crt"
        chmod 0644 "$tls_dir/ca.crt"
    fi

    openssl ecparam -name prime256v1 -genkey -noout -out "$tls_dir/server.key"
    chmod 0600 "$tls_dir/server.key"
    openssl req -new -sha256 -key "$tls_dir/server.key" -subj "/CN=${cn}" -out "$tls_dir/server.csr"
    openssl x509 -req -sha256 -days 365 \
        -in "$tls_dir/server.csr" \
        -CA "$tls_dir/ca.crt" \
        -CAkey "$tls_dir/ca.key" \
        -CAcreateserial \
        -extensions leaf_ext -extfile "$ext_tmp" \
        -out "$tls_dir/server.crt"
    chmod 0644 "$tls_dir/server.crt"
    rm -f "$tls_dir/server.csr" "$ext_tmp"
}

render_nginx_conf() {
    local ssl_cert="$1"
    local ssl_key="$2"
    sed \
        -e "s|__SERVER_NAME__|${SERVER_NAME}|g" \
        -e "s|__SSL_CERT__|${ssl_cert}|g" \
        -e "s|__SSL_KEY__|${ssl_key}|g" \
        "$SCRIPT_DIR/nginx/oxiscope.conf.template" > /etc/nginx/sites-available/oxiscope.conf
    ln -sfn /etc/nginx/sites-available/oxiscope.conf /etc/nginx/sites-enabled/oxiscope.conf
    rm -f /etc/nginx/sites-enabled/default
    nginx -t
    systemctl enable --now nginx
    systemctl reload nginx
}

if [[ -n "$LETSENCRYPT_EMAIL" ]]; then
    # Issue bootstrap self-signed cert so Nginx passes syntax check before ACME HTTP-01 challenge.
    generate_self_signed_ca_and_leaf "DNS:${DOMAIN}" "$DOMAIN"
    render_nginx_conf "/etc/oxiscope/tls/server.crt" "/etc/oxiscope/tls/server.key"
    mkdir -p /var/www/html
    certbot certonly --webroot -w /var/www/html -n --agree-tos \
        -m "$LETSENCRYPT_EMAIL" -d "$DOMAIN"
    render_nginx_conf "/etc/letsencrypt/live/${DOMAIN}/fullchain.pem" "/etc/letsencrypt/live/${DOMAIN}/privkey.pem"
elif [[ -n "$DOMAIN" ]]; then
    generate_self_signed_ca_and_leaf "DNS:${DOMAIN}" "$DOMAIN"
    render_nginx_conf "/etc/oxiscope/tls/server.crt" "/etc/oxiscope/tls/server.key"
else
    generate_self_signed_ca_and_leaf "IP:${TLS_IP}" "$TLS_IP"
    render_nginx_conf "/etc/oxiscope/tls/server.crt" "/etc/oxiscope/tls/server.key"
fi

cat > /etc/cron.d/oxiscope-backup <<'EOF'
15 3 * * * root /usr/local/bin/oxiscope-backup >/var/log/oxiscope-backup.log 2>&1
EOF
chmod 0644 /etc/cron.d/oxiscope-backup

if [[ "$SKIP_UFW" -eq 0 ]]; then
    ufw allow 22/tcp >/dev/null
    ufw allow 80/tcp >/dev/null
    ufw allow 443/tcp >/dev/null
    ufw --force enable >/dev/null
fi

echo "Provisioning complete: ${BASE_URL}"
