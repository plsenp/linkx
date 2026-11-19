#!/bin/bash
# 生成 e2e 用的自签证书。
#
# e2e 的网关一律启用 TLS ——「TLS 只是配置里多了个字段」这句话如果不在
# 端到端里体现,那它就没被验证过:单测起的是进程内服务,看不到配置装配。
#
# 证书不入库:私钥不该进 git,而每次重新生成不影响任何断言(客户端跳过
# 验证,这里验的是链路加密与「TLS 之后协议还通」,不是 PKI)。
set -e
cd "$(dirname "$0")"

if [ -f tls/cert.pem ] && [ -f tls/key.pem ]; then
  echo "== TLS 证书已存在,跳过 =="
  exit 0
fi

mkdir -p tls

# 用配置文件而不是 -addext:macOS 自带 LibreSSL,不认识 -addext。
cat > tls/san.cnf <<'EOF'
[req]
distinguished_name = dn
x509_extensions    = v3
prompt             = no

[dn]
CN = linkx-e2e

[v3]
subjectAltName   = DNS:localhost,IP:127.0.0.1
basicConstraints = CA:TRUE
EOF

openssl req -x509 -newkey rsa:2048 \
  -keyout tls/key.pem -out tls/cert.pem \
  -days 3650 -nodes -config tls/san.cnf >/dev/null 2>&1

echo "== TLS 证书已生成 (tls/cert.pem) =="
