#!/usr/bin/env bash
set -euo pipefail

echo "=== [TokenGate] Applying Linux Kernel & File Descriptor Tuning (SPEC.md 1.5) ==="

# 1. File descriptor limits (65,535+ for high-concurrency SSE sockets)
sudo tee /etc/security/limits.d/99-tokengate.conf >/dev/null <<'EOF'
* soft nofile 65535
* hard nofile 65535
root soft nofile 65535
root hard nofile 65535
EOF

# 2. TCP / Socket sysctl tuning
sudo tee /etc/sysctl.d/99-tokengate.conf >/dev/null <<'EOF'
net.core.somaxconn = 65535
net.ipv4.tcp_max_syn_backlog = 65535
net.ipv4.ip_local_port_range = 1024 65535
net.ipv4.tcp_tw_reuse = 1
net.core.netdev_max_backlog = 16384
EOF

sudo sysctl --system >/dev/null
ulimit -n 65535 || true

echo "=== Verified Active Kernel Settings ==="
sysctl net.core.somaxconn net.ipv4.tcp_max_syn_backlog net.ipv4.ip_local_port_range net.ipv4.tcp_tw_reuse net.core.netdev_max_backlog
echo "ulimit -n = $(ulimit -n)"
