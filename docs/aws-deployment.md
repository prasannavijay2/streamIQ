# StreamIQ AWS EC2 Deployment Guide (Phase 15)

## 1. Target AWS Infrastructure
- **Instance:** `streamiq-server` (`m7i-flex.large`, `x86_64`, **2 vCPUs**, **8 GB RAM**)
- **Region:** `ap-southeast-2` (Sydney)
- **OS:** Ubuntu 24.04 LTS
- **Storage:** EC2 EBS volume (persistent Docker volumes live here; **terminating** the instance deletes the root EBS volume unless `DeleteOnTermination` is disabled, whereas **stopping** preserves EBS storage)
- **Cost Plan:** Uses the existing EC2 instance and AWS Free Plan credits only. Do **not** create RDS, MSK, EKS, ALB, or NAT Gateways.

---

## 2. AWS Security Group & Firewall Rules
In the **AWS EC2 Console → Security Groups**:
- **Inbound Rules (Initial Private Deployment):**
  - `TCP/22` (SSH): **Your approved public IP (`/32`) only** (never `0.0.0.0/0`).
  - Keep `80`, `443`, `8081`, `8000`, `9090`, `3000`, `8080`, `9092`, `5432`, `9101`, `9102` **closed** in the Security Group.
- **Note on Docker & UFW:** Docker manipulates `iptables` directly for ports bound to `0.0.0.0`. Therefore `docker-compose.prod.yml` binds `frontend` (`127.0.0.1:8081`), `prometheus` (`127.0.0.1:9090`), `grafana` (`127.0.0.1:3000`), and `kafka-ui` (`127.0.0.1:8080`) strictly to loopback, and leaves `backend`, `kafka`, `postgres`, `ai-worker`, and `storage-worker` internal-only.

---

## 3. Step-by-Step Deployment

### A. Connect to EC2 *(Run on Windows PowerShell)*
```powershell
ssh -i C:\path\to\your-ec2-key.pem ubuntu@<EC2_PUBLIC_IP>
```

### B. Verify Host, Docker & Configure Read-Only GitHub Deploy Key *(Run on AWS Ubuntu SSH)*
```bash
uname -a && free -h && df -h
docker --version && docker compose version && git --version

# Generate a read-only SSH deploy key for GitHub (never embed PATs in URLs)
ssh-keygen -t ed25519 -C "streamiq-aws-ec2" -f ~/.ssh/streamiq_deploy
cat ~/.ssh/streamiq_deploy.pub
# Add this public key under GitHub Repo -> Settings -> Deploy keys (read-only)

ssh-keyscan github.com >> ~/.ssh/known_hosts
GIT_SSH_COMMAND="ssh -i ~/.ssh/streamiq_deploy" git clone git@github.com:prasannavijay2/streamIQ.git ~/streamIQ
cd ~/streamIQ
```

### C. Configure Production Environment *(Run on AWS Ubuntu SSH)*
```bash
cp .env.production.example .env.production
# Generate strong passwords & Caddy hash if using public-gateway later:
docker run --rm caddy:2.8.4-alpine caddy hash-password --plaintext 'YourStrongDemoPassword'
nano .env.production   # Set POSTGRES_PASSWORD, GRAFANA_ADMIN_PASSWORD, STREAMIQ_AUTH_PASSWORD_HASH
chmod 600 .env.production
```

### D. Validate, Build & Start Stack in Mock AI Mode *(Run on AWS Ubuntu SSH)*
```bash
chmod +x scripts/deployment/*.sh
PROFILES="--profile monitoring" ./scripts/deployment/deploy.sh
```
Check resource usage:
```bash
docker stats --no-stream
```

### E. Access Frontend, Prometheus & Grafana Privately *(Run on Windows PowerShell)*
```powershell
ssh -i C:\path\to\your-ec2-key.pem -N `
  -L 8081:127.0.0.1:8081 `
  -L 9090:127.0.0.1:9090 `
  -L 3000:127.0.0.1:3000 `
  ubuntu@<EC2_PUBLIC_IP>
```
- **React Dashboard:** `http://localhost:8081`
- **Prometheus:** `http://localhost:9090`
- **Grafana:** `http://localhost:3000` (anonymous access disabled)

### F. Publish 5 Bounded Synthetic Events *(Run on AWS Ubuntu SSH)*
```bash
docker compose -f docker-compose.prod.yml --env-file .env.production --profile generator run --rm data-generator
```

---

## 4. Secure Public Access (Later Stage Only)
Do **not** open ports `80`/`443` publicly until:
1. A domain (or free DNS such as DuckDNS/nip.io) points to `<EC2_PUBLIC_IP>`.
2. `SITE_ADDRESS`, `STREAMIQ_AUTH_PASSWORD_HASH`, `CORS_ORIGINS`, and `WEBSOCKET_ALLOWED_ORIGINS` are configured in `.env.production`.
3. You start with `--profile public-gateway` (`gateway` uses Caddy automatic HTTPS + HTTP Basic Auth + Nginx rate limiting).

---

## 5. Backups, Rollback & AWS Credit Monitoring
- **PostgreSQL Backup:** `./scripts/deployment/backup.sh` (copy `./backups/*.sql.gz` off-instance via `scp` or S3; Docker volumes are not backups).
- **Kafka Limitation:** Single-broker KRaft (`replication-factor=1`, 24h/512MB retention) has no multi-AZ redundancy.
- **Rollback (preserves data):** `./scripts/deployment/rollback.sh <commit-or-tag>`
- **AWS Credits:** Monitor **AWS Billing and Cost Management → Credits / Free Tier** regularly. Stopping EC2 pauses compute charges, but EBS volumes and Elastic IPs can still consume credits.
