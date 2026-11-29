#!/usr/bin/env bash
# Provision the M1 remote cluster on Linode, push the lab, and start the cluster role.
# THIS CREATES BILLED RESOURCES. They keep costing money until: bash lab/linode/destroy.sh
#
#   ZB_ALLOW_CIDR=198.51.100.23/32 bash lab/linode/provision.sh
#
# What it creates:
# - a Cloud Firewall that drops all inbound traffic except TCP 22, 8081, 9092, 9100 and 9404
#   from ZB_ALLOW_CIDR (your laptop's public IP). Kafka is PLAINTEXT in M1, so the firewall
#   is the only thing keeping it private. No tunnel: tailscaled or sshd encryption on the
#   broker host would add CPU to the very node being measured.
# - a Dedicated CPU Linode (no CPU sharing, so steal should stay at 0) running Ubuntu 24.04
#   with Docker from the Ubuntu archive, and the lab under /opt/zbencher.
#
# Settings (env): ZB_LINODE_REGION (default us-ord), ZB_LINODE_TYPE (default
# g6-dedicated-2: 2 dedicated vCPUs, 4 GB), ZB_LINODE_LABEL (default zbencher-m1),
# ZB_SSH_PUBKEY (default ~/.ssh/id_ed25519.pub). Needs linode-cli configured with a token.
set -euo pipefail

: "${ZB_ALLOW_CIDR:?set ZB_ALLOW_CIDR to your public IPv4 as a /32, e.g. 198.51.100.23/32}"
case "$ZB_ALLOW_CIDR" in
  */32) ;;
  *) echo "FAIL: ZB_ALLOW_CIDR must be a single address (/32), got $ZB_ALLOW_CIDR" >&2; exit 1 ;;
esac
REGION=${ZB_LINODE_REGION:-us-ord}
TYPE=${ZB_LINODE_TYPE:-g6-dedicated-2}
LABEL=${ZB_LINODE_LABEL:-zbencher-m1}
PUBKEY=${ZB_SSH_PUBKEY:-$HOME/.ssh/id_ed25519.pub}
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)

[ -f "$PUBKEY" ] || { echo "FAIL: no SSH public key at $PUBKEY (set ZB_SSH_PUBKEY)" >&2; exit 1; }
[ -f "$repo/lab/agents/jmx_prometheus_javaagent.jar" ] || { echo "FAIL: run bash lab/fetch-agents.sh first" >&2; exit 1; }
if linode-cli linodes list --label "$LABEL" --text --no-headers --format id | grep -q .; then
  echo "FAIL: a Linode labelled $LABEL already exists (destroy it, or set ZB_LINODE_LABEL)" >&2
  exit 1
fi

rules=$(printf '[{"label":"zbencher-observer","action":"ACCEPT","protocol":"TCP","ports":"22,8081,9092,9100,9404","addresses":{"ipv4":["%s"]}}]' "$ZB_ALLOW_CIDR")
echo "+ linode-cli firewalls create --label $LABEL --rules.inbound_policy DROP --rules.outbound_policy ACCEPT --rules.inbound '$rules'"
fw=$(linode-cli firewalls create --label "$LABEL" --rules.inbound_policy DROP \
  --rules.outbound_policy ACCEPT --rules.inbound "$rules" --text --no-headers --format id)
echo "firewall $fw"

# Key-only login: the root password is random and never stored or shown.
rootpw=$(openssl rand -base64 32)
echo "+ linode-cli linodes create --label $LABEL --region $REGION --type $TYPE --image linode/ubuntu24.04 --firewall_id $fw --authorized_keys <$PUBKEY>"
id=$(linode-cli linodes create --label "$LABEL" --region "$REGION" --type "$TYPE" \
  --image linode/ubuntu24.04 --firewall_id "$fw" --root_pass "$rootpw" \
  --authorized_keys "$(cat "$PUBKEY")" --booted true --text --no-headers --format id)
unset rootpw
echo "linode $id"

for _ in $(seq 90); do
  status=$(linode-cli linodes view "$id" --text --no-headers --format status)
  [ "$status" = running ] && break
  sleep 5
done
[ "$status" = running ] || { echo "FAIL: linode $id is $status after 450 s" >&2; exit 1; }
ip=$(linode-cli linodes view "$id" --text --no-headers --format ipv4 | awk '{print $1}')
echo "linode $id running at $ip"

ssh_() { ssh -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 "root@$ip" "$@"; }
for _ in $(seq 30); do ssh_ true 2>/dev/null && break; sleep 5; done

echo "+ install docker.io and docker-compose-v2 from the Ubuntu archive"
ssh_ 'export DEBIAN_FRONTEND=noninteractive; apt-get update -q && apt-get install -yq docker.io docker-compose-v2 rsync && systemctl enable --now docker'

echo "+ rsync lab/aio lab/agents telemetry -> root@$ip:/opt/zbencher/"
ssh_ mkdir -p /opt/zbencher/lab
rsync -a "$repo/lab/aio" "$repo/lab/agents" "root@$ip:/opt/zbencher/lab/"
rsync -a "$repo/telemetry" "root@$ip:/opt/zbencher/"

echo "+ ssh root@$ip ZB_ROLE=cluster ZB_ADVERTISED_HOST=$ip bash /opt/zbencher/lab/aio/up.sh"
ssh_ "ZB_ROLE=cluster ZB_ADVERTISED_HOST=$ip bash /opt/zbencher/lab/aio/up.sh"

cat <<EOF

ok: cluster running on $LABEL ($ip, $TYPE in $REGION).
Next, on this laptop (the generator runs next to the observer, ADR-0003):
  ZB_ROLE=load ZB_REMOTE_HOST=$ip bash lab/aio/up.sh
  ZB_LINODE_HOST=$ip bash scripts/observe.sh --test tests/m1-datagen.yaml --target targets/linode.yaml
When done (stops the billing):
  bash lab/linode/destroy.sh
EOF
