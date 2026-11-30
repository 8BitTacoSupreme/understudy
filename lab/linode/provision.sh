#!/usr/bin/env bash
# Provision the M1 remote cluster on Linode, push the lab, and start the cluster role.
# THIS CREATES BILLED RESOURCES. They keep costing money until: bash lab/linode/destroy.sh
#
#   UNDERSTUDY_ALLOW_CIDR=198.51.100.23/32 bash lab/linode/provision.sh
#
# What it creates:
# - a Cloud Firewall that drops all inbound traffic except TCP 22, 8081, 9092, 9100 and 9404
#   from UNDERSTUDY_ALLOW_CIDR (your laptop's public IP). Kafka is PLAINTEXT in M1, so the firewall
#   is the only thing keeping it private. No tunnel: tailscaled or sshd encryption on the
#   broker host would add CPU to the very node being measured.
# - a Dedicated CPU Linode (no CPU sharing, so steal should stay at 0) running Ubuntu 24.04
#   with Docker from the Ubuntu archive, and the lab under /opt/understudy.
#
# Settings (env): UNDERSTUDY_LINODE_REGION (default us-ord), UNDERSTUDY_LINODE_TYPE (default
# g6-dedicated-2: 2 dedicated vCPUs, 4 GB), UNDERSTUDY_LINODE_LABEL (default understudy-m1),
# UNDERSTUDY_SSH_PUBKEY (default ~/.ssh/id_ed25519.pub). Needs linode-cli configured with a token.
set -euo pipefail

: "${UNDERSTUDY_ALLOW_CIDR:?set UNDERSTUDY_ALLOW_CIDR to your public IPv4 as a /32, e.g. 198.51.100.23/32}"
case "$UNDERSTUDY_ALLOW_CIDR" in
  */32) ;;
  *) echo "FAIL: UNDERSTUDY_ALLOW_CIDR must be a single address (/32), got $UNDERSTUDY_ALLOW_CIDR" >&2; exit 1 ;;
esac
REGION=${UNDERSTUDY_LINODE_REGION:-us-ord}
TYPE=${UNDERSTUDY_LINODE_TYPE:-g6-dedicated-2}
LABEL=${UNDERSTUDY_LINODE_LABEL:-understudy-m1}
PUBKEY=${UNDERSTUDY_SSH_PUBKEY:-$HOME/.ssh/id_ed25519.pub}
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)

[ -f "$PUBKEY" ] || { echo "FAIL: no SSH public key at $PUBKEY (set UNDERSTUDY_SSH_PUBKEY)" >&2; exit 1; }
if linode-cli linodes list --label "$LABEL" --text --no-headers --format id | grep -q .; then
  echo "FAIL: a Linode labelled $LABEL already exists (destroy it, or set UNDERSTUDY_LINODE_LABEL)" >&2
  exit 1
fi

rules=$(printf '[{"label":"understudy-observer","action":"ACCEPT","protocol":"TCP","ports":"22,8081,9092,9100,9404","addresses":{"ipv4":["%s"]}}]' "$UNDERSTUDY_ALLOW_CIDR")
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

echo "+ rsync lab/aio lab/fetch-agents.sh telemetry -> root@$ip:/opt/understudy/"
ssh_ mkdir -p /opt/understudy/lab
rsync -a "$repo/lab/aio" "$repo/lab/fetch-agents.sh" "root@$ip:/opt/understudy/lab/"
rsync -a "$repo/telemetry" "root@$ip:/opt/understudy/"
# The host downloads the jmx_exporter jar itself, checked against the pinned SHA-256, so
# the file has the host's normal permissions. The broker container runs as another uid,
# and a copy of the laptop's file can arrive 0600 and unreadable.
ssh_ bash /opt/understudy/lab/fetch-agents.sh

echo "+ ssh root@$ip UNDERSTUDY_ROLE=cluster UNDERSTUDY_ADVERTISED_HOST=$ip bash /opt/understudy/lab/aio/up.sh"
ssh_ "UNDERSTUDY_ROLE=cluster UNDERSTUDY_ADVERTISED_HOST=$ip bash /opt/understudy/lab/aio/up.sh"

cat <<EOF

ok: cluster running on $LABEL ($ip, $TYPE in $REGION).
Next, on this laptop (the generator runs next to the observer, ADR-0003):
  UNDERSTUDY_ROLE=load UNDERSTUDY_REMOTE_HOST=$ip bash lab/aio/up.sh
  UNDERSTUDY_LINODE_HOST=$ip bash scripts/observe.sh --test tests/m1-datagen.yaml --target targets/linode.yaml
When done (stops the billing):
  bash lab/linode/destroy.sh
EOF
