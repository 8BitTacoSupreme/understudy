#!/usr/bin/env bash
# Delete the M1 Linode and its firewall (by label), which stops the billing.
#
#   bash lab/linode/destroy.sh            # label understudy-m1, or UNDERSTUDY_LINODE_LABEL
#
# Deletion is permanent. The script lists what it will delete and asks first.
set -euo pipefail

LABEL=${UNDERSTUDY_LINODE_LABEL:-understudy-m1}
ids=$(linode-cli linodes list --label "$LABEL" --text --no-headers --format id,ipv4,status || true)
fws=$(linode-cli firewalls list --text --no-headers --format id,label | awk -v l="$LABEL" '$2 == l {print $1}')
if [ -z "$ids" ] && [ -z "$fws" ]; then
  echo "nothing labelled $LABEL"
  exit 0
fi
echo "will delete linode(s): ${ids:-none}"
echo "will delete firewall(s): ${fws:-none}"
read -r -p "type the label ($LABEL) to confirm: " answer
[ "$answer" = "$LABEL" ] || { echo "not confirmed; nothing deleted"; exit 1; }

for id in $(printf '%s\n' "$ids" | awk '{print $1}'); do
  echo "+ linode-cli linodes delete $id"
  linode-cli linodes delete "$id"
done
for fw in $fws; do
  echo "+ linode-cli firewalls delete $fw"
  linode-cli firewalls delete "$fw"
done
echo "ok: deleted"
