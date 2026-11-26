#!/bin/bash
# start one instance per size, read its connection-tracking allowance, terminate it (by id)
cd $(dirname $0); A=~/Documents/venv312/bin/aws
O="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=20 -i $HOME/.ssh/id_ed25519"
: > vms_extra.txt; for T in "$@"; do ./launch.sh us-east-1 $T | sed "s/$/ $T/" >> vms_extra.txt & done; wait; sleep 45
while read R ID IP T; do echo "$T: $(ssh -n $O ubuntu@$IP 'ethtool -S ens5 | grep conntrack_allowance_available' 2>&1)"; $A ec2 terminate-instances --region $R --instance-ids $ID --query 'TerminatingInstances[0].CurrentState.Name' --output text; done < vms_extra.txt
