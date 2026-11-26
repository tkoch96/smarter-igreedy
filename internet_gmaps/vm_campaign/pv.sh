#!/bin/bash
# pv.sh <region> ssh '<cmd>' | put <local> <remote> | get <remote> <local>
D=$(dirname $0); IP=$(awk -v r=$1 '$1==r{print $3}' $D/vms.txt)
O="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=20 -i $HOME/.ssh/id_ed25519"
case $2 in ssh) ssh $O ubuntu@$IP "$3";; put) scp $O "$3" "ubuntu@$IP:$4";; get) scp $O "ubuntu@$IP:$3" "$4";; esac
