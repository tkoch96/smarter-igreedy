#!/bin/bash
# all.sh '<cmd>'  -> run a command on every VM in vms.txt in parallel, output prefixed by region
D=$(dirname $0); while read R ID IP; do ( $D/pv.sh $R ssh "$1" 2>&1 | sed "s/^/$R: /" ) & done < $D/vms.txt; wait
