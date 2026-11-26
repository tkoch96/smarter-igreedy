#!/bin/bash
# teardown.sh  -> terminate every instance listed in vms.txt (name id ip [region]), by instance id only
A=~/Documents/venv312/bin/aws
while read N ID IP R T; do [ -n "$ID" ] && $A ec2 terminate-instances --region ${R:-$N} --instance-ids $ID --query 'TerminatingInstances[0].CurrentState.Name' --output text; done < $(dirname $0)/vms.txt
