#!/bin/bash
# launch.sh <region> [instance-type]   -> one tagged pilot VM with zmap + scamper; prints "region id ip"
set -e
A=~/Documents/venv312/bin/aws; R=$1; T=${2:-t4g.small}; TAG=geoloc-vm-pilot
case $T in t4g*|c6g*|c7g*) ARCH=arm64;; *) ARCH=amd64;; esac
AMI=$($A ec2 describe-images --region $R --owners 099720109477 --filters "Name=name,Values=ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-$ARCH-server-*" Name=state,Values=available --query "sort_by(Images,&CreationDate)[-1].ImageId" --output text)
$A ec2 describe-key-pairs --region $R --key-names $TAG >/dev/null 2>&1 || $A ec2 import-key-pair --region $R --key-name $TAG --public-key-material fileb://$HOME/.ssh/id_ed25519.pub >/dev/null
SG=$($A ec2 describe-security-groups --region $R --filters Name=group-name,Values=$TAG --query 'SecurityGroups[0].GroupId' --output text)
if [ "$SG" = "None" ]; then
  SG=$($A ec2 create-security-group --region $R --group-name $TAG --description "geoloc pilot: ssh from owner, icmp replies" --query GroupId --output text)
  $A ec2 authorize-security-group-ingress --region $R --group-id $SG --protocol tcp --port 22 --cidr $(curl -s https://checkip.amazonaws.com)/32 >/dev/null
  $A ec2 authorize-security-group-ingress --region $R --group-id $SG --protocol icmp --port -1 --cidr 0.0.0.0/0 >/dev/null
fi
$A ec2 authorize-security-group-ingress --region $R --group-id $SG --protocol tcp --port 22 --cidr $(curl -s https://checkip.amazonaws.com)/32 >/dev/null 2>&1 || true
UD=$(mktemp); printf '#!/bin/bash\napt-get update -y\nDEBIAN_FRONTEND=noninteractive for p in scamper ethtool bc; do apt-get install -y $p; done\ntouch /home/ubuntu/READY\n' > $UD
ID=$($A ec2 run-instances --region $R --image-id $AMI --instance-type $T --key-name $TAG --security-group-ids $SG --user-data file://$UD \
  --instance-initiated-shutdown-behavior terminate --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=$TAG}]" --query 'Instances[0].InstanceId' --output text)
$A ec2 wait instance-running --region $R --instance-ids $ID
IP=$($A ec2 describe-instances --region $R --instance-ids $ID --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)
echo "$R $ID $IP"
