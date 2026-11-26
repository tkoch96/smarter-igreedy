#!/bin/bash
# launch_lz.sh <parent-region> <local-zone> <index>  -> one VM in an AWS Local Zone; prints "zone id ip region type"
set -e
A=~/Documents/venv312/bin/aws; R=$1; Z=$2; N=$3; TAG=geoloc-vm-pilot
TYPES=$(grep " $Z " $(dirname $0)/lz_types.txt | cut -d'|' -f2)
for c in $4 t3.medium c6gn.medium c7i.large c5.large c6i.large m5.large c5d.xlarge m5.xlarge; do echo " $TYPES " | grep -q " $c " && { T=$c; break; }; done
case $T in c6gn*) ARCH=arm64;; *) ARCH=amd64;; esac
AMI=$($A ec2 describe-images --region $R --owners 099720109477 --filters "Name=name,Values=ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-$ARCH-server-*" Name=state,Values=available --query 'sort_by(Images,&CreationDate)[-1].ImageId' --output text)
SG=$($A ec2 describe-security-groups --region $R --filters Name=group-name,Values=$TAG --query 'SecurityGroups[0].GroupId' --output text)
VPC=$($A ec2 describe-vpcs --region $R --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text)
SN=$($A ec2 describe-subnets --region $R --filters Name=vpc-id,Values=$VPC Name=availability-zone,Values=$Z --query 'Subnets[0].SubnetId' --output text)
if [ "$SN" = "None" ]; then SN=$($A ec2 create-subnet --region $R --vpc-id $VPC --availability-zone $Z --cidr-block 172.31.$((200+N)).0/24 --tag-specifications "ResourceType=subnet,Tags=[{Key=Name,Value=$TAG}]" --query Subnet.SubnetId --output text); fi
UD=$(mktemp); printf '#!/bin/bash\napt-get update -y\nfor p in scamper ethtool bc; do DEBIAN_FRONTEND=noninteractive apt-get install -y $p; done\ntouch /home/ubuntu/READY\n' > $UD
ID=$($A ec2 run-instances --region $R --image-id $AMI --instance-type $T --key-name $TAG --user-data file://$UD \
  --network-interfaces "DeviceIndex=0,SubnetId=$SN,AssociatePublicIpAddress=true,Groups=$SG" \
  --block-device-mappings 'DeviceName=/dev/sda1,Ebs={VolumeType=gp2,VolumeSize=8,DeleteOnTermination=true}' \
  --instance-initiated-shutdown-behavior terminate --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=$TAG}]" --query 'Instances[0].InstanceId' --output text)
$A ec2 wait instance-running --region $R --instance-ids $ID
IP=$($A ec2 describe-instances --region $R --instance-ids $ID --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)
echo "$Z $ID $IP $R $T"
