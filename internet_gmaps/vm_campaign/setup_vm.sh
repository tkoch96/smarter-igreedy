#!/bin/bash
# runs on the VM: install measurement tools one by one so one missing package cannot sink the rest
export DEBIAN_FRONTEND=noninteractive
sudo apt-get update -y >/dev/null 2>&1
for p in zmap scamper yarrp masscan fping tcpdump build-essential cmake git autoconf automake libtool pkg-config libpcap-dev libboost-all-dev libgflags-dev libgoogle-glog-dev libabsl-dev python3-pip python3-venv; do
  sudo apt-get install -y $p >/dev/null 2>&1 && echo "ok $p" || echo "MISSING $p"
done
