#!/bin/bash
# on the VM: wait for cloud-init, make sure scamper is there, build zmap 4 from source
export DEBIAN_FRONTEND=noninteractive
for i in $(seq 60); do [ -f ~/READY ] && break; sleep 5; done
which scamper >/dev/null || (sudo apt-get update -y; sudo apt-get install -y scamper ethtool bc) >/dev/null 2>&1
if [ ! -x ~/zmap4/src/zmap ]; then
  sudo apt-get install -y build-essential cmake git libgmp-dev gengetopt libjson-c-dev flex byacc libunistring-dev libjudy-dev libpcap-dev >/dev/null 2>&1
  cd ~ && git clone -q https://github.com/zmap/zmap zmap4 && cd zmap4 && sudo cmake . >/dev/null 2>&1 && sudo make -j2 >/dev/null 2>&1
fi
echo "scamper $(which scamper) zmap $(~/zmap4/src/zmap --version 2>&1 | head -1) conntrack $(ethtool -S ens5 | awk '/conntrack_allowance_available/{print $2}')"
