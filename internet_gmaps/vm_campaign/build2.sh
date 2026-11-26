#!/bin/bash
export DEBIAN_FRONTEND=noninteractive
sudo apt-get install -y libgmp-dev gengetopt libjson-c-dev flex byacc libunistring-dev libjudy-dev libpcap-dev cmake >/dev/null 2>&1
cd ~; [ -x ~/zmap4/src/zmap ] || (git clone -q https://github.com/zmap/zmap zmap4 && cd zmap4 && cmake . >/dev/null 2>&1 && make -j2 2>&1 | tail -2); ~/zmap4/src/zmap --version
cd ~/FlashRoute 2>/dev/null && (cd build && cmake .. 2>&1 | grep -iE "error|not find|missing" | head -5; make -j2 flashroute 2>&1 | grep -E "error|Error" | head -8); ls -la ~/FlashRoute/build/flashroute 2>&1 | cut -c1-120
