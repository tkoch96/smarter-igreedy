#!/bin/bash
export DEBIAN_FRONTEND=noninteractive
cd ~/zmap4 && sudo cmake . >/dev/null 2>&1 && sudo make -j2 2>&1 | grep -iE " error |Built target zmap"; ~/zmap4/src/zmap --version
sudo apt-get install -y cargo >/dev/null 2>&1; cd ~; [ -d flashroute.rs ] || git clone -q https://github.com/bugenzhao/flashroute.rs; cd flashroute.rs && cargo build --release 2>&1 | tail -2; ls target/release/ | head
