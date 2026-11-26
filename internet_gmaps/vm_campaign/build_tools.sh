#!/bin/bash
cd ~; 
[ -x /usr/local/bin/yarrp ] || (git clone -q https://github.com/cmand/yarrp && cd yarrp && ./bootstrap >/dev/null 2>&1 && ./configure >/dev/null 2>&1 && make -j2 >/dev/null 2>&1 && sudo make install >/dev/null 2>&1); which yarrp || echo "yarrp BUILD FAILED"
[ -x ~/FlashRoute/build/flashroute ] || (git clone -q https://github.com/lambdahuang/FlashRoute && cd FlashRoute && mkdir -p build && cd build && cmake .. >/dev/null 2>&1 && make -j2 flashroute 2>&1 | tail -3); ls ~/FlashRoute/build/flashroute || echo "flashroute BUILD FAILED"
