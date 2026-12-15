#!/bin/sh
cd /work/muc3/runs || exit 1
ls | grep -E "M8(A2|B1|B2)-" > /tmp/m8list.txt
wc -l < /tmp/m8list.txt
tar cf /tmp/m8runs.tar -T /tmp/m8list.txt
ls -la /tmp/m8runs.tar
