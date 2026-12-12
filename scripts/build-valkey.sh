#!/bin/sh
set -eu
# No service is started by this script. Keep upstream sources and binaries out of Git.
tree=work/ref/valkey
if [ ! -d "$tree" ]; then
  mkdir -p work/ref
  git clone --quiet --depth 1 --branch 8.1.13 https://github.com/valkey-io/valkey.git "$tree"
fi
test "$(git -C "$tree" rev-parse HEAD)" = 24276984103ce0a72b004a71d921a53553adbc9d
git -C "$tree" diff --exit-code HEAD -- src deps
make -C "$tree" -j2 MALLOC=libc OPTIMIZATION=-O1 valkey-server
case "$(uname -s)" in
  Darwin) cc -O2 -I"$tree/src" -dynamiclib -o work/ref/pipe.so studies/pipe.c ;;
  Linux) cc -O2 -I"$tree/src" -shared -fPIC -o work/ref/pipe.so studies/pipe.c ;;
  *) echo 'Use a Unix socket on this platform' ;;
esac
"$tree/src/valkey-server" --version
