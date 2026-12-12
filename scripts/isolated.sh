#!/bin/bash
# Linux, on a disposable CI runner. Only the namespace setup needs privilege.
set -euo pipefail
workdir=$(mktemp -d "$RUNNER_TEMP/replica.XXXXXXXX")
mkdir "$workdir/home" "$workdir/empty"
python -m venv "$workdir/venv"
"$workdir/venv/bin/python" -m pip install --no-index --no-deps dist/*.whl
cp scripts/isolated.py "$workdir/check.py"
cd "$workdir/empty"
sudo -n unshare --net -- setpriv --reuid="$(id -u)" --regid="$(id -g)" --clear-groups --no-new-privs \
  env -i HOME="$workdir/home" PATH="/usr/bin:/bin" LANG=C.UTF-8 \
  "$workdir/venv/bin/python" -I -B "$workdir/check.py"
