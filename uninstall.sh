#!/usr/bin/env bash
# Remove ssdf installations made by install.sh. Run with sudo
# (chmod +x uninstall.sh first):
#   sudo ./uninstall.sh [instance]   # no name -> "default"
#   sudo ./uninstall.sh --all        # every instance under /opt/ssdf
# Removes the instance folder and the /usr/local/bin symlinks pointing to it
# (symlinks owned by another installation are left alone).
# The python-psycopg package is left in place; remove it separately if needed:
#   sudo pacman -Rs python-psycopg
set -euo pipefail

ALL=0
INSTANCE=default
for arg in "$@"; do
	case "$arg" in
		--all) ALL=1 ;;
		-*) echo "unknown option: $arg" >&2; exit 1 ;;
		*) INSTANCE="$arg" ;;
	esac
done
case "$INSTANCE" in
	''|*[!A-Za-z0-9_-]*) echo "invalid instance name: '$INSTANCE' (allowed: A-Z a-z 0-9 _ -)" >&2; exit 1 ;;
esac

remove_instance() {
	local dir=$1 script link
	for script in ssdf.py ssdf_admin_clean_err_tail.py; do
		link="/usr/local/bin/$script"
		if [ -L "$link" ] && [ "$(readlink -f "$link" 2>/dev/null)" = "$dir/$script" ]; then
			rm -f "$link"
		fi
	done
	rm -rf "$dir"
	echo "removed: $dir (+ its /usr/local/bin symlinks, if any)"
}

if [ "$ALL" = 1 ]; then
	if [ -d /opt/ssdf ]; then
		for dir in /opt/ssdf/*/; do
			if [ -d "$dir" ]; then remove_instance "${dir%/}"; fi
		done
	fi
	rm -rf /opt/ssdf
	rm -f /usr/local/bin/ssdf.py /usr/local/bin/ssdf_admin_clean_err_tail.py
else
	remove_instance "/opt/ssdf/$INSTANCE"
fi

# artifacts of earlier installer versions (flat /opt/ssdf layout, old names)
rm -f /opt/ssdf/ssdf.py /opt/ssdf/ssdf_admin_clean_err_tail.py
# legacy flat test dir — but not an instance that happens to be named "test"
if [ ! -f /opt/ssdf/test/ssdf.py ]; then rm -rf /opt/ssdf/test; fi
rm -f /usr/local/bin/ssdf /usr/local/bin/ssdf_admin_clean_err_tail /usr/local/bin/ssdf-admin /usr/local/bin/ssdf-test
rm -f /etc/profile.d/ssdf.sh
