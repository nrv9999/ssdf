#!/usr/bin/env bash
# Install the ssdf Python scripts into /opt/ssdf/<instance> as executable .py
# files (shebang #!/usr/bin/env python3 + exec bit), so they run directly:
#   /opt/ssdf/default/ssdf.py --reload-mode complete
# Several installations (instances) can coexist, each with its own default
# connection in ssdf.toml next to the scripts. No instance name -> "default".
# The database is NOT touched: apply framework/install.sql and example/install.sql
# via psql yourself (see README).
# Requires psycopg (v3) for Python 3.11+ (tomllib). Run with sudo
# (chmod +x install.sh first):
#   sudo ./install.sh [instance] [--path] [--dbname X --host Y --port N --user U]
#
# --path : symlink THIS instance's scripts into /usr/local/bin as ssdf.py and
#          ssdf_admin_clean_err_tail.py (on PATH in any shell, fish included).
#          Only ONE installation can own these symlinks: --path is refused while
#          another instance owns them. Other instances run from their own folder:
#          cd /opt/ssdf/<instance> && ./ssdf.py ...
#          Without --path, symlinks pointing to THIS instance are removed.
# Connection flags write <instance>/ssdf.toml (the default connection for the
# launcher) non-interactively. Without flags the installer ASKS for dbname,
# host, port, user on a TTY: Enter skips a value (current one shown in brackets
# is kept), skipping everything keeps the existing ssdf.toml or copies the
# commented template framework/python/ssdf.toml. Non-TTY stdin skips the step.
# Edit ssdf.toml by hand anytime.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
INSTANCE=default
WITH_PATH=0
DBNAME="" CONN_HOST="" CONN_PORT="" CONN_USER=""
POSITIONAL=""
while [ $# -gt 0 ]; do
	case "$1" in
		--path) WITH_PATH=1 ;;
		--dbname) DBNAME="${2:?--dbname needs a value}"; shift ;;
		--host) CONN_HOST="${2:?--host needs a value}"; shift ;;
		--port) CONN_PORT="${2:?--port needs a value}"; shift ;;
		--user) CONN_USER="${2:?--user needs a value}"; shift ;;
		-*) echo "unknown option: $1" >&2; exit 1 ;;
		*)
			if [ -n "$POSITIONAL" ]; then echo "unexpected argument: $1" >&2; exit 1; fi
			POSITIONAL="$1" ;;
	esac
	shift
done
if [ -n "$POSITIONAL" ]; then INSTANCE="$POSITIONAL"; fi
case "$INSTANCE" in
	''|*[!A-Za-z0-9_-]*) echo "invalid instance name: '$INSTANCE' (allowed: A-Z a-z 0-9 _ -)" >&2; exit 1 ;;
esac
if [ -n "$CONN_PORT" ]; then
	case "$CONN_PORT" in
		*[!0-9]*) echo "invalid --port: $CONN_PORT" >&2; exit 1 ;;
	esac
fi

DEST="/opt/ssdf/$INSTANCE"
SCRIPTS="ssdf.py ssdf_admin_clean_err_tail.py"

# only one installation may own the /usr/local/bin symlinks — check before installing
if [ "$WITH_PATH" = 1 ]; then
	for script in $SCRIPTS; do
		link="/usr/local/bin/$script"
		if [ -e "$link" ] || [ -L "$link" ]; then
			target=$(readlink -f "$link" 2>/dev/null || true)
			if [ "$target" != "$DEST/$script" ]; then
				echo "error: $link already points to $target" >&2
				echo "only one installation can own the /usr/local/bin symlinks; uninstall that instance first or run without --path" >&2
				exit 1
			fi
		fi
	done
fi

install -d "$DEST/test/example"
install -m 755 "$ROOT/framework/python/ssdf.py" "$DEST/ssdf.py"
install -m 755 "$ROOT/framework/python/ssdf_admin_clean_err_tail.py" "$DEST/ssdf_admin_clean_err_tail.py"
install -m 644 "$ROOT/framework/python/ssdf_conn.py" "$DEST/ssdf_conn.py"
install -m 755 "$ROOT/example/test/python/all_execs.py" "$DEST/test/example/all_execs.py"

# default connection config: flags write it; without flags ask on a TTY
# (Enter skips), then keep existing / copy the template when nothing is set
CFG="$DEST/ssdf.toml"
toml_str() { local s=$1; s=${s//\\/\\\\}; s=${s//\"/\\\"}; printf '"%s"' "$s"; }
cfg_val() { sed -n 's/^'"$1"' = "\{0,1\}\([^"#]*\)"\{0,1\}[[:space:]]*$/\1/p' "$CFG" 2>/dev/null | head -n1 || true; }
write_cfg() {
	{
		echo "# Default connection for this ssdf installation (CLI flags override)."
		echo "[connection]"
		if [ -n "$DBNAME" ]; then echo "dbname = $(toml_str "$DBNAME")"; fi
		if [ -n "$CONN_HOST" ]; then echo "host = $(toml_str "$CONN_HOST")"; fi
		if [ -n "$CONN_PORT" ]; then echo "port = $CONN_PORT"; fi
		if [ -n "$CONN_USER" ]; then echo "user = $(toml_str "$CONN_USER")"; fi
	} > "$CFG"
}
FLAGS_GIVEN=0
if [ -n "$DBNAME$CONN_HOST$CONN_PORT$CONN_USER" ]; then FLAGS_GIVEN=1; fi
ASKED=0
if [ "$FLAGS_GIVEN" = 0 ] && [ -t 0 ]; then
	echo "Default connection for '$INSTANCE' (Enter = skip, current value in brackets):"
	cur=$(cfg_val dbname); read -r -p "  dbname${cur:+ [$cur]}: " ans || ans=""
	if [ -n "$ans" ]; then DBNAME=$ans; ASKED=1; elif [ -n "$cur" ]; then DBNAME=$cur; fi
	cur=$(cfg_val host); read -r -p "  host${cur:+ [$cur]}: " ans || ans=""
	if [ -n "$ans" ]; then CONN_HOST=$ans; ASKED=1; elif [ -n "$cur" ]; then CONN_HOST=$cur; fi
	cur=$(cfg_val port); read -r -p "  port${cur:+ [$cur]}: " ans || ans=""
	if [ -n "$ans" ]; then CONN_PORT=$ans; ASKED=1; elif [ -n "$cur" ]; then CONN_PORT=$cur; fi
	cur=$(cfg_val user); read -r -p "  user${cur:+ [$cur]}: " ans || ans=""
	if [ -n "$ans" ]; then CONN_USER=$ans; ASKED=1; elif [ -n "$cur" ]; then CONN_USER=$cur; fi
	if [ -n "$CONN_PORT" ]; then
		case "$CONN_PORT" in
			*[!0-9]*) echo "invalid port: $CONN_PORT" >&2; exit 1 ;;
		esac
	fi
fi
if [ "$FLAGS_GIVEN" = 1 ]; then
	write_cfg
elif [ -n "$DBNAME$CONN_HOST$CONN_PORT$CONN_USER" ]; then
	if [ "$ASKED" = 1 ] || [ ! -f "$CFG" ]; then write_cfg; fi
elif [ ! -f "$CFG" ]; then
	install -m 644 "$ROOT/framework/python/ssdf.toml" "$CFG"
fi

for script in $SCRIPTS; do
	link="/usr/local/bin/$script"
	if [ "$WITH_PATH" = 1 ]; then
		ln -sf "$DEST/$script" "$link"
	elif [ -L "$link" ] && [ "$(readlink -f "$link" 2>/dev/null)" = "$DEST/$script" ]; then
		rm -f "$link"
	fi
done

# artifacts of earlier installer versions (flat /opt/ssdf layout, old names)
rm -f /opt/ssdf/ssdf.py /opt/ssdf/ssdf_admin_clean_err_tail.py /opt/ssdf/ssdf_conn.py
# legacy flat test dir — but not an instance that happens to be named "test"
if [ ! -f /opt/ssdf/test/ssdf.py ]; then rm -rf /opt/ssdf/test; fi
rm -f /usr/local/bin/ssdf /usr/local/bin/ssdf_admin_clean_err_tail /usr/local/bin/ssdf-admin /usr/local/bin/ssdf-test
rm -f /etc/profile.d/ssdf.sh

echo "installed: $DEST (executable .py)"
if [ "$WITH_PATH" = 1 ]; then
	echo "from any folder: $SCRIPTS (symlinks in /usr/local/bin)"
else
	echo "run: cd $DEST && ./ssdf.py ... (--path to call it from any folder)"
fi
echo "default connection: $CFG"
echo "test: $DEST/test/example/all_execs.py [--no-reset]"
echo "database: apply framework/install.sql and example/install.sql via psql (see README)"
