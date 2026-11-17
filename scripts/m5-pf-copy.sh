#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/m5-pf-copy.sh
# PURPOSE: Add (and later remove) pf rules that send one external host to a copy node on loopback:
#          an rdr rule and a pass rule in anchor mrgd-fedora, plus the rdr-anchor reference in the main
#          translation rules when it is missing. Only adds rules; never flushes; never touches the
#          table fedora or its filler. A full backup of the rules and the table size is written first;
#          down removes exactly the added lines and proves that the rules equal the backup.
# DEPENDENCIES: sh, sudo, pfctl, sockstat, awk, grep, sort, sha256, wc, diff, date
# PUBLIC_API: script  m5-pf-copy.sh up|down|status
#             env: PF_FROM (one IPv4 host), PF_DST (public addr:port), PF_COPY_PORT (copy node loopback port),
#                  PF_BACKUP_DIR (default /var/tmp/mrgd-dev)
#             status prints "PF verdict=PASS|FAIL ..."; rc 0 PASS, 1 FAIL, 2 usage or refusal
# END_AI_HEADER

# m5-pf-copy.sh up|down|status
#   up      back up, then add: rdr from PF_FROM to PF_DST -> 127.0.0.1:PF_COPY_PORT and the matching pass
#   down    remove exactly those lines and compare the rules with the backup taken by up
#   status  PF verdict=PASS when both rules point at the copy port and the table fedora size equals the
#           size recorded at backup time
set -u
umask 077
ANCHOR=mrgd-fedora
TABLE=fedora
BDIR=${PF_BACKUP_DIR:-/var/tmp/mrgd-dev}
die() { echo "m5-pf-copy: $*" >&2; exit 2; }

CMD=${1:-}
case $CMD in up|down|status) ;; *) die "usage: m5-pf-copy.sh up|down|status" ;; esac
for _v in PF_FROM PF_DST PF_COPY_PORT; do
	eval "_x=\${$_v:-}"; [ -n "$_x" ] || die "$_v is required"
done

# ipv4_host:start
#   purpose: succeed when $1 is one plain dotted IPv4 host that is not 0.0.0.0, loopback or a network
#   input:   $1 address text
#   output:  none; return code
#   sideEffects: none
# ipv4_host:end
ipv4_host() {
	echo "$1" | awk -F. 'NF==4{for(i=1;i<=4;i++){if($i!~/^[0-9]+$/||$i>255)exit 1} if($1==0||$1==127)exit 1; exit 0} {exit 1}'
}
ipv4_host "$PF_FROM" || die "PF_FROM must be one plain IPv4 host (no mask, not 0.0.0.0, not loopback)"
DST_ADDR=${PF_DST%:*}; DST_PORT=${PF_DST##*:}
[ "$DST_ADDR:$DST_PORT" = "$PF_DST" ] || die "PF_DST must be addr:port"
ipv4_host "$DST_ADDR" || die "PF_DST address must be one plain IPv4 host (not loopback)"
case $DST_PORT in ''|*[!0-9]*) die "PF_DST port is not numeric" ;; esac
case $PF_COPY_PORT in ''|*[!0-9]*) die "PF_COPY_PORT is not numeric" ;; esac
[ "$DST_PORT" -ge 1 ] && [ "$DST_PORT" -le 65535 ] || die "PF_DST port out of range"
[ "$PF_COPY_PORT" -ge 1024 ] && [ "$PF_COPY_PORT" -le 65535 ] || die "PF_COPY_PORT must be 1024-65535"
[ "$PF_COPY_PORT" != 7447 ] || die "refusing target 127.0.0.1:7447: that is the live stand"

STATE="$BDIR/pf-copy-$PF_COPY_PORT.state"
RDR_RULE="rdr inet proto tcp from $PF_FROM to $DST_ADDR port = $DST_PORT -> 127.0.0.1 port $PF_COPY_PORT"
PASS_RULE="pass in quick inet proto tcp from $PF_FROM to 127.0.0.1 port = $PF_COPY_PORT flags S/SA keep state"
MAIN_RDR='rdr-anchor "mrgd-fedora" all'

# snap:start
#   purpose: read-only snapshot of every rule set involved plus the table size and content hash
#   input:   none
#   output:  sections on stdout
#   sideEffects: none (only pfctl show commands)
# snap:end
snap() {
	echo "## pfctl -sr"; sudo pfctl -sr 2>/dev/null
	echo "## pfctl -sn"; sudo pfctl -sn 2>/dev/null
	echo "## pfctl -a $ANCHOR -sr"; sudo pfctl -a "$ANCHOR" -sr 2>/dev/null
	echo "## pfctl -a $ANCHOR -sn"; sudo pfctl -a "$ANCHOR" -sn 2>/dev/null
	echo "## pfctl -a $ANCHOR -sT"; sudo pfctl -a "$ANCHOR" -sT 2>/dev/null
	echo "## $TABLE count"; sudo pfctl -a "$ANCHOR" -t "$TABLE" -T show 2>/dev/null | wc -l | tr -d ' '
	echo "## $TABLE sha"; sudo pfctl -a "$ANCHOR" -t "$TABLE" -T show 2>/dev/null | sort | sha256 -q
}
fed_count() { sudo pfctl -a "$ANCHOR" -t "$TABLE" -T show 2>/dev/null | wc -l | tr -d ' '; }

# load_anchor:start
#   purpose: load anchor rules from stdin text; the table is declared persist so its content is kept
#   input:   $1 translation lines (may be empty), $2 filter lines
#   output:  none
#   sideEffects: replaces the anchor's rule lists with the given lines (callers pass existing lines plus one change)
# load_anchor:end
load_anchor() {
	{ echo "table <$TABLE> persist"; [ -z "$1" ] || printf '%s\n' "$1"; [ -z "$2" ] || printf '%s\n' "$2"; } | sudo pfctl -a "$ANCHOR" -f - 2>&1
}
# load_main_nat:start
#   purpose: load the main translation rules (nat only, -N) from the given text
#   input:   $1 rules text
#   output:  none
#   sideEffects: replaces the main translation rules with the text (callers pass existing lines plus/minus the rdr-anchor line)
# load_main_nat:end
load_main_nat() { printf '%s\n' "$1" | sudo pfctl -N -f - 2>&1; }

has_line() { printf '%s\n' "$1" | grep -qxF -- "$2"; }

case $CMD in
up)
	[ ! -e "$STATE" ] || die "already up for port $PF_COPY_PORT (state $STATE); run down first"
	sudo -n pfctl -s info >/dev/null 2>&1 || die "pfctl not usable"
	ASR=$(sudo pfctl -a "$ANCHOR" -sr 2>/dev/null); ASN=$(sudo pfctl -a "$ANCHOR" -sn 2>/dev/null)
	MSN=$(sudo pfctl -sn 2>/dev/null)
	has_line "$ASN" "$RDR_RULE" && die "rdr rule already present"
	has_line "$ASR" "$PASS_RULE" && die "pass rule already present"
	TS=$(date -u +%Y%m%dT%H%M%SZ)
	BK="$BDIR/pf-backup-$TS.txt"
	[ ! -e "$BK" ] || die "backup file exists"
	{ snap; echo "## end snapshot"; } > "$BK" || die "cannot write backup"
	COUNT0=$(fed_count)
	echo "m5-pf-copy: backup=$BK fedora_count=$COUNT0"
	ADD_MAIN=0
	has_line "$MSN" "$MAIN_RDR" || ADD_MAIN=1
	{ echo "BACKUP=$BK"; echo "COUNT0=$COUNT0"; echo "ADD_MAIN=$ADD_MAIN"; echo "FROM=$PF_FROM"; echo "DST=$PF_DST"; } > "$STATE"
	# anchor first: rdr line after the existing translation lines, pass after the existing filter lines
	OUT=$(load_anchor "$(printf '%s\n%s' "$ASN" "$RDR_RULE" | grep -v '^$')" "$(printf '%s\n%s' "$ASR" "$PASS_RULE" | grep -v '^$')") || { echo "$OUT"; die "anchor load failed"; }
	if [ "$ADD_MAIN" = 1 ]; then
		OUT=$(load_main_nat "$(printf '%s\n%s' "$MSN" "$MAIN_RDR" | grep -v '^$')") || { echo "$OUT"; die "main rdr-anchor load failed"; }
	fi
	NOW=$(fed_count)
	[ "$NOW" = "$COUNT0" ] || { echo "m5-pf-copy: FAIL table $TABLE count changed $COUNT0 -> $NOW" >&2; exit 1; }
	echo "m5-pf-copy: up from=$PF_FROM dst=$PF_DST copy=127.0.0.1:$PF_COPY_PORT main_rdr_anchor_added=$ADD_MAIN"
	exec sh "$0" status
	;;
down)
	[ -f "$STATE" ] || die "no state for port $PF_COPY_PORT: nothing added by up"
	BK=$(sed -n 's/^BACKUP=//p' "$STATE"); COUNT0=$(sed -n 's/^COUNT0=//p' "$STATE"); ADD_MAIN=$(sed -n 's/^ADD_MAIN=//p' "$STATE")
	[ -f "$BK" ] || die "backup $BK is missing"
	ASR=$(sudo pfctl -a "$ANCHOR" -sr 2>/dev/null); ASN=$(sudo pfctl -a "$ANCHOR" -sn 2>/dev/null)
	NSR=$(printf '%s\n' "$ASR" | grep -vxF -- "$PASS_RULE"); NSN=$(printf '%s\n' "$ASN" | grep -vxF -- "$RDR_RULE")
	OUT=$(load_anchor "$(printf '%s\n' "$NSN" | grep -v '^$')" "$(printf '%s\n' "$NSR" | grep -v '^$')") || { echo "$OUT"; die "anchor load failed"; }
	if [ "$ADD_MAIN" = 1 ]; then
		MSN=$(sudo pfctl -sn 2>/dev/null | grep -vxF -- "$MAIN_RDR")
		OUT=$(load_main_nat "$MSN") || { echo "$OUT"; die "main rule load failed"; }
	fi
	TMP=$(mktemp) || exit 1
	snap > "$TMP"
	sed '/^## end snapshot$/,$d' "$BK" > "$TMP.bk"
	if diff "$TMP.bk" "$TMP" >/dev/null; then
		rm -f "$TMP" "$TMP.bk" "$STATE"
		echo "m5-pf-copy: down; rules equal backup $BK; fedora_count=$(fed_count)"
		exit 0
	fi
	echo "m5-pf-copy: FAIL rules differ from backup $BK (state kept):"; diff "$TMP.bk" "$TMP" | head -20
	rm -f "$TMP" "$TMP.bk"; exit 1
	;;
status)
	if [ ! -f "$STATE" ]; then echo "PF verdict=FAIL reason=not-up copy_port=$PF_COPY_PORT"; exit 1; fi
	COUNT0=$(sed -n 's/^COUNT0=//p' "$STATE")
	ASR=$(sudo pfctl -a "$ANCHOR" -sr 2>/dev/null); ASN=$(sudo pfctl -a "$ANCHOR" -sn 2>/dev/null)
	MSN=$(sudo pfctl -sn 2>/dev/null)
	R=absent; P=absent; M=absent
	has_line "$ASN" "$RDR_RULE" && R=present
	has_line "$ASR" "$PASS_RULE" && P=present
	has_line "$MSN" "$MAIN_RDR" && M=present
	NOW=$(fed_count)
	L=no; sockstat -4l | awk '{print $6}' | grep -qx "127.0.0.1:$PF_COPY_PORT" && L=yes
	V=FAIL
	[ "$R" = present ] && [ "$P" = present ] && [ "$M" = present ] && [ "$NOW" = "$COUNT0" ] && V=PASS
	echo "PF verdict=$V rdr=$R pass=$P main_rdr_anchor=$M target=127.0.0.1:$PF_COPY_PORT fedora_count=$NOW fedora_count_backup=$COUNT0 copy_listener=$L"
	[ "$V" = PASS ]; exit $?
	;;
esac
