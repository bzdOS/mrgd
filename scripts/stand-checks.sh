#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/stand-checks.sh
# PURPOSE: One-shot checks of a running Matrix homeserver stand: login of an existing account, room
#          history, own registration (rate-limit gate waited, at most 45 s) followed by deactivation,
#          the listening sockets of the service process, the panic count in its log.
# DEPENDENCIES: sh, curl, sed, grep, awk, od, tr, sort, date; sockstat; sudo only if STAND_SUDO is set
# PUBLIC_API: script [--help] (env: STAND_URL, STAND_WORK, STAND_LOGIN_USER, STAND_LOGIN_PASSWORD,
#             STAND_REG_PREFIX, STAND_PID_FILE, STAND_LOG_FILE, STAND_LISTEN_EXPECT, STAND_SOCKSTAT, MRGD_REG_TOKEN_FILE, MRGD_REG_AS,
#             STAND_SUDO); last line  CHECKS login=.. history=.. reg=.. ... panics=..
# END_AI_HEADER

# stand-checks.sh — see usage() below. No built-in host, address, account or path.
usage() {
	cat <<'USG'
Usage: stand-checks.sh [--help]
Environment:
  STAND_URL             base URL of the homeserver (default http://127.0.0.1:8448)
  STAND_WORK            work directory (default ${TMPDIR:-/tmp}/stand-work)
  STAND_LOGIN_USER      existing account used for login + history (default existing_user)
  STAND_LOGIN_PASSWORD  its password (default pw)
  STAND_REG_PREFIX      prefix of the throwaway account that is registered and deactivated
  MRGD_REG_TOKEN_FILE   the server's MATRIX_HS_REGISTRATION_TOKEN_FILE; without it reg=fail
  MRGD_REG_AS           command prefix that may write that file, e.g. "sudo -u <user>"
                        (default chk_; suffix is the UTC time)
  STAND_PID_FILE        pid file of the service process (default /var/run/service.pid)
  STAND_LOG_FILE        service log in which "panicked" lines are counted (default /var/log/service.log)
  STAND_LISTEN_EXPECT   exact set of address:port the process must listen on, space separated
                        (default "127.0.0.1:7447 127.0.0.1:8448")
  STAND_SOCKSTAT        socket listing command (default "sockstat -46l")
  STAND_SUDO            command prefix for reading pid file, log and sockets (default "sudo";
                        set to empty to run without)
Output: last line
  CHECKS login=ok|fail:<code> history=.. reg=ok|fail reg_wait_s=n user=.. deact=<code>|skip
         pid=.. listen=[..] ok|fail panics=n
USG
}
case "${1:-}" in -h|--help) usage; exit 0;; esac
. "$(dirname "$0")/register-lib.sh"
EP=${STAND_URL:-http://127.0.0.1:8448}; W=${STAND_WORK:-${TMPDIR:-/tmp}/stand-work}/chk; mkdir -p "$W"; R=$W/resp
LU=${STAND_LOGIN_USER:-existing_user}; LP=${STAND_LOGIN_PASSWORD:-pw}
SU=${STAND_SUDO-sudo}
PIDF=${STAND_PID_FILE:-/var/run/service.pid}; LOGF=${STAND_LOG_FILE:-/var/log/service.log}
EXPECT=${STAND_LISTEN_EXPECT:-"127.0.0.1:7447 127.0.0.1:8448"}; SS=${STAND_SOCKSTAT:-sockstat -46l}
api() { curl --noproxy "*" -s -m 30 -o $R -w "%{http_code}" -X "$1" -H "Content-Type: application/json" ${3:+-H "Authorization: Bearer $3"} ${2:+-d "$2"} "$EP$4"; }
jget() { sed -n "s/.*\"$1\":\"\([^\"]*\)\".*/\1/p" $R | head -1; }
c=$(api POST "{\"type\":\"m.login.password\",\"identifier\":{\"type\":\"m.id.user\",\"user\":\"$LU\"},\"password\":\"$LP\"}" "" /_matrix/client/v3/login); T=$(jget access_token)
[ "$c" = 200 ] && [ -n "$T" ] && L=ok || L=fail:$c
c=$(api GET "" "$T" /_matrix/client/v3/joined_rooms); RM=$(sed -n "s/.*\"joined_rooms\":\[\"\([^\"]*\)\".*/\1/p" $R)
RE=$(printf %s "$RM" | sed "s/!/%21/; s/:/%3A/g")
c=$(api GET "" "$T" "/_matrix/client/v3/rooms/$RE/messages?dir=b&limit=20"); grep -q "\"chunk\":\[{" $R && [ "$c" = 200 ] && H=ok || H=fail:$c
U=${STAND_REG_PREFIX:-chk_}$(date -u +%H%M%S); PW=$(od -An -N12 -tx1 /dev/urandom | tr -d " \n"); t0=$(date +%s); G=fail
while :; do
  c=$(mrgd_register "$EP" "${MRGD_REG_TOKEN_FILE:-}" "$U" "$PW" "$R")
  [ "$c" = 200 ] && { UT=$(jget access_token); G=ok; break; }
  case $c in 503|429) ;; *) break;; esac
  ms=$(sed -n "s/.*\"retry_after_ms\":\([0-9]*\).*/\1/p" $R); w=$(( ${ms:-1000}/1000 )); [ $w -ge 1 ] || w=1
  [ $(( $(date +%s)-t0+w )) -le 45 ] || break; sleep $w
done; GW=$(( $(date +%s)-t0 ))
DA=skip; if [ $G = ok ]; then
  c=$(api POST "{}" "$UT" /_matrix/client/v3/account/deactivate)
  [ "$c" = 401 ] && { s=$(jget session); c=$(api POST "{\"auth\":{\"type\":\"m.login.password\",\"identifier\":{\"type\":\"m.id.user\",\"user\":\"$U\"},\"password\":\"$PW\",\"session\":\"$s\"}}" "$UT" /_matrix/client/v3/account/deactivate); }
  DA=$c; fi
C=$($SU cat "$PIDF" 2>/dev/null)
LS=$($SU $SS | awk -v p="$C" "\$3==p{print \$6}" | sort | tr "\n" " ")
[ "$LS" = "$(printf %s "$EXPECT" | tr " " "\n" | sort | tr "\n" " ")" ] && LI=ok || LI=fail
P=$($SU grep -c "panicked" "$LOGF" 2>/dev/null)
echo "CHECKS login=$L history=$H reg=$G reg_wait_s=$GW user=$U deact=$DA pid=$C listen=[$LS] $LI panics=${P:-?}"
