#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/stand-lift-selftest.sh
# PURPOSE: Run the stand-lift.sh gates on a copy in a temporary stand under a free loopback port;
#          the live stand is never touched.
# DEPENDENCIES: sh, sockstat, stand-lift.sh
# PUBLIC_API: script (env: STAND_WAIT)
# END_AI_HEADER

# stand-lift-selftest.sh — прогон гейтов stand-lift.sh на КОПИИ, во временном
# стенде. Живой стенд не трогается: свой STAND_HOME под mktemp, своя копия
# бинаря, свой порт на 127.0.0.1, свой pid-файл; в конце процесс снимается.
#
# Случаи:
#   a  env без ZENOH-переменных        -> поднят, порт слушает, rc=0
#   b  повторный запуск                -> no-op (гейт 1), rc=0
#   c  ZENOH_LISTEN=tcp/0.0.0.0:...    -> отказ гейта 5, rc=1
#   d  ZENOH_LISTEN=obfs/... и бинарь без кластерного слоя -> отказ гейта 4
#   s1 живой + READONLY=1 -> разрешён; s2/s3 живой без флага (или не '1') -> отказ;
#   s4/s5 READONLY=1, но курсоры в хабе / нет каталога -> отказ
#   e  HUBD_QUEUES_DIR в env, список живых путей пуст -> отказ моста (fail-safe), rc=1
#   j  HUBD-пути = копия хаба (tmp)    -> разрешено, поднят, rc=0
#   k  HUB_DIR = живой                 -> отказ, rc=1
#   l  HUB_DIR = симлинк на живой      -> отказ (realpath), rc=1
#   m  QUEUES_DIR внутри живого        -> отказ (m2: через симлинк), rc=1
#   n  список живых пуст, HUB_DIR задан -> отказ (fail-safe), rc=1
#   o  живой лежит внутри HUB_DIR      -> отказ, rc=1
#   p  QUEUES_DIR вне HUB_DIR          -> отказ, rc=1
#   q/r HUB_DIR / живой путь не существует -> отказ, rc=1
# «Живой» в этих случаях — tmp-каталог из STAND_LIVE_HUB_PATHS.
#   f  ZENOH_CONNECT без LISTEN, peer  -> отказ гейта 5 (неявный wildcard), rc=1
#   g  ZENOH_LISTEN=obfs/0.0.0.0:...   -> отказ гейта 5 (wildcard, любой протокол)
#   h  ZENOH_LISTEN=udp/[::]:...       -> отказ гейта 5 (udp/ не в белом списке)
#   Гейт 5 — белый список (LISTEN и CONNECT, поэлементно): obfs/ tls/ quic/ с
#   именованным хостом и tcp/ только на loopback; прочее — отказ с названием
#   эндпоинта:
#   z1 udp/  z2 ws/  z3 unixsock-stream/  z4 serial/  z5 vsock/  z6 неизвестная
#   схема  z7 пустой элемент  z8 tcp/ не на loopback  z9 то же в CONNECT
#   y1..y3 tls/ quic/ obfs/ на 127.0.0.1 -> гейт 5 пройден (дальше на
#   некластерном бинаре — отказ гейта 4; на кластерном SKIP)
#   w1..w5 MATRIX_HS_LISTEN: '*', '::', '[::]:p', '0:p', хост из
#   STAND_FORBIDDEN_LISTEN_HOSTS -> отказ; w6 то же значение без запрета -> поднят
#   v1..v4 ZENOH_LISTEN (obfs/tls/tcp/v6) на хосте из STAND_FORBIDDEN_LISTEN_HOSTS -> отказ до старта
#   i  ZENOH_SCOUTING=on, кластерный бинарь -> отказ гейта 4b (на некластерном SKIP)
# f/g/h — отказ ДО запуска бинаря: ни pid-файла, ни слушателя на порту.
# Случай d пропускается (SKIP), если бинарь кластерный.
#
# Использование: sh scripts/stand-lift-selftest.sh <matrix-hs> [порт]
# Без порта берётся первый свободный в 18460..18499. Выход 0 — всё как надо.
set -eu

HERE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)

# ── LIFTCAP: потолок бэкапов, только фиктивные файлы во временном каталоге ───
# Без аргументов гоняет только эти случаи; stand-lift.sh не запускается — из него
# вырезаются функции между метками liftcap:start/end из stand-replace.sh.
if [ "$#" -eq 0 ]; then
	T=$(mktemp -d "${TMPDIR:-/tmp}/liftcap.XXXXXX") || exit 2
	trap 'rm -rf "$T"' EXIT INT TERM
	sed -n '/^# liftcap:start$/,/^# liftcap:end$/p' "$HERE/stand-replace.sh" > "$T/lib.sh"
	. "$T/lib.sh"
	lc_n=0; lc_bad=0
	lc_ok() { lc_n=$((lc_n + 1)); if [ "$2" = ok ]; then :; else lc_bad=$((lc_bad + 1)); echo "  FAIL: $1" >&2; fi; }
	lc_has() { [ -e "$1" ] && echo ok || echo no; }
	lc_gone() { [ ! -e "$1" ] && echo ok || echo no; }
	# mk dir name content age_index (больше = старее)
	lc_mk() { printf '%s' "$3" > "$1/$2"; touch -t "2024010$((9 - $4))1200" "$1/$2"; }
	lc_fix() { D="$T/$1"; rm -rf "$D"; mkdir -p "$D"; printf 'live' > "$D/matrix-hs"; }
	LIVE=$(printf 'live' | sha256 -q)

	# 1: 5 бэкапов -> 2 свежих
	lc_fix c1; for i in 1 2 3 4 5; do lc_mk "$D" "matrix-hs.b$i" "c$i" "$i"; done
	lift_cap "$D" matrix-hs 2 0 "$LIVE" >/dev/null
	lc_ok c1-new "$(lc_has "$D/matrix-hs.b1")"; lc_ok c1-new2 "$(lc_has "$D/matrix-hs.b2")"
	for i in 3 4 5; do lc_ok c1-old$i "$(lc_gone "$D/matrix-hs.b$i")"; done
	lc_ok c1-bin "$(lc_has "$D/matrix-hs")"
	# 2: бэкап с sha работающего старше двух свежих -> не удалён
	lc_fix c2; lc_mk "$D" matrix-hs.b1 c1 1; lc_mk "$D" matrix-hs.b2 c2 2
	lc_mk "$D" matrix-hs.b3 c3 3; lc_mk "$D" matrix-hs.live live 8; lc_mk "$D" matrix-hs.b4 c4 4
	lift_cap "$D" matrix-hs 2 0 "$LIVE" >/dev/null
	lc_ok c2-live "$(lc_has "$D/matrix-hs.live")"
	lc_ok c2-b3 "$(lc_gone "$D/matrix-hs.b3")"; lc_ok c2-b4 "$(lc_gone "$D/matrix-hs.b4")"
	lc_ok c2-b1 "$(lc_has "$D/matrix-hs.b1")"; lc_ok c2-b2 "$(lc_has "$D/matrix-hs.b2")"
	# 3: .keep не удалён, даже самый старый
	lc_fix c3; lc_mk "$D" matrix-hs.pin.keep k 9; for i in 1 2 3 4; do lc_mk "$D" "matrix-hs.b$i" "c$i" "$i"; done
	lift_cap "$D" matrix-hs 2 0 "$LIVE" >/dev/null
	lc_ok c3-keep "$(lc_has "$D/matrix-hs.pin.keep")"; lc_ok c3-b4 "$(lc_gone "$D/matrix-hs.b4")"
	# 4: 0-2 бэкапа -> ничего не удалено
	for k in 0 1 2; do
		lc_fix c4$k; i=0; while [ "$i" -lt "$k" ]; do i=$((i + 1)); lc_mk "$D" "matrix-hs.b$i" "c$i" "$i"; done
		lift_cap "$D" matrix-hs 2 0 "$LIVE" >/dev/null
		lc_ok c4-$k "$([ "$(ls "$D" | wc -l | tr -d ' ')" -eq $((k + 1)) ] && echo ok || echo no)"
	done
	# 5: dry ничего не меняет, но печатает DELETE
	lc_fix c5; for i in 1 2 3 4; do lc_mk "$D" "matrix-hs.b$i" "c$i" "$i"; done
	out=$(lift_cap "$D" matrix-hs 2 1 "$LIVE")
	lc_ok c5-files "$([ "$(ls "$D" | wc -l | tr -d ' ')" -eq 5 ] && echo ok || echo no)"
	lc_ok c5-table "$(printf '%s' "$out" | grep -q '^DELETE' && echo ok || echo no)"
	# 6: чужие файлы (другое базовое имя) не трогаются
	lc_fix c6; for i in 1 2 3 4; do lc_mk "$D" "matrix-hs.b$i" "c$i" "$i"; done; lc_mk "$D" other.1 o 9
	lift_cap "$D" matrix-hs 2 0 "$LIVE" >/dev/null
	lc_ok c6-other "$(lc_has "$D/other.1")"
	# 7: без STAND_NEW_BIN замена — no-op
	lc_fix c7; for i in 1 2 3 4; do lc_mk "$D" "matrix-hs.b$i" "c$i" "$i"; done
	lift_replace "$D/matrix-hs" "" "$D" 2 0 >/dev/null
	lc_ok c7-noop "$([ "$(ls "$D" | wc -l | tr -d ' ')" -eq 5 ] && [ "$(cat "$D/matrix-hs")" = live ] && echo ok || echo no)"
	# 8: замена: бэкап с именем <base>.<sha8>, бинарь новый, sha нового защищён
	lc_fix c8; printf 'fresh' > "$T/new"
	lift_replace "$D/matrix-hs" "$T/new" "$D" 2 0 >/dev/null
	lc_ok c8-bak "$(lc_has "$D/matrix-hs.$(printf '%s' "$LIVE" | cut -c1-8)")"
	lc_ok c8-bin "$([ "$(cat "$D/matrix-hs")" = fresh ] && echo ok || echo no)"
	# 9: dry при замене не меняет ничего
	lc_fix c9; lift_replace "$D/matrix-hs" "$T/new" "$D" 2 1 >/dev/null
	lc_ok c9-dry "$([ "$(ls "$D" | wc -l | tr -d ' ')" -eq 1 ] && [ "$(cat "$D/matrix-hs")" = live ] && echo ok || echo no)"

	if [ "$lc_bad" -eq 0 ]; then v=PASS; else v=FAIL; fi
	echo "LIFTCAP-SELFTEST verdict=$v n=$lc_n"
	[ "$lc_bad" -eq 0 ]
	exit $?
fi
SRC=${1:?usage: $0 <matrix-hs binary> [port]}
[ -r "$SRC" ] || { echo "selftest: бинарь не читается: $SRC" >&2; exit 2; }

PORT=${2:-}
if [ -z "$PORT" ]; then
	_p=18460
	while [ "$_p" -le 18499 ]; do
		sockstat -4 -l -p "$_p" 2>/dev/null | grep -qE ":$_p[[:space:]]" || { PORT=$_p; break; }
		_p=$((_p + 1))
	done
fi
[ -n "$PORT" ] || { echo "selftest: нет свободного порта" >&2; exit 2; }

T=$(mktemp -d "${TMPDIR:-/tmp}/stand-lift-selftest.XXXXXX")
H="$T/home"
mkdir -p "$H/bin" "$H/data"
cp "$SRC" "$H/bin/matrix-hs"
chmod 755 "$H/bin/matrix-hs"
PIDFILE="$H/mrgd.pid"

# CONTRACT: Stop the stand started by the selftest and remove its temp tree.
cleanup() {
	if [ -f "$PIDFILE" ]; then
		_pid=$(cat "$PIDFILE" 2>/dev/null || echo "")
		[ -n "$_pid" ] && kill "$_pid" 2>/dev/null || :
		sleep 1
	fi
	rm -rf "$T"
}
trap cleanup EXIT INT TERM

SECRET=$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')
PSKV=$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')
NOPSK=0
# CONTRACT: Write the selftest env file with a random secret and loopback listen; $1 adds extra lines.
#   A random test PSK line is added unless NOPSK=1 (the cluster binary refuses cluster mode without one).
write_env() {
	cat > "$H/mrgd.env" <<-ENV
		MATRIX_HS_LISTEN=127.0.0.1:$PORT
		MATRIX_HS_SERVER_NAME=selftest.invalid
		MATRIX_HS_TOKEN_SECRET=$SECRET
		MATRIX_HS_DATA_DIR=$H/data
		MALLOC_CONF=
		${SCOUTLINE-MATRIX_HS_ZENOH_SCOUTING=off}
		$1
	ENV
	[ "$NOPSK" = 1 ] || printf 'MATRIX_HS_KEYS_PSK=%s\n' "$PSKV" >> "$H/mrgd.env"
}

fail=0
# CONTRACT: Run stand-lift.sh against the temp stand and check the exit code ($2) and an output substring
#    ($3); sets fail=1 on mismatch.
run() { # name, expected rc, expected substring
	set +e
	STAND_HOME="$H" STAND_WAIT=${STAND_WAIT:-60} sh "$HERE/stand-lift.sh" > "$T/out" 2>&1
	_rc=$?
	set -e
	_last=$(tail -n 1 "$T/out")
	echo "($1) rc=$_rc last: $_last"
	[ "$_rc" -eq "$2" ] || { echo "  FAIL: ожидался rc=$2" >&2; fail=1; }
	grep -q -- "$3" "$T/out" || { echo "  FAIL: нет '$3' в выводе" >&2; fail=1; }
}

# Отказ гейта обязан случиться до запуска бинаря: нет pid-файла, порт свободен.
# CONTRACT: Assert that a gate refusal happened before the binary started: no pid file, port free.
refused_before_start() {
	[ ! -f "$PIDFILE" ] || { echo "  FAIL: pid-файл есть — бинарь стартовал" >&2; fail=1; }
	if sockstat -46 -l -p "$PORT" 2>/dev/null | grep -qE ":$PORT[[:space:]]"; then
		echo "  FAIL: порт $PORT слушается — бинарь стартовал" >&2; fail=1
	fi
	! grep -q 'ПОДНЯТ' "$T/out" || { echo "  FAIL: в выводе ПОДНЯТ" >&2; fail=1; }
}

write_env ""
run a 0 'ПОДНЯТ'
sockstat -4 -l -p "$PORT" | grep -q "127.0.0.1:$PORT" || { echo "  FAIL: порт не слушает" >&2; fail=1; }
run b 0 'УЖЕ ПОДНЯТ'

# c/d/e идут на уже поднятом? Нет: гейт 1 сработал бы раньше, поэтому снимаем.
_pid=$(cat "$PIDFILE"); kill "$_pid" 2>/dev/null || :; sleep 1; rm -f "$PIDFILE"

write_env "MATRIX_HS_ZENOH_LISTEN=tcp/0.0.0.0:7999"
run c 1 'plaintext tcp/ Zenoh'

if strings -a "$H/bin/matrix-hs" | grep -q 'cluster mode: connect='; then
	echo "(d) SKIP: бинарь кластерный, гейт 4 не применим"
else
	write_env "MATRIX_HS_ZENOH_LISTEN=obfs/127.0.0.1:7999"
	run d 1 'нет кластерного слоя'
fi

write_env "MATRIX_HS_HUBD_QUEUES_DIR=$H/q"
run e 1 'мост hubd'

# Гейт моста: «живой» хаб здесь — tmp-каталог, переданный через
# STAND_LIVE_HUB_PATHS; копия — другой tmp-каталог. Живых путей хоста нет.
LIVE="$T/live/hub"; COPY="$T/copy/hub"
mkdir -p "$LIVE/queues" "$COPY/queues" "$T/x/other"
ln -s "$LIVE" "$T/lnk"
write_env "STAND_LIVE_HUB_PATHS=$LIVE
MATRIX_HS_HUBD_HUB_DIR=$T/lnk"
run l 1 'равен живому'
refused_before_start
write_env "STAND_LIVE_HUB_PATHS=$LIVE
MATRIX_HS_HUBD_HUB_DIR=$LIVE"
run k 1 'равен живому'
refused_before_start
write_env "STAND_LIVE_HUB_PATHS=$LIVE
MATRIX_HS_HUBD_HUB_DIR=$COPY
MATRIX_HS_HUBD_QUEUES_DIR=$LIVE/queues"
run m 1 'равен живому'
refused_before_start
write_env "STAND_LIVE_HUB_PATHS=$LIVE
MATRIX_HS_HUBD_QUEUES_DIR=$T/lnk/queues"
run m2 1 'равен живому'
refused_before_start
write_env "STAND_LIVE_HUB_PATHS=$LIVE
MATRIX_HS_HUBD_HUB_DIR=$T/live"
run o 1 'лежит внутри'
refused_before_start
write_env "STAND_LIVE_HUB_PATHS=
MATRIX_HS_HUBD_HUB_DIR=$COPY"
run n 1 'fail-safe'
refused_before_start
write_env "STAND_LIVE_HUB_PATHS=$LIVE
MATRIX_HS_HUBD_HUB_DIR=$COPY
MATRIX_HS_HUBD_QUEUES_DIR=$T/x/other"
run p 1 'не лежит внутри HUB_DIR'
refused_before_start
write_env "STAND_LIVE_HUB_PATHS=$LIVE
MATRIX_HS_HUBD_HUB_DIR=$T/no-such"
run q 1 'не существует'
refused_before_start
write_env "STAND_LIVE_HUB_PATHS=$T/no-such-live
MATRIX_HS_HUBD_HUB_DIR=$COPY"
run r 1 'не существует'
refused_before_start
# копия хаба разрешена: гейт пропускает, узел поднимается (loopback, tmp)
write_env "STAND_LIVE_HUB_PATHS=$LIVE
MATRIX_HS_HUBD_HUB_DIR=$COPY
MATRIX_HS_HUBD_QUEUES_DIR=$COPY/queues"
run j 0 'ПОДНЯТ'
_pid=$(cat "$PIDFILE"); kill "$_pid" 2>/dev/null || :; sleep 1; rm -f "$PIDFILE"

# READONLY=1: живой путь разрешён (мост только читает, курсоры в data-каталоге).
write_env "STAND_LIVE_HUB_PATHS=$LIVE
MATRIX_HS_HUBD_HUB_DIR=$LIVE
MATRIX_HS_HUBD_QUEUES_DIR=$LIVE/queues
MATRIX_HS_HUBD_READONLY=1"
run s1 0 'ПОДНЯТ'
_pid=$(cat "$PIDFILE"); kill "$_pid" 2>/dev/null || :; sleep 1; rm -f "$PIDFILE"
# те же пути БЕЗ флага (и с '0'/'true' — флаг только ровно '1') — прежний отказ
write_env "STAND_LIVE_HUB_PATHS=$LIVE
MATRIX_HS_HUBD_HUB_DIR=$LIVE
MATRIX_HS_HUBD_QUEUES_DIR=$LIVE/queues"
run s2 1 'равен живому'
refused_before_start
write_env "STAND_LIVE_HUB_PATHS=$LIVE
MATRIX_HS_HUBD_HUB_DIR=$LIVE
MATRIX_HS_HUBD_QUEUES_DIR=$LIVE/queues
MATRIX_HS_HUBD_READONLY=true"
run s3 1 'равен живому'
refused_before_start
# READONLY=1, но курсоры пришлись бы внутрь хаба / в его родителя — отказ
write_env "STAND_LIVE_HUB_PATHS=$LIVE
MATRIX_HS_HUBD_HUB_DIR=$LIVE
MATRIX_HS_HUBD_QUEUES_DIR=$LIVE/queues
MATRIX_HS_HUBD_READONLY=1
MATRIX_HS_HUBD_STATE_DIR=$T/live"
run s4 1 'каталог курсоров'
refused_before_start
# READONLY=1 без каталога курсоров — отказ
write_env "STAND_LIVE_HUB_PATHS=$LIVE
MATRIX_HS_HUBD_HUB_DIR=$LIVE
MATRIX_HS_HUBD_QUEUES_DIR=$LIVE/queues
MATRIX_HS_HUBD_READONLY=1
MATRIX_HS_DATA_DIR=$T/no-such-data"
run s5 1 'требует существующий'
refused_before_start

write_env "MATRIX_HS_ZENOH_CONNECT=tcp/127.0.0.1:7998"
run f 1 'without explicit MATRIX_HS_ZENOH_LISTEN'
refused_before_start
write_env "MATRIX_HS_ZENOH_LISTEN=obfs/0.0.0.0:7999#obfs_psk_base64=AAECAw=="
run g 1 'listens on all interfaces'
refused_before_start
write_env "MATRIX_HS_ZENOH_LISTEN=udp/[::]:7999"
run h 1 "not allowed"
refused_before_start

# Белый список Zenoh: отказ ДО запуска, эндпоинт назван в сообщении.
write_env "MATRIX_HS_ZENOH_LISTEN=udp/127.0.0.1:7999"
run z1 1 "'udp/127.0.0.1:7999'"
refused_before_start
write_env "MATRIX_HS_ZENOH_LISTEN=ws/127.0.0.1:7999"
run z2 1 "'ws/127.0.0.1:7999'"
refused_before_start
write_env "MATRIX_HS_ZENOH_LISTEN=unixsock-stream//tmp/z.sock"
run z3 1 "'unixsock-stream//tmp/z.sock'"
refused_before_start
write_env "MATRIX_HS_ZENOH_LISTEN=serial//dev/ttyS0#baudrate=9600"
run z4 1 "'serial//dev/ttyS0#baudrate=9600'"
refused_before_start
write_env "MATRIX_HS_ZENOH_CONNECT=vsock/2:7999"
run z5 1 "'vsock/2:7999'"
refused_before_start
write_env "MATRIX_HS_ZENOH_LISTEN=pigeon/127.0.0.1:7999"
run z6 1 "'pigeon/127.0.0.1:7999'"
refused_before_start
write_env "MATRIX_HS_ZENOH_LISTEN=obfs/127.0.0.1:7999,,tls/127.0.0.1:7998"
run z7 1 "empty endpoint element"
refused_before_start
write_env "MATRIX_HS_ZENOH_LISTEN=tcp/127.0.0.1:7999,tcp/203.0.113.9:7999"
run z8 1 "'tcp/203.0.113.9:7999'"
refused_before_start
write_env "MATRIX_HS_ZENOH_LISTEN=obfs/127.0.0.1:7999
MATRIX_HS_ZENOH_CONNECT=tcp/203.0.113.9:7998"
run z9 1 "'tcp/203.0.113.9:7998'"
refused_before_start

# Разрешённые схемы: гейт 5 пропускает. На некластерном бинаре следом отказ
# гейта 4 (значит, до него дошли); кластерный бинарь поднялся бы — SKIP.
if strings -a "$H/bin/matrix-hs" | grep -q 'cluster mode: connect='; then
	echo "(y1-y3) SKIP: бинарь кластерный, дальше гейта 5 пошёл бы запуск"
else
	for _sch in tls quic obfs; do
		write_env "MATRIX_HS_ZENOH_LISTEN=$_sch/127.0.0.1:7999"
		run "y-$_sch" 1 'нет кластерного слоя'
		refused_before_start
	done
fi

# MATRIX_HS_LISTEN: wildcard-формы и запрещённые хосты (последняя строка env
# побеждает при source, поэтому переопределение идёт в конце).
write_env "MATRIX_HS_LISTEN=*:$PORT"
run w1 1 "наружу слушать нельзя"
refused_before_start
write_env "MATRIX_HS_LISTEN=::"
run w2 1 "наружу слушать нельзя"
refused_before_start
write_env "MATRIX_HS_LISTEN=[::]:$PORT"
run w3 1 "наружу слушать нельзя"
refused_before_start
write_env "MATRIX_HS_LISTEN=0:$PORT"
run w4 1 "наружу слушать нельзя"
refused_before_start
write_env "STAND_FORBIDDEN_LISTEN_HOSTS=\"203.0.113.9 127.0.0.1\"
MATRIX_HS_LISTEN=127.0.0.1:$PORT"
run w5 1 "STAND_FORBIDDEN_LISTEN_HOSTS"
refused_before_start
write_env "STAND_FORBIDDEN_LISTEN_HOSTS=203.0.113.9:192.0.2.9"
run w6 0 'ПОДНЯТ'
_pid=$(cat "$PIDFILE"); kill "$_pid" 2>/dev/null || :; sleep 1; rm -f "$PIDFILE"

# ZENOH_LISTEN: запрещённый хост (STAND_FORBIDDEN_LISTEN_HOSTS) отказ для любой
# схемы, как и для MATRIX_HS_LISTEN; чужой хост в списке не мешает.
# selftest_zenoh_forbidden:start
#   purpose: Zenoh listen endpoints of every scheme are refused on a forbidden host before start.
# selftest_zenoh_forbidden:end
write_env "STAND_FORBIDDEN_LISTEN_HOSTS=\"203.0.113.9 127.0.0.1\"
MATRIX_HS_ZENOH_LISTEN=obfs/203.0.113.9:7999"
run v1 1 "STAND_FORBIDDEN_LISTEN_HOSTS"
refused_before_start
write_env "STAND_FORBIDDEN_LISTEN_HOSTS=203.0.113.9:192.0.2.9
MATRIX_HS_ZENOH_LISTEN=tls/192.0.2.9:7999,quic/127.0.0.1:7998"
run v2 1 "STAND_FORBIDDEN_LISTEN_HOSTS"
refused_before_start
write_env "STAND_FORBIDDEN_LISTEN_HOSTS=127.0.0.1
MATRIX_HS_ZENOH_LISTEN=tcp/127.0.0.1:7999"
run v3 1 "STAND_FORBIDDEN_LISTEN_HOSTS"
refused_before_start
write_env "STAND_FORBIDDEN_LISTEN_HOSTS=\"[2001:db8::9]\"
MATRIX_HS_ZENOH_LISTEN=obfs/[2001:db8::9]:7999"
run v4 1 "STAND_FORBIDDEN_LISTEN_HOSTS"
refused_before_start

# Базовый env несёт SCOUTING=off, чтобы самотест сам ничего не биндил вне
# loopback; последняя строка env побеждает при source, поэтому on идёт после.
if strings -a "$H/bin/matrix-hs" | grep -q 'cluster mode: connect='; then
	write_env "MATRIX_HS_ZENOH_SCOUTING=on"
	run i 1 'скаутинг слушает на всех интерфейсах'
	refused_before_start
else
	echo "(i) SKIP: бинарь не кластерный, гейт 4b не применим"
fi

# Преполёт PSK: кластерный env без MATRIX_HS_KEYS_PSK — отказ до замены бинаря.
# selftest_psk_preflight:start
#   purpose: cluster env without the PSK name refuses before replace; with it or non-cluster, replace proceeds.
# selftest_psk_preflight:end
NB="$T/newbin"; BK="$T/bk"
mkdir -p "$BK"
cp "$H/bin/matrix-hs" "$NB"; printf 'x' >> "$NB"
cp -p "$H/bin/matrix-hs" "$BK/matrix-hs.old00000"
# CONTRACT: Run stand-lift with STAND_NEW_BIN; sets psk_rc; output in $T/out.
lift_new() {
	set +e
	STAND_HOME="$H" STAND_NEW_BIN="$NB" STAND_BACKUP_DIR="$BK" STAND_WAIT=${STAND_WAIT:-60} sh "$HERE/stand-lift.sh" > "$T/out" 2>&1
	psk_rc=$?
	set -e
}
_snap() { sha256 -q "$H/bin/matrix-hs"; ls -l "$BK" | sed 1d | sha256; }
NOPSK=1
write_env "MATRIX_HS_ZENOH_LISTEN=tcp/127.0.0.1:7999"
_before=$(_snap)
lift_new
echo "(p1) rc=$psk_rc last: $(tail -n 1 "$T/out")"
[ "$psk_rc" -ne 0 ] || { echo "  FAIL: p1 ожидался rc!=0" >&2; fail=1; }
grep -q 'STAND-PREFLIGHT verdict=REFUSE' "$T/out" || { echo "  FAIL: p1 нет REFUSE" >&2; fail=1; }
[ "$_before" = "$(_snap)" ] || { echo "  FAIL: p1 бинарь/бэкапы изменились" >&2; fail=1; }
refused_before_start
write_env "MATRIX_HS_ZENOH_LISTEN=tcp/127.0.0.1:7999
MATRIX_HS_KEYS_PSK=selftest-placeholder"
lift_new
echo "(p2) rc=$psk_rc"
! grep -q 'STAND-PREFLIGHT' "$T/out" || { echo "  FAIL: p2 преполёт отказал" >&2; fail=1; }
[ "$(sha256 -q "$H/bin/matrix-hs")" = "$(sha256 -q "$NB")" ] || { echo "  FAIL: p2 бинарь не заменён" >&2; fail=1; }
if [ -f "$PIDFILE" ]; then kill "$(cat "$PIDFILE")" 2>/dev/null || :; sleep 1; rm -f "$PIDFILE"; fi
cp "$SRC" "$H/bin/matrix-hs"; printf 'y' >> "$NB"
NOPSK=0
write_env ""
lift_new
echo "(p3) rc=$psk_rc"
! grep -q 'STAND-PREFLIGHT' "$T/out" || { echo "  FAIL: p3 преполёт отказал" >&2; fail=1; }
[ "$(sha256 -q "$H/bin/matrix-hs")" = "$(sha256 -q "$NB")" ] || { echo "  FAIL: p3 бинарь не заменён" >&2; fail=1; }
if [ -f "$PIDFILE" ]; then kill "$(cat "$PIDFILE")" 2>/dev/null || :; sleep 1; rm -f "$PIDFILE"; fi

# p4-p6: _FILE считается, client mode и пустой endpoint — кластер, комментарий — нет
NOPSK=1
write_env "MATRIX_HS_ZENOH_LISTEN=tcp/127.0.0.1:7999
MATRIX_HS_KEYS_PSK_FILE=$T/nokey"
_before=$(_snap)
lift_new
echo "(p4) rc=$psk_rc"
! grep -q 'STAND-PREFLIGHT' "$T/out" || { echo "  FAIL: p4 _FILE не засчитан" >&2; fail=1; }
[ "$(sha256 -q "$H/bin/matrix-hs")" = "$(sha256 -q "$NB")" ] || { echo "  FAIL: p4 бинарь не заменён" >&2; fail=1; }
if [ -f "$PIDFILE" ]; then kill "$(cat "$PIDFILE")" 2>/dev/null || :; sleep 1; rm -f "$PIDFILE"; fi
cp "$SRC" "$H/bin/matrix-hs"; printf 'z' >> "$NB"
for _c in 'MATRIX_HS_ZENOH_MODE= client' 'export MATRIX_HS_ZENOH_MODE="Client"' 'MATRIX_HS_ZENOH_CONNECT='; do
	write_env "$_c"
	_before=$(_snap)
	lift_new
	echo "(p5 $_c) rc=$psk_rc"
	[ "$psk_rc" -ne 0 ] || { echo "  FAIL: p5 ожидался rc!=0 для '$_c'" >&2; fail=1; }
	grep -q 'STAND-PREFLIGHT verdict=REFUSE' "$T/out" || { echo "  FAIL: p5 нет REFUSE для '$_c'" >&2; fail=1; }
	[ "$_before" = "$(_snap)" ] || { echo "  FAIL: p5 бинарь/бэкапы изменились" >&2; fail=1; }
done
SCOUTLINE=
write_env "# MATRIX_HS_ZENOH_LISTEN=tcp/127.0.0.1:7999
MATRIX_HS_ZENOH_MODE=peer"
lift_new
echo "(p6) rc=$psk_rc"
! grep -q 'STAND-PREFLIGHT' "$T/out" || { echo "  FAIL: p6 преполёт отказал на комментарий/peer" >&2; fail=1; }
if [ -f "$PIDFILE" ]; then kill "$(cat "$PIDFILE")" 2>/dev/null || :; sleep 1; rm -f "$PIDFILE"; fi

# p7: scouting on/off — тоже кластер (как wants_cluster): без PSK отказ до замены
cp "$SRC" "$H/bin/matrix-hs"; printf 'w' >> "$NB"
for _c in 'MATRIX_HS_ZENOH_SCOUTING=off' 'export MATRIX_HS_ZENOH_SCOUTING=" On "' 'MATRIX_HS_ZENOH_SCOUTING=0'; do
	write_env "$_c"
	_before=$(_snap)
	lift_new
	echo "(p7 $_c) rc=$psk_rc"
	[ "$psk_rc" -ne 0 ] || { echo "  FAIL: p7 ожидался rc!=0 для '$_c'" >&2; fail=1; }
	grep -q 'STAND-PREFLIGHT verdict=REFUSE' "$T/out" || { echo "  FAIL: p7 нет REFUSE для '$_c'" >&2; fail=1; }
	[ "$_before" = "$(_snap)" ] || { echo "  FAIL: p7 бинарь/бэкапы изменились" >&2; fail=1; }
done
unset SCOUTLINE
NOPSK=0

[ -f "$PIDFILE" ] && { echo "  FAIL: pid-файл остался после отказов" >&2; fail=1; }
if [ "$fail" -eq 0 ]; then echo "OK: все случаи как надо (порт $PORT)"; else echo "FAIL" >&2; fi
exit "$fail"
