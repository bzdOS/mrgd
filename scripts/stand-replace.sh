#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/stand-replace.sh
# PURPOSE: Shared binary replace and backup cap (lift_cap, lift_replace); no daemon, no pid file.
# DEPENDENCIES: sh, sha256, cp, ls
# PUBLIC_API: sourced by stand-lift.sh and stand-lift-selftest.sh; env: STAND_NEW_BIN,
#             STAND_BACKUP_DIR, STAND_BACKUP_KEEP (default 2), STAND_DRY=1
# END_AI_HEADER
# Sourced, never run on its own. The functions sit between the liftcap:start/end marks.

# ── Замена бинаря и потолок бэкапов (только при STAND_NEW_BIN) ───────────────
# Без STAND_NEW_BIN этот блок ничего не делает: поведение скрипта прежнее.
#   STAND_NEW_BIN      новый бинарь; перед заменой текущий уходит в бэкап
#   STAND_BACKUP_DIR   каталог бэкапов (по умолчанию каталог BIN)
#   STAND_BACKUP_KEEP  сколько самых свежих (mtime) бэкапов оставить, по умолчанию 2
#   STAND_DRY=1        печатает таблицу KEEP/DELETE и ничего не меняет
# Имя бэкапа: <basename BIN>.<8 первых символов sha256>. Потолок смотрит ВСЕ файлы
# <basename BIN>.* в каталоге; не удаляются сам бинарь, *.keep и бэкап с sha
# работающего или только что установленного бинаря.
# liftcap:start
# CONTRACT: Print the KEEP/DELETE table and delete (unless dry) the surplus backups.
#   args: dir base keep dry protect_sha...; prints "STAND-BACKUP-CAP verdict=.. kept=N deleted=M".
lift_cap() {
	_cd=$1; _cb=$2; _ck=$3; _cdry=$4; shift 4
	_cprot="$*"
	case "$_ck" in ''|*[!0-9]*) echo "stand-lift: STAND_BACKUP_KEEP='$_ck' — нужно целое число." >&2; return 2 ;; esac
	_ckept=0; _cdel=0; _cfail=0; _cn=0
	_clist=$(ls -t -d -- "$_cd/$_cb".* 2>/dev/null || :)
	_cold=$IFS
	IFS='
'
	for _cf in $_clist; do
		[ -f "$_cf" ] || continue
		[ "$_cf" = "$_cd/$_cb" ] && continue
		case "$_cf" in
			*.keep) echo "KEEP   $_cf (.keep)"; _ckept=$((_ckept + 1)); continue ;;
		esac
		_csha=$(sha256 -q "$_cf" 2>/dev/null || echo "")
		_cp=0
		for _s in $_cprot; do
			[ -n "$_csha" ] && [ "$_csha" = "$_s" ] && _cp=1
		done
		if [ "$_cp" -eq 1 ]; then
			echo "KEEP   $_cf (sha работающего или нового бинаря)"; _ckept=$((_ckept + 1)); continue
		fi
		_cn=$((_cn + 1))
		if [ "$_cn" -le "$_ck" ]; then
			echo "KEEP   $_cf (свежий, $_cn из $_ck)"; _ckept=$((_ckept + 1))
		else
			echo "DELETE $_cf (старше $_ck свежих)"
			if [ "$_cdry" = 1 ]; then _cdel=$((_cdel + 1))
			elif rm -f -- "$_cf"; then _cdel=$((_cdel + 1))
			else _cfail=1; fi
		fi
	done
	IFS=$_cold
	_cv=PASS; [ "$_cfail" -eq 0 ] || _cv=FAIL
	echo "STAND-BACKUP-CAP verdict=$_cv kept=$_ckept deleted=$_cdel"
	[ "$_cfail" -eq 0 ]
}

# CONTRACT: No-op without STAND_NEW_BIN. Otherwise back up the current binary, install the new
#   one, apply the cap. Under STAND_DRY=1 only the table is printed and nothing changes.
#   args: bin new_bin backup_dir keep dry
lift_replace() {
	_rb=$1; _rn=$2; _rd=$3; _rk=$4; _rdry=$5
	[ -n "$_rn" ] || return 0
	[ -r "$_rn" ] || { echo "stand-lift: STAND_NEW_BIN не читается: $_rn" >&2; return 1; }
	_rbase=$(basename "$_rb")
	_rnsha=$(sha256 -q "$_rn")
	_rcur=""
	[ -f "$_rb" ] && _rcur=$(sha256 -q "$_rb")
	if [ "$_rdry" = 1 ]; then
		echo "stand-lift: DRY — замена и удаления не выполняются."
		lift_cap "$_rd" "$_rbase" "$_rk" 1 "$_rcur" "$_rnsha"
		return
	fi
	mkdir -p "$_rd"
	if [ -n "$_rcur" ]; then
		_rbk="$_rd/$_rbase.$(printf '%s' "$_rcur" | cut -c1-8)"
		[ -e "$_rbk" ] || cp -p "$_rb" "$_rbk"
	fi
	cp "$_rn" "$_rb.new.$$" && chmod 755 "$_rb.new.$$" && mv -f "$_rb.new.$$" "$_rb" || {
		rm -f "$_rb.new.$$"; echo "stand-lift: не удалось установить новый бинарь." >&2; return 1
	}
	lift_cap "$_rd" "$_rbase" "$_rk" 0 "$_rcur" "$_rnsha"
}
# liftcap:end
