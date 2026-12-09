#!/usr/bin/env bash
# Table helpers for cfctl (bash 3.2). Source after ui.sh. Cells may carry a colour prefix:
#   @s:TEXT state colour (ui_state, plus CREATED/deployed/ONLINE green)   @g: green  @y: yellow  @r: red  @d: grey
# Padding uses the visible text, so colours do not break alignment. The last column is not padded.
_tbl_state() {
  case "$1" in
    CREATED|deployed|ONLINE|Bound|Active|Available) printf '%s%s%s' "$C_GREEN" "$1" "$C_RESET";;
    superseded|pending-install|pending-upgrade|Terminating|Released) printf '%s%s%s' "$C_YELLOW" "$1" "$C_RESET";;
    *) ui_state "$1";;
  esac
}
# tbl_row "w1 w2 ..." cell1 cell2 ...   (use "-" for an empty cell)
tbl_row() {
  local w="$1" c txt pad i=0 n out='' width
  local widths
  shift
  IFS=' ' read -r -a widths <<EOW
$w
EOW
  n=$#
  for c in "$@"; do
    txt=$c
    case "$c" in @?:*) txt=${c#@?:};; esac
    width=${widths[$i]:-0}
    case "$c" in
      @s:*) out="$out$(_tbl_state "$txt")";;
      @g:*) out="$out$C_GREEN$txt$C_RESET";;
      @y:*) out="$out$C_YELLOW$txt$C_RESET";;
      @r:*) out="$out$C_RED$txt$C_RESET";;
      @d:*) out="$out$C_GREY$txt$C_RESET";;
      *) out="$out$txt";;
    esac
    i=$((i+1))
    if [ "$i" -lt "$n" ]; then
      pad=$((width - ${#txt})); [ "$pad" -lt 1 ] && pad=1
      out="$out$(printf '%*s' "$pad" '')"
    fi
  done
  printf '  %s\n' "$out"
}
# tbl_head "widths" H1 H2 ...: bold header line
tbl_head() {
  local w="$1"; shift
  local args=() h
  for h in "$@"; do args+=("@d:$h"); done
  tbl_row "$w" "${args[@]}"
}
