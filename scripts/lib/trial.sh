#!/usr/bin/env bash
# 30-day trial tracking for cfctl. Source it; needs ui.sh. The start date lives in env/.trial (git-ignored).
TRIAL_DAYS=${TRIAL_DAYS:-30}
TRIAL_FILE=${TRIAL_FILE:-${CFCTL_ROOT:-.}/env/.trial}

_trial_epoch() { date -j -f %Y-%m-%d "$1" +%s 2>/dev/null || date -d "$1" +%s 2>/dev/null; }

# trial_start: record today as the start (overwrites)
trial_start() {
  if [ "${DRY_RUN:-0}" = 1 ]; then ui_dim "+ echo $(date +%Y-%m-%d) > $TRIAL_FILE"; return 0; fi
  mkdir -p "$(dirname "$TRIAL_FILE")"
  date +%Y-%m-%d > "$TRIAL_FILE"
  ui_ok "trial started $(cat "$TRIAL_FILE"), $TRIAL_DAYS days"
}

# trial_days_left: prints the number (may be negative); returns 1 when no start date is recorded
trial_days_left() {
  [ -s "$TRIAL_FILE" ] || return 1
  local s e now
  s=$(head -1 "$TRIAL_FILE" | tr -d '[:space:]')
  e=$(_trial_epoch "$s") || return 1
  [ -n "$e" ] || return 1
  now=$(_trial_epoch "$(date +%Y-%m-%d)")
  echo $(( TRIAL_DAYS - (now - e) / 86400 ))
}

# trial_line: one coloured line: green >10, yellow 4-10, red <=3
trial_line() {
  local d c
  if ! d=$(trial_days_left); then
    printf '%sTrial: no start date recorded (run: cfctl trial start)%s\n' "$C_GREY" "$C_RESET"; return 0
  fi
  if [ "$d" -gt 10 ]; then c=$C_GREEN; elif [ "$d" -ge 4 ]; then c=$C_YELLOW; else c=$C_RED; fi
  if [ "$d" -lt 0 ]; then
    printf '%sTrial: EXPIRED %s days ago (started %s). Rebuild: cfctl rebuild-if-expired --yes%s\n' "$c" "$(( -d ))" "$(head -1 "$TRIAL_FILE")" "$C_RESET"
  else
    printf '%sTrial: %s of %s days left (started %s)%s\n' "$c" "$d" "$TRIAL_DAYS" "$(head -1 "$TRIAL_FILE")" "$C_RESET"
  fi
}

trial_expired() { local d; d=$(trial_days_left) || return 1; [ "$d" -le 0 ]; }
