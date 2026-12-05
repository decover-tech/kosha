#!/usr/bin/env bash
# Hold automatic staging deploys while a staging test or benchmark is running.
#
# Every push to main runs release.yml, whose deploy-staging job rolls every
# kosha Deployment in staging. During a measurement that restarts pods and
# replaces a manually deployed test branch mid-run. A hold is a ConfigMap
# (kosha-deploy-hold, namespace kosha) with an expiry time; release.yml's
# deploy-staging runs `staging_hold.sh check` and skips the deploy, with a
# warning, while a hold is active.
#
# Holds cannot be forgotten: every hold expires at its `until` time, and a hold
# lasts at most MAX_HOLD_HOURS. `check` ignores (with a warning) a hold whose
# expiry is further away than that, so a hand-edited ConfigMap cannot block
# deploys indefinitely either.
#
# Only the automatic deploy on push to main honours a hold. A manual
# "Deploy to EKS" run (deploy.yml) is an explicit decision and always deploys.
# A deploy skipped by a hold is not retried: when the hold ends, staging stays
# on its previous build until the next push to main, or until someone re-runs
# the skipped job: `gh run rerun <run-id> --job <job-id>` (the warning links the run).
#
# Usage (kubectl context on the staging cluster):
#   scripts/staging_hold.sh on [DURATION] [REASON...]   DURATION: 90m, 4h (default 4h, max 12h)
#   scripts/staging_hold.sh off
#   scripts/staging_hold.sh status
#   scripts/staging_hold.sh check    # for CI: prints held=true|false, exit 0; non-zero on error
set -euo pipefail

NAMESPACE=${KOSHA_NAMESPACE:-kosha}
NAME=kosha-deploy-hold
MAX_HOLD_HOURS=12
DEFAULT_DURATION=4h

die() { echo "staging_hold: $*" >&2; exit 1; }

now_epoch() { date -u +%s; }

# RFC 3339 UTC (2026-12-05T18:00:00Z) <-> epoch seconds, GNU (CI runner) or BSD (macOS) date.
to_rfc3339() {
  date -u -d "@$1" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -r "$1" +%Y-%m-%dT%H:%M:%SZ
}
from_rfc3339() {
  [[ "$1" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]] || return 1
  date -u -d "$1" +%s 2>/dev/null || date -u -j -f %Y-%m-%dT%H:%M:%SZ "$1" +%s
}

duration_seconds() {
  case "$1" in
    *h) n=${1%h}; mult=3600 ;;
    *m) n=${1%m}; mult=60 ;;
    *) return 1 ;;
  esac
  [[ "$n" =~ ^[0-9]+$ && "$n" -gt 0 ]] || return 1
  echo $(( n * mult ))
}

# Prints "until<US>reason<US>by" (US = \x1f, not whitespace, so an empty
# field does not shift the others), nothing when there is no hold; fails on any
# other kubectl error (a broken check must not look like "no hold").
read_hold() {
  local out
  if ! out=$(kubectl -n "$NAMESPACE" get configmap "$NAME" --ignore-not-found \
      -o go-template='{{with .data}}{{with .until}}{{.}}{{end}}{{"\x1f"}}{{with .reason}}{{.}}{{end}}{{"\x1f"}}{{with .by}}{{.}}{{end}}{{end}}' 2>&1); then
    die "cannot read configmap $NAMESPACE/$NAME: $out"
  fi
  printf '%s' "$out"
}

cmd_on() {
  local duration=${1:-$DEFAULT_DURATION}
  [[ $# -gt 0 ]] && shift
  local reason=${*:-staging test run}
  local secs
  secs=$(duration_seconds "$duration") || die "bad duration '$duration' (use e.g. 90m or 4h)"
  (( secs <= MAX_HOLD_HOURS * 3600 )) || die "duration '$duration' exceeds the ${MAX_HOLD_HOURS}h maximum; renew the hold instead"
  local until by
  until=$(to_rfc3339 $(( $(now_epoch) + secs )))
  by=$(git config user.name 2>/dev/null || echo "${USER:-unknown}")
  kubectl -n "$NAMESPACE" create configmap "$NAME" \
    --from-literal=until="$until" \
    --from-literal=reason="$reason" \
    --from-literal=by="$by" \
    --dry-run=client -o yaml \
    | kubectl apply -f - >/dev/null
  echo "staging deploy hold ON until $until ($reason, by $by)"
}

cmd_off() {
  kubectl -n "$NAMESPACE" delete configmap "$NAME" --ignore-not-found >/dev/null
  echo "staging deploy hold OFF"
}

# Sets STATE (none|active|expired|too_long|malformed) and HOLD_* from the ConfigMap.
evaluate() {
  local raw until_epoch now
  raw=$(read_hold)
  STATE=none
  [[ -z "$raw" ]] && return 0
  IFS=$'\x1f' read -r HOLD_UNTIL HOLD_REASON HOLD_BY <<<"$raw"
  if ! until_epoch=$(from_rfc3339 "$HOLD_UNTIL"); then
    STATE=malformed
    return 0
  fi
  now=$(now_epoch)
  if (( until_epoch <= now )); then
    STATE=expired
  elif (( until_epoch - now > MAX_HOLD_HOURS * 3600 )); then
    STATE=too_long
  else
    STATE=active
  fi
}

cmd_status() {
  evaluate
  case "$STATE" in
    none) echo "no staging deploy hold" ;;
    active) echo "staging deploy hold ACTIVE until $HOLD_UNTIL ($HOLD_REASON, by $HOLD_BY)" ;;
    expired) echo "staging deploy hold EXPIRED at $HOLD_UNTIL ($HOLD_REASON, by $HOLD_BY) - deploys proceed" ;;
    too_long) echo "staging deploy hold IGNORED: until $HOLD_UNTIL is more than ${MAX_HOLD_HOURS}h away ($HOLD_REASON, by $HOLD_BY)" ;;
    malformed) echo "staging deploy hold IGNORED: until '$HOLD_UNTIL' is not RFC 3339 UTC" ;;
  esac
}

# For CI. Holds that are expired, too long or malformed do not hold, and say why.
cmd_check() {
  evaluate
  case "$STATE" in
    active)
      echo "::warning title=staging deploy held::Skipping the staging deploy: hold until $HOLD_UNTIL ($HOLD_REASON, by $HOLD_BY). Re-run this job after the hold to deploy this build${GITHUB_RUN_ID:+: $GITHUB_SERVER_URL/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID}." >&2
      echo "held=true" ;;
    too_long|malformed)
      echo "::warning title=staging deploy hold ignored::$(cmd_status)" >&2
      echo "held=false" ;;
    expired)
      echo "$(cmd_status)" >&2
      echo "held=false" ;;
    none)
      echo "held=false" ;;
  esac
}

case "${1:-}" in
  on) shift; cmd_on "$@" ;;
  off) cmd_off ;;
  status) cmd_status ;;
  check) cmd_check ;;
  *) sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 2 ;;
esac
