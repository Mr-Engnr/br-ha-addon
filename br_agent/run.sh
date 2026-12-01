#!/bin/sh
# Add-on options (/data/options.json, written by the Supervisor) -> the agent's environment. Secrets are passed,
# never printed. Plain sh + jq on purpose: it also runs outside a Supervisor (docker run with an options.json).
#
# Home Assistant token, in this order:
#   1. ha_token from the Configuration tab (optional override: a long-lived access token)
#   2. the Supervisor token every add-on gets (homeassistant_api: true). The base image runs this script under
#      s6-overlay v3, which does not hand the container's environment to it: the token is in
#      /run/s6/container_environment/SUPERVISOR_TOKEN (the variable itself is read too, for other runtimes).
# The Supervisor token works through the Supervisor's proxy, http://supervisor/core (the default ha_url), whatever
# port Home Assistant itself is served on (8123, 80, 443). A different ha_url needs ha_token.
set -eu
OPTS=/data/options.json
opt() { jq -r --arg k "$1" '.[$k] // empty' "$OPTS"; }
PORTAL_URL="$(opt server_url)"
AGENT_TOKEN="$(opt site_credential)"
HA_URL="$(opt ha_url)"
HA_URL="${HA_URL:-http://supervisor/core}"
HA_TOKEN="$(opt ha_token)"
# 0.3.3: manual valve and switch control from the portal; anything but true keeps the agent read only
ALLOW_COMMANDS="$(jq -r 'if .allow_commands == true then "true" else "false" end' "$OPTS")"
if [ -z "$PORTAL_URL" ] || [ -z "$AGENT_TOKEN" ]; then
  echo "FATAL: fill in server_url and site_credential in the add-on Configuration tab, then start again." >&2
  exit 1
fi
supervisor_token() {
  if [ -n "${SUPERVISOR_TOKEN:-}" ]; then printf '%s' "$SUPERVISOR_TOKEN"; return; fi
  for f in /run/s6/container_environment/SUPERVISOR_TOKEN /var/run/s6/container_environment/SUPERVISOR_TOKEN; do
    if [ -s "$f" ]; then cat "$f"; return; fi
  done
}
if [ -n "$HA_TOKEN" ]; then
  HA_AUTH=ha_token
else
  HA_TOKEN="$(supervisor_token)"
  HA_AUTH=supervisor
  case "$HA_URL" in
    http://supervisor/core|http://supervisor/core/) ;;
    *) echo "FATAL: ha_url is $HA_URL, which the Supervisor token cannot open. Set ha_url back to http://supervisor/core (works on any port), or set ha_token." >&2
       exit 1 ;;
  esac
  if [ -z "$HA_TOKEN" ]; then
    echo "FATAL: no Supervisor token found (is homeassistant_api on?) and no ha_token set. Set ha_token (a long-lived access token) in Configuration." >&2
    exit 1
  fi
fi
export PORTAL_URL AGENT_TOKEN HA_URL HA_TOKEN HA_AUTH ALLOW_COMMANDS
export BUFFER_PATH=/data/agent_buffer.db      # /data survives add-on restarts and updates
cd /srv
exec python3 -m agent.main
