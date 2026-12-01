# Black Rock site agent (Home Assistant add-on)

Sends this building's linked sensor readings to Black Rock Monitoring. Outbound HTTPS only, no open port, read-only
towards Home Assistant unless the option allow_commands is on (0.3.3: open and close from the portal); readings wait in a local buffer while the internet is down and are sent afterwards in order.
Install and settings: see DOCS.md (the Documentation tab) or docs/protectli-guide.md in the main repository.
