# MCP and personal data

The MCP endpoint (`/mcp` and `/{tenant_id}/mcp`) is read and written by AI clients. This page says what such a client sees about people, what it cannot see, and how to add a field safely.

The rule: an AI client sees references, never names, emails, phone numbers or account ids of people. The web UI and the REST API are not changed by this.

Published event content (title, description, venue, contact line of an event that the source publishes) is public content and is returned as it is. What is hidden is the organisation's own people and internal data.

Code: `src/mcp_privacy.py` (references, masking, views, error text). `src/mcp.py` uses it for every tool result.

## What an AI sees instead

| Thing | What the AI gets |
| :--- | :--- |
| The caller's own actions (`triggered_by` of a publish log) | `self` |
| Another person's action | `member:XXXXXXXX` (a reference, see below) |
| Non-person actors (`mcp`, `legacy-admin`, `parish-staff`) | the same literal word |
| Email, phone number or Finnish personal identity code in free text | `[email hidden]`, `[phone hidden]`, `[id hidden]` |
| Publish log payload | not shown; `has_payload` says whether there is one |
| Publish target config | only publishing settings (see the allowlist below); `config_keys_hidden` counts the rest |
| Webhook URL | scheme and host only |
| Other URLs in error text or external links | scheme, host and path; query string removed |
| Errors that the app did not write on purpose | one generic sentence with the exception class and HTTP status, if any |
| Errors the app wrote on purpose (for example "Save your own Menoinfo login ...") | the text, with contacts masked |

Dates (`27.12.2026`, `2026-12-27`), time ranges (`08.00-16.00`) and UUIDs are kept.

## References

A reference is `member:` followed by 8 Crockford base32 characters (`0123456789ABCDEFGHJKMNPQRSTVWXYZ`). It is the first 40 bits of:

```
HMAC-SHA-256(key, JSON.stringify([tenant_id, viewer, person]))
```

- `key = HMAC-SHA-256(server secret, "simple-event-funnel mcp person reference v1")`.
- The server secret is `PUBLISHING_CREDENTIALS_KEY`, or `MENOINFO_CREDENTIALS_KEY` if that is not set (the same order as the credential encryption). It is not a new setting.
- `viewer` is the caller's `sub` (`legacy-admin` for the legacy admin token, `mcp` when there is none).
- `person` is normalised first: trimmed, Unicode NFC, lower case, whitespace collapsed.

Properties:

- Nothing is stored. There is no session id and no lookup table.
- The same viewer, tenant and person always give the same reference.
- Another viewer or another tenant gives a different reference for the same person, so references cannot be joined across callers or tenants.

Limits:

- If no server secret is set, a random key is generated per process. References then change on restart, and two workers give different references for the same person. Set `PUBLISHING_CREDENTIALS_KEY` in production.
- A reference does not say who the person is. An AI with the same caller identity can still correlate references within one tenant.

## Tool surface

Tools are listed by `tools/list`; the list depends on the caller's role. Names and descriptions say what each tool returns.

Public read (no sign-in needed to list the tool, sign-in needed to run it when the tenant requires it):
`list_events`, `get_event`, `list_categories`, `list_venues`, `list_map_views`, `get_map_svg`.

Staff read (`sieve-read` or `events:read`):
`list_publish_targets`, `list_publish_logs`.

Write (`sieve-write` or `events:write`):
`create_menoinfo_event`, `create_linked_event`, `publish_event_to_targets`, `create_sieve_event`, `update_sieve_event`, `delete_sieve_event`.

Superuser, platform endpoint only (`/mcp`):
`list_tenants`, `sync_tenant`, `get_sync_status`, `get_tenant_health`. Their tenant tools take a `tenant` argument.

Results of all of them go through `src/mcp_privacy.py`.

## Writes that contain a mask

A write whose text contains `[email hidden]`, `[phone hidden]` or `[id hidden]` is refused with "text contains a hidden part; leave the field out or edit it in the web app". Without this, an AI could overwrite a real value with the mask.

## Errors

- Messages the app writes on purpose (validation and permission texts raised as `OwnError` in `src/mcp.py`) are shown with contacts masked.
- Anything else (database, network, upstream, unexpected) becomes one sentence, for example `An unexpected error occurred: HTTPStatusError (HTTP 503). Details were logged on the server.` The class name is logged server-side; the original text is not returned.
- The publish log still stores the full error text for the operators. `list_publish_logs` shows it masked, with query strings removed from URLs.
- A tool call that raises is answered with a tool error, not an HTTP 500.

## Known limits

- Names in free text are not detected. The masking covers emails, phone numbers and Finnish personal identity codes. A name typed into a description is not masked.
- URL paths are kept in error text and external links (only query strings are removed). A webhook secret placed in the path of a URL that appears in an error message would show. Webhook external URLs are reduced to scheme and host.
- `list_map_views` passes the upstream response through a deep mask (contacts masked, URLs reduced) instead of an allowlist, because its shape comes from another system.
- Published events are returned as they are. A contact line that an organisation publishes on purpose stays visible.
- Sieve-native event text is stored and returned as written, except that writes containing a mask are refused.
- The MCP endpoint has no resources (only tools), so there is no resource path to check.
- Dry-run payloads drop keys named like `email`, `contact*`, `owner*`, `author*`, `password`, `api_key` and `token*`, at any depth. Strings that are not a field of the event get contacts masked.

## Target config allowlist

Shown: `enforce_draft_only`, `default_location_id`, `default_categories`, `default_collections`, `collections`, `category_map`, `lang`, `country`, `mock_mode`, `publisher_id`, and `base_url` / `url` (scheme and host only).

Everything else is hidden and counted in `config_keys_hidden`, including owner and organizer ids, emails, passwords, API keys, headers and extra fields. Credential values are never shown; `credential_keys` lists only the names.

## Adding a field to an MCP result

1. Do not spread a row or an object into a result. Build the result field by field in `src/mcp_privacy.py` (or in the small view helper that calls it).
2. If the field is free text written by staff, pass it through `mask_text` (or `mask_contacts` for contacts only).
3. If the field can name a person, make it `actor_view` (a `self` or reference), not the raw value.
4. If it is an error text from upstream or the database, use `tool_failure_message`. If the app writes the text on purpose, raise `OwnError`.
5. Add a value for the field to the seeded data in `tests/test_mcp_personal_data.py`, and call the tool in that test. The test fails if a listed tool is not called and if a seeded value appears in a response.
