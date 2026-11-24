# Sentienta Bridge Release Notes

## November 24, 2026 - Sites You Sign In To

- One dedicated browser profile keeps your sign-ins on this computer, separate from your everyday browser. When Sentienta asks (or you choose), the Bridge opens a visible window at a site; you sign in by hand and close it. The Bridge never sees or stores your password, and the site is added to your approved sites (`~/.sentienta-bridge/browser-prototype/approved_sites.json`).
- The team can then use approved sites out of sight, whether or not any browser, tab or Sentienta page is open: `browser.site_view` reads up to two pages (text, a screenshot saved on this computer, any form's fields, and whether the site has signed you out), and `browser.site_prepare` fills a form without submitting it.
- `browser.site_submit` submits only after you approve in Sentienta: it refills exactly the approved fields, checks the form still matches, and presses the approved button. Password and file fields are never filled. Every submit is logged in `site_actions.log` with before and after screenshots.

## November 24, 2026 - Look-Only View of Your Sentienta Pages

- Added `browser.view_app`: the team can look at the owner's own Sentienta pages (https://beta.sentienta.ai) signed in as the owner, for walkthroughs and demos. Each page opens in an out-of-sight browser with a short-lived profile that is deleted afterwards; nothing is clicked, typed or submitted, and the page cannot leave the Sentienta origin. Up to three pages per call.
- The page's visible text goes back to the team; a screenshot of each page is saved on this computer under `~/.sentienta-bridge/browser-prototype/screenshots/app_tour/`, and only its location is sent.
- The sign-in comes from the Bridge's own paired session (it now also keeps the access token in memory). Other origins can be allowed for development with the `SENTIENTA_APP_ORIGINS` environment variable.

## November 23, 2026 - Work Without an Open Page

- When paired from the Sentienta v3 page, the Bridge can keep itself signed in: it renews its own sign-in before it expires and keeps every work queue's credentials current. The renewal token is held in memory only, sent only to Cognito, and cleared on unpair; restarting the Bridge requires pairing again.
- The Bridge asks Sentienta for pending v3 work about every 15 seconds and registers it, so the team's browser reads continue after the Sentienta page is closed. Queues it registered are retired once they are no longer pending.

## November 23, 2026 - Native Browser

- Added the `native_browser` service (`--service native_browser`): a dedicated-profile Chrome or Edge browser for Sentienta Workflow bridge calls.
- Added bounded page inspection across open Shadow DOM roots, verified navigation and field filling, and governed image attachment from approved local roots.
- Added read-only `browser.read_page` and `browser.read_url`, which return a rendered page's visible text, links and images after its content finishes loading. `browser.read_url` reads up to four pages in one call in a separate headless browser, so remote reads never open windows on screen. Nothing is clicked, filled or submitted.
- Publication remains a distinct operation and is not performed by the draft-preparation workflow.
- The Windows launcher now enables the native browser alongside Local File Services and OpenClaw.

## September 23, 2026 - Duplicate Bridge Detection

- Bridge startup now detects an existing compatible Sentienta Bridge before binding the configured port.
- A second Bridge exits with a clear message that identifies whether the existing Bridge is paired and, when safe, the paired account.
- An unrelated process occupying the port is reported separately with the configured port number and a safe next action.
- A bind race is rechecked and reported without exposing process details, secrets, tokens, or passcodes.

## August 12, 2026 - Faster Independent Service Polling

- Personal Bridge polling now checks independent service outbox channels concurrently instead of waiting for each bridge alias in sequence.
- The personal v2 entry point uses the shared concurrent polling implementation.
- This reduces avoidable startup latency for Local File Services and OpenClaw requests without changing permissions, pairing, execution, or result handling.

## August 3, 2026 - Simpler Local File Services Startup

- The Windows launcher now starts the recommended personal bridge with Local File Services and OpenClaw enabled.
- The bridge directory is approved as the default Local File Services root, so ordinary listing requests do not need to name a path.
- A caller may still provide an explicit path, but it must remain within an approved root.

## August 3, 2026 - Stable Multi-Tab Pairing

- Pairing another Sentienta browser tab now reuses the active unexpired bridge authorization.
- A second successful pairing no longer disconnects a tab that was already using the bridge.
- A running personal bridge now rejects pairing from a different Sentienta account and reports which account is already connected.
- Expired authorizations are still replaced normally.

## August 3, 2026 - Files-Only Directory Listings

- Local File Services directory calls can now request files only, folders only, or both.
- Filtering occurs before pagination so totals and continuation offsets match the requested item type.

## August 3, 2026 - Local File Services Result Continuation

- Directory listings now return total-count, offset, next-page, and remaining-count metadata.
- Truncated directory results can be continued with a subsequent natural-language request.
- Explicit requests for all files use the bridge's safe maximum page size.
## August 3, 2026 - Documentation Correction

- Added complete clone/download, installation, pairing, registration, validation, security, and troubleshooting instructions.
- Corrected the Enterprise Bridge example to require an active Sentienta Owner/Admin identity and a password supplied through an environment variable.
- Clarified that the personal bridge generates the six-digit pairing passcode.
- Clarified that Slack and GitHub are native Connected Services and that general MCP services and Zapier are not part of the public release.
- Improved the local approval page with user-facing service names and clearer Bridge wording.

## August 2, 2026 - Public Workrooms Release

This release prepares the personal and Enterprise Bridges for the Sentienta Workrooms public release.

### Included

- Current shared bridge core in `sentienta_bridge.py`
- Personal bridge entry point in `sentienta_bridge_v2.py`
- Enterprise bridge entry point in `sentienta_bridge_enterprise.py`
- Personal execution for participant-owned OpenClaw agents and approved local resources
- Enterprise execution for organization-controlled OpenClaw agents and approved local resources
- Workroom routing for personal and enterprise agents
- Enterprise polling backoff using the server-provided retry interval
- A 60-second default Enterprise Bridge heartbeat interval

### Connected Services

Slack and GitHub are supported by native Sentienta Connected Services. They do not require bridge credentials or bridge execution.

### Not Included

General MCP and Zapier are not part of this public release. Older experimental bridge options for those services are not a supported public interface.

### Upgrade and Validation

Replace all three Python files together, restart the bridge, then verify:

1. The bridge pairs or registers to the intended identity.
2. OpenClaw and the expected agents are online.
3. A read-only request completes.
4. The result returns to the correct personal conversation or Workroom.
5. Enterprise membership rules prevent unauthorized use of organization-controlled agents.

