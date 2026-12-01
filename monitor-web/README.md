# Mydot operating monitor — LOCAL STAGING DRAFT

Status: **NOT production-ready. No production deployment, role assignment, account creation, or invitation has been performed.**

## Intended access and addresses

- Todd (`todd@coilsteelprocessing.com`): retain the existing administrator account; administrators can open the operating monitor without granting any new role. For a Dot that must itself have read-only credentials, use a separate monitoring identity, not Todd's admin session.
- `kevin@coilsteelprocessing.com` and `kevin@cspllc.com`: approved intended recipients; no account existence or current role assumptions were made. No accounts were altered. Their email addresses are not authorization rules in code. The normal admin role assignment controls access.
- Each read-only identity uses only `operating_monitor` (draft ID 26; collision is checked before role upsert). Do not share credentials, put them in source, or reuse an administrator session for the Dot.

## URLs

Local synthetic preview: http://127.0.0.1:4176/monitor.html (this computer only; no production data).

Intended deployed sign-in URL, **not activated by this draft**:
https://bi.coilsteelprocessing.com/login.html?next=monitor.html

Intended deployed report URL:
https://bi.coilsteelprocessing.com/monitor.html

Existing administrator workflow URL:
https://bi.coilsteelprocessing.com/create-user.html

## Approved report scope

- Production: day / existing production shift / machine, tons and coil count only. Uses the existing `production_day` and shift definitions, with a maximum 31-day period.
- Downtime: day / shift, planned and unplanned minutes only. Latest resubmission per date/shift/operator is selected internally; employee identifiers and free text never leave the aggregate function. This source has no machine dimension.
- Freshness: production import success is **unknown**, because no production-success ledger was found among the inspected sources. Downtime's latest submission is displayed separately, never labeled as import completion. Both reports display the inclusive period and `America/New_York`.
- No customer or employee fields, order identifiers, raw records, exports, settings, arbitrary SQL, editing, or user administration are provided by the monitoring interface.
- No extra dashboards are approved by adding this role. Add a new report only after explicit approval and a server/data-contract review.

## Security boundary implemented in the draft

- Uses the existing Supabase Auth project, `/auth.js`, sign-in, and `user_roles` assignments. Monitoring login redirects to the dedicated page.
- API verifies the bearer token with Supabase `getUser` and reads roles from the database on every request. It does not trust localStorage or user_metadata for authorization. Revocation works without waiting for the JWT to expire.
- `MONITORING_ENABLED` is false unless explicitly set to `true`. Missing data credentials return 503; there is no service-role fallback.
- Monitoring data uses a separate `csp_monitor_reader` Postgres login, restricted to a single private, fixed aggregate function. The monitor's user never receives this database credential.
- Private aggregate function has an empty search_path and a NOLOGIN, non-superuser, non-bypass-RLS owner with SELECT access. Only csp_monitor_reader can execute it. Neither anon nor authenticated can call it or use the private schema.
- Requests accept only validated start/end dates. Unknown query parameters, all write methods, and unapproved monitor routes are rejected. Query arguments are parameterized. Responses are private/no-store; failures are errors, not zeros.
- Existing admin forms gain Operating Monitor and Revoke Monitoring controls. Invitations/registration and role replacement omit automatically adding Employee for monitoring accounts. Mixed monitoring + broad roles are rejected by the normal provisioning helper; Add Role refuses monitoring changes.

## Create / revoke after approval AND resolution of release blockers

1. Sign in with the normal CSP administrator account and open create-user.html.
2. Search for each address first. For a new read-only identity, choose only **Operating monitor (read-only; separate account)**, then use the existing invitation workflow. The user creates their own password through the existing registration process. No password is generated or returned by this implementation.
3. If an address already has broader app permissions, do not silently remove them. Either intentionally convert that identity to monitor-only using Save Roles, after reviewing the existing access, or use a separate approved email identity for the Dot.
4. Todd's existing admin account can view the monitor, but an automated Dot should not be signed into that administrator account if it must be restricted to read-only monitoring.
5. To revoke, locate the monitoring identity in the same admin page and click **Revoke Monitoring**. This removes only role 26; it neither deletes the person nor adds Employee. The next report request is denied even with a previously-issued token. Other existing roles are not changed.
6. To suspend ALL access for a broader existing account, follow the existing administrator account-removal/suspension process, after reviewing impact. Revoke Monitoring alone does not revoke unrelated permissions.

## Verification performed

`node --test monitoring.test.cjs bi-records.test.cjs`

17 focused tests passed using real embedded PostgreSQL (PGlite), loopback HTTP, synthetic records, and simulated authentication. Includes approved report load; source-level reads/writes denied; methods/exports/SQL/out-of-scope routes denied; invalid dates; private-function grants and ownership; role removal with an old token; default-disabled feature; existing BI Records role tests; admin revocation success/failure handling.

Safari visual QA verified the synthetic report and freshness messaging. Browser module scripts parse successfully.

This is NOT a hosted staging / live Supabase Auth end-to-end verification. The normal production/administrator route in the HTTP test is representative; the actual existing BI Records tests also run. Full hosted regression and Auth-project RLS testing remain pending.

## Release blockers — DO NOT deploy / invite yet

1. **Existing raw-data exposure:** Read-only inspection of BusinessDB found an existing SELECT-true policy for anon/authenticated on psdata_production_tags. A read-only unauthenticated request to the existing API B `/api/chart-data?table=psdata_production_tags_api&limit=50&select=control_number,customer_number` returned HTTP 200, count 50, with those two fields. No record values are saved in this package. A restricted monitoring account alone cannot eliminate these public paths. They must be closed and normal BI / TV / other consumers migrated and regression-tested before access isolation can be certified. Nothing in this draft changes those production surfaces.
2. **Auth project permissions:** Existing Auth-project users/user_roles and unrelated HR permissions must be tested with a real monitor identity in a separate test environment. MCP currently exposes BusinessDB only, so this was not independently certified.
3. **Shared server dependencies:** npm audit reports existing transitive issues (body-parser, follow-redirects, path-to-regexp, proxy-addr, qs, ws). See staging/monitor/dependency-audit.json. Their versions predate this draft; dependency remediation needs full backend regression before release.
4. No hosted staging exists. Local tests use a simulated identity provider. Stage the full app with a separate Auth project and data fixture before treating the provision/revoke UI and all normal roles as end-to-end verified.
5. Production import refresh success is not tracked in the inspected source. The UI explicitly reports Unknown. A future ledger must record successful import completion (including successful zero-row runs); never use max production date or page-fetch time as a substitute.

## Maintainer setup — not an approval to deploy

Backend work is isolated on branch `mydot-monitor-staging`, based on production source commit 680b049. No push was performed.

- `monitoring.js`: gated API, role helper, revocation handler, restricted database pool.
- `sql/monitor/operating-monitor.sql`: unapplied staging SQL draft, NOLOGIN database roles, private aggregate function.
- `monitor-web/`: frontend deployment candidates; do not upload auth.js blindly over newer live versions. Review the login and admin-page diff against live before deployment.
- `staging/monitor/`: synthetic fixture, loopback preview server, test evidence, dependency audit.

Run `npm ci`, then the test command above. Run `node staging/monitor/serve.cjs` to open the synthetic preview. It binds 127.0.0.1 only. **Never deploy staging/monitor/serve.cjs or its simulated sign-in module.**

For approved deployment, supply MONITOR_DATABASE_URL through the host's secret environment using ONLY the csp_monitor_reader login; keep certificate verification enabled and the pool small. Enable the login and set its generated password in a secure database administration workflow, not SQL source or shell/chat history. The SQL draft intentionally contains no credentials. Set MONITORING_ENABLED=true only after the release blockers and full staging acceptance checks pass.

No invitations or production updates are authorized by this document.
