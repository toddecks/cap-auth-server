# CSP read-only report viewer — December 1, 2026

Production: https://bi.coilsteelprocessing.com/login.html?next=monitor.html

The user approved all existing analytics report tabs, including customer and employee breakdowns. operating_monitor remains an exclusive role (26); existing credentials remain unchanged. Read-only report permissions are checked against live roles on every server request. No exports, mutations, arbitrary SQL/AI queries, settings or user management are granted. Raw base tables and sales-order datasets remain outside the allowlist. PO/release/instructions/raw JSON fields are removed from monitor report responses. Raw BusinessDB anon/authenticated SELECT grants remain revoked.

Tabs reuse the existing report pages; Alarm Logs and saved OptiSigns content have dedicated read-only displays. Quote/pricing tools, Todd Requests and NFL are separate applications rather than BI reports and are not granted.

Create/revoke using normal create-user.html monitoring role workflow. No invites or scheduled runs were created. Credentials are not stored in source. Source refresh is unknown where no import completion ledger exists; retrieval timestamps must not be described as successful source refresh.

Validation: local middleware tests cover authenticated report reads, restricted data/field/export denial, normal roles, revocation, relation injection and repeated filters. Existing monitoring/PostgreSQL permission/provisioning and BI Records tests also pass. Hosted live checks must be recorded after deployment.
