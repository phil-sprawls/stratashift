# Security & Data Governance Policy

## Zero-Egress & PII/PHI Guarantees

StrataShift is built for regulated enterprise data environments (healthcare/PBM, financial services, insurance, and pharmaceuticals):

1. **Zero-LLM Core Mode:** `stratashift discover`, `stratashift excel-bridge`, `stratashift verify`, `stratashift spark-parity-sql`, and `stratashift verify-uc` run with **zero calls to external LLM APIs**.
2. **Zero Raw Data Egress for Lakehouse Parity:** `stratashift verify-uc` executes all 3 parity tiers (schema diff, aggregate profiles, key-aligned `FULL OUTER JOIN`, and `BIT_XOR(XXHASH64(*))` checksums) directly inside your Databricks SQL Warehouse. Only aggregate counts, checksums, and SHA-256 redacted sample keys are returned to the client.
3. **Corporate Gateway Controls:** When using AI-assisted translation, `EnterpriseGatewayBackend` supports private gateway URLs, custom corporate root CA bundles (`ca_bundle_path`), mTLS client certificates (`client_cert_path`), chargeback headers, and client-side rate limiting.
4. **No Credentials Committed:** Never commit `.env`, PAT tokens, corporate CA private keys, internal `.sas` scripts, `.log` files, or production datasets to public repositories.

## Reporting a Vulnerability

If you discover a security vulnerability in StrataShift (such as SQL injection in generated parity queries, path traversal in `.egp` extraction, or unintended secret leakage in logs/certificates), please **do not** open a public GitHub issue.

Instead, report it privately via GitHub Security Advisories on the repository (`Security` -> `Report a vulnerability`) or contact the maintainers directly. We will acknowledge receipt within 72 hours and coordinate a fix before public disclosure.
