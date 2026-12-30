# Release readiness checklist

Audit scope: 30 December 2026. This is an engineering portfolio release with synthetic data and free-tier hosting, not a production certification. The controls below distinguish implemented protections from remaining verification or operational work.

| Control | Evidence and remaining work |
|---|---|
| Authentication | Server-to-server trigger secret compared in constant time; no public scheduler login. Missing secret fails closed. |
| Authorization | Protected /status and /scrape, explicit source allowlist; Supabase server credentials never belong in the frontend. |
| Input validation | Valid HTTP(S) URLs, bounded rate-limit key storage and batch size checks; secret header length cap. |
| Database transactions | Each Supabase upsert batch is atomic; whole run is not. Idempotent replay preserves stable keys; partial failures may leave earlier batches committed. |
| API rate limiting | New 30 protected operations/minute per client (process-local); run lock prevents simultaneous scheduled/manual jobs. |
| Error handling | 401/409/503/429 API contracts; error type rather than provider error details in scheduler crash logs. |
| Automated testing | 12 offline unit tests + compileall + deterministic fixture report passed; HTTP integration requires runtime packages in CI. |
| Secret management | Private Supabase and Apify credentials, trigger secret; no scraping by default and no real credentials in fixture tests. |
| Dependency scanning | Weekly pip-audit workflow and Dependabot config; lockfile/runtime audit results require review. |
| Database migrations | Dashboard repository defines opportunity table schema and policies; review constraints before enabling writes. |
| Deployment pipeline | CI runs offline fixture and mocked HTTP integration; Docker deploy instructions; no active public scraping claimed. |
| Application monitoring | Public service health and protected last-run status, per-run summaries; continuous scheduler needs a reliable host. |
| Request logging | Generated request IDs, status, endpoint and elapsed time for protected operations; no token/header or query string logging. |
| Performance testing | Batch upserts with bounded batch sizes and deterministic fixture replay; offline 11,000-row synthetic deduplication regression test repeated five times, with a 5-second maximum budget; local median 119.3 ms and maximum 152.5 ms. Real source latency and sustained production throughput not benchmarked. |
| Accessibility | Operational HTTP service has no visual UI; accessible pipeline tour is in XShare Dashboard. |
| Mobile responsiveness | No mobile UI; dashboard is the user-facing surface. |
| Backup and recovery | Back up Supabase on authorized plan, preserve source/configuration metadata, and replay fixture to verify idempotency. No production restore exercise. |
| Rollback strategy | Deploy previous compatible container revision; keep scraping disabled during rollback and compare fixture report. No destructive cleanup. |
| Code review | PR checklist; independent human review not completed. |
| Security testing | Offline tests cover URL validation, deduplication, replay and limiter; mocked HTTP auth tests in CI. Real sources and production DB not exercised. |

## Release and rollback checklist

1. Review the diff and dependency advisory results. Run the repository CI and all applicable isolated tests; do not deploy a failed build.
2. Record the currently working deployment revision(s), configuration names (never values), and health endpoint. For persistent data, take a backup before any migration and prove a restore on a separate disposable database.
3. Deploy the reviewed revision; smoke test anonymous access, sign-in, ownership boundaries, invalid inputs and mobile navigation with synthetic data only. Never stress-test a free public deployment.
4. Check provider logs, error frequency and response latency. On regression, restore the previous compatible deployment, verify health and test the critical journey again. Data/schema rollback must be separately planned and validated.
5. Track outstanding controls as release blockers for real production use; do not claim independent review, zero vulnerabilities, availability SLOs or tested disaster recovery without evidence.
