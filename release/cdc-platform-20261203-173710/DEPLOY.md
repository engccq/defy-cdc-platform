# Production deployment artifacts

- backend/cdc-platform-backend-0.1.0.jar: Spring Boot executable JAR.
- flink-job/cdc-platform-flink-job-0.1.0.jar: Flink application JAR; includes SQL SET adaptation.
- frontend-dist.tar.gz: frontend static files, rooted at dist/.
- sql/: migration references, NOT automatically executed by this package.

## Upgrade
1. Back up the database and existing deployment artifacts/configuration. Coordinate running jobs before deployment.
2. Inspect existing database columns and apply ONLY missing migrations in version order. In particular V10 adds task memory; V11 adds advanced checkpoint settings. V8/V9 may be required for older installations. Do not rerun applied ALTER scripts. schema.sql is for fresh installations, not an upgrade script.
3. Replace the backend and Flink job JARs at the paths used by your production configuration. Preserve production secrets/configuration; this package does not include .env or external credentials.
4. Restart the backend using the existing production launch configuration.
5. Extract frontend-dist.tar.gz and deploy the CONTENTS of dist/ to your static web root; replace index.html and assets together.
6. Verify task listing/editing, advanced settings and a controlled job submission. New job code/configuration takes effect on resubmission, not on running jobs.

Do not switch state backends or remove SinkMaterializer and blindly restore old checkpoints. Validate restore compatibility and CDC update/delete correctness first.
SQL SET currently supports quoted assignments for table.exec.* and table.optimizer.* only.
Flink/CDC/Iceberg/S3 runtime dependencies remain those installed in your cluster; they are not bundled here.

## Build checks
- backend: tests=84, failures=0, errors=0, skipped=0
- flink-job: tests=3, failures=0, errors=0, skipped=0
- Frontend: Vite build passed; bundle-size warning only.
