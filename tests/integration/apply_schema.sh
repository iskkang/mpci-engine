#!/usr/bin/env bash
# Apply the repository schema to an EMPTY, disposable database (never production).
# usage: tests/integration/apply_schema.sh "postgresql://postgres:postgres@localhost:5432/mpci_test"
set -euo pipefail
DSN="$1"
case "$DSN" in
  *localhost*|*127.0.0.1*) ;;
  *) echo "refusing to touch a non-local database: $DSN" >&2; exit 2 ;;
esac
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
run() { psql "$DSN" -v ON_ERROR_STOP=1 -q -f "$1"; }
run "$ROOT/tests/integration/bootstrap_roles.sql"
for f in schema.sql schema_v3_mpci_history.sql schema_v4_ais_supplement.sql schema_v5_portwatch_history.sql \
         schema_v6_mpci_widget.sql schema_v7_mjpi.sql schema_v8_portwatch_resilience.sql; do
  run "$ROOT/$f"
done
# v8 must be idempotent: applying it twice is part of the test
run "$ROOT/schema_v8_portwatch_resilience.sql"
psql "$DSN" -v ON_ERROR_STOP=1 -q -c "GRANT ALL ON ALL TABLES IN SCHEMA public TO service_role;
  GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO service_role; NOTIFY pgrst, 'reload schema';"
echo "schema applied to $DSN"
