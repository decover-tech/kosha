# Self-hosted Kosha

A durable single-machine install: Postgres (catalog), an S3-compatible object
store (segments and write-ahead log) and `kosha-server`, every image pinned
and pulled. Needs Docker with the compose plugin and curl.

```bash
git clone --depth 1 https://github.com/decover-tech/kosha && cd kosha/deploy/selfhost
./bootstrap.sh
set -a; . ./kosha.env; set +a     # KOSHA_HOST and KOSHA_API_KEY for every SDK
```

`bootstrap.sh` generates credentials once into `.env` (mode 600), starts the
stack, checks that the server is healthy, that authentication is on and that
the application key works, then writes `kosha.env`. Rerunning it reuses
`.env` and keeps the data. `./bootstrap.sh check` runs only the checks.

| Credential | Where | Use |
| --- | --- | --- |
| Application key (`KOSHA_APP_KEY`) | `.env`, `kosha.env` | SDKs; all scopes (read, write, namespace admin) of tenant `default` only |
| Admin key (`KOSHA_ADMIN_API_KEY`) | `.env` only | `/v1/admin/*` and the CLI's admin commands; never in applications |
| Postgres password, object store secret | `.env` only | the stack itself |

There is no unauthenticated mode. The application key can create and drop
the tenant's namespaces (applications usually manage their own); it cannot
reach `/v1/admin/*` or other tenants. Narrower keys (for example a
read/write key, `sk-...=default;scopes=read+write`, which cannot create
namespaces) go in `KOSHA_API_KEYS` (single-quoted in `.env`), comma
separated, followed by `docker compose up -d` (see
[configuration](../../docs/configuration.md)). The port binds to
`127.0.0.1:8080`; set `KOSHA_BIND` and `KOSHA_PORT` in `.env` to change that,
and put TLS in front of it before exposing it.

## What survives what

| Event | Effect |
| --- | --- |
| `kosha` process or container restart | nothing lost: acknowledged writes, deletions, schemas and branches |
| `docker compose down` / `up`, host reboot | nothing lost (named volumes are kept) |
| `kosha-data` volume lost | nothing lost: it is a cache; the WAL (`KOSHA_WAL_MODE=s3`) and segments are in the object store |
| `object-data` or `pg-data` volume lost | data loss: restore from backup |
| the machine's disk lost | data loss unless `object-data` and `pg-data` are backed up elsewhere |
| `docker compose down -v` | everything is deleted |

Writes are durable when acknowledged, not when flushed; no `flush` is needed.
`scripts/smoke/selfhost_restart.sh` checks the first three rows: it writes
documents, an update, a deletion, a schema and a branch, then restarts, then
recreates the stack, then deletes `kosha-data`, and verifies all of it each
time. This is a single machine: it does not survive losing that machine. For
that, point `KOSHA_S3_*` at a replicated object store (S3, GCS, R2) and
`DATABASE_URL` at a managed Postgres, or use the Helm/k8s deployment
([deployment model](../../docs/deployment-model.md),
[guarantees](../../docs/guarantees.md)).

## Backup and restore

Back up `.env`, the `pg-data` volume and the `object-data` volume together.
Stop writes first (`docker compose stop kosha`) for a consistent copy:

```bash
docker compose stop kosha
for v in pg-data object-data; do
  docker run --rm -v kosha-selfhost_$v:/v -v "$PWD":/b alpine tar czf /b/$v.tgz -C /v .
done
docker compose start kosha
```

Restore on a new machine: copy `.env` and the archives beside `compose.yaml`,
untar each archive into its (empty) volume with the same command using
`tar xzf`, then run `./bootstrap.sh`. With an external object store, use its
own versioning or replication instead of the `object-data` archive.

## Upgrade

Releases are pinned by tag. To upgrade, back up, set `KOSHA_IMAGE` in `.env`
to the new `decoverai/kosha:X.Y.Z` (read the [changelog](../../CHANGELOG.md)
first), then `./bootstrap.sh`. To roll back, set the previous tag back; a
release that changes the on-disk format says so in the changelog and is not
safe to roll back across.
