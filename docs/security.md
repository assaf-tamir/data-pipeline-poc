# Security (bonus 10)

Least privilege: every process gets the narrowest role that still lets it do its job, and
human readers get read-only roles. Roles are created on the first start of an empty
volume by [`docker/postgres/init.sh`](../docker/postgres/init.sh),
[`dwh_schema.sql`](../docker/postgres/sql/dwh_schema.sql) and
[`docker/mongo/init-users.js`](../docker/mongo/init-users.js).

## Roles

| Store | Role | Used by | Can | Cannot |
| --- | --- | --- | --- | --- |
| Postgres | `etl_writer` | Spark batch job, quality checks | own and write `staging` and `dwh` in `transit_dwh` | connect to `airflow`, use `public` |
| Postgres | `analyst_ro` | dashboards, ad-hoc SQL | `SELECT` on `dwh` (incl. tables created later, via default privileges) | write anything, read `staging`, create objects |
| Postgres | `postgres` | Airflow metadata DB only | superuser | - |
| MongoDB | `etl` | Airflow extract / load tasks, Spark | `readWrite` on `transit_raw` | anything outside `transit_raw` (e.g. `admin`) |
| MongoDB | `analyst` | exploration | `read` on `transit_raw` | insert / update / delete |
| MongoDB | `root` | container init only | everything | - |

Hardening that is easy to miss:

- `REVOKE ALL ON SCHEMA public FROM PUBLIC` in `transit_dwh`: nobody can create tables
  in `public` by accident.
- New databases grant `CONNECT` to `PUBLIC` by default. The first verification run below
  found that `etl_writer` could connect to the `airflow` database, so `init.sh` now
  revokes it on both databases.
- `ALTER DEFAULT PRIVILEGES ... GRANT SELECT ON TABLES TO analyst_ro`: tables the ETL role
  creates later are readable without a manual `GRANT`.
- Secrets come from `.env` (git-ignored); the values in `docker-compose.yml` are dev-only
  defaults. `detect-private-key` runs as a pre-commit hook.

## Verification (run against the live stack)

```text
-- analyst_ro: SELECT count(*) FROM dwh.fact_ride
3951
-- analyst_ro: INSERT INTO dwh.dim_operator ...
ERROR:  permission denied for table dim_operator
-- analyst_ro: DELETE FROM dwh.fact_ride
ERROR:  permission denied for table fact_ride
-- analyst_ro: SELECT count(*) FROM staging.fact_ride
ERROR:  permission denied for schema staging
-- analyst_ro: CREATE TABLE public.t (x int)
ERROR:  permission denied for schema public
-- etl_writer: connect to database airflow (after the fix)
DETAIL:  User does not have CONNECT privilege.
-- mongo analyst: db.gtfs_rides.insertOne({x: 1})
Unauthorized: not authorized on transit_raw to execute command { insert: "gtfs_rides", ... }
-- mongo analyst: db.gtfs_rides.countDocuments({})
3951
-- mongo etl: db.getSiblingDB("admin").system.users.find()
Unauthorized
```

To repeat, for example:

```shell
docker exec -e PGPASSWORD=analyst_dev_password poc-postgres \
  psql -h 127.0.0.1 -U analyst_ro -d transit_dwh -c "DELETE FROM dwh.fact_ride"
```
