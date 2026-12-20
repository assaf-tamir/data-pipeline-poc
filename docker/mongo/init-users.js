// Runs once, on the first start of an empty MongoDB volume (as the root user).
//   etl     : readWrite on the raw zone (Airflow extract tasks, Spark batch job)
//   analyst : read-only on the raw zone
const raw = db.getSiblingDB(process.env.MONGO_RAW_DB || "transit_raw");

raw.createUser({
  user: "etl",
  pwd: process.env.MONGO_ETL_PASSWORD,
  roles: [{ role: "readWrite", db: raw.getName() }],
});
raw.createUser({
  user: "analyst",
  pwd: process.env.MONGO_ANALYST_PASSWORD,
  roles: [{ role: "read", db: raw.getName() }],
});

// Every batch query filters by service_date; without these indexes each would be a
// full collection scan (see docs/performance.md, bonus 9).
for (const name of ["vehicle_pings", "gtfs_rides", "siri_rides", "gtfs_routes", "gtfs_ride_stops","siri_ride_stops",]) {
  raw.getCollection(name).createIndex({ service_date: 1 });
}
raw.vehicle_pings.createIndex({ service_date: 1, line_ref: 1 });
