# loom
An extensible, enterprise-grade execution platform for Java. Weaves complex distributed operations, async workflows, and Sagas into a resilient, crash-safe fabric.

## Running the demo

The demo uses PostgreSQL-backed order, payment, inventory, and reservation tables.
Start PostgreSQL with `docker compose up -d postgres`, build the demo with
`mvn -pl loom-demo -am package`, then run
`java -jar loom-demo/target/loom-demo-1.0.0-SNAPSHOT.jar`.

On each application startup, the demo SQL scripts reset and seed the isolated
`ORD-2026` example. One payment has a database-backed transient failure to
demonstrate retries, and the seeded packing station is offline to demonstrate
compensation: charges are refunded and reserved stock is released. Set the
`online` value for `DEL-01` to `TRUE` in `loom-demo/src/resources/db/data.sql` to
run the success path instead.
