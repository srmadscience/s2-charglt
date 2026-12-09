# s2-charglt
SingleStore implementation of [Charglt](https://github.com/srmadscience/voltdb-charglt), but on SingleStore

It has the same basic functionality of charglt, but may be missing stuff  - see TODO

Far more documentation is available at the link above.

## See Also:

* [aerospike-charglt](https://github.com/srmadscience/aerospike-charglt)
* [lakebase-charglt](https://github.com/srmadscience/lakebase-charglt)
* [mariadb-charglt](https://github.com/srmadscience/mariadb-charglt)
* [mongodb-charglt](https://github.com/srmadscience/mongodb-charglt)
* [mysql-charglt](https://github.com/srmadscience/mysql-charglt)
* [oracle-charglt](https://github.com/srmadscience/oracle-charglt)
* [postgres-charglt](https://github.com/srmadscience/postgres-charglt)
* [redis-charglt](https://github.com/srmadscience/redis-charglt)
* [voltdb-charglt](https://github.com/srmadscience/voltdb-charglt)

## Installation

1. Run [create_db.sql](ddl/create_db.sql). It creates the 'charglt' database, tables and views.
2. Run [create_procs.sql](ddl/create_procs.sql)
3. Create 'X' users by running CreateChargingDemoData with:
```
127.0.0.1 100000 10 1000 root mypassword
```
   ... which is hostname, usercount, transactions-per-ms, max initial credit, user, password

4. Then run ChargingDemoTransactions with:

```
127.0.0.1 100000 10 120 30 root mypassword 4
```
   ... which is hostname, usercount, transactions-per-ms, duration seconds, query seconds, user, password, workercount

   (It exits with status 1 if it reaches less than 90% of the requested TPS.)

5. ...or the Key Value store demo (ChargingDemoKVStore) with:
```
127.0.0.1 100 1 60 15 100 50 root mypassword 4
```
   ... which is hostname, usercount, transactions-per-ms, duration seconds, query seconds, JSON size, delta proportion (%), user, password, workercount

A workercount of 0 makes the calls from the main thread, one at a time. Otherwise each user's calls go to
worker `userid % workercount`, each with its own connection.

[remove_db.sql](ddl/remove_db.sql) drops the tables, views and procedures again.

### Connection settings

The port is always 3306. These environment variables override the command line arguments:

| Variable      | Meaning   |
|---------------|-----------|
| `S2_HOST`     | hostname  |
| `S2_USER`     | user      |
| `S2_PASSWORD` | password  |

## Tests

`DDLTest` calls each procedure and checks its status codes and the rows it changes. `mvn test` (and so
`mvn package`) runs it, so it needs a `charglt` database with both DDL files loaded, on port 3306. Set
`S2_HOST`, `S2_USER` and `S2_PASSWORD` to point at it:

```
S2_HOST=127.0.0.1 S2_USER=root S2_PASSWORD=... mvn test
```

To build without a database, use `mvn package -DskipTests`.

**`DDLTest` deletes every row in `user_table`, `user_usage_table` and `user_recent_transactions`**, so
reload users with `CreateChargingDemoData` after running it.

## TODO

* I have yet to implement [ShowCurrentAllocations__promBL](https://github.com/srmadscience/voltdb-charglt/blob/master/ddl/create_db.sql#L144), which is used for running totals.
* This runs either using a single thread doing sync calls, or with multiple worker threads. I have yet to do scaled test of the latter.

## Status 

While this is fine to play with, it's not a fair representation of SingleStore at the moment.


