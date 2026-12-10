# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Two tables on one upstream table whose descriptions
# differ are snapshotted together.

$ set-sql-timeout duration=60s force=true

$ mysql-connect name=mysql url=mysql://root@mysql password=${arg.mysql-root-password}

$ mysql-execute name=mysql
DROP DATABASE IF EXISTS public;
CREATE DATABASE public;
USE public;
CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER);
INSERT INTO t VALUES (1, 10), (2, 20);
CREATE TABLE e (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER);
INSERT INTO e VALUES (1, 10, 100);

> CREATE SECRET mysqlpass AS '${arg.mysql-root-password}'
> CREATE CONNECTION mysql_conn TO MYSQL (
    HOST mysql,
    USER root,
    PASSWORD SECRET mysqlpass
  )

> CREATE CLUSTER sc SIZE 'scale=1,workers=2', REPLICATION FACTOR 0
> CREATE SOURCE s IN CLUSTER sc FROM MYSQL CONNECTION mysql_conn

> CREATE TABLE t_before FROM SOURCE s (REFERENCE public.t)
> CREATE TABLE e_before FROM SOURCE s (REFERENCE public.e) WITH (EXCLUDE COLUMNS (b))

$ mysql-execute name=mysql
ALTER TABLE t ADD COLUMN b INTEGER DEFAULT 30;
ALTER TABLE e DROP COLUMN b;

> CREATE TABLE t_after FROM SOURCE s (REFERENCE public.t)
> CREATE TABLE e_after FROM SOURCE s (REFERENCE public.e)

> ALTER CLUSTER sc SET (REPLICATION FACTOR 1)

> SELECT * FROM t_before
1 10
2 20

> SELECT * FROM t_after
1 10 30
2 20 30

> SELECT * FROM e_before
1 10

> SELECT * FROM e_after
1 10

$ mysql-execute name=mysql
INSERT INTO t VALUES (3, 31, 33);
INSERT INTO e VALUES (2, 20);

> SELECT * FROM t_before
1 10
2 20
3 31

> SELECT * FROM t_after
1 10 30
2 20 30
3 31 33

> SELECT * FROM e_before
1 10
2 20

> SELECT * FROM e_after
1 10
2 20
