# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

> CREATE SECRET mysqlpass133 AS '${arg.mysql-root-password}'

> CREATE CONNECTION mysqc133 TO MYSQL (
    HOST mysql,
    USER root,
    PASSWORD SECRET mysqlpass133
  )

$ mysql-connect name=mysql url=mysql://root@mysql password=${arg.mysql-root-password}

$ mysql-execute name=mysql
DROP DATABASE IF EXISTS public;
CREATE DATABASE public;
USE public;
CREATE TABLE k1 (id INTEGER PRIMARY KEY, u INTEGER NOT NULL, v VARCHAR(16), UNIQUE KEY uq_u (u));
INSERT INTO k1 VALUES (1, 10, 'a'), (2, 20, 'b');
CREATE TABLE k2 (id INTEGER PRIMARY KEY, v VARCHAR(16));
INSERT INTO k2 VALUES (1, 'a'), (2, 'a');

> CREATE SOURCE da133 FROM MYSQL CONNECTION mysqc133;

# Excluding a unique key column keeps the primary key.
> CREATE TABLE k1 FROM SOURCE da133 (REFERENCE public.k1) WITH (EXCLUDE COLUMNS (u));

> SELECT id, v FROM k1 ORDER BY id;
1 a
2 b

> SELECT key FROM (SHOW INDEXES ON k1);

# Excluding the primary key column leaves a keyless table.
> CREATE TABLE k2 FROM SOURCE da133 (REFERENCE public.k2) WITH (EXCLUDE COLUMNS (id));

> SELECT v, count(*) FROM k2 GROUP BY v;
a 2

$ mysql-execute name=mysql
UPDATE k1 SET v = 'c' WHERE id = 2;
DELETE FROM k2 WHERE id = 1;
INSERT INTO k1 VALUES (3, 30, 'd');

> SELECT id, v FROM k1 ORDER BY id;
1 a
2 c
3 d

> SELECT v, count(*) FROM k2 GROUP BY v;
a 1
