# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Semi-synchronous replication with no replica to acknowledge makes MySQL wait
# between syncing the binlog and committing, so the ALTER TABLE event is
# readable for seconds before the schema change is visible.

$ set-sql-timeout duration=60s

> CREATE SECRET mysqlpass451 AS '${arg.mysql-root-password}'
> CREATE CONNECTION mysql_conn451 TO MYSQL (HOST mysql, USER root, PASSWORD SECRET mysqlpass451)

$ mysql-connect name=mysql url=mysql://root@mysql password=${arg.mysql-root-password}

$ mysql-execute name=mysql
DROP DATABASE IF EXISTS public;
CREATE DATABASE public;
USE public;
CREATE TABLE gap (f1 INTEGER PRIMARY KEY, f2 INTEGER, f3 INTEGER);
INSERT INTO gap VALUES (1, 1, 1);
CREATE TABLE pkgap (f1 INTEGER PRIMARY KEY, f2 INTEGER);
INSERT INTO pkgap VALUES (1, 1);
CREATE TABLE ctl (f1 INTEGER PRIMARY KEY, f2 INTEGER);
INSERT INTO ctl VALUES (1, 1);
INSTALL PLUGIN rpl_semi_sync_source SONAME 'semisync_source.so';
SET GLOBAL rpl_semi_sync_source_timeout = 8000;

> CREATE SOURCE mz_source451 FROM MYSQL CONNECTION mysql_conn451;
> CREATE TABLE gap FROM SOURCE mz_source451 (REFERENCE public.gap);
> CREATE TABLE pkgap FROM SOURCE mz_source451 (REFERENCE public.pkgap);
> CREATE TABLE ctl FROM SOURCE mz_source451 (REFERENCE public.ctl);

> SELECT * FROM gap;
1 1 1

> SELECT * FROM pkgap;
1 1

$ mysql-execute name=mysql
SET GLOBAL rpl_semi_sync_source_enabled = 1;
ALTER TABLE pkgap DROP PRIMARY KEY;
ALTER TABLE gap DROP COLUMN f3;
SET GLOBAL rpl_semi_sync_source_enabled = 0;
INSERT INTO gap VALUES (2, 2);
INSERT INTO pkgap VALUES (1, 1);
INSERT INTO ctl VALUES (2, 2);

> SELECT count(*) FROM ctl;
2

! SELECT * FROM gap;
contains:incompatible schema change

! SELECT * FROM pkgap;
contains:incompatible schema change
