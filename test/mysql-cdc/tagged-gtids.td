# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

$ set-sql-timeout duration=1s

#
# Tagged GTIDs (MySQL 8.4+) number their transactions separately from the
# untagged GTIDs of the same server.
#

> CREATE SECRET mysqlpass AS '${arg.mysql-root-password}'
> CREATE CONNECTION mysql_conn TO MYSQL (
    HOST mysql,
    USER root,
    PASSWORD SECRET mysqlpass
  )

$ mysql-connect name=mysql url=mysql://root@mysql password=${arg.mysql-root-password}

$ mysql-execute name=mysql
DROP DATABASE IF EXISTS public;
CREATE DATABASE public;
USE public;
CREATE TABLE t (f1 INT PRIMARY KEY);
SET gtid_next = 'AUTOMATIC:snapshot_tag';
INSERT INTO t VALUES (1);
INSERT INTO t VALUES (2);
SET gtid_next = 'AUTOMATIC';
INSERT INTO t VALUES (3);

> CREATE CLUSTER tagged_cluster SIZE '${arg.default-replica-size}';

> CREATE SOURCE mz_source IN CLUSTER tagged_cluster FROM MYSQL CONNECTION mysql_conn;
> CREATE TABLE t FROM SOURCE mz_source (REFERENCE public.t);

> SELECT * FROM t;
1
2
3

# Interleave tagged and untagged transactions during replication. The tags'
# transaction ids start at 1, below the untagged ones.
$ mysql-execute name=mysql
SET gtid_next = 'AUTOMATIC:repl_tag';
INSERT INTO t VALUES (4);
SET gtid_next = 'AUTOMATIC';
INSERT INTO t VALUES (5);
SET gtid_next = 'AUTOMATIC:snapshot_tag';
INSERT INTO t VALUES (6);
SET gtid_next = 'AUTOMATIC:repl_tag';
UPDATE t SET f1 = 40 WHERE f1 = 4;
SET gtid_next = 'AUTOMATIC';
DELETE FROM t WHERE f1 = 1;

> SELECT * FROM t;
2
3
5
6
40

# Restart the replica so replication resumes from a frontier that holds tagged
# GTIDs. Tagged transactions that were already ingested must not be replayed.
> ALTER CLUSTER tagged_cluster SET (REPLICATION FACTOR 0)

> SELECT count(*)
  FROM mz_cluster_replicas cr
  JOIN mz_clusters c ON (c.id = cr.cluster_id)
  WHERE c.name = 'tagged_cluster';
0

$ mysql-execute name=mysql
SET gtid_next = 'AUTOMATIC:repl_tag';
INSERT INTO t VALUES (7);
SET gtid_next = 'AUTOMATIC:new_tag';
INSERT INTO t VALUES (8);
SET gtid_next = 'AUTOMATIC';
INSERT INTO t VALUES (9);

> ALTER CLUSTER tagged_cluster SET (REPLICATION FACTOR 1)

> SELECT * FROM t;
2
3
5
6
7
8
9
40

> SELECT name, type, status, error FROM mz_internal.mz_source_statuses WHERE name = 'mz_source';
mz_source mysql running <null>

> DROP SOURCE mz_source CASCADE;
> DROP CLUSTER tagged_cluster;
