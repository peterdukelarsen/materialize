# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER USER postgres WITH replication;
DROP SCHEMA IF EXISTS public CASCADE;
DROP PUBLICATION IF EXISTS mz_source;
CREATE SCHEMA public;
CREATE TABLE parent (id int, stage text);
ALTER TABLE parent REPLICA IDENTITY FULL;
CREATE TABLE child () INHERITS (parent);
ALTER TABLE child REPLICA IDENTITY FULL;
INSERT INTO parent SELECT i, 'P' FROM generate_series(1, 10) AS i;
INSERT INTO child SELECT i, 'C' FROM generate_series(100, 104) AS i;
CREATE TABLE pt (id int, stage text) PARTITION BY RANGE (id);
CREATE TABLE pt1 PARTITION OF pt FOR VALUES FROM (0) TO (100);
ALTER TABLE pt1 REPLICA IDENTITY FULL;
INSERT INTO pt SELECT i, 'PT' FROM generate_series(1, 7) AS i;
CREATE PUBLICATION mz_source FOR TABLE parent, pt1;

> CREATE SECRET pgpass382 AS 'postgres'

> CREATE CONNECTION pg382 TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgpass382
  )

> CREATE SOURCE mz_source382
  FROM POSTGRES CONNECTION pg382 (PUBLICATION 'mz_source')

> CREATE TABLE parent FROM SOURCE mz_source382 (REFERENCE parent)

> CREATE TABLE pt1 FROM SOURCE mz_source382 (REFERENCE pt1)

> SELECT count(*), max(id) FROM parent
10 10

> SELECT count(*) FROM pt1
7

$ postgres-execute connection=postgres://postgres:postgres@postgres
UPDATE child SET stage = 'C2' WHERE id = 100;
DELETE FROM child WHERE id = 101;
INSERT INTO parent VALUES (11, 'P');
INSERT INTO pt VALUES (8, 'PT');

> SELECT count(*), max(id) FROM parent
11 11

> SELECT count(*) FROM pt1
8

> SELECT count(*) FROM parent WHERE stage LIKE 'C%'
0
