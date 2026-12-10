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
CREATE TABLE collist (id int PRIMARY KEY, a text, b text);
ALTER TABLE collist REPLICA IDENTITY FULL;
INSERT INTO collist SELECT i, 'a' || i, 'b' || i FROM generate_series(1, 3) AS i;
CREATE TABLE other (id int PRIMARY KEY);
ALTER TABLE other REPLICA IDENTITY FULL;
INSERT INTO other VALUES (1);
CREATE PUBLICATION mz_source FOR TABLE collist (id, a), other WITH (publish = 'insert');

> CREATE SECRET pgpass393 AS 'postgres'

> CREATE CONNECTION pg393 TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgpass393
  )

> CREATE SOURCE mz_source393
  FROM POSTGRES CONNECTION pg393 (PUBLICATION 'mz_source')

> CREATE TABLE collist FROM SOURCE mz_source393 (REFERENCE collist)

> CREATE TABLE other FROM SOURCE mz_source393 (REFERENCE other)

> SELECT count(*) FROM collist
3

$ postgres-execute connection=postgres://postgres:postgres@postgres
INSERT INTO collist VALUES (4, 'a4', 'b4');
INSERT INTO other VALUES (2);

! SELECT count(*) FROM collist
contains:column "b" was dropped or renamed upstream

> SELECT count(*) FROM other
2

$ postgres-execute connection=postgres://postgres:postgres@postgres
INSERT INTO other VALUES (3);

> SELECT count(*) FROM other
3

> SELECT status FROM mz_internal.mz_source_statuses WHERE name = 'other'
running
