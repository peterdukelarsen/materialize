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
DROP ROLE IF EXISTS mz_role;
CREATE SCHEMA public;
CREATE ROLE mz_role LOGIN REPLICATION PASSWORD 'mz_role';
GRANT USAGE, CREATE ON SCHEMA public TO mz_role;
CREATE TABLE projects (id int, stage text);
ALTER TABLE projects REPLICA IDENTITY FULL;
INSERT INTO projects SELECT i, 'CREATED' FROM generate_series(1, 10) AS i;
GRANT SELECT ON projects TO mz_role;
ALTER TABLE projects ENABLE ROW LEVEL SECURITY;
CREATE TABLE owned (id int);
ALTER TABLE owned REPLICA IDENTITY FULL;
INSERT INTO owned VALUES (1), (2);
ALTER TABLE owned OWNER TO mz_role;
ALTER TABLE owned ENABLE ROW LEVEL SECURITY;
CREATE TABLE forced (id int);
ALTER TABLE forced REPLICA IDENTITY FULL;
INSERT INTO forced VALUES (1), (2);
ALTER TABLE forced OWNER TO mz_role;
ALTER TABLE forced ENABLE ROW LEVEL SECURITY;
ALTER TABLE forced FORCE ROW LEVEL SECURITY;
CREATE PUBLICATION mz_source FOR ALL TABLES;

> CREATE SECRET pgpass380 AS 'mz_role'

> CREATE CONNECTION pg380 TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER mz_role,
    PASSWORD SECRET pgpass380
  )

> CREATE SOURCE mz_source380
  FROM POSTGRES CONNECTION pg380 (PUBLICATION 'mz_source')

! CREATE TABLE projects FROM SOURCE mz_source380 (REFERENCE projects)
contains:one or more tables requires BYPASSRLS

! CREATE TABLE forced FROM SOURCE mz_source380 (REFERENCE forced)
contains:one or more tables requires BYPASSRLS

> CREATE TABLE owned FROM SOURCE mz_source380 (REFERENCE owned)

> SELECT count(*) FROM owned
2
