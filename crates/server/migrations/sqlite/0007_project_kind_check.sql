-- scope: region
-- `projects.kind` is `project` or `library` and nothing else: a value an edition or an operator
-- writes by hand is refused by the database, not found later as a project that is neither.
--
-- SQLite cannot add a CHECK to a column that exists. Rebuilding `projects` (create, copy, drop,
-- rename) is not safe here: with foreign keys on, dropping it would cascade through every table
-- that references it. So the same rule is two triggers, one for inserts and one for updates of
-- `kind`; PostgreSQL has a CHECK constraint (../postgres/0007_project_kind_check.sql). Rows that
-- exist are all `project`, as 0006 made them. They are not checked here: PostgreSQL validates the
-- rows that exist when it adds its constraint (and fails on a stray value); these triggers guard
-- only later writes.
--
-- Never edit this file once released: add 0008_<what>.sql instead.

CREATE TRIGGER trg_projects_kind_insert BEFORE INSERT ON projects
WHEN NEW.kind NOT IN ('project', 'library')
BEGIN
    SELECT RAISE(ABORT, 'projects.kind must be project or library');
END;

CREATE TRIGGER trg_projects_kind_update BEFORE UPDATE OF kind ON projects
WHEN NEW.kind NOT IN ('project', 'library')
BEGIN
    SELECT RAISE(ABORT, 'projects.kind must be project or library');
END;
