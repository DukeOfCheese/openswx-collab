-- scope: region
-- `projects.kind` is `project` or `library` and nothing else: a value an edition or an operator
-- writes by hand is refused by the database, not found later as a project that is neither.
--
-- SQLite cannot add a CHECK to a column that exists, so ../sqlite/0007_project_kind_check.sql
-- makes the same rule with two triggers. Rows that exist are all `project`, as 0006 made them.
--
-- Never edit this file once released: add 0008_<what>.sql instead.

ALTER TABLE projects ADD CONSTRAINT ck_projects_kind CHECK (kind IN ('project', 'library'));
