-- scope: region
-- Libraries: a project is either a plain project or a library (`projects.kind`), and a library is
-- visible to the whole organisation or only to those with a role in it (`projects.org_visible`).
-- Every existing project becomes a plain, visible project.
--
-- Kept in step with ../sqlite/0006_libraries.sql: the two differ only in COLLATE "C".
--
-- Never edit this file once released: add 0007_<what>.sql instead.

ALTER TABLE projects ADD COLUMN kind VARCHAR(16) COLLATE "C" NOT NULL DEFAULT 'project';
ALTER TABLE projects ADD COLUMN org_visible BOOLEAN NOT NULL DEFAULT TRUE;
CREATE INDEX ix_projects_org_kind ON projects (org_id, kind);
