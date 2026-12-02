-- The history of every assembly's component references: which document and state each component
-- was pinned to, for which states of the assembly. A row holds a component's pin for the
-- assembly's states `from_seq <= s < to_seq` (`to_seq` NULL: still current). The open rows of an
-- assembly are its `assembly_refs` rows; the journal writes both in the same savepoint.
--
-- Kept in step with ../sqlite/0002_assembly_ref_history.sql: the two differ only in COLLATE "C".
-- `document_id` has no foreign key: the row outlives a document deleted since, as
-- `assembly_refs.part_id` does.
--
-- Never edit this file once released: add 0003_<what>.sql instead.

CREATE TABLE assembly_ref_history (
    assembly_id VARCHAR(32) COLLATE "C" NOT NULL REFERENCES documents (id) ON DELETE CASCADE,
    component_id VARCHAR(200) COLLATE "C" NOT NULL,
    document_id VARCHAR(32) COLLATE "C" NOT NULL,
    document_seq BIGINT NOT NULL,
    from_seq BIGINT NOT NULL,
    to_seq BIGINT,
    PRIMARY KEY (assembly_id, component_id, from_seq)
);
CREATE INDEX ix_assembly_ref_history_from ON assembly_ref_history (assembly_id, from_seq);

-- Every reference already there has held since the assembly's first state as far as the server
-- knows.
INSERT INTO assembly_ref_history (assembly_id, component_id, document_id, document_seq, from_seq, to_seq)
SELECT assembly_id, component_id, part_id, seq, 0, NULL FROM assembly_refs;
