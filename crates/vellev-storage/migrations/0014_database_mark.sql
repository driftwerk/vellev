-- A counter the nodes raise while they run, each value then put in the
-- primary store, so that a database restored to an earlier time is found
-- behind the store (DW-997). A constant default: nodes of the release
-- before neither read it nor write it.
ALTER TABLE vellev.cluster ADD COLUMN mark bigint NOT NULL DEFAULT 0;
