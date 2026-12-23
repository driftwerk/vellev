-- How many restores a partition has had in its incarnation, counted in the
-- statement that commits each one, so that what a collection holds is told
-- from what it held before a restore put it back (DW-672). A constant
-- default, so that nodes of the release before, inserting rows without it,
-- keep working through a rolling deploy; they do not count a restore they
-- make, so no restore is made while a node of that release runs.
ALTER TABLE vellev.partitions ADD COLUMN restores bigint NOT NULL DEFAULT 0;

-- Which coordinator this is, as of its last renewal: an id given here and
-- kept, renewed by `vellev coordinator renew-era` after the database is
-- restored from a backup of itself, which gives back the values of its
-- counters and its sequence as they were, and so tells what it says from
-- what it said before. Not the cluster's id, which is written into its
-- backups and where they lie, and which renewing would orphan them from.
ALTER TABLE vellev.cluster ADD COLUMN era uuid NOT NULL DEFAULT gen_random_uuid();
