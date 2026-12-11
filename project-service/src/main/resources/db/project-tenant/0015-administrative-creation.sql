SET LOCAL ROLE taska_project_migrator;
-- Zero is an explicit administrative creation authority, never a membership generation.
-- The immutable creation envelope preserves it across quota/workflow recovery.
ALTER TABLE taska.project_creation_operations
 DROP CONSTRAINT project_creation_operations_actor_membership_generation_check;
ALTER TABLE taska.project_creation_operations
 ADD CONSTRAINT project_creation_actor_authority CHECK(actor_membership_generation>=0);
