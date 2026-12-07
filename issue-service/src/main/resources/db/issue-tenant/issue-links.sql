SET LOCAL ROLE taska_issue_migrator;

CREATE TABLE taska.issue_links (
 tenant_id uuid NOT NULL, id uuid NOT NULL DEFAULT gen_random_uuid(), project_id uuid NOT NULL,
 source_issue_id uuid NOT NULL, target_issue_id uuid NOT NULL, link_type text NOT NULL,
 created_by uuid NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), deleted_at timestamptz,
 PRIMARY KEY(tenant_id,id),
 CHECK(source_issue_id<>target_issue_id),
 CHECK(link_type IN ('BLOCKS','DUPLICATES','RELATES_TO')),
 FOREIGN KEY(tenant_id,project_id,source_issue_id) REFERENCES taska.issues(tenant_id,project_id,id) ON DELETE CASCADE,
 FOREIGN KEY(tenant_id,project_id,target_issue_id) REFERENCES taska.issues(tenant_id,project_id,id) ON DELETE CASCADE
);
CREATE UNIQUE INDEX issue_links_directed_active ON taska.issue_links(tenant_id,source_issue_id,target_issue_id,link_type)
 WHERE deleted_at IS NULL AND link_type IN ('BLOCKS','DUPLICATES');
-- Оба composite FK задают единственный project пары; project_id в unique избыточен.
CREATE UNIQUE INDEX issue_links_related_active ON taska.issue_links(tenant_id,least(source_issue_id,target_issue_id),greatest(source_issue_id,target_issue_id))
 WHERE deleted_at IS NULL AND link_type='RELATES_TO';
CREATE INDEX issue_links_source_active ON taska.issue_links(tenant_id,source_issue_id) WHERE deleted_at IS NULL;
CREATE INDEX issue_links_target_active ON taska.issue_links(tenant_id,target_issue_id) WHERE deleted_at IS NULL;
CREATE INDEX issue_links_project ON taska.issue_links(tenant_id,project_id);
