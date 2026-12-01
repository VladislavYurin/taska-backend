SET LOCAL ROLE taska_issue_migrator;
CREATE TABLE taska.issue_comments (
 tenant_id uuid NOT NULL,project_id uuid NOT NULL,issue_id uuid NOT NULL,id uuid NOT NULL,
 author_user_id uuid NOT NULL,body text NOT NULL CHECK(length(btrim(body)) BETWEEN 1 AND 10000),
 created_at timestamptz NOT NULL,updated_at timestamptz NOT NULL,version integer NOT NULL CHECK(version>0),deleted_at timestamptz,
 PRIMARY KEY(tenant_id,id),FOREIGN KEY(tenant_id,project_id,issue_id) REFERENCES taska.issues(tenant_id,project_id,id) ON DELETE CASCADE
);
CREATE INDEX issue_comments_page ON taska.issue_comments(tenant_id,project_id,issue_id,created_at,id) WHERE deleted_at IS NULL;
CREATE TABLE taska.issue_worklogs (
 tenant_id uuid NOT NULL,project_id uuid NOT NULL,issue_id uuid NOT NULL,id uuid NOT NULL,
 author_user_id uuid NOT NULL,comment text CHECK(comment IS NULL OR length(comment)<=2000),spent_minutes integer NOT NULL CHECK(spent_minutes>0),work_date date NOT NULL,
 created_at timestamptz NOT NULL,updated_at timestamptz NOT NULL,version integer NOT NULL CHECK(version>0),deleted_at timestamptz,
 PRIMARY KEY(tenant_id,id),FOREIGN KEY(tenant_id,project_id,issue_id) REFERENCES taska.issues(tenant_id,project_id,id) ON DELETE CASCADE
);
CREATE INDEX issue_worklogs_page ON taska.issue_worklogs(tenant_id,project_id,issue_id,work_date DESC,created_at DESC,id DESC) WHERE deleted_at IS NULL;
CREATE TABLE taska.issue_subresource_receipts (
 tenant_id uuid NOT NULL,project_id uuid NOT NULL,issue_id uuid NOT NULL,actor_id uuid NOT NULL,
 action text NOT NULL,request_key text NOT NULL,request_hash text NOT NULL,result jsonb NOT NULL,
 PRIMARY KEY(tenant_id,actor_id,action,request_key),
 FOREIGN KEY(tenant_id,project_id,issue_id) REFERENCES taska.issues(tenant_id,project_id,id) ON DELETE CASCADE
);
