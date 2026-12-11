CREATE TABLE tenants (id uuid PRIMARY KEY);
CREATE TABLE sessions (
 tenant_id uuid NOT NULL REFERENCES tenants(id), id uuid NOT NULL,
 parent_id uuid, fork_step int CHECK (fork_step >= 1),
 mode text NOT NULL CHECK (mode IN ('MANAGED','GUARD_ONLY')),
 status text NOT NULL CHECK (status IN ('READY','RUNNING',
 'PAUSED_APPROVAL','PAUSED_LOOP','PAUSED_BUDGET','PAUSED_UNKNOWN',
 'COMPLETED','FAILED','CANCELLED')),
 next_seq bigint NOT NULL DEFAULT 1 CHECK (next_seq >= 1),
 next_step int NOT NULL DEFAULT 1 CHECK (next_step >= 1),
 last_event_hash text NOT NULL DEFAULT repeat('0',64),
 policy_hash text NOT NULL, workflow_version text NOT NULL,
 tainted boolean NOT NULL DEFAULT false,
 budget_micros bigint NOT NULL CHECK (budget_micros >= 0),
 spent_micros bigint NOT NULL DEFAULT 0 CHECK (spent_micros >= 0),
 reserved_micros bigint NOT NULL DEFAULT 0 CHECK (reserved_micros >= 0),
 created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY (tenant_id,id),
 FOREIGN KEY (tenant_id,parent_id) REFERENCES sessions(tenant_id,id),
 CHECK ((parent_id IS NULL) = (fork_step IS NULL)),
 CHECK (parent_id IS NULL OR parent_id <> id),
 CHECK (spent_micros <= budget_micros),
 CHECK (reserved_micros <= budget_micros - spent_micros),
 CHECK (last_event_hash ~ '^[0-9a-f]{64}$')
);

CREATE TABLE events (
 tenant_id uuid NOT NULL, session_id uuid NOT NULL,
 seq bigint NOT NULL CHECK (seq >= 1), step_index int NOT NULL,
 kind text NOT NULL, payload jsonb NOT NULL,
 schema_version int NOT NULL DEFAULT 1 CHECK (schema_version >= 1),
 prev_hash text NOT NULL, event_hash text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY (tenant_id,session_id,seq),
 FOREIGN KEY (tenant_id,session_id) REFERENCES sessions(tenant_id,id),
 CHECK (step_index >= 0), CHECK (event_hash ~ '^[0-9a-f]{64}$'),
 CHECK (prev_hash ~ '^[0-9a-f]{64}$'));
CREATE TABLE checkpoints (
 tenant_id uuid NOT NULL, session_id uuid NOT NULL,
 step_index int NOT NULL CHECK (step_index >= 0),
 through_seq bigint NOT NULL, state jsonb NOT NULL,
 state_hash text NOT NULL CHECK (state_hash ~ '^[0-9a-f]{64}$'),
 PRIMARY KEY (tenant_id,session_id,step_index),
 FOREIGN KEY (tenant_id,session_id,through_seq)
   REFERENCES events(tenant_id,session_id,seq));
CREATE TABLE effects (
 tenant_id uuid NOT NULL, id uuid NOT NULL, session_id uuid NOT NULL,
 op_key text NOT NULL, args_hash text NOT NULL,
 status text NOT NULL CHECK (status IN
 ('INTENT','DISPATCHED','SUCCEEDED','FAILED','UNKNOWN')),
 provider_ref text, result jsonb,
 PRIMARY KEY (tenant_id,id), UNIQUE (tenant_id,op_key),
 FOREIGN KEY (tenant_id,session_id) REFERENCES sessions(tenant_id,id));

CREATE TABLE jobs (
 tenant_id uuid NOT NULL, id uuid NOT NULL, session_id uuid NOT NULL,
 step_index int NOT NULL CHECK (step_index >= 1),
 status text NOT NULL CHECK (status IN
 ('READY','LEASED','RUNNING','COMPLETED','FAILED','CANCELLED','PAUSED')),
 lease_until timestamptz, fence bigint NOT NULL DEFAULT 0 CHECK (fence>=0),
 PRIMARY KEY (tenant_id,id), UNIQUE (tenant_id,session_id,step_index),
 FOREIGN KEY (tenant_id,session_id) REFERENCES sessions(tenant_id,id));
CREATE TABLE approvals (
 tenant_id uuid NOT NULL, id uuid NOT NULL, session_id uuid NOT NULL,
 step_index int NOT NULL CHECK (step_index >= 1),
 args_hash text NOT NULL, policy_hash text NOT NULL,
 status text NOT NULL CHECK (status IN
 ('PENDING','APPROVED','REJECTED','EXPIRED','CONSUMED')),
 expires_at timestamptz NOT NULL, actor_id text, resolved_at timestamptz,
 PRIMARY KEY (tenant_id,id),
 FOREIGN KEY (tenant_id,session_id) REFERENCES sessions(tenant_id,id));
CREATE UNIQUE INDEX one_open_approval ON approvals
 (tenant_id,session_id,step_index) WHERE status IN ('PENDING','APPROVED');
CREATE TABLE grant_redemptions (
 tenant_id uuid NOT NULL, jti uuid NOT NULL, job_id uuid NOT NULL,
 fence bigint NOT NULL, expires_at timestamptz NOT NULL,
 redeemed_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY (tenant_id,jti),
 FOREIGN KEY (tenant_id,job_id) REFERENCES jobs(tenant_id,id));

CREATE TABLE idempotency_keys (
 tenant_id uuid NOT NULL, session_id uuid NOT NULL, route text NOT NULL,
 key text NOT NULL, request_hash text NOT NULL,
 status text NOT NULL CHECK (status IN ('PENDING','COMPLETED','UNKNOWN')),
 response jsonb, expires_at timestamptz NOT NULL,
 PRIMARY KEY (tenant_id,session_id,route,key),
 FOREIGN KEY (tenant_id,session_id) REFERENCES sessions(tenant_id,id));
CREATE TABLE session_create_idempotency (
 tenant_id uuid NOT NULL, key text NOT NULL, request_hash text NOT NULL,
 session_id uuid NOT NULL, response jsonb NOT NULL,
 expires_at timestamptz NOT NULL,
 PRIMARY KEY (tenant_id,key),
 FOREIGN KEY (tenant_id,session_id) REFERENCES sessions(tenant_id,id));
CREATE TABLE budget_reservations (
 tenant_id uuid NOT NULL, id uuid NOT NULL, session_id uuid NOT NULL,
 step_index int NOT NULL CHECK (step_index >= 1),
 attempt_no bigint NOT NULL CHECK (attempt_no >= 1),
 reserved_micros bigint NOT NULL CHECK (reserved_micros >= 0),
 settled_micros bigint CHECK (settled_micros >= 0),
 excess_micros bigint NOT NULL DEFAULT 0 CHECK (excess_micros >= 0),
 status text NOT NULL CHECK (status IN ('OPEN','SETTLED','RELEASED')),
 usage_source text CHECK (usage_source IN ('PROVIDER','CEILING','NONE')),
 deadline timestamptz NOT NULL, provider_request_id text,
 PRIMARY KEY (tenant_id,id),
 UNIQUE (tenant_id,session_id,step_index,attempt_no),
 FOREIGN KEY (tenant_id,session_id,step_index)
   REFERENCES jobs(tenant_id,session_id,step_index),
 CHECK (settled_micros IS NULL OR settled_micros <= reserved_micros),
 CHECK ((status='OPEN') = (settled_micros IS NULL)),
 CHECK (status <> 'RELEASED' OR settled_micros=0));
CREATE UNIQUE INDEX one_open_reservation ON budget_reservations
 (tenant_id,session_id,step_index) WHERE status='OPEN';
CREATE INDEX events_step ON events(tenant_id,session_id,step_index);
CREATE INDEX jobs_ready ON jobs(status,lease_until);
CREATE INDEX stale_budget ON budget_reservations(deadline)
 WHERE status='OPEN';
CREATE INDEX approval_expiry ON approvals(expires_at)
 WHERE status='PENDING';
