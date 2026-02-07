-- Runs audit table
create table if not exists ingestion_runs (
  run_id uuid primary key,
  flow_run_id text not null,
  batch_id text not null,
  batch_hash text not null,
  started_at timestamptz not null,
  ended_at timestamptz,
  status text not null check (status in ('RUNNING','SUCCEEDED','FAILED')),
  raw_rows int not null default 0,
  clean_rows int not null default 0,
  rejected_rows int not null default 0,
  error_summary jsonb
);

-- One run per exact batch content (idempotence at batch level)
create unique index if not exists uq_ingestion_runs_batch
on ingestion_runs(batch_id, batch_hash);

-- RAW accepted rows (staging-like but persisted)
create table if not exists raw_events (
  row_id bigserial primary key,
  run_id uuid not null references ingestion_runs(run_id),
  batch_id text not null,
  row_hash text not null,
  ingested_at timestamptz not null default now(),
  payload jsonb not null
);

-- Idempotence at row level (same content should not duplicate)
create unique index if not exists uq_raw_events_rowhash
on raw_events(row_hash);

-- CLEAN validated rows
create table if not exists clean_events (
  row_id bigserial primary key,
  run_id uuid not null references ingestion_runs(run_id),
  batch_id text not null,
  row_hash text not null,
  loaded_at timestamptz not null default now(),

  -- Minimal strict schema example (you can adjust later)
  event_id text not null,
  event_ts timestamptz not null,
  sensor_id text not null,
  value_num numeric not null check (value_num >= 0 and value_num <= 100000)
);

create unique index if not exists uq_clean_events_rowhash
on clean_events(row_hash);

-- DEAD-LETTER / rejected rows (never deleted)
create table if not exists rejected_events (
  row_id bigserial primary key,
  run_id uuid not null references ingestion_runs(run_id),
  batch_id text not null,
  row_hash text not null,
  rejected_at timestamptz not null default now(),
  reason_code text not null,
  reason_detail jsonb not null,
  raw_payload jsonb not null
);

create unique index if not exists uq_rejected_events_rowhash
on rejected_events(row_hash);
