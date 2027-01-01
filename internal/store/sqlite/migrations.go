package sqlite

type migration struct {
	version int
	sql     string
}

var migrations = []migration{
	{
		version: 1,
		sql: `
CREATE TABLE IF NOT EXISTS auth_credentials (
	id TEXT PRIMARY KEY,
	kind TEXT NOT NULL,
	password_hash TEXT NOT NULL,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
	id_hash BLOB PRIMARY KEY,
	subject TEXT NOT NULL,
	created_at TEXT NOT NULL,
	expires_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sessions_expires_at ON sessions(expires_at);

CREATE TABLE IF NOT EXISTS api_tokens (
	id TEXT PRIMARY KEY,
	name TEXT NOT NULL,
	token_hash BLOB NOT NULL UNIQUE,
	subject TEXT NOT NULL,
	kind TEXT NOT NULL,
	created_at TEXT NOT NULL,
	expires_at TEXT,
	last_used_at TEXT,
	revoked_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_api_tokens_expires_at ON api_tokens(expires_at);

CREATE TABLE IF NOT EXISTS cluster_meta (
	key TEXT PRIMARY KEY,
	value TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
`,
	},
	{
		version: 2,
		sql: `
CREATE TABLE IF NOT EXISTS cluster_state (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	engine_json TEXT NOT NULL DEFAULT '{}',
	components_json TEXT NOT NULL DEFAULT '{}',
	storage_json TEXT NOT NULL DEFAULT '{}',
	acme_json TEXT NOT NULL DEFAULT '{}',
	domain TEXT NOT NULL DEFAULT '',
	cluster_revision INTEGER NOT NULL DEFAULT 0 CHECK (cluster_revision >= 0),
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS nodes (
	name TEXT PRIMARY KEY,
	control_plane INTEGER NOT NULL CHECK (control_plane IN (0, 1)),
	target TEXT NOT NULL DEFAULT '',
	host_key TEXT NOT NULL DEFAULT '',
	private_address TEXT NOT NULL,
	interface TEXT NOT NULL DEFAULT '',
	public_address TEXT NOT NULL DEFAULT '',
	architecture TEXT NOT NULL DEFAULT '',
	memory_mib INTEGER NOT NULL DEFAULT 0 CHECK (memory_mib >= 0),
	status TEXT NOT NULL CHECK (status IN ('active', 'pending-uninstall')),
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS operation_lock (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	operation_id TEXT NOT NULL,
	boot_id TEXT NOT NULL,
	acquired_at TEXT NOT NULL,
	expires_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS operations (
	id TEXT PRIMARY KEY,
	idempotency_key TEXT UNIQUE,
	kind TEXT NOT NULL,
	status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'interrupted')),
	boot_id TEXT NOT NULL,
	cluster_revision INTEGER NOT NULL DEFAULT 0,
	stages_json TEXT NOT NULL DEFAULT '[]',
	error TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	finished_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_operations_status ON operations(status);
CREATE INDEX IF NOT EXISTS idx_operations_created_at ON operations(created_at DESC);

CREATE TABLE IF NOT EXISTS operation_events (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	operation_id TEXT NOT NULL REFERENCES operations(id) ON DELETE CASCADE,
	event_type TEXT NOT NULL,
	payload_json TEXT NOT NULL,
	created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_operation_events_op_id ON operation_events(operation_id, id);
`,
	},
	{
		version: 3,
		sql: `
CREATE TABLE IF NOT EXISTS apps (
	project TEXT NOT NULL,
	environment TEXT NOT NULL,
	name TEXT NOT NULL,
	spec_json TEXT NOT NULL,
	secret_hashes_json TEXT NOT NULL DEFAULT '{}',
	source TEXT NOT NULL CHECK (source IN ('cli', 'console')),
	app_revision INTEGER NOT NULL DEFAULT 1 CHECK (app_revision >= 1),
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	PRIMARY KEY (project, environment, name)
);

ALTER TABLE operations ADD COLUMN app_revision INTEGER NOT NULL DEFAULT 0;
`,
	},
	{
		version: 4,
		sql: `
ALTER TABLE cluster_state ADD COLUMN ref TEXT NOT NULL DEFAULT '';
ALTER TABLE cluster_state ADD COLUMN features_json TEXT NOT NULL DEFAULT '{}';
ALTER TABLE cluster_state ADD COLUMN source TEXT NOT NULL DEFAULT '';
`,
	},
	{
		version: 5,
		sql: `
CREATE TABLE IF NOT EXISTS join_tokens (
	id TEXT PRIMARY KEY,
	secret_hash BLOB NOT NULL UNIQUE,
	bootstrap_token_id TEXT NOT NULL,
	node_name TEXT NOT NULL DEFAULT '',
	private_address TEXT NOT NULL DEFAULT '',
	public_address TEXT NOT NULL DEFAULT '',
	interface TEXT NOT NULL DEFAULT '',
	architecture TEXT NOT NULL DEFAULT '',
	memory_mib INTEGER NOT NULL DEFAULT 0 CHECK (memory_mib >= 0),
	target TEXT NOT NULL DEFAULT '',
	host_key TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL CHECK (status IN ('pending', 'prepared', 'used', 'revoked', 'failed', 'expired')),
	error TEXT NOT NULL DEFAULT '',
	bundle_fetched_at TEXT,
	created_at TEXT NOT NULL,
	expires_at TEXT NOT NULL,
	used_at TEXT,
	revoked_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_join_tokens_status ON join_tokens(status);
CREATE INDEX IF NOT EXISTS idx_join_tokens_expires_at ON join_tokens(expires_at);
`,
	},
	{
		version: 6,
		sql: `
CREATE TABLE IF NOT EXISTS app_revisions (
	project TEXT NOT NULL,
	environment TEXT NOT NULL,
	name TEXT NOT NULL,
	last_revision INTEGER NOT NULL CHECK (last_revision >= 0),
	PRIMARY KEY (project, environment, name)
);
INSERT OR IGNORE INTO app_revisions (project, environment, name, last_revision)
SELECT project, environment, name, app_revision FROM apps;
`,
	},
	{
		version: 7,
		sql: `
CREATE TABLE nodes_v7 (
	name TEXT PRIMARY KEY,
	control_plane INTEGER NOT NULL CHECK (control_plane IN (0, 1)),
	target TEXT NOT NULL DEFAULT '',
	host_key TEXT NOT NULL DEFAULT '',
	private_address TEXT NOT NULL,
	interface TEXT NOT NULL DEFAULT '',
	public_address TEXT NOT NULL DEFAULT '',
	architecture TEXT NOT NULL DEFAULT '',
	memory_mib INTEGER NOT NULL DEFAULT 0 CHECK (memory_mib >= 0),
	status TEXT NOT NULL CHECK (status IN ('active', 'pending-uninstall', 'uninstalling')),
	uninstall_token TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
INSERT INTO nodes_v7 (name, control_plane, target, host_key, private_address, interface, public_address, architecture, memory_mib, status, created_at, updated_at)
SELECT name, control_plane, target, host_key, private_address, interface, public_address, architecture, memory_mib, status, created_at, updated_at FROM nodes;
DROP TABLE nodes;
ALTER TABLE nodes_v7 RENAME TO nodes;

ALTER TABLE operation_lock ADD COLUMN durable INTEGER NOT NULL DEFAULT 0 CHECK (durable IN (0, 1));
ALTER TABLE operation_lock ADD COLUMN owner_token TEXT NOT NULL DEFAULT '';

ALTER TABLE operations ADD COLUMN target TEXT NOT NULL DEFAULT '';
ALTER TABLE operations ADD COLUMN request_hash TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS app_intents (
	project TEXT NOT NULL,
	environment TEXT NOT NULL,
	name TEXT NOT NULL,
	operation_id TEXT NOT NULL,
	expected_revision INTEGER NOT NULL CHECK (expected_revision >= 0),
	spec_json TEXT NOT NULL,
	expected_secret_hashes_json TEXT NOT NULL DEFAULT '{}',
	source TEXT NOT NULL CHECK (source IN ('cli', 'console')),
	stage TEXT NOT NULL CHECK (stage IN ('deploying', 'secrets_written')),
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	PRIMARY KEY (project, environment, name)
);

CREATE INDEX IF NOT EXISTS idx_operation_events_op_type_id ON operation_events(operation_id, event_type, id);
`,
	},
}
