package main

import (
	"database/sql"

	_ "modernc.org/sqlite"
)

// InitFleetDB initializes the fleet database schema without persistent status tracking
func InitFleetDB(dbPath string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	// Pragmas for performance
	if _, err := db.Exec(`PRAGMA journal_mode=WAL;`); err != nil {
		return nil, err
	}
	if _, err := db.Exec(`PRAGMA synchronous=NORMAL;`); err != nil {
		return nil, err
	}
	if _, err := db.Exec(`PRAGMA busy_timeout=5000;`); err != nil {
		return nil, err
	}

	schema := `
    CREATE TABLE IF NOT EXISTS fleet_workers (
        worker_id TEXT PRIMARY KEY,
        join_id TEXT NOT NULL,
        worker_name TEXT NOT NULL,
        config_hash TEXT,
        config_json TEXT,
        last_heartbeat INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        is_cluster INTEGER DEFAULT 0,
        cluster_id TEXT DEFAULT ''
    );
  
	CREATE TABLE IF NOT EXISTS fleet_configs (
		hash TEXT PRIMARY KEY,
		config_json TEXT NOT NULL
	);

    CREATE TABLE IF NOT EXISTS pending_configs (
        worker_id TEXT PRIMARY KEY,
        config_json TEXT NOT NULL,
        created_at INTEGER NOT NULL
    );

    -- Fleet notifications table for worker and manager alerts
    CREATE TABLE IF NOT EXISTS fleet_notifications (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        alert_key TEXT NOT NULL,
        worker_id TEXT NOT NULL,
        worker_name TEXT NOT NULL,
        severity TEXT NOT NULL,
        source TEXT NOT NULL DEFAULT 'worker',
        message TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'active',
        snooze_until INTEGER DEFAULT 0,
        shown_toast INTEGER DEFAULT 0,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        UNIQUE(alert_key, worker_id)
    );

    CREATE INDEX IF NOT EXISTS idx_fleet_notifications_worker ON fleet_notifications(worker_id);
    CREATE INDEX IF NOT EXISTS idx_fleet_notifications_status ON fleet_notifications(status);

    -- Users table for local auth (bcrypt hashes)
    CREATE TABLE IF NOT EXISTS users (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        username TEXT UNIQUE NOT NULL,
        email TEXT,
        password_hash TEXT NOT NULL,
        role TEXT NOT NULL DEFAULT 'viewer',
        auth_type TEXT NOT NULL DEFAULT 'local',
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
    );

    -- Sessions table for JWT refresh tokens
    CREATE TABLE IF NOT EXISTS sessions (
        id TEXT PRIMARY KEY,
        user_id INTEGER NOT NULL,
        expires_at INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS settings (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    );
    `

	if _, err := db.Exec(schema); err != nil {
		return nil, err
	}

	// Migration: add columns if missing (for existing databases)
	// Note: SQLite doesn't support NOT NULL in ALTER TABLE ADD COLUMN for existing rows,
	// so we add columns as nullable with defaults, then application ensures non-null values
	db.Exec(`ALTER TABLE users ADD COLUMN email TEXT`)
	db.Exec(`ALTER TABLE fleet_notifications ADD COLUMN source TEXT DEFAULT 'worker'`)
	db.Exec(`ALTER TABLE fleet_notifications ADD COLUMN snooze_until INTEGER DEFAULT 0`)
	db.Exec(`ALTER TABLE fleet_notifications ADD COLUMN shown_toast INTEGER DEFAULT 0`)

	// Ensure any NULL source values get the default
	db.Exec(`UPDATE fleet_notifications SET source = 'worker' WHERE source IS NULL`)

	// Create index on source column AFTER migration ensures column exists
	db.Exec(`CREATE INDEX IF NOT EXISTS idx_fleet_notifications_source ON fleet_notifications(source)`)

	return db, nil
}
