package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"log"

	"tag-publisher/shared"

	_ "modernc.org/sqlite"
)

func InitConfigDB(dbPath string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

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
    CREATE TABLE IF NOT EXISTS plcs (
        name TEXT PRIMARY KEY,
        enabled BOOLEAN DEFAULT 1,
        host TEXT,
        port INTEGER DEFAULT 0,
        type TEXT,
        path TEXT,
        rack INTEGER DEFAULT 0,
        slot INTEGER DEFAULT 0,
        connection_type INTEGER DEFAULT 0,
        use_master_rate BOOLEAN,
        master_rate_ms INTEGER,
        use_large_forward_open BOOLEAN DEFAULT 1
    );

    CREATE TABLE IF NOT EXISTS plc_tags (
        plc_name TEXT,
        name TEXT DEFAULT '',
        address TEXT,
        enabled BOOLEAN DEFAULT 1,
        data_type TEXT,
        scan_rate_ms INTEGER,
        db_number INTEGER,
        offset INTEGER,
        length INTEGER
    );

    CREATE INDEX IF NOT EXISTS idx_plc_tags_plc_name ON plc_tags(plc_name);

    CREATE TABLE IF NOT EXISTS agents (
        name TEXT PRIMARY KEY,
        enabled BOOLEAN,
        client_id TEXT,
        host TEXT,
        port INTEGER,
        topic_format TEXT,
        user TEXT,
        pass TEXT,
        qos INTEGER,
        publish_mode TEXT DEFAULT 'raw',
        use_tls BOOLEAN DEFAULT 0,
        validate_cert BOOLEAN DEFAULT 0,
        store_and_forward BOOLEAN DEFAULT 0
    );

    CREATE TABLE IF NOT EXISTS mappings (
        agent_name TEXT,
        enabled BOOLEAN,
        plc_name TEXT,
        address TEXT,
        topic TEXT,
        pub_interval_ms INTEGER,
        on_change_only BOOLEAN,
        custom_topic BOOLEAN DEFAULT 0
    );

    CREATE INDEX IF NOT EXISTS idx_mappings_agent_name ON mappings(agent_name);

    CREATE TABLE IF NOT EXISTS settings (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS metadata (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    );

    -- Local notifications table for standalone mode
    CREATE TABLE IF NOT EXISTS local_notifications (
        alert_key TEXT PRIMARY KEY,
        severity TEXT NOT NULL,
        source TEXT NOT NULL DEFAULT 'worker',
        message TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'active',
        snooze_until INTEGER DEFAULT 0,
        shown_toast INTEGER DEFAULT 0,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
    );

    -- Users table for standalone auth (bcrypt hashes)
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

    -- Sessions table for standalone auth
    CREATE TABLE IF NOT EXISTS sessions (
        id TEXT PRIMARY KEY,
        user_id INTEGER NOT NULL,
        expires_at INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );
    `

	if _, err := db.Exec(schema); err != nil {
		return nil, err
	}

	// Migration: add email column if missing
	db.Exec(`ALTER TABLE users ADD COLUMN email TEXT`)
	// Migration: add auth_type column if missing (for LDAP support)
	db.Exec(`ALTER TABLE users ADD COLUMN auth_type TEXT NOT NULL DEFAULT 'local'`)
	// Migration: add notification columns if missing (no NOT NULL - SQLite limitation)
	db.Exec(`ALTER TABLE local_notifications ADD COLUMN source TEXT DEFAULT 'worker'`)
	db.Exec(`ALTER TABLE local_notifications ADD COLUMN snooze_until INTEGER DEFAULT 0`)
	db.Exec(`ALTER TABLE local_notifications ADD COLUMN shown_toast INTEGER DEFAULT 0`)
	// Ensure any NULL source values get the default
	db.Exec(`UPDATE local_notifications SET source = 'worker' WHERE source IS NULL`)

	return db, nil
}

func InitQueueDB(dbPath string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	var autoVacuum int
	if err := db.QueryRow(`PRAGMA auto_vacuum;`).Scan(&autoVacuum); err != nil {
		return nil, err
	}
	if autoVacuum != 2 { // 2 = INCREMENTAL
		if _, err := db.Exec(`PRAGMA auto_vacuum=INCREMENTAL;`); err != nil {
			return nil, err
		}
		if _, err := db.Exec(`VACUUM;`); err != nil {
			return nil, err
		}
		log.Printf("[Queue DB] Rebuilt database to enable incremental auto-vacuum")
	}
	// Enable auto_vacuum so disk space is reclaimed when rows are deleted
	if _, err := db.Exec(`PRAGMA auto_vacuum=INCREMENTAL;`); err != nil {
		return nil, err
	}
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
    CREATE TABLE IF NOT EXISTS outbound_queue (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        agent_name TEXT,
        topic TEXT NOT NULL,
        payload BLOB NOT NULL,
        qos INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        msg_count INTEGER NOT NULL DEFAULT 1
    );

    CREATE INDEX IF NOT EXISTS idx_outbound_queue_agent
        ON outbound_queue(agent_name, id);
    `

	if _, err := db.Exec(schema); err != nil {
		return nil, err
	}

	return db, nil
}

func LoadConfigFromDB(db *sql.DB) (*shared.AppConfig, error) {
	cfg := &shared.AppConfig{}

	pRows, err := db.Query(`
        SELECT name, enabled, host, port, type, path, rack, slot, connection_type,
               use_master_rate, master_rate_ms, use_large_forward_open
        FROM plcs`)
	if err != nil {
		return nil, err
	}

	var plcs []shared.PLC
	for pRows.Next() {
		var p shared.PLC
		p.Tags = []shared.PLCTag{}

		if err := pRows.Scan(
			&p.Name, &p.Enabled, &p.Host, &p.Port, &p.Type, &p.Path,
			&p.Rack, &p.Slot, &p.ConnectionType,
			&p.UseMasterRate, &p.MasterRateMs, &p.UseLargeForwardOpen,
		); err != nil {
			pRows.Close()
			return nil, err
		}
		plcs = append(plcs, p)
	}
	pRows.Close()
	if err := pRows.Err(); err != nil {
		return nil, err
	}

	for i := range plcs {
		tRows, err := db.Query(`
            SELECT name, address, enabled, data_type, scan_rate_ms,
                   db_number, offset, length
            FROM plc_tags
            WHERE plc_name = ?`, plcs[i].Name)
		if err != nil {
			return nil, err
		}

		for tRows.Next() {
			var t shared.PLCTag
			if err := tRows.Scan(
				&t.Name, &t.Address, &t.Enabled, &t.DataType,
				&t.ScanRateMs, &t.DBNumber, &t.Offset, &t.Length,
			); err != nil {
				tRows.Close()
				return nil, err
			}
			plcs[i].Tags = append(plcs[i].Tags, t)
		}
		tRows.Close()
		if err := tRows.Err(); err != nil {
			return nil, err
		}
	}

	cfg.PLCs = plcs

	aRows, err := db.Query(`
        SELECT name, enabled, client_id, host, port, topic_format,
               user, pass, qos, publish_mode, use_tls, validate_cert,
               store_and_forward
        FROM agents`)
	if err != nil {
		return nil, err
	}

	var agents []shared.Agent
	for aRows.Next() {
		var a shared.Agent
		a.Mappings = []shared.Mapping{}

		if err := aRows.Scan(
			&a.Name, &a.Enabled, &a.ClientId,
			&a.Host, &a.Port, &a.TopicFormat,
			&a.User, &a.Pass,
			&a.Qos, &a.PublishMode,
			&a.UseTLS, &a.ValidateCert,
			&a.StoreAndForward,
		); err != nil {
			aRows.Close()
			return nil, err
		}
		agents = append(agents, a)
	}
	aRows.Close()
	if err := aRows.Err(); err != nil {
		return nil, err
	}

	for i := range agents {
		mRows, err := db.Query(`
            SELECT enabled, plc_name, address, topic,
                   pub_interval_ms, on_change_only, custom_topic
            FROM mappings
            WHERE agent_name = ?`, agents[i].Name)
		if err != nil {
			return nil, err
		}

		for mRows.Next() {
			var m shared.Mapping
			if err := mRows.Scan(
				&m.Enabled, &m.PlcName, &m.Address,
				&m.Topic, &m.PubIntervalMs, &m.OnChangeOnly, &m.CustomTopic,
			); err != nil {
				mRows.Close()
				return nil, err
			}
			agents[i].Mappings = append(agents[i].Mappings, m)
		}
		mRows.Close()
		if err := mRows.Err(); err != nil {
			return nil, err
		}
	}

	cfg.Agents = agents
	return cfg, nil
}

func SaveConfigToDB(db *sql.DB, cfg *shared.AppConfig) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.Exec(`
        DELETE FROM plcs;
        DELETE FROM plc_tags;
        DELETE FROM agents;
        DELETE FROM mappings;
    `); err != nil {
		return err
	}

	stmtPLC, err := tx.Prepare(`
        INSERT INTO plcs (
            name, enabled, host, port, type, path, rack, slot, connection_type,
            use_master_rate, master_rate_ms, use_large_forward_open
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmtPLC.Close()

	stmtTag, err := tx.Prepare(`
        INSERT INTO plc_tags (
            plc_name, name, address, enabled, data_type,
            scan_rate_ms, db_number, offset, length
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmtTag.Close()

	stmtAgent, err := tx.Prepare(`
        INSERT INTO agents (
            name, enabled, client_id, host, port, topic_format,
            user, pass, qos, publish_mode, use_tls,
            validate_cert, store_and_forward
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmtAgent.Close()

	stmtMapping, err := tx.Prepare(`
        INSERT INTO mappings (
            agent_name, enabled, plc_name, address, topic,
            pub_interval_ms, on_change_only, custom_topic
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmtMapping.Close()

	for _, p := range cfg.PLCs {
		if _, err := stmtPLC.Exec(
			p.Name, p.Enabled, p.Host, p.Port, p.Type, p.Path,
			p.Rack, p.Slot, p.ConnectionType, p.UseMasterRate,
			p.MasterRateMs, p.UseLargeForwardOpen,
		); err != nil {
			return err
		}

		for _, t := range p.Tags {
			if _, err := stmtTag.Exec(
				p.Name, t.Name, t.Address, t.Enabled,
				t.DataType, t.ScanRateMs,
				t.DBNumber, t.Offset, t.Length,
			); err != nil {
				return err
			}
		}
	}

	for _, a := range cfg.Agents {
		if _, err := stmtAgent.Exec(
			a.Name, a.Enabled, a.ClientId,
			a.Host, a.Port, a.TopicFormat,
			a.User, a.Pass,
			a.Qos, a.PublishMode,
			a.UseTLS, a.ValidateCert,
			a.StoreAndForward,
		); err != nil {
			return err
		}

		for _, m := range a.Mappings {
			if _, err := stmtMapping.Exec(
				a.Name, m.Enabled, m.PlcName,
				m.Address, m.Topic,
				m.PubIntervalMs, m.OnChangeOnly, m.CustomTopic,
			); err != nil {
				return err
			}
		}
	}

	return tx.Commit()
}

func SaveSetting(db *sql.DB, key, value string) error {
	_, err := db.Exec(
		`INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)`,
		key, value,
	)
	return err
}

func LoadSetting(db *sql.DB, key string) (string, error) {
	row := db.QueryRow(`SELECT value FROM settings WHERE key = ?`, key)
	var value string
	if err := row.Scan(&value); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", nil
		}
		return "", err
	}
	return value, nil
}

type BackupConfig struct {
	Daily     bool `json:"daily"`
	Weekly    bool `json:"weekly"`
	Monthly   bool `json:"monthly"`
	KeepCount int  `json:"keepCount"`
}

func SaveBackupConfig(db *sql.DB, cfg BackupConfig) error {
	b, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	return SaveSetting(db, "backup_config", string(b))
}

func LoadBackupConfig(db *sql.DB) BackupConfig {
	val, err := LoadSetting(db, "backup_config")
	if err != nil || val == "" {
		return BackupConfig{KeepCount: 10}
	}
	var cfg BackupConfig
	if err := json.Unmarshal([]byte(val), &cfg); err != nil {
		return BackupConfig{KeepCount: 10}
	}
	if cfg.KeepCount <= 0 {
		cfg.KeepCount = 10
	}
	return cfg
}
