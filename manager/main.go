package main

import (
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	iofs "io/fs"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"tag-publisher/shared"

	"github.com/joho/godotenv"
	_ "modernc.org/sqlite"
)

type BackupConfig struct {
	Daily     bool `json:"daily"`
	Weekly    bool `json:"weekly"`
	Monthly   bool `json:"monthly"`
	KeepCount int  `json:"keepCount"`
}

type GlobalWorkerBackupConfig struct {
	Daily     bool `json:"daily"`
	Weekly    bool `json:"weekly"`
	Monthly   bool `json:"monthly"`
	KeepCount int  `json:"keepCount"`
}

type WorkerBackupConfig struct {
	OverrideGlobal bool `json:"overrideGlobal"`
	Daily          bool `json:"daily"`
	Weekly         bool `json:"weekly"`
	Monthly        bool `json:"monthly"`
	KeepCount      int  `json:"keepCount"`
}

// Self-healing config tables to persist backup rules safely inside fleet.db
func EnsureBackupTable(db *sql.DB) {
	_, _ = db.Exec(`CREATE TABLE IF NOT EXISTS system_config (key TEXT PRIMARY KEY, value TEXT)`)
}

func LoadBackupConfig(db *sql.DB) BackupConfig {
	EnsureBackupTable(db)
	var val string
	err := db.QueryRow(`SELECT value FROM system_config WHERE key = 'backup_config'`).Scan(&val)
	if err != nil {
		return BackupConfig{Daily: false, Weekly: false, Monthly: false, KeepCount: 10}
	}
	var cfg BackupConfig
	_ = json.Unmarshal([]byte(val), &cfg)
	return cfg
}

func SaveBackupConfig(db *sql.DB, cfg BackupConfig) error {
	EnsureBackupTable(db)
	bytes, _ := json.Marshal(cfg)
	_, err := db.Exec(`INSERT INTO system_config (key, value) VALUES ('backup_config', ?) 
                       ON CONFLICT(key) DO UPDATE SET value = excluded.value`, string(bytes))
	return err
}

func LoadGlobalWorkerBackupConfig(db *sql.DB) GlobalWorkerBackupConfig {
	EnsureBackupTable(db)
	var val string
	err := db.QueryRow(`SELECT value FROM system_config WHERE key = 'global_worker_backup_config'`).Scan(&val)
	if err != nil {
		return GlobalWorkerBackupConfig{Daily: true, Weekly: true, Monthly: false, KeepCount: 15}
	}
	var cfg GlobalWorkerBackupConfig
	_ = json.Unmarshal([]byte(val), &cfg)
	return cfg
}

func SaveGlobalWorkerBackupConfig(db *sql.DB, cfg GlobalWorkerBackupConfig) error {
	EnsureBackupTable(db)
	bytes, _ := json.Marshal(cfg)
	_, err := db.Exec(`INSERT INTO system_config (key, value) VALUES ('global_worker_backup_config', ?) 
                       ON CONFLICT(key) DO UPDATE SET value = excluded.value`, string(bytes))
	return err
}

func LoadWorkerBackupConfig(db *sql.DB, workerId string) WorkerBackupConfig {
	EnsureBackupTable(db)
	var val string
	err := db.QueryRow(`SELECT value FROM system_config WHERE key = ?`, "worker_backup_"+workerId).Scan(&val)
	if err != nil {
		return WorkerBackupConfig{KeepCount: 10}
	}
	var cfg WorkerBackupConfig
	_ = json.Unmarshal([]byte(val), &cfg)
	return cfg
}

func SaveWorkerBackupConfig(db *sql.DB, workerId string, cfg WorkerBackupConfig) error {
	EnsureBackupTable(db)
	bytes, _ := json.Marshal(cfg)
	_, err := db.Exec(`INSERT INTO system_config (key, value) VALUES (?, ?) 
                       ON CONFLICT(key) DO UPDATE SET value = excluded.value`, "worker_backup_"+workerId, string(bytes))
	return err
}

func createBackup(db *sql.DB, prefix string) (string, error) {
	backupDir := os.Getenv("BACKUP_PATH")
	if backupDir == "" {
		backupDir = "/data/backups"
	}
	if err := os.MkdirAll(backupDir, 0755); err != nil {
		return "", fmt.Errorf("backup dir: %w", err)
	}

	timestamp := time.Now().Format("20060102-150405")
	filename := fmt.Sprintf("%s-%s.db", prefix, timestamp)
	fullPath := filepath.Join(backupDir, filename)

	if _, err := db.Exec(fmt.Sprintf("VACUUM INTO '%s'", fullPath)); err != nil {
		return "", fmt.Errorf("VACUUM INTO: %w", err)
	}

	if prefix != "manual" {
		enforceBackupLimits(backupDir, LoadBackupConfig(db))
	}

	log.Printf("[INFO] [Backup] Created %s", filename)
	return filename, nil
}

func createWorkerBackup(db *sql.DB, worker *shared.ManagedWorker, prefix string) (string, error) {
	if worker == nil || worker.Config == nil {
		return "", fmt.Errorf("invalid worker or configuration payload")
	}
	backupDir := os.Getenv("BACKUP_PATH")
	if backupDir == "" {
		backupDir = "/data/backups"
	}
	workerDir := filepath.Join(backupDir, "workers", worker.WorkerID)
	os.MkdirAll(workerDir, 0755)

	timestamp := time.Now().Format("20060102-150405")
	filename := fmt.Sprintf("%s-%s-template.json.gz", prefix, timestamp)
	fullPath := filepath.Join(workerDir, filename)

	f, err := os.Create(fullPath)
	if err != nil {
		return "", err
	}
	defer f.Close()

	// Apply GZIP compression streaming to the JSON payload
	gz := gzip.NewWriter(f)
	if err := json.NewEncoder(gz).Encode(worker.Config); err != nil {
		gz.Close()
		return "", err
	}
	gz.Close()

	// Enforce Limits
	cfg := LoadWorkerBackupConfig(db, worker.WorkerID)
	globalCfg := LoadGlobalWorkerBackupConfig(db)
	keepCount := globalCfg.KeepCount
	if cfg.OverrideGlobal {
		keepCount = cfg.KeepCount
	}

	if prefix != "manual" && keepCount > 0 {
		var scheduled []string
		for _, pfx := range []string{"daily", "weekly", "monthly"} {
			matches, _ := filepath.Glob(filepath.Join(workerDir, pfx+"-*-template.json.gz"))
			scheduled = append(scheduled, matches...)
		}
		if len(scheduled) > keepCount {
			sort.Strings(scheduled)
			for i := 0; i < len(scheduled)-keepCount; i++ {
				os.Remove(scheduled[i])
			}
		}
	}

	log.Printf("[INFO] [Worker Backup] Created %s template archive for %s", filename, worker.WorkerName)
	return filename, nil
}

func enforceBackupLimits(backupDir string, cfg BackupConfig) {
	if cfg.KeepCount <= 0 {
		return
	}
	var scheduled []string
	for _, pfx := range []string{"daily", "weekly", "monthly"} {
		matches, _ := filepath.Glob(filepath.Join(backupDir, pfx+"-*.db"))
		scheduled = append(scheduled, matches...)
	}
	if len(scheduled) <= cfg.KeepCount {
		return
	}
	sort.Strings(scheduled)
	for i := 0; i < len(scheduled)-cfg.KeepCount; i++ {
		if err := os.Remove(scheduled[i]); err == nil {
			log.Printf("[INFO] [Backup] Removed old backup: %s", filepath.Base(scheduled[i]))
		}
	}
}

func startBackupScheduler(dbMu *sync.RWMutex, dbPtr **sql.DB, fleetSvc *FleetService) {
	go func() {
		for {
			now := time.Now()
			nextRun := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 1, 0, 0, now.Location())
			time.Sleep(time.Until(nextRun))

			day := time.Now()

			// Safely grab the current active database pointer
			dbMu.RLock()
			currentDB := *dbPtr
			dbMu.RUnlock()

			// 1. Core Fleet DB Backups
			cfg := LoadBackupConfig(currentDB)
			if cfg.Daily {
				createBackup(currentDB, "daily")
			}
			if cfg.Weekly && day.Weekday() == time.Sunday {
				createBackup(currentDB, "weekly")
			}
			if cfg.Monthly && day.Day() == 1 {
				createBackup(currentDB, "monthly")
			}

			// 2. Individual Edge Worker (.json.gz) Backups
			globalWkrCfg := LoadGlobalWorkerBackupConfig(currentDB)
			workers, err := fleetSvc.ListWorkers()
			if err == nil {
				for i := range workers {
					w := workers[i]
					wCfg := LoadWorkerBackupConfig(currentDB, w.WorkerID)

					doDaily, doWeekly, doMonthly := globalWkrCfg.Daily, globalWkrCfg.Weekly, globalWkrCfg.Monthly
					if wCfg.OverrideGlobal {
						doDaily, doWeekly, doMonthly = wCfg.Daily, wCfg.Weekly, wCfg.Monthly
					}

					if doDaily {
						createWorkerBackup(currentDB, w, "daily")
					}
					if doWeekly && day.Weekday() == time.Sunday {
						createWorkerBackup(currentDB, w, "weekly")
					}
					if doMonthly && day.Day() == 1 {
						createWorkerBackup(currentDB, w, "monthly")
					}
				}
			}
		}
	}()
}

func isValidBackupFile(file string) bool {
	return (strings.HasSuffix(file, ".db") || strings.HasSuffix(file, ".json.gz")) &&
		!strings.Contains(file, "/") &&
		!strings.Contains(file, "\\") &&
		!strings.Contains(file, "..")
}

func getStaticFS() iofs.FS {
	if strings.ToLower(strings.TrimSpace(os.Getenv("DEV_STATIC"))) == "true" {
		log.Println("[INFO] [Web] DEV_STATIC=true, serving static assets from disk")
		return os.DirFS("../shared/static")
	}
	sub, err := iofs.Sub(shared.StaticFiles, "static")
	if err != nil {
		log.Fatalf("FATAL: unable to load embedded static assets: %v", err)
	}
	return sub
}

func main() {
	dirsToCheck := []string{}
	if exePath, err := os.Executable(); err == nil {
		dirsToCheck = append(dirsToCheck, filepath.Dir(exePath))
	}
	if wd, err := os.Getwd(); err == nil {
		dirsToCheck = append(dirsToCheck, wd)
	}

	loadedAny := false
	for _, dir := range dirsToCheck {
		for _, file := range []string{filepath.Join(dir, "dev.env"), filepath.Join(dir, ".env")} {
			if err := godotenv.Load(file); err == nil {
				loadedAny = true
				break
			}
		}
		if loadedAny {
			break
		}
	}

	logPath := os.Getenv("LOG_PATH")
	if logPath == "" {
		logPath = "/data/logs"
	}
	os.MkdirAll(logPath, os.ModePerm)

	today := time.Now().Format("2006-01-02")
	logFile, err := os.OpenFile(filepath.Join(logPath, "manager-"+today+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err == nil {
		log.SetOutput(io.MultiWriter(os.Stdout, logFile))
	}

	log.Println("[INFO] [Manager] Starting Tag Publisher Manager")

	dbPath := os.Getenv("FLEET_DB_PATH")
	if dbPath == "" {
		dbPath = "/data/fleet.db"
	}
	if dir := filepath.Dir(dbPath); dir != "." {
		os.MkdirAll(dir, os.ModePerm)
	}

	db, err := InitFleetDB(dbPath)
	if err != nil {
		log.Fatalf("FATAL (fleet DB): %v", err)
	}
	defer db.Close()

	var dbMu sync.RWMutex
	dbPtr := &db

	getDB := func() *sql.DB {
		dbMu.RLock()
		defer dbMu.RUnlock()
		return *dbPtr
	}

	jwtSecret := os.Getenv("JWT_SECRET")
	ldapServer := os.Getenv("LDAP_SERVER")
	ldapBaseDN := os.Getenv("LDAP_BASE_DN")
	authSvc := NewAuthService(getDB, jwtSecret, ldapServer, ldapBaseDN)
	fleetSvc := NewFleetService(getDB)

	go fleetSvc.HeartbeatMonitor()
	startBackupScheduler(&dbMu, dbPtr, fleetSvc)

	webPort := os.Getenv("WEB_PORT")
	if webPort == "" {
		webPort = "8090"
	}
	cleanPort := ":" + strings.TrimLeft(webPort, ":")
	apiSecret := os.Getenv("API_SECRET")

	server := StartWebServer(cleanPort, &dbMu, dbPtr, dbPath, fleetSvc, authSvc, apiSecret)

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	<-sigs

	log.Println("[INFO] [Manager] Shutting down")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("[ERROR] [Shutdown] HTTP server shutdown error: %v", err)
	}
	log.Println("[INFO] [Manager] Shutdown complete")
}

func (fs *FleetService) FlushStateCaches() {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.pendingWorkers = make(map[string]*shared.PendingWorker)
	fs.configPushes = make(map[string]QueuedConfig)
	fs.knownStatus = make(map[string]string)
}

func ExecOnlineDBRestore(dbMu *sync.RWMutex, dbPtr **sql.DB, dbPath, backupFilePath string, fleetSvc *FleetService) error {
	dbMu.Lock()
	defer dbMu.Unlock()

	if *dbPtr != nil {
		(*dbPtr).Close()
	}

	_ = os.Remove(dbPath + "-wal")
	_ = os.Remove(dbPath + "-shm")

	src, err := os.Open(backupFilePath)
	if err != nil {
		return fmt.Errorf("failed to open source backup payload: %w", err)
	}
	defer src.Close()

	dst, err := os.Create(dbPath)
	if err != nil {
		return fmt.Errorf("failed to create target tracking file: %w", err)
	}
	defer dst.Close()

	if _, err = io.Copy(dst, src); err != nil {
		return fmt.Errorf("failed file stream copy translation: %w", err)
	}

	newDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return fmt.Errorf("failed initialization on fresh sqlite connection layer: %w", err)
	}

	newDB.SetMaxOpenConns(1)
	newDB.SetMaxIdleConns(1)
	if _, err := newDB.Exec(`PRAGMA journal_mode=WAL;`); err != nil {
		return err
	}
	if _, err := newDB.Exec(`PRAGMA synchronous=NORMAL;`); err != nil {
		return err
	}

	*dbPtr = newDB

	fleetSvc.FlushStateCaches()

	log.Printf("[INFO] [Manager] Database successfully updated")
	return nil
}

func StartWebServer(port string, dbMu *sync.RWMutex, dbPtr **sql.DB, dbPath string, fleetSvc *FleetService, authSvc *AuthService, apiSecret string) *http.Server {
	mux := http.NewServeMux()

	RegisterAuthRoutes(mux, authSvc)

	staticFS := getStaticFS()
	fileServer := http.FileServer(http.FS(staticFS))

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" || r.URL.Path == "/index.html" {
			htmlBytes, err := iofs.ReadFile(staticFS, "index.html")
			if err == nil {
				htmlString := string(htmlBytes)
				injection := `<script>window.__APP_MODE__ = 'manager';</script></head>`
				htmlString = strings.Replace(htmlString, "</head>", injection, 1)
				w.Header().Set("Content-Type", "text/html")
				w.Write([]byte(htmlString))
				return
			}
		}
		fileServer.ServeHTTP(w, r)
	})

	requireViewer := AuthMiddleware(authSvc, "viewer")
	requireEditor := AuthMiddleware(authSvc, "admin") // "editor" role consolidated into "admin"
	requireAdmin := AuthMiddleware(authSvc, "admin")
	requireWorkerSecret := func(w http.ResponseWriter, r *http.Request) bool {
		if apiSecret == "" {
			return true
		}
		if r.Header.Get("X-API-Secret") != apiSecret {
			http.Error(w, "Invalid API secret", http.StatusUnauthorized)
			return false
		}
		return true
	}

	// BACKUP CONTROL ROUTING REST ENDPOINTS
	mux.Handle("/api/backups", requireAdmin(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backupDir := os.Getenv("BACKUP_PATH")
		if backupDir == "" {
			backupDir = "/data/backups"
		}
		switch r.Method {
		case http.MethodGet:
			dbMu.RLock()
			currentDB := *dbPtr
			dbMu.RUnlock()

			files, _ := filepath.Glob(filepath.Join(backupDir, "*.db"))
			sort.Sort(sort.Reverse(sort.StringSlice(files)))
			filenames := make([]string, len(files))
			for i, f := range files {
				filenames[i] = filepath.Base(f)
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"files":              filenames,
				"config":             LoadBackupConfig(currentDB),
				"globalWorkerConfig": LoadGlobalWorkerBackupConfig(currentDB),
			})
		case http.MethodPost:
			dbMu.RLock()
			currentDB := *dbPtr
			dbMu.RUnlock()

			var cfg BackupConfig
			if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if cfg.KeepCount <= 0 {
				cfg.KeepCount = 10
			}
			if err := SaveBackupConfig(currentDB, cfg); err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
			w.Write([]byte(`{"success":true}`))
		}
	})))

	mux.Handle("/api/backups/workers/", requireEditor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dbMu.RLock()
		currentDB := *dbPtr
		dbMu.RUnlock()

		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/backups/workers/"), "/")
		if len(parts) < 1 || parts[0] == "" {
			http.Error(w, "missing worker id", 400)
			return
		}
		workerId := parts[0]

		if workerId == "global" {
			var cfg GlobalWorkerBackupConfig
			if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
				http.Error(w, "Malformed backup configuration: "+err.Error(), http.StatusBadRequest)
				return
			}
			if err := SaveGlobalWorkerBackupConfig(currentDB, cfg); err != nil {
				http.Error(w, "Database persistence error: "+err.Error(), http.StatusInternalServerError)
				return
			}
			w.Write([]byte(`{"success":true}`))
			return
		}

		action := ""
		if len(parts) > 1 {
			action = parts[1]
		}

		backupDir := os.Getenv("BACKUP_PATH")
		if backupDir == "" {
			backupDir = "/data/backups"
		}
		workerDir := filepath.Join(backupDir, "workers", workerId)

		var targetWorker *shared.ManagedWorker
		workers, _ := fleetSvc.ListWorkers()
		for i := range workers {
			if workers[i].WorkerID == workerId {
				targetWorker = workers[i]
				break
			}
		}

		switch action {
		case "":
			files, _ := filepath.Glob(filepath.Join(workerDir, "*.json.gz"))
			sort.Sort(sort.Reverse(sort.StringSlice(files)))
			filenames := make([]string, len(files))
			for i, f := range files {
				filenames[i] = filepath.Base(f)
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"files":  filenames,
				"config": LoadWorkerBackupConfig(currentDB, workerId),
			})
		case "config":
			var cfg WorkerBackupConfig
			json.NewDecoder(r.Body).Decode(&cfg)
			SaveWorkerBackupConfig(currentDB, workerId, cfg)
			w.Write([]byte(`{"success":true}`))
		case "create":
			if targetWorker == nil {
				http.Error(w, "worker not found", 404)
				return
			}
			_, err := createWorkerBackup(currentDB, targetWorker, "manual")
			if err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
			w.Write([]byte(`{"success":true}`))
		case "delete":
			file := r.URL.Query().Get("file")
			if !isValidBackupFile(file) {
				http.Error(w, "invalid file", 400)
				return
			}
			os.Remove(filepath.Join(workerDir, file))
			w.Write([]byte(`{"success":true}`))
		case "download":
			file := r.URL.Query().Get("file")
			if !isValidBackupFile(file) {
				http.Error(w, "invalid file", 400)
				return
			}
			w.Header().Set("Content-Disposition", "attachment; filename="+file)
			w.Header().Set("Content-Type", "application/gzip")
			http.ServeFile(w, r, filepath.Join(workerDir, file))
		case "restore":
			if targetWorker == nil {
				http.Error(w, "worker not found", 404)
				return
			}
			file := r.URL.Query().Get("file")
			if !isValidBackupFile(file) {
				http.Error(w, "invalid file", 400)
				return
			}
			f, err := os.Open(filepath.Join(workerDir, file))
			if err != nil {
				http.Error(w, "file not found", 404)
				return
			}
			defer f.Close()

			gz, err := gzip.NewReader(f)
			if err != nil {
				http.Error(w, "unzip error", 500)
				return
			}
			defer gz.Close()

			var newConfig shared.AppConfig
			if err := json.NewDecoder(gz).Decode(&newConfig); err != nil {
				http.Error(w, "json parse error", 500)
				return
			}

			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{"success": true, "config": newConfig})
		}
	})))

	mux.Handle("/api/backups/create", requireAdmin(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", 405)
			return
		}
		dbMu.RLock()
		currentDB := *dbPtr
		dbMu.RUnlock()

		if _, err := createBackup(currentDB, "manual"); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.Write([]byte(`{"success":true}`))
	})))

	mux.Handle("/api/backups/delete", requireAdmin(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		file := r.URL.Query().Get("file")
		if !isValidBackupFile(file) {
			http.Error(w, "Invalid backup target path protection", 400)
			return
		}
		backupDir := os.Getenv("BACKUP_PATH")
		if backupDir == "" {
			backupDir = "/data/backups"
		}
		_ = os.Remove(filepath.Join(backupDir, file))
		w.Write([]byte(`{"success":true}`))
	})))

	mux.Handle("/api/backups/download", requireAdmin(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		file := r.URL.Query().Get("file")
		if !isValidBackupFile(file) {
			http.Error(w, "Invalid verification", 400)
			return
		}
		backupDir := os.Getenv("BACKUP_PATH")
		if backupDir == "" {
			backupDir = "/data/backups"
		}
		w.Header().Set("Content-Disposition", "attachment; filename="+file)
		w.Header().Set("Content-Type", "application/octet-stream")
		http.ServeFile(w, r, filepath.Join(backupDir, file))
	})))

	// FIXED: METHOD 2 RESTORATION PATH (Online structural snapshot rollback)
	mux.Handle("/api/backups/restore", requireAdmin(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		file := r.URL.Query().Get("file")
		if !isValidBackupFile(file) {
			http.Error(w, "Invalid transaction request verification", 400)
			return
		}
		backupDir := os.Getenv("BACKUP_PATH")
		if backupDir == "" {
			backupDir = "/data/backups"
		}
		backupPath := filepath.Join(backupDir, file)

		if err := ExecOnlineDBRestore(dbMu, dbPtr, dbPath, backupPath, fleetSvc); err != nil {
			log.Printf("[ERROR] [Manager] Online database recovery failed: %v", err)
			http.Error(w, "Online hot swap recovery cycle failed: "+err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true,"message":"Database snapshot restored online successfully."}`))
	})))

	// FIXED: METHOD 2 UPLOAD RESTORATION PATH (Online upload snapshot injection)
	mux.Handle("/api/restore-db", requireAdmin(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseMultipartForm(50 << 20); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		file, _, err := r.FormFile("file")
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		defer file.Close()

		// Store uploaded item temporarily into a temporary workspace target
		tempFile, err := os.CreateTemp("", "uploaded-restore-*.db")
		if err != nil {
			http.Error(w, "Failed to provision localized processing area", 500)
			return
		}
		defer os.Remove(tempFile.Name())
		defer tempFile.Close()

		if _, err = io.Copy(tempFile, file); err != nil {
			http.Error(w, "Failed stream write payload processing extraction", 500)
			return
		}
		tempFile.Close()

		if err := ExecOnlineDBRestore(dbMu, dbPtr, dbPath, tempFile.Name(), fleetSvc); err != nil {
			log.Printf("[ERROR] [Manager] External hot-swap data insertion transaction failed: %v", err)
			http.Error(w, "Online upload hot swap injection failed: "+err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true,"message":"External target snapshot synchronized online successfully."}`))
	})))

	// Tag Publisher Manager Logs API (requires admin role)
	mux.Handle("/api/system/logs", requireAdmin(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		logPath := os.Getenv("LOG_PATH")
		if logPath == "" {
			logPath = "/data/logs"
		}
		matches, _ := filepath.Glob(filepath.Join(logPath, "manager-*.log"))
		sort.Sort(sort.Reverse(sort.StringSlice(matches)))

		var filenames []string
		for _, f := range matches {
			filenames = append(filenames, filepath.Base(f))
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(filenames)
	})))

	mux.Handle("/api/system/logs/view", requireAdmin(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		file := r.URL.Query().Get("file")

		if !strings.HasPrefix(file, "manager-") || !strings.HasSuffix(file, ".log") || strings.Contains(file, "/") || strings.Contains(file, "\\") {
			http.Error(w, "Invalid log file", http.StatusBadRequest)
			return
		}

		logPath := os.Getenv("LOG_PATH")
		if logPath == "" {
			logPath = "/data/logs"
		}

		w.Header().Set("Content-Disposition", "inline; filename="+file)
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		http.ServeFile(w, r, filepath.Join(logPath, file))
	})))

	mux.HandleFunc("/api/fleet/diagnostics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if !requireWorkerSecret(w, r) {
			return
		}

		var req shared.DiagnosticStreamRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 5<<20)).Decode(&req); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		resp := fleetSvc.ProcessDiagnosticStream(&req)

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})

	mux.Handle("/api/fleet/workers", requireViewer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		workers, err := fleetSvc.ListWorkers()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(workers)
	})))

	mux.Handle("/api/fleet/worker-status", requireViewer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		workerID := r.URL.Query().Get("workerId")
		if workerID == "" {
			http.Error(w, "workerId required", http.StatusBadRequest)
			return
		}

		plcName := r.URL.Query().Get("plcName")
		statuses := fleetSvc.GetWorkerTagStatuses(workerID, plcName)

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"tags": statuses,
		})
	})))

	mux.Handle("/api/fleet/pending", requireViewer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		pending := fleetSvc.ListPendingWorkers()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(pending)
	})))

	mux.HandleFunc("/api/fleet/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		if !requireWorkerSecret(w, r) {
			return
		}

		var req shared.HeartbeatRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		resp := fleetSvc.ProcessHeartbeat(&req)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})

	mux.HandleFunc("/api/fleet/adopt", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		if !requireWorkerSecret(w, r) {
			return
		}

		var req shared.AdoptRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 10<<20)).Decode(&req); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		resp, err := fleetSvc.ProcessAdoption(&req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})

	mux.Handle("/api/fleet/adopt-pending", requireEditor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req struct {
			WorkerID string `json:"workerId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		joinID, err := fleetSvc.AdoptPendingWorker(req.WorkerID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"joinId": joinID})
	})))

	mux.Handle("/api/fleet/remove", requireAdmin(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req struct {
			WorkerID string `json:"workerId"`
			JoinID   string `json:"joinId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		if req.WorkerID == "" && req.JoinID != "" {
			wkr, err := fleetSvc.GetWorker(req.JoinID)
			if err == nil && wkr != nil {
				req.WorkerID = wkr.WorkerID
			}
		}
		if req.WorkerID == "" {
			http.Error(w, "Missing workerId", http.StatusBadRequest)
			return
		}

		if err := fleetSvc.RemoveWorker(req.WorkerID); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Write([]byte(`{"success":true}`))
	})))

	mux.Handle("/api/fleet/rename-worker", requireEditor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req struct {
			WorkerID   string `json:"workerId"`
			WorkerName string `json:"workerName"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		if err := fleetSvc.RenameWorker(req.WorkerID, req.WorkerName); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]bool{"success": true})
	})))

	mux.HandleFunc("/api/fleet/sync-state", func(w http.ResponseWriter, r *http.Request) {
		workerID := r.URL.Query().Get("workerId")
		isCluster := r.URL.Query().Get("isCluster") == "true"

		state := fleetSvc.GetSyncState(workerID, isCluster)

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"state": state})
	})

	mux.Handle("/api/fleet/push-config", requireEditor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req struct {
			WorkerID string            `json:"workerId"`
			JoinID   string            `json:"joinId"`
			Config   *shared.AppConfig `json:"config"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		if req.WorkerID == "" && req.JoinID != "" {
			wkr, err := fleetSvc.GetWorker(req.JoinID)
			if err == nil && wkr != nil {
				req.WorkerID = wkr.WorkerID
			}
		}
		if req.WorkerID == "" {
			http.Error(w, "Missing workerId", http.StatusBadRequest)
			return
		}

		if err := fleetSvc.SetPendingConfig(req.WorkerID, req.Config); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Write([]byte(`{"success":true}`))
	})))

	mux.Handle("/api/fleet/worker/", requireViewer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		joinID := strings.TrimPrefix(r.URL.Path, "/api/fleet/worker/")
		if joinID == "" {
			http.Error(w, "Missing joinId", http.StatusBadRequest)
			return
		}

		worker, err := fleetSvc.GetWorker(joinID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(worker)
	})))

	mux.Handle("/api/fleet/create-cluster", requireEditor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req struct {
			ClusterName string `json:"clusterName"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ClusterName == "" {
			http.Error(w, "Invalid request", http.StatusBadRequest)
			return
		}

		clusterID, err := fleetSvc.CreateCluster(req.ClusterName)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"clusterId": clusterID})
	})))

	mux.Handle("/api/fleet/assign-cluster", requireEditor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req struct {
			WorkerID  string `json:"workerId"`
			ClusterID string `json:"clusterId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.WorkerID == "" {
			http.Error(w, "Invalid request", http.StatusBadRequest)
			return
		}

		if err := fleetSvc.AssignWorkerToCluster(req.WorkerID, req.ClusterID); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Write([]byte(`{"success":true}`))
	})))

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	mux.HandleFunc("/api/fleet/logs", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		if !requireWorkerSecret(w, r) {
			return
		}

		workerID := r.Header.Get("X-Worker-ID")
		workerName := r.Header.Get("X-Worker-Name")
		if workerID == "" {
			http.Error(w, "Missing X-Worker-ID", http.StatusBadRequest)
			return
		}

		logPath := os.Getenv("LOG_PATH")
		if logPath == "" {
			logPath = "/data/logs"
		}

		safeName := strings.ReplaceAll(workerName, " ", "_")
		safeName = strings.ReplaceAll(safeName, "/", "_")

		shortID := workerID
		if len(shortID) > 8 {
			shortID = shortID[:8]
		}

		today := time.Now().Format("2006-01-02")
		cutoff := time.Now().AddDate(0, 0, -2).Format("2006-01-02")
		if matches, _ := filepath.Glob(filepath.Join(logPath, fmt.Sprintf("worker-*-%s-*.log", shortID))); matches != nil {
			for _, f := range matches {
				base := filepath.Base(f)
				dateStr := strings.TrimSuffix(base, ".log")
				if len(dateStr) < 10 {
					continue
				}
				dateStr = dateStr[len(dateStr)-10:]
				if _, err := time.Parse("2006-01-02", dateStr); err != nil {
					continue
				}
				if dateStr < cutoff {
					_ = os.Remove(f)
				}
			}
		}

		filename := filepath.Join(logPath, fmt.Sprintf("worker-%s-%s-%s.log", safeName, shortID, today))

		body, err := io.ReadAll(io.LimitReader(r.Body, 5<<20))
		if err != nil || len(body) == 0 {
			w.WriteHeader(http.StatusOK)
			return
		}

		f, err := os.OpenFile(filename, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
		if err == nil {
			f.Write(body)
			f.Close()
		}

		w.WriteHeader(http.StatusOK)
	})

	mux.HandleFunc("/api/fleet/worker-logs", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		workerID := r.URL.Query().Get("workerId")
		if workerID == "" {
			http.Error(w, "workerId required", http.StatusBadRequest)
			return
		}

		shortID := workerID
		if len(shortID) > 8 {
			shortID = shortID[:8]
		}

		logPath := os.Getenv("LOG_PATH")
		if logPath == "" {
			logPath = "/data/logs"
		}

		matches, _ := filepath.Glob(filepath.Join(logPath, fmt.Sprintf("worker-*-%s*.log", shortID)))
		filtered := make([]string, 0, len(matches))
		for _, f := range matches {
			name := filepath.Base(f)
			if strings.Contains(name, "-"+shortID+".log") || strings.Contains(name, "-"+shortID+"-") {
				filtered = append(filtered, f)
			}
		}
		sort.Sort(sort.Reverse(sort.StringSlice(filtered)))

		var filenames []string
		for _, f := range filtered {
			filenames = append(filenames, filepath.Base(f))
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(filenames)
	})

	mux.HandleFunc("/api/fleet/worker-logs/view", func(w http.ResponseWriter, r *http.Request) {
		file := r.URL.Query().Get("file")

		if !strings.HasPrefix(file, "worker-") || !strings.HasSuffix(file, ".log") || strings.Contains(file, "/") || strings.Contains(file, "\\") {
			http.Error(w, "Invalid log file", http.StatusBadRequest)
			return
		}

		logPath := os.Getenv("LOG_PATH")
		if logPath == "" {
			logPath = "/data/logs"
		}

		w.Header().Set("Content-Disposition", "inline; filename="+file)
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		http.ServeFile(w, r, filepath.Join(logPath, file))
	})

	// =========================================================
	// NOTIFICATION API ENDPOINTS
	// =========================================================

	mux.Handle("/api/notifications", requireViewer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		notifications, err := fleetSvc.GetActiveNotifications()
		if err != nil {
			http.Error(w, "Failed to fetch notifications: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if notifications == nil {
			notifications = []FleetNotification{}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(notifications)
	})))

	mux.Handle("/api/notifications/dismiss", requireEditor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req struct {
			ID       int64  `json:"id"`
			AlertKey string `json:"alertKey"`
			WorkerID string `json:"workerId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		var err error
		if req.ID > 0 {
			err = fleetSvc.DismissNotification(req.ID)
		} else if req.AlertKey != "" {
			err = fleetSvc.DismissNotificationByKey(req.AlertKey, req.WorkerID)
		} else {
			http.Error(w, "Must provide either 'id' or 'alertKey'", http.StatusBadRequest)
			return
		}

		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true}`))
	})))

	mux.Handle("/api/notifications/snooze", requireEditor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req struct {
			AlertKey      string `json:"alertKey"`
			WorkerID      string `json:"workerId"`
			SnoozeMinutes int    `json:"snoozeMinutes"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		if req.AlertKey == "" {
			http.Error(w, "alertKey is required", http.StatusBadRequest)
			return
		}

		if req.SnoozeMinutes <= 0 {
			req.SnoozeMinutes = 60 // Default 1 hour
		}
		snoozeUntil := time.Now().Add(time.Duration(req.SnoozeMinutes) * time.Minute).UnixMilli()

		if err := fleetSvc.SnoozeNotification(req.AlertKey, req.WorkerID, snoozeUntil); err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true}`))
	})))

	mux.Handle("/api/notifications/critical-unshown", requireViewer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		notifications, err := fleetSvc.GetUnshownCriticalNotifications()
		if err != nil {
			http.Error(w, "Failed to fetch notifications: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if notifications == nil {
			notifications = []FleetNotification{}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(notifications)
	})))

	mux.Handle("/api/notifications/mark-toast-shown", requireEditor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req struct {
			AlertKey string `json:"alertKey"`
			WorkerID string `json:"workerId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		if err := fleetSvc.MarkToastShown(req.AlertKey, req.WorkerID); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true}`))
	})))

	mux.Handle("/api/notifications/worker/", requireViewer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		workerID := strings.TrimPrefix(r.URL.Path, "/api/notifications/worker/")
		if workerID == "" {
			http.Error(w, "Missing worker ID", http.StatusBadRequest)
			return
		}

		notifications, err := fleetSvc.GetNotificationsByWorker(workerID)
		if err != nil {
			http.Error(w, "Failed to fetch notifications: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if notifications == nil {
			notifications = []FleetNotification{}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(notifications)
	})))

	// Tail worker logs persisted on manager by /api/fleet/logs uploads
	mux.Handle("/api/fleet/worker-logs/tail/", requireViewer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		workerID := strings.TrimPrefix(r.URL.Path, "/api/fleet/worker-logs/tail/")
		if workerID == "" {
			http.Error(w, "Missing worker ID", http.StatusBadRequest)
			return
		}

		worker, err := fleetSvc.getWorkerByWorkerID(workerID)
		if err != nil || worker == nil {
			http.Error(w, "Worker not found", http.StatusNotFound)
			return
		}

		shortID := workerID
		if len(shortID) > 8 {
			shortID = shortID[:8]
		}

		logPath := os.Getenv("LOG_PATH")
		if logPath == "" {
			logPath = "/data/logs"
		}

		matches, _ := filepath.Glob(filepath.Join(logPath, fmt.Sprintf("worker-*-%s*.log", shortID)))
		filtered := make([]string, 0, len(matches))
		for _, f := range matches {
			name := filepath.Base(f)
			if strings.Contains(name, "-"+shortID+".log") || strings.Contains(name, "-"+shortID+"-") {
				filtered = append(filtered, f)
			}
		}
		sort.Sort(sort.Reverse(sort.StringSlice(filtered)))

		if len(filtered) == 0 {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"workerID":   workerID,
				"workerName": worker.WorkerName,
				"lines":      []string{},
				"message":    "No uploaded worker logs found yet",
			})
			return
		}

		latestLog := filtered[0]
		content, err := os.ReadFile(latestLog)
		if err != nil {
			http.Error(w, "Failed to read worker log file", http.StatusInternalServerError)
			return
		}

		allLines := strings.Split(string(content), "\n")
		start := len(allLines) - 500
		if start < 0 {
			start = 0
		}
		tailLines := allLines[start:]

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"workerID":   workerID,
			"workerName": worker.WorkerName,
			"file":       filepath.Base(latestLog),
			"lines":      tailLines,
		})
	})))

	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		dbMu.RLock()
		currentDB := *dbPtr
		dbMu.RUnlock()

		if err := currentDB.Ping(); err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ready"))
	})

	var serverAddress = "0.0.0.0" + port
	log.Printf("[INFO] [Web] Tag Publisher Manager UI active on http://%s", serverAddress)

	server := &http.Server{Addr: serverAddress, Handler: mux}

	go func() {
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("FATAL: HTTP server failed: %v", err)
		}
	}()

	return server
}
