package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	iofs "io/fs"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "net/http/pprof"

	"tag-publisher/shared"

	"github.com/joho/godotenv"
)

func getStaticFS() iofs.FS {
	if strings.ToLower(strings.TrimSpace(os.Getenv("DEV_STATIC"))) == "true" {
		log.Println("[INFO] [Web] DEV_STATIC=true, serving static assets from disk")
		// Point up one directory to the shared folder for local live-reloading
		return os.DirFS("../shared/static")
	}

	// Load from the shared embed.FS package
	sub, err := iofs.Sub(shared.StaticFiles, "static")
	if err != nil {
		log.Fatalf("FATAL: unable to load embedded static assets: %v", err)
	}
	return sub
}

type DailyLogger struct {
	LogDir   string
	mu       sync.Mutex
	currDate string
	currFile *os.File
}

func (l *DailyLogger) Write(p []byte) (n int, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	today := time.Now().Format("2006-01-02")

	if l.currDate != today || l.currFile == nil {
		if l.currFile != nil {
			l.currFile.Close()
		}
		l.currDate = today

		cutoff := time.Now().AddDate(0, 0, -2).Format("2006-01-02")
		if matches, _ := filepath.Glob(filepath.Join(l.LogDir, "gateway-*.log")); matches != nil {
			for _, f := range matches {
				base := filepath.Base(f)
				dateStr := strings.TrimSuffix(strings.TrimPrefix(base, "gateway-"), ".log")
				if dateStr < cutoff {
					os.Remove(f)
				}
			}
		}

		filename := filepath.Join(l.LogDir, "gateway-"+today+".log")
		l.currFile, err = os.OpenFile(filename, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
		if err != nil {
			l.currFile = nil
			os.Stderr.WriteString("[DailyLogger] failed to open log file: " + err.Error() + "\n")
			return len(p), nil
		}
	}

	return l.currFile.Write(p)
}

func createBackup(db *sql.DB, configDB *sql.DB, prefix string) (string, error) {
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
		enforceBackupLimits(backupDir, LoadBackupConfig(configDB))
	}

	log.Printf("[INFO] [Backup] Created %s", filename)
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

func startBackupScheduler(dbMu *sync.RWMutex, dbPtr **sql.DB, fleetMember *FleetMember) {
	go func() {
		for {
			now := time.Now()
			nextRun := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 1, 0, 0, now.Location())
			time.Sleep(time.Until(nextRun))

			if fleetMember != nil && fleetMember.IsManagedMode() {
				continue
			}

			// Safely grab the current active database pointer
			dbMu.RLock()
			currentDB := *dbPtr
			dbMu.RUnlock()

			cfg := LoadBackupConfig(currentDB)
			day := time.Now()

			if cfg.Daily {
				if _, err := createBackup(currentDB, currentDB, "daily"); err != nil {
					log.Printf("[ERROR] [Backup] Daily backup failed: %v", err)
				}
			}
			if cfg.Weekly && day.Weekday() == time.Sunday {
				if _, err := createBackup(currentDB, currentDB, "weekly"); err != nil {
					log.Printf("[ERROR] [Backup] Weekly backup failed: %v", err)
				}
			}
			if cfg.Monthly && day.Day() == 1 {
				if _, err := createBackup(currentDB, currentDB, "monthly"); err != nil {
					log.Printf("[ERROR] [Backup] Monthly backup failed: %v", err)
				}
			}
		}
	}()
}

func isValidLogFile(file string) bool {
	return strings.HasPrefix(file, "gateway-") &&
		strings.HasSuffix(file, ".log") &&
		!strings.Contains(file, "/") &&
		!strings.Contains(file, "\\") &&
		!strings.Contains(file, "..")
}

func isValidBackupFile(file string) bool {
	return strings.HasSuffix(file, ".db") &&
		!strings.Contains(file, "/") &&
		!strings.Contains(file, "\\") &&
		!strings.Contains(file, "..")
}

func loadConfigFromDBFile(dbPath string) (*shared.AppConfig, error) {
	db, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro")
	if err != nil {
		return nil, err
	}
	defer db.Close()

	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	return LoadConfigFromDB(db)
}

func bytesToMBRounded(sizeBytes int64) float64 {
	mb := float64(sizeBytes) / 1024 / 1024
	return math.Round(mb*100) / 100
}

func StartWebServer(
	port string,
	dbMu *sync.RWMutex,
	configDBPtr **sql.DB,
	configPath string,
	queueDB *sql.DB,
	gateway *Gateway,
	state *StateManager,
	fleetMember *FleetMember,
) *http.Server {
	staticFS := getStaticFS()
	staticHandler := http.FileServer(http.FS(staticFS))

	// Create auth service and register routes for standalone mode
	authService := NewWorkerAuthService(func() *sql.DB {
		dbMu.RLock()
		defer dbMu.RUnlock()
		return *configDBPtr
	})
	RegisterWorkerAuthRoutes(http.DefaultServeMux, authService)

	securedMux := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if strings.HasPrefix(path, "/api/") && !strings.HasPrefix(path, "/api/auth/") && authService.IsEnabled() {
			token := ""
			authHeader := r.Header.Get("Authorization")
			if strings.HasPrefix(authHeader, "Bearer ") {
				token = strings.TrimPrefix(authHeader, "Bearer ")
			}

			if token == "" {
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}

			user, err := authService.ValidateSession(token)
			if err != nil {
				http.Error(w, "Unauthorized: "+err.Error(), http.StatusUnauthorized)
				return
			}

			r.Header.Set("X-User-ID", strconv.FormatInt(user.ID, 10))
			r.Header.Set("X-User-Role", user.Role)
			r.Header.Set("X-Username", user.Username)

			// Non-read requests require admin/superadmin.
			if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodOptions {
				if user.Role != "admin" && user.Role != "superadmin" {
					http.Error(w, "Forbidden: insufficient permissions", http.StatusForbidden)
					return
				}
			}
		}

		http.DefaultServeMux.ServeHTTP(w, r)
	})

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" || r.URL.Path == "/index.html" {
			data, err := iofs.ReadFile(staticFS, "index.html")
			if err != nil {
				http.Error(w, "index.html not found", 500)
				return
			}
			// Inject worker mode, worker name, and managed mode for Vue UI
			currentManagedMode := false
			currentWorkerName := "Standalone Worker"
			if fleetMember != nil {
				currentManagedMode = fleetMember.IsManagedMode()
				currentWorkerName = fleetMember.GetStatus().WorkerName
			}

			// Replace </head> with the injected script variables
			injected := strings.Replace(
				string(data),
				"</head>",
				fmt.Sprintf(`<script>window.__APP_MODE__ = 'worker'; window.__WORKER_NAME__ = %q; window.__MANAGED_MODE__ = %t;</script></head>`, currentWorkerName, currentManagedMode),
				1,
			)
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Write([]byte(injected))
			return
		}
		// Let the FileServer handle all other files (css, js, etc)
		staticHandler.ServeHTTP(w, r)
	})

	http.HandleFunc("/api/config", func(w http.ResponseWriter, r *http.Request) {
		dbMu.RLock()
		currentDB := *configDBPtr
		dbMu.RUnlock()

		switch r.Method {
		case http.MethodGet:
			w.Header().Set("Content-Type", "application/json")
			cfg, err := LoadConfigFromDB(currentDB)
			if err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
			json.NewEncoder(w).Encode(cfg)

		case http.MethodPost:
			r.Body = http.MaxBytesReader(w, r.Body, 10<<20)
			var newConfig shared.AppConfig
			if err := json.NewDecoder(r.Body).Decode(&newConfig); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if err := SaveConfigToDB(currentDB, &newConfig); err != nil {
				http.Error(w, "DB Save Error: "+err.Error(), 500)
				return
			}
			go gateway.ApplyConfig(&newConfig)
			w.Write([]byte(`{"success":true}`))
		}
	})

	http.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		type StatusResponse struct {
			WorkerID    string            `json:"workerId"`
			Tags        map[string]string `json:"tags"`
			QueueSizeMB float64           `json:"queueSizeMB"`
			MaxQueueMB  int64             `json:"maxQueueMB"`
			ManagedMode bool              `json:"managedMode"`
			BadTagsPLCs map[string]int    `json:"badTagsPLCs,omitempty"`
		}

		queue := NewOutboundQueue(queueDB)
		sizeBytes, _ := queue.GetTotalQueueSizeBytes()

		isManaged := false
		workerIDStr := ""
		if fleetMember != nil {
			isManaged = fleetMember.IsManagedMode()
			workerIDStr = fleetMember.GetWorkerID()
		}

		resp := StatusResponse{
			WorkerID:    workerIDStr,
			Tags:        state.GetAllStatus(),
			QueueSizeMB: bytesToMBRounded(sizeBytes),
			MaxQueueMB:  MaxQueueSizeMB,
			ManagedMode: isManaged,
			BadTagsPLCs: state.GetBadTagCountPerPLC(),
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})

	http.HandleFunc("/api/logs", func(w http.ResponseWriter, r *http.Request) {
		logPath := os.Getenv("LOG_PATH")
		if logPath == "" {
			logPath = "/data/logs"
		}
		files, _ := filepath.Glob(filepath.Join(logPath, "gateway-*.log"))
		sort.Sort(sort.Reverse(sort.StringSlice(files)))
		filenames := make([]string, len(files))
		for i, f := range files {
			filenames[i] = filepath.Base(f)
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(filenames)
	})

	http.HandleFunc("/api/logs/view", func(w http.ResponseWriter, r *http.Request) {
		file := r.URL.Query().Get("file")
		if !isValidLogFile(file) {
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

	// Log tail endpoint - returns the last N lines of the current log file
	http.HandleFunc("/api/logs/tail", func(w http.ResponseWriter, r *http.Request) {
		logPath := os.Getenv("LOG_PATH")
		if logPath == "" {
			logPath = "/data/logs"
		}

		// Find the most recent log file
		files, _ := filepath.Glob(filepath.Join(logPath, "gateway-*.log"))
		if len(files) == 0 {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"lines":   []string{},
				"message": "No log files found",
			})
			return
		}
		sort.Sort(sort.Reverse(sort.StringSlice(files)))
		latestLog := files[0]

		// Read lines parameter, default 500
		lines := 500
		if linesParam := r.URL.Query().Get("lines"); linesParam != "" {
			if n, err := strconv.Atoi(linesParam); err == nil && n > 0 && n <= 2000 {
				lines = n
			}
		}

		// Read the file and get the last N lines
		content, err := os.ReadFile(latestLog)
		if err != nil {
			http.Error(w, "Failed to read log file: "+err.Error(), http.StatusInternalServerError)
			return
		}

		allLines := strings.Split(string(content), "\n")
		start := len(allLines) - lines
		if start < 0 {
			start = 0
		}
		tailLines := allLines[start:]

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"file":  filepath.Base(latestLog),
			"lines": tailLines,
		})
	})

	http.HandleFunc("/api/backups", func(w http.ResponseWriter, r *http.Request) {
		backupDir := os.Getenv("BACKUP_PATH")
		if backupDir == "" {
			backupDir = "/data/backups"
		}

		dbMu.RLock()
		currentDB := *configDBPtr
		dbMu.RUnlock()

		switch r.Method {
		case http.MethodGet:
			files, _ := filepath.Glob(filepath.Join(backupDir, "*.db"))
			sort.Sort(sort.Reverse(sort.StringSlice(files)))
			filenames := make([]string, len(files))
			for i, f := range files {
				filenames[i] = filepath.Base(f)
			}
			cfg := LoadBackupConfig(currentDB)
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"files":  filenames,
				"config": cfg,
			})

		case http.MethodPost:
			r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
			var cfg BackupConfig
			if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if cfg.KeepCount <= 0 {
				cfg.KeepCount = 10
			}
			if err := SaveBackupConfig(currentDB, cfg); err != nil {
				http.Error(w, "Failed to save backup config: "+err.Error(), 500)
				return
			}
			w.Write([]byte(`{"success":true}`))
		}
	})

	http.HandleFunc("/api/backups/create", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		dbMu.RLock()
		currentDB := *configDBPtr
		dbMu.RUnlock()

		if _, err := createBackup(currentDB, currentDB, "manual"); err != nil {
			log.Printf("[ERROR] [Backup] Manual backup failed: %v", err)
			http.Error(w, err.Error(), 500)
			return
		}
		w.Write([]byte(`{"success":true}`))
	})

	http.HandleFunc("/api/backups/delete", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		file := r.URL.Query().Get("file")
		if !isValidBackupFile(file) {
			http.Error(w, "Invalid backup file", http.StatusBadRequest)
			return
		}
		backupDir := os.Getenv("BACKUP_PATH")
		if backupDir == "" {
			backupDir = "/data/backups"
		}
		if err := os.Remove(filepath.Join(backupDir, file)); err != nil {
			http.Error(w, "Delete failed: "+err.Error(), 500)
			return
		}
		log.Printf("[INFO] [Backup] Deleted backup: %s", file)
		w.Write([]byte(`{"success":true}`))
	})

	http.HandleFunc("/api/backups/download", func(w http.ResponseWriter, r *http.Request) {
		file := r.URL.Query().Get("file")
		if !isValidBackupFile(file) {
			http.Error(w, "Invalid backup file", http.StatusBadRequest)
			return
		}
		backupDir := os.Getenv("BACKUP_PATH")
		if backupDir == "" {
			backupDir = "/data/backups"
		}
		w.Header().Set("Content-Disposition", "attachment; filename="+file)
		w.Header().Set("Content-Type", "application/octet-stream")
		http.ServeFile(w, r, filepath.Join(backupDir, file))
	})

	http.HandleFunc("/api/backups/restore", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		file := r.URL.Query().Get("file")
		if !isValidBackupFile(file) {
			http.Error(w, "Invalid file", http.StatusBadRequest)
			return
		}
		backupDir := os.Getenv("BACKUP_PATH")
		if backupDir == "" {
			backupDir = "/data/backups"
		}
		backupPath := filepath.Join(backupDir, file)

		if err := ExecOnlineDBRestore(dbMu, configDBPtr, configPath, backupPath, gateway, fleetMember); err != nil {
			http.Error(w, "Online hot swap recovery cycle failed: "+err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true,"message":"Database snapshot restored online successfully."}`))
	})

	http.HandleFunc("/api/backups/restore-preview", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		file := r.URL.Query().Get("file")
		if !isValidBackupFile(file) {
			http.Error(w, "Invalid file", http.StatusBadRequest)
			return
		}
		backupDir := os.Getenv("BACKUP_PATH")
		if backupDir == "" {
			backupDir = "/data/backups"
		}
		backupPath := filepath.Join(backupDir, file)

		cfg, err := loadConfigFromDBFile(backupPath)
		if err != nil {
			http.Error(w, "Failed to read backup config: "+err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success": true,
			"config":  cfg,
		})
	})

	http.HandleFunc("/api/restore-db", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", 405)
			return
		}

		if err := r.ParseMultipartForm(50 << 20); err != nil {
			http.Error(w, "File too large or invalid form: "+err.Error(), http.StatusBadRequest)
			return
		}

		file, _, err := r.FormFile("file")
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		defer file.Close()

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

		if err := ExecOnlineDBRestore(dbMu, configDBPtr, configPath, tempFile.Name(), gateway, fleetMember); err != nil {
			http.Error(w, "Online upload hot swap injection failed: "+err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true,"message":"External target snapshot synchronized online successfully."}`))
	})

	http.HandleFunc("/api/restore-db-preview", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		if err := r.ParseMultipartForm(50 << 20); err != nil {
			http.Error(w, "File too large or invalid form: "+err.Error(), http.StatusBadRequest)
			return
		}

		file, _, err := r.FormFile("file")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		defer file.Close()

		tempFile, err := os.CreateTemp("", "uploaded-preview-*.db")
		if err != nil {
			http.Error(w, "Failed to provision localized processing area", http.StatusInternalServerError)
			return
		}
		defer os.Remove(tempFile.Name())
		defer tempFile.Close()

		if _, err = io.Copy(tempFile, file); err != nil {
			http.Error(w, "Failed stream write payload processing extraction", http.StatusInternalServerError)
			return
		}
		tempFile.Close()

		cfg, err := loadConfigFromDBFile(tempFile.Name())
		if err != nil {
			http.Error(w, "Failed to read uploaded DB config: "+err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success": true,
			"config":  cfg,
		})
	})

	http.HandleFunc("/api/fleet/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if fleetMember == nil {
			json.NewEncoder(w).Encode(shared.WorkerStatus{
				ManagedMode: false,
				WorkerName:  "Standalone Worker",
			})
			return
		}
		json.NewEncoder(w).Encode(fleetMember.GetStatus())
	})

	http.HandleFunc("/api/worker/name", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if fleetMember == nil {
			http.Error(w, "Worker service unavailable", http.StatusServiceUnavailable)
			return
		}

		switch r.Method {
		case http.MethodGet:
			json.NewEncoder(w).Encode(map[string]string{"workerName": fleetMember.GetStatus().WorkerName})
		case http.MethodPost:
			var req struct {
				WorkerName string `json:"workerName"`
			}
			if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
				http.Error(w, "Invalid request body", http.StatusBadRequest)
				return
			}
			if err := fleetMember.SetWorkerName(req.WorkerName); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			json.NewEncoder(w).Encode(map[string]string{"workerName": fleetMember.GetStatus().WorkerName})
		default:
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		}
	})

	// ─────────────────────────────────────────────────────────────────────────────
	// NOTIFICATION API ENDPOINTS (standalone mode only)
	// ─────────────────────────────────────────────────────────────────────────────

	getNotificationDB := func() *sql.DB {
		dbMu.RLock()
		defer dbMu.RUnlock()
		return *configDBPtr
	}
	notificationSvc := shared.NewNotificationService(getNotificationDB, false)

	http.HandleFunc("/api/notifications", func(w http.ResponseWriter, r *http.Request) {
		if fleetMember != nil && fleetMember.IsManagedMode() {
			// In managed mode, notifications are handled by manager
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode([]shared.Notification{})
			return
		}

		switch r.Method {
		case http.MethodGet:
			notifications, err := notificationSvc.GetActiveNotifications()
			if err != nil {
				http.Error(w, "Failed to fetch notifications", http.StatusInternalServerError)
				return
			}
			if notifications == nil {
				notifications = []shared.Notification{}
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(notifications)
		default:
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		}
	})

	http.HandleFunc("/api/notifications/summary", func(w http.ResponseWriter, r *http.Request) {
		if fleetMember != nil && fleetMember.IsManagedMode() {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(shared.NotificationSummary{})
			return
		}

		summary, err := notificationSvc.GetNotificationSummary()
		if err != nil {
			http.Error(w, "Failed to fetch notification summary", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(summary)
	})

	http.HandleFunc("/api/notifications/dismiss", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req struct {
			AlertKey string `json:"alertKey"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		if err := notificationSvc.DismissNotification(req.AlertKey, ""); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true}`))
	})

	http.HandleFunc("/api/notifications/snooze", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req struct {
			AlertKey      string `json:"alertKey"`
			SnoozeMinutes int    `json:"snoozeMinutes"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		if req.SnoozeMinutes <= 0 {
			req.SnoozeMinutes = 60 // Default 1 hour
		}
		snoozeUntil := time.Now().Add(time.Duration(req.SnoozeMinutes) * time.Minute).UnixMilli()

		if err := notificationSvc.SnoozeNotification(req.AlertKey, "", snoozeUntil); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true}`))
	})

	http.HandleFunc("/api/notifications/critical-unshown", func(w http.ResponseWriter, r *http.Request) {
		if fleetMember != nil && fleetMember.IsManagedMode() {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode([]shared.Notification{})
			return
		}

		notifications, err := notificationSvc.GetUnshownCriticalNotifications()
		if err != nil {
			http.Error(w, "Failed to fetch notifications", http.StatusInternalServerError)
			return
		}
		if notifications == nil {
			notifications = []shared.Notification{}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(notifications)
	})

	http.HandleFunc("/api/notifications/mark-toast-shown", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req struct {
			AlertKey string `json:"alertKey"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		if err := notificationSvc.MarkToastShown(req.AlertKey, ""); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true}`))
	})

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	http.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		dbMu.RLock()
		currentDB := *configDBPtr
		dbMu.RUnlock()

		if err := currentDB.Ping(); err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ready"))
	})

	log.Printf("[INFO] [Web] Tag Publisher Worker UI active on http://0.0.0.0%s", port)

	server := &http.Server{Addr: port, Handler: securedMux}

	go func() {
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("FATAL: HTTP server failed: %v", err)
		}
	}()

	return server
}

func main() {
	customEnvFile := os.Getenv("ENV_FILE")
	loadedAny := false

	if customEnvFile != "" {
		// 1. If explicitly provided, attempt to load it and fail if unsuccessful
		if err := godotenv.Load(customEnvFile); err != nil {
			log.Fatalf("FATAL: Failed to load specified env file '%s': %v", customEnvFile, err)
		}
		loadedAny = true
	} else {
		// 2. Default fallback behavior: scan directories
		dirsToCheck := []string{}
		if exePath, err := os.Executable(); err == nil {
			dirsToCheck = append(dirsToCheck, filepath.Dir(exePath))
		}
		if wd, err := os.Getwd(); err == nil {
			dirsToCheck = append(dirsToCheck, wd)
		}

		for _, dir := range dirsToCheck {
			for _, file := range []string{filepath.Join(dir, "dev.env"), filepath.Join(dir, ".env")} {
				if err := godotenv.Load(file); err == nil {
					loadedAny = true
					break // Found one!
				}
			}
			if loadedAny {
				break
			}
		}
	}

	rawDebug := strings.TrimSpace(os.Getenv("DEBUG"))
	debugMode = strings.ToLower(rawDebug) == "true"

	logPath := os.Getenv("LOG_PATH")
	if logPath == "" {
		logPath = "/data/logs"
	}
	if err := os.MkdirAll(logPath, os.ModePerm); err != nil {
		fmt.Fprintf(os.Stderr, "WARNING: cannot create log dir %s: %v\n", logPath, err)
	}
	dailyLogger := &DailyLogger{LogDir: logPath}
	log.SetOutput(io.MultiWriter(os.Stdout, dailyLogger))

	configPath := os.Getenv("CONFIG_PATH")
	if configPath == "" {
		configPath = "/data/config.db"
	}
	queuePath := os.Getenv("QUEUE_PATH")
	if queuePath == "" {
		queuePath = "/data/queue.db"
	}
	webPort := os.Getenv("WEB_PORT")
	if webPort == "" {
		webPort = "8080"
	}
	cleanPort := ":" + strings.TrimLeft(webPort, ":")
	for _, p := range []string{configPath, queuePath} {
		if dir := filepath.Dir(p); dir != "." {
			os.MkdirAll(dir, os.ModePerm)
		}
	}

	configDB, err := InitConfigDB(configPath)
	if err != nil {
		log.Fatalf("FATAL (config DB): %v", err)
	}
	defer configDB.Close()

	// HOT SWAP TRACKING
	var dbMu sync.RWMutex
	configDBPtr := &configDB

	getConfigDB := func() *sql.DB {
		dbMu.RLock()
		defer dbMu.RUnlock()
		return *configDBPtr
	}

	queueDB, err := InitQueueDB(queuePath)
	if err != nil {
		log.Fatalf("FATAL (queue DB): %v", err)
	}
	defer queueDB.Close()

	state := NewStateManager()
	gateway := NewGateway(state, getConfigDB, queueDB)
	alertManager := shared.NewAlertManager("", "")
	gateway.SetAlertManager(alertManager)

	managerURL, apiSecret := GetFleetEnvVars()

	// Callback for when tag publisher manager pushes config
	onConfigReceive := func(cfg *shared.AppConfig) error {
		currentDB := getConfigDB()
		if err := SaveConfigToDB(currentDB, cfg); err != nil {
			return err
		}
		gateway.ApplyConfig(cfg)
		return nil
	}

	var fleetMember *FleetMember
	{
		var err error
		fleetMember, err = NewWorker(
			getConfigDB,
			managerURL,
			apiSecret,
			logPath,
			func() (float64, float64, map[string]string) {
				// Note: bad_tags alerts are set per-PLC in the syncAlerts goroutine

				queue := NewOutboundQueue(queueDB)
				sizeBytes, err := queue.GetTotalQueueSizeBytes()
				if err != nil {
					sizeBytes = 0
				}

				return bytesToMBRounded(sizeBytes), float64(MaxQueueSizeMB), state.GetAllStatus()
			},
			func(key string) map[string]string {
				return state.GetDiagnosticSubset(key)
			},
			onConfigReceive,
		)
		if err != nil {
			log.Printf("[WARN] [Worker] Failed to initialize FleetWorker: %v", err)
		}
	}

	if cfg, err := LoadConfigFromDB(getConfigDB()); err == nil {
		gateway.ApplyConfig(cfg)
		if fleetMember != nil {
			status := fleetMember.GetStatus()
			alertManager.UpdateWorkerInfo(status.WorkerID, status.WorkerName)
			fleetMember.SetAlertProvider(func() []shared.Notification {
				status := fleetMember.GetStatus()
				alertManager.UpdateWorkerInfo(status.WorkerID, status.WorkerName)
				return alertManager.GetActiveNotifications()
			})
			fleetMember.UpdateConfigHash(cfg)
		}
	}

	if fleetMember != nil {
		fleetMember.StartHeartbeat()
	}

	localNotifications := shared.NewNotificationService(getConfigDB, false) // false = worker mode
	notifyCtx, notifyCancel := context.WithCancel(context.Background())
	var notifyWG sync.WaitGroup
	notifyWG.Add(1)
	go func() {
		defer notifyWG.Done()
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		// Track which PLCs had alerts last sync to clear them when resolved
		lastBadPLCs := make(map[string]bool)

		syncAlerts := func() {
			// Update per-PLC bad_tags alerts based on current state (runs for all modes)
			badTagsPerPLC := state.GetBadTagCountPerPLC()
			currentBadPLCs := make(map[string]bool)

			// Create/update alerts for PLCs with bad tags
			for plcName, count := range badTagsPerPLC {
				alertKey := "bad_tags_" + plcName
				currentBadPLCs[plcName] = true
				alertManager.SetAlert(alertKey, true, "todo",
					fmt.Sprintf("%d bad tags detected on PLC '%s'. Review worker diagnostics.", count, plcName))
			}

			// Clear alerts for PLCs that no longer have bad tags
			for plcName := range lastBadPLCs {
				if !currentBadPLCs[plcName] {
					alertKey := "bad_tags_" + plcName
					alertManager.SetAlert(alertKey, false, "", "")
				}
			}
			lastBadPLCs = currentBadPLCs

			// Only sync to local DB in standalone mode (managed workers send alerts via heartbeat)
			if fleetMember != nil && fleetMember.IsManagedMode() {
				return
			}
			if err := localNotifications.SyncFromAlertManager(alertManager.GetActiveNotifications()); err != nil {
				log.Printf("[ERROR] [Notifications] Failed to sync local notifications: %v", err)
			}
		}

		syncAlerts()
		for {
			select {
			case <-notifyCtx.Done():
				return
			case <-ticker.C:
				syncAlerts()
			}
		}
	}()

	startBackupScheduler(&dbMu, configDBPtr, fleetMember)

	server := StartWebServer(cleanPort, &dbMu, configDBPtr, configPath, queueDB, gateway, state, fleetMember)

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	<-sigs

	log.Println("[INFO] [Worker] Shutting down")
	notifyCancel()

	if fleetMember != nil {
		fleetMember.Stop()
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("[ERROR] [Shutdown] HTTP server shutdown error: %v", err)
	}

	gateway.Shutdown(10 * time.Second)
	notifyWG.Wait()

	log.Println("[INFO] [Worker] Shutdown complete")
}

func ExecOnlineDBRestore(dbMu *sync.RWMutex, dbPtr **sql.DB, dbPath, backupFilePath string, gateway *Gateway, fleetMember *FleetMember) error {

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
	newDB.Exec(`PRAGMA journal_mode=WAL;`)
	newDB.Exec(`PRAGMA synchronous=NORMAL;`)

	*dbPtr = newDB

	if cfg, err := LoadConfigFromDB(newDB); err == nil {
		if gateway != nil {
			gateway.ApplyConfig(cfg)
		}
		if fleetMember != nil {
			fleetMember.UpdateConfigHash(cfg)
		}
	} else {
		log.Printf("[WARN] [Worker] Failed to load configuration after restore: %v", err)
	}

	log.Printf("[INFO] [Worker] Database successfully updated")
	return nil
}
