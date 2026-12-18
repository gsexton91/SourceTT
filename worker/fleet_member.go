package main

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"tag-publisher/shared"
	"time"

	"github.com/google/uuid"
)

// FleetMember handles worker identity and manager communication
type FleetMember struct {
	getConfigDB        func() *sql.DB
	workerID           string
	joinID             string
	managedMode        bool
	workerName         string
	managerURL         string
	apiSecret          string
	configHash         string
	logPath            string
	lastLogDate        string
	lastLogOffset      int64
	mu                 sync.RWMutex
	stopCh             chan struct{}
	metricsProvider    func() (queueSizeMB float64, maxQueueMB float64, tagStatuses map[string]string)
	alertProvider      func() []shared.Notification
	diagnosticProvider func(key string) map[string]string
	onConfigReceive    func(*shared.AppConfig) error
	httpClient         *http.Client
	streamDiagActive   bool
	diagnosticKey      string
	streamDiagExpiry   int64
}

func NewWorker(getConfigDB func() *sql.DB, managerURL, apiSecret string, logPath string, metricsProvider func() (queueSizeMB float64, maxQueueMB float64, tagStatuses map[string]string), diagnosticProvider func(key string) map[string]string, onConfigReceive func(*shared.AppConfig) error) (*FleetMember, error) {
	fleetMember := &FleetMember{
		getConfigDB:        getConfigDB,
		managerURL:         strings.TrimSuffix(managerURL, "/"),
		apiSecret:          apiSecret,
		logPath:            logPath,
		stopCh:             make(chan struct{}),
		metricsProvider:    metricsProvider,
		diagnosticProvider: diagnosticProvider,
		onConfigReceive:    onConfigReceive,
		httpClient:         &http.Client{Timeout: 15 * time.Second},
	}

	workerID, err := fleetMember.loadMetadata("worker_id")
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("load worker_id: %w", err)
	}

	if workerID == "" {
		workerID = uuid.New().String()
		if err := fleetMember.saveMetadata("worker_id", workerID); err != nil {
			return nil, fmt.Errorf("save worker_id: %w", err)
		}
		log.Printf("[INFO] [Worker] Fresh install generated permanent workerID: %s", workerID)
	} else {
		log.Printf("[INFO] [Worker] Loaded existing workerID: %s", workerID)
	}
	fleetMember.workerID = workerID

	name, err := fleetMember.loadMetadata("worker_name")
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("load worker_name: %w", err)
	}
	if strings.TrimSpace(name) == "" {
		name = uuid.NewString()[:8]
		if err := fleetMember.saveMetadata("worker_name", name); err != nil {
			return nil, fmt.Errorf("save worker_name: %w", err)
		}
		log.Printf("[INFO] [Worker] Generated default worker_name: %s", name)
	}
	fleetMember.workerName = name

	joinID, _ := fleetMember.loadMetadata("join_id")

	if fleetMember.managerURL == "" && joinID != "" {
		log.Println("[WARN] [Worker] Booted without manager URL; reverting to standalone mode and unlocking UI")
		joinID = ""
		fleetMember.saveMetadata("join_id", "")
	}

	// ZERO-TOUCH CLUSTER ENROLLMENT:
	// If the database has no joinID (naked worker), but the environment provides one, use it!
	envJoinID := strings.TrimSpace(os.Getenv("CLUSTER_JOIN_ID"))

	if joinID == "" && envJoinID != "" && fleetMember.managerURL != "" {
		joinID = envJoinID
		if err := fleetMember.saveMetadata("join_id", joinID); err != nil {
			log.Printf("[ERROR] [Worker] Failed to save environment join_id: %v", err)
		} else {
			log.Printf("[INFO] [Worker] Read CLUSTER_JOIN_ID from environment: %s", joinID)
		}
	}

	fleetMember.joinID = joinID
	if joinID != "" {
		log.Printf("[INFO] [Worker] Active joinID: %s", joinID)
	}

	fleetMember.managedMode = fleetMember.managerURL != "" && joinID != ""

	return fleetMember, nil
}

func (fleetMember *FleetMember) loadMetadata(key string) (string, error) {
	var value string
	err := fleetMember.getConfigDB().QueryRow(`SELECT value FROM metadata WHERE key = ?`, key).Scan(&value)
	return value, err
}

func (fleetMember *FleetMember) saveMetadata(key, value string) error {
	_, err := fleetMember.getConfigDB().Exec(`INSERT OR REPLACE INTO metadata (key, value) VALUES (?, ?)`, key, value)
	return err
}

func ComputeConfigHash(cfg *shared.AppConfig) string {
	if cfg == nil {
		return ""
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		return ""
	}
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:8])
}

func (w *FleetMember) UpdateConfigHash(cfg *shared.AppConfig) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.configHash = ComputeConfigHash(cfg)
}

func (fleetMember *FleetMember) GetStatus() shared.WorkerStatus {
	fleetMember.mu.RLock()
	defer fleetMember.mu.RUnlock()
	return shared.WorkerStatus{
		ManagedMode: fleetMember.managedMode,
		WorkerID:    fleetMember.workerID,
		JoinID:      fleetMember.joinID,
		WorkerName:  fleetMember.workerName,
		ManagerURL:  fleetMember.managerURL,
		ConfigHash:  fleetMember.configHash,
		Connected:   fleetMember.managerURL != "",
	}
}

func (fleetMember *FleetMember) IsManagedMode() bool {
	fleetMember.mu.RLock()
	defer fleetMember.mu.RUnlock()
	return fleetMember.managedMode
}

func (fleetMember *FleetMember) GetWorkerID() string {
	fleetMember.mu.RLock()
	defer fleetMember.mu.RUnlock()
	return fleetMember.workerID
}

func (fleetMember *FleetMember) SetWorkerName(name string) error {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return errors.New("worker name cannot be empty")
	}
	if err := fleetMember.saveMetadata("worker_name", trimmed); err != nil {
		return err
	}
	fleetMember.mu.Lock()
	fleetMember.workerName = trimmed
	fleetMember.mu.Unlock()
	return nil
}

// SetAlertProvider sets the alert provider function
func (fleetMember *FleetMember) SetAlertProvider(provider func() []shared.Notification) {
	fleetMember.mu.Lock()
	defer fleetMember.mu.Unlock()
	fleetMember.alertProvider = provider
}

func (fleetMember *FleetMember) StartHeartbeat() {
	if fleetMember.managerURL == "" {
		log.Printf("[INFO] [Heartbeat] MANAGER_URL empty; heartbeat disabled")
		return
	}
	go fleetMember.heartbeatLoop()
	go fleetMember.logStreamLoop()
	go fleetMember.diagnosticStreamLoop()
}

func (fleetMember *FleetMember) Stop() {
	close(fleetMember.stopCh)
}

func (fleetMember *FleetMember) heartbeatLoop() {
	log.Printf("[INFO] [Heartbeat] Starting heartbeat loop to %s", fleetMember.managerURL)
	fleetMember.sendHeartbeat()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-fleetMember.stopCh:
			log.Println("[INFO] [Heartbeat] Heartbeat loop stopped")
			return
		case <-ticker.C:
			fleetMember.sendHeartbeat()
		}
	}
}

func (fleetMember *FleetMember) sendHeartbeat() {
	queueSizeMB := 0.0
	maxQueueMB := 0.0
	var tagStatuses map[string]string
	if fleetMember.metricsProvider != nil {
		queueSizeMB, maxQueueMB, tagStatuses = fleetMember.metricsProvider()
	}

	// Collect active alerts from the alert provider
	var activeAlerts []shared.Notification
	if fleetMember.alertProvider != nil {
		activeAlerts = fleetMember.alertProvider()
	}

	fleetMember.mu.RLock()
	req := shared.HeartbeatRequest{
		WorkerID:     fleetMember.workerID,
		JoinID:       fleetMember.joinID,
		WorkerName:   fleetMember.workerName,
		ConfigHash:   fleetMember.configHash,
		QueueSizeMB:  queueSizeMB,
		MaxQueueMB:   maxQueueMB,
		TagStatuses:  tagStatuses,
		ActiveAlerts: activeAlerts,
	}
	fleetMember.mu.RUnlock()

	log.Printf("[INFO] [Heartbeat] SEND | URL: %s | WorkerID: %s | Hash: %s | Alerts: %d", fleetMember.managerURL, fleetMember.workerID, fleetMember.configHash, len(activeAlerts))

	body, _ := json.Marshal(req)
	httpReq, err := http.NewRequest(http.MethodPost, fleetMember.managerURL+"/api/fleet/heartbeat", bytes.NewReader(body))
	if err != nil {
		log.Printf("[ERROR] [Heartbeat] Heartbeat request build failed: %v", err)
		return
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if fleetMember.apiSecret != "" {
		httpReq.Header.Set("X-API-Secret", fleetMember.apiSecret)
	}

	resp, err := fleetMember.httpClient.Do(httpReq)
	if err != nil {
		log.Printf("[WARN] [Heartbeat] Heartbeat send failed: %v", err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		log.Printf("[WARN] [Heartbeat] Heartbeat returned status %d: %s", resp.StatusCode, truncate(string(respBody), 200))
		return
	}

	contentType := resp.Header.Get("Content-Type")
	if !strings.Contains(contentType, "application/json") {
		respBody, _ := io.ReadAll(resp.Body)
		log.Printf("[WARN] [Heartbeat] Heartbeat returned non-JSON response (content-type: %s): %s", contentType, truncate(string(respBody), 200))
		return
	}

	var hbResp shared.HeartbeatResponse
	if err := json.NewDecoder(resp.Body).Decode(&hbResp); err != nil {
		log.Printf("[ERROR] [Heartbeat] Heartbeat response decode failed: %v", err)
		return
	}

	fleetMember.handleHeartbeatResponse(&hbResp)
}

func (fleetMember *FleetMember) handleHeartbeatResponse(resp *shared.HeartbeatResponse) {
	if strings.TrimSpace(resp.WorkerName) != "" {
		fleetMember.mu.RLock()
		current := fleetMember.workerName
		fleetMember.mu.RUnlock()
		if resp.WorkerName != current {
			if err := fleetMember.SetWorkerName(resp.WorkerName); err != nil {
				log.Printf("[ERROR] [Worker] Failed to apply worker name from manager: %v", err)
			} else {
				log.Printf("[INFO] [Worker] Worker name updated by manager: %s", resp.WorkerName)
			}
		}
	}

	switch resp.Status {
	case "send_config":
		if fleetMember.IsManagedMode() {
			log.Println("[WARN] [Worker] Worker was removed from fleet; unlocking UI")
			fleetMember.ClearJoinID()
		}
		log.Println("[INFO] [Worker] Manager requested configuration upload")
		go fleetMember.uploadConfig()
	case "pending_approval":
	case "ok", "adopted":
		fleetMember.mu.Lock()
		if !fleetMember.managedMode {
			fleetMember.joinID = "managed" // Set memory state
			fleetMember.managedMode = true // Lock the UI

			if err := fleetMember.saveMetadata("join_id", "managed"); err != nil {
				log.Printf("[ERROR] [Worker] Failed to save managed state: %v", err)
			} else {
				log.Println("[INFO] [Worker] Adopted by Tag Publisher Manager; worker UI is now locked")
			}
		}
		fleetMember.mu.Unlock()

		if resp.PushedConfig != nil && fleetMember.onConfigReceive != nil {
			log.Println("[INFO] [Worker] Applying pushed configuration from manager")
			if err := fleetMember.onConfigReceive(resp.PushedConfig); err != nil {
				log.Printf("[ERROR] [Worker] Failed to apply pushed config: %v", err)
			} else {
				fleetMember.UpdateConfigHash(resp.PushedConfig)
			}
		}
	case "unrecognized":
		log.Printf("[WARN] [Worker] Unrecognized by manager: %s", resp.Message)
		if fleetMember.IsManagedMode() {
			log.Println("[WARN] [Worker] Worker was removed from fleet; unlocking UI and re-applying for adoption")
			fleetMember.ClearJoinID()

		}
		go fleetMember.uploadConfig()
	default:
		log.Printf("[WARN] [Worker] Unknown heartbeat response status: %s", resp.Status)
	}
	if resp.StreamDiagnostics {
		fleetMember.mu.Lock()
		fleetMember.streamDiagActive = true
		fleetMember.diagnosticKey = resp.DiagnosticKey
		fleetMember.streamDiagExpiry = time.Now().UnixMilli() + 45000
		fleetMember.mu.Unlock()
	}
}

func (fleetMember *FleetMember) diagnosticStreamLoop() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	// A channel to force an immediate tick without waiting for the timer
	trigger := make(chan struct{}, 1)

	for {
		select {
		case <-fleetMember.stopCh:
			return
		case <-ticker.C:
			fleetMember.runDiagnosticTick(trigger)
		case <-trigger:
			fleetMember.runDiagnosticTick(trigger)
		}
	}
}

func (fleetMember *FleetMember) runDiagnosticTick(trigger chan struct{}) {
	fleetMember.mu.RLock()
	isActive := fleetMember.streamDiagActive && time.Now().UnixMilli() < fleetMember.streamDiagExpiry
	currentKey := fleetMember.diagnosticKey
	fleetMember.mu.RUnlock()

	if !isActive {
		return
	}

	var tagStatuses map[string]string
	if fleetMember.diagnosticProvider != nil {
		tagStatuses = fleetMember.diagnosticProvider(currentKey)
	}

	req := shared.DiagnosticStreamRequest{
		WorkerID:    fleetMember.workerID,
		TagStatuses: tagStatuses,
	}

	body, _ := json.Marshal(req)
	httpReq, err := http.NewRequest(http.MethodPost, fleetMember.managerURL+"/api/fleet/diagnostics", bytes.NewReader(body))
	if err != nil {
		return
	}

	httpReq.Header.Set("Content-Type", "application/json")
	if fleetMember.apiSecret != "" {
		httpReq.Header.Set("X-API-Secret", fleetMember.apiSecret)
	}

	resp, err := fleetMember.httpClient.Do(httpReq)
	if err != nil {
		return
	}
	defer resp.Body.Close()

	var streamResp shared.DiagnosticStreamResponse
	if err := json.NewDecoder(resp.Body).Decode(&streamResp); err == nil {
		fleetMember.mu.Lock()

		// Check if the Manager requested a completely different PLC than the one we just sent
		keyChanged := streamResp.DiagnosticKey != fleetMember.diagnosticKey

		fleetMember.streamDiagActive = streamResp.StreamDiagnostics
		fleetMember.diagnosticKey = streamResp.DiagnosticKey
		if streamResp.StreamDiagnostics {
			fleetMember.streamDiagExpiry = time.Now().UnixMilli() + 45000
		}
		fleetMember.mu.Unlock()

		// FAST-FOLLOW: If the UI switched PLCs, fire an immediate tick to bypass the 2-second wait!
		if keyChanged && streamResp.StreamDiagnostics {
			select {
			case trigger <- struct{}{}:
			default:
			}
		}
	}
}

func (fleetMember *FleetMember) uploadConfig() {
	cfg, err := LoadConfigFromDB(fleetMember.getConfigDB())
	if err != nil {
		log.Printf("[ERROR] [Worker] Failed to load config for upload: %v", err)
		return
	}

	fleetMember.mu.RLock()
	adoptReq := shared.AdoptRequest{
		WorkerID:   fleetMember.workerID,
		JoinID:     fleetMember.joinID,
		WorkerName: fleetMember.workerName,
		Config:     cfg,
		ConfigHash: ComputeConfigHash(cfg),
	}
	fleetMember.mu.RUnlock()

	body, _ := json.Marshal(adoptReq)
	httpReq, err := http.NewRequest(http.MethodPost, fleetMember.managerURL+"/api/fleet/adopt", bytes.NewReader(body))
	if err != nil {
		log.Printf("[ERROR] [Worker] Adopt request build failed: %v", err)
		return
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if fleetMember.apiSecret != "" {
		httpReq.Header.Set("X-API-Secret", fleetMember.apiSecret)
	}

	resp, err := fleetMember.httpClient.Do(httpReq)
	if err != nil {
		log.Printf("[WARN] [Worker] Config upload failed: %v", err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		var adoptResp struct {
			JoinID  string `json:"joinId"`
			Message string `json:"message"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&adoptResp); err == nil {
			if adoptResp.JoinID != "" {
				fleetMember.mu.Lock()
				fleetMember.joinID = adoptResp.JoinID
				fleetMember.managedMode = true
				fleetMember.mu.Unlock()
				fleetMember.saveMetadata("join_id", adoptResp.JoinID)
				log.Println("[INFO] [Worker] Adopted; fetched new JoinID from manager and locked UI")
			} else {
				log.Printf("[INFO] [Worker] Configuration uploaded; awaiting administrator approval")
			}
		}
	} else {
		respBody, _ := io.ReadAll(resp.Body)
		log.Printf("[WARN] [Worker] Config upload returned status %d: %s", resp.StatusCode, string(respBody))
	}
}

func (fleetMember *FleetMember) ClearJoinID() error {
	fleetMember.mu.Lock()
	fleetMember.joinID = ""
	fleetMember.managedMode = false
	fleetMember.mu.Unlock()

	_, err := fleetMember.getConfigDB().Exec(`DELETE FROM metadata WHERE key = 'join_id'`)
	if err == nil {
		log.Println("[INFO] [Worker] Cleared joinID; worker is now standalone")
	}
	return err
}

func GetFleetEnvVars() (managerURL, apiSecret string) {
	managerURL = os.Getenv("MANAGER_URL")
	apiSecret = os.Getenv("API_SECRET")
	return
}

func truncate(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}

func (fleetMember *FleetMember) logStreamLoop() {
	log.Printf("[INFO] [Worker] Starting log streaming loop to %s", fleetMember.managerURL)
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-fleetMember.stopCh:
			return
		case <-ticker.C:
			fleetMember.streamLogs()
		}
	}
}

func (fleetMember *FleetMember) streamLogs() {
	today := time.Now().Format("2006-01-02")

	fleetMember.mu.Lock()
	if fleetMember.lastLogDate != today {
		fleetMember.lastLogDate = today
		fleetMember.lastLogOffset = 0
	}
	currentOffset := fleetMember.lastLogOffset
	fleetMember.mu.Unlock()

	filename := filepath.Join(fleetMember.logPath, "gateway-"+today+".log")
	file, err := os.Open(filename)
	if err != nil {
		return // File might not exist yet
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return
	}

	if info.Size() < currentOffset {
		currentOffset = 0 // File was truncated or recreated
	}
	if info.Size() == currentOffset {
		return // No new logs to send
	}

	file.Seek(currentOffset, 0)

	// Read up to 1MB of logs at a time to prevent memory spikes
	buf := make([]byte, 1024*1024)
	n, err := file.Read(buf)
	if n > 0 {
		logData := buf[:n]

		fleetMember.mu.RLock()
		reqURL := fleetMember.managerURL + "/api/fleet/logs"
		workerID := fleetMember.workerID
		workerName := fleetMember.workerName
		apiSecret := fleetMember.apiSecret
		fleetMember.mu.RUnlock()

		httpReq, err := http.NewRequest(http.MethodPost, reqURL, bytes.NewReader(logData))
		if err != nil {
			return
		}

		httpReq.Header.Set("Content-Type", "text/plain")
		httpReq.Header.Set("X-Worker-ID", workerID)
		httpReq.Header.Set("X-Worker-Name", workerName)
		if apiSecret != "" {
			httpReq.Header.Set("X-API-Secret", apiSecret)
		}

		resp, err := fleetMember.httpClient.Do(httpReq)
		if err != nil {
			return
		}
		defer resp.Body.Close()

		// Only increment the offset if the Manager successfully received it
		if resp.StatusCode == http.StatusOK {
			fleetMember.mu.Lock()
			fleetMember.lastLogOffset = currentOffset + int64(n)
			fleetMember.mu.Unlock()
		}
	}
}
