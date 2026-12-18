package main

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"tag-publisher/shared"
	"time"

	"github.com/google/uuid"
)

// FleetService manages the fleet of edge workers
type FleetService struct {
	getDB          func() *sql.DB
	mu             sync.RWMutex
	pendingWorkers map[string]*shared.PendingWorker
	configPushes   map[string]QueuedConfig
	runtimeMetrics map[string]workerMetrics
	pendingRenames map[string]string
	knownStatus    map[string]string
	refreshTimers  map[string]*time.Timer

	diagMu        sync.RWMutex
	activeViewers map[string]struct {
		Key    string
		Expiry int64
	}
	liveDiagnostics map[string]map[string]string
}

type workerMetrics struct {
	queueSizeMB float64
	maxQueueMB  float64
	tagStatuses map[string]string
}

type QueuedConfig struct {
	Config *shared.AppConfig
	Hash   string
}

// NewFleetService creates a new fleet service
func NewFleetService(getDB func() *sql.DB) *FleetService {
	return &FleetService{
		getDB:          getDB,
		pendingWorkers: make(map[string]*shared.PendingWorker),
		configPushes:   make(map[string]QueuedConfig),
		runtimeMetrics: make(map[string]workerMetrics),
		pendingRenames: make(map[string]string),
		knownStatus:    make(map[string]string),
		refreshTimers:  make(map[string]*time.Timer),
		activeViewers: make(map[string]struct {
			Key    string
			Expiry int64
		}),
		liveDiagnostics: make(map[string]map[string]string),
	}
}

func (fs *FleetService) computeRuntimeStatus(lastHeartbeat int64) string {
	if time.Now().UnixMilli()-lastHeartbeat < 90000 {
		return "online"
	}
	return "offline"
}

func (fs *FleetService) populateWorkerRecord(scan func(...interface{}) error) (*shared.ManagedWorker, error) {
	var n shared.ManagedWorker
	var configJSON string

	err := scan(&n.WorkerID, &n.JoinID, &n.WorkerName, &n.ConfigHash, &configJSON,
		&n.LastHeartbeat, &n.CreatedAt, &n.UpdatedAt, &n.IsCluster, &n.ClusterID)
	if err != nil {
		return nil, err
	}

	n.Status = fs.computeRuntimeStatus(n.LastHeartbeat)
	fs.applyRuntimeMetrics(&n)

	if configJSON != "" && configJSON != "{}" {
		if err := json.Unmarshal([]byte(configJSON), &n.Config); err != nil {
			log.Printf("[ERROR] [Manager] Failed to unmarshal config for worker %s: %v", n.WorkerID, err)
		}
	}
	return &n, nil
}

func (fs *FleetService) TriggerRefreshCluster(clusterID string) {
	if clusterID == "" {
		return
	}

	fs.mu.Lock()
	defer fs.mu.Unlock()

	if timer, exists := fs.refreshTimers[clusterID]; exists {
		timer.Stop()
	}

	fs.refreshTimers[clusterID] = time.AfterFunc(2*time.Second, func() {
		fs.mu.Lock()
		delete(fs.refreshTimers, clusterID)
		fs.mu.Unlock()

		fs.RefreshCluster(clusterID)
	})
}

func (fs *FleetService) RefreshCluster(clusterID string) {
	master, err := fs.getWorkerByWorkerID(clusterID)
	if err != nil || master == nil || master.Config == nil {
		return
	}

	log.Printf("[INFO] [Manager] Starting shard precalculation and load balancing for cluster %s (%s)", master.WorkerName, shortID(clusterID))
	allWorkers, _ := fs.ListWorkers()
	var children []*shared.ManagedWorker
	for _, w := range allWorkers {
		if w.ClusterID == clusterID && !w.IsCluster && w.Status == "online" {
			children = append(children, w)
		}
	}

	if len(children) == 0 {
		log.Printf("[INFO] [Manager] No online workers for cluster %s; precalculation skipped", shortID(clusterID))
		return
	}

	sort.Slice(children, func(i, j int) bool { return children[i].WorkerID < children[j].WorkerID })

	type plcWeight struct {
		plc    shared.PLC
		weight float64
	}
	var weights []plcWeight
	numAgents := len(master.Config.Agents)

	for _, p := range master.Config.PLCs {
		if !p.Enabled {
			continue
		}
		var enabledTags []shared.PLCTag
		for _, t := range p.Tags {
			if t.Enabled {
				enabledTags = append(enabledTags, t)
			}
		}
		p.Tags = enabledTags

		w := shared.CalculatePLCWeight(p, numAgents)
		weights = append(weights, plcWeight{p, w})
	}

	// Sort PLCs heaviest first for greedy bin packing
	sort.Slice(weights, func(i, j int) bool { return weights[i].weight > weights[j].weight })

	workerLoads := make([]float64, len(children))
	workerPLCs := make(map[string][]shared.PLC)

	// Assign PLCs to the least loaded child pod
	for _, pw := range weights {
		minIdx := 0
		for i, l := range workerLoads {
			if l < workerLoads[minIdx] {
				minIdx = i
			}
		}
		workerLoads[minIdx] += pw.weight
		workerID := children[minIdx].WorkerID
		workerPLCs[workerID] = append(workerPLCs[workerID], pw.plc)
	}

	type indexedAgent struct {
		shared.Agent
		mappingsByPLC map[string][]shared.Mapping
	}
	var indexedAgents []indexedAgent
	for _, agent := range master.Config.Agents {
		ia := indexedAgent{
			Agent:         agent,
			mappingsByPLC: make(map[string][]shared.Mapping),
		}
		for _, m := range agent.Mappings {
			if !m.Enabled {
				continue
			}
			ia.mappingsByPLC[m.PlcName] = append(ia.mappingsByPLC[m.PlcName], m)
		}
		indexedAgents = append(indexedAgents, ia)
	}

	now := time.Now().UnixMilli()
	// Assemble final slice permutations and insert straight into configPushes
	for _, child := range children {
		shardedConfig := &shared.AppConfig{
			PLCs:   workerPLCs[child.WorkerID],
			Agents: make([]shared.Agent, 0),
		}

		for _, ia := range indexedAgents {
			clonedAgent := ia.Agent
			if clonedAgent.ClientId != "" {
				clonedAgent.ClientId = fmt.Sprintf("%s_%s", clonedAgent.ClientId, child.WorkerName)
			}
			clonedAgent.Mappings = make([]shared.Mapping, 0)

			// Only pull the exact mappings for the PLCs assigned to this specific child
			for _, p := range shardedConfig.PLCs {
				if maps, ok := ia.mappingsByPLC[p.Name]; ok {
					clonedAgent.Mappings = append(clonedAgent.Mappings, maps...)
				}
			}
			shardedConfig.Agents = append(shardedConfig.Agents, clonedAgent)
		}
		cJSON, err := json.Marshal(shardedConfig)
		if err != nil {
			log.Printf("[ERROR] [Manager] Failed to marshal sharded config for worker %s: %v", child.WorkerID, err)
			continue
		}
		targetHash := computeSimpleHash(cJSON)

		if child.ConfigHash == targetHash {
			log.Printf("[INFO] [Manager] Found existing hash %s for worker %s (%s); skipping push", targetHash, child.WorkerName, shortID(child.WorkerID))
			continue
		}

		fs.mu.Lock()
		fs.configPushes[child.WorkerID] = QueuedConfig{
			Config: shardedConfig,
			Hash:   targetHash,
		}
		fs.mu.Unlock()

		configStr := string(cJSON)
		fs.getDB().Exec(`INSERT INTO fleet_configs (hash, config_json) VALUES (?, ?) ON CONFLICT(hash) DO NOTHING`, targetHash, configStr)
		fs.getDB().Exec(`UPDATE fleet_workers SET config_hash = ?, updated_at = ? WHERE worker_id = ?`, targetHash, now, child.WorkerID)

		log.Printf("[INFO] [Manager] Sharded workload compiled for worker %s (%s); target hash %s", child.WorkerName, shortID(child.WorkerID), targetHash)
	}
}

func (fs *FleetService) getWorkerMeta(column, value string) (*shared.ManagedWorker, error) {
	query := fmt.Sprintf(`SELECT worker_id, join_id, worker_name, config_hash, last_heartbeat, is_cluster, cluster_id FROM fleet_workers WHERE %s = ?`, column)
	var w shared.ManagedWorker
	err := fs.getDB().QueryRow(query, value).Scan(&w.WorkerID, &w.JoinID, &w.WorkerName, &w.ConfigHash, &w.LastHeartbeat, &w.IsCluster, &w.ClusterID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil // New Worker
		}
		return nil, err
	}
	return &w, nil
}

// ProcessHeartbeat reads precalculated configs entirely from memory mappings
func (fs *FleetService) ProcessHeartbeat(req *shared.HeartbeatRequest) *shared.HeartbeatResponse {
	now := time.Now().UnixMilli()
	fs.recordRuntimeMetrics(req)

	log.Printf("[INFO] [Heartbeat] RECV | Worker: %s | WorkerID: %s | JoinID: %s | Hash: %s", req.WorkerName, shortID(req.WorkerID), shortID(req.JoinID), req.ConfigHash)

	desiredName := strings.TrimSpace(req.WorkerName)
	if desiredName == "" {
		desiredName = req.WorkerID
	}
	overrideName, hasOverride := fs.getPendingRename(req.WorkerID)
	if hasOverride {
		desiredName = overrideName
	}

	var clusterToRefresh string

	// 1. Identification & Auto-Join
	worker, _ := fs.getWorkerMeta("worker_id", req.WorkerID)

	if worker == nil {
		if req.JoinID != "" {
			parent, _ := fs.getWorkerByJoinID(req.JoinID)
			if parent != nil && parent.IsCluster {
				// The pod booted using a Cluster Template JoinID! Auto-join it to the pool.
				log.Printf("[INFO] [Manager] Auto-registering new worker %s to cluster %s", shortID(req.WorkerID), parent.WorkerName)
				fs.getDB().Exec(`INSERT INTO fleet_workers (worker_id, join_id, worker_name, config_hash, config_json, last_heartbeat, created_at, updated_at, is_cluster, cluster_id) VALUES (?, ?, ?, ?, '{}', ?, ?, ?, 0, ?)`, req.WorkerID, "join-"+req.WorkerID, desiredName, req.ConfigHash, now, now, now, parent.WorkerID)

				fs.mu.Lock()
				fs.knownStatus[req.WorkerID] = "online"
				fs.mu.Unlock()

				clusterToRefresh = parent.WorkerID
				worker, _ = fs.getWorkerMeta("worker_id", req.WorkerID)
			}
		}
	}

	if worker != nil {
		// ROGUE EDIT DETECTION:
		// Check if there is an active push in the queue for this worker
		fs.mu.RLock()
		_, hasPendingPush := fs.configPushes[req.WorkerID]
		fs.mu.RUnlock()

		// If the hash changed locally AND the Manager wasn't expecting it...
		if !hasPendingPush && worker.ConfigHash != "" && req.ConfigHash != worker.ConfigHash {
			log.Printf("[WARN] [Security] Rogue local edit detected for worker %s (expected: %s, got: %s); demoting to pending", shortID(req.WorkerID), worker.ConfigHash, req.ConfigHash)

			// Remove from active fleet. Setting worker = nil forces it
			// to fall into the pending queue logic further down!
			fs.RemoveWorker(req.WorkerID)
			worker = nil
		} else {
			// Valid worker, process heartbeat normally
			fs.updateHeartbeat(req.WorkerID, now, req.ConfigHash, desiredName)

			fs.mu.Lock()
			lastStatus := fs.knownStatus[req.WorkerID]
			fs.knownStatus[req.WorkerID] = "online"
			fs.mu.Unlock()

			// Did the worker just boot up or recover?
			if lastStatus != "online" && worker.ClusterID != "" && !worker.IsCluster {
				log.Printf("[INFO] [Manager] Worker %s came online; flagging cluster precalculation", shortID(req.WorkerID))
				clusterToRefresh = worker.ClusterID
			}

		}
	}

	if clusterToRefresh != "" {
		fs.TriggerRefreshCluster(clusterToRefresh)
	}

	// MOVE THIS UP: Calculate the active viewer state early so all return paths can use it
	fs.diagMu.RLock()
	viewer, ok := fs.activeViewers[req.WorkerID]
	fs.diagMu.RUnlock()

	isActive := ok && time.Now().UnixMilli() < viewer.Expiry

	// 2. Check Precalculated Workload Queues
	fs.mu.RLock()
	queued, hasPendingPush := fs.configPushes[req.WorkerID]
	fs.mu.RUnlock()

	if hasPendingPush {
		if req.ConfigHash == queued.Hash {
			// Receipt verified!
			fs.mu.Lock()
			delete(fs.configPushes, req.WorkerID)
			fs.mu.Unlock()
			log.Printf("[INFO] [Manager] ACK verified; worker %s applied configuration with hash %s", req.WorkerName, queued.Hash)
		} else {
			log.Printf("[INFO] [Manager] Worker %s request contained old hash %s, replying with target hash %s", req.WorkerName, req.ConfigHash, queued.Hash)
			return &shared.HeartbeatResponse{
				Status:            "adopted",
				WorkerName:        fs.resolveWorkerNameResponse(req.WorkerName, overrideName, hasOverride),
				PushedConfig:      queued.Config,
				Message:           "Configuration updated by tag publisher manager",
				StreamDiagnostics: isActive,
				DiagnosticKey:     viewer.Key,
			}
		}
	}

	if worker == nil {
		fs.mu.Lock()
		existing := fs.pendingWorkers[req.WorkerID]
		if existing == nil {
			fs.pendingWorkers[req.WorkerID] = &shared.PendingWorker{
				WorkerID:      req.WorkerID,
				WorkerName:    desiredName,
				ConfigHash:    req.ConfigHash,
				FirstSeen:     now,
				LastHeartbeat: now,
			}
			log.Printf("[INFO] [Manager] New pending worker: %s (%s)", desiredName, shortID(req.WorkerID))
		} else {
			existing.LastHeartbeat = now
			existing.WorkerName = desiredName
			existing.ConfigHash = req.ConfigHash
		}
		hasConfig := existing != nil && existing.Config != nil
		fs.mu.Unlock()

		if hasConfig {
			return &shared.HeartbeatResponse{
				Status:  "pending_approval",
				Message: "Configuration received. Awaiting administrator approval.",
			}
		}

		return &shared.HeartbeatResponse{
			Status:  "send_config",
			Message: "Worker not recognized - please upload configuration for adoption",
		}
	}

	if hasOverride && strings.TrimSpace(req.WorkerName) == overrideName {
		fs.clearPendingRename(req.WorkerID)
	}

	// Process alerts from the heartbeat (only for registered workers)
	fs.ProcessAlerts(req.WorkerID, desiredName, req.ActiveAlerts)

	return &shared.HeartbeatResponse{
		Status:            "ok",
		WorkerName:        fs.resolveWorkerNameResponse(req.WorkerName, overrideName, hasOverride),
		Message:           "Heartbeat received",
		StreamDiagnostics: isActive,
		DiagnosticKey:     viewer.Key,
	}
}

func (fs *FleetService) ProcessAdoption(req *shared.AdoptRequest) (*shared.AdoptResponse, error) {
	now := time.Now().UnixMilli()
	fs.mu.Lock()
	pending := fs.pendingWorkers[req.WorkerID]
	if pending == nil {
		pending = &shared.PendingWorker{
			WorkerID:      req.WorkerID,
			WorkerName:    req.WorkerName,
			ConfigHash:    req.ConfigHash,
			FirstSeen:     now,
			LastHeartbeat: now,
		}
		fs.pendingWorkers[req.WorkerID] = pending
	}
	pending.Config = req.Config
	pending.ConfigHash = req.ConfigHash
	pending.WorkerName = req.WorkerName
	pending.LastHeartbeat = now
	fs.mu.Unlock()
	log.Printf("[INFO] [Manager] Received config from pending worker %s (%s); awaiting admin approval", req.WorkerName, shortID(req.WorkerID))
	return &shared.AdoptResponse{
		JoinID:  "",
		Message: "Configuration received. Awaiting administrator approval.",
	}, nil
}

func (fs *FleetService) AdoptPendingWorker(workerID string) (string, error) {
	fs.mu.Lock()
	pending := fs.pendingWorkers[workerID]
	if pending == nil {
		fs.mu.Unlock()
		return "", errors.New("worker not found in pending list")
	}
	delete(fs.pendingWorkers, workerID)
	fs.mu.Unlock()

	existingWorker, err := fs.getWorkerByWorkerID(workerID)
	if err == nil && existingWorker != nil {
		return existingWorker.JoinID, nil
	}

	now := time.Now().UnixMilli()

	configJSON := "{}"
	if pending.Config != nil {
		if data, err := json.Marshal(pending.Config); err == nil {
			configJSON = string(data)
		}
	}

	_, err = fs.getDB().Exec(`
		INSERT INTO fleet_workers (worker_id, join_id, worker_name, config_hash, config_json, last_heartbeat, created_at, updated_at, is_cluster, cluster_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, '')
	`, workerID, "", pending.WorkerName, pending.ConfigHash, configJSON, now, now, now)
	if err != nil {
		return "", err
	}

	log.Printf("[INFO] [Manager] UI adopted pending worker: %s", pending.WorkerName)
	return "", nil
}

func (fs *FleetService) ListWorkers() ([]*shared.ManagedWorker, error) {
	rows, err := fs.getDB().Query(`
		SELECT w.worker_id, w.join_id, w.worker_name, w.config_hash, COALESCE(c.config_json, w.config_json, '{}'), w.last_heartbeat, w.created_at, w.updated_at, w.is_cluster, w.cluster_id
		FROM fleet_workers w
		LEFT JOIN fleet_configs c ON w.config_hash = c.hash
		ORDER BY w.is_cluster DESC, w.worker_name ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var workers []*shared.ManagedWorker
	for rows.Next() {
		worker, err := fs.populateWorkerRecord(rows.Scan)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		workers = append(workers, worker)
	}
	return workers, rows.Err()
}

func (fs *FleetService) ListPendingWorkers() []*shared.PendingWorker {
	fs.mu.RLock()
	defer fs.mu.RUnlock()
	workers := make([]*shared.PendingWorker, 0, len(fs.pendingWorkers))
	for _, n := range fs.pendingWorkers {
		workers = append(workers, n)
	}
	return workers
}

func (fs *FleetService) GetWorker(joinID string) (*shared.ManagedWorker, error) {
	row := fs.getDB().QueryRow(`
		SELECT w.worker_id, w.join_id, w.worker_name, w.config_hash, COALESCE(c.config_json, w.config_json, '{}'), w.last_heartbeat, w.created_at, w.updated_at, w.is_cluster, w.cluster_id 
		FROM fleet_workers w
		LEFT JOIN fleet_configs c ON w.config_hash = c.hash
		WHERE w.join_id = ?
	`, joinID)
	worker, err := fs.populateWorkerRecord(row.Scan)
	return worker, err
}

func (fs *FleetService) RemoveWorker(workerID string) error {
	result, err := fs.getDB().Exec(`DELETE FROM fleet_workers WHERE worker_id = ?`, workerID)
	if err != nil {
		return err
	}
	if affected, _ := result.RowsAffected(); affected == 0 {
		return errors.New("worker not found")
	}
	fs.mu.Lock()
	delete(fs.runtimeMetrics, workerID)
	fs.mu.Unlock()
	fs.clearPendingRename(workerID)
	log.Printf("[INFO] [Manager] Removed worker: %s", shortID(workerID))
	return nil
}

func (fs *FleetService) RenameWorker(workerID, workerName string) error {
	now := time.Now().UnixMilli()
	result, err := fs.getDB().Exec(`UPDATE fleet_workers SET worker_name = ?, updated_at = ? WHERE worker_id = ?`, workerName, now, workerID)
	if err != nil {
		return err
	}
	if affected, _ := result.RowsAffected(); affected == 0 {
		return errors.New("worker not found")
	}
	fs.mu.Lock()
	fs.pendingRenames[workerID] = workerName
	fs.mu.Unlock()
	log.Printf("[INFO] [Manager] Updated worker name for %s -> %q", shortID(workerID), workerName)
	return nil
}

// SetPendingConfig is triggered by the UI Dashboard "Save Config" button
func (fs *FleetService) SetPendingConfig(workerID string, config *shared.AppConfig) error {
	worker, err := fs.getWorkerByWorkerID(workerID)
	if err != nil || worker == nil {
		return errors.New("worker not found")
	}

	configJSON, err := json.Marshal(config)
	if err != nil {
		return fmt.Errorf("failed to marshal config: %w", err)
	}
	configHash := computeSimpleHash(configJSON)
	now := time.Now().UnixMilli()

	fs.SaveNormalizedConfig(configHash, string(configJSON))

	_, err = fs.getDB().Exec(`
		UPDATE fleet_workers 
		SET config_hash = ?, updated_at = ? 
		WHERE worker_id = ?
	`, configHash, now, workerID)

	if err != nil {
		return err
	}

	if worker.IsCluster {
		log.Printf("[INFO] [Manager] Master config saved for cluster %s (%s); staging precalculation", worker.WorkerName, shortID(workerID))
		fs.TriggerRefreshCluster(workerID) // FIXED: Use debouncer
	} else {
		fs.mu.Lock()
		fs.configPushes[workerID] = QueuedConfig{
			Config: config,
			Hash:   configHash,
		}
		fs.mu.Unlock()
		log.Printf("[INFO] [Manager] Config saved for worker %s (%s); queued outbound pull for target hash %s", worker.WorkerName, shortID(workerID), configHash)
	}

	return nil
}

func shortID(id string) string {
	if len(id) <= 8 {
		return id
	}
	return id[:8]
}

func computeSimpleHash(data []byte) string {
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:8])
}

func (fs *FleetService) getWorkerByJoinID(joinID string) (*shared.ManagedWorker, error) {
	return fs.GetWorker(joinID)
}

func (fs *FleetService) getWorkerByWorkerID(workerID string) (*shared.ManagedWorker, error) {
	row := fs.getDB().QueryRow(`
		SELECT w.worker_id, w.join_id, w.worker_name, w.config_hash, COALESCE(c.config_json, w.config_json, '{}'), w.last_heartbeat, w.created_at, w.updated_at, w.is_cluster, w.cluster_id 
		FROM fleet_workers w
		LEFT JOIN fleet_configs c ON w.config_hash = c.hash
		WHERE w.worker_id = ?
	`, workerID)
	worker, err := fs.populateWorkerRecord(row.Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return worker, err
}

func (fs *FleetService) updateHeartbeat(workerID string, timestamp int64, configHash, workerName string) {
	fs.getDB().Exec(`UPDATE fleet_workers SET last_heartbeat = ?, config_hash = ?, worker_name = ?, updated_at = ? WHERE worker_id = ?`, timestamp, configHash, workerName, timestamp, workerID)
}

func (fs *FleetService) recordRuntimeMetrics(req *shared.HeartbeatRequest) {
	fs.mu.Lock()
	fs.runtimeMetrics[req.WorkerID] = workerMetrics{
		queueSizeMB: req.QueueSizeMB,
		maxQueueMB:  req.MaxQueueMB,
		tagStatuses: req.TagStatuses,
	}
	fs.mu.Unlock()
}

func (fs *FleetService) applyRuntimeMetrics(worker *shared.ManagedWorker) {
	fs.mu.RLock()
	m, ok := fs.runtimeMetrics[worker.WorkerID]
	fs.mu.RUnlock()
	if !ok {
		return
	}
	worker.QueueSizeMB = m.queueSizeMB
	worker.MaxQueueMB = m.maxQueueMB

	// Calculate bad tags per PLC from actual tag statuses
	if m.tagStatuses != nil {
		badTagsPLCs := make(map[string]int)
		for key, status := range m.tagStatuses {
			if status == "bad" {
				// Keys are formatted as "plcName::tagAddress"
				if idx := strings.Index(key, "::"); idx > 0 {
					plcName := key[:idx]
					badTagsPLCs[plcName]++
				}
			}
		}
		if len(badTagsPLCs) > 0 {
			worker.BadTagsPLCs = badTagsPLCs
		}
	}
}

// GetBadTagCountsPerPLC returns a map of PLC name -> bad tag count for a worker
// based on the actual tag statuses received from heartbeats (not notification status)
func (fs *FleetService) GetBadTagCountsPerPLC(workerID string) map[string]int {
	fs.mu.RLock()
	m, ok := fs.runtimeMetrics[workerID]
	fs.mu.RUnlock()

	counts := make(map[string]int)
	if !ok || m.tagStatuses == nil {
		return counts
	}

	for key, status := range m.tagStatuses {
		if status == "bad" {
			// Keys are formatted as "plcName::tagAddress"
			if idx := strings.Index(key, "::"); idx > 0 {
				plcName := key[:idx]
				counts[plcName]++
			}
		}
	}
	return counts
}

// HasBadTags returns true if a worker has any bad tags based on actual tag statuses
func (fs *FleetService) HasBadTags(workerID string) bool {
	fs.mu.RLock()
	m, ok := fs.runtimeMetrics[workerID]
	fs.mu.RUnlock()

	if !ok || m.tagStatuses == nil {
		return false
	}

	for _, status := range m.tagStatuses {
		if status == "bad" {
			return true
		}
	}
	return false
}

func (fs *FleetService) getPendingRename(workerID string) (string, bool) {
	fs.mu.RLock()
	name, ok := fs.pendingRenames[workerID]
	fs.mu.RUnlock()
	return name, ok
}

func (fs *FleetService) clearPendingRename(workerID string) {
	fs.mu.Lock()
	delete(fs.pendingRenames, workerID)
	fs.mu.Unlock()
}

func (fs *FleetService) resolveWorkerNameResponse(requestName, overrideName string, hasOverride bool) string {
	if hasOverride {
		return overrideName
	}
	return strings.TrimSpace(requestName)
}

// HeartbeatMonitor triggers cluster recalculation if workers drop connection
func (fs *FleetService) HeartbeatMonitor() {
	ticker := time.NewTicker(10 * time.Second) // Fast 10-second checks
	defer ticker.Stop()

	for range ticker.C {
		offlineThreshold := time.Now().UnixMilli() - 90000
		rows, err := fs.getDB().Query(`SELECT worker_id, last_heartbeat, is_cluster, cluster_id FROM fleet_workers WHERE last_heartbeat < ?`, offlineThreshold)

		fs.mu.Lock()
		clustersToRefresh := make(map[string]bool)

		if err == nil {
			for rows.Next() {
				var wID, cID string
				var lastHB int64
				var isCluster int

				if err := rows.Scan(&wID, &lastHB, &isCluster, &cID); err == nil {
					if fs.knownStatus[wID] == "online" {
						fs.knownStatus[wID] = "offline"
						log.Printf("[WARN] [Manager] Worker %s dropped offline", shortID(wID))
						if cID != "" && isCluster == 0 {
							clustersToRefresh[cID] = true
						}
					}
				}
			}
			rows.Close()
		}
		fs.mu.Unlock()

		for cID := range clustersToRefresh {
			log.Printf("[INFO] [Manager] Worker disconnect triggered reallocation for cluster %s", shortID(cID))
			fs.TriggerRefreshCluster(cID)
		}

		fs.mu.Lock()
		staleThreshold := time.Now().Add(-5 * time.Minute).UnixMilli()
		for workerID, pending := range fs.pendingWorkers {
			if pending.LastHeartbeat < staleThreshold {
				delete(fs.pendingWorkers, workerID)
			}
		}
		fs.mu.Unlock()
	}
}

func (fs *FleetService) CreateCluster(clusterName string) (string, error) {
	now := time.Now().UnixMilli()
	clusterID := "cluster-" + uuid.New().String()[:12]
	joinID := "join-" + clusterID

	_, err := fs.getDB().Exec(`INSERT INTO fleet_workers (worker_id, join_id, worker_name, config_hash, config_json, last_heartbeat, created_at, updated_at, is_cluster, cluster_id) VALUES (?, ?, ?, '', '{}', ?, ?, ?, 1, '')`, clusterID, joinID, clusterName, now, now, now)
	if err != nil {
		return "", err
	}
	log.Printf("[INFO] [Manager] Created new cluster template: %s (%s)", clusterName, clusterID)
	return clusterID, nil
}

func (fs *FleetService) AssignWorkerToCluster(workerID, clusterID string) error {
	now := time.Now().UnixMilli()

	worker, _ := fs.getWorkerByWorkerID(workerID)
	oldClusterID := ""
	if worker != nil {
		oldClusterID = worker.ClusterID
	}

	_, err := fs.getDB().Exec(`UPDATE fleet_workers SET cluster_id = ?, updated_at = ?, config_json = '{}', config_hash = '' WHERE worker_id = ? AND is_cluster = 0`, clusterID, now, workerID)

	if clusterID == "" {
		emptyConfig := &shared.AppConfig{
			PLCs:   []shared.PLC{},
			Agents: []shared.Agent{},
		}
		emptyJSON, _ := json.Marshal(emptyConfig)

		fs.mu.Lock()
		fs.configPushes[workerID] = QueuedConfig{
			Config: emptyConfig,
			Hash:   computeSimpleHash(emptyJSON),
		}
		delete(fs.runtimeMetrics, workerID)
		fs.mu.Unlock()
	}
	// Precalculate shifts on cluster change bounds
	if oldClusterID != "" {
		fs.TriggerRefreshCluster(oldClusterID)
	}
	if clusterID != "" {
		fs.TriggerRefreshCluster(clusterID)
	}

	return err
}

func (fs *FleetService) GetWorkerTagStatuses(workerID string, diagnosticKey string) map[string]string {
	var isCluster int
	err := fs.getDB().QueryRow(`SELECT is_cluster FROM fleet_workers WHERE worker_id = ?`, workerID).Scan(&isCluster)

	aggregated := make(map[string]string)
	expiry := time.Now().UnixMilli() + 15000

	// Mark that a UI user is actively looking at this worker's dashboard.
	// For clusters, mirror the viewer key to children so their heartbeats stream
	// diagnostics while the cluster template editor is open.
	fs.diagMu.Lock()
	fs.activeViewers[workerID] = struct {
		Key    string
		Expiry int64
	}{
		Key:    diagnosticKey,
		Expiry: expiry,
	}
	fs.diagMu.Unlock()

	if err == nil && isCluster == 1 {
		rows, err := fs.getDB().Query(`SELECT worker_id FROM fleet_workers WHERE cluster_id = ? AND is_cluster = 0`, workerID)
		if err == nil {
			defer rows.Close()
			childIDs := make([]string, 0)
			for rows.Next() {
				var childID string
				if err := rows.Scan(&childID); err == nil {
					childIDs = append(childIDs, childID)
				}
			}

			fs.diagMu.Lock()
			for _, childID := range childIDs {
				fs.activeViewers[childID] = struct {
					Key    string
					Expiry int64
				}{
					Key:    diagnosticKey,
					Expiry: expiry,
				}
				if statuses, ok := fs.liveDiagnostics[childID]; ok {
					for k, v := range statuses {
						aggregated[k] = v
					}
				}
			}
			fs.diagMu.Unlock()
		}
		return aggregated
	}

	// Standard Standalone Worker
	fs.diagMu.RLock()
	if statuses, ok := fs.liveDiagnostics[workerID]; ok {
		for k, v := range statuses {
			aggregated[k] = v
		}
	}
	fs.diagMu.RUnlock()
	return aggregated
}

func (fs *FleetService) ProcessDiagnosticStream(req *shared.DiagnosticStreamRequest) *shared.DiagnosticStreamResponse {
	fs.diagMu.Lock()
	fs.liveDiagnostics[req.WorkerID] = req.TagStatuses
	viewer, ok := fs.activeViewers[req.WorkerID]
	fs.diagMu.Unlock()

	isActive := ok && time.Now().UnixMilli() < viewer.Expiry

	return &shared.DiagnosticStreamResponse{
		StreamDiagnostics: isActive,
		DiagnosticKey:     viewer.Key,
	}
}

func (fs *FleetService) SaveNormalizedConfig(hash, configJSON string) error {
	if hash == "" || configJSON == "" || configJSON == "{}" {
		return nil
	}
	// Insert the JSON. If the hash already exists, do nothing!
	_, err := fs.getDB().Exec(`
		INSERT INTO fleet_configs (hash, config_json) 
		VALUES (?, ?) 
		ON CONFLICT(hash) DO NOTHING
	`, hash, configJSON)
	return err
}

// =========================================================
// REAL-TIME DEPLOYMENT STATUS TRACKING ENGINE
// =========================================================

// GetSyncState allows UI endpoints to discover if a resource is processing, queued, or verified.
func (fs *FleetService) GetSyncState(workerID string, isCluster bool) string {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	if isCluster {
		// If the cluster has an active debounce refresh timer running, it is precalculating!
		if _, precalculating := fs.refreshTimers[workerID]; precalculating {
			return "precalculating"
		}

		// If a cluster's timer isn't running, check if ANY of its online child pods have a pending payload in memory
		rows, err := fs.getDB().Query(`SELECT worker_id FROM fleet_workers WHERE cluster_id = ? AND is_cluster = 0`, workerID)
		if err == nil {
			defer rows.Close()
			for rows.Next() {
				var childID string
				if err := rows.Scan(&childID); err == nil {
					if _, queued := fs.configPushes[childID]; queued {
						return "queued"
					}
				}
			}
		}
		return "synced"
	}

	// Standalone edge nodes look directly into the active configuration memory maps
	if _, queued := fs.configPushes[workerID]; queued {
		return "queued"
	}
	return "synced"
}

// =========================================================
// NOTIFICATION ENGINE
// =========================================================

// FleetNotification is an alias to shared.Notification for backward compatibility
type FleetNotification = shared.Notification

// ProcessAlerts handles alerts from a heartbeat request
// - Upserts active alerts (does not overwrite 'dismissed' or 'snoozed' status while incident is ongoing)
// - Marks missing alerts as 'resolved' (including previously dismissed ones)
func (fs *FleetService) ProcessAlerts(workerID, workerName string, alerts []shared.Notification) {
	if len(alerts) == 0 {
		// If no alerts, resolve all non-resolved alerts for this worker
		fs.resolveAllWorkerAlerts(workerID)
		return
	}

	now := time.Now().UnixMilli()

	// Get current non-resolved alert keys for this worker.
	// Include dismissed/snoozed so a cleared incident can transition to resolved
	// and reappear on a future recurrence.
	rows, err := fs.getDB().Query(`SELECT alert_key FROM fleet_notifications WHERE worker_id = ? AND status != 'resolved'`, workerID)
	if err != nil {
		log.Printf("[ERROR] [Notifications] Failed to query existing alerts: %v", err)
		return
	}
	existingKeys := make(map[string]bool)
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err == nil {
			existingKeys[key] = true
		}
	}
	rows.Close()

	// Process incoming alerts
	receivedKeys := make(map[string]bool)
	for _, alert := range alerts {
		receivedKeys[alert.AlertKey] = true

		source := alert.Source
		if source == "" {
			source = shared.SourceWorker
		}

		// Upsert the alert - don't overwrite 'dismissed' or 'snoozed' status
		_, err := fs.getDB().Exec(`
			INSERT INTO fleet_notifications (alert_key, worker_id, worker_name, severity, source, message, status, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, 'active', ?, ?)
			ON CONFLICT(alert_key, worker_id) DO UPDATE SET
				worker_name = excluded.worker_name,
				severity = excluded.severity,
				source = excluded.source,
				message = excluded.message,
				status = CASE WHEN status IN ('dismissed', 'snoozed') THEN status ELSE 'active' END,
				updated_at = excluded.updated_at
		`, alert.AlertKey, workerID, workerName, alert.Severity, source, alert.Message, now, now)
		if err != nil {
			log.Printf("[ERROR] [Notifications] Failed to upsert alert %s: %v", alert.AlertKey, err)
		}
	}

	// Resolve alerts that are no longer active (missing from heartbeat)
	for key := range existingKeys {
		if !receivedKeys[key] {
			fs.getDB().Exec(`UPDATE fleet_notifications SET status = 'resolved', updated_at = ? WHERE alert_key = ? AND worker_id = ?`, now, key, workerID)
		}
	}
}

// resolveAllWorkerAlerts marks all non-resolved alerts for a worker as resolved
func (fs *FleetService) resolveAllWorkerAlerts(workerID string) {
	now := time.Now().UnixMilli()
	fs.getDB().Exec(`UPDATE fleet_notifications SET status = 'resolved', updated_at = ? WHERE worker_id = ? AND status != 'resolved'`, now, workerID)
}

// DismissNotification marks a notification as dismissed by the user
func (fs *FleetService) DismissNotification(notificationID int64) error {
	now := time.Now().UnixMilli()
	result, err := fs.getDB().Exec(`UPDATE fleet_notifications SET status = 'dismissed', updated_at = ? WHERE id = ?`, now, notificationID)
	if err != nil {
		return err
	}
	affected, _ := result.RowsAffected()
	if affected == 0 {
		return errors.New("notification not found")
	}
	return nil
}

// DismissNotificationByKey marks a notification as dismissed by alert key and worker ID
func (fs *FleetService) DismissNotificationByKey(alertKey, workerID string) error {
	now := time.Now().UnixMilli()
	result, err := fs.getDB().Exec(`UPDATE fleet_notifications SET status = 'dismissed', updated_at = ? WHERE alert_key = ? AND worker_id = ?`, now, alertKey, workerID)
	if err != nil {
		return err
	}
	affected, _ := result.RowsAffected()
	if affected == 0 {
		return errors.New("notification not found")
	}
	return nil
}

// SnoozeNotification snoozes a notification for a specified duration
func (fs *FleetService) SnoozeNotification(alertKey, workerID string, snoozeUntil int64) error {
	now := time.Now().UnixMilli()
	result, err := fs.getDB().Exec(`UPDATE fleet_notifications SET status = 'snoozed', snooze_until = ?, updated_at = ? WHERE alert_key = ? AND worker_id = ?`,
		snoozeUntil, now, alertKey, workerID)
	if err != nil {
		return err
	}
	affected, _ := result.RowsAffected()
	if affected == 0 {
		return errors.New("notification not found")
	}
	return nil
}

// UnsnoozeExpired reactivates notifications whose snooze has expired
func (fs *FleetService) UnsnoozeExpired() {
	now := time.Now().UnixMilli()
	fs.getDB().Exec(`UPDATE fleet_notifications SET status = 'active', snooze_until = 0, updated_at = ? WHERE status = 'snoozed' AND snooze_until > 0 AND snooze_until <= ?`, now, now)
}

// GetActiveNotifications returns all active (non-dismissed, non-resolved, non-snoozed) notifications
func (fs *FleetService) GetActiveNotifications() ([]FleetNotification, error) {
	// First unsnooze any expired snoozes
	fs.UnsnoozeExpired()

	rows, err := fs.getDB().Query(`
		SELECT id, alert_key, worker_id, worker_name, severity, COALESCE(source, 'worker'), message, status, COALESCE(snooze_until, 0), COALESCE(shown_toast, 0), created_at, updated_at
		FROM fleet_notifications
		WHERE status = 'active'
		ORDER BY 
			CASE severity 
				WHEN 'critical' THEN 0 
				WHEN 'alert' THEN 1 
				WHEN 'todo' THEN 2 
				WHEN 'reminder' THEN 3 
				WHEN 'info' THEN 4 
				ELSE 99 
			END,
			created_at DESC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var notifications []FleetNotification
	for rows.Next() {
		var n FleetNotification
		var shownToast int
		if err := rows.Scan(&n.ID, &n.AlertKey, &n.WorkerID, &n.WorkerName, &n.Severity, &n.Source, &n.Message, &n.Status, &n.SnoozeUntil, &shownToast, &n.CreatedAt, &n.UpdatedAt); err != nil {
			return nil, err
		}
		n.ShownToast = shownToast != 0
		notifications = append(notifications, n)
	}
	return notifications, rows.Err()
}

// GetNotificationsByWorker returns all notifications for a specific worker
func (fs *FleetService) GetNotificationsByWorker(workerID string) ([]FleetNotification, error) {
	rows, err := fs.getDB().Query(`
		SELECT id, alert_key, worker_id, worker_name, severity, COALESCE(source, 'worker'), message, status, COALESCE(snooze_until, 0), COALESCE(shown_toast, 0), created_at, updated_at
		FROM fleet_notifications
		WHERE worker_id = ? AND status = 'active'
		ORDER BY 
			CASE severity 
				WHEN 'critical' THEN 0 
				WHEN 'alert' THEN 1 
				WHEN 'todo' THEN 2 
				WHEN 'reminder' THEN 3 
				WHEN 'info' THEN 4 
				ELSE 99 
			END,
			created_at DESC
	`, workerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var notifications []FleetNotification
	for rows.Next() {
		var n FleetNotification
		var shownToast int
		if err := rows.Scan(&n.ID, &n.AlertKey, &n.WorkerID, &n.WorkerName, &n.Severity, &n.Source, &n.Message, &n.Status, &n.SnoozeUntil, &shownToast, &n.CreatedAt, &n.UpdatedAt); err != nil {
			return nil, err
		}
		n.ShownToast = shownToast != 0
		notifications = append(notifications, n)
	}
	return notifications, rows.Err()
}

// GetUnshownCriticalNotifications returns critical notifications that haven't shown a toast yet
func (fs *FleetService) GetUnshownCriticalNotifications() ([]FleetNotification, error) {
	rows, err := fs.getDB().Query(`
		SELECT id, alert_key, worker_id, worker_name, severity, COALESCE(source, 'worker'), message, status, COALESCE(snooze_until, 0), COALESCE(shown_toast, 0), created_at, updated_at
		FROM fleet_notifications
		WHERE status = 'active' AND severity = 'critical' AND (shown_toast IS NULL OR shown_toast = 0)
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var notifications []FleetNotification
	for rows.Next() {
		var n FleetNotification
		var shownToast int
		if err := rows.Scan(&n.ID, &n.AlertKey, &n.WorkerID, &n.WorkerName, &n.Severity, &n.Source, &n.Message, &n.Status, &n.SnoozeUntil, &shownToast, &n.CreatedAt, &n.UpdatedAt); err != nil {
			return nil, err
		}
		n.ShownToast = shownToast != 0
		notifications = append(notifications, n)
	}
	return notifications, rows.Err()
}

// MarkToastShown marks a critical notification as having shown its toast
func (fs *FleetService) MarkToastShown(alertKey, workerID string) error {
	now := time.Now().UnixMilli()
	_, err := fs.getDB().Exec(`UPDATE fleet_notifications SET shown_toast = 1, updated_at = ? WHERE alert_key = ? AND worker_id = ?`,
		now, alertKey, workerID)
	return err
}

// HasActiveAlerts checks if a worker has any active alerts with the specified severity
func (fs *FleetService) HasActiveAlerts(workerID string, severity string) bool {
	var count int
	err := fs.getDB().QueryRow(`
		SELECT COUNT(*) FROM fleet_notifications 
		WHERE worker_id = ? AND status = 'active' AND severity = ?
	`, workerID, severity).Scan(&count)
	return err == nil && count > 0
}

// CreateManagerNotification creates a notification from the manager itself (not from a worker)
func (fs *FleetService) CreateManagerNotification(alertKey, severity, message string) error {
	now := time.Now().UnixMilli()
	_, err := fs.getDB().Exec(`
		INSERT INTO fleet_notifications (alert_key, worker_id, worker_name, severity, source, message, status, created_at, updated_at)
		VALUES (?, '', 'Manager', ?, 'manager', ?, 'active', ?, ?)
		ON CONFLICT(alert_key, worker_id) DO UPDATE SET
			severity = excluded.severity,
			message = excluded.message,
			status = CASE WHEN status IN ('dismissed', 'snoozed') THEN status ELSE 'active' END,
			updated_at = excluded.updated_at
	`, alertKey, severity, message, now, now)
	return err
}

// ResolveManagerNotification resolves a manager-created notification
func (fs *FleetService) ResolveManagerNotification(alertKey string) error {
	now := time.Now().UnixMilli()
	_, err := fs.getDB().Exec(`UPDATE fleet_notifications SET status = 'resolved', updated_at = ? WHERE alert_key = ? AND worker_id = ''`, now, alertKey)
	return err
}
