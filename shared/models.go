// Package shared contains model definitions used by both Tag Publisher Worker and Tag Publisher Manager
package shared

// PLCTag represents a single tag within a PLC
type PLCTag struct {
	Name       string `json:"name,omitempty"`
	Address    string `json:"address"`
	Enabled    bool   `json:"enabled"`
	DataType   string `json:"dataType"`
	ScanRateMs int    `json:"scanRateMs"`
	DBNumber   int    `json:"dbNumber,omitempty"`
	Offset     int    `json:"offset,omitempty"`
	Length     int    `json:"length,omitempty"`
	Status     string `json:"status,omitempty"` // Runtime only, not persisted
}

// PLC represents a Programmable Logic Controller configuration
type PLC struct {
	Name                string   `json:"name"`
	Enabled             bool     `json:"enabled"`
	Host                string   `json:"host"`
	Port                int      `json:"port"`
	Type                string   `json:"type"` // "control_logix", "s7"
	Path                string   `json:"path,omitempty"`
	Rack                int      `json:"rack"`
	Slot                int      `json:"slot"`
	ConnectionType      int      `json:"connectionType"` // S7: 1=PG, 2=OP, 3=S7Basic
	UseMasterRate       bool     `json:"useMasterRate"`
	MasterRateMs        int      `json:"masterRateMs"`
	UseLargeForwardOpen bool     `json:"useLargeForwardOpen"`
	Tags                []PLCTag `json:"tags"`
}

// Mapping connects a PLC tag to an MQTT topic
type Mapping struct {
	Enabled       bool   `json:"enabled"`
	PlcName       string `json:"plcName"`
	Address       string `json:"address"`
	Topic         string `json:"topic"`
	PubIntervalMs int    `json:"pubIntervalMs"`
	OnChangeOnly  bool   `json:"onChangeOnly"`
	CustomTopic   bool   `json:"customTopic"`
}

// Agent represents an MQTT broker connection
type Agent struct {
	Enabled         bool      `json:"enabled"`
	Name            string    `json:"name"`
	ClientId        string    `json:"clientId"`
	Host            string    `json:"host"`
	Port            int       `json:"port"`
	TopicFormat     string    `json:"topicFormat,omitempty"`
	User            string    `json:"user,omitempty"`
	Pass            string    `json:"pass,omitempty"`
	Qos             int       `json:"qos"`
	StoreAndForward bool      `json:"storeAndForward"`
	UseTLS          bool      `json:"useTLS"`
	ValidateCert    bool      `json:"validateCert"`
	PublishMode     string    `json:"publishMode"`
	Mappings        []Mapping `json:"mappings"`
}

// AppConfig is the complete configuration for a Tag Publisher instance
type AppConfig struct {
	PLCs   []PLC   `json:"plcs"`
	Agents []Agent `json:"agents"`
}

// NOTE: Notification type is defined in shared/notifications.go

// HeartbeatRequest is sent from Tag Publisher Worker to Tag Publisher Manager
type HeartbeatRequest struct {
	WorkerID     string            `json:"workerId"`
	JoinID       string            `json:"joinId,omitempty"`
	WorkerName   string            `json:"workerName"`
	ConfigHash   string            `json:"configHash"`
	QueueSizeMB  float64           `json:"queueSizeMB"`
	MaxQueueMB   float64           `json:"maxQueueMB"`
	TagStatuses  map[string]string `json:"tagStatuses"`
	ActiveAlerts []Notification    `json:"activeAlerts,omitempty"`
}

// HeartbeatResponse is sent from Tag Publisher Manager to Tag Publisher Worker
type HeartbeatResponse struct {
	Status            string     `json:"status"` // "ok", "send_config", "unrecognized", "adopted"
	WorkerName        string     `json:"workerName,omitempty"`
	PushedConfig      *AppConfig `json:"pushedConfig,omitempty"`
	Message           string     `json:"message,omitempty"`
	StreamDiagnostics bool       `json:"streamDiagnostics,omitempty"`
	DiagnosticKey     string     `json:"diagnosticKey,omitempty"`
}

type DiagnosticStreamRequest struct {
	WorkerID    string            `json:"workerId"`
	TagStatuses map[string]string `json:"tagStatuses"`
}

type DiagnosticStreamResponse struct {
	StreamDiagnostics bool   `json:"streamDiagnostics"`
	DiagnosticKey     string `json:"diagnosticKey,omitempty"`
}

// AdoptRequest is sent when uploading configuration to Tag Publisher Manager
type AdoptRequest struct {
	WorkerID   string     `json:"workerId"`
	JoinID     string     `json:"joinId"`
	WorkerName string     `json:"workerName"`
	Config     *AppConfig `json:"config"`
	ConfigHash string     `json:"configHash"`
}

// AdoptResponse is returned after successful adoption
type AdoptResponse struct {
	JoinID  string `json:"joinId"`
	Message string `json:"message,omitempty"`
}

// WorkerStatus represents the current fleet state of an edge worker
type WorkerStatus struct {
	ManagedMode bool   `json:"managedMode"`
	WorkerID    string `json:"workerId"`
	JoinID      string `json:"joinId,omitempty"`
	WorkerName  string `json:"workerName"`
	ManagerURL  string `json:"managerUrl,omitempty"`
	ConfigHash  string `json:"configHash"`
	Connected   bool   `json:"connected"`
}

// ManagedWorker represents a worker in the tag publisher manager's fleet database
type ManagedWorker struct {
	JoinID        string         `json:"joinId"`        // Primary key - pairing UUID
	WorkerID      string         `json:"workerId"`      // Edge-generated UUID (changes on standalone boot)
	WorkerName    string         `json:"workerName"`    // Friendly name
	EdgeURL       string         `json:"edgeUrl"`       // URL to access edge worker's web UI
	ConfigHash    string         `json:"configHash"`    // Hash of current config
	Config        *AppConfig     `json:"config"`        // Full configuration
	LastHeartbeat int64          `json:"lastHeartbeat"` // Unix timestamp
	Status        string         `json:"status"`        // "online", "offline", "pending"
	CreatedAt     int64          `json:"createdAt"`
	UpdatedAt     int64          `json:"updatedAt"`
	QueueSizeMB   float64        `json:"queueSizeMB"`
	MaxQueueMB    float64        `json:"maxQueueMB"`
	IsCluster     bool           `json:"isCluster"`
	ClusterID     string         `json:"clusterId"`
	BadTagsPLCs   map[string]int `json:"badTagsPLCs,omitempty"` // PLC name -> bad tag count (from actual tag status, not notifications)
}

// PendingWorker represents a worker waiting for adoption
type PendingWorker struct {
	WorkerID      string     `json:"workerId"`
	WorkerName    string     `json:"workerName"`
	ConfigHash    string     `json:"configHash"`
	Config        *AppConfig `json:"config,omitempty"`
	FirstSeen     int64      `json:"firstSeen"`
	LastHeartbeat int64      `json:"lastHeartbeat"`
}

// CalculatePLCWeight computes the TPS-based weight for bin-packing
// W_PLC = Sum(f_i * (1 + N_agents)) where f_i = 1000 / ScanRateMs
func CalculatePLCWeight(plc PLC, numAgents int) float64 {
	var weight float64
	for _, tag := range plc.Tags {
		if !tag.Enabled {
			continue
		}
		scanRate := tag.ScanRateMs
		if scanRate <= 0 {
			scanRate = 1000 // Default to 1 Hz if not set
		}
		// Tags per second for this tag
		tps := 1000.0 / float64(scanRate)
		// Multiply by (1 + agents) for fan-out
		weight += tps * float64(1+numAgents)
	}
	return weight
}

// CalculateConfigWeight computes total weight for all PLCs in a config
func CalculateConfigWeight(cfg *AppConfig) float64 {
	if cfg == nil {
		return 0
	}
	numAgents := len(cfg.Agents)
	var total float64
	for _, plc := range cfg.PLCs {
		if plc.Enabled {
			total += CalculatePLCWeight(plc, numAgents)
		}
	}
	return total
}
