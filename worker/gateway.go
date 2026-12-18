package main

import (
	"context"
	"database/sql"
	"log"
	"strings"
	"sync"
	"tag-publisher/shared"
	"time"
)

// plcInstance holds the cancel function and wait group for a running PLC poller
type plcInstance struct {
	cancel context.CancelFunc
	wg     *sync.WaitGroup
}

// agentInstance holds the cancel function and wait group for a running MQTT agent
type agentInstance struct {
	cancel context.CancelFunc
	wg     *sync.WaitGroup
}

type Gateway struct {
	state          *StateManager
	getConfigDB    func() *sql.DB
	queueDB        *sql.DB
	alertManager   *shared.AlertManager
	applyMu        sync.Mutex
	mu             sync.Mutex
	plcInstances   map[string]*plcInstance   // keyed by PLC name
	agentInstances map[string]*agentInstance // keyed by Agent name
	currentConfig  *shared.AppConfig         // snapshot of currently running config
}

const (
	minPubInterval = 500 * time.Millisecond
	minTick        = 250 * time.Millisecond
	maxTick        = 500 * time.Millisecond
)

var debugMode bool

func NewGateway(state *StateManager, getConfigDB func() *sql.DB, queueDB *sql.DB) *Gateway {
	return &Gateway{
		state:          state,
		getConfigDB:    getConfigDB,
		queueDB:        queueDB,
		plcInstances:   make(map[string]*plcInstance),
		agentInstances: make(map[string]*agentInstance),
	}
}

// SetAlertManager sets the alert manager for the gateway
func (g *Gateway) SetAlertManager(am *shared.AlertManager) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.alertManager = am
}

// GetAlertManager returns the alert manager
func (g *Gateway) GetAlertManager() *shared.AlertManager {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.alertManager
}

func tagsEqual(a, b []shared.PLCTag) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name ||
			a[i].Address != b[i].Address ||
			a[i].Enabled != b[i].Enabled ||
			a[i].DataType != b[i].DataType ||
			a[i].ScanRateMs != b[i].ScanRateMs ||
			a[i].DBNumber != b[i].DBNumber ||
			a[i].Offset != b[i].Offset ||
			a[i].Length != b[i].Length {
			return false
		}
	}
	return true
}

// mappingsEqual performs a zero-allocation manual comparison of two mapping slices
func mappingsEqual(a, b []shared.Mapping) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Enabled != b[i].Enabled ||
			a[i].PlcName != b[i].PlcName ||
			a[i].Address != b[i].Address ||
			a[i].Topic != b[i].Topic ||
			a[i].PubIntervalMs != b[i].PubIntervalMs ||
			a[i].OnChangeOnly != b[i].OnChangeOnly ||
			a[i].CustomTopic != b[i].CustomTopic {
			return false
		}
	}
	return true
}

// plcConfigEqual returns true if two PLC configs are functionally equivalent
func plcConfigEqual(a, b *shared.PLC) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.Name != b.Name || a.Enabled != b.Enabled || a.Host != b.Host ||
		a.Type != b.Type || a.Path != b.Path || a.Rack != b.Rack ||
		a.Slot != b.Slot || a.ConnectionType != b.ConnectionType ||
		a.UseMasterRate != b.UseMasterRate || a.MasterRateMs != b.MasterRateMs ||
		a.UseLargeForwardOpen != b.UseLargeForwardOpen {
		return false
	}
	return tagsEqual(a.Tags, b.Tags)
}

// agentConfigEqual returns true if two Agent configs are functionally equivalent
func agentConfigEqual(a, b *shared.Agent) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.Name != b.Name || a.Enabled != b.Enabled || a.ClientId != b.ClientId ||
		a.Host != b.Host || a.Port != b.Port || a.TopicFormat != b.TopicFormat ||
		a.User != b.User || a.Pass != b.Pass || a.Qos != b.Qos ||
		a.StoreAndForward != b.StoreAndForward || a.UseTLS != b.UseTLS ||
		a.ValidateCert != b.ValidateCert || a.PublishMode != b.PublishMode {
		return false
	}
	return mappingsEqual(a.Mappings, b.Mappings)
}

// formatStateKey standardizes the unified state dictionary key for all pollers and agents
func formatStateKey(plcName, tagAddress string) string {
	return plcName + "::" + tagAddress
}

func (g *Gateway) ApplyConfig(cfg *shared.AppConfig) {
	g.applyMu.Lock()
	defer g.applyMu.Unlock()

	g.mu.Lock()
	oldConfig := g.currentConfig
	g.mu.Unlock()

	// Build lookup maps for old config
	oldPLCs := make(map[string]*shared.PLC)
	oldAgents := make(map[string]*shared.Agent)
	if oldConfig != nil {
		for i := range oldConfig.PLCs {
			oldPLCs[oldConfig.PLCs[i].Name] = &oldConfig.PLCs[i]
		}
		for i := range oldConfig.Agents {
			oldAgents[oldConfig.Agents[i].Name] = &oldConfig.Agents[i]
		}
	}

	// Build lookup maps for new config
	newPLCs := make(map[string]*shared.PLC)
	newAgents := make(map[string]*shared.Agent)
	for i := range cfg.PLCs {
		newPLCs[cfg.PLCs[i].Name] = &cfg.PLCs[i]
	}
	for i := range cfg.Agents {
		newAgents[cfg.Agents[i].Name] = &cfg.Agents[i]
	}

	// Determine which PLCs need to be stopped (removed or changed)
	var plcsToStop []string
	for name, oldPLC := range oldPLCs {
		newPLC, exists := newPLCs[name]
		if !exists || !plcConfigEqual(oldPLC, newPLC) {
			plcsToStop = append(plcsToStop, name)
		}
	}

	// Determine which Agents need to be stopped (removed or changed)
	var agentsToStop []string
	for name, oldAgent := range oldAgents {
		newAgent, exists := newAgents[name]
		if !exists || !agentConfigEqual(oldAgent, newAgent) {
			agentsToStop = append(agentsToStop, name)
		}
	}

	// Determine which PLCs need to be started (new or changed)
	var plcsToStart []string
	for name, newPLC := range newPLCs {
		if !newPLC.Enabled {
			continue
		}
		oldPLC, exists := oldPLCs[name]
		if !exists || !plcConfigEqual(oldPLC, newPLC) {
			plcsToStart = append(plcsToStart, name)
		}
	}

	// Determine which Agents need to be started (new or changed)
	var agentsToStart []string
	for name, newAgent := range newAgents {
		if !newAgent.Enabled {
			continue
		}
		oldAgent, exists := oldAgents[name]
		if !exists || !agentConfigEqual(oldAgent, newAgent) {
			agentsToStart = append(agentsToStart, name)
		}
	}

	if len(plcsToStop) == 0 && len(agentsToStop) == 0 && len(plcsToStart) == 0 && len(agentsToStart) == 0 {
		log.Println("[Gateway] No configuration changes detected")
		return
	}

	if len(plcsToStop) > 0 {
		log.Printf("[Gateway] Stopping PLCs: %v", plcsToStop)
	}
	if len(agentsToStop) > 0 {
		log.Printf("[Gateway] Stopping Agents: %v", agentsToStop)
	}
	if len(plcsToStart) > 0 {
		log.Printf("[Gateway] Starting PLCs: %v", plcsToStart)
	}
	if len(agentsToStart) > 0 {
		log.Printf("[Gateway] Starting Agents: %v", agentsToStart)
	}

	// Stop PLCs that need stopping
	g.mu.Lock()
	for _, name := range plcsToStop {
		if inst, ok := g.plcInstances[name]; ok {
			inst.cancel()
			delete(g.plcInstances, name)
			// Wait for this specific PLC to stop
			go func(wg *sync.WaitGroup, n string) {
				wg.Wait()
				log.Printf("[Gateway] PLC %s stopped", n)
			}(inst.wg, name)
		}
	}

	// Stop Agents that need stopping
	for _, name := range agentsToStop {
		if inst, ok := g.agentInstances[name]; ok {
			inst.cancel()
			delete(g.agentInstances, name)
			go func(wg *sync.WaitGroup, n string) {
				wg.Wait()
				log.Printf("[Gateway] Agent %s stopped", n)
			}(inst.wg, name)
		}
	}
	g.mu.Unlock()

	// Give stopped instances a moment to clean up before starting new ones
	if len(plcsToStop) > 0 || len(agentsToStop) > 0 {
		time.Sleep(100 * time.Millisecond)
	}

	// Start PLCs that need starting
	for _, name := range plcsToStart {
		p := newPLCs[name]
		g.startPLC(*p)
	}

	// Start Agents that need starting
	for _, name := range agentsToStart {
		a := newAgents[name]
		g.startAgent(cfg, *a)
	}

	validTags := make(map[string]bool)
	if cfg != nil {
		for _, p := range cfg.PLCs {
			for _, t := range p.Tags {
				validTags[p.Name+"::"+t.Address] = true
			}
		}
	}
	g.state.Prune(validTags)

	// Update current config snapshot
	g.mu.Lock()
	g.currentConfig = cfg
	g.mu.Unlock()
}

func (g *Gateway) startPLC(p shared.PLC) {
	activeTags := make([]shared.PLCTag, 0, len(p.Tags))
	for _, t := range p.Tags {
		if t.Enabled {
			activeTags = append(activeTags, t)
		}
	}
	if len(activeTags) == 0 {
		return
	}

	buckets := make(map[int][]shared.PLCTag)
	for _, t := range activeTags {
		rate := t.ScanRateMs
		if p.UseMasterRate {
			rate = p.MasterRateMs
		}
		if rate < 50 {
			rate = 50
		}
		buckets[rate] = append(buckets[rate], t)
	}

	wg := &sync.WaitGroup{}
	var cancels []context.CancelFunc

	for rate, tags := range buckets {
		ctx, cancel := context.WithCancel(context.Background())
		cancels = append(cancels, cancel)

		wg.Add(1)
		switch p.Type {
		case "control_logix":
			go func(c context.Context, plc shared.PLC, t []shared.PLCTag, r int) {
				defer wg.Done()
				g.runABPoller(c, plc, t, r)
			}(ctx, p, tags, rate)

		case "siemens_s7":
			go func(c context.Context, plc shared.PLC, t []shared.PLCTag, r int) {
				defer wg.Done()
				g.runS7Poller(c, plc, t, r)
			}(ctx, p, tags, rate)
		case "modbus_tcp":
			go func(c context.Context, plc shared.PLC, t []shared.PLCTag, r int) {
				defer wg.Done()
				g.runModbusPoller(c, plc, t, r)
			}(ctx, p, tags, rate)
		default:
			log.Printf("[PLC %s] Unknown type: %s", p.Name, p.Type)
			wg.Done()
		}
	}

	// Store a combined cancel that stops all rate buckets for this PLC
	g.mu.Lock()
	g.plcInstances[p.Name] = &plcInstance{
		cancel: func() {
			for _, c := range cancels {
				c()
			}
		},
		wg: wg,
	}
	g.mu.Unlock()

	log.Printf("[Gateway] PLC %s started with %d tags", p.Name, len(activeTags))
}

func (g *Gateway) startAgent(cfg *shared.AppConfig, a shared.Agent) {
	ctx, cancel := context.WithCancel(context.Background())
	wg := &sync.WaitGroup{}

	wg.Add(1)
	go func(c context.Context, agent shared.Agent) {
		defer wg.Done()
		g.runMQTTAgent(c, cfg, agent)
	}(ctx, a)

	g.mu.Lock()
	g.agentInstances[a.Name] = &agentInstance{
		cancel: cancel,
		wg:     wg,
	}
	g.mu.Unlock()

	log.Printf("[Gateway] Agent %s started", a.Name)
}

func (g *Gateway) Shutdown(timeout time.Duration) {
	g.mu.Lock()
	// Collect all instances to stop
	plcWGs := make([]*sync.WaitGroup, 0, len(g.plcInstances))
	agentWGs := make([]*sync.WaitGroup, 0, len(g.agentInstances))

	for _, inst := range g.plcInstances {
		inst.cancel()
		plcWGs = append(plcWGs, inst.wg)
	}
	for _, inst := range g.agentInstances {
		inst.cancel()
		agentWGs = append(agentWGs, inst.wg)
	}

	g.plcInstances = make(map[string]*plcInstance)
	g.agentInstances = make(map[string]*agentInstance)
	g.mu.Unlock()

	done := make(chan struct{})
	go func() {
		for _, wg := range plcWGs {
			wg.Wait()
		}
		for _, wg := range agentWGs {
			wg.Wait()
		}
		close(done)
	}()

	select {
	case <-done:
		log.Println("[Gateway] All pollers and agents stopped cleanly")
	case <-time.After(timeout):
		log.Println("[Gateway] WARNING: Shutdown timed out waiting for pollers/agents")
	}
}

func isConnErr(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "timeout") ||
		strings.Contains(s, "eof") ||
		strings.Contains(s, "connection reset") ||
		strings.Contains(s, "broken pipe") ||
		strings.Contains(s, "use of closed network connection")
}
