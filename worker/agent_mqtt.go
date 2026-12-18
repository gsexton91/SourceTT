package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"tag-publisher/shared"
	"time"

	sparkplug "tag-publisher/sparkplug_b"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"google.golang.org/protobuf/proto"
)

// Microsoft OLE Automation VARENUM constants for JSON-VTQ DataType field
const (
	VT_EMPTY    = 0  // No value
	VT_NULL     = 1  // Null value
	VT_I2       = 2  // 16-bit signed integer
	VT_I4       = 3  // 32-bit signed integer
	VT_R4       = 4  // 32-bit float
	VT_R8       = 5  // 64-bit float
	VT_CY       = 6  // Currency (not used here)
	VT_DATE     = 7  // Date (not used here)
	VT_BSTR     = 8  // String
	VT_DISPATCH = 9  // Dispatch (not used here)
	VT_ERROR    = 10 // Error (not used here)
	VT_BOOL     = 11 // Boolean
	VT_VARIANT  = 12 // Variant (not used here)
	VT_UNKNOWN  = 13 // Unknown (not used here)
	VT_DECIMAL  = 14 // Decimal (not used here)
	VT_I1       = 16 // 8-bit signed integer
	VT_UI1      = 17 // 8-bit unsigned integer
	VT_UI2      = 18 // 16-bit unsigned integer
	VT_UI4      = 19 // 32-bit unsigned integer
	VT_I8       = 20 // 64-bit signed integer
	VT_UI8      = 21 // 64-bit unsigned integer
	VT_INT      = 22 // Signed integer (platform-dependent size)
	VT_UINT     = 23 // Unsigned integer (platform-dependent size)
)

type JSONVTQ struct {
	DataType int `json:"dt"`
	Quality  int `json:"q"`
}

// VTQ1Payload embeds JSONVTQ and adds JSON-VTQ1-specific fields
type VTQ1Payload struct {
	JSONVTQ
	Value     interface{} `json:"d"`
	Timestamp string      `json:"ts"`
}

// VTQ2Value embeds JSONVTQ and adds JSON-VTQ2-specific fields
type VTQ2Value struct {
	JSONVTQ
	ID        string      `json:"id"`
	Value     interface{} `json:"v"`
	Timestamp int64       `json:"t"`
}

type VTQ2Payload struct {
	Timestamp int64       `json:"timestamp"`
	Values    []VTQ2Value `json:"values"`
}

func varEnumType(val interface{}) int {
	switch val.(type) {
	case int8, int16:
		return VT_I2
	case int32, int:
		return VT_I4
	case int64:
		return VT_I8
	case uint8:
		return VT_UI1
	case uint16:
		return VT_UI2
	case uint32:
		return VT_UI4
	case uint64:
		return VT_UI8
	case float32:
		return VT_R4
	case float64:
		return VT_R8
	case bool:
		return VT_BOOL
	case string:
		return VT_BSTR
	case []byte:
		return VT_BSTR
	default:
		return 0 // Unknown
	}
}

func sparkplugType(val interface{}) int {
	switch val.(type) {
	case int8:
		return 1 // Int8
	case int16:
		return 2 // Int16
	case int32:
		return 3 // Int32
	case int64, int:
		return 4 // Int64
	case uint8:
		return 5 // UInt8
	case uint16:
		return 6 // UInt16
	case uint32:
		return 7 // UInt32
	case uint64:
		return 8 // UInt64
	case float32:
		return 9 // Float
	case float64:
		return 10 // Double
	case bool:
		return 11 // Boolean
	case string, []byte:
		return 12 // String (gologix returns STRING tags as []byte)
	default:
		return 0 // Unknown — will log a warning below
	}
}

func sanitizeValue(val interface{}, status string) (interface{}, string) {
	if b, ok := val.([]byte); ok {
		if len(b) == 1 {
			return b[0] != 0, status
		}
		return base64.StdEncoding.EncodeToString(b), status
	}

	switch v := val.(type) {
	case float32:
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return nil, "bad"
		}
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, "bad"
		}
	}
	return val, status
}

func (g *Gateway) formatVTQ(val interface{}, status string) ([]byte, error) {
	// Handle []byte - single byte is likely a BOOL, multi-byte is base64 encoded
	val, status = sanitizeValue(val, status)

	dt := varEnumType(val)
	if dt == 0 && status == "good" {
		log.Printf("[WARN] [MQTT] varEnumType unknown for value type %T; payload will use dt=0", val)
	}

	q := 192
	if status != "good" {
		q = 0
	}

	payload := VTQ1Payload{
		JSONVTQ: JSONVTQ{
			DataType: dt,
			Quality:  q,
		},
		Value:     val,
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
	}

	b, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return b, nil
}

func (g *Gateway) formatSparkplugB(val interface{}, status string, tagName string) ([]byte, error) {
	// Handle []byte - single byte is likely a BOOL, multi-byte is base64 encoded
	val, status = sanitizeValue(val, status)

	dt := uint32(sparkplugType(val))

	now := uint64(time.Now().UnixMilli())

	metric := &sparkplug.Payload_Metric{
		Name:      proto.String(tagName),
		Timestamp: proto.Uint64(now),
		Datatype:  proto.Uint32(dt),
	}

	// Set value based on Go type
	if status != "good" || val == nil {
		metric.IsNull = proto.Bool(true)
	} else {
		// Only attach the value if the status is good
		switch v := val.(type) {
		case int8:
			metric.Value = &sparkplug.Payload_Metric_IntValue{IntValue: uint32(v)}
		case int16:
			metric.Value = &sparkplug.Payload_Metric_IntValue{IntValue: uint32(v)}
		case int32:
			metric.Value = &sparkplug.Payload_Metric_IntValue{IntValue: uint32(v)}
		case int64:
			metric.Value = &sparkplug.Payload_Metric_LongValue{LongValue: uint64(v)}
		case int:
			metric.Value = &sparkplug.Payload_Metric_LongValue{LongValue: uint64(v)}
		case uint8:
			metric.Value = &sparkplug.Payload_Metric_IntValue{IntValue: uint32(v)}
		case uint16:
			metric.Value = &sparkplug.Payload_Metric_IntValue{IntValue: uint32(v)}
		case uint32:
			metric.Value = &sparkplug.Payload_Metric_IntValue{IntValue: v}
		case uint64:
			metric.Value = &sparkplug.Payload_Metric_LongValue{LongValue: v}
		case float32:
			metric.Value = &sparkplug.Payload_Metric_FloatValue{FloatValue: v}
		case float64:
			metric.Value = &sparkplug.Payload_Metric_DoubleValue{DoubleValue: v}
		case bool:
			metric.Value = &sparkplug.Payload_Metric_BooleanValue{BooleanValue: v}
		case string:
			metric.Value = &sparkplug.Payload_Metric_StringValue{StringValue: v}
		default:
			metric.Value = &sparkplug.Payload_Metric_StringValue{StringValue: fmt.Sprintf("%v", val)}
		}
	}

	payload := &sparkplug.Payload{
		Timestamp: proto.Uint64(now),
		Metrics:   []*sparkplug.Payload_Metric{metric},
	}

	return proto.Marshal(payload)
}

func (g *Gateway) formatPayloadBytes(a shared.Agent, val interface{}, status string, tagName string) ([]byte, error) {
	switch strings.ToLower(a.PublishMode) {
	case "sparkplugb":
		return g.formatSparkplugB(val, status, tagName)
	case "json-vtq1":
		return g.formatVTQ(val, status)
	default:
		return []byte(fmt.Sprintf("%v", val)), nil
	}
}

func resolveTopicTemplate(topic string, plc shared.PLC, tag shared.PLCTag) string {
	if topic == "" {
		return topic
	}
	out := topic
	out = strings.ReplaceAll(out, "$PLCNAME", sanitizeTopicPart(plc.Name))
	out = strings.ReplaceAll(out, "$PLCADDRESS", sanitizeTopicPart(plc.Host))
	tagName := tag.Name
	if tagName == "" {
		tagName = tag.Address
	}
	out = strings.ReplaceAll(out, "$TAGNAME", sanitizeTopicPart(tagName))
	out = strings.ReplaceAll(out, "$TAGADDRESS", sanitizeTopicPart(tag.Address))
	return out
}

func sanitizeTopicPart(s string) string {
	s = strings.TrimSpace(s)
	s = strings.ReplaceAll(s, " ", "_")
	s = strings.ReplaceAll(s, "/", "_")
	s = strings.ReplaceAll(s, "+", "_")
	s = strings.ReplaceAll(s, "#", "_")
	return s
}

type activeMapping struct {
	Mapping       shared.Mapping
	StateKey      string
	ResolvedTopic string
	TagName       string
	LastPubValue  interface{}
	LastPubStatus string
	LastPubTime   time.Time
	Interval      time.Duration
}

type asyncMsg struct {
	AgentName string
	Topic     string
	Payload   []byte
	Qos       byte
}

func (g *Gateway) runMQTTAgent(ctx context.Context, cfg *shared.AppConfig, a shared.Agent) {
	scheme := "tcp"
	if a.UseTLS {
		scheme = "ssl"
	}
	if strings.ToLower(a.PublishMode) == "raw" && a.StoreAndForward {
		log.Printf("[WARN] [MQTT Agent %s] Store and Forward disabled: not valid for raw publish mode", a.Name)
		a.StoreAndForward = false
	}

	plcLookup := make(map[string]shared.PLC, len(cfg.PLCs))
	tagLookup := make(map[string]shared.PLCTag)
	for _, plc := range cfg.PLCs {
		plcLookup[plc.Name] = plc
		for _, t := range plc.Tags {
			tagLookup[formatStateKey(plc.Name, t.Address)] = t
		}
	}

	activeMappings := make([]*activeMapping, 0, len(a.Mappings))
	for _, m := range a.Mappings {
		if !m.Enabled {
			continue
		}
		plc, ok := plcLookup[m.PlcName]
		if !ok {
			continue
		}
		stateKey := formatStateKey(m.PlcName, m.Address)
		tag, ok := tagLookup[stateKey]
		if !ok {
			tag = shared.PLCTag{Name: "", Address: m.Address}
		}

		resolved := resolveTopicTemplate(m.Topic, plc, tag)

		tagName := tag.Name
		if tagName == "" {
			tagName = tag.Address
		}

		interval := time.Duration(m.PubIntervalMs) * time.Millisecond
		if interval < minPubInterval {
			interval = minPubInterval
			m.PubIntervalMs = int(minPubInterval / time.Millisecond)
		}

		activeMappings = append(activeMappings, &activeMapping{
			Mapping:       m,
			StateKey:      m.PlcName + "::" + m.Address,
			ResolvedTopic: resolved,
			TagName:       tagName,
			LastPubStatus: "unknown",
			LastPubTime:   time.Now(),
			Interval:      interval,
		})
	}

	queue := NewOutboundQueue(g.queueDB)

	uri := fmt.Sprintf("%s://%s:%d", scheme, a.Host, a.Port)

	const batchMax = 1000

	connectedOnceCh := make(chan struct{}, 1)

	opts := mqtt.NewClientOptions().
		AddBroker(uri).
		SetClientID(a.ClientId).
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetConnectRetryInterval(5 * time.Second).
		SetCleanSession(true).
		SetKeepAlive(3 * time.Second).
		SetPingTimeout(2 * time.Second).
		SetOrderMatters(false). // Safe since timestamps carry ordering
		SetMessageChannelDepth(batchMax).
		SetConnectionLostHandler(func(c mqtt.Client, err error) {
			log.Printf("[ERROR] [MQTT Agent %s] Connection lost: %v", a.Name, err)
			// Set broker disconnected alert
			if g.alertManager != nil {
				g.alertManager.SetAlert(fmt.Sprintf("broker_disconnected_%s", a.Name), true, "alert",
					fmt.Sprintf("MQTT broker '%s:%d' connection lost for agent '%s': %v", a.Host, a.Port, a.Name, err))
			}
		}).
		SetReconnectingHandler(func(c mqtt.Client, opts *mqtt.ClientOptions) {
			log.Printf("[INFO] [MQTT Agent %s] Reconnecting as %s to %s...", a.Name, a.ClientId, uri)
		}).
		SetOnConnectHandler(func(c mqtt.Client) {
			log.Printf("[INFO] [MQTT Agent %s] Connected as %s to %s", a.Name, a.ClientId, uri)
			if a.StoreAndForward {
				g.setMetadataValue(fmt.Sprintf("sf_boot_resume_%s", a.Name), "1")
			}
			select {
			case connectedOnceCh <- struct{}{}:
			default:
			}
			// Clear broker disconnected alert on successful connection
			if g.alertManager != nil {
				g.alertManager.SetAlert(fmt.Sprintf("broker_disconnected_%s", a.Name), false, "", "")
			}
		})

	if a.User != "" {
		opts.SetUsername(a.User)
	}
	if a.Pass != "" {
		opts.SetPassword(a.Pass)
	}
	if a.UseTLS {
		opts.SetTLSConfig(&tls.Config{InsecureSkipVerify: !a.ValidateCert})
	}

	client := mqtt.NewClient(opts)

	// Do a single startup connect attempt and let AutoReconnect handle retries.
	// This keeps queueing/S&F goroutines alive even when broker is down at boot.
	token := client.Connect()
	if token.WaitTimeout(10 * time.Second) {
		if token.Error() != nil {
			log.Printf("[WARN] [MQTT Agent %s] Initial connect failed: %v. AutoReconnect will retry.", a.Name, token.Error())
			if g.alertManager != nil {
				g.alertManager.SetAlert(fmt.Sprintf("broker_disconnected_%s", a.Name), true, "alert",
					fmt.Sprintf("MQTT broker '%s:%d' initial connect failed for agent '%s': %v. AutoReconnect is retrying.", a.Host, a.Port, a.Name, token.Error()))
			}
		} else {
			log.Printf("[INFO] [MQTT Agent %s] Connected as %s to %s", a.Name, a.ClientId, uri)
		}
	} else {
		log.Printf("[WARN] [MQTT Agent %s] Initial connect timed out after 10s. AutoReconnect will retry.", a.Name)
		if g.alertManager != nil {
			g.alertManager.SetAlert(fmt.Sprintf("broker_disconnected_%s", a.Name), true, "alert",
				fmt.Sprintf("MQTT broker '%s:%d' initial connect timed out for agent '%s'. AutoReconnect is retrying.", a.Host, a.Port, a.Name))
		}
	}

	var pubWG sync.WaitGroup
	var sfWG sync.WaitGroup
	var sfStartOnce sync.Once

	queueCap := len(activeMappings) * 2
	if queueCap < 10000 {
		queueCap = 10000
	}
	asyncQueue := make(chan asyncMsg, queueCap)

	var lastProcessedID int64 = 0

	startStoreAndForward := func(reason string) {
		sfStartOnce.Do(func() {
			log.Printf("[INFO] [MQTT Agent %s] Store and Forward enabled; starting queue goroutines (%s)", a.Name, reason)
			g.setMetadataValue(fmt.Sprintf("sf_boot_resume_%s", a.Name), "1")

			sfWG.Add(1)
			go func() {
				defer sfWG.Done()

				flushInterval := minTick // Match scheduler tick rate

				batch := make([]asyncMsg, 0, batchMax)
				ticker := time.NewTicker(flushInterval)
				defer ticker.Stop()

				flush := func() {
					if len(batch) == 0 {
						return
					}
					if err := queue.EnqueueBatch(batch); err != nil {
						log.Printf("[ERROR] [MQTT Agent %s] Store and Forward flush failed: %v", a.Name, err)
					} else if debugMode {
						log.Printf("[DEBUG] [MQTT Agent %s] Store and Forward flushed %d messages to SQLite", a.Name, len(batch))
					}
					batch = batch[:0]
				}

				for {
					select {
					case m := <-asyncQueue:
						batch = append(batch, m)
						if len(batch) >= batchMax {
							flush()
						}

					case <-ticker.C:
						flush()

					case <-ctx.Done():
						for {
							select {
							case m := <-asyncQueue:
								batch = append(batch, m)
								if len(batch) >= batchMax {
									flush()
								}
							default:
								flush()
								return
							}
						}
					}
				}
			}()

			sfWG.Add(1)
			go func() {
				defer sfWG.Done()

				ticker := time.NewTicker(minTick) // Drain every minTick to match flush rate
				defer ticker.Stop()

				trimCounter := 0
				lastRetryWarnLine := ""
				lastRetryWarnAt := time.Time{}
				suppressedRetryWarns := 0
				const retryWarnWindow = 30 * time.Second
				sfPublishDegraded := false

				for {
					select {
					case <-ctx.Done():
						return

					case <-ticker.C:
						trimCounter++
						if trimCounter >= 20 { // Every ~5 seconds (20 * 250ms)
							trimCounter = 0
							// Check queue size and trim if over limit
							sizeBytes, err := queue.GetQueueSizeBytes(a.Name)
							if err == nil {
								queueMB := float64(sizeBytes) / 1024 / 1024
								thresholdMB := float64(MaxQueueSizeMB) * 0.9 // 90% threshold for warning

								// Set alert based on queue status
								alertKey := fmt.Sprintf("queue_full_%s", a.Name)
								if g.alertManager != nil {
									if sizeBytes > MaxQueueSizeMB*1024*1024 {
										// Critical: queue is over max limit and being trimmed
										g.alertManager.SetAlert(alertKey, true, "alert",
											fmt.Sprintf("S&F queue for agent '%s' is full (%.1f MB / %d MB). Oldest messages are being dropped.", a.Name, queueMB, MaxQueueSizeMB))
									} else if queueMB >= thresholdMB {
										// Warning: queue is approaching max limit
										g.alertManager.SetAlert(alertKey, true, "todo",
											fmt.Sprintf("S&F queue for agent '%s' is at %.0f%% capacity (%.1f MB / %d MB). Check broker connectivity.", a.Name, (queueMB/float64(MaxQueueSizeMB))*100, queueMB, MaxQueueSizeMB))
									} else {
										// Clear the alert if queue is healthy
										g.alertManager.SetAlert(alertKey, false, "", "")
									}
								}

								if sizeBytes > MaxQueueSizeMB*1024*1024 {
									log.Printf("[ERROR] [MQTT Agent %s] S&F queue size %.1f MB exceeds limit %d MB, trimming oldest batches", a.Name, queueMB, MaxQueueSizeMB)
									if err := queue.TrimBacklog(a.Name, MaxQueueSizeMB); err != nil {
										log.Printf("[ERROR] [MQTT Agent %s] TrimBacklog error: %v", a.Name, err)
									}
								}
							}
							// Reclaim disk space from deleted rows
							if err := queue.IncrementalVacuum(); err != nil {
								log.Printf("[ERROR] [MQTT Agent %s] IncrementalVacuum error: %v", a.Name, err)
							}
						}

						// Single client health check - no more multi-worker complexity
						if !client.IsConnected() {
							// Set broker disconnected alert
							brokerAlertKey := fmt.Sprintf("broker_disconnected_%s", a.Name)
							if g.alertManager != nil {
								g.alertManager.SetAlert(brokerAlertKey, true, "alert",
									fmt.Sprintf("MQTT broker '%s:%d' is disconnected for agent '%s'. Messages are being queued.", a.Host, a.Port, a.Name))
							}
							if trimCounter == 0 { // Log once per 5 seconds while disconnected
								sizeBytes, _ := queue.GetQueueSizeBytes(a.Name)
								log.Printf("[WARN] [MQTT Agent %s] Broker disconnected, queue size: %.1f MB", a.Name, float64(sizeBytes)/1024/1024)
							}
							continue
						}

						batchChan := make(chan *OutboundBatch, 2)
						drainCtx, drainCancel := context.WithCancel(ctx)

						// Stage 1: Fetcher - reads and decompresses batches from SQLite
						go func() {
							defer close(batchChan)
							currentID := atomic.LoadInt64(&lastProcessedID)
							for {
								if !client.IsConnected() {
									return
								}
								select {
								case <-drainCtx.Done():
									return
								default:
								}

								batch, err := queue.Peek(a.Name, currentID)
								if err != nil {
									log.Printf("[ERROR] [MQTT Agent %s] Queue peek failed: %v", a.Name, err)
									return
								}
								if batch == nil || len(batch.Messages) == 0 {
									return // Queue empty
								}

								select {
								case batchChan <- batch:
									currentID = batch.ID
								case <-drainCtx.Done():
									return
								}
							}
						}()

						// Stage 2: Publisher - publishes and waits for QoS 1 ACKs
						for batch := range batchChan {
							if !client.IsConnected() {
								drainCancel()
								break
							}

							var qos1Tokens []mqtt.Token
							lastIdx := len(batch.Messages) - 1

							for i, msg := range batch.Messages {
								actualQoS := msg.Qos
								// Upgrade last message to QoS 1 as delivery canary
								// Per-leg QoS: broker downgrades to subscriber's QoS, data stays pure
								if i == lastIdx && actualQoS == 0 {
									actualQoS = 1
								}
								token := client.Publish(msg.Topic, actualQoS, false, msg.Payload)
								if actualQoS >= 1 {
									qos1Tokens = append(qos1Tokens, token)
								}
							}

							allAcked := true
							failReason := ""
							for _, token := range qos1Tokens {
								if !token.WaitTimeout(5 * time.Second) {
									if g.alertManager != nil {
										g.alertManager.SetAlert(fmt.Sprintf("broker_disconnected_%s", a.Name), true, "alert",
											fmt.Sprintf("MQTT broker '%s:%d' publish ACK timeout for agent '%s'. Messages are being queued.", a.Host, a.Port, a.Name))
									}
									failReason = fmt.Sprintf("QoS 1 publish timeout for batch %d", batch.ID)
									allAcked = false
									break
								}
								if token.Error() != nil {
									if g.alertManager != nil {
										g.alertManager.SetAlert(fmt.Sprintf("broker_disconnected_%s", a.Name), true, "alert",
											fmt.Sprintf("MQTT broker '%s:%d' publish failed for agent '%s': %v. Messages are being queued.", a.Host, a.Port, a.Name, token.Error()))
									}
									failReason = fmt.Sprintf("QoS 1 publish failed for batch %d: %v", batch.ID, token.Error())
									allAcked = false
									break
								}
							}

							if allAcked && !client.IsConnected() {
								failReason = fmt.Sprintf("connection closed before confirming batch %d", batch.ID)
								allAcked = false
							}

							if !allAcked {
								if failReason == "" {
									failReason = fmt.Sprintf("batch %d publish failed", batch.ID)
								}
								retryWarnLine := fmt.Sprintf("Store and Forward %s; will retry", failReason)
								now := time.Now()

								if !sfPublishDegraded {
									log.Printf("[WARN] [MQTT Agent %s] Store and Forward publish path degraded after reconnect; broker session may be up but ACKs are failing", a.Name)
									sfPublishDegraded = true
								}

								if retryWarnLine == lastRetryWarnLine && !lastRetryWarnAt.IsZero() && now.Sub(lastRetryWarnAt) < retryWarnWindow {
									suppressedRetryWarns++
								} else {
									if suppressedRetryWarns > 0 && lastRetryWarnLine != "" {
										log.Printf("[WARN] [MQTT Agent %s] %s (repeated %d times)", a.Name, lastRetryWarnLine, suppressedRetryWarns)
									}
									log.Printf("[WARN] [MQTT Agent %s] %s", a.Name, retryWarnLine)
									lastRetryWarnLine = retryWarnLine
									lastRetryWarnAt = now
									suppressedRetryWarns = 0
								}
								drainCancel()
								break
							}

							if g.alertManager != nil {
								g.alertManager.SetAlert(fmt.Sprintf("broker_disconnected_%s", a.Name), false, "", "")
							}

							if sfPublishDegraded {
								log.Printf("[INFO] [MQTT Agent %s] Store and Forward publish path recovered; batch %d acknowledged", a.Name, batch.ID)
								sfPublishDegraded = false
							}

							if suppressedRetryWarns > 0 && lastRetryWarnLine != "" {
								log.Printf("[INFO] [MQTT Agent %s] Store and Forward recovered after %d suppressed retries", a.Name, suppressedRetryWarns)
								suppressedRetryWarns = 0
							}
							lastRetryWarnLine = ""
							lastRetryWarnAt = time.Time{}

							atomic.StoreInt64(&lastProcessedID, batch.ID)
						}
						drainCancel()
					}
				}
			}()
			// Janitor goroutine: sweeps acknowledged rows from SQLite
			sfWG.Add(1)
			go func() {
				defer sfWG.Done()
				janitorTicker := time.NewTicker(2 * time.Second)
				defer janitorTicker.Stop()

				for {
					select {
					case <-ctx.Done():
						return
					case <-janitorTicker.C:
						maxID := atomic.LoadInt64(&lastProcessedID)
						if maxID > 0 {
							if err := queue.SweepOldData(a.Name, maxID); err != nil {
								log.Printf("[ERROR] [MQTT Agent %s] Queue janitor sweep failed: %v", a.Name, err)
							}
						}
					}
				}
			}()
		})
	}

	if a.StoreAndForward {
		resumeKey := fmt.Sprintf("sf_boot_resume_%s", a.Name)
		bootEligible := client.IsConnected() || g.metadataIsTrue(resumeKey)
		if bootEligible {
			startStoreAndForward("boot eligible")
		} else {
			log.Printf("[INFO] [MQTT Agent %s] Store and Forward is configured but not starting at boot because broker has never connected before. Waiting for first successful connection.", a.Name)
			if g.alertManager != nil {
				g.alertManager.SetAlert(fmt.Sprintf("snf_waiting_boot_%s", a.Name), true, "todo",
					fmt.Sprintf("S&F for agent '%s' is waiting for the first successful broker connection before it can run while disconnected.", a.Name))
			}
			go func() {
				for {
					select {
					case <-ctx.Done():
						return
					case <-connectedOnceCh:
						if g.alertManager != nil {
							g.alertManager.SetAlert(fmt.Sprintf("snf_waiting_boot_%s", a.Name), false, "", "")
						}
						startStoreAndForward("first successful broker connection")
						return
					}
				}
			}()
		}
	}

	buckets := make(map[time.Duration][]*activeMapping)
	for _, am := range activeMappings {
		buckets[am.Interval] = append(buckets[am.Interval], am)
	}

	for interval, group := range buckets {
		pubWG.Add(1)
		go func(interval time.Duration, group []*activeMapping) {
			defer pubWG.Done()

			tick := interval / 2
			if tick < minTick {
				tick = minTick
			}
			if tick > maxTick {
				tick = maxTick
			}

			ticker := time.NewTicker(tick)
			defer ticker.Stop()

			for {
				select {
				case <-ctx.Done():
					return

				case <-ticker.C:
					now := time.Now()

					// Map to hold gathered batches, grouped by Destination Topic
					vtq2Batches := make(map[string][]VTQ2Value)

					for _, am := range group {
						if now.Sub(am.LastPubTime) < interval {
							continue
						}

						val, status := g.state.Get(am.StateKey)
						if status == "unknown" || status == "" {
							continue
						}
						shouldPublish := false

						if status != "good" || val == nil {
							// TAG IS BAD: Only publish if transitioning from Good to Bad
							if am.LastPubStatus != "bad" {
								shouldPublish = true
								status = "bad"
							}
						} else {
							// TAG IS GOOD: Publish if recovering, value changed, or continuous polling
							if am.LastPubStatus == "bad" {
								shouldPublish = true
							} else if !am.Mapping.OnChangeOnly {
								shouldPublish = true
							} else {
								same := false
								switch v := val.(type) {
								case []byte:
									if last, ok := am.LastPubValue.([]byte); ok {
										same = bytes.Equal(v, last)
									}
								default:
									same = val == am.LastPubValue
								}
								if !same {
									shouldPublish = true
								}
							}
						}

						if !shouldPublish {
							continue
						}

						// ---------------------------------------------------------
						// GATHER PHASE: If json-vtq2, append to the batch array
						// ---------------------------------------------------------
						if strings.ToLower(a.PublishMode) == "json-vtq2" {
							valSanitized, statusSanitized := sanitizeValue(val, status)

							q := 192
							if statusSanitized != "good" {
								q = 0
							}
							value := VTQ2Value{
								JSONVTQ: JSONVTQ{
									DataType: varEnumType(valSanitized),
									Quality:  q,
								},
								ID:        am.TagName,
								Value:     valSanitized,
								Timestamp: now.UnixMilli(),
							}
							vtq2Batches[am.ResolvedTopic] = append(vtq2Batches[am.ResolvedTopic], value)
						} else {
							payloadBytes, err := g.formatPayloadBytes(a, val, status, am.TagName)
							if err != nil {
								continue
							}

							if a.StoreAndForward {
								select {
								case asyncQueue <- asyncMsg{a.Name, am.ResolvedTopic, payloadBytes, byte(a.Qos)}:
								default:
									log.Printf("[WARN] [MQTT Agent %s] Async queue full; dropping message for topic %s", a.Name, am.ResolvedTopic)
								}
							} else {
								client.Publish(am.ResolvedTopic, byte(a.Qos), false, payloadBytes)
							}
						}

						am.LastPubValue = val
						am.LastPubStatus = status
						am.LastPubTime = now
					}

					// ---------------------------------------------------------
					// FLUSH PHASE: Chunk and publish the gathered json-vtq2 batches
					// ---------------------------------------------------------
					if strings.ToLower(a.PublishMode) == "json-vtq2" {
						const maxBatchSize = 500

						for topic, values := range vtq2Batches {
							for i := 0; i < len(values); i += maxBatchSize {
								end := i + maxBatchSize
								if end > len(values) {
									end = len(values)
								}

								payload := VTQ2Payload{
									Timestamp: now.UnixMilli(),
									Values:    values[i:end],
								}

								payloadBytes, err := json.Marshal(payload)
								if err != nil {
									log.Printf("[ERROR] [MQTT Agent %s] Failed to marshal json-vtq2 payload: %v", a.Name, err)
									continue
								}

								if a.StoreAndForward {
									select {
									case asyncQueue <- asyncMsg{a.Name, topic, payloadBytes, byte(a.Qos)}:
									default:
										log.Printf("[WARN] [MQTT Agent %s] Async queue full; dropping batch for topic %s", a.Name, topic)
									}
								} else {
									client.Publish(topic, byte(a.Qos), false, payloadBytes)
								}
							}
						}
					}
				}
			}
		}(interval, group)
	}

	<-ctx.Done()

	// Wait for goroutines to exit before disconnecting
	pubWG.Wait()
	sfWG.Wait()

	client.Disconnect(250)
	log.Printf("[INFO] [MQTT Agent %s] Stopped cleanly", a.Name)
}

func (g *Gateway) metadataIsTrue(key string) bool {
	if g == nil || g.getConfigDB == nil {
		return false
	}
	var value string
	err := g.getConfigDB().QueryRow(`SELECT value FROM metadata WHERE key = ?`, key).Scan(&value)
	if err != nil {
		return false
	}
	return value == "1" || strings.EqualFold(value, "true")
}

func (g *Gateway) setMetadataValue(key, value string) {
	if g == nil || g.getConfigDB == nil {
		return
	}
	if _, err := g.getConfigDB().Exec(`INSERT OR REPLACE INTO metadata (key, value) VALUES (?, ?)`, key, value); err != nil {
		log.Printf("[WARN] [Gateway] Failed to persist metadata key %s: %v", key, err)
	}
}
