package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"hash/fnv"
	"log"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

type TopicState struct {
	HighestTimestamp time.Time
	RecentIntervals  []time.Duration
}

// MsgData packages the raw MQTT data to be sent to the workers quickly
type MsgData struct {
	Topic      string
	Payload    []byte
	ArrivalUTC time.Time
}

var (
	// CLI Flags
	baseTopic      = flag.String("topic", "#", "Base MQTT topic to subscribe to")
	targetInterval = flag.Duration("interval", 1000*time.Millisecond, "Expected polling interval")
	tolerance      = flag.Duration("tolerance", 600*time.Millisecond, "Allowed deviation before SLA alert")
	devMultiplier  = flag.Int("multiplier", 5, "Multiplier for sliding window deviation (e.g. 5x normal rhythm)")
	brokerURI      = flag.String("broker", "tcp://localhost:1883", "MQTT Broker URI")
	numWorkers     = flag.Int("workers", 10, "Number of concurrent JSON parsers")
	statsPoll      = flag.Duration("stats-interval", 60*time.Second, "Interval(seconds) for logging stats and dumping topic list")

	// Sharded worker queues and a lock-free counter for stats
	workerQueues []chan MsgData
	totalTopics  int64
	globalTopics sync.Map
)

type VTQPayload struct {
	Value     interface{} `json:"d"`
	DataType  int         `json:"dt"`
	Timestamp string      `json:"ts"`
	Quality   int         `json:"q"`
}

// getWorkerIndex hashes the topic string to consistently route it to the exact same worker
func getWorkerIndex(topic string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(topic))
	return h.Sum32() % uint32(*numWorkers)
}

func messageHandler(client mqtt.Client, msg mqtt.Message) {
	idx := getWorkerIndex(msg.Topic())

	workerQueues[idx] <- MsgData{
		Topic:      msg.Topic(),
		Payload:    msg.Payload(),
		ArrivalUTC: time.Now().UTC(),
	}
}

// worker runs continuously on its own CPU core. It owns a dedicated slice of topics.
func worker(_ int, queue <-chan MsgData) {
	// LOCAL state map. No Mutex required because no other worker will ever touch these topics!
	localStateMap := make(map[string]TopicState)

	for msg := range queue {
		var data VTQPayload
		if err := json.Unmarshal(msg.Payload, &data); err != nil {
			logAnomaly(msg.Topic, "MALFORMED_JSON", err.Error(), msg.Payload)
			continue
		}

		ts, err := time.Parse(time.RFC3339Nano, data.Timestamp)
		if err != nil {
			logAnomaly(msg.Topic, "BAD_TIMESTAMP", err.Error(), msg.Payload)
			continue
		}

		latency := msg.ArrivalUTC.Sub(ts)
		if latency > 10*time.Second {
			logAnomaly(msg.Topic, "HIGH_LATENCY", "Message delayed by "+latency.String(), msg.Payload)
		}

		lastState, exists := localStateMap[msg.Topic]

		if !exists {
			localStateMap[msg.Topic] = TopicState{HighestTimestamp: ts}
			atomic.AddInt64(&totalTopics, 1)          // Safely increment the global stats counter
			globalTopics.Store(msg.Topic, struct{}{}) // Add to global registry for the file dumper
			continue
		}

		// Out of order packet (Ignore gap math, but keep the data)
		if ts.Before(lastState.HighestTimestamp) {
			continue
		}

		gap := ts.Sub(lastState.HighestTimestamp)

		// ==========================================
		// CHECK 1: ABSOLUTE SLA ENFORCEMENT
		// ==========================================
		allowedGap := *targetInterval + *tolerance
		if gap > allowedGap {
			logAnomaly(msg.Topic, "LATE_ARRIVAL", fmt.Sprintf("SLA breached: Expected <= %v, got %v", allowedGap, gap), msg.Payload)
		}

		// ==========================================
		// CHECK 2: SLIDING WINDOW (Micro-Hiccup)
		// ==========================================
		if len(lastState.RecentIntervals) == 3 {
			var total time.Duration
			for _, v := range lastState.RecentIntervals {
				total += v
			}
			avgInterval := total / 3

			// Flag if the new gap suddenly spikes
			if gap > (avgInterval * time.Duration(*devMultiplier)) {
				logAnomaly(msg.Topic, "SUDDEN_STUTTER", fmt.Sprintf("Normal rhythm ~%v, suddenly jumped to %v", avgInterval, gap), msg.Payload)
			}
		}

		// Push new gap to the sliding window (max 3)
		lastState.RecentIntervals = append(lastState.RecentIntervals, gap)
		if len(lastState.RecentIntervals) > 3 {
			lastState.RecentIntervals = lastState.RecentIntervals[1:]
		}

		// Move the Leading Edge forward
		lastState.HighestTimestamp = ts
		localStateMap[msg.Topic] = lastState
	}
}

func logAnomaly(topic, issueType, details string, _ []byte) {
	log.Printf("[ANOMALY] [%s] %s: %s", issueType, topic, details)
}

func main() {
	flag.Parse()

	// 1. Boot up the Worker Pool
	workerQueues = make([]chan MsgData, *numWorkers)
	for i := 0; i < *numWorkers; i++ {
		// 10,000 buffer per worker = 100,000 total queued messages allowed in memory
		workerQueues[i] = make(chan MsgData, 10000)
		go worker(i, workerQueues[i])
	}

	// 2. Connect to MQTT
	opts := mqtt.NewClientOptions().
		AddBroker(*brokerURI).
		SetClientID("TagAuditor").
		SetMessageChannelDepth(10000)

	opts.OnConnect = func(c mqtt.Client) {
		c.Subscribe(*baseTopic, 0, messageHandler)
		log.Printf("Auditor Connected! Subscribed to: %s", *baseTopic)
		log.Printf("Architecture: %d Sharded Workers Active", *numWorkers)
		log.Printf("SLA Enforcement: %v (Interval) + %v (Tolerance)", *targetInterval, *tolerance)
		log.Printf("Stutter Detection: %dx normal rhythm", *devMultiplier)
		log.Printf("Stats Logging Interval: %v", *statsPoll)
	}

	client := mqtt.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		panic(token.Error())
	}

	// Periodic Stats Goroutine
	go func() {
		ticker := time.NewTicker(*statsPoll)
		defer ticker.Stop()
		for range ticker.C {
			count := atomic.LoadInt64(&totalTopics)
			log.Printf("[STATS] Currently tracking %d unique topics...", count)

			var sb strings.Builder
			globalTopics.Range(func(key, value any) bool {
				sb.WriteString(key.(string))
				sb.WriteString("\n")
				return true
			})

			// Dump to text file
			if err := os.WriteFile("/tmp/tracked_topics.txt", []byte(sb.String()), 0644); err != nil {
				log.Printf("⚠️ Failed to write topics to file: %v", err)
			}
		}
	}()

	select {}
}
