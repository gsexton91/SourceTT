package main

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	_ "modernc.org/sqlite"
)

// To run all benchmarks:
// go test -v -run Benchmark
const batchSize = 1000
const totalMessages = 500000
const uri = "tcp://10.0.193.171:31883"

// ==============================================================================
// TEST 1: STORE & FORWARD BENCHMARK (Sequential - Current Architecture)
// ==============================================================================
func TestSnFBenchmark(t *testing.T) {
	dbPath := "benchmark_snf.db"
	os.Remove(dbPath)

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("Failed to open DB: %v", err)
	}
	defer db.Close()
	defer os.Remove(dbPath)

	_, err = db.Exec(`
		PRAGMA journal_mode=WAL;
		PRAGMA synchronous=NORMAL;
		PRAGMA busy_timeout=5000;
	`)
	if err != nil {
		t.Fatalf("Failed to set PRAGMAs: %v", err)
	}

	_, err = db.Exec(`
		CREATE TABLE outbound_queue (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			agent_name TEXT,
			topic TEXT,
			payload BLOB,
			qos INTEGER,
			created_at INTEGER,
			msg_count INTEGER
		)
	`)
	if err != nil {
		t.Fatalf("Failed to create table: %v", err)
	}

	queue := NewOutboundQueue(db)
	//totalMessages := 500000
	//batchSize := 500

	fmt.Println("\n==================================================================")
	fmt.Printf("TEST 1: S&F SEQUENTIAL INGRESS (%d msgs, %d/batch)\n", totalMessages, batchSize)
	fmt.Println("==================================================================")

	var uncompressedBytes int64
	r := rand.New(rand.NewSource(time.Now().UnixNano()))

	fmt.Printf("Pre-generating %d randomized messages into memory...\n", totalMessages)
	var allBatches [][]asyncMsg

	for i := 0; i < totalMessages/batchSize; i++ {
		var dynamicBatch []asyncMsg
		for j := 0; j < batchSize; j++ {
			val := r.Float64() * 1000.0
			tagID := r.Intn(10000)
			topic := fmt.Sprintf("site/area/line/plc/tag_%d", tagID)

			payloadStr := fmt.Sprintf(`{"d":%.4f,"dt":4,"q":192,"ts":"%s"}`, val, time.Now().UTC().Format(time.RFC3339Nano))
			payloadBytes := []byte(payloadStr)
			uncompressedBytes += int64(len(payloadBytes))

			dynamicBatch = append(dynamicBatch, asyncMsg{
				AgentName: "PLC-Benchmark",
				Topic:     topic,
				Payload:   payloadBytes,
				Qos:       0,
			})
		}
		allBatches = append(allBatches, dynamicBatch)
	}

	startIngress := time.Now()
	for _, batch := range allBatches {
		err := queue.EnqueueBatch(batch)
		if err != nil {
			t.Fatalf("Enqueue failed: %v", err)
		}
	}
	ingressDuration := time.Since(startIngress)
	ingressTPS := float64(totalMessages) / ingressDuration.Seconds()

	dbSize, _ := queue.GetTotalQueueSizeBytes()
	compressionRatio := float64(uncompressedBytes) / float64(dbSize)

	fmt.Printf("Ingress Time:      %.4f seconds\n", ingressDuration.Seconds())
	fmt.Printf("Disk Speed:        %.0f messages/sec\n", ingressTPS)
	fmt.Printf("Raw Data Size:     %.2f MB\n", float64(uncompressedBytes)/1024.0/1024.0)
	fmt.Printf("Storage Used:      %.2f MB\n", float64(dbSize)/1024.0/1024.0)
	fmt.Printf("Compression Ratio: %.1f : 1\n", compressionRatio)

	fmt.Println("\n==================================================================")
	fmt.Println("TEST 1: S&F SEQUENTIAL EGRESS (Mimicking Current App)")
	fmt.Println("==================================================================")

	//uri := "tcp://10.0.193.171:31883"
	opts := mqtt.NewClientOptions().AddBroker(uri).SetClientID("SnF-Sequential").SetCleanSession(true).SetOrderMatters(false)
	client := mqtt.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		t.Fatalf("MQTT Connect fail: %v", token.Error())
	}
	defer client.Disconnect(250)
	time.Sleep(1 * time.Second)

	var egressCount int
	var lastProcessedID int64 = 0

	ctx, cancel := context.WithCancel(context.Background())
	var sfWG sync.WaitGroup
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
					queue.SweepOldData("PLC-Benchmark", maxID)
				}
			}
		}
	}()

	startEgress := time.Now()
	var currentID int64 = 0
	for {
		// Sequential Stop-and-Go
		batch, err := queue.Peek("PLC-Benchmark", currentID)
		if err != nil {
			t.Fatalf("Peek failed: %v", err)
		}
		if batch == nil {
			break
		}

		var qos1Tokens []mqtt.Token
		lastIdx := len(batch.Messages) - 1

		for i, msg := range batch.Messages {
			actualQoS := msg.Qos
			if i == lastIdx && actualQoS == 0 {
				actualQoS = 1
			}
			token := client.Publish(msg.Topic, actualQoS, false, msg.Payload)
			if actualQoS >= 1 {
				qos1Tokens = append(qos1Tokens, token)
			}
		}

		for _, token := range qos1Tokens {
			if !token.WaitTimeout(5 * time.Second) {
				t.Fatalf("QoS 1 ACK Timeout!")
			}
		}

		atomic.StoreInt64(&lastProcessedID, batch.ID)
		currentID = batch.ID
		egressCount += len(batch.Messages)
	}

	egressDuration := time.Since(startEgress)
	egressTPS := float64(egressCount) / egressDuration.Seconds()

	cancel()
	sfWG.Wait()
	queue.SweepOldData("PLC-Benchmark", atomic.LoadInt64(&lastProcessedID))

	fmt.Printf("Egress Time:   %.4f seconds\n", egressDuration.Seconds())
	fmt.Printf("Publish Speed: %.0f messages/sec\n", egressTPS)
	fmt.Println("==================================================================")
}

// ==============================================================================
// TEST 2: STORE & FORWARD PIPELINE BENCHMARK (Decoupled Disk & Network)
// ==============================================================================
func TestSnFPipelineBenchmark(t *testing.T) {
	dbPath := "benchmark_snf_pipeline.db"
	os.Remove(dbPath)

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("Failed to open DB: %v", err)
	}
	defer db.Close()
	defer os.Remove(dbPath)

	_, err = db.Exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;`)
	if err != nil {
		t.Fatalf("Failed to set PRAGMAs: %v", err)
	}

	_, err = db.Exec(`
		CREATE TABLE outbound_queue (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			agent_name TEXT,
			topic TEXT,
			payload BLOB,
			qos INTEGER,
			created_at INTEGER,
			msg_count INTEGER
		)
	`)
	if err != nil {
		t.Fatalf("Failed to create table: %v", err)
	}

	queue := NewOutboundQueue(db)
	//totalMessages := 500000
	//batchSize := 500

	fmt.Println("\n==================================================================")
	fmt.Printf("TEST 2: S&F PIPELINE INGRESS (%d msgs, %d/batch)\n", totalMessages, batchSize)
	fmt.Println("==================================================================")

	var uncompressedBytes int64
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	var allBatches [][]asyncMsg

	for i := 0; i < totalMessages/batchSize; i++ {
		var dynamicBatch []asyncMsg
		for j := 0; j < batchSize; j++ {
			val := r.Float64() * 1000.0
			tagID := r.Intn(10000)
			topic := fmt.Sprintf("site/area/line/plc/tag_%d", tagID)
			payloadStr := fmt.Sprintf(`{"d":%.4f,"dt":4,"q":192,"ts":"%s"}`, val, time.Now().UTC().Format(time.RFC3339Nano))
			payloadBytes := []byte(payloadStr)
			uncompressedBytes += int64(len(payloadBytes))

			dynamicBatch = append(dynamicBatch, asyncMsg{
				AgentName: "PLC-Benchmark",
				Topic:     topic,
				Payload:   payloadBytes,
				Qos:       0,
			})
		}
		allBatches = append(allBatches, dynamicBatch)
	}

	startIngress := time.Now()
	for _, batch := range allBatches {
		if err := queue.EnqueueBatch(batch); err != nil {
			t.Fatalf("Enqueue failed: %v", err)
		}
	}
	ingressDuration := time.Since(startIngress)

	fmt.Printf("Ingress Time:      %.4f seconds\n", ingressDuration.Seconds())
	fmt.Printf("Disk Speed:        %.0f messages/sec\n", float64(totalMessages)/ingressDuration.Seconds())

	fmt.Println("\n==================================================================")
	fmt.Println("TEST 2: S&F PIPELINE EGRESS (Fetcher -> Channel -> Publisher)")
	fmt.Println("==================================================================")

	//uri := "tcp://10.0.193.171:31883"
	opts := mqtt.NewClientOptions().AddBroker(uri).SetClientID("SnF-Pipeline").SetCleanSession(true).SetOrderMatters(false)
	client := mqtt.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		t.Fatalf("MQTT Connect fail: %v", token.Error())
	}
	defer client.Disconnect(250)
	time.Sleep(1 * time.Second)

	var egressCount int
	var lastProcessedID int64 = 0

	ctx, cancel := context.WithCancel(context.Background())
	var sfWG sync.WaitGroup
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
					queue.SweepOldData("PLC-Benchmark", maxID)
				}
			}
		}
	}()

	startEgress := time.Now()

	// THE PIPELINE UPGRADE
	batchChan := make(chan *OutboundBatch, 2)

	// Stage 1: Fetcher Goroutine
	go func() {
		var currentID int64 = 0
		for {
			batch, err := queue.Peek("PLC-Benchmark", currentID)
			if err != nil {
				fmt.Printf("Peek failed: %v\n", err)
				break
			}
			if batch == nil {
				break
			}
			batchChan <- batch
			currentID = batch.ID
		}
		close(batchChan)
	}()

	// Stage 2: Publisher Loop
	for batch := range batchChan {
		var qos1Tokens []mqtt.Token
		lastIdx := len(batch.Messages) - 1

		for i, msg := range batch.Messages {
			actualQoS := msg.Qos
			if i == lastIdx && actualQoS == 0 {
				actualQoS = 1
			}
			token := client.Publish(msg.Topic, actualQoS, false, msg.Payload)
			if actualQoS >= 1 {
				qos1Tokens = append(qos1Tokens, token)
			}
		}

		for _, token := range qos1Tokens {
			if !token.WaitTimeout(5 * time.Second) {
				t.Fatalf("QoS 1 ACK Timeout!")
			}
		}

		atomic.StoreInt64(&lastProcessedID, batch.ID)
		egressCount += len(batch.Messages)
	}

	egressDuration := time.Since(startEgress)
	egressTPS := float64(egressCount) / egressDuration.Seconds()

	cancel()
	sfWG.Wait()
	queue.SweepOldData("PLC-Benchmark", atomic.LoadInt64(&lastProcessedID))

	fmt.Printf("Egress Time:   %.4f seconds\n", egressDuration.Seconds())
	fmt.Printf("Publish Speed: %.0f messages/sec\n", egressTPS)
	fmt.Println("==================================================================")
}

// ==============================================================================
// TEST 3: DIRECT PUBLISH BENCHMARK (SnF Disabled, Pure Network)
// ==============================================================================
func TestDirectPublishBenchmark(t *testing.T) {
	fmt.Println("\n==================================================================")
	fmt.Println("TEST 3: DIRECT PUBLISH BENCHMARK (SnF Disabled, Pure Network)")
	fmt.Println("==================================================================")

	//totalMessages := 500000
	var messages []asyncMsg
	r := rand.New(rand.NewSource(time.Now().UnixNano()))

	fmt.Printf("Pre-generating %d randomized messages into memory...\n", totalMessages)
	for i := 0; i < totalMessages; i++ {
		val := r.Float64() * 1000.0
		tagID := r.Intn(10000)
		topic := fmt.Sprintf("site/area/line/plc/tag_%d", tagID)
		payloadStr := fmt.Sprintf(`{"d":%.4f,"dt":4,"q":192,"ts":"%s"}`, val, time.Now().UTC().Format(time.RFC3339Nano))

		messages = append(messages, asyncMsg{
			AgentName: "PLC-Benchmark",
			Topic:     topic,
			Payload:   []byte(payloadStr),
			Qos:       0,
		})
	}

	//uri := "tcp://10.0.193.171:31883"
	opts := mqtt.NewClientOptions().AddBroker(uri).SetClientID("Direct-Publish").SetCleanSession(true).SetOrderMatters(false)
	client := mqtt.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		t.Fatalf("MQTT Connect fail: %v", token.Error())
	}
	defer client.Disconnect(250)
	time.Sleep(1 * time.Second)

	fmt.Println("Starting network blast...")
	startPublish := time.Now()

	lastIdx := totalMessages - 1
	var finalToken mqtt.Token

	for i, msg := range messages {
		actualQoS := msg.Qos
		if i == lastIdx {
			actualQoS = 1
		}
		token := client.Publish(msg.Topic, actualQoS, false, msg.Payload)
		if i == lastIdx {
			finalToken = token
		}
	}

	if finalToken != nil {
		if !finalToken.WaitTimeout(15 * time.Second) {
			t.Fatalf("Final QoS 1 ACK Timeout! Broker couldn't keep up.")
		}
		if finalToken.Error() != nil {
			t.Fatalf("Publish error: %v", finalToken.Error())
		}
	}

	publishDuration := time.Since(startPublish)
	publishTPS := float64(totalMessages) / publishDuration.Seconds()

	fmt.Printf("Total Time:    %.4f seconds\n", publishDuration.Seconds())
	fmt.Printf("Publish Speed: %.0f messages/sec\n", publishTPS)
	fmt.Println("==================================================================")
}
