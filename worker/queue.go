package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
)

// batchMessage is the structure stored in compressed batch blobs
type batchMessage struct {
	Topic   string `json:"t"`
	Payload []byte `json:"p"`
	Qos     byte   `json:"q"`
}

type OutboundBatch struct {
	ID        int64
	Messages  []batchMessage
	CreatedAt int64
}

type OutboundQueue struct {
	db *sql.DB
}

var MaxQueueSizeMB = func() int64 {
	const defaultMax = int64(500) // 500 MB default
	val := os.Getenv("MAX_QUEUE_SIZE_MB")
	if val == "" {
		return defaultMax
	}
	n, err := strconv.ParseInt(val, 10, 64)
	if err != nil || n <= 0 {
		return defaultMax
	}
	return n
}()

var ErrQueueBusy = errors.New("queue: database is locked")

// zstd encoder/decoder - reused for performance
var (
	zstdEncoder, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	zstdDecoder, _ = zstd.NewReader(nil)
)

func NewOutboundQueue(db *sql.DB) *OutboundQueue {
	return &OutboundQueue{db: db}
}

func decompressPayload(data []byte) ([]byte, error) {
	if len(data) < 4 {
		return data, nil
	}

	// Check for zstd magic number (0x28 0xb5 0x2f 0xfd)
	if data[0] == 0x28 && data[1] == 0xb5 && data[2] == 0x2f && data[3] == 0xfd {
		return zstdDecoder.DecodeAll(data, nil)
	}

	// Not compressed
	return data, nil
}

func isSQLiteBusy(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "database is locked")
}

func (q *OutboundQueue) EnqueueBatch(msgs []asyncMsg) error {
	if len(msgs) == 0 {
		return nil
	}

	// Group messages by agent
	byAgent := make(map[string][]batchMessage)
	for _, m := range msgs {
		byAgent[m.AgentName] = append(byAgent[m.AgentName], batchMessage{
			Topic:   m.Topic,
			Payload: m.Payload,
			Qos:     m.Qos,
		})
	}

	tx, err := q.db.Begin()
	if err != nil {
		if isSQLiteBusy(err) {
			return ErrQueueBusy
		}
		return err
	}
	defer tx.Rollback()

	now := time.Now().UnixMilli()

	// Insert ONE row per agent containing all messages as a compressed blob
	for agentName, batch := range byAgent {
		// Serialize batch to JSON
		jsonData, err := json.Marshal(batch)
		if err != nil {
			return err
		}

		// Compress with zstd (10,000 similar JSON payloads compress extremely well)
		compressed := zstdEncoder.EncodeAll(jsonData, make([]byte, 0, len(jsonData)/4))

		if _, err := tx.Exec(`
			INSERT INTO outbound_queue (agent_name, topic, payload, qos, created_at, msg_count)
			VALUES (?, '', ?, 0, ?, ?)`,
			agentName, compressed, now, len(batch),
		); err != nil {
			if isSQLiteBusy(err) {
				return ErrQueueBusy
			}
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		if isSQLiteBusy(err) {
			return ErrQueueBusy
		}
		return err
	}

	return nil
}

func (q *OutboundQueue) TrimBacklog(agentName string, maxSizeMB int64) error {
	// Delete oldest 25% of agent's rows when over size limit
	// More aggressive than 10% to recover faster when significantly over limit
	_, err := q.db.Exec(`
		DELETE FROM outbound_queue
		WHERE agent_name = ? AND id IN (
			SELECT id FROM outbound_queue
			WHERE agent_name = ?
			ORDER BY id ASC
			LIMIT (SELECT MAX(COUNT(*) / 4, 1) FROM outbound_queue WHERE agent_name = ?)
		)`, agentName, agentName, agentName)
	return err
}

// GetQueueSizeBytes returns the total size of all payloads for a specific agent
func (q *OutboundQueue) GetQueueSizeBytes(agentName string) (int64, error) {
	row := q.db.QueryRow(`SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM outbound_queue WHERE agent_name = ?`, agentName)
	var size int64
	err := row.Scan(&size)
	return size, err
}

// GetTotalQueueSizeBytes returns the total size of all payloads across all agents
func (q *OutboundQueue) GetTotalQueueSizeBytes() (int64, error) {
	row := q.db.QueryRow(`SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM outbound_queue`)
	var size int64
	err := row.Scan(&size)
	return size, err
}

func (q *OutboundQueue) Peek(agentName string, afterID int64) (*OutboundBatch, error) {
	row := q.db.QueryRow(`
		SELECT id, payload, created_at
		FROM outbound_queue
		WHERE agent_name = ? AND id > ?
		ORDER BY id
		LIMIT 1`,
		agentName, afterID,
	)

	var id, createdAt int64
	var compressedPayload []byte
	if err := row.Scan(&id, &compressedPayload, &createdAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}

	// Decompress the batch blob
	jsonData, err := decompressPayload(compressedPayload)
	if err != nil {
		return nil, err
	}

	// Deserialize messages
	var messages []batchMessage
	if err := json.Unmarshal(jsonData, &messages); err != nil {
		return nil, err
	}

	return &OutboundBatch{
		ID:        id,
		Messages:  messages,
		CreatedAt: createdAt,
	}, nil
}

func (q *OutboundQueue) SweepOldData(agentName string, maxProcessID int64) error {
	_, err := q.db.Exec(`DELETE FROM outbound_queue WHERE agent_name = ? AND id <= ?`, agentName, maxProcessID)
	return err
}

func (q *OutboundQueue) Delete(id int64) error {
	_, err := q.db.Exec(`DELETE FROM outbound_queue WHERE id = ?`, id)
	return err
}

// IncrementalVacuum reclaims disk space from deleted rows
func (q *OutboundQueue) IncrementalVacuum() error {
	_, err := q.db.Exec(`PRAGMA incremental_vacuum(100);`) // Free up to 100 pages
	return err
}

func (q *OutboundQueue) Count(agentName string) (int64, error) {
	row := q.db.QueryRow(`
		SELECT COALESCE(SUM(msg_count), 0) FROM outbound_queue
		WHERE agent_name = ?`,
		agentName,
	)
	var count int64
	err := row.Scan(&count)
	return count, err
}
