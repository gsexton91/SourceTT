package main

import (
	"hash/fnv"
	"strings"
	"sync"
)

const numShards = 64

type TagState struct {
	Value  interface{}
	Status string // "good", "bad", "unknown"
}

type stateShard struct {
	mu   sync.RWMutex
	data map[string]TagState
}

type StateManager struct {
	shards [numShards]*stateShard
}

func NewStateManager() *StateManager {
	sm := &StateManager{}
	for i := 0; i < numShards; i++ {
		sm.shards[i] = &stateShard{data: make(map[string]TagState)}
	}
	return sm
}

func getShardIndex(key string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(key))
	return h.Sum32() % numShards
}

func (s *StateManager) Update(stateKey string, val interface{}, status string) {
	shard := s.shards[getShardIndex(stateKey)]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	shard.data[stateKey] = TagState{Value: val, Status: status}
}

func (s *StateManager) Get(stateKey string) (interface{}, string) {
	shard := s.shards[getShardIndex(stateKey)]
	shard.mu.RLock()
	defer shard.mu.RUnlock()
	if state, ok := shard.data[stateKey]; ok {
		return state.Value, state.Status
	}
	return nil, "unknown"
}

func (s *StateManager) GetAllStatus() map[string]string {
	res := make(map[string]string)
	for i := 0; i < numShards; i++ {
		shard := s.shards[i]
		shard.mu.RLock()
		for k, v := range shard.data {
			res[k] = v.Status
		}
		shard.mu.RUnlock()
	}
	return res
}

func (s *StateManager) GetDiagnosticSubset(key string) map[string]string {
	if strings.TrimSpace(key) == "" {
		return s.GetAllStatus()
	}

	res := make(map[string]string)
	prefix := key + "::"

	for i := 0; i < numShards; i++ {
		shard := s.shards[i]
		shard.mu.RLock()
		for k, v := range shard.data {
			if strings.HasPrefix(k, prefix) {
				res[k] = v.Status
			}
		}
		shard.mu.RUnlock()
	}
	return res
}

func (s *StateManager) GetBadTagCount() int {
	count := 0
	for i := 0; i < numShards; i++ {
		shard := s.shards[i]
		shard.mu.RLock()
		for _, v := range shard.data {
			if v.Status == "bad" {
				count++
			}
		}
		shard.mu.RUnlock()
	}
	return count
}

// GetBadTagCountPerPLC returns a map of PLC name -> bad tag count
func (s *StateManager) GetBadTagCountPerPLC() map[string]int {
	counts := make(map[string]int)
	for i := 0; i < numShards; i++ {
		shard := s.shards[i]
		shard.mu.RLock()
		for k, v := range shard.data {
			if v.Status == "bad" {
				// Keys are formatted as "plcName::tagAddress"
				if idx := strings.Index(k, "::"); idx > 0 {
					plcName := k[:idx]
					counts[plcName]++
				}
			}
		}
		shard.mu.RUnlock()
	}
	return counts
}

func (s *StateManager) Prune(validKeys map[string]bool) {
	for i := 0; i < numShards; i++ {
		shard := s.shards[i]
		shard.mu.Lock()
		for key := range shard.data {
			if !validKeys[key] {
				delete(shard.data, key)
			}
		}
		shard.mu.Unlock()
	}
}
