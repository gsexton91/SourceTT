package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"math"
	"regexp"
	"strconv"
	"strings"
	"tag-publisher/shared"
	"time"

	"github.com/robinson/gos7"
)

const (
	S7AreaPE  = 0x81 // Process inputs (I)
	S7AreaPA  = 0x82 // Process outputs (Q)
	S7AreaMK  = 0x83 // Flags / markers (M)
	S7AreaDB  = 0x84 // Data blocks (DB)
	S7WLBit   = 0x01
	S7WLByte  = 0x02
	S7WLWord  = 0x04
	S7WLDWord = 0x06
	S7WLReal  = 0x08
)

type parsedS7Tag struct {
	Tag      shared.PLCTag
	StateKey string // plcName::address for state updates
	Area     int    // gos7 area constant (S7AreaDB or S7AreaMK)
	DB       int    // data block number (0 for M-area)
	DataType string // normalised type string
	Offset   int    // byte offset within the area
	Bit      int    // bit number (0-7), only used for BOOL
	ByteSize int    // number of bytes to read for this type
	WordLen  int    // gos7 word-length constant for AGReadMulti
}

var s7DBRegex = regexp.MustCompile(`^DB(\d+),([A-Za-z]+)(\d+)(?:\.(\d+))?$`)

var s7MRegex = regexp.MustCompile(`^M([A-Za-z]?)(\d+)(?:\.(\d+))?$`)

var s7IORegex = regexp.MustCompile(`^([IQ])([BWDR]?)(\d+)(?:\.(\d+))?$`)

func parseS7Address(plcName string, t shared.PLCTag) (parsedS7Tag, error) {
	address := strings.ToUpper(strings.TrimSpace(t.Address))
	p := parsedS7Tag{
		Tag:      t,
		StateKey: formatStateKey(plcName, t.Address),
	}

	if matches := s7DBRegex.FindStringSubmatch(address); matches != nil {
		p.Area = S7AreaDB
		p.DB, _ = strconv.Atoi(matches[1])
		rawType := matches[2]
		p.Offset, _ = strconv.Atoi(matches[3])
		if matches[4] != "" {
			p.Bit, _ = strconv.Atoi(matches[4])
		}
		if rawType == "X" {
			rawType = "BOOL"
		}
		p.DataType = rawType
	} else if matches := s7MRegex.FindStringSubmatch(address); matches != nil {
		p.Area = S7AreaMK
		p.DB = 0
		prefix := matches[1]
		p.Offset, _ = strconv.Atoi(matches[2])
		if matches[3] != "" {
			p.Bit, _ = strconv.Atoi(matches[3])
		}
		switch prefix {
		case "B":
			p.DataType = "BYTE"
		case "W":
			p.DataType = "WORD"
		case "D":
			p.DataType = "DWORD"
		case "R", "F":
			p.DataType = "REAL"
		case "", "X":
			p.DataType = "BOOL"
		default:
			return p, fmt.Errorf("unknown M-memory prefix: %q", prefix)
		}
	} else if matches := s7IORegex.FindStringSubmatch(address); matches != nil {
		areaChar := matches[1]
		prefix := matches[2]
		p.Offset, _ = strconv.Atoi(matches[3])
		if matches[4] != "" {
			p.Bit, _ = strconv.Atoi(matches[4])
		}
		p.DB = 0

		if areaChar == "I" {
			p.Area = S7AreaPE
		} else {
			p.Area = S7AreaPA
		}

		switch prefix {
		case "B":
			p.DataType = "BYTE"
		case "W":
			p.DataType = "WORD"
		case "D":
			p.DataType = "DWORD"
		case "R":
			p.DataType = "REAL"
		case "":
			p.DataType = "BOOL"
		default:
			return p, fmt.Errorf("unknown I/Q prefix: %q", prefix)
		}
	} else {
		return p, fmt.Errorf("invalid S7 address format: %q", address)
	}

	switch p.DataType {
	case "BOOL", "BOOLEAN", "BYTE", "CHAR":
		p.ByteSize = 1
		if p.DataType == "BOOL" || p.DataType == "BOOLEAN" {
			p.WordLen = S7WLBit
		} else {
			p.WordLen = S7WLByte
		}
	case "INT", "SHORT", "WORD":
		p.ByteSize = 2
		p.WordLen = S7WLWord
	case "DINT", "LONG", "DWORD":
		p.ByteSize = 4
		p.WordLen = S7WLDWord
	case "REAL", "FLOAT":
		p.ByteSize = 4
		p.WordLen = S7WLReal
	case "STRING":
		p.ByteSize = 0 // variable — handled separately
		p.WordLen = S7WLByte
	default:
		return p, fmt.Errorf("unsupported S7 data type: %q", p.DataType)
	}

	return p, nil
}

type s7TagBatch struct {
	tags  []parsedS7Tag
	items []gos7.S7DataItem
}

const s7DefaultBatchSize = 20 // Default batch size, can be reduced if PDU errors occur
const s7MinBatchSize = 1      // Minimum batch size

func buildS7Batches(parsedList []parsedS7Tag, batchSize int) []s7TagBatch {
	var batchable []parsedS7Tag
	var stringTags []parsedS7Tag

	for _, t := range parsedList {
		if t.DataType == "STRING" {
			stringTags = append(stringTags, t)
		} else {
			batchable = append(batchable, t)
		}
	}

	var batches []s7TagBatch

	for i := 0; i < len(batchable); i += batchSize {
		end := i + batchSize
		if end > len(batchable) {
			end = len(batchable)
		}
		chunk := batchable[i:end]

		batch := s7TagBatch{
			tags:  chunk,
			items: make([]gos7.S7DataItem, len(chunk)),
		}

		for j, p := range chunk {

			start := p.Offset
			if p.WordLen == S7WLBit {
				start = p.Offset*8 + p.Bit
			}

			bufSize := p.ByteSize
			if p.WordLen == S7WLBit {
				bufSize = 2 // S7 bit reads return 2 bytes
			}

			batch.items[j] = gos7.S7DataItem{
				Area:     p.Area,
				WordLen:  p.WordLen,
				DBNumber: p.DB,
				Start:    start,
				Amount:   1,
				Data:     make([]byte, bufSize),
			}
		}

		batches = append(batches, batch)
	}

	for _, p := range stringTags {
		length := p.Tag.Length
		if length == 0 {
			length = 254
		}
		batches = append(batches, s7TagBatch{
			tags: []parsedS7Tag{p},
			items: []gos7.S7DataItem{{
				Area:     p.Area,
				WordLen:  S7WLByte,
				DBNumber: p.DB,
				Start:    p.Offset,
				Amount:   length,
				Data:     make([]byte, length),
			}},
		})
	}

	return batches
}

func (g *Gateway) runS7Poller(ctx context.Context, plc shared.PLC, tags []shared.PLCTag, rateMs int) {
	var parsedList []parsedS7Tag

	for _, t := range tags {
		p, err := parseS7Address(plc.Name, t)

		if err != nil {
			g.state.Update(formatStateKey(plc.Name, t.Address), nil, "bad")
			log.Printf("[PLC %s] Invalid S7 address %q: %v", plc.Name, t.Address, err)
			continue
		}
		parsedList = append(parsedList, p)
	}

	if len(parsedList) == 0 {
		return
	}

	batchSize := s7DefaultBatchSize

	backoff := time.NewTimer(0)
	if !backoff.Stop() {
		<-backoff.C
	}
	defer backoff.Stop()

	for ctx.Err() == nil {
		batches := buildS7Batches(parsedList, batchSize)
		log.Printf("[PLC %s] S7 poller ready: %d tags in %d PDU batches (size %d)", plc.Name, len(parsedList), len(batches), batchSize)

		connType := plc.ConnectionType
		if connType == 0 {
			connType = 3
		}

		address := plc.Host
		if plc.Port > 0 {
			address = fmt.Sprintf("%s:%d", plc.Host, plc.Port)
		}

		handler := gos7.NewTCPClientHandlerWithConnectType(address, plc.Rack, plc.Slot, connType)
		handler.IdleTimeout = 5 * time.Second

		if err := handler.Connect(); err != nil {
			log.Printf("[PLC %s] Connect failed host=%s: %v. Retrying in 5s...", plc.Name, address, err)
			for _, p := range parsedList {
				g.state.Update(p.StateKey, nil, "bad")
			}

			backoff.Reset(5 * time.Second)
			select {
			case <-backoff.C:
				continue
			case <-ctx.Done():
				return
			}
		}

		log.Printf("[PLC %s] Connected host=%s rack=%d slot=%d", plc.Name, address, plc.Rack, plc.Slot)
		client := gos7.NewClient(handler)

		func() {
			defer func() {
				handler.Close()
				log.Printf("[PLC %s] Disconnected host=%s", plc.Name, address)
			}()

			ticker := time.NewTicker(time.Duration(rateMs) * time.Millisecond)
			defer ticker.Stop()

			loggedErrors := make(map[string]string)
			lastBatchErr := ""

			for {
				select {
				case <-ctx.Done():
					return

				case <-ticker.C:
					reconnect := false

					for _, batch := range batches {
						for i := range batch.items {
							for j := range batch.items[i].Data {
								batch.items[i].Data[j] = 0
							}
						}

						if err := client.AGReadMulti(batch.items, len(batch.items)); err != nil {
							if isConnErr(err) {
								log.Printf("[PLC %s] Connection lost host=%s, reconnecting...", plc.Name, address)
								for _, p := range batch.tags {
									// Skip the map! Use the pre-aligned array index
									g.state.Update(p.StateKey, nil, "bad")
								}
								reconnect = true
								break
							}
							errStr := err.Error()
							if strings.Contains(errStr, "exceeds the PDU") && batchSize > s7MinBatchSize {
								newSize := batchSize / 2
								if newSize < s7MinBatchSize {
									newSize = s7MinBatchSize
								}
								log.Printf("[PLC %s] PDU size error, reducing batch size from %d to %d", plc.Name, batchSize, newSize)
								batchSize = newSize
								reconnect = true
								break
							}
							if errStr != lastBatchErr {
								log.Printf("[PLC %s] AGReadMulti error: %v", plc.Name, err)
								lastBatchErr = errStr
							}
							for _, p := range batch.tags {
								g.state.Update(p.StateKey, nil, "bad")
							}
							continue
						}
						lastBatchErr = ""

						for i, item := range batch.items {
							p := batch.tags[i]
							addr := p.Tag.Address

							if item.Error != "" {
								if loggedErrors[addr] != item.Error {
									log.Printf("[PLC %s] Tag %s item error: %s", plc.Name, addr, item.Error)
									loggedErrors[addr] = item.Error
								}
								g.state.Update(p.StateKey, nil, "bad")
								continue
							}

							val, err := decodeS7Item(item, p)
							if err != nil {
								errStr := err.Error()
								if loggedErrors[addr] != errStr {
									log.Printf("[PLC %s] Tag %s decode error: %v", plc.Name, addr, err)
									loggedErrors[addr] = errStr
								}
								g.state.Update(p.StateKey, nil, "bad")
								continue
							}
							delete(loggedErrors, addr)
							g.state.Update(p.StateKey, val, "good")
						}
					}

					if reconnect {
						return
					}
				}
			}
		}()
	}
}

func decodeS7Item(item gos7.S7DataItem, p parsedS7Tag) (interface{}, error) {
	buf := item.Data

	switch p.DataType {
	case "BOOL", "BOOLEAN":
		return (buf[0] & 0x01) != 0, nil

	case "BYTE", "CHAR":
		return uint8(buf[0]), nil

	case "INT", "SHORT":
		return int16(binary.BigEndian.Uint16(buf)), nil

	case "WORD":
		return binary.BigEndian.Uint16(buf), nil

	case "DINT", "LONG":
		return int32(binary.BigEndian.Uint32(buf)), nil

	case "DWORD":
		return binary.BigEndian.Uint32(buf), nil

	case "REAL", "FLOAT":
		return math.Float32frombits(binary.BigEndian.Uint32(buf)), nil

	case "STRING":
		return strings.TrimRight(string(buf), "\x00 "), nil

	default:
		return nil, fmt.Errorf("unsupported type: %s", p.DataType)
	}
}
