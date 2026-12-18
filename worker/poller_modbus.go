package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"math"
	"sort"
	"strconv"
	"strings"
	"tag-publisher/shared"
	"time"

	"github.com/simonvetter/modbus"
)

type parsedModbusTag struct {
	tag      shared.PLCTag
	stateKey string
	regType  int    // 0=Coil, 1=DI, 3=IR, 4=HR
	regNum   uint16 // 0-based wire offset address
	regCount uint16 // number of registers required
	isString bool
	isHiLo   bool
	dataType string
}

type modbusBlock struct {
	regType   int
	startAddr uint16
	regCount  uint16
	tags      []*parsedModbusTag
}

func (g *Gateway) runModbusPoller(ctx context.Context, plc shared.PLC, tags []shared.PLCTag, rateMs int) {
	address := plc.Host
	if plc.Port > 0 {
		address = fmt.Sprintf("tcp://%s:%d", plc.Host, plc.Port)
	} else {
		address = fmt.Sprintf("tcp://%s:502", plc.Host) // Modbus default port
	}

	// =====================================================================
	// 1. PRE-CALCULATE BLOCKS (Runs once on startup to save CPU overhead)
	// =====================================================================
	var parsedTags []*parsedModbusTag

	for _, t := range tags {
		if !t.Enabled {
			continue
		}

		stateKey := formatStateKey(plc.Name, t.Address)

		regType, regNum, regCount, isString, isHiLo, err := parseModbusTagInfo(t)
		if err != nil {
			// Mark invalid addresses immediately so the user sees them as bad in the UI
			g.state.Update(stateKey, nil, "bad")
			continue
		}

		dataType := strings.ToUpper(t.DataType)
		if idx := strings.Index(strings.ToUpper(t.Address), "@"); idx != -1 {
			dataType = strings.ToUpper(t.Address[idx+1:])
		}

		parsedTags = append(parsedTags, &parsedModbusTag{
			tag:      t,
			regType:  regType,
			regNum:   regNum,
			regCount: regCount,
			isString: isString,
			isHiLo:   isHiLo,
			dataType: dataType,
		})
	}

	// Group tags by their respective Modbus functional tables
	byType := make(map[int][]*parsedModbusTag)
	for _, pt := range parsedTags {
		byType[pt.regType] = append(byType[pt.regType], pt)
	}

	// Greedy Bin-Packing: Group tags into continuous blocks
	var blocks []*modbusBlock
	for rType, tagList := range byType {
		// Sort ascending by starting memory address
		sort.Slice(tagList, func(i, j int) bool {
			return tagList[i].regNum < tagList[j].regNum
		})

		var currentBlock *modbusBlock
		maxSpan := uint16(125) // Standard Modbus packet limit for registers
		if rType == 0 || rType == 1 {
			maxSpan = 2000 // Coils and DI can pack up to 2000 bits per request
		}

		for _, pt := range tagList {
			if currentBlock == nil {
				currentBlock = &modbusBlock{
					regType:   rType,
					startAddr: pt.regNum,
					regCount:  pt.regCount,
					tags:      []*parsedModbusTag{pt},
				}
				blocks = append(blocks, currentBlock)
			} else {
				// Calculate where this specific tag ends in memory
				endReg := pt.regNum + pt.regCount
				currentEnd := currentBlock.startAddr + currentBlock.regCount

				if endReg > currentEnd {
					// Tag extends beyond the current block, calculate the new total span
					span := endReg - currentBlock.startAddr
					if span <= maxSpan {
						currentBlock.regCount = span
						currentBlock.tags = append(currentBlock.tags, pt)
					} else {
						// Span exceeded limit, close block and start a fresh one
						currentBlock = &modbusBlock{
							regType:   rType,
							startAddr: pt.regNum,
							regCount:  pt.regCount,
							tags:      []*parsedModbusTag{pt},
						}
						blocks = append(blocks, currentBlock)
					}
				} else {
					// Tag is completely engulfed inside the existing block span! Just attach it.
					currentBlock.tags = append(currentBlock.tags, pt)
				}
			}
		}
	}

	// If no valid blocks were created, exit the poller gracefully
	if len(blocks) == 0 {
		return
	}

	// =====================================================================
	// 2. CONNECTION LOOP
	// =====================================================================
	backoff := time.NewTimer(0)
	if !backoff.Stop() {
		<-backoff.C
	}
	defer backoff.Stop()

	for ctx.Err() == nil {
		client, err := modbus.NewClient(&modbus.ClientConfiguration{
			URL:     address,
			Timeout: 5 * time.Second,
		})

		if err != nil {
			log.Printf("[PLC %s] Modbus config error: %v", plc.Name, err)
			return
		}

		if err := client.Open(); err != nil {
			log.Printf("[PLC %s] Connect failed to %s: %v. Retrying in 5s...", plc.Name, address, err)
			for _, pt := range parsedTags {
				g.state.Update(pt.stateKey, nil, "bad")
			}
			backoff.Reset(5 * time.Second)
			select {
			case <-backoff.C:
				continue
			case <-ctx.Done():
				return
			}
		}

		log.Printf("[PLC %s] Connected Modbus TCP at %s (Optimized: %d tags grouped into %d requests)", plc.Name, address, len(parsedTags), len(blocks))

		// =====================================================================
		// 3. EXECUTION LOOP
		// =====================================================================
		func() {
			defer func() {
				client.Close()
				log.Printf("[PLC %s] Disconnected host=%s", plc.Name, address)
			}()

			ticker := time.NewTicker(time.Duration(rateMs) * time.Millisecond)
			defer ticker.Stop()

			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					// Execute Network Reads Block-by-Block
					for _, b := range blocks {
						switch b.regType {
						case 0: // Coils
							vals, err := client.ReadCoils(b.startAddr, b.regCount)
							if err != nil {
								for _, pt := range b.tags {
									g.state.Update(pt.stateKey, nil, "bad")
								}
								if isConnErr(err) {
									log.Printf("[PLC %s] Connection lost to %s, reconnecting...", plc.Name, address)
									return
								}
								continue
							}
							for _, pt := range b.tags {
								offset := pt.regNum - b.startAddr
								if int(offset) < len(vals) {
									g.state.Update(pt.stateKey, vals[offset], "good")
								} else {
									g.state.Update(pt.stateKey, nil, "bad")
								}
							}

						case 1: // Discrete Inputs
							vals, err := client.ReadDiscreteInputs(b.startAddr, b.regCount)
							if err != nil {
								for _, pt := range b.tags {
									g.state.Update(pt.stateKey, nil, "bad")
								}
								if isConnErr(err) {
									log.Printf("[PLC %s] Connection lost to %s, reconnecting...", plc.Name, address)
									return
								}
								continue
							}
							for _, pt := range b.tags {
								offset := pt.regNum - b.startAddr
								if int(offset) < len(vals) {
									g.state.Update(pt.stateKey, vals[offset], "good")
								} else {
									g.state.Update(pt.stateKey, nil, "bad")
								}
							}

						case 3, 4: // Input & Holding Registers
							var buf []byte
							var err error
							regTable := modbus.HOLDING_REGISTER
							if b.regType == 3 {
								regTable = modbus.INPUT_REGISTER
							}

							// Execute single contiguous register chunk request
							buf, err = client.ReadBytes(b.startAddr, b.regCount*2, regTable)
							if err != nil {
								for _, pt := range b.tags {
									g.state.Update(pt.stateKey, nil, "bad")
								}
								if isConnErr(err) {
									log.Printf("[PLC %s] Connection lost to %s, reconnecting...", plc.Name, address)
									return
								}
								continue
							}

							// Unpack response buffer and decode sub-slices for each tag
							for _, pt := range b.tags {
								offsetWords := pt.regNum - b.startAddr
								startByte := offsetWords * 2
								endByte := startByte + (pt.regCount * 2)

								if int(endByte) <= len(buf) {
									tagBytes := make([]byte, pt.regCount*2)
									copy(tagBytes, buf[startByte:endByte])

									if pt.isString {
										g.state.Update(pt.stateKey, decodeModbusString(tagBytes, pt.isHiLo), "good")
									} else {
										g.state.Update(pt.stateKey, decodeModbusBytes(tagBytes, pt.dataType), "good")
									}
								} else {
									g.state.Update(pt.stateKey, nil, "bad")
								}
							}
						}
					}
				}
			}
		}()
	}
}

// Internal Address Parsing Utility
func parseModbusTagInfo(tag shared.PLCTag) (regType int, regNum uint16, regCount uint16, isString bool, isHiLo bool, err error) {
	addrUpper := strings.ToUpper(strings.TrimSpace(tag.Address))
	dataType := strings.ToUpper(tag.DataType)

	if idx := strings.Index(addrUpper, "@"); idx != -1 {
		dataType = addrUpper[idx+1:]
		addrUpper = addrUpper[:idx]
	}

	isString = false
	stringLen := uint16(0)
	isHiLo = true

	if strings.Contains(addrUpper, ".") && (strings.HasSuffix(addrUpper, "H") || strings.HasSuffix(addrUpper, "L")) {
		if strings.HasSuffix(addrUpper, "L") {
			isHiLo = false
		}
		parts := strings.Split(addrUpper, ".")
		if len(parts) == 2 {
			addrBase := parts[0]
			suffix := parts[1]
			suffixLenStr := suffix[:len(suffix)-1]
			if length, err := strconv.ParseUint(suffixLenStr, 10, 16); err == nil {
				isString = true
				stringLen = uint16(length)
				addrUpper = addrBase
			}
		}
	}

	isPureNumeric := true
	for _, r := range addrUpper {
		if r < '0' || r > '9' {
			isPureNumeric = false
			break
		}
	}

	if isPureNumeric && (len(addrUpper) == 5 || len(addrUpper) == 6) {
		prefixChar := addrUpper[0]
		regStr := addrUpper[1:]
		parsedNum, err := strconv.ParseUint(regStr, 10, 16)
		if err != nil {
			return 0, 0, 0, false, false, err
		}
		regNum := uint16(parsedNum)
		if regNum > 0 {
			regNum--
		}

		switch prefixChar {
		case '0':
			return 0, regNum, 1, false, false, nil
		case '1':
			return 1, regNum, 1, false, false, nil
		case '3':
			count := getRegCount(dataType)
			if isString {
				count = (stringLen + 1) / 2
			}
			return 3, regNum, count, isString, isHiLo, nil
		case '4':
			count := getRegCount(dataType)
			if isString {
				count = (stringLen + 1) / 2
			}
			return 4, regNum, count, isString, isHiLo, nil
		default:
			return 0, 0, 0, false, false, fmt.Errorf("unknown register digit prefix '%c'", prefixChar)
		}
	}

	isHR := strings.HasPrefix(addrUpper, "HR")
	isIR := strings.HasPrefix(addrUpper, "IR")
	isC := strings.HasPrefix(addrUpper, "C")
	isDI := strings.HasPrefix(addrUpper, "DI")

	if isC || isDI {
		pfx := "C"
		t := 0
		if isDI {
			pfx = "DI"
			t = 1
		}
		regStr := strings.TrimPrefix(addrUpper, pfx)
		reg, err := strconv.ParseUint(regStr, 10, 16)
		if err != nil {
			return 0, 0, 0, false, false, err
		}
		return t, uint16(reg), 1, false, false, nil
	}

	if isHR || isIR {
		pfx := "HR"
		t := 4
		if isIR {
			pfx = "IR"
			t = 3
		}
		regStr := strings.TrimPrefix(addrUpper, pfx)
		reg, err := strconv.ParseUint(regStr, 10, 16)
		if err != nil {
			return 0, 0, 0, false, false, err
		}
		count := getRegCount(dataType)
		if isString {
			count = (stringLen + 1) / 2
		}
		return t, uint16(reg), count, isString, isHiLo, nil
	}

	return 0, 0, 0, false, false, fmt.Errorf("unknown prefix: %s", tag.Address)
}

func getRegCount(dataType string) uint16 {
	dt := strings.ToUpper(dataType)
	if dt == "REAL" || dt == "FLOAT" || dt == "DINT" || dt == "DWORD" || dt == "LONG" {
		return 2
	}
	return 1
}

func decodeModbusBytes(b []byte, dataType string) interface{} {
	switch strings.ToUpper(dataType) {
	case "INT", "SHORT", "WORD", "DEFAULT", "":
		return int16(binary.BigEndian.Uint16(b))
	case "UINT":
		return binary.BigEndian.Uint16(b)
	case "DINT", "LONG":
		return int32(binary.BigEndian.Uint32(b))
	case "DWORD":
		return binary.BigEndian.Uint32(b)
	case "REAL", "FLOAT":
		return math.Float32frombits(binary.BigEndian.Uint32(b))
	default:
		return int16(binary.BigEndian.Uint16(b))
	}
}

func decodeModbusString(b []byte, isHiLo bool) string {
	if !isHiLo { // If LoHi character order, swap adjacent pairs inside memory chunk
		for i := 0; i < len(b)-1; i += 2 {
			b[i], b[i+1] = b[i+1], b[i]
		}
	}
	return strings.TrimRight(string(b), "\x00 ")
}
