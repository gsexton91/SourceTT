package main

import (
	"context"
	"log"
	"tag-publisher/shared"
	"time"

	"github.com/danomagnum/gologix"
)

func (g *Gateway) runABPoller(ctx context.Context, plc shared.PLC, tags []shared.PLCTag, rateMs int) {
	chunkSize := 20
	if plc.UseLargeForwardOpen {
		chunkSize = 100
	}

	type parsedABTag struct {
		Tag      shared.PLCTag
		StateKey string
	}

	type abChunk struct {
		tagList    []parsedABTag
		tagMap     map[string]interface{}
		singleMaps map[string]map[string]interface{}
	}

	chunks := make([]abChunk, 0, (len(tags)+chunkSize-1)/chunkSize)
	fallbackKeys := make([]string, 0, len(tags))

	for i := 0; i < len(tags); i += chunkSize {
		end := i + chunkSize
		if end > len(tags) {
			end = len(tags)
		}

		cTags := tags[i:end]
		cMap := make(map[string]interface{}, len(cTags))
		singles := make(map[string]map[string]interface{}, len(cTags))
		chunkTagList := make([]parsedABTag, len(cTags))

		for j, t := range cTags {
			stateKey := formatStateKey(plc.Name, t.Address)
			chunkTagList[j] = parsedABTag{
				Tag:      t,
				StateKey: stateKey,
			}
			cMap[t.Address] = nil
			singles[t.Address] = map[string]interface{}{t.Address: nil}
			fallbackKeys = append(fallbackKeys, stateKey)
		}

		chunks = append(chunks, abChunk{
			tagList:    chunkTagList,
			tagMap:     cMap,
			singleMaps: singles,
		})
	}

	log.Printf("[PLC %s] AB poller ready: %d tags in %d chunks", plc.Name, len(tags), len(chunks))

	backoff := time.NewTimer(0)
	if !backoff.Stop() {
		<-backoff.C
	}
	defer backoff.Stop()

	for ctx.Err() == nil {

		client := gologix.NewClient(plc.Host)

		if plc.UseLargeForwardOpen {
			client.ConnectionSize = 4000
		} else {
			client.ConnectionSize = 508
		}
		client.SocketTimeout = 5 * time.Second

		path, err := gologix.ParsePath(plc.Path)
		if err != nil {
			log.Printf("[PLC %s] Path Error: %v", plc.Name, err)
			return
		}
		client.Controller.Path = path

		if err := client.Connect(); err != nil {
			log.Printf("[PLC %s] Connect failed host=%s: %v. Retrying in 5s...", plc.Name, plc.Host, err)
			for _, key := range fallbackKeys {
				g.state.Update(key, nil, "bad")
			}

			backoff.Reset(5 * time.Second)
			select {
			case <-backoff.C:
				continue
			case <-ctx.Done():
				return
			}
		}

		log.Printf("[PLC %s] Connected host=%s path=%s", plc.Name, plc.Host, plc.Path)

		func() {
			defer func() {
				if r := recover(); r != nil {
					log.Printf("[PLC %s] Panic recovered: %v", plc.Name, r)
				}
				client.Disconnect()
				log.Printf("[PLC %s] Disconnected host=%s", plc.Name, plc.Host)
			}()

			ticker := time.NewTicker(time.Duration(rateMs) * time.Millisecond)
			defer ticker.Stop()

			for {
				select {
				case <-ctx.Done():
					return

				case <-ticker.C:
					for _, chunk := range chunks {
						for k := range chunk.tagMap {
							chunk.tagMap[k] = nil
						}

						if err := client.ReadMap(chunk.tagMap); err != nil {
							if isConnErr(err) {
								log.Printf("[PLC %s] Connection lost host=%s, reconnecting...", plc.Name, plc.Host)
								return
							}

							for _, t := range chunk.tagList {
								singleMap := chunk.singleMaps[t.Tag.Address]
								singleMap[t.Tag.Address] = nil

								if singleErr := client.ReadMap(singleMap); singleErr != nil {
									if isConnErr(singleErr) {
										log.Printf("[PLC %s] Connection lost host=%s, reconnecting...", plc.Name, plc.Host)
										return
									}
									oldVal, _ := g.state.Get(t.StateKey)
									g.state.Update(t.StateKey, oldVal, "bad")
								} else {
									g.state.Update(t.StateKey, singleMap[t.Tag.Address], "good")
								}
							}
						} else {
							for _, t := range chunk.tagList {
								g.state.Update(t.StateKey, chunk.tagMap[t.Tag.Address], "good")
							}
						}
					}
				}
			}
		}()
	}
}
