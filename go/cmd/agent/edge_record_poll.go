/*
 * Copyright 2026 Carver Automation Corporation.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package main

import (
	"context"
	"sync"
	"time"

	"github.com/carverauto/serviceradar/go/pkg/logger"
)

// edgeRecordRequestSpacing is the shortest time between a requested run and the
// next one, so a camera that reports many events a second costs the gateway at
// most one delivery stream a second.
const edgeRecordRequestSpacing = time.Second

// edgeRecordPoll is when a worker delivers: at every interval, and on request.
type edgeRecordPoll struct {
	interval time.Duration
	// requested yields when records should be delivered before the next poll;
	// nil when the worker only polls.
	requested <-chan struct{}
	spacing   time.Duration
}

func pollEdgeRecordSenders(ctx context.Context, senders []*edgeLaneSender, interval time.Duration, log logger.Logger) {
	var workers sync.WaitGroup
	if len(senders) > 0 && senders[0].coordinator != nil {
		workers.Add(1)
		go func() { defer workers.Done(); pollEdgeRecovery(ctx, senders[0].coordinator, log) }()
	}

	for _, sender := range senders {
		workers.Add(1)
		go func(s *edgeLaneSender) {
			defer workers.Done()
			pollEdgeRecordSender(ctx, s, edgeRecordPoll{
				interval:  interval,
				requested: s.store.DeliveryRequested(s.lane),
				spacing:   edgeRecordRequestSpacing,
			}, log)
		}(sender)
	}
	workers.Wait()
}

// pollEdgeRecordSender runs s until ctx ends. A request made during a run or
// during the spacing after one is kept, so its records go out with the next run.
// While runs keep delivering records without error, the next run starts at once,
// so a backlog drains at the gateway's pace instead of one window per tick. A
// failed or empty run is not repeated before the next poll or request.
func pollEdgeRecordSender(ctx context.Context, s edgeRecordRunner, poll edgeRecordPoll, log logger.Logger) {
	ticker := time.NewTicker(poll.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			deliverEdgeRecords(ctx, s, log)
		case <-poll.requested:
			deliverEdgeRecords(ctx, s, log)
			select {
			case <-ctx.Done():
				return
			case <-time.After(poll.spacing):
			}
		}
	}
}

// deliverEdgeRecords runs s again at once for as long as each run sends records
// and returns without error, which means the gateway accepted and acknowledged
// them and the lane may hold more.
func deliverEdgeRecords(ctx context.Context, s edgeRecordRunner, log logger.Logger) {
	for runEdgeRecordSenderOnce(ctx, s, log) {
		if ctx.Err() != nil {
			return
		}
	}
}
