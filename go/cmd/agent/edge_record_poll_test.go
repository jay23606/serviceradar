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
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	edgesender "github.com/carverauto/serviceradar/go/pkg/edge/sender"
	"github.com/carverauto/serviceradar/go/pkg/logger"
)

// timedRunner records when each delivery run started, on the bubble's clock.
// The first delivering runs each send one record; later runs find the lane empty.
type timedRunner struct {
	start      time.Time
	runs       []time.Duration
	delivering int
	onRun      func()
}

func (r *timedRunner) RunOnce(context.Context) (edgesender.Result, error) {
	r.runs = append(r.runs, time.Since(r.start))
	if r.onRun != nil {
		r.onRun()
	}
	if len(r.runs) <= r.delivering {
		return edgesender.Result{Sent: []uint64{uint64(len(r.runs))}}, nil
	}
	return edgesender.Result{}, edgesender.ErrNoUnresolvedRecords
}

func TestDeliveryContinuesAtOnceWhileItMakesProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A backlog of three windows: the three runs that send drain it, so the
		// next run starts at once. The fourth finds the lane empty and the worker
		// waits for the next tick.
		runner := &timedRunner{start: time.Now(), delivering: 3}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			pollEdgeRecordSender(ctx, runner, edgeRecordPoll{interval: 30 * time.Second}, logger.NewTestLogger())
		}()

		time.Sleep(61 * time.Second)
		synctest.Wait()
		cancel()
		<-done

		require.Equal(t, []time.Duration{30 * time.Second, 30 * time.Second, 30 * time.Second, 30 * time.Second, 60 * time.Second},
			runner.runs, "runs that deliver records repeat at once; an empty run waits for the next tick")
	})
}

func TestRequestedDeliveryDoesNotWaitForThePollAndIsSpaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		requested := make(chan struct{}, 1)
		runner := &timedRunner{start: time.Now()}
		// A record stored while a run is under way asks again; that request must
		// survive the run and the spacing after it.
		runner.onRun = func() {
			if len(runner.runs) == 1 {
				requested <- struct{}{}
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			pollEdgeRecordSender(ctx, runner, edgeRecordPoll{
				interval: 30 * time.Second, requested: requested, spacing: time.Second,
			}, logger.NewTestLogger())
		}()

		time.Sleep(5 * time.Second)
		requested <- struct{}{}
		time.Sleep(26 * time.Second)
		synctest.Wait()
		cancel()
		<-done

		require.Equal(t, []time.Duration{5 * time.Second, 6 * time.Second, 30 * time.Second}, runner.runs,
			"a request runs at once, the next one a second later, and the poll keeps its interval")
	})
}
