package gateway

import (
	"sync"
	"testing"
)

func TestChannelLanesRunJobsOfAChannelInOrder(t *testing.T) {
	lanes := newChannelLanes()
	var mu sync.Mutex
	var done sync.WaitGroup
	got := map[string][]int{}

	for i := range 200 {
		for _, channelID := range []string{"chan-a", "chan-b"} {
			done.Add(1)
			lanes.run(channelID, func() {
				defer done.Done()
				mu.Lock()
				got[channelID] = append(got[channelID], i)
				mu.Unlock()
			})
		}
	}
	done.Wait()

	for channelID, order := range got {
		for i, n := range order {
			if n != i {
				t.Fatalf("%s ran out of order: %v", channelID, order)
			}
		}
		if len(order) != 200 {
			t.Fatalf("%s ran %d jobs, want 200", channelID, len(order))
		}
	}
}

func TestChannelLanesForgetAnIdleChannel(t *testing.T) {
	lanes := newChannelLanes()
	var done sync.WaitGroup
	done.Add(1)
	lanes.run("chan-a", done.Done)
	done.Wait()

	for {
		lanes.mu.Lock()
		idle := len(lanes.lanes) == 0
		lanes.mu.Unlock()
		if idle {
			return
		}
	}
}
