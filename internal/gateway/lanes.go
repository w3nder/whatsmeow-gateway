package gateway

import "sync"

type channelLane struct {
	jobs    []func()
	running bool
}

type channelLanes struct {
	mu    sync.Mutex
	lanes map[string]*channelLane
}

func newChannelLanes() *channelLanes {
	return &channelLanes{lanes: make(map[string]*channelLane)}
}

func (l *channelLanes) run(channelID string, job func()) {
	l.mu.Lock()
	lane, ok := l.lanes[channelID]
	if !ok {
		lane = &channelLane{}
		l.lanes[channelID] = lane
	}
	lane.jobs = append(lane.jobs, job)
	if lane.running {
		l.mu.Unlock()
		return
	}
	lane.running = true
	l.mu.Unlock()

	go l.drain(channelID, lane)
}

func (l *channelLanes) drain(channelID string, lane *channelLane) {
	for {
		l.mu.Lock()
		if len(lane.jobs) == 0 {
			delete(l.lanes, channelID)
			l.mu.Unlock()
			return
		}
		job := lane.jobs[0]
		lane.jobs = lane.jobs[1:]
		l.mu.Unlock()

		job()
	}
}
