package call_test

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/w3nder/whatsmeow-gateway/internal/amqp"
	"github.com/w3nder/whatsmeow-gateway/internal/call"
	"github.com/w3nder/whatsmeow-gateway/internal/channelsettings"
)

type fakeSIP struct {
	mu       sync.Mutex
	inbound  []string
	answered []string
	ringing  []string
	ended    []string
}

func (f *fakeSIP) Inbound(t *call.Tracked) {
	f.mu.Lock()
	f.inbound = append(f.inbound, t.CallID)
	f.mu.Unlock()
}

func (f *fakeSIP) Answered(t *call.Tracked) {
	f.mu.Lock()
	f.answered = append(f.answered, t.CallID)
	f.mu.Unlock()
}

func (f *fakeSIP) StateChanged(t *call.Tracked, phase call.Phase) {
	if phase != call.PhaseRinging {
		return
	}
	f.mu.Lock()
	f.ringing = append(f.ringing, t.CallID)
	f.mu.Unlock()
}

func (f *fakeSIP) Ended(t *call.Tracked, reason string) {
	f.mu.Lock()
	f.ended = append(f.ended, t.CallID+":"+reason)
	f.mu.Unlock()
}

func (f *fakeSIP) snapshot() (inbound, answered, ended []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.inbound...), append([]string(nil), f.answered...), append([]string(nil), f.ended...)
}

func sipSettings(channelID string, trunk bool) *channelsettings.Map {
	settings := channelsettings.NewMap()
	s := channelsettings.Defaults()
	s.SIPTrunk = trunk
	settings.Set(channelID, s)
	return settings
}

func TestSIPTrunkChannelHandsIncomingCallsToTheBridge(t *testing.T) {
	pub := &memPublisher{}
	m := newAutoRejectManager(t, pub, sipSettings("chan-a", true), time.Now)
	bridge := &fakeSIP{}
	m.UseSIP(bridge)
	caller := &fakeCaller{}
	m.Attach("chan-a", caller)
	lc := &fakeCall{id: "C1", peer: "5511888887777@s.whatsapp.net"}

	caller.fireIncoming(lc)

	if inbound, _, _ := bridge.snapshot(); !reflect.DeepEqual(inbound, []string{"C1"}) {
		t.Fatalf("bridge inbound = %v, want [C1]", inbound)
	}
	incoming := pub.typed(call.EventIncoming)
	if len(incoming) != 1 || incoming[0].Handler != call.HandlerSIP {
		t.Fatalf("incoming = %+v, want one event with handler sip", incoming)
	}
	if evts := pub.inboundEvents(); len(evts) != 1 || evts[0].Handler != call.HandlerSIP {
		t.Fatalf("inbound events = %+v, want handler sip", evts)
	}

	lc.fireReady()
	lc.fireEnd("hangup")
	if _, answered, ended := bridge.snapshot(); !reflect.DeepEqual(answered, []string{"C1"}) || !reflect.DeepEqual(ended, []string{"C1:hangup"}) {
		t.Fatalf("answered = %v ended = %v", answered, ended)
	}
}

func TestChannelWithoutSIPTrunkKeepsRingingTheOperator(t *testing.T) {
	pub := &memPublisher{}
	m := newAutoRejectManager(t, pub, sipSettings("chan-a", false), time.Now)
	bridge := &fakeSIP{}
	m.UseSIP(bridge)
	caller := &fakeCaller{}
	m.Attach("chan-a", caller)

	caller.fireIncoming(&fakeCall{id: "C1", peer: "5511888887777@s.whatsapp.net"})

	if inbound, _, _ := bridge.snapshot(); len(inbound) != 0 {
		t.Fatalf("bridge got %v, want nothing", inbound)
	}
	if incoming := pub.typed(call.EventIncoming); len(incoming) != 1 || incoming[0].Handler != "" {
		t.Fatalf("incoming = %+v, want one operator call", incoming)
	}
}

func TestReceiveCallsOffWinsOverTheSIPTrunk(t *testing.T) {
	pub := &memPublisher{}
	settings := channelsettings.NewMap()
	settings.Set("chan-a", channelsettings.Settings{ListenGroups: true, ReceiveCalls: false, RejectCalls: true, SIPTrunk: true})
	m := newAutoRejectManager(t, pub, settings, time.Now)
	bridge := &fakeSIP{}
	m.UseSIP(bridge)
	caller := &fakeCaller{}
	m.Attach("chan-a", caller)
	lc := &fakeCall{id: "C1", peer: "5511888887777@s.whatsapp.net"}

	caller.fireIncoming(lc)

	if inbound, _, _ := bridge.snapshot(); len(inbound) != 0 {
		t.Fatalf("bridge got %v, want nothing", inbound)
	}
	if got := lc.recordedActions(); !reflect.DeepEqual(got, []string{"reject"}) {
		t.Fatalf("actions = %v, want reject", got)
	}
}

func TestOperatorCannotAnswerASIPHandledCall(t *testing.T) {
	pub := &memPublisher{}
	m := newAutoRejectManager(t, pub, sipSettings("chan-a", true), time.Now)
	m.UseSIP(&fakeSIP{})
	caller := &fakeCaller{}
	m.Attach("chan-a", caller)
	lc := &fakeCall{id: "C1", peer: "5511888887777@s.whatsapp.net"}
	caller.fireIncoming(lc)

	for _, action := range []string{"answer", "reject"} {
		if err := m.Dispatch(context.Background(), caller, amqp.GatewayCallCommand{ChannelID: "chan-a", CallID: "C1", CommandID: action, Action: action}, noFetch); err != nil {
			t.Fatal(err)
		}
	}
	failed := pub.typed(call.EventCommandFailed)
	if len(failed) != 2 || failed[0].Error.Code != call.CodeSIPHandled || failed[1].Error.Code != call.CodeSIPHandled {
		t.Fatalf("failures = %+v, want two sip_handled", failed)
	}
	if err := m.Dispatch(context.Background(), caller, amqp.GatewayCallCommand{ChannelID: "chan-a", CallID: "C1", CommandID: "h", Action: "hangup"}, noFetch); err != nil {
		t.Fatal(err)
	}
	if got := lc.recordedActions(); !reflect.DeepEqual(got, []string{"hangup"}) {
		t.Fatalf("actions = %v, want only hangup", got)
	}
}

func TestDialSIPTracksAnOutboundSIPCall(t *testing.T) {
	pub := &memPublisher{}
	m := newAutoRejectManager(t, pub, sipSettings("chan-a", true), time.Now)
	bridge := &fakeSIP{}
	m.UseSIP(bridge)
	caller := &fakeCaller{}

	var bound *call.Tracked
	tracked, err := m.DialSIP(context.Background(), "chan-a", caller, "5511888887777", func(t *call.Tracked) { bound = t })
	if err != nil {
		t.Fatal(err)
	}
	if bound != tracked || tracked.Handler != call.HandlerSIP || tracked.Direction != call.DirectionOutbound {
		t.Fatalf("tracked = %+v, bound = %p", tracked, bound)
	}
	if ringing := pub.typed(call.EventRinging); len(ringing) != 1 || ringing[0].Handler != call.HandlerSIP {
		t.Fatalf("ringing = %+v", ringing)
	}
	if _, ok := m.Get("chan-a", tracked.CallID); !ok {
		t.Fatal("the dialed call must be tracked")
	}
}
