package session

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"

	voip "github.com/w3nder/whatsmeow-voip"
	"github.com/w3nder/whatsmeow-voip/engine"
	"github.com/w3nder/whatsmeow-voip/signaling"

	"github.com/w3nder/whatsmeow-gateway/internal/call"
)

func newTestCaller(t *testing.T) *callerAdapter {
	t.Helper()
	caller, err := newCallerAdapter(whatsmeow.NewClient(&store.Device{}, nil))
	if err != nil {
		t.Fatalf("newCallerAdapter: %v", err)
	}
	return caller
}

func TestPhaseFromLibrary(t *testing.T) {
	cases := map[signaling.CallPhase]call.Phase{
		signaling.CallPhaseIdle:        call.PhaseIdle,
		signaling.CallPhaseCalling:     call.PhaseCalling,
		signaling.CallPhaseRinging:     call.PhaseRinging,
		signaling.CallPhaseWaitingRoom: call.PhaseWaitingRoom,
		signaling.CallPhaseConnecting:  call.PhaseConnecting,
		signaling.CallPhaseActive:      call.PhaseActive,
		signaling.CallPhaseEnded:       call.PhaseEnded,
	}
	for lib, want := range cases {
		if got := phaseFrom(lib); got != want {
			t.Errorf("phaseFrom(%v) = %v, want %v", lib, got, want)
		}
	}
}

func TestVideoStateFromLibrary(t *testing.T) {
	orientation := uint8(2)
	got := videoStateFrom(engine.PeerVideoStateChangedEvent{State: signaling.VideoEnabled, Orientation: &orientation})
	if !got.Active || got.Upgrade || got.Orientation != 2 || got.Raw != int(signaling.VideoEnabled) {
		t.Errorf("videoStateFrom = %+v", got)
	}
}

func TestReactionFromLibraryFlattensJIDs(t *testing.T) {
	sender := types.NewJID("5511888888888", types.DefaultUserServer)
	emoji := "👍"
	pid := uint32(4)
	got := reactionFrom(engine.ReactionEvent{Participant: sender, Emoji: &emoji, PID: &pid, Removed: true})
	if got.Emoji != emoji || got.Sender != sender.String() || got.ParticipantID != "4" || !got.Removed {
		t.Errorf("reactionFrom = %+v, want the flattened reaction", got)
	}
}

func TestGroupStateFromLibraryFlattensParticipants(t *testing.T) {
	jid := types.NewJID("5511888888888", types.DefaultUserServer)
	pn := types.NewJID("5511777777777", types.DefaultUserServer)
	state := "connected"
	got := groupStateFrom(&signaling.GroupCallUpdate{
		TransactionID: 7,
		Participants:  []signaling.GroupCallParticipant{{JID: jid, PN: &pn, State: &state}},
	}, nil)
	if got.TransactionID != 7 || len(got.Participants) != 1 {
		t.Fatalf("groupStateFrom = %+v", got)
	}
	p := got.Participants[0]
	if p.JID != jid.String() || p.PN != pn.String() || p.State != "connected" || p.HandRaised {
		t.Errorf("participant = %+v, want the flattened participant", p)
	}
}

func TestWaitingRoomFromLibrary(t *testing.T) {
	jid := types.NewJID("5511888888888", types.DefaultUserServer)
	tx := uint32(3)
	got := waitingRoomFrom(&signaling.WaitingRoom{
		Enabled:       true,
		IsAdmin:       true,
		TransactionID: &tx,
		Users:         []signaling.WaitingRoomUser{{JID: jid, State: "pending"}},
	}, true)
	if !got.Enabled || !got.IsAdmin || !got.InWaitingRoom || got.TransactionID != 3 {
		t.Errorf("waitingRoomFrom = %+v, want the admin-enabled room", got)
	}
	if len(got.Users) != 1 || got.Users[0].JID != jid.String() || got.Users[0].State != "pending" {
		t.Errorf("users = %+v, want the pending user", got.Users)
	}
}

func TestJIDStringKeepsEmptyEmpty(t *testing.T) {
	if got := jidString(types.EmptyJID); got != "" {
		t.Errorf("jidString(empty) = %q, want an empty string", got)
	}
	jid := types.NewJID("5511888888888", types.DefaultUserServer)
	if got := jidString(jid); got != jid.String() {
		t.Errorf("jidString = %q, want %q", got, jid.String())
	}
	if got := optJIDString(nil); got != "" {
		t.Errorf("optJIDString(nil) = %q", got)
	}
}

func TestCallerRejectsInvalidTargetsBeforeSignaling(t *testing.T) {
	caller := newTestCaller(t)
	ctx := context.Background()
	if _, err := caller.Call(ctx, "not a number", false); !errors.Is(err, voip.ErrInvalidTarget) {
		t.Fatalf("direct call: %v", err)
	}
	if _, err := caller.GroupCall(ctx, []string{"+12", "bad!"}, call.GroupOptions{}); !errors.Is(err, voip.ErrInvalidTarget) {
		t.Fatalf("group call: %v", err)
	}
	if _, err := caller.GroupCallByID(ctx, "123@s.whatsapp.net", call.GroupOptions{}); !errors.Is(err, voip.ErrInvalidTarget) {
		t.Fatalf("group by id: %v", err)
	}
}

func TestIncomingOfferLifecycle(t *testing.T) {
	caller := newTestCaller(t)
	creator := types.NewJID("5511999999999", types.DefaultUserServer)
	from := creator
	from.Device = 3
	var got call.LiveCall
	caller.OnIncomingCall(func(lc call.LiveCall) { got = lc })
	caller.handleEvent(&signaling.IncomingCall{
		From:   from,
		Action: signaling.OfferAction{CallRef: signaling.CallRef{CallID: "CALL1", CallCreator: creator}, IsVideo: true},
	})
	if got == nil {
		t.Fatal("incoming offer must reach the gateway")
	}
	if got.ID() != "CALL1" || got.Peer() != creator.String() || !got.IsVideo() || got.IsGroup() {
		t.Fatalf("unexpected call view: %s %s %v %v", got.ID(), got.Peer(), got.IsVideo(), got.IsGroup())
	}
	if err := got.StartVideo(); !errors.Is(err, errCallNoMedia) {
		t.Fatalf("control before answer: %v", err)
	}
	var phases []call.Phase
	var reason string
	got.OnStateChange(func(p call.Phase) { phases = append(phases, p) })
	got.OnEnd(func(r string) { reason = r })
	reasonText := "timeout"
	caller.handleEvent(&signaling.IncomingCall{
		From:   from,
		Action: signaling.TerminateAction{CallRef: signaling.CallRef{CallID: "CALL1", CallCreator: creator}, Reason: &reasonText},
	})
	if reason != "timeout" || len(phases) != 1 || phases[0] != call.PhaseEnded {
		t.Fatalf("end: reason %q phases %v", reason, phases)
	}
	if err := got.Answer(); !errors.Is(err, errCallFinished) {
		t.Fatalf("answer after end: %v", err)
	}
	if caller.lookup("CALL1") != nil {
		t.Fatal("ended calls are untracked")
	}
}

func TestVideoTimestampsFollowDuration(t *testing.T) {
	if got := rtpTicks(time.Second / 30); got != 3000 {
		t.Fatalf("30fps ticks: %d", got)
	}
	if got := rtpTicks(0); got != callVideoStride {
		t.Fatalf("default ticks: %d", got)
	}
}

type endlessSilence struct{}

func (endlessSilence) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func (endlessSilence) Close() error { return nil }

func TestPlayHandsAudioToTheCallInRealTime(t *testing.T) {
	c := newLiveCallAdapter(&callerAdapter{}, false, false)
	defer c.release()
	if err := c.Play(endlessSilence{}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*audioFrameInterval)
	defer cancel()
	frames := 0
	for {
		if _, err := c.audio.Frames().Recv(ctx); err != nil {
			break
		}
		frames++
	}
	if frames < 8 || frames > 10 {
		t.Fatalf("%d frames in %v, want one per %v", frames, 10*audioFrameInterval, audioFrameInterval)
	}
}
