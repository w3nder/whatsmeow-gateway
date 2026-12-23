package groups_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"

	"github.com/w3nder/whatsmeow-gateway/internal/amqp"
	"github.com/w3nder/whatsmeow-gateway/internal/groups"
)

func rosterStub() (*stubClient, types.JID) {
	stub := newStub()
	own := types.NewJID("5511900000000", types.DefaultUserServer)
	stub.own = &own
	group := types.NewJID("120363000000000001", types.GroupServer)
	info := &types.GroupInfo{JID: group}
	info.Participants = []types.GroupParticipant{
		{JID: own, IsAdmin: true},
		{JID: types.NewJID("2002125877314", types.HiddenUserServer), IsSuperAdmin: true},
		{JID: types.NewJID("77", types.HiddenUserServer), LID: types.NewJID("77", types.HiddenUserServer), PhoneNumber: types.NewJID("5511988887777", types.DefaultUserServer)},
		{JID: types.NewJID("88", types.HiddenUserServer)},
	}
	stub.info[group.String()] = info
	return stub, group
}

func TestMembersListsEveryoneWithTheVisiblePhone(t *testing.T) {
	stub, group := rosterStub()

	members, err := groups.Members(context.Background(), stub, group, nil)
	if err != nil {
		t.Fatalf("Members: %v", err)
	}
	want := []groups.Member{
		{JID: "5511900000000@s.whatsapp.net", Phone: "5511900000000", Admin: true, Self: true},
		{JID: "2002125877314@lid", LID: "2002125877314@lid", Phone: "5511999887766", Admin: true},
		{JID: "77@lid", LID: "77@lid", Phone: "5511988887777"},
		{JID: "88@lid", LID: "88@lid"},
	}
	if !slices.Equal(members, want) {
		t.Fatalf("members %+v, want %+v", members, want)
	}
}

func TestMembersKeepsAPersonWhosePhoneLookupFails(t *testing.T) {
	stub, group := rosterStub()
	stub.lidErr = errors.New("store down")

	members, err := groups.Members(context.Background(), stub, group, nil)
	if err != nil || len(members) != 4 || members[1].Phone != "" {
		t.Fatalf("members %+v, err %v", members, err)
	}
}

func TestSetAdminPromotesAndDemotes(t *testing.T) {
	stub, group := rosterStub()
	member := types.NewJID("77", types.HiddenUserServer)

	for _, admin := range []bool{true, false} {
		if err := groups.SetAdmin(context.Background(), stub, group, member, admin); err != nil {
			t.Fatalf("SetAdmin(%v): %v", admin, err)
		}
	}
	if want := []whatsmeow.ParticipantChange{whatsmeow.ParticipantChangePromote, whatsmeow.ParticipantChangeDemote}; !slices.Equal(stub.changes, want) {
		t.Fatalf("changes %v, want %v", stub.changes, want)
	}
}

func TestSetAdminReportsWhyThePersonWasRefused(t *testing.T) {
	for code, want := range map[int]string{403: amqp.RpcCodeForbidden, 404: amqp.RpcCodeMemberGone, 406: amqp.RpcCodeBadGateway} {
		stub, group := rosterStub()
		stub.refused = map[string]bool{"77": true}
		stub.refusedCode = code

		err := groups.SetAdmin(context.Background(), stub, group, types.NewJID("77", types.HiddenUserServer), true)

		var rpcErr *amqp.RpcError
		if !errors.As(err, &rpcErr) || rpcErr.Code != want {
			t.Fatalf("code %d → %v, want %s", code, err, want)
		}
	}
}

func TestSetAdminNeverTouchesTheChannelItself(t *testing.T) {
	stub, group := rosterStub()

	err := groups.SetAdmin(context.Background(), stub, group, *stub.own, false)

	var rpcErr *amqp.RpcError
	if !errors.As(err, &rpcErr) || rpcErr.Code != amqp.RpcCodeInvalidRequest || len(stub.changes) != 0 {
		t.Fatalf("err %v, changes %v", err, stub.changes)
	}
}

func bigGroup(stub *stubClient, group types.JID, people int) {
	info := &types.GroupInfo{JID: group}
	for i := range people {
		info.Participants = append(info.Participants, types.GroupParticipant{JID: types.NewJID(fmt.Sprintf("9%06d", i), types.HiddenUserServer)})
	}
	stub.info[group.String()] = info
}

func TestMentionAllReachesEveryoneButTheChannel(t *testing.T) {
	stub, group := rosterStub()

	jids, err := groups.MentionAll(context.Background(), stub, group)

	if err != nil || !slices.Equal(jids, []string{"2002125877314@lid", "77@lid", "88@lid"}) {
		t.Fatalf("jids %v, err %v", jids, err)
	}
}

func TestMentionAllCoversAFullGroupAndRefusesALargerOne(t *testing.T) {
	stub, group := rosterStub()

	bigGroup(stub, group, groups.MaxMentionAll)
	if jids, err := groups.MentionAll(context.Background(), stub, group); err != nil || len(jids) != groups.MaxMentionAll {
		t.Fatalf("full group: %d jids, err %v", len(jids), err)
	}
	bigGroup(stub, group, groups.MaxMentionAll+1)
	if _, err := groups.MentionAll(context.Background(), stub, group); err == nil {
		t.Fatal("a group above the limit must be refused")
	}
}
