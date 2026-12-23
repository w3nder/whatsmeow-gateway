package groups

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"

	"github.com/w3nder/whatsmeow-gateway/internal/amqp"
)

const MaxMentionAll = 1024

type Member struct {
	JID   string
	LID   string
	Phone string
	Admin bool
	Self  bool
}

func Members(ctx context.Context, c GroupClient, jid types.JID, log *slog.Logger) ([]Member, error) {
	info, err := c.GetGroupInfo(ctx, jid)
	if err != nil {
		return nil, Classify(err)
	}
	log = orDiscard(log)
	self := selfOf(c)
	out := make([]Member, 0, len(info.Participants))
	for _, p := range info.Participants {
		out = append(out, Member{
			JID:   p.JID.String(),
			LID:   lidOf(p),
			Phone: phoneOf(ctx, c, jid, p, log),
			Admin: p.IsAdmin || p.IsSuperAdmin,
			Self:  self.is(p),
		})
	}
	return out, nil
}

func lidOf(p types.GroupParticipant) string {
	if !p.LID.IsEmpty() {
		return p.LID.String()
	}
	if p.JID.Server == types.HiddenUserServer {
		return p.JID.String()
	}
	return ""
}

func phoneOf(ctx context.Context, c GroupClient, group types.JID, p types.GroupParticipant, log *slog.Logger) string {
	if p.PhoneNumber.User != "" {
		return p.PhoneNumber.User
	}
	if p.JID.Server == types.DefaultUserServer {
		return p.JID.User
	}
	lid := p.LID
	if lid.IsEmpty() {
		lid = p.JID
	}
	resolved, ok, err := c.PNForLID(ctx, lid)
	if err != nil {
		log.Warn("groups: resolve phone of a lid participant", "group_jid", group.String(), "lid", lid.String(), "error", err)
		return ""
	}
	if !ok {
		return ""
	}
	return resolved.User
}

func SetAdmin(ctx context.Context, c GroupClient, group, member types.JID, admin bool) error {
	if selfOf(c).is(types.GroupParticipant{JID: member}) {
		return amqp.RpcInvalidRequest("the channel cannot change its own admin role")
	}
	change := whatsmeow.ParticipantChangeDemote
	if admin {
		change = whatsmeow.ParticipantChangePromote
	}
	results, err := c.UpdateGroupParticipants(ctx, group, []types.JID{member}, change)
	if err != nil {
		return Classify(err)
	}
	for _, r := range results {
		if r.Error != 0 {
			return memberRefused(r.Error)
		}
	}
	return nil
}

func memberRefused(code int) error {
	switch code {
	case http.StatusUnauthorized, http.StatusForbidden:
		return amqp.RpcForbidden(fmt.Sprintf("the member was refused (%d)", code))
	case http.StatusNotFound, http.StatusGone:
		return amqp.RpcMemberGone(fmt.Sprintf("the member is not in the group (%d)", code))
	default:
		return amqp.RpcBadGateway(fmt.Sprintf("the member was refused (%d)", code))
	}
}

func MentionAll(ctx context.Context, c GroupClient, jid types.JID) ([]string, error) {
	info, err := c.GetGroupInfo(ctx, jid)
	if err != nil {
		return nil, Classify(err)
	}
	if len(info.Participants) > MaxMentionAll {
		return nil, fmt.Errorf("groups: mention all reaches %d people, the limit is %d", len(info.Participants), MaxMentionAll)
	}
	self := selfOf(c)
	out := make([]string, 0, len(info.Participants))
	for _, p := range info.Participants {
		if !self.is(p) {
			out = append(out, p.JID.String())
		}
	}
	return out, nil
}
