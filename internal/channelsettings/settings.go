package channelsettings

type Settings struct {
	ListenGroups      bool
	ReceiveCalls      bool
	RejectCalls       bool
	CallRejectMessage string
	SIPTrunk          bool
	Version           int64
}

func Defaults() Settings {
	return Settings{ListenGroups: true, ReceiveCalls: true}
}
