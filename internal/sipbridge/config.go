package sipbridge

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
)

type Config struct {
	Listen      string
	PublicHost  string
	PublicPort  int
	PBX         string
	TrunkSecret string
	RTPPortMin  int
	RTPPortMax  int
	STUNServer  string
}

func (c Config) validate() error {
	if c.Listen == "" {
		return errors.New("sipbridge: listen address is required")
	}
	if c.PublicHost == "" {
		return errors.New("sipbridge: public host is required")
	}
	if c.PublicPort <= 0 || c.PublicPort > 65535 {
		return fmt.Errorf("sipbridge: invalid public port %d", c.PublicPort)
	}
	if _, _, err := net.SplitHostPort(c.PBX); err != nil {
		return fmt.Errorf("sipbridge: PBX address must be host:port: %w", err)
	}
	if c.TrunkSecret == "" {
		return errors.New("sipbridge: trunk secret is required")
	}
	if c.RTPPortMin <= 0 || c.RTPPortMax > 65535 || c.RTPPortMin > c.RTPPortMax {
		return fmt.Errorf("sipbridge: invalid RTP port range %d-%d", c.RTPPortMin, c.RTPPortMax)
	}
	return nil
}

func (c Config) pbxHost() string {
	host, _, _ := net.SplitHostPort(c.PBX)
	return host
}

func (c Config) pbxPort() int {
	_, port, _ := net.SplitHostPort(c.PBX)
	n, _ := strconv.Atoi(port)
	return n
}

func ParsePortRange(s string) (int, int, error) {
	low, high, ok := strings.Cut(strings.TrimSpace(s), "-")
	if !ok {
		return 0, 0, fmt.Errorf("sipbridge: port range %q must be low-high", s)
	}
	from, err := strconv.Atoi(strings.TrimSpace(low))
	if err != nil {
		return 0, 0, fmt.Errorf("sipbridge: port range %q: %w", s, err)
	}
	to, err := strconv.Atoi(strings.TrimSpace(high))
	if err != nil {
		return 0, 0, fmt.Errorf("sipbridge: port range %q: %w", s, err)
	}
	return from, to, nil
}
