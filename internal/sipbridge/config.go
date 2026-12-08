package sipbridge

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	secretKeyBytes        = 32
	defaultRegisterExpiry = 300 * time.Second
	defaultKeepalive      = 30 * time.Second
)

type Config struct {
	PBX            string
	SecretKey      []byte
	RTPPortMin     int
	RTPPortMax     int
	TLS            *tls.Config
	RegisterExpiry time.Duration
	Keepalive      time.Duration
}

func (c Config) validate() error {
	host, port, err := net.SplitHostPort(c.PBX)
	if err != nil || host == "" {
		return fmt.Errorf("sipbridge: PBX address must be host:port: %q", c.PBX)
	}
	if _, err := strconv.Atoi(port); err != nil {
		return fmt.Errorf("sipbridge: PBX port %q: %w", port, err)
	}
	if len(c.SecretKey) != secretKeyBytes {
		return fmt.Errorf("sipbridge: the secret key must have %d bytes, got %d", secretKeyBytes, len(c.SecretKey))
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

func (c Config) keepalive() time.Duration {
	if c.Keepalive > 0 {
		return c.Keepalive
	}
	return defaultKeepalive
}

func (c Config) registerExpiry() time.Duration {
	if c.RegisterExpiry > 0 {
		return c.RegisterExpiry
	}
	return defaultRegisterExpiry
}

func (c Config) tlsConfig() *tls.Config {
	conf := &tls.Config{MinVersion: tls.VersionTLS12}
	if c.TLS != nil {
		conf = c.TLS.Clone()
	}
	if conf.ServerName == "" {
		conf.ServerName = c.pbxHost()
	}
	return conf
}

var errPortRange = errors.New("sipbridge: port range must be low-high")

func ParsePortRange(s string) (int, int, error) {
	low, high, ok := strings.Cut(strings.TrimSpace(s), "-")
	if !ok {
		return 0, 0, fmt.Errorf("%w: %q", errPortRange, s)
	}
	from, err := strconv.Atoi(strings.TrimSpace(low))
	if err != nil {
		return 0, 0, fmt.Errorf("%w: %q", errPortRange, s)
	}
	to, err := strconv.Atoi(strings.TrimSpace(high))
	if err != nil {
		return 0, 0, fmt.Errorf("%w: %q", errPortRange, s)
	}
	return from, to, nil
}
