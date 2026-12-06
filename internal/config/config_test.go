package config_test

import (
	"testing"

	"github.com/w3nder/whatsmeow-gateway/internal/amqp"
	"github.com/w3nder/whatsmeow-gateway/internal/config"
)

func requiredEnv(t *testing.T) {
	t.Helper()
	t.Setenv("GATEWAY_INSTANCE_ID", "gw-1")
	t.Setenv("AMQP_URL", "amqp://localhost")
	t.Setenv("SESSION_DATABASE_URL", "postgres://localhost/db")
	t.Setenv("REDIS_URL", "redis://localhost")
}

func TestGroupPrefetchDefaultsAndReadsTheEnvironment(t *testing.T) {
	requiredEnv(t)
	cfg, err := config.Load()
	if err != nil || cfg.GroupPrefetch != amqp.DefaultGroupPrefetch {
		t.Fatalf("default group prefetch %d (%v)", cfg.GroupPrefetch, err)
	}
	t.Setenv("GROUP_PREFETCH", "128")
	if cfg, err := config.Load(); err != nil || cfg.GroupPrefetch != 128 {
		t.Fatalf("GROUP_PREFETCH=128 → %d (%v)", cfg.GroupPrefetch, err)
	}
	t.Setenv("GROUP_PREFETCH", "zero")
	if _, err := config.Load(); err == nil {
		t.Fatal("a non numeric GROUP_PREFETCH must be refused")
	}
}

func TestSIPBridgeIsOffWithoutAPBX(t *testing.T) {
	requiredEnv(t)
	c, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.SIP != nil {
		t.Fatalf("SIP = %+v, want nil", c.SIP)
	}
}

func TestSIPBridgeReadsTheEnvironmentWithDefaults(t *testing.T) {
	requiredEnv(t)
	t.Setenv("SIP_BRIDGE_PBX", "sip.ligue.dev:5060")
	t.Setenv("SIP_BRIDGE_PUBLIC_HOST", "200.152.5.61")
	t.Setenv("SIP_BRIDGE_TRUNK_SECRET", "s")
	c, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.SIP == nil || c.SIP.Listen != "0.0.0.0:5070" || c.SIP.PublicPort != 5070 || c.SIP.RTPPortMin != 33000 || c.SIP.RTPPortMax != 33999 {
		t.Fatalf("SIP = %+v", c.SIP)
	}
}

func TestSIPBridgeRequiresTheSecret(t *testing.T) {
	requiredEnv(t)
	t.Setenv("SIP_BRIDGE_PBX", "sip.ligue.dev:5060")
	t.Setenv("SIP_BRIDGE_PUBLIC_HOST", "200.152.5.61")
	if _, err := config.Load(); err == nil {
		t.Fatal("want an error without SIP_BRIDGE_TRUNK_SECRET")
	}
}
