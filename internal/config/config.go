package config

import (
	"encoding/base64"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/w3nder/whatsmeow-gateway/internal/amqp"
	"github.com/w3nder/whatsmeow-gateway/internal/ownership"
	"github.com/w3nder/whatsmeow-gateway/internal/sipbridge"
)

const (
	defaultSIPRTPPorts = "33000-33999"
	liteSecretKeyBytes = 32
)

type Config struct {
	InstanceID           string
	AMQPURL              string
	SessionDSN           string
	RedisURL             string
	S3Bucket             string
	S3Region             string
	S3Endpoint           string
	S3AccessKeyID        string
	S3SecretAccessKey    string
	ShardCount           int
	SendPacePerSec       float64
	Prefetch             int
	GroupPrefetch        int
	ShardLockTTL         time.Duration
	SendTimeout          time.Duration
	ShutdownDrainTimeout time.Duration
	RpcDrainTimeout      time.Duration
	CallTmpDir           string
	CallRecord           bool
	CallAutoGain         bool
	CallMediaAddr        string
	CallMediaTokenSecret string
	CallMediaOrigins     []string
	SIP                  *sipbridge.Config
}

func Load() (Config, error) {
	c := Config{
		InstanceID:           os.Getenv("GATEWAY_INSTANCE_ID"),
		AMQPURL:              os.Getenv("AMQP_URL"),
		SessionDSN:           os.Getenv("SESSION_DATABASE_URL"),
		RedisURL:             os.Getenv("REDIS_URL"),
		S3Bucket:             os.Getenv("S3_BUCKET"),
		S3Region:             os.Getenv("S3_REGION"),
		S3Endpoint:           os.Getenv("S3_ENDPOINT"),
		S3AccessKeyID:        os.Getenv("S3_ACCESS_KEY_ID"),
		S3SecretAccessKey:    os.Getenv("S3_SECRET_ACCESS_KEY"),
		ShardCount:           ownership.DefaultShardCount,
		SendPacePerSec:       1,
		Prefetch:             32,
		GroupPrefetch:        amqp.DefaultGroupPrefetch,
		ShardLockTTL:         24 * time.Hour,
		SendTimeout:          30 * time.Second,
		ShutdownDrainTimeout: 20 * time.Second,
		RpcDrainTimeout:      30 * time.Second,
		CallTmpDir:           os.Getenv("GATEWAY_CALL_TMPDIR"),
		CallRecord:           os.Getenv("GATEWAY_CALL_RECORD") != "false",
		CallAutoGain:         autoGainEnabled(os.Getenv("SIPBRIDGE_AUTOGAIN")),
		CallMediaAddr:        os.Getenv("CALL_MEDIA_ADDR"),
		CallMediaTokenSecret: os.Getenv("CALL_MEDIA_TOKEN_SECRET"),
		CallMediaOrigins:     splitCSV(os.Getenv("CALL_MEDIA_ALLOWED_ORIGINS")),
	}
	if c.AMQPURL == "" || c.SessionDSN == "" || c.RedisURL == "" || c.InstanceID == "" {
		return Config{}, fmt.Errorf("missing required env (GATEWAY_INSTANCE_ID, AMQP_URL, SESSION_DATABASE_URL, REDIS_URL)")
	}
	if raw := os.Getenv("GROUP_PREFETCH"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			return Config{}, fmt.Errorf("GROUP_PREFETCH must be a positive integer, got %q", raw)
		}
		c.GroupPrefetch = n
	}
	if c.CallMediaAddr != "" && c.CallMediaTokenSecret == "" {
		return Config{}, fmt.Errorf("CALL_MEDIA_TOKEN_SECRET is required when CALL_MEDIA_ADDR is set")
	}
	sip, err := loadSIP()
	if err != nil {
		return Config{}, err
	}
	c.SIP = sip
	return c, nil
}

func loadSIP() (*sipbridge.Config, error) {
	pbx := os.Getenv("SIP_BRIDGE_PBX")
	if pbx == "" {
		return nil, nil
	}
	key, err := base64.StdEncoding.DecodeString(os.Getenv("LITE_SIP_SECRET_KEY"))
	if err != nil || len(key) != liteSecretKeyBytes {
		return nil, fmt.Errorf("LITE_SIP_SECRET_KEY must be base64 of %d bytes when SIP_BRIDGE_PBX is set", liteSecretKeyBytes)
	}
	cfg := sipbridge.Config{PBX: pbx, SecretKey: key}
	if cfg.RTPPortMin, cfg.RTPPortMax, err = sipbridge.ParsePortRange(envOr("SIP_BRIDGE_RTP_PORTS", defaultSIPRTPPorts)); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func splitCSV(v string) []string {
	if v == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(v, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// autoGainEnabled: ligado por padrão; "0", "false" e "off" desligam.
func autoGainEnabled(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "0", "false", "off":
		return false
	}
	return true
}
