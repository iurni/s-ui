package tsubasa

import (
	stdlog "log"
	"strings"
	"time"

	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/third_party/tsubasa/crypto"
	"github.com/sagernet/sing-box/third_party/tsubasa/relay"
	E "github.com/sagernet/sing/common/exceptions"
)

const (
	defaultMTU                    = 1452
	defaultFECResidual            = 0.001
	mobileDefaultConnWindow       = 4 * 1024 * 1024
	mobileDefaultStreamWindow     = 2 * 1024 * 1024
	mobileDefaultStreamSendBuffer = 2 * 1024 * 1024
)

type logBridge struct {
	logger log.ContextLogger
}

func (b logBridge) Write(p []byte) (int, error) {
	msg := strings.TrimSpace(string(p))
	if msg != "" && b.logger != nil {
		b.logger.Debug(msg)
	}
	return len(p), nil
}

func newRelayLogger(logger log.ContextLogger) *stdlog.Logger {
	if logger == nil {
		return nil
	}
	return stdlog.New(logBridge{logger: logger}, "", 0)
}

func buildFECConfig(opts *option.TsubasaFECOptions) relay.FECConfig {
	enabled := true
	harq := true
	var cfg relay.FECConfig
	if opts != nil {
		if opts.Enabled != nil {
			enabled = *opts.Enabled
		}
		if opts.HARQ != nil {
			harq = *opts.HARQ
		}
		cfg.MaxGen = opts.MaxGen
		cfg.MinRedundancy = opts.MinRedundancy
		cfg.MaxRedundancy = opts.MaxRedundancy
		cfg.ResidualTarget = opts.ResidualTarget
	}
	cfg.Enabled = enabled
	if enabled {
		cfg.HARQ = harq
		if cfg.ResidualTarget == 0 {
			cfg.ResidualTarget = defaultFECResidual
		}
	}
	return cfg
}

type commonConfigParams struct {
	transport        string
	obfs             bool
	obfsPrefix       string
	lookTarget       string
	mtu              int
	window           string
	policy           string
	fec              *option.TsubasaFECOptions
	cc               bool
	maxRate          string
	noTailRepair     bool
	streamWindow     uint64
	connWindow       uint64
	streamSendBuffer int
	reorder          *bool
	reorderHold      time.Duration
	reorderDepth     int
	logger           log.ContextLogger
}

func applyDefaultWindows(connWindow, streamWindow uint64, streamSendBuffer int, isMobile bool) (uint64, uint64, int) {
	if !isMobile {
		return connWindow, streamWindow, streamSendBuffer
	}
	if connWindow == 0 {
		connWindow = mobileDefaultConnWindow
	}
	if streamWindow == 0 {
		streamWindow = mobileDefaultStreamWindow
		if streamWindow > connWindow {
			streamWindow = connWindow
		}
	}
	if streamSendBuffer == 0 {
		streamSendBuffer = mobileDefaultStreamSendBuffer
	}
	return connWindow, streamWindow, streamSendBuffer
}

func buildCommonRelayConfig(p commonConfigParams) (relay.Config, error) {
	transport := strings.ToLower(strings.TrimSpace(p.transport))
	if transport == "" {
		transport = "udp"
	}
	mtu := p.mtu
	if mtu < 0 {
		return relay.Config{}, E.New("mtu must not be negative")
	}
	if mtu == 0 {
		mtu = defaultMTU
	}
	winStr := strings.TrimSpace(p.window)
	if winStr == "" {
		winStr = "0-0"
	}
	win, err := relay.ParseWindowIPTotal(winStr)
	if err != nil {
		return relay.Config{}, E.Cause(err, "invalid window")
	}
	polStr := strings.ToLower(strings.TrimSpace(p.policy))
	if polStr == "" {
		polStr = "auto"
	}
	pol, err := relay.ParsePolicy(polStr)
	if err != nil {
		return relay.Config{}, E.Cause(err, "invalid policy")
	}
	maxRate, err := relay.ParseRate(p.maxRate)
	if err != nil {
		return relay.Config{}, E.Cause(err, "invalid max_rate")
	}
	reorder := true
	if p.reorder != nil {
		reorder = *p.reorder
	}
	if p.streamSendBuffer < 0 {
		return relay.Config{}, E.New("stream_send_buffer must not be negative")
	}
	connWindow, streamWindow, streamSendBuffer := applyDefaultWindows(
		p.connWindow,
		p.streamWindow,
		p.streamSendBuffer,
		C.IsAndroid || C.IsIos,
	)
	cfg := relay.Config{
		Win:              win,
		MaxWire:          mtu,
		Policy:           pol,
		FEC:              buildFECConfig(p.fec),
		CC:               p.cc,
		Measure:          p.cc,
		Obfs:             p.obfs,
		ObfsPrefix:       strings.ToLower(strings.TrimSpace(p.obfsPrefix)),
		LookTarget:       strings.TrimSpace(p.lookTarget),
		Transport:        transport,
		Reorder:          reorder,
		ReorderHold:      p.reorderHold,
		ReorderDepth:     p.reorderDepth,
		NoTailRepair:     p.noTailRepair,
		StreamWindow:     streamWindow,
		ConnWindow:       connWindow,
		StreamSendBuffer: streamSendBuffer,
		MaxRate:          maxRate,
		Logger:           newRelayLogger(p.logger),
	}
	return cfg, nil
}

func derivePSK(password string) ([]byte, error) {
	if password == "" {
		return nil, E.New("password is empty")
	}
	return crypto.DerivePSK(password), nil
}
