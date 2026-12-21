package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const autoStartRPCTimeout = 20 * time.Second

// autoRunEnabled reports whether the saved FlClash Web UI settings ask for the
// proxy to start automatically. FlClash persists app settings in
// <dataDir>/shared_preferences.json under the "flutter.config" key as a JSON
// string. Auto Run is only honored after the user has accepted the in-app
// disclaimer, mirroring the behavior of the Flutter UI.
func autoRunEnabled(dataDir string) bool {
	raw, err := os.ReadFile(filepath.Join(dataDir, "shared_preferences.json"))
	if err != nil {
		return false
	}
	var prefs map[string]json.RawMessage
	if err := json.Unmarshal(raw, &prefs); err != nil {
		return false
	}
	configRaw, ok := prefs["flutter.config"]
	if !ok {
		return false
	}
	// Normally a JSON string, but tolerate an inline object as well.
	var configText string
	if err := json.Unmarshal(configRaw, &configText); err != nil {
		configText = string(configRaw)
	}
	var cfg struct {
		AppSettingProps struct {
			AutoRun                   bool `json:"autoRun"`
			AcceptedDisclaimerVersion int  `json:"acceptedDisclaimerVersion"`
		} `json:"appSettingProps"`
	}
	if err := json.Unmarshal([]byte(configText), &cfg); err != nil {
		return false
	}
	return cfg.AppSettingProps.AutoRun && cfg.AppSettingProps.AcceptedDisclaimerVersion > 0
}

// rpcCaptureSink is a ClientSink used by the server-side headless bootstrap.
// It receives JSON-RPC responses forwarded by the bridge so that each
// bootstrap call can wait for its own reply.
type rpcCaptureSink struct {
	mu     sync.Mutex
	ch     chan []byte
	closed bool
}

func newRPCCaptureSink() *rpcCaptureSink {
	return &rpcCaptureSink{ch: make(chan []byte, 16)}
}

func (s *rpcCaptureSink) SendText(payload []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	cp := append([]byte(nil), payload...)
	select {
	case s.ch <- cp:
	default:
	}
	return nil
}

func (s *rpcCaptureSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.ch)
	}
	return nil
}

type rpcResponse struct {
	ID     int64           `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int             `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	} `json:"error"`
}

func (b *ConcordBridge) callRPC(client *bridgeClient, sink *rpcCaptureSink, id int64, method string, params json.RawMessage) (json.RawMessage, error) {
	frame := buildJSONRPCRequest(id, method, params)
	if err := b.HandleClientFrame(client, frame); err != nil {
		return nil, err
	}
	deadline := time.After(autoStartRPCTimeout)
	for {
		select {
		case payload, ok := <-sink.ch:
			if !ok {
				return nil, errors.New("rpc sink closed")
			}
			var resp rpcResponse
			if err := json.Unmarshal(payload, &resp); err != nil {
				continue
			}
			if resp.ID != id {
				continue
			}
			if resp.Error != nil {
				return nil, fmt.Errorf("%s failed: code=%d message=%s", method, resp.Error.Code, resp.Error.Message)
			}
			return resp.Result, nil
		case <-deadline:
			return nil, fmt.Errorf("%s timed out after %s", method, autoStartRPCTimeout)
		}
	}
}

// AutoStartCore starts the Core engine without a browser attached. FlClash
// normally sends this JSON-RPC sequence from its Flutter UI once the page is
// loaded; in a headless deployment (e.g. a NAS container) nothing loads the
// page, so the Core would otherwise stay in the "created" state forever.
//
// The sequence reuses the merged runtime config (<dataDir>/config.yaml) that
// FlClash writes on every apply, so the headless start matches the last
// configuration the user applied in the UI.
func (b *ConcordBridge) AutoStartCore() error {
	configPath := filepath.Join(b.dataDir, "config.yaml")
	if info, err := os.Stat(configPath); err != nil || info.Size() == 0 {
		return fmt.Errorf("runtime config not found: %s", configPath)
	}

	sink := newRPCCaptureSink()
	client := b.RegisterClient(sink)
	defer b.UnregisterClient(client)

	var id int64
	nextID := func() int64 {
		id++
		return id
	}

	helloParams := json.RawMessage(`{"protocol":{"min":1,"max":1},"client":{"name":"flclash","version":"0.9.7"}}`)
	if _, err := b.callRPC(client, sink, nextID(), "core.hello", helloParams); err != nil {
		return err
	}
	if _, err := b.callRPC(client, sink, nextID(), "core.init", json.RawMessage(`{"home":"/data"}`)); err != nil {
		return err
	}

	applyParams, err := json.Marshal(map[string]any{
		"source": map[string]any{
			"compose": map[string]any{
				"compose": map[string]any{
					"source": map[string]any{"path": "/data/config.yaml"},
					"patch":  []any{},
				},
				"selection": map[string]any{},
				"options": map[string]any{
					"testUrl":          "https://www.gstatic.com/generate_204",
					"skipCertVerify":   false,
					"delayTestTimeout": 5000,
					"mitmCapture":      false,
				},
				"host":             map[string]any{},
				"tailscaleInbound": map[string]any{},
			},
		},
	})
	if err != nil {
		return err
	}
	if _, err := b.callRPC(client, sink, nextID(), "config.apply", applyParams); err != nil {
		return err
	}
	if _, err := b.callRPC(client, sink, nextID(), "engine.start", nil); err != nil {
		return err
	}
	return nil
}

// maybeAutoStart runs the headless bootstrap when Auto Run is enabled in the
// persisted UI settings. It runs in the background so an unreachable Core
// never delays HTTP startup.
func (s *WebServer) maybeAutoStart() {
	if !autoRunEnabled(s.dataDir) {
		return
	}
	go func() {
		if err := s.bridge.AutoStartCore(); err != nil {
			log.Printf("[FlClash-web] Headless auto-start skipped: %v", err)
			return
		}
		log.Printf("[FlClash-web] Headless auto-start succeeded (config=%s)", filepath.Join(s.dataDir, "config.yaml"))
	}()
}
