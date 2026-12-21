package server

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTestPrefs(t *testing.T, dataDir string, flutterConfig string) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"flutter.config": flutterConfig})
	if err != nil {
		t.Fatalf("marshal prefs: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "shared_preferences.json"), raw, 0o600); err != nil {
		t.Fatalf("write prefs: %v", err)
	}
}

func TestAutoRunEnabled(t *testing.T) {
	if autoRunEnabled(t.TempDir()) {
		t.Fatalf("missing shared_preferences.json must not enable auto run")
	}

	cases := []struct {
		name string
		cfg  string
		want bool
	}{
		{
			name: "enabled and disclaimer accepted",
			cfg:  `{"appSettingProps":{"autoRun":true,"acceptedDisclaimerVersion":1}}`,
			want: true,
		},
		{
			name: "enabled without accepted disclaimer",
			cfg:  `{"appSettingProps":{"autoRun":true,"acceptedDisclaimerVersion":0}}`,
			want: false,
		},
		{
			name: "disabled",
			cfg:  `{"appSettingProps":{"autoRun":false,"acceptedDisclaimerVersion":1}}`,
			want: false,
		},
		{
			name: "malformed config",
			cfg:  `not-json`,
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeTestPrefs(t, dir, tc.cfg)
			if got := autoRunEnabled(dir); got != tc.want {
				t.Fatalf("autoRunEnabled() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestAutoStartCoreBootstrapSequence(t *testing.T) {
	dataDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dataDir, "config.yaml"), []byte("mixed-port: 7890\n"), 0o600); err != nil {
		t.Fatalf("write config.yaml: %v", err)
	}

	bridgeConn, coreConn := net.Pipe()
	defer coreConn.Close()
	bridge := NewConcordBridgeWithConn(bridgeConn, dataDir)
	defer bridge.Close()

	methods := make(chan string, 8)
	coreErr := make(chan error, 1)
	go func() {
		wantMethods := []string{"core.hello", "core.init", "config.apply", "engine.start"}
		for _, want := range wantMethods {
			frame, err := readIPCFrame(coreConn)
			if err != nil {
				coreErr <- err
				return
			}
			var req struct {
				ID     int64           `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if err := json.Unmarshal(frame, &req); err != nil {
				coreErr <- err
				return
			}
			methods <- req.Method
			if req.Method != want {
				coreErr <- &unexpectedMethodError{got: req.Method, want: want}
				return
			}
			if req.Method == "core.init" && !strings.Contains(string(req.Params), dataDir) {
				coreErr <- &unexpectedMethodError{got: string(req.Params), want: dataDir}
				return
			}
			if req.Method == "config.apply" && !strings.Contains(string(req.Params), filepath.Join(dataDir, "config.yaml")) {
				coreErr <- &unexpectedMethodError{got: string(req.Params), want: filepath.Join(dataDir, "config.yaml")}
				return
			}
			resp := []byte(`{"jsonrpc":"2.0","id":` + itoa(req.ID) + `,"result":{}}`)
			if req.Method == "core.hello" {
				resp = []byte(`{"jsonrpc":"2.0","id":` + itoa(req.ID) + `,"result":{"protocol":1}}`)
			}
			if err := writeIPCFrame(coreConn, resp); err != nil {
				coreErr <- err
				return
			}
		}
		coreErr <- nil
	}()

	if err := bridge.AutoStartCore(); err != nil {
		t.Fatalf("AutoStartCore() error: %v", err)
	}
	if err := <-coreErr; err != nil {
		t.Fatalf("fake core: %v", err)
	}
	if !bridge.IsRunning() {
		t.Fatalf("bridge should report running after engine.start")
	}
	close(methods)
	var got []string
	for m := range methods {
		got = append(got, m)
	}
	if len(got) != 4 {
		t.Fatalf("unexpected RPC sequence: %v", got)
	}
}

type unexpectedMethodError struct {
	got  string
	want string
}

func (e *unexpectedMethodError) Error() string {
	return "unexpected RPC: got " + e.got + ", want " + e.want
}

func TestAutoStartCoreRequiresConfig(t *testing.T) {
	bridgeConn, coreConn := net.Pipe()
	defer coreConn.Close()
	bridge := NewConcordBridgeWithConn(bridgeConn, t.TempDir())
	defer bridge.Close()
	if err := bridge.AutoStartCore(); err == nil {
		t.Fatalf("AutoStartCore() should fail when config.yaml is missing")
	}
}
