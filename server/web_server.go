package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
)

type WebServerOptions struct {
	ListenAddr string
	DataDir    string
	WebDir     string
	ConcordBin string
	EmbeddedFS fs.FS
}

const (
	defaultWSPingInterval = 25 * time.Second
	defaultWSReadTimeout  = 90 * time.Second
)

type wsClient struct {
	conn net.Conn
	mu   sync.Mutex
}

func (c *wsClient) SendText(payload []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
	return wsutil.WriteServerMessage(c.conn, ws.OpText, payload)
}

func (c *wsClient) SendPing() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	return wsutil.WriteServerMessage(c.conn, ws.OpPing, nil)
}

func (c *wsClient) Close() error {
	return c.conn.Close()
}

type lockedWSWriter struct {
	client *wsClient
}

func (w *lockedWSWriter) Write(p []byte) (int, error) {
	w.client.mu.Lock()
	defer w.client.mu.Unlock()
	_ = w.client.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	return w.client.conn.Write(p)
}

type WebServer struct {
	opts                   WebServerOptions
	dataDir                string
	bridge                 *ConcordBridge
	mux                    *http.ServeMux
	wsPingIntervalOverride time.Duration
	wsReadTimeoutOverride  time.Duration
}

func (s *WebServer) wsPingInterval() time.Duration {
	if s.wsPingIntervalOverride > 0 {
		return s.wsPingIntervalOverride
	}
	return defaultWSPingInterval
}

func (s *WebServer) wsReadTimeout() time.Duration {
	if s.wsReadTimeoutOverride > 0 {
		return s.wsReadTimeoutOverride
	}
	return defaultWSReadTimeout
}

func NewWebServer(opts WebServerOptions) (*WebServer, error) {
	absDataDir, err := filepath.Abs(opts.DataDir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(absDataDir, 0o755); err != nil {
		return nil, err
	}
	_ = os.MkdirAll(filepath.Join(absDataDir, "profiles"), 0o755)
	_ = os.MkdirAll(filepath.Join(absDataDir, "providers"), 0o755)
	_ = os.MkdirAll(filepath.Join(absDataDir, ".tmp"), 0o755)

	bridge := NewConcordBridge(opts.ConcordBin, absDataDir)
	if err := bridge.Start(); err != nil {
		log.Printf("[FlClash-web] Warning: initial Concord startup failed (%v); will retry on client connect", err)
	}

	s := &WebServer{
		opts:    opts,
		dataDir: absDataDir,
		bridge:  bridge,
		mux:     http.NewServeMux(),
	}
	s.registerRoutes()
	s.maybeAutoStart()
	return s, nil
}

func (s *WebServer) Close() {
	if s.bridge != nil {
		s.bridge.Close()
	}
}

func (s *WebServer) ListenAndServe() error {
	log.Printf("[FlClash-web] Web UI & Concord Server listening on http://%s (data-dir: %s)", s.opts.ListenAddr, s.dataDir)
	return http.ListenAndServe(s.opts.ListenAddr, s.mux)
}

func (s *WebServer) registerRoutes() {
	s.mux.HandleFunc("/ws/core", s.handleWebSocketCore)
	s.mux.HandleFunc("/api/fs/snapshot", s.handleFsSnapshot)
	s.mux.HandleFunc("/api/fs/interfaces", s.handleFsInterfaces)
	s.mux.HandleFunc("/api/fs/stat", s.handleFsStat)
	s.mux.HandleFunc("/api/fs/read", s.handleFsRead)
	s.mux.HandleFunc("/api/fs/write", s.handleFsWrite)
	s.mux.HandleFunc("/api/fs/mkdir", s.handleFsMkdir)
	s.mux.HandleFunc("/api/fs/delete", s.handleFsDelete)
	s.mux.HandleFunc("/api/fs/rename", s.handleFsRename)
	s.mux.HandleFunc("/api/fs/copy", s.handleFsCopy)
	s.mux.HandleFunc("/api/http-proxy", s.handleHttpProxy)

	var staticFS fs.FS
	if s.opts.WebDir != "" {
		if info, err := os.Stat(s.opts.WebDir); err == nil && info.IsDir() {
			staticFS = os.DirFS(s.opts.WebDir)
		}
	}
	if staticFS == nil && s.opts.EmbeddedFS != nil {
		staticFS = s.opts.EmbeddedFS
	}

	fileServer := http.FileServer(http.FS(staticFS))
	s.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if staticFS == nil {
			http.Error(w, "FlClash-web static assets not found", http.StatusNotFound)
			return
		}
		cleanPath := strings.TrimPrefix(filepath.Clean(r.URL.Path), "/")
		if cleanPath == "" || cleanPath == "." {
			cleanPath = "index.html"
		}
		if _, err := fs.Stat(staticFS, cleanPath); err != nil {
			indexBytes, readErr := fs.ReadFile(staticFS, "index.html")
			if readErr == nil {
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(indexBytes)
				return
			}
		}
		if strings.HasSuffix(cleanPath, ".wasm") {
			w.Header().Set("Content-Type", "application/wasm")
		}
		fileServer.ServeHTTP(w, r)
	})
}

func (s *WebServer) resolveVirtualPath(vpath string) (string, error) {
	cleaned := filepath.Clean("/" + strings.TrimSpace(vpath))
	if cleaned == "/data" {
		return s.dataDir, nil
	}
	if strings.HasPrefix(cleaned, "/data/") {
		rel := strings.TrimPrefix(cleaned, "/data/")
		target := filepath.Join(s.dataDir, rel)
		absData, err := filepath.Abs(s.dataDir)
		if err != nil {
			return "", err
		}
		absTarget, err := filepath.Abs(target)
		if err != nil {
			return "", err
		}
		if absTarget != absData && !strings.HasPrefix(absTarget, absData+string(os.PathSeparator)) {
			return "", fmt.Errorf("invalid path traversal: %s", vpath)
		}
		return absTarget, nil
	}
	if strings.HasPrefix(cleaned, "/tmp") {
		tmpBase := filepath.Join(s.dataDir, ".tmp")
		_ = os.MkdirAll(tmpBase, 0o755)
		rel := strings.TrimPrefix(cleaned, "/tmp")
		return filepath.Join(tmpBase, rel), nil
	}
	rel := strings.TrimPrefix(cleaned, "/")
	return filepath.Join(s.dataDir, rel), nil
}

type vfsEntry struct {
	Path          string `json:"path"`
	IsDir         bool   `json:"isDir"`
	Size          int64  `json:"size"`
	MtimeMs       int64  `json:"mtimeMs"`
	ContentBase64 string `json:"contentBase64,omitempty"`
}

type netInterfaceInfo struct {
	Name      string   `json:"name"`
	Addresses []string `json:"addresses"`
	IsTun     bool     `json:"isTun,omitempty"`
}

func isClashTunName(name string, trackedDevice string) bool {
	if trackedDevice != "" && strings.EqualFold(name, trackedDevice) {
		return true
	}
	lower := strings.ToLower(name)
	for _, prefix := range []string{"flclash", "concord", "meta", "mihomo", "utun"} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

func isContainerOrBridgeInterface(iface net.Interface) bool {
	lower := strings.ToLower(iface.Name)
	for _, prefix := range []string{
		"docker", "br-", "veth", "virbr", "cni", "flannel",
	} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

func isPrimaryLanInterfaceName(name string) bool {
	lower := strings.ToLower(name)
	for _, prefix := range []string{"eth", "en", "wl", "wlan", "wi-fi"} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

func collectNetworkInterfaces(trackedTunDevice string) []netInterfaceInfo {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	collect := func(skipContainer bool) []netInterfaceInfo {
		var tunIfaces []netInterfaceInfo
		var primary []netInterfaceInfo
		var secondary []netInterfaceInfo
		for _, iface := range ifaces {
			if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
				continue
			}
			isTun := isClashTunName(iface.Name, trackedTunDevice)
			if !isTun && skipContainer && isContainerOrBridgeInterface(iface) {
				continue
			}
			addrs, err := iface.Addrs()
			if err != nil {
				continue
			}
			var ipv4s []string
			var ipv6s []string
			for _, addr := range addrs {
				var ip net.IP
				switch v := addr.(type) {
				case *net.IPNet:
					ip = v.IP
				case *net.IPAddr:
					ip = v.IP
				}
				if ip == nil || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
					continue
				}
				if v4 := ip.To4(); v4 != nil {
					ipv4s = append(ipv4s, v4.String())
				} else {
					ipv6s = append(ipv6s, ip.String())
				}
			}
			ips := append(ipv4s, ipv6s...)
			if len(ips) > 0 {
				info := netInterfaceInfo{
					Name:      iface.Name,
					Addresses: ips,
					IsTun:     isTun,
				}
				if isTun {
					tunIfaces = append(tunIfaces, info)
				} else if isPrimaryLanInterfaceName(iface.Name) {
					primary = append(primary, info)
				} else {
					secondary = append(secondary, info)
				}
			}
		}
		return append(append(tunIfaces, primary...), secondary...)
	}

	if res := collect(true); len(res) > 0 {
		return res
	}
	return collect(false)
}

// prioritizeRequestLanInterface places the request Host or FLCLASH_LAN_IP
// immediately after any active TUN interfaces so LAN IPs are prioritized
// when TUN is off without hiding an active TUN/Fake-IP interface.
func prioritizeRequestLanInterface(ifaces []netInterfaceInfo, reqHost string, envLan string) []netInterfaceInfo {
	host := reqHost
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	if trimmedEnv := strings.TrimSpace(envLan); trimmedEnv != "" {
		host = trimmedEnv
	}
	ip := net.ParseIP(host)
	if ip == nil || ip.To4() == nil || ip.IsLoopback() {
		return ifaces
	}

	lanIP := ip.String()
	tunCount := 0
	for tunCount < len(ifaces) && (ifaces[tunCount].IsTun || isClashTunName(ifaces[tunCount].Name, "")) {
		tunCount++
	}

	for i, iface := range ifaces {
		for _, addr := range iface.Addresses {
			if addr == lanIP {
				if i <= tunCount {
					return ifaces
				}
				reordered := make([]netInterfaceInfo, 0, len(ifaces))
				reordered = append(reordered, ifaces[:tunCount]...)
				reordered = append(reordered, ifaces[i])
				reordered = append(reordered, ifaces[tunCount:i]...)
				reordered = append(reordered, ifaces[i+1:]...)
				return reordered
			}
		}
	}

	lanInfo := netInterfaceInfo{
		Name:      "eth0",
		Addresses: []string{lanIP},
	}
	reordered := make([]netInterfaceInfo, 0, len(ifaces)+1)
	reordered = append(reordered, ifaces[:tunCount]...)
	reordered = append(reordered, lanInfo)
	reordered = append(reordered, ifaces[tunCount:]...)
	return reordered
}

func (s *WebServer) handleFsInterfaces(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	listening := false
	startTimeMs := int64(0)
	tracked := ""
	if s.bridge != nil {
		listening = s.bridge.IsRunning()
		startTimeMs = s.bridge.StartTimeMs()
		tracked = s.bridge.TrackedTunDevice()
	}
	ifaces := prioritizeRequestLanInterface(
		collectNetworkInterfaces(tracked),
		r.Host,
		os.Getenv("FLCLASH_LAN_IP"),
	)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"isListening":       listening,
		"startTimeMs":       startTimeMs,
		"networkInterfaces": ifaces,
	})
}

func shouldInlineSnapshotFile(name string, size int64) bool {
	if size > 2*1024*1024 {
		return false
	}
	lower := strings.ToLower(name)
	if strings.HasSuffix(lower, ".metadb") || strings.HasSuffix(lower, ".mmdb") || strings.HasSuffix(lower, ".dat") {
		return false
	}
	return true
}

func (s *WebServer) handleFsSnapshot(w http.ResponseWriter, r *http.Request) {
	var entries []vfsEntry
	_ = filepath.WalkDir(s.dataDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		rel, err := filepath.Rel(s.dataDir, path)
		if err != nil {
			return nil
		}
		slashRel := filepath.ToSlash(rel)
		if slashRel == ".tmp" || strings.HasPrefix(slashRel, ".tmp/") ||
			slashRel == "responses" || strings.HasPrefix(slashRel, "responses/") {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		vpath := "/data"
		if rel != "." {
			vpath = "/data/" + slashRel
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		entry := vfsEntry{
			Path:    vpath,
			IsDir:   d.IsDir(),
			Size:    info.Size(),
			MtimeMs: info.ModTime().UnixMilli(),
		}
		if !d.IsDir() && shouldInlineSnapshotFile(d.Name(), info.Size()) {
			if data, err := os.ReadFile(path); err == nil {
				entry.ContentBase64 = base64.StdEncoding.EncodeToString(data)
			}
		}
		entries = append(entries, entry)
		return nil
	})

	listening := false
	startTimeMs := int64(0)
	tracked := ""
	if s.bridge != nil {
		listening = s.bridge.IsRunning()
		startTimeMs = s.bridge.StartTimeMs()
		tracked = s.bridge.TrackedTunDevice()
	}

	resp := map[string]any{
		"dataDir":           "/data",
		"isListening":       listening,
		"startTimeMs":       startTimeMs,
		"networkInterfaces": collectNetworkInterfaces(tracked),
		"entries":           entries,
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *WebServer) handleFsStat(w http.ResponseWriter, r *http.Request) {
	vpath := r.URL.Query().Get("path")
	realPath, err := s.resolveVirtualPath(vpath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	info, err := os.Stat(realPath)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"exists": false})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"exists":  true,
		"isDir":   info.IsDir(),
		"size":    info.Size(),
		"mtimeMs": info.ModTime().UnixMilli(),
	})
}

func (s *WebServer) handleFsRead(w http.ResponseWriter, r *http.Request) {
	vpath := r.URL.Query().Get("path")
	realPath, err := s.resolveVirtualPath(vpath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	info, err := os.Stat(realPath)
	if err != nil || info.IsDir() {
		http.Error(w, "file not found", http.StatusNotFound)
		return
	}
	data, err := os.ReadFile(realPath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("X-File-Mtime", fmt.Sprintf("%d", info.ModTime().UnixMilli()))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *WebServer) handleFsWrite(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodPut {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	vpath := r.URL.Query().Get("path")
	mode := r.URL.Query().Get("mode")
	realPath, err := s.resolveVirtualPath(vpath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := os.MkdirAll(filepath.Dir(realPath), 0o755); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if s.dataDir != "/data" && (strings.HasSuffix(vpath, "/config.yaml") || strings.Contains(vpath, "/config.yaml.")) {
		body = bytes.ReplaceAll(body, []byte("/data/"), []byte(filepath.ToSlash(s.dataDir)+"/"))
	}
	if mode == "append" {
		f, err := os.OpenFile(realPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, writeErr := f.Write(body)
		_ = f.Close()
		if writeErr != nil {
			http.Error(w, writeErr.Error(), http.StatusInternalServerError)
			return
		}
	} else {
		tmpPath := fmt.Sprintf("%s.%d.tmp", realPath, time.Now().UnixNano())
		if err := os.WriteFile(tmpPath, body, 0o644); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if err := os.Rename(tmpPath, realPath); err != nil {
			_ = os.Remove(tmpPath)
			if writeErr := os.WriteFile(realPath, body, 0o644); writeErr != nil {
				http.Error(w, writeErr.Error(), http.StatusInternalServerError)
				return
			}
		}
	}
	info, _ := os.Stat(realPath)
	mtimeMs := time.Now().UnixMilli()
	size := int64(len(body))
	if info != nil {
		mtimeMs = info.ModTime().UnixMilli()
		size = info.Size()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":      true,
		"size":    size,
		"mtimeMs": mtimeMs,
	})
}

func (s *WebServer) handleFsMkdir(w http.ResponseWriter, r *http.Request) {
	vpath := r.URL.Query().Get("path")
	realPath, err := s.resolveVirtualPath(vpath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := os.MkdirAll(realPath, 0o755); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
}

func (s *WebServer) handleFsDelete(w http.ResponseWriter, r *http.Request) {
	vpath := r.URL.Query().Get("path")
	realPath, err := s.resolveVirtualPath(vpath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if realPath == s.dataDir {
		http.Error(w, "cannot delete root data dir", http.StatusBadRequest)
		return
	}
	_ = os.RemoveAll(realPath)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
}

func (s *WebServer) handleFsRename(w http.ResponseWriter, r *http.Request) {
	var req struct {
		From string `json:"from"`
		To   string `json:"to"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	fromPath, err := s.resolveVirtualPath(req.From)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	toPath, err := s.resolveVirtualPath(req.To)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	_ = os.MkdirAll(filepath.Dir(toPath), 0o755)
	if err := os.Rename(fromPath, toPath); err != nil {
		data, readErr := os.ReadFile(fromPath)
		if readErr != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if writeErr := os.WriteFile(toPath, data, 0o644); writeErr != nil {
			http.Error(w, writeErr.Error(), http.StatusInternalServerError)
			return
		}
		_ = os.Remove(fromPath)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
}

func (s *WebServer) handleFsCopy(w http.ResponseWriter, r *http.Request) {
	var req struct {
		From string `json:"from"`
		To   string `json:"to"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	fromPath, err := s.resolveVirtualPath(req.From)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	toPath, err := s.resolveVirtualPath(req.To)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	_ = os.MkdirAll(filepath.Dir(toPath), 0o755)
	src, err := os.Open(fromPath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	defer src.Close()
	dst, err := os.Create(toPath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	_, copyErr := io.Copy(dst, src)
	_ = dst.Close()
	if copyErr != nil {
		http.Error(w, copyErr.Error(), http.StatusInternalServerError)
		return
	}
	info, _ := os.Stat(toPath)
	size := int64(0)
	mtimeMs := time.Now().UnixMilli()
	if info != nil {
		size = info.Size()
		mtimeMs = info.ModTime().UnixMilli()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":      true,
		"size":    size,
		"mtimeMs": mtimeMs,
	})
}

type httpProxyRequest struct {
	Method          string            `json:"method"`
	URL             string            `json:"url"`
	Headers         map[string]string `json:"headers"`
	BodyBase64      string            `json:"bodyBase64"`
	TimeoutMs       int               `json:"timeoutMs"`
	ProxyURL        string            `json:"proxyUrl"`
	FollowRedirects *bool             `json:"followRedirects"`
	SavePath        string            `json:"savePath"`
}

type httpProxyResponse struct {
	Ok          bool                `json:"ok"`
	StatusCode  int                 `json:"statusCode"`
	StatusText  string              `json:"statusText"`
	Headers     map[string][]string `json:"headers"`
	BodyBase64  string              `json:"bodyBase64,omitempty"`
	SavedSize   int64               `json:"savedSize,omitempty"`
	SavedMtime  int64               `json:"savedMtime,omitempty"`
	InlinedBody bool                `json:"inlinedBody"`
	Error       string              `json:"error,omitempty"`
}

func (s *WebServer) handleHttpProxy(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req httpProxyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	method := strings.ToUpper(strings.TrimSpace(req.Method))
	if method == "" {
		method = http.MethodGet
	}

	var bodyReader io.Reader
	if req.BodyBase64 != "" {
		rawBody, err := base64.StdEncoding.DecodeString(req.BodyBase64)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		bodyReader = bytes.NewReader(rawBody)
	}

	timeout := 60 * time.Second
	if req.TimeoutMs > 0 {
		timeout = time.Duration(req.TimeoutMs) * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	outReq, err := http.NewRequestWithContext(ctx, method, req.URL, bodyReader)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(httpProxyResponse{Ok: false, Error: err.Error()})
		return
	}
	for k, v := range req.Headers {
		outReq.Header.Set(k, v)
	}

	transport := &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 15 * time.Second,
		}).DialContext,
	}
	if req.ProxyURL != "" && req.ProxyURL != "DIRECT" {
		rawProxy := strings.TrimSpace(req.ProxyURL)
		if strings.HasPrefix(strings.ToUpper(rawProxy), "PROXY ") {
			parts := strings.Split(rawProxy, ";")
			first := strings.TrimSpace(strings.TrimPrefix(parts[0], "PROXY "))
			if first != "" && !strings.EqualFold(first, "DIRECT") {
				if !strings.Contains(first, "://") {
					first = "http://" + first
				}
				if parsedProxy, err := url.Parse(first); err == nil {
					transport.Proxy = http.ProxyURL(parsedProxy)
				}
			}
		} else {
			if !strings.Contains(rawProxy, "://") {
				rawProxy = "http://" + rawProxy
			}
			if parsedProxy, err := url.Parse(rawProxy); err == nil {
				transport.Proxy = http.ProxyURL(parsedProxy)
			}
		}
	}

	client := &http.Client{
		Transport: transport,
		Timeout:   timeout,
	}
	if req.FollowRedirects != nil && !*req.FollowRedirects {
		client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		}
	}

	resp, err := client.Do(outReq)
	if err != nil && transport.Proxy != nil && ctx.Err() == nil {
		transport.Proxy = nil
		if req.BodyBase64 != "" {
			rawBody, _ := base64.StdEncoding.DecodeString(req.BodyBase64)
			outReq.Body = io.NopCloser(bytes.NewReader(rawBody))
		}
		resp, err = client.Do(outReq)
	}
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(httpProxyResponse{Ok: false, Error: err.Error()})
		return
	}
	defer resp.Body.Close()

	respHeaders := make(map[string][]string, len(resp.Header))
	for k, v := range resp.Header {
		respHeaders[strings.ToLower(k)] = v
	}

	proxyResp := httpProxyResponse{
		Ok:         true,
		StatusCode: resp.StatusCode,
		StatusText: resp.Status,
		Headers:    respHeaders,
	}

	if req.SavePath != "" {
		realPath, err := s.resolveVirtualPath(req.SavePath)
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(httpProxyResponse{Ok: false, Error: err.Error()})
			return
		}
		_ = os.MkdirAll(filepath.Dir(realPath), 0o755)
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(httpProxyResponse{Ok: false, Error: err.Error()})
			return
		}
		if err := os.WriteFile(realPath, data, 0o644); err != nil {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(httpProxyResponse{Ok: false, Error: err.Error()})
			return
		}
		info, _ := os.Stat(realPath)
		proxyResp.SavedSize = int64(len(data))
		proxyResp.SavedMtime = time.Now().UnixMilli()
		if info != nil {
			proxyResp.SavedMtime = info.ModTime().UnixMilli()
		}
		if shouldInlineSnapshotFile(filepath.Base(realPath), int64(len(data))) {
			proxyResp.BodyBase64 = base64.StdEncoding.EncodeToString(data)
			proxyResp.InlinedBody = true
		}
	} else {
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(httpProxyResponse{Ok: false, Error: err.Error()})
			return
		}
		proxyResp.BodyBase64 = base64.StdEncoding.EncodeToString(data)
		proxyResp.InlinedBody = true
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(proxyResp)
}

func readWebSocketMessage(conn net.Conn, reader *wsutil.Reader, controlHandler wsutil.FrameHandlerFunc, readTimeout time.Duration) ([]byte, ws.OpCode, error) {
	for {
		_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
		hdr, err := reader.NextFrame()
		if err != nil {
			return nil, 0, err
		}
		if hdr.OpCode.IsControl() {
			if err := controlHandler(hdr, reader); err != nil {
				return nil, hdr.OpCode, err
			}
			continue
		}
		if hdr.OpCode != ws.OpText && hdr.OpCode != ws.OpBinary {
			if err := reader.Discard(); err != nil {
				return nil, hdr.OpCode, err
			}
			continue
		}
		msg, err := io.ReadAll(reader)
		if err != nil {
			return nil, hdr.OpCode, err
		}
		return msg, hdr.OpCode, nil
	}
}

func (s *WebServer) handleWebSocketCore(w http.ResponseWriter, r *http.Request) {
	conn, _, _, err := ws.UpgradeHTTP(r, w)
	if err != nil {
		log.Printf("[FlClash-web] WebSocket upgrade failed: %v", err)
		return
	}
	sink := &wsClient{conn: conn}
	bc := s.bridge.RegisterClient(sink)
	done := make(chan struct{})
	defer func() {
		close(done)
		s.bridge.UnregisterClient(bc)
		_ = conn.Close()
	}()

	pingInterval := s.wsPingInterval()
	readTimeout := s.wsReadTimeout()

	go func() {
		ticker := time.NewTicker(pingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				if err := sink.SendPing(); err != nil {
					_ = conn.Close()
					return
				}
			}
		}
	}()

	controlHandler := wsutil.ControlFrameHandler(&lockedWSWriter{client: sink}, ws.StateServerSide)
	reader := wsutil.NewServerSideReader(conn)
	reader.MaxFrameSize = concordMaxFrameSize
	reader.OnIntermediate = func(h ws.Header, r io.Reader) error {
		_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
		return controlHandler(h, r)
	}

	for {
		msg, op, err := readWebSocketMessage(conn, reader, controlHandler, readTimeout)
		if err != nil {
			return
		}
		if op != ws.OpText && op != ws.OpBinary {
			continue
		}
		if err := s.bridge.HandleClientFrame(bc, msg); err != nil {
			log.Printf("[FlClash-web] Concord bridge error: %v", err)
			return
		}
	}
}
