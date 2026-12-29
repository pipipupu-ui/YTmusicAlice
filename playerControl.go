package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// ── Локальный плеер и запуск GStreamer ──

// NewYTMPlayer starts the loopback relay. Each instance owns its listener and player process.
func NewYTMPlayer() (*YTMPlayer, error) {
	player := os.Getenv("YTM_ALICE_PLAYER")
	if player == "" {
		exe, err := os.Executable()
		if err != nil {
			return nil, err
		}
		player = filepath.Join(filepath.Dir(exe), "ytm-alice-player")
	}
	cat := newCatalog()
	if err := cat.loadAuth(); err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	s := &YTMPlayer{prefs: loadPreferences(), catalog: cat, playerPath: player, relayAddr: listener.Addr().String(), state: YTMState{Status: "stopped"}}
	s.httpServer = &http.Server{Handler: http.HandlerFunc(s.relay), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	s.workers.Add(1)
	go func() { defer s.workers.Done(); _ = s.httpServer.Serve(listener) }()
	return s, nil
}

func (s *YTMPlayer) Close() error {
	s.mu.Lock()
	s.closing = true
	s.leaveGroupLocked()
	s.stopLocked()
	s.state.Status = "stopped"
	s.mu.Unlock()
	s.catalog.cancelTVLogin()
	err := s.httpServer.Close()
	s.workers.Wait()
	s.catalog.http.CloseIdleConnections()
	return err
}

type YTMState struct {
	Autoplay     bool        `json:"autoplay"`
	GroupActive  bool        `json:"group_active"`
	GroupHost    string      `json:"group_host,omitempty"`
	GroupMembers []string    `json:"group_members,omitempty"`
	Status       string      `json:"status"`
	Queue        []Track     `json:"queue"`
	Index        int         `json:"index"`
	PositionMS   int64       `json:"position_ms"`
	Error        string      `json:"error,omitempty"`
	LoggedIn     bool        `json:"logged_in"`
	Auth         *AuthStatus `json:"auth,omitempty"`
}
type YTMRequest struct {
	announce   func([]string)
	Item       *Track       `json:"item,omitempty"`
	Targets    []string     `json:"targets,omitempty"`
	Group      bool         `json:"group,omitempty"`
	Step       string       `json:"step,omitempty"`
	Host       string       `json:"host,omitempty"`
	Session    string       `json:"session,omitempty"`
	Action     string       `json:"action"`
	Query      string       `json:"query,omitempty"`
	Single     bool         `json:"single,omitempty"` // play: queue only the best match
	Index      int          `json:"index,omitempty"`
	PositionMS int64        `json:"position_ms,omitempty"`
	Auth       *Credentials `json:"auth,omitempty"`
}
type YTMResponse struct {
	Ready    string           `json:"ready,omitempty"`
	State    *YTMState        `json:"state,omitempty"`
	Tracks   []Track          `json:"tracks,omitempty"`
	Error    string           `json:"error,omitempty"`
	Auth     *AuthStatus      `json:"auth,omitempty"`
	Accounts []YouTubeAccount `json:"accounts,omitempty"`
	TVLogin  *TVLoginState    `json:"tv_login,omitempty"`
}
type nativePlayer struct {
	hold    bool
	cmd     *exec.Cmd
	in      io.WriteCloser
	mu      sync.Mutex
	token   string
	source  streamInfo
	attempt int
	window  *seekWindow // set when playback starts mid-track
}

func (p *nativePlayer) send(line string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, err := fmt.Fprintln(p.in, line)
	return err
}
func (p *nativePlayer) stop() {
	p.send("stop")
	if p.in != nil {
		p.in.Close()
	}
	time.AfterFunc(2*time.Second, func() {
		if p.cmd.Process != nil {
			p.cmd.Process.Kill()
		}
	})
}

type YTMPlayer struct {
	prefs            preferences
	groupOp          sync.Mutex
	group            *groupSession // protected by mu
	cancelGroup      context.CancelFunc
	groupTimer       *time.Timer
	mu               sync.Mutex
	state            YTMState
	catalog          *Catalog
	player           *nativePlayer
	generation       uint64
	lookupGeneration uint64
	prepCancel       context.CancelFunc
	latestSearch     []Track
	closing          bool
	searchEpoch      uint64
	relayAddr        string
	httpServer       *http.Server
	playerPath       string
	workers          sync.WaitGroup
}

func (s *YTMPlayer) Status() YTMState {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.state
	v.Autoplay = s.prefs.Autoplay
	if g := s.group; g != nil {
		v.GroupActive = true
		v.GroupHost = g.host
		v.GroupMembers = append([]string(nil), g.members...)
		if g.plan != nil {
			v.Queue, v.Index = g.plan.tracks, g.plan.index
		}
	}
	v.Queue = append([]Track(nil), v.Queue...)
	for i := range v.Queue {
		if v.Queue[i].ThumbnailURL == "" {
			v.Queue[i].ThumbnailURL = fallbackThumbnail(v.Queue[i].ID)
		}
	}
	v.LoggedIn = s.catalog != nil && s.catalog.credentials() != nil
	if s.catalog != nil {
		status := s.catalog.authStatus()
		v.Auth = &status
	}
	return v
}
func (s *YTMPlayer) stopLocked() {
	s.generation++
	if s.prepCancel != nil {
		s.prepCancel()
		s.prepCancel = nil
	}
	if s.player != nil {
		s.player.stop()
		s.player = nil
	}
}

// startLocked replaces the active track atomically with the selected queue entry.
func (s *YTMPlayer) startLocked(offset int64, attempt int) {
	s.startModeLocked(offset, attempt, false)
}

func (s *YTMPlayer) startModeLocked(offset int64, attempt int, hold bool) {
	s.stopLocked()
	g := s.generation
	t := s.state.Queue[s.state.Index]
	s.state.Status = "buffering"
	s.state.Error = ""
	s.state.PositionMS = offset
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	s.prepCancel = cancel
	s.workers.Add(1)
	go func() {
		defer s.workers.Done()
		defer cancel()
		src, err := s.catalog.resolve(ctx, t.ID)
		var win *seekWindow
		if err == nil && offset > 0 {
			var werr error
			if win, werr = s.catalog.seekWindow(ctx, src, offset); werr != nil {
				err = fmt.Errorf("не удалось перемотать: %v", werr)
			}
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.generation != g || s.closing {
			return
		}
		if err != nil {
			var unavailable unavailableTrack
			if !hold && offset == 0 && errors.As(err, &unavailable) && s.state.Index+1 < len(s.state.Queue) {
				s.state.Index++
				s.startLocked(0, 0)
				return
			}
			s.state.Status = "error"
			s.state.Error = err.Error()
			return
		}
		tokenBytes := make([]byte, 16)
		rand.Read(tokenBytes)
		token := hex.EncodeToString(tokenBytes)
		cmd := exec.Command(s.playerPath, "http://"+s.relayAddr+"/audio/"+token)
		cmd.Env = append(os.Environ(), "LD_LIBRARY_PATH=/system/vendor/quasar:/system/vendor/quasar/libs")
		in, e := cmd.StdinPipe()
		if e != nil {
			s.failLocked("не удалось создать плеер")
			return
		}
		out, e := cmd.StdoutPipe()
		if e != nil {
			in.Close()
			s.failLocked("не удалось создать плеер")
			return
		}
		p := &nativePlayer{hold: hold, cmd: cmd, in: in, token: token, source: src, attempt: attempt, window: win}
		if win != nil {
			s.state.PositionMS = win.startMS
		}
		s.player = p
		if e = cmd.Start(); e != nil {
			s.player = nil
			out.Close()
			in.Close()
			s.failLocked("не удалось запустить ytm-alice-player: " + e.Error())
			return
		}
		s.workers.Add(1)
		go s.monitor(p, g, out)
		// The relay needs s.mu, so the pause command is queued before the first audio bytes.
		if hold {
			if err := p.send("pause"); err != nil {
				s.stopLocked()
				s.failLocked("не удалось подготовить плеер")
			}
		}
	}()
}
func (s *YTMPlayer) failLocked(message string) {
	s.state.Status = "error"
	s.state.Error = message
}
func (s *YTMPlayer) monitor(p *nativePlayer, g uint64, out io.ReadCloser) {
	defer s.workers.Done()
	defer out.Close()
	scanner := bufio.NewScanner(out)
	natural := false
	for scanner.Scan() {
		var ev struct {
			Event      string `json:"event"`
			PositionMS int64  `json:"position_ms"`
		}
		if json.Unmarshal(scanner.Bytes(), &ev) != nil {
			continue
		}
		s.mu.Lock()
		if s.player != p || s.generation != g {
			s.mu.Unlock()
			continue
		}
		switch ev.Event {
		case "playing":
			if !p.hold {
				s.state.Status = "playing"
			}
		case "paused":
			if p.hold || s.state.Status != "buffering" {
				s.state.Status = "paused"
			}
		case "position":
			s.state.PositionMS = ev.PositionMS
			// tfdtWriter always rebases timestamps to zero. Keep the offset
			// after playback passes the original seek target as well.
			if p.window != nil {
				s.state.PositionMS = p.window.startMS + ev.PositionMS
			}
		case "eos":
			natural = true
		case "error":
			s.state.Error = "ошибка воспроизведения YouTube"
		}
		s.mu.Unlock()
	}
	err := p.cmd.Wait()
	s.mu.Lock()
	p.in.Close()
	if s.player != p || s.generation != g {
		s.mu.Unlock()
		return
	}
	s.player = nil
	if !natural || err != nil {
		if !s.closing {
			if !p.hold && p.attempt == 0 && s.state.PositionMS < 3000 {
				s.state.Status = "buffering"
				s.state.Error = ""
				src := p.source
				s.mu.Unlock()
				s.catalog.discardStream(src)
				time.Sleep(300 * time.Millisecond)
				s.mu.Lock()
				if !s.closing && g == s.generation {
					s.startLocked(0, 1)
				}
				s.mu.Unlock()
				return
			}
			s.failLocked("аудиопоток прерван")
		}
		s.mu.Unlock()
		return
	}
	if session := s.group; session != nil && session.plan != nil && session.plan.index+1 < len(session.plan.tracks) {
		s.state.Status = "stopped"
		s.state.PositionMS = 0
		s.mu.Unlock()
		s.groupOp.Lock()
		defer s.groupOp.Unlock()
		s.mu.Lock()
		valid := s.group == session && s.generation == g && !s.closing
		s.mu.Unlock()
		if valid {
			s.playlistCommand(context.Background(), YTMRequest{Action: "playlist", Query: "next"}, session)
		}
		return
	}
	if s.state.Index+1 < len(s.state.Queue) {
		s.state.Index++
		s.startLocked(0, 0)
	} else {
		s.state.Status = "stopped"
		s.state.PositionMS = 0
	}
	s.mu.Unlock()
}
func (s *YTMPlayer) relay(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" && r.Method != "HEAD" {
		w.WriteHeader(405)
		return
	}
	s.mu.Lock()
	p := s.player
	if p == nil || r.URL.Path != "/audio/"+p.token {
		s.mu.Unlock()
		http.NotFound(w, r)
		return
	}
	src := p.source
	win := p.window
	s.mu.Unlock()
	if win != nil {
		if r.Method == "HEAD" {
			w.Header().Set("Content-Type", src.mime)
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", strconv.FormatInt(win.length(src), 10))
			w.WriteHeader(http.StatusOK)
			return
		}
		s.relayWindow(w, r, p, src, win)
		return
	}
	if r.Method == "HEAD" {
		w.Header().Set("Content-Type", src.mime)
		w.Header().Set("Accept-Ranges", "bytes")
		if src.length > 0 {
			w.Header().Set("Content-Length", strconv.FormatInt(src.length, 10))
		}
		w.WriteHeader(http.StatusOK)
		return
	}
	start, end, err := byteRange(r.Header.Get("Range"), src.length)
	if err != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", src.length))
		w.WriteHeader(416)
		return
	}
	s.relayAudio(w, r, p, src, start, end)
}

func byteRange(header string, length int64) (int64, int64, error) {
	if length <= 0 {
		return 0, 0, errors.New("unknown length")
	}
	if header == "" {
		return 0, length - 1, nil
	}
	if !strings.HasPrefix(header, "bytes=") || strings.Contains(header, ",") {
		return 0, 0, errors.New("invalid range")
	}
	pair := strings.SplitN(strings.TrimPrefix(header, "bytes="), "-", 2)
	if len(pair) != 2 {
		return 0, 0, errors.New("invalid range")
	}
	start, end := int64(0), length-1
	var err error
	if pair[0] == "" {
		n, e := strconv.ParseInt(pair[1], 10, 64)
		if e != nil || n <= 0 {
			return 0, 0, errors.New("invalid suffix")
		}
		start = length - n
		if start < 0 {
			start = 0
		}
	} else {
		start, err = strconv.ParseInt(pair[0], 10, 64)
		if err != nil || start < 0 || start >= length {
			return 0, 0, errors.New("invalid start")
		}
		if pair[1] != "" {
			end, err = strconv.ParseInt(pair[1], 10, 64)
			if err != nil || end < start {
				return 0, 0, errors.New("invalid end")
			}
			if end >= length {
				end = length - 1
			}
		}
	}
	return start, end, nil
}

// ── Управление воспроизведением и очередью ──

// Search also saves the result for a subsequent "select" command.
func (s *YTMPlayer) Search(ctx context.Context, query string) ([]Track, error) {
	epoch := s.catalog.authEpoch.Load()
	tracks, err := s.catalog.lookup(ctx, query)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil, errors.New("плеер закрыт")
	}
	if epoch != s.catalog.authEpoch.Load() {
		return nil, errors.New("аккаунт изменился, повторите поиск")
	}
	s.latestSearch = append([]Track(nil), tracks...)
	s.searchEpoch = epoch
	return tracks, nil
}

// Play queues the best result. Playback preparation runs asynchronously.
func (s *YTMPlayer) Play(ctx context.Context, query string) error {
	return responseError(s.Do(ctx, YTMRequest{Action: "play", Query: query, Single: true}))
}

func (s *YTMPlayer) PlayAlbum(ctx context.Context, title string) error {
	if strings.TrimSpace(title) == "" {
		return errors.New("нужно название альбома")
	}
	return responseError(s.Do(ctx, YTMRequest{Action: "album", Query: title}))
}

func (s *YTMPlayer) play(ctx context.Context, query string, single, hold bool) error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return errors.New("плеер закрыт")
	}
	s.lookupGeneration++
	lookup := s.lookupGeneration
	epoch := s.catalog.authEpoch.Load()
	s.mu.Unlock()
	// Keep the current track playing until a replacement has actually been found.
	tracks, err := s.catalog.musicLookup(ctx, query)
	if err != nil {
		return err
	}
	if len(tracks) == 0 {
		return errNoTracks
	}
	if single {
		tracks = tracks[:1]
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closing || lookup != s.lookupGeneration {
		return context.Canceled
	}
	if epoch != s.catalog.authEpoch.Load() {
		return errors.New("аккаунт изменился, повторите запрос")
	}
	s.state.Queue = append([]Track(nil), tracks...)
	s.state.Index = 0
	s.startModeLocked(0, 0, hold)
	return nil
}

// Select plays a one-based Search result. The ID guards against concurrent searches.
func (s *YTMPlayer) Select(index int, id string) error {
	return s.control(YTMRequest{Action: "select", Index: index, Query: id})
}

func (s *YTMPlayer) Pause() error    { return s.control(YTMRequest{Action: "pause"}) }
func (s *YTMPlayer) Resume() error   { return s.control(YTMRequest{Action: "resume"}) }
func (s *YTMPlayer) Stop() error     { return s.control(YTMRequest{Action: "stop"}) }
func (s *YTMPlayer) Next() error     { return s.control(YTMRequest{Action: "next"}) }
func (s *YTMPlayer) Previous() error { return s.control(YTMRequest{Action: "previous"}) }
func (s *YTMPlayer) Seek(pos time.Duration) error {
	if pos < 0 {
		return errors.New("позиция не может быть отрицательной")
	}
	return s.control(YTMRequest{Action: "seek", PositionMS: pos.Milliseconds()})
}

func (s *YTMPlayer) control(r YTMRequest) error {
	if s.inGroup() {
		return responseError(s.Do(context.Background(), r))
	}
	return s.controlLocal(r)
}

func (s *YTMPlayer) controlLocal(r YTMRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return errors.New("плеер закрыт")
	}
	switch r.Action {
	case "stop":
		s.lookupGeneration++
		s.stopLocked()
		s.state.Status = "stopped"
		s.state.PositionMS = 0
		s.state.Error = ""
		return nil
	case "select", "jump":
		tracks := s.state.Queue
		if r.Action == "select" {
			if s.searchEpoch != s.catalog.authEpoch.Load() {
				return errors.New("повторите поиск после смены аккаунта")
			}
			tracks = s.latestSearch
		}
		if r.Index < 1 || r.Index > len(tracks) {
			return errors.New("номер за пределами списка")
		}
		if r.Query != "" && tracks[r.Index-1].ID != r.Query {
			return errors.New("список изменился, повторите поиск")
		}
		s.state.Queue = append([]Track(nil), tracks...)
		s.state.Index = r.Index - 1
	case "next", "previous":
		index := s.state.Index + 1
		if r.Action == "previous" {
			index = s.state.Index - 1
		}
		if index < 0 || index >= len(s.state.Queue) {
			return errors.New("достигнут край очереди")
		}
		s.state.Index = index
	case "seek":
		if len(s.state.Queue) == 0 || s.state.Index < 0 {
			return errors.New("очередь пуста")
		}
		if r.PositionMS < 0 || r.PositionMS > 7200000 {
			return errors.New("позиция вне диапазона 0–7200000 мс")
		}
		if r.PositionMS > 0 && s.player != nil && !s.player.source.hasSeekIndex() {
			return errors.New("поток не поддерживает перемотку")
		}
		s.lookupGeneration++
		s.startModeLocked(r.PositionMS, 0, r.Step == "prepare")
		return nil
	case "pause":
		s.lookupGeneration++
		if s.player != nil {
			if err := s.player.send("pause"); err != nil {
				return err
			}
		} else if s.state.Status == "buffering" {
			s.stopLocked()
		} else if s.state.Status != "paused" {
			return errors.New("плеер не запущен")
		}
		s.state.Status = "paused"
		return nil
	case "resume":
		if len(s.state.Queue) == 0 {
			return errors.New("очередь пуста")
		}
		if s.state.Index < 0 {
			s.state.Index = 0
		}
		if s.player != nil {
			s.player.hold = false
			if err := s.player.send("resume"); err != nil {
				return err
			}
			return nil
		}
		if s.state.Status == "buffering" {
			return nil
		}
		offset := int64(0)
		if s.state.Status == "paused" {
			offset = s.state.PositionMS
		}
		s.lookupGeneration++
		s.startLocked(offset, 0)
		return nil
	default:
		return fmt.Errorf("неизвестная команда %q", r.Action)
	}
	s.lookupGeneration++
	s.startModeLocked(0, 0, r.Step == "prepare")
	return nil
}

// ── Передача аудио и восстановление соединения ──

const streamAttempts = 3

func (c *Catalog) discardStream(src streamInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cached, ok := c.streams[src.id]; ok && cached.url == src.url {
		delete(c.streams, src.id)
	}
}

// forgetPlayer drops the cached YouTube player program. A player that decodes
// without error but wrongly (e.g. after YouTube rotated it) yields URLs the
// CDN rejects with 403; until the next restart every refresh reused it.
func (c *Catalog) forgetPlayer() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.playerSource = ""
	// The next program may be another version; its timestamp is read anew.
	c.setSignatureTimestamp(0)
	// withYT also caches the embed page that selects base.js. Drop that
	// client as well, otherwise a 403 refresh downloads the old program again.
	c.ytMu.Lock()
	c.ytClient = nil
	c.ytMu.Unlock()
}

// Signed URLs and underlying error strings must never reach the log.
func streamErrorClass(err error) string {
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	if strings.Contains(err.Error(), "timeout awaiting response headers") {
		return "response-header-timeout"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline"
	}
	var dns *net.DNSError
	if errors.As(err, &dns) {
		return "dns"
	}
	var certificate *tls.CertificateVerificationError
	if errors.As(err, &certificate) {
		return "tls-certificate"
	}
	var network net.Error
	if errors.As(err, &network) && network.Timeout() {
		return "network-timeout"
	}
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return "short-read"
	}
	return "network-io"
}

func streamLog(src streamInfo, offset, last int64, attempt int, reason string) {
	host := "unknown"
	if u, err := url.Parse(src.url); err == nil {
		host = u.Hostname()
	}
	log.Printf("CDN track=%s host=%s range=%d-%d attempt=%d/%d reason=%s", src.id, host, offset, last, attempt, streamAttempts, reason)
}

type streamWriter struct {
	io.Writer
	err error
}

func (w *streamWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		w.err = err
	}
	return n, err
}

func waitStreamRetry(ctx context.Context, attempt int) bool {
	timer := time.NewTimer(time.Duration(attempt) * 200 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func (s *YTMPlayer) relayAudio(w http.ResponseWriter, r *http.Request, p *nativePlayer, src streamInfo, start, end int64) {
	s.relayAudioRange(w, r, p, src, start, end, false)
}

// relayAudioRange copies [start, end] of the CDN stream; headersSent means the
// caller has already written the response status and headers.
func (s *YTMPlayer) relayAudioRange(w http.ResponseWriter, r *http.Request, p *nativePlayer, src streamInfo, start, end int64, headersSent bool) {
	client := *s.catalog.http
	client.Timeout = 0 // A paused reader must not expire the upstream body.
	if transport, ok := client.Transport.(*http.Transport); ok {
		copy := transport.Clone()
		copy.ResponseHeaderTimeout = 5 * time.Second
		copy.TLSHandshakeTimeout = 5 * time.Second
		copy.DialContext = (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext
		client.Transport = copy
		defer copy.CloseIdleConnections()
	}
	first := !headersSent
	fail := func() {
		if first {
			w.WriteHeader(http.StatusBadGateway)
		}
	}
	// Retry only the missing bytes. Data already sent to the decoder is never
	// replayed; downstream cancellation/failed writes never restart a request.
	for offset := start; offset <= end; {
		last := min(offset+(1<<20)-1, end)
		failures := 0
		forbidden := false
		for offset <= last {
			if r.Context().Err() != nil {
				return
			}
			if failures > 0 {
				if !waitStreamRetry(r.Context(), failures) {
					return
				}
				if failures == 1 && src.id != "" {
					s.catalog.discardStream(src)
					if forbidden {
						s.catalog.forgetPlayer()
					}
					fresh, err := s.catalog.resolve(r.Context(), src.id)
					if r.Context().Err() != nil {
						return
					}
					if err == nil && fresh.length == src.length && fresh.mime == src.mime {
						s.mu.Lock()
						if s.player == p && p.source.url == src.url {
							p.source = fresh
						}
						s.mu.Unlock()
						src = fresh
					} else {
						streamLog(src, offset, last, failures+1, "refresh-unavailable")
					}
				}
			}
			req, err := http.NewRequestWithContext(r.Context(), "GET", src.url, nil)
			if err != nil {
				fail()
				return
			}
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, last))
			req.Header.Set("Accept-Encoding", "identity")
			resp, err := client.Do(req)
			if r.Context().Err() != nil {
				if resp != nil {
					resp.Body.Close()
				}
				return
			}
			retry := false
			if err != nil {
				streamLog(src, offset, last, failures+1, streamErrorClass(err))
				retry = true
			} else if resp.StatusCode != http.StatusPartialContent {
				status := resp.StatusCode
				resp.Body.Close()
				streamLog(src, offset, last, failures+1, "http-"+strconv.Itoa(status))
				forbidden = forbidden || status == 403
				retry = status == 403 || status == 408 || status == 410 || status == 429 || status >= 500
				if !retry {
					fail()
					return
				}
			} else {
				// Reject a server that returns a different position/file on retry.
				if span := resp.Header.Get("Content-Range"); span != "" && span != fmt.Sprintf("bytes %d-%d/%d", offset, last, src.length) {
					resp.Body.Close()
					streamLog(src, offset, last, failures+1, "wrong-content-range")
					fail()
					return
				}
				if first {
					w.Header().Set("Content-Type", src.mime)
					w.Header().Set("Accept-Ranges", "bytes")
					w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
					w.Header().Set("Cache-Control", "no-store")
					if r.Header.Get("Range") != "" {
						w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, src.length))
						w.WriteHeader(206)
					} else {
						w.WriteHeader(200)
					}
					first = false
				}
				writer := &streamWriter{Writer: w}
				n, readErr := io.CopyN(writer, resp.Body, last-offset+1)
				resp.Body.Close()
				offset += n
				if writer.err != nil || r.Context().Err() != nil {
					return
				}
				if readErr == nil {
					continue
				}
				streamLog(src, offset, last, failures+1, streamErrorClass(readErr))
				retry = true
			}
			if retry {
				failures++
				if failures >= streamAttempts {
					s.catalog.discardStream(src)
					if forbidden {
						s.catalog.forgetPlayer()
					}
					fail()
					return
				}
			}
		}
	}
}

// ── Перемотка по фрагментам MP4 ──

// Seeking without a GStreamer seek. YouTube audio is fragmented MP4: an init
// segment (ftyp+moov), a sidx index, then moof/mdat fragments. A flushing seek
// in the firmware pipeline over the HTTP relay often ends in EOS, which looked
// like the end of the track. Instead the relay serves a virtual file: the init
// segment followed directly by the fragments from the requested time on, so the
// player simply starts there.

type seekWindow struct {
	head       []byte  // init segment, bytes [0, initEnd]
	fragStart  int64   // real offset of the first served fragment
	startMS    int64   // presentation time of that fragment
	startTicks uint64  // the same time in index (track) timescale units
	frags      []int64 // real offsets of all served fragments
}

func (w *seekWindow) length(src streamInfo) int64 {
	return int64(len(w.head)) + src.length - w.fragStart
}

type sidxRef struct {
	offset     int64 // absolute byte offset of the fragment
	size       int64
	startMS    int64
	durationMS int64
	ticks      uint64 // start time in the index timescale
}

// parseSidx reads an ISO BMFF sidx box located at absolute offset boxStart.
func parseSidx(b []byte, boxStart int64) ([]sidxRef, error) {
	if len(b) < 8 || string(b[4:8]) != "sidx" {
		return nil, errors.New("no sidx box")
	}
	size := int64(binary.BigEndian.Uint32(b))
	if size < 32 || size > int64(len(b)) {
		return nil, errors.New("bad sidx size")
	}
	b = b[:size]
	version := b[8]
	if version > 1 || boxStart < 0 {
		return nil, errors.New("unsupported sidx header")
	}
	p := 12 + 4 // full box header + reference_ID
	timescale := int64(binary.BigEndian.Uint32(b[p:]))
	p += 4
	var ept, first int64
	if version == 0 {
		ept = int64(binary.BigEndian.Uint32(b[p:]))
		first = int64(binary.BigEndian.Uint32(b[p+4:]))
		p += 8
	} else {
		if len(b) < p+16 {
			return nil, errors.New("short sidx")
		}
		ept = int64(binary.BigEndian.Uint64(b[p:]))
		first = int64(binary.BigEndian.Uint64(b[p+8:]))
		p += 16
	}
	if ept < 0 || first < 0 || first > math.MaxInt64-size || boxStart > math.MaxInt64-size-first {
		return nil, errors.New("sidx offset overflow")
	}
	p += 2 // reserved
	if timescale <= 0 || len(b) < p+2 {
		return nil, errors.New("bad sidx header")
	}
	count := int(binary.BigEndian.Uint16(b[p:]))
	p += 2
	if len(b) < p+12*count {
		return nil, errors.New("short sidx references")
	}
	refs := make([]sidxRef, 0, count)
	offset := boxStart + size + first
	t := ept
	for i := 0; i < count; i++ {
		word := binary.BigEndian.Uint32(b[p:])
		dur := int64(binary.BigEndian.Uint32(b[p+4:]))
		p += 12
		if word>>31 != 0 {
			return nil, errors.New("hierarchical sidx is not supported")
		}
		rs := int64(word & 0x7fffffff)
		if rs == 0 || dur == 0 || offset > math.MaxInt64-rs || t > math.MaxInt64/1000-dur {
			return nil, errors.New("invalid sidx reference")
		}
		refs = append(refs, sidxRef{offset: offset, size: rs, startMS: t * 1000 / timescale, durationMS: dur * 1000 / timescale, ticks: uint64(t)})
		offset += rs
		t += dur
	}
	return refs, nil
}

// seekWindow fetches the init segment and the index in one small range request
// and picks the fragment that contains targetMS.
func (c *Catalog) seekWindow(ctx context.Context, src streamInfo, targetMS int64) (*seekWindow, error) {
	if !src.hasSeekIndex() {
		return nil, errors.New("stream has no usable index")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, src.url, nil)
	if err != nil {
		return nil, errors.New("invalid index URL")
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", src.indexEnd))
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, errors.New("index request: " + streamErrorClass(err))
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		return nil, errors.New("index request: HTTP " + strconv.Itoa(resp.StatusCode))
	}
	buf, err := io.ReadAll(io.LimitReader(resp.Body, src.indexEnd+1))
	if err != nil || int64(len(buf)) != src.indexEnd+1 {
		return nil, errors.New("short index response")
	}
	refs, err := parseSidx(buf[src.indexStart:], src.indexStart)
	if err != nil || len(refs) == 0 {
		return nil, fmt.Errorf("index: %v", err)
	}
	pick := refs[0]
	for _, r := range refs {
		if r.offset <= src.indexEnd || r.offset >= src.length || r.size > src.length-r.offset {
			return nil, errors.New("index points outside the stream")
		}
		if r.startMS > targetMS {
			continue
		}
		pick = r
	}
	if pick.offset <= src.indexEnd || pick.offset >= src.length {
		return nil, errors.New("index points outside the stream")
	}
	win := &seekWindow{head: append([]byte(nil), buf[:src.initEnd+1]...), fragStart: pick.offset, startMS: pick.startMS, startTicks: pick.ticks}
	for _, r := range refs {
		if r.offset >= pick.offset {
			win.frags = append(win.frags, r.offset)
		}
	}
	return win, nil
}

func (src streamInfo) hasSeekIndex() bool {
	return src.initEnd > 0 && src.indexStart == src.initEnd+1 && src.indexEnd > src.indexStart && src.indexEnd < src.length && src.indexEnd <= 1<<20
}

// relayWindow serves the virtual file: init segment from memory, fragments
// from the CDN through relayAudio.
func (s *YTMPlayer) relayWindow(w http.ResponseWriter, r *http.Request, p *nativePlayer, src streamInfo, win *seekWindow) {
	total := win.length(src)
	start, end, err := byteRange(r.Header.Get("Range"), total)
	if err != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", total))
		w.WriteHeader(416)
		return
	}
	w.Header().Set("Content-Type", src.mime)
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
	w.Header().Set("Cache-Control", "no-store")
	if r.Header.Get("Range") != "" {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, total))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	head := int64(len(win.head))
	if start < head {
		if _, err := w.Write(win.head[start:min(end+1, head)]); err != nil {
			return
		}
	}
	if end < head {
		return
	}
	realStart := win.fragStart + max(start-head, 0)
	realEnd := win.fragStart + (end - head)
	// A byte range can split a moof (including the tfdt field). Read its whole
	// bounded prefix for timestamp patching, then emit only the requested slice.
	fetchStart, fetchEnd := realStart, realEnd
	for i, f := range win.frags {
		if f <= realStart && realStart-f < maxMoof {
			fetchStart = f
		}
		if f <= realEnd && realEnd-f < maxMoof {
			last := src.length - 1
			if i+1 < len(win.frags) {
				last = win.frags[i+1] - 1
			}
			fetchEnd = min(f+maxMoof-1, last)
		}
	}
	slice := &tfdtSliceWriter{ResponseWriter: w, skip: realStart - fetchStart, remaining: realEnd - realStart + 1}
	pw := &tfdtWriter{ResponseWriter: slice, pos: fetchStart, frags: win.frags, shift: win.startTicks}
	s.relayAudioRange(pw, r, p, src, fetchStart, fetchEnd, true)
	pw.flush()
}

type tfdtSliceWriter struct {
	http.ResponseWriter
	skip, remaining int64
}

func (w *tfdtSliceWriter) Write(p []byte) (int, error) {
	n := len(p)
	drop := min(w.skip, int64(n))
	w.skip -= drop
	p = p[drop:]
	keep := min(w.remaining, int64(len(p)))
	if keep > 0 {
		written, err := w.ResponseWriter.Write(p[:keep])
		w.remaining -= int64(written)
		if err != nil {
			return 0, err
		}
		if int64(written) != keep {
			return 0, io.ErrShortWrite
		}
	}
	return n, nil
}

// tfdtWriter shifts baseMediaDecodeTime in every served fragment so the virtual
// file starts at time zero. Otherwise the decoder outputs the first fragment at
// its original time and the sink waits that long in silence.
type tfdtWriter struct {
	http.ResponseWriter
	pos     int64   // real offset of the next byte written
	frags   []int64 // fragment offsets, ascending
	shift   uint64
	buf     []byte // a moof being collected
	collect bool
}

const maxMoof = 256 << 10

func (t *tfdtWriter) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		if t.collect {
			t.buf = append(t.buf, p...)
			p = nil
			if len(t.buf) < 8 {
				break
			}
			size := int(binary.BigEndian.Uint32(t.buf))
			if string(t.buf[4:8]) != "moof" || size < 8 || size > maxMoof {
				if err := t.flush(); err != nil {
					return 0, err
				}
				break
			}
			if len(t.buf) < size {
				break
			}
			patchTfdt(t.buf[:size], t.shift)
			rest := append([]byte(nil), t.buf[size:]...)
			t.buf = t.buf[:size]
			if err := t.flush(); err != nil {
				return 0, err
			}
			p = rest
			continue
		}
		next := int64(-1)
		for _, f := range t.frags {
			if f >= t.pos {
				next = f
				break
			}
		}
		if next < 0 || next >= t.pos+int64(len(p)) {
			if _, err := t.ResponseWriter.Write(p); err != nil {
				return 0, err
			}
			t.pos += int64(len(p))
			break
		}
		lead := next - t.pos
		if lead > 0 {
			if _, err := t.ResponseWriter.Write(p[:lead]); err != nil {
				return 0, err
			}
			t.pos += lead
			p = p[lead:]
		}
		t.collect = true
		t.buf = t.buf[:0]
	}
	return n, nil
}

// flush writes a pending (possibly unpatched) buffer.
func (t *tfdtWriter) flush() error {
	t.collect = false
	if len(t.buf) == 0 {
		return nil
	}
	_, err := t.ResponseWriter.Write(t.buf)
	t.pos += int64(len(t.buf))
	t.buf = t.buf[:0]
	return err
}

// patchTfdt subtracts shift from baseMediaDecodeTime in moof/traf/tfdt boxes.
func patchTfdt(moof []byte, shift uint64) {
	var walk func(b []byte)
	walk = func(b []byte) {
		for len(b) >= 8 {
			size := int(binary.BigEndian.Uint32(b))
			if size < 8 || size > len(b) {
				return
			}
			box := b[:size]
			switch string(box[4:8]) {
			case "traf":
				walk(box[8:])
			case "tfdt":
				if size >= 16 && box[8] == 0 {
					v := uint64(binary.BigEndian.Uint32(box[12:]))
					binary.BigEndian.PutUint32(box[12:], uint32(v-min(v, shift)))
				} else if size >= 20 && box[8] == 1 {
					v := binary.BigEndian.Uint64(box[12:])
					binary.BigEndian.PutUint64(box[12:], v-min(v, shift))
				}
			}
			b = b[size:]
		}
	}
	if len(moof) >= 8 {
		walk(moof[8:])
	}
}

// ── Управление через Unix-сокет ──

const maxControlRequestBytes = 512 << 10
const YTMSocketPath = "/tmp/ytm-alice-run/control.sock"

// Do handles the same request in-process and over the optional local socket.
func (s *YTMPlayer) Do(ctx context.Context, r YTMRequest) YTMResponse {
	if r.Step != "" || r.Group || r.Action == "playlist" || s.inGroup() {
		if err := validateControl(r); err == nil {
			return s.groupCommand(ctx, r)
		} else if r.Step != "" || r.Group || r.Action == "play" || r.Action == "album" || r.Action == "select" || r.Action == "jump" {
			return YTMResponse{Error: err.Error()}
		}
	}
	return s.doLocal(ctx, r)
}

func (s *YTMPlayer) doLocal(ctx context.Context, r YTMRequest) YTMResponse {
	if err := ctx.Err(); err != nil {
		return YTMResponse{Error: err.Error()}
	}
	s.mu.Lock()
	closed := s.closing
	s.mu.Unlock()
	if closed {
		return YTMResponse{Error: "плеер закрыт"}
	}
	var err error
	switch r.Action {
	case "auth-status", "auth-check", "auth-import", "auth-logout", "auth-discover", "auth-accounts", "auth-select", "auth-tv-start", "auth-tv-status", "auth-tv-cancel":
		return s.authCommand(ctx, r)
	case "search":
		tracks, e := s.Search(ctx, r.Query)
		if e != nil {
			return s.catalogError(e)
		}
		return YTMResponse{Tracks: tracks}
	case "play":
		if r.Step == "prepare" && r.Item != nil && videoID.MatchString(r.Item.ID) {
			s.mu.Lock()
			s.lookupGeneration++
			s.state.Queue = []Track{*r.Item}
			s.state.Index = 0
			s.startModeLocked(0, 0, true)
			s.mu.Unlock()
		} else {
			err = s.play(ctx, r.Query, r.Single, r.Step == "prepare")
		}
	case "album":
		if strings.TrimSpace(r.Query) == "" {
			return YTMResponse{Error: "нужно название альбома"}
		}
		err = s.play(ctx, "альбом "+strings.TrimSpace(r.Query), false, r.Step == "prepare")
	case "status", "queue":
	default:
		err = s.controlLocal(r)
	}
	if err != nil {
		return s.catalogError(err)
	}
	state := s.Status()
	return YTMResponse{State: &state}
}

func (s *YTMPlayer) controlConnection(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(85 * time.Second))
	var r YTMRequest
	if json.NewDecoder(io.LimitReader(conn, maxControlRequestBytes)).Decode(&r) != nil {
		json.NewEncoder(conn).Encode(YTMResponse{Error: "некорректный запрос"})
		return
	}
	c, cancel := context.WithTimeout(ctx, 80*time.Second)
	defer cancel()
	json.NewEncoder(conn).Encode(s.Do(c, r))
}

// Serve provides optional one-request-per-connection Unix socket control.
// An existing socket is never removed out from under another running service.
func (s *YTMPlayer) Serve(ctx context.Context, path string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return errors.New("для сокета нужен отдельный закрытый каталог (0700)")
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	defer listener.Close()
	if err := os.Chmod(path, 0600); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { listener.Close() })
	defer stop()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		go s.controlConnection(ctx, conn)
	}
}

// ── Запуск отдельной службы ──

func runYTMService() error {
	debug.SetMemoryLimit(48 << 20)
	debug.SetGCPercent(50)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	player, err := NewYTMPlayer()
	if err != nil {
		return err
	}
	defer player.Close()
	return player.Serve(ctx, YTMSocketPath)
}
