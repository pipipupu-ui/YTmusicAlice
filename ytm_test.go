package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/text/encoding/charmap"
)

// ── Поиск и управление тестовым процессом ──

// Re-exec this test binary in place of the Station-only GStreamer helper.
// "playing" requires an actual HTTP transfer from the loopback relay.
func TestMain(m *testing.M) {
	if len(os.Args) == 2 && strings.HasPrefix(os.Args[1], "http://127.0.0.1:") {
		if ffmpeg := os.Getenv("YTM_TEST_FFMPEG"); ffmpeg != "" {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			cmd := exec.CommandContext(ctx, ffmpeg, "-nostdin", "-v", "error", "-i", os.Args[1], "-t", "1.2", "-map", "0:a:0", "-ar", "8000", "-ac", "1", "-f", "s16le", "pipe:1")
			pcm, err := cmd.Output()
			cancel()
			if err != nil || len(pcm) < 16000 {
				os.Exit(5)
			}
		} else {
			res, err := http.Get(os.Args[1])
			if err != nil {
				os.Exit(2)
			}
			b, err := io.ReadAll(res.Body)
			res.Body.Close()
			if err != nil || res.StatusCode != 200 || string(b) != "sample-audio" {
				os.Exit(3)
			}
		}
		fmt.Println(`{"event":"playing"}`)
		fmt.Println(`{"event":"position","position_ms":1200}`)
		lines := bufio.NewScanner(os.Stdin)
		for lines.Scan() {
			switch lines.Text() {
			case "pause":
				fmt.Println(`{"event":"paused"}`)
			case "resume":
				fmt.Println(`{"event":"playing"}`)
			case "stop":
				os.Exit(0)
			case "finish":
				fmt.Println(`{"event":"eos"}`)
				os.Exit(0)
			}
		}
		os.Exit(4)
	}
	os.Exit(m.Run())
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func testPlayer(t *testing.T) *YTMPlayer {
	t.Helper()
	t.Setenv("YTM_ALICE_DATA", t.TempDir())
	t.Setenv("YTM_TEST_FFMPEG", "")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("YTM_ALICE_PLAYER", exe)
	s, err := NewYTMPlayer()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	s.catalog.setSignatureTimestamp(1234)
	s.catalog.auth = &Credentials{Cookie: "SAPISID=test", AuthUser: "0"}
	s.catalog.http.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		var body map[string]any
		if r.Body != nil {
			defer r.Body.Close()
			json.NewDecoder(r.Body).Decode(&body)
		}
		status := 200
		var raw string
		switch r.URL.Path {
		case "/youtubei/v1/search":
			if body["query"] == "Album" || body["query"] == "album" {
				if body["params"] != "EgWKAQIYAWoMEA4QChADEAQQCRAF" {
					t.Error("wrong album filter")
				}
				raw = `{"musicTwoRowItemRenderer":{"browseId":"MPREb_test"}}`
			} else {
				raw = `{"musicResponsiveListItemRenderer":{"videoId":"abcdefghijk","title":{"simpleText":"Example"}}}`
			}
		case "/youtubei/v1/browse":
			if body["browseId"] == "MPREb_test" {
				raw = `{"items":[{"playlistPanelVideoRenderer":{"videoId":"abcdefghijk","title":{"simpleText":"First"}}}],"nextContinuationData":{"continuation":"page2"}}`
			} else if body["continuation"] == "page2" {
				raw = `{"playlistPanelVideoRenderer":{"videoId":"12345678901","title":{"simpleText":"Second"}}}`
			} else {
				t.Errorf("unexpected browse request")
			}
		case "/youtubei/v1/player":
			raw = `{"playabilityStatus":{"status":"OK"},"streamingData":{"adaptiveFormats":[{"mimeType":"audio/mp4","audioChannels":2,"contentLength":"12","url":"https://test.googlevideo.com/audio"}]}}`
		case "/audio":
			if r.Header.Get("Range") != "bytes=0-11" || r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "" {
				t.Error("invalid CDN request")
			}
			raw = "sample-audio"
			status = 206
		default:
			return nil, fmt.Errorf("unexpected request %s", r.URL.Path)
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(raw)), Header: make(http.Header)}, nil
	})
	return s
}

func waitPlaying(t *testing.T, s *YTMPlayer, index int) {
	t.Helper()
	for deadline := time.Now().Add(8 * time.Second); time.Now().Before(deadline); {
		state := s.Status()
		if state.Status == "playing" && state.Index == index && state.PositionMS == 1200 {
			return
		}
		if state.Status == "error" {
			t.Fatal(state.Error)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("playback timeout: %+v", s.Status())
}

func TestSearchCommand(t *testing.T) {
	s := testPlayer(t)
	var out strings.Builder
	transport := s.catalog.http.Transport
	requested := false
	s.catalog.http.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/audio" {
			return transport.RoundTrip(r)
		}
		requested = true
		if r.Header.Get("Range") != "bytes=0-4095" {
			t.Error("expected a short range request")
		}
		return &http.Response{StatusCode: 206, Body: io.NopCloser(strings.NewReader("\x00\x00\x00\x18ftypisom"))}, nil
	})
	if err := searchMusic(t.Context(), s.catalog, "Example", false, &out); err != nil || requested || !strings.Contains(out.String(), "abcdefghijk") {
		t.Fatal(err, out.String())
	}
	out.Reset()
	if err := searchMusic(t.Context(), s.catalog, "Example", true, &out); err != nil || !requested || strings.Contains(out.String(), "googlevideo.com") {
		t.Fatal(err, out.String())
	}
}

func TestMusicConsole(t *testing.T) {
	s := testPlayer(t)
	var out strings.Builder
	if err := musicConsole(s, strings.NewReader("search Example\nselect 1\nquit\n"), &out); err != nil {
		t.Fatal(err)
	}
	waitPlaying(t, s, 0)
	if !strings.Contains(out.String(), "Example") {
		t.Fatal(out.String())
	}
	if err := musicConsole(s, strings.NewReader("pause\nstatus\nstop\n"), &out); err != nil || !strings.Contains(out.String(), "paused") || s.Status().Status != "stopped" {
		t.Fatal(err, out.String())
	}
}

func TestLocalVoiceCommands(t *testing.T) {
	s := testPlayer(t)
	v := voiceProxy{local: s}
	run := func(text string) {
		t.Helper()
		if err := v.executeMusicCommand(parseCommand(text)); err != nil {
			t.Fatal(text, err)
		}
	}
	run("Включи Example на ютубе")
	waitPlaying(t, s, 0)
	run("Пауза")
	if s.Status().Status != "paused" {
		t.Fatal(s.Status())
	}
	run("Продолжи")
	waitPlaying(t, s, 0)
	run("Включи альбом Album на ютубе")
	waitPlaying(t, s, 0)
	if len(s.Status().Queue) != 2 {
		t.Fatal(s.Status())
	}
	run("Следующий трек")
	waitPlaying(t, s, 1)
	run("Предыдущий трек")
	waitPlaying(t, s, 0)
	run("Алиса, дальше")
	waitPlaying(t, s, 1)
	run("Назад")
	waitPlaying(t, s, 0)
	run("Выключи музыку")
	if s.Status().Status != "stopped" {
		t.Fatal(s.Status())
	}
}

func TestGroupCommands(t *testing.T) {
	for _, tt := range []struct{ phrase, action, query string }{
		{"Включи Example на ютубе на всех колонках", "play", "example"},
		{"Включи трек Example на всех станциях", "play", "example"},
		{"Включи на всех станциях альбом Album на ютубе", "album", "album"},
		{"На всех колонках, поставь на паузу", "pause", ""},
		{"Продолжи на всех станциях", "resume", ""},
		{"Выключи музыку на всех колонках", "stop", ""},
	} {
		cmd := parseCommand(tt.phrase)
		r := cmd.request()
		if !cmd.AllStations || r.Action != tt.action || r.Query != tt.query || r.Single != (tt.action == "play") {
			t.Fatalf("%q: %+v", tt.phrase, r)
		}
	}
	if parseCommand("включи свет на всех колонках").Kind != CmdNone || parseCommand("пауза").AllStations {
		t.Fatal("unrelated or local command forwarded")
	}
	if validateControl(YTMRequest{Action: "auth-logout"}) == nil {
		t.Fatal("account management over the playback channel")
	}
}

var allStations = []string{
	"192.168.1.110:2222",
	"192.168.1.111:2222",
}

// Публичные ключи Dropbear. При смене прошивки сверить заново через ADB.
var stationKeys = map[string]string{
	"192.168.1.110:2222": "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAINbqLbEeCrFHExEQdeyR0fjx11h811G1wFVGdYNKNM1V",
	"192.168.1.111:2222": "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIC+ERteHssz8W1EE9Vz5BCFG6pXZDZzs18pLftawNWYk",
}

func TestGroupDispatch(t *testing.T) {
	local, peer := testPlayer(t), testPlayer(t)
	if err := saveConfig("stations.json", stationKeys); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	nodes := []*YTMPlayer{peer, local}
	var links []*stationLink
	for i, node := range nodes {
		links = append(links, &stationLink{addr: allStations[1-i], call: func(q YTMRequest) (YTMResponse, error) {
			out := node.Do(ctx, q)
			if out.Error != "" {
				return out, fmt.Errorf("%s", out.Error)
			}
			return out, nil
		}})
	}
	cmd := parseCommand("Включи Example на всех станциях на ютубе")
	r := cmd.request()
	r.Host = allStations[0]
	r.Session = "test-group"
	r.Targets = allStations
	if err := prepareStations(links, r); err != nil {
		t.Fatal(err)
	}
	for _, node := range nodes {
		st := node.Status()
		if st.Status != "paused" || !st.GroupActive || st.GroupHost != r.Host || len(st.GroupMembers) != 2 {
			t.Fatal(st)
		}
	}
	run := func(action string) {
		t.Helper()
		r.Action = action
		if err := synchronize(ctx, links, r); err != nil {
			t.Fatal(err)
		}
	}
	run("resume")
	waitPlaying(t, local, 0)
	waitPlaying(t, peer, 0)
	run("pause")
	if local.Status().Status != "paused" || peer.Status().Status != "paused" {
		t.Fatal("group pause")
	}
	run("resume")
	waitPlaying(t, local, 0)
	waitPlaying(t, peer, 0)
	run("stop")
	for _, node := range nodes {
		st := node.Status()
		if st.Status != "stopped" || st.GroupActive || st.GroupHost != "" {
			t.Fatal(st)
		}
		r.Step = "apply"
		r.Action = "resume"
		if node.Do(ctx, r).Error == "" {
			t.Fatal("accepted stale command")
		}
	}
}

func TestGroupBarrierAndTiming(t *testing.T) {
	fast := &stationLink{addr: "fast"}
	slow := &stationLink{addr: "slow"}
	self := &stationLink{addr: "self"}
	links := []*stationLink{fast, slow, self}
	sent := make(chan string, 3)
	for _, p := range links {
		p.call = func(r YTMRequest) (YTMResponse, error) {
			switch r.Step {
			case "prepare":
				return YTMResponse{Ready: p.addr}, nil
			case "ping":
				if p == self {
					t.Error("self ping")
				}
				if p == slow {
					time.Sleep(50 * time.Millisecond)
				} else {
					time.Sleep(20 * time.Millisecond)
				}
				return YTMResponse{Ready: "pong"}, nil
			}
			sent <- p.addr
			return YTMResponse{}, nil
		}
	}
	if prepareStations(links, YTMRequest{Action: "play"}) == nil {
		t.Fatal("different IDs accepted")
	}
	if err := synchronize(t.Context(), links, YTMRequest{Action: "pause"}); err != nil {
		t.Fatal(err)
	}
	if <-sent != "slow" || <-sent != "fast" || <-sent != "self" {
		t.Fatal("incorrect send order")
	}
	if c := parseMusicCommand("включи песню группа крови", true); c.Kind != CmdPlay || c.Query != "группа крови" {
		t.Fatal(c)
	}
}

func TestPlayback(t *testing.T) {
	s := testPlayer(t)
	tracks, err := s.Search(t.Context(), "Example")
	if err != nil || len(tracks) != 1 || tracks[0].ID != "abcdefghijk" {
		t.Fatalf("search: %v %v", tracks, err)
	}
	if err = s.Play(t.Context(), "Example"); err != nil {
		t.Fatal(err)
	}
	waitPlaying(t, s, 0)
	if err = s.Seek(time.Second); err == nil {
		t.Fatal("missing seek index accepted")
	}
	if err = s.Pause(); err != nil || s.Status().Status != "paused" {
		t.Fatal("pause", err)
	}
	if err = s.Resume(); err != nil {
		t.Fatal(err)
	}
	waitPlaying(t, s, 0)
	if err = s.Stop(); err != nil || s.Status().Status != "stopped" {
		t.Fatal("stop", err)
	}
}

func TestAlbum(t *testing.T) {
	s := testPlayer(t)
	if err := s.PlayAlbum(t.Context(), "Album"); err != nil {
		t.Fatal(err)
	}
	waitPlaying(t, s, 0)
	q := s.Status().Queue
	if len(q) != 2 || q[1].Title != "Second" {
		t.Fatal(q)
	}
	s.mu.Lock()
	err := s.player.send("finish")
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	waitPlaying(t, s, 1)
	if err := s.Previous(); err != nil {
		t.Fatal(err)
	}
	waitPlaying(t, s, 0)
	if err := s.Next(); err != nil {
		t.Fatal(err)
	}
	waitPlaying(t, s, 1)
}

func TestControlConnection(t *testing.T) {
	s := testPlayer(t)
	a, b := net.Pipe()
	defer b.Close()
	go s.controlConnection(context.Background(), a)
	if err := json.NewEncoder(b).Encode(YTMRequest{Action: "play", Query: "Example", Single: true}); err != nil {
		t.Fatal(err)
	}
	var res YTMResponse
	if err := json.NewDecoder(b).Decode(&res); err != nil || res.Error != "" || res.State == nil {
		t.Fatal(err, res)
	}
	waitPlaying(t, s, 0)
	if res := s.Do(t.Context(), YTMRequest{Action: "auth-import"}); res.Error == "" {
		t.Fatal("accepted missing credentials")
	}
}

func TestFeaturedArtists(t *testing.T) {
	tracks := []Track{{ID: "abcdefghijk", Artists: "Daft Punk, Pharrell Williams, Nile Rodgers", Title: "Get Lucky (feat. Pharrell Williams)"}}
	if len(relevantSongs("Daft Punk Get Lucky", tracks)) != 1 {
		t.Fatal("lead artist and title should match")
	}
}

func TestSelect(t *testing.T) {
	s := testPlayer(t)
	tracks, err := s.Search(t.Context(), "Example")
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Select(1, "wrong"); err == nil {
		t.Fatal("stale result accepted")
	}
	if err = s.Select(1, tracks[0].ID); err != nil {
		t.Fatal(err)
	}
	waitPlaying(t, s, 0)
}

// ── Вход по коду на тестовых данных ──

func TestTVLoginWaitsInTheBackgroundAndSavesTheSession(t *testing.T) {
	t.Setenv("YTM_ALICE_DATA", t.TempDir())
	old := tvPollUnit
	tvPollUnit = time.Millisecond
	defer func() { tvPollUnit = old }()
	pages := 0
	script := tvScriptTransport(t, &pages)
	polls := make(chan struct{}, 10)
	c := newCatalog()
	c.http = &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/o/oauth2/device/code":
			return tvReply(200, `{"device_code":"dev-1","user_code":"ABC-DEF","verification_url":"https://www.google.com/device","expires_in":600,"interval":5}`), nil
		case "/o/oauth2/token":
			polls <- struct{}{}
			if len(polls) < 2 {
				return tvReply(428, `{"error":"authorization_pending"}`), nil
			}
			return tvReply(200, `{"access_token":"access-1","refresh_token":"refresh-1","expires_in":3600}`), nil
		case "/youtubei/v1/account/accounts_list":
			if r.Header.Get("Authorization") != "Bearer access-1" {
				t.Error("account checked without the new token")
			}
			return tvReply(200, `{"accountName":{"simpleText":"TV Fixture"}}`), nil
		}
		return script(r)
	})}
	s := &YTMPlayer{catalog: c}
	out := s.authCommand(context.Background(), YTMRequest{Action: "auth-tv-start"})
	if out.Error != "" || out.TVLogin == nil || out.TVLogin.Status != "waiting" || out.TVLogin.UserCode != "ABC-DEF" {
		t.Fatalf("start: %+v", out)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		out = s.authCommand(context.Background(), YTMRequest{Action: "auth-tv-status"})
		if out.TVLogin.Status != "waiting" || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if out.TVLogin.Status != "done" || out.Auth == nil || !out.Auth.Valid || out.Auth.Account.Name != "TV Fixture" {
		t.Fatalf("status: %+v %+v", out.TVLogin, out.Auth)
	}
	if got := c.credentials(); !got.isTV() || got.TV.RefreshToken != "refresh-1" {
		t.Fatal("TV session not stored")
	}
	if strings.Contains(out.TVLogin.UserCode+out.TVLogin.Error, "dev-1") {
		t.Fatal("device code exposed")
	}
}

func TestTVLoginCancelStopsWaiting(t *testing.T) {
	t.Setenv("YTM_ALICE_DATA", t.TempDir())
	old := tvPollUnit
	tvPollUnit = time.Millisecond
	defer func() { tvPollUnit = old }()
	pages := 0
	script := tvScriptTransport(t, &pages)
	c := newCatalog()
	c.http = &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/o/oauth2/device/code":
			return tvReply(200, `{"device_code":"dev-1","user_code":"ABC-DEF","verification_url":"https://www.google.com/device","expires_in":600,"interval":5}`), nil
		case "/o/oauth2/token":
			return tvReply(428, `{"error":"authorization_pending"}`), nil
		}
		return script(r)
	})}
	s := &YTMPlayer{catalog: c}
	if out := s.authCommand(context.Background(), YTMRequest{Action: "auth-tv-start"}); out.Error != "" {
		t.Fatal(out.Error)
	}
	s.authCommand(context.Background(), YTMRequest{Action: "auth-tv-cancel"})
	time.Sleep(30 * time.Millisecond)
	if out := s.authCommand(context.Background(), YTMRequest{Action: "auth-tv-status"}); out.TVLogin.Status != "idle" || c.credentials() != nil {
		t.Fatalf("cancelled login: %+v", out.TVLogin)
	}
}

const tvTestClientID = "123-fixture.apps.googleusercontent.com"

func tvReply(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}
}

func tvScriptTransport(t *testing.T, pages *int) transportFunc {
	return func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "www.youtube.com" || r.Header.Get("Authorization") != "" {
			t.Fatalf("unexpected request %s", r.URL)
		}
		switch r.URL.Path {
		case "/tv":
			*pages++
			return tvReply(200, `<html><script id="base-js" src="/s/_/kabuki/_/js/m=base" nonce="x"></script></html>`), nil
		case "/s/_/kabuki/_/js/m=base":
			return tvReply(200, `var a={clientId:"`+tvTestClientID+`",Xb:"fixture-secret"};`), nil
		}
		t.Fatalf("unexpected path %s", r.URL.Path)
		return nil, nil
	}
}

// TestLocalDecode exercises fragmented AAC/MP4, HTTP ranges and seek without YouTube.
func TestLocalDecode(t *testing.T) {
	ffmpeg := os.Getenv("YTM_TEST_FFMPEG")
	if ffmpeg == "" {
		t.Skip("set YTM_TEST_FFMPEG for the offline decoder test")
	}
	file := filepath.Join(t.TempDir(), "tone.mp4")
	cmd := exec.CommandContext(t.Context(), ffmpeg, "-nostdin", "-v", "error", "-f", "lavfi", "-i", "sine=frequency=440:duration=10", "-c:a", "aac", "-movflags", "empty_moov+default_base_moof+global_sidx", "-frag_duration", "1000000", file)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generate MP4: %v %s", err, out)
	}
	audio, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	idx := bytes.Index(audio, []byte("sidx")) - 4
	if idx < 1 {
		t.Fatal("missing sidx")
	}
	size := int(binary.BigEndian.Uint32(audio[idx:]))
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "tone.mp4", time.Time{}, bytes.NewReader(audio))
	}))
	defer origin.Close()
	s := testPlayer(t)
	t.Setenv("YTM_TEST_FFMPEG", ffmpeg)
	if _, err := s.Search(t.Context(), "Example"); err != nil {
		t.Fatal(err)
	}
	s.catalog.http.Transport = http.DefaultTransport
	const id = "abcdefghijk"
	s.catalog.streams[id] = streamInfo{id: id, url: origin.URL, mime: "audio/mp4", length: int64(len(audio)), until: time.Now().Add(time.Minute), initEnd: int64(idx - 1), indexStart: int64(idx), indexEnd: int64(idx + size - 1)}
	if err := s.Select(1, id); err != nil {
		t.Fatal(err)
	}
	waitPlaying(t, s, 0)
	if err := s.Seek(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		st := s.Status()
		if st.Status == "error" {
			t.Fatal(st.Error)
		}
		if st.Status == "playing" && st.PositionMS >= 5000 && st.PositionMS <= 6200 {
			t.Logf("Decoded after seek, position %d ms", st.PositionMS)
			if err := s.Stop(); err != nil {
				t.Fatal(err)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("seek timeout: %+v", s.Status())
}

// ── Проверка с YouTube Music по запросу ──

// Opt-in only. Never reuse a session from the machine running the test.
func TestRussianInput(t *testing.T) {
	const title = "Кино Группа крови"
	for _, enc := range []*charmap.Charmap{charmap.CodePage866, charmap.Windows1251} {
		raw, err := enc.NewEncoder().String(title)
		if err != nil || consoleText(raw) != title {
			t.Fatalf("%s: %q, %v", enc, consoleText(raw), err)
		}
	}
	if consoleText(title) != title || consoleText("\uFEFF"+title) != title {
		t.Fatal("UTF-8 changed")
	}
	cmd := parseCommand("Включи трек Кино Группа крови на всех колонках")
	r := cmd.request()
	if !cmd.AllStations || !r.Single || r.Query != "кино группа крови" {
		t.Fatal(cmd, r)
	}
}

func TestLiveRussian(t *testing.T) {
	if os.Getenv("YTM_LIVE_TEST") != "1" {
		t.Skip("set YTM_LIVE_TEST=1")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	c := newCatalog()
	defer c.http.CloseIdleConnections()
	for _, query := range []string{"Кино Группа крови", "Хаски Панелька"} {
		tracks, err := c.playLookup(ctx, query)
		if err != nil || len(tracks) == 0 || len(relevantSongs(query, tracks[:1])) != 1 {
			t.Fatalf("%s: %v, matches %d", query, err, len(tracks))
		}
		t.Logf("%s -> %s — %s [%s]", query, tracks[0].Artists, tracks[0].Title, tracks[0].ID)
	}
}

// Real audio on both configured speakers. Opt in separately from catalog tests.
func TestTwoStations(t *testing.T) {
	if os.Getenv("YTM_TWO_STATIONS") != "1" {
		t.Skip("set YTM_TWO_STATIONS=1 for audible playback")
	}
	if len(allStations) != 2 || allStations[0] == allStations[1] {
		t.Fatal("expected two different stations")
	}
	state := func(addr string) YTMState {
		t.Helper()
		resp, err := sendSSH(t.Context(), addr, YTMRequest{Action: "status"})
		if err != nil {
			t.Fatal(addr, err)
		}
		if err = responseError(resp); err != nil {
			t.Fatal(addr, err)
		}
		return *resp.State
	}
	for _, addr := range allStations {
		if st := state(addr); st.Status != "stopped" {
			t.Fatalf("%s already busy: %s", addr, st.Status)
		}
	}
	stopped := false
	defer func() {
		if !stopped {
			if err := StopMusic(allStations[1]); err != nil {
				t.Error(err)
			}
		}
	}()
	const q = "Кино Группа крови"
	if err := PlayMusic(q, allStations...); err != nil {
		t.Fatal(err)
	}
	wait := func(want string) []int64 {
		t.Helper()
		deadline := time.Now().Add(40 * time.Second)
		for {
			a, b := state(allStations[0]), state(allStations[1])
			if a.Status == "error" || b.Status == "error" || time.Now().After(deadline) {
				t.Fatalf("want %s, got %s (%s) and %s (%s)", want, a.Status, a.Error, b.Status, b.Error)
			}
			if a.Status == want && b.Status == want {
				for _, st := range []YTMState{a, b} {
					if want == "stopped" {
						if st.GroupActive || st.GroupHost != "" {
							t.Fatal("group not cleared")
						}
					} else if !st.GroupActive || st.GroupHost != allStations[0] || len(st.GroupMembers) != 2 {
						t.Fatal("wrong group membership")
					}
				}
				if want == "playing" {
					for _, st := range []YTMState{a, b} {
						if st.Index < 0 || st.Index >= len(st.Queue) || len(relevantSongs(q, st.Queue[st.Index:st.Index+1])) != 1 {
							t.Fatal("unexpected song")
						}
					}
					if a.Queue[a.Index].ID != b.Queue[b.Index].ID {
						t.Fatal("different track IDs")
					}
					t.Log("same track", a.Queue[a.Index].ID)
				}
				t.Logf("%s on both, positions %d and %d ms", want, a.PositionMS, b.PositionMS)
				return []int64{a.PositionMS, b.PositionMS}
			}
			time.Sleep(300 * time.Millisecond)
		}
	}
	before := wait("playing")
	time.Sleep(1200 * time.Millisecond)
	after := wait("playing")
	if after[0] <= before[0] || after[1] <= before[1] {
		t.Fatal("playback did not advance on both stations")
	}
	if err := PauseMusic(allStations[1]); err != nil {
		t.Fatal(err)
	}
	wait("paused")
	if err := ResumeMusic(allStations[0]); err != nil {
		t.Fatal(err)
	}
	wait("playing")
	if err := StopMusic(allStations[1]); err != nil {
		t.Fatal(err)
	}
	wait("stopped")
	stopped = true
}

func TestLive(t *testing.T) {
	if os.Getenv("YTM_LIVE_TEST") != "1" {
		t.Skip("set YTM_LIVE_TEST=1 for public YouTube Music")
	}
	t.Setenv("YTM_ALICE_DATA", t.TempDir())
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("YTM_ALICE_PLAYER", exe)
	s, err := NewYTMPlayer()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	tracks, err := s.Search(ctx, "Daft Punk Get Lucky")
	if err != nil {
		t.Fatal(err)
	}
	if len(tracks) == 0 {
		t.Fatal("empty search")
	}
	t.Logf("Search returned %d tracks, first: %s — %s", len(tracks), tracks[0].Artists, tracks[0].Title)
	t.Run("Album", func(t *testing.T) {
		album, err := s.Search(ctx, "альбом Daft Punk Random Access Memories")
		if err != nil {
			t.Fatal(err)
		}
		if len(album) < 2 {
			t.Fatal("incomplete album")
		}
		t.Logf("Album returned %d tracks", len(album))
	})
	t.Run("Stream", func(t *testing.T) {
		src, err := s.catalog.resolve(ctx, tracks[0].ID)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, "GET", src.url, nil)
		if err != nil {
			t.Fatal("invalid media URL")
		}
		req.Header.Set("Range", "bytes=0-4095")
		res, err := s.catalog.http.Do(req)
		if err != nil {
			t.Fatal("media request failed")
		}
		defer res.Body.Close()
		header := make([]byte, 12)
		if _, err := io.ReadFull(res.Body, header); err != nil || res.StatusCode != 206 || !strings.Contains(string(header), "ftyp") {
			t.Fatalf("expected MP4, HTTP %d", res.StatusCode)
		}
	})

	t.Run("Decode", func(t *testing.T) {
		if os.Getenv("YTM_TEST_FFMPEG") == "" {
			t.Skip("set YTM_TEST_FFMPEG to decode audio")
		}
		if err := s.Play(ctx, "Daft Punk Get Lucky"); err != nil {
			t.Fatal(err)
		}
		waitForAudio := func(minPosition int64) YTMState {
			t.Helper()
			for deadline := time.Now().Add(50 * time.Second); time.Now().Before(deadline); {
				st := s.Status()
				if st.Status == "error" {
					t.Fatal(st.Error)
				}
				if st.Status == "playing" && st.PositionMS >= minPosition {
					return st
				}
				time.Sleep(50 * time.Millisecond)
			}
			t.Fatal("decode timeout")
			return YTMState{}
		}
		st := waitForAudio(1200)
		t.Logf("Decoded audio through the local relay: %s", st.Queue[0].Title)
		if err := s.Pause(); err != nil || s.Status().Status != "paused" {
			t.Fatal("pause", err)
		}
		if err := s.Resume(); err != nil {
			t.Fatal(err)
		}
		waitForAudio(1200)
		if err := s.Seek(60 * time.Second); err != nil {
			t.Fatal(err)
		}
		st = waitForAudio(10000)
		t.Logf("Decoded after seek, position %d ms", st.PositionMS)
		if err := s.Stop(); err != nil || s.Status().Status != "stopped" {
			t.Fatal("stop", err)
		}
	})
}
