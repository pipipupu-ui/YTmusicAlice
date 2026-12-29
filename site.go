package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed site/index.html site/app.css
var siteFiles embed.FS

var panelHTTP = &http.Client{
	Timeout:       900 * time.Millisecond,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	Transport:     &http.Transport{IdleConnTimeout: 20 * time.Second},
}

// Only the host holds the editable queue. Older stations still support play by URL.
func hostQueue(ctx context.Context, st *YTMState) bool {
	if !slices.Contains(stations(), st.GroupHost) {
		return false
	}
	host, _, err := net.SplitHostPort(st.GroupHost)
	if err != nil || net.ParseIP(host) == nil {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+net.JoinHostPort(host, "22222")+"/api", strings.NewReader(`{"action":"queue"}`))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := panelHTTP.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	var v YTMState
	if res.StatusCode != 200 || json.NewDecoder(io.LimitReader(res.Body, 2<<20)).Decode(&v) != nil || v.GroupHost != st.GroupHost || !v.GroupActive {
		return false
	}
	st.Index, st.Queue, st.Autoplay = v.Index, v.Queue, v.Autoplay
	return true
}

type sitePanel struct {
	player          *YTMPlayer
	mixer           sync.Mutex
	volume, restore int
	checked         time.Time
	mu              sync.Mutex
	selected        []string
	results         []Track
	epoch           uint64
}

func (s *YTMPlayer) serveSite(ctx context.Context) {
	srv := &http.Server{Addr: ":22222", Handler: &sitePanel{player: s}, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 90 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16384}
	go func() { <-ctx.Done(); srv.Close() }()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Printf("Сайт %s: %v", srv.Addr, err)
	}
}

type siteCommand struct {
	Filter     string `json:"filter"`
	Enabled    *bool  `json:"enabled"`
	Action     string `json:"action"`
	Query      string `json:"query"`
	ID         string `json:"id"`
	Index      int    `json:"index"`
	PositionMS int64  `json:"position_ms"`
	Volume     *int   `json:"volume"`
}

func (p *sitePanel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	remote, _, _ := net.SplitHostPort(r.RemoteAddr)
	host, _, _ := net.SplitHostPort(r.Host)
	local, _ := r.Context().Value(http.LocalAddrContextKey).(*net.TCPAddr)
	ip := net.ParseIP(remote)
	origin := r.Header.Get("Origin")
	if local == nil || !(ip.IsPrivate() || ip.IsLoopback()) || !(local.IP.Equal(net.ParseIP(host)) || host == "localhost" && local.IP.IsLoopback()) || origin != "" && origin != "http://"+r.Host {
		http.Error(w, "Запрещено", 403)
		return
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; img-src 'self' https://*.ytimg.com https://*.googleusercontent.com https://*.ggpht.com data:; frame-ancestors 'none'; base-uri 'none'")
	if r.Method == "GET" && (r.URL.Path == "/" || r.URL.Path == "/app.css") {
		file, mime := "site/index.html", "text/html"
		if r.URL.Path == "/app.css" {
			file, mime = "site/app.css", "text/css"
		}
		b, _ := siteFiles.ReadFile(file)
		w.Header().Set("Content-Type", mime+"; charset=utf-8")
		w.Write(b)
		return
	}
	if r.URL.Path != "/api" {
		http.NotFound(w, r)
		return
	}
	if r.Method != "POST" || r.Header.Get("Content-Type") != "application/json" {
		http.Error(w, "Нужен POST JSON", 400)
		return
	}
	var c siteCommand
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
	dec.DisallowUnknownFields()
	if dec.Decode(&c) != nil {
		http.Error(w, "Неверная команда", 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 80*time.Second)
	defer cancel()
	own, err := ownStation()
	if err != nil {
		own = local.String()
	}
	w.Header().Set("Content-Type", "application/json")
	data, err := p.command(ctx, c, own)
	if err != nil {
		w.WriteHeader(400)
		data = map[string]string{"error": err.Error()}
	}
	json.NewEncoder(w).Encode(data)
}

var mixerLevel = regexp.MustCompile(`\[(\d+)%\]`)

func (p *sitePanel) sound(ctx context.Context, action string, val *int) (int, error) {
	p.mixer.Lock()
	defer p.mixer.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cmd := func(args ...string) (int, error) {
		out, err := exec.CommandContext(ctx, "amixer", args...).Output()
		m := mixerLevel.FindSubmatch(out)
		if err != nil || m == nil {
			return -1, errors.New("регулятор Master недоступен")
		}
		p.volume, _ = strconv.Atoi(string(m[1]))
		p.checked = time.Now()
		if p.volume > 0 {
			p.restore = p.volume
		}
		return p.volume, nil
	}
	if action == "status" && time.Since(p.checked) < 3*time.Second {
		return p.volume, nil
	}
	if action != "volume" {
		n, err := cmd("sget", "Master")
		if err != nil || action == "status" {
			return n, err
		}
		level := 0
		if n == 0 {
			level = p.restore
			if level == 0 {
				level = 10
			}
		}
		val = &level
	}
	if val == nil || *val < 0 || *val > 100 {
		return -1, errors.New("громкость от 0 до 100")
	}
	return cmd("sset", "Master", strconv.Itoa(*val)+"%")
}

func (p *sitePanel) command(ctx context.Context, c siteCommand, own string) (any, error) {
	s := p.player
	c.Query = strings.TrimSpace(c.Query)
	if len([]rune(c.Query)) > 500 {
		return nil, errors.New("запрос длиннее 500 символов")
	}
	st := s.Status()
	p.mu.Lock()
	selected := slices.Clone(p.selected)
	p.mu.Unlock()
	var req YTMRequest
	switch c.Action {
	case "discover":
		n, e := scanStations()
		return map[string]int{"found": n}, e
	case "required", "autoplay":
		return true, s.configure(c.Action, c.Enabled)
	case "status", "queue":
		st.Auth = nil
		st.LoggedIn = false
		if c.Action == "queue" {
			return st, nil
		}
		if st.GroupActive {
			selected = st.GroupMembers
			if st.GroupHost != own {
				hostQueue(ctx, &st)
			}
		}
		vol, _ := p.sound(ctx, "status", nil)
		return map[string]any{"settings": s.preferences(), "player": st, "volume": vol, "own": own, "stations": stations(), "selected": selected}, nil
	case "volume", "mute":
		n, err := p.sound(ctx, c.Action, c.Volume)
		return map[string]int{"volume": n}, err
	case "search":
		epoch := s.catalog.authEpoch.Load()
		var tracks []Track
		var err error
		if c.Query == "" {
			return nil, errNoTracks
		}
		if c.Filter == "artists" || c.Filter == "albums" {
			tracks, err = s.catalog.collections(ctx, c.Query, c.Filter)
		} else {
			tracks, err = s.catalog.lookup(ctx, c.Query)
		}
		if err != nil {
			return nil, err
		}
		p.mu.Lock()
		if p.epoch != epoch {
			p.results = nil
			p.epoch = epoch
		}
		p.results = append(p.results, tracks...)
		if len(p.results) > 512 {
			p.results = slices.Clone(p.results[len(p.results)-512:])
		}
		p.mu.Unlock()
		return map[string]any{"tracks": tracks}, nil
	case "station":
		if own == c.ID || !slices.Contains(stations(), c.ID) || !slices.Contains(stations(), own) {
			return nil, errors.New("неизвестная колонка")
		}
		if st.GroupActive {
			if st.GroupHost != own || !slices.Contains(st.GroupMembers, c.ID) {
				return nil, errors.New("сначала завершите текущую группу")
			}
			return true, s.detach(ctx, c.ID)
		}
		if i := slices.Index(selected, c.ID); i >= 0 {
			selected = slices.Delete(selected, i, i+1)
		} else {
			if _, err := sendSSH(ctx, c.ID, pingRequest); err != nil {
				return nil, err
			}
			selected = append(selected, c.ID)
		}
		if st.Status != "playing" || len(selected) == 0 {
			p.mu.Lock()
			p.selected = selected
			p.mu.Unlock()
			return true, nil
		}
		req = YTMRequest{Action: "playlist", Query: "current", PositionMS: st.PositionMS}
	case "disconnect":
		if !st.GroupActive || st.GroupHost == own {
			return nil, errors.New("нет подключения к хосту")
		}
		s.mu.Lock()
		g := s.group
		s.mu.Unlock()
		if g == nil || g.leader {
			return nil, errors.New("группа изменилась")
		}
		_, err := sendSSH(ctx, g.host, YTMRequest{Action: "playlist", Query: "detach", Step: "forward", Session: g.id, Host: g.host, Targets: []string{own}})
		if err != nil {
			return nil, errors.New("хост не подтвердил отключение. Для остановки всей группы нажмите «Стоп»")
		}
		return true, nil
	case "command":
		q, _ := trimPrefixWord(normalize(c.Query), "алиса")
		cmd := parseMusicCommand(q, st.GroupActive)
		if cmd.request().Action == "" {
			cmd = parseMusicCommand(q+" на ютубе", st.GroupActive)
		}
		req = cmd.request()
		if req.Action == "" {
			return nil, errors.New("команда не распознана")
		}
		req.Group = cmd.AllStations && !st.GroupActive && (req.Action == "play" || req.Action == "album")
	case "play":
		req = YTMRequest{Action: "play", Query: c.Query, Single: true}
	case "pick", "add", "remove", "up", "clear", "jump", "history", "collection":
		req = YTMRequest{Action: "playlist", Query: c.Action, Index: c.Index, Item: &Track{ID: c.ID}}
		if c.Action == "pick" || c.Action == "add" || c.Action == "collection" {
			p.mu.Lock()
			for i := len(p.results) - 1; i >= 0 && p.epoch == s.catalog.authEpoch.Load(); i-- {
				if t := p.results[i]; t.ID == c.ID {
					req.Item = &t
					break
				}
			}
			p.mu.Unlock()
			if req.Item.Title == "" {
				return nil, errors.New("повторите поиск")
			}
			if c.Action == "collection" {
				if !strings.HasPrefix(c.ID, "UC") && !strings.HasPrefix(c.ID, "MPRE") {
					return nil, errNoTracks
				}
				req = YTMRequest{Action: "play", Query: "collection:" + c.ID}
			}
		}
	case "next", "previous", "stop", "pause", "resume", "seek":
		req = YTMRequest{Action: c.Action, PositionMS: c.PositionMS}
	default:
		return nil, errors.New("неизвестная команда")
	}
	if !st.GroupActive && len(selected) > 0 && !req.Group {
		switch req.Action {
		case "resume":
			req = YTMRequest{Action: "playlist", Query: "current", PositionMS: st.PositionMS}
		case "next", "previous":
			req = YTMRequest{Action: "playlist", Query: req.Action}
		}
		if req.Action == "play" || req.Action == "album" || req.Action == "playlist" && slices.Contains([]string{"pick", "history", "jump", "current", "next", "previous"}, req.Query) {
			req.Group = true
			req.Targets = selected
		}
	}
	if err := validateControl(req); err != nil {
		return nil, err
	}
	if req.Action == "playlist" && st.GroupActive && st.GroupHost != own && !hostQueue(ctx, &st) {
		if req.Query != "pick" && req.Query != "jump" {
			return nil, errors.New("для редактирования очереди обновите программу на хосте")
		}
		if !videoID.MatchString(c.ID) {
			return nil, errors.New("нет трека")
		}
		req = YTMRequest{Action: "play", Query: "https://music.youtube.com/watch?v=" + c.ID, Single: true}
	}
	out := s.Do(ctx, req)
	if out.Error != "" {
		return nil, errors.New(out.Error)
	}
	if req.Group || req.Action == "stop" {
		p.mu.Lock()
		p.selected = nil
		p.mu.Unlock()
	}
	return true, nil
}

type siteQueue struct {
	tracks []Track
	index  int
}

func (q *siteQueue) change(r YTMRequest) (bool, error) {
	i := q.index + 1 + r.Index
	switch r.Query {
	case "add", "pick":
		if r.Item == nil || !videoID.MatchString(r.Item.ID) || r.Item.Title == "" {
			return false, errors.New("нет трека")
		}
		if len(q.tracks) >= 512 && r.Query == "add" {
			return false, errors.New("очередь заполнена")
		}
		t := *r.Item
		t.ThumbnailURL = safeThumbnail(t.ThumbnailURL)
		if len(q.tracks) == 0 {
			q.index = -1
		}
		if r.Query == "add" {
			pos := len(q.tracks)
			for j := q.index + 1; j < len(q.tracks); j++ {
				if q.tracks[j].Radio {
					pos = j
					break
				}
			}
			for j := pos; j < len(q.tracks); j++ {
				if q.tracks[j].Radio && q.tracks[j].ID == t.ID {
					q.tracks = slices.Delete(q.tracks, j, j+1)
					break
				}
			}
			q.tracks = slices.Insert(q.tracks, pos, t)
			return false, nil
		}
		if len(q.tracks) >= 512 && q.index >= 0 {
			q.tracks = q.tracks[1:]
			q.index--
		}
		q.index++
		for k := q.index; k < len(q.tracks); k++ {
			if q.tracks[k].Radio && q.tracks[k].ID == t.ID {
				q.tracks = slices.Delete(q.tracks, k, k+1)
				break
			}
		}
		q.tracks = slices.Insert(q.tracks, q.index, t)
	case "clear":
		if len(q.tracks) > 0 {
			q.tracks = q.tracks[:q.index+1]
		}
		return false, nil
	case "history":
		if r.Index < 0 || r.Index > q.index || r.Index >= len(q.tracks) || r.Item == nil || q.tracks[r.Index].ID != r.Item.ID {
			return false, errors.New("очередь изменилась")
		}
		q.index = r.Index
	case "remove", "up", "jump":
		if r.Item == nil || r.Index < 0 || i <= q.index || i >= len(q.tracks) || q.tracks[i].ID != r.Item.ID {
			return false, errors.New("очередь изменилась")
		}
		if r.Query == "remove" {
			q.tracks = slices.Delete(q.tracks, i, i+1)
			return false, nil
		}
		if r.Query == "up" {
			if r.Index > 0 {
				q.tracks[i], q.tracks[i-1] = q.tracks[i-1], q.tracks[i]
			}
			return false, nil
		}
		q.index = i
	case "current":
		if q.index < 0 {
			q.index = 0
		}
	case "next":
		q.index++
	case "previous":
		q.index--
	default:
		return false, errors.New("неизвестное действие с очередью")
	}
	if q.index < 0 || q.index >= len(q.tracks) {
		return false, errors.New("достигнут край очереди")
	}
	return true, nil
}

func (s *YTMPlayer) playlistCommand(ctx context.Context, r YTMRequest, g *groupSession) YTMResponse {
	s.mu.Lock()
	if s.group != g || s.closing || ctx.Err() != nil {
		s.mu.Unlock()
		return groupError(errors.New("плеер недоступен"))
	}
	q := siteQueue{tracks: slices.Clone(s.state.Queue), index: s.state.Index}
	if g != nil && g.plan != nil {
		q = siteQueue{tracks: slices.Clone(g.plan.tracks), index: g.plan.index}
	}
	play, err := q.change(r)
	if err != nil {
		s.mu.Unlock()
		return groupError(err)
	}
	if g == nil && !r.Group {
		s.state.Queue, s.state.Index = q.tracks, q.index
		if play {
			s.lookupGeneration++
			s.startLocked(0, 0)
		}
		s.mu.Unlock()
		return s.groupStatus()
	}
	if !play && g != nil && len(s.state.Queue) == 1 {
		g.plan = &q
		s.mu.Unlock()
		return s.groupStatus()
	}
	if !play && (g == nil || s.state.Status != "playing") {
		s.mu.Unlock()
		return groupError(errors.New("возобновите воспроизведение альбома для изменения очереди"))
	}
	if !play {
		r.PositionMS = s.state.PositionMS
	}
	s.mu.Unlock()
	id := q.tracks[q.index].ID
	result := s.runGroup(ctx, YTMRequest{Action: "play", Query: "https://music.youtube.com/watch?v=" + id, Item: &q.tracks[q.index], Single: true, Group: r.Group, Targets: r.Targets, PositionMS: r.PositionMS}, g)
	if result.Error != "" {
		return result
	}
	s.mu.Lock()
	if s.group != nil && s.group.leader && len(s.state.Queue) == 1 && s.state.Queue[0].ID == id {
		s.group.plan = &q
	}
	s.mu.Unlock()
	return s.groupStatus()
}

func (s *YTMPlayer) detach(ctx context.Context, peer string) error {
	s.groupOp.Lock()
	defer s.groupOp.Unlock()
	s.mu.Lock()
	g := s.group
	s.mu.Unlock()
	if g == nil || !g.leader || peer == g.host || !slices.Contains(g.members, peer) {
		return errors.New("группа изменилась")
	}
	_, err := sendSSH(ctx, peer, YTMRequest{Action: "stop", Step: "apply", Host: g.host, Session: g.id})
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.group != g {
		return errors.New("группа изменилась")
	}
	members := slices.DeleteFunc(slices.Clone(g.members), func(v string) bool { return v == peer })
	if len(members) == 1 {
		s.leaveGroupLocked()
	} else {
		s.group = &groupSession{id: g.id, host: g.host, leader: true, members: members, plan: g.plan}
	}
	return nil
}
