package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/ssh"
)

// Одинаковый запрос для местного плеера и для каждой удалённой колонки.
func (cmd Command) request() YTMRequest {
	switch cmd.Kind {
	case CmdNext:
		return YTMRequest{Action: "next"}
	case CmdPrevious:
		return YTMRequest{Action: "previous"}
	case CmdPlay:
		q := strings.TrimSpace(cmd.Query)
		if q == "" {
			q = defaultTrackQuery
		}
		if title, album := trimPrefixWord(q, "альбом"); album {
			return YTMRequest{Action: "album", Query: title}
		}
		return YTMRequest{Action: "play", Query: q, Single: !strings.HasPrefix(q, "треки автора ")}
	case CmdPause:
		return YTMRequest{Action: "pause"}
	case CmdResume:
		return YTMRequest{Action: "resume"}
	case CmdStop:
		return YTMRequest{Action: "stop"}
	}
	return YTMRequest{}
}

func responseError(resp YTMResponse) error {
	if resp.Error != "" {
		return errors.New(resp.Error)
	}
	if resp.State == nil {
		return errors.New("плеер не вернул состояние")
	}
	return nil
}

// Прямые вызовы по SSH адресуются только переданным колонкам.
func PlayMusic(query string, stations ...string) error {
	return RemoteControl((Command{Kind: CmdPlay, Query: query}).request(), stations...)
}
func PauseMusic(stations ...string) error {
	return RemoteControl(YTMRequest{Action: "pause"}, stations...)
}
func ResumeMusic(stations ...string) error {
	return RemoteControl(YTMRequest{Action: "resume"}, stations...)
}
func StopMusic(stations ...string) error {
	return RemoteControl(YTMRequest{Action: "stop"}, stations...)
}

func RemoteControl(r YTMRequest, stations ...string) error {
	if len(stations) == 0 {
		return errors.New("не указан адрес колонки")
	}
	if len(stations) > 1 && r.Action != "status" && r.Action != "queue" {
		// A single coordinator handles each command, including calls from a PC.
		r.Group = true
		r.Targets = stations
		resp, err := sendSSH(context.Background(), stations[0], r)
		if err != nil {
			return err
		}
		return responseError(resp)
	}
	return dispatch(context.Background(), r, stations, sendSSH)
}

type sendFunc func(context.Context, string, YTMRequest) (YTMResponse, error)

// Поиск на одной Станции не задерживает остальные. Собираем ошибки всех адресов.
func dispatch(ctx context.Context, r YTMRequest, stations []string, send sendFunc) error {
	results := make(chan error, len(stations))
	seen := make(map[string]bool)
	for _, addr := range stations {
		if seen[addr] {
			continue
		}
		seen[addr] = true
		go func() {
			resp, err := send(ctx, addr, r)
			if err == nil {
				err = responseError(resp)
			}
			if err != nil {
				err = fmt.Errorf("%s: %w", addr, err)
			}
			results <- err
		}()
	}
	var errs []error
	for range seen {
		errs = append(errs, <-results)
	}
	return errors.Join(errs...)
}

// Только управление воспроизведением. Вход, выход и импорт учётных данных
// доступны через локальные средства, но не через этот SSH-клиент.
func validateControl(r YTMRequest) error {
	if r.Auth != nil {
		return errors.New("недопустимые параметры команды")
	}
	switch r.Action {
	case "play", "album":
		if strings.TrimSpace(r.Query) == "" || len([]rune(r.Query)) > 500 {
			return errors.New("укажите название до 500 символов")
		}
	case "stop", "pause", "resume", "status", "queue", "next", "previous", "seek", "playlist":
	default:
		return errors.New("неизвестная команда плеера")
	}
	return nil
}

func socketRequest(ctx context.Context, r YTMRequest) (YTMResponse, error) {
	var resp YTMResponse
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", YTMSocketPath)
	if err != nil {
		return resp, fmt.Errorf("запустите aliceproxy или aliceproxy --ytm-serve: %w", err)
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		conn.SetDeadline(deadline)
	}
	if err = json.NewEncoder(conn).Encode(r); err != nil {
		return resp, err
	}
	err = json.NewDecoder(conn).Decode(&resp)
	if resp.State != nil {
		resp.State.Auth = nil
	}
	return resp, err
}

// --control без аргументов принимает ровно один JSON-запрос из SSH.
// Для ручной проверки есть --control status и --remote IP:2222 play НАЗВАНИЕ.
func controlCLI(mode string, args []string, in io.Reader, out io.Writer) error {
	var addr string
	if mode == "--remote" {
		if len(args) < 2 {
			return errors.New("нужны адрес:порт и действие")
		}
		addr, args = args[0], args[1:]
	}
	var r YTMRequest
	if mode == "--group" && len(args) == 0 {
		return errors.New("укажите команду для всех колонок")
	}
	fromSSH := len(args) == 0
	if fromSSH {
		if err := json.NewDecoder(io.LimitReader(in, maxControlRequestBytes)).Decode(&r); err != nil {
			return err
		}
	} else {
		r.Action = args[0]
		switch r.Action {
		case "play", "album":
			r.Query = consoleText(strings.Join(args[1:], " "))
			r.Single = r.Action == "play"
		case "seek":
			if len(args) != 2 {
				return errors.New("укажите количество секунд")
			}
			n, err := strconv.Atoi(args[1])
			if err != nil || n < 0 || n > 7200 {
				return errors.New("укажите от 0 до 7200 секунд")
			}
			r.PositionMS = int64(n) * 1000
		default:
			if len(args) != 1 {
				return errors.New("лишние аргументы")
			}
		}
	}
	if err := validateControl(r); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), sshCmdTimeout)
	defer cancel()
	var resp YTMResponse
	var err error
	if mode == "--group" {
		r.Group = true
	}
	if mode == "--remote" {
		resp, err = sendSSH(ctx, addr, r)
	} else {
		resp, err = socketRequest(ctx, r)
	}
	if err != nil {
		if !fromSSH {
			return err
		}
		resp = YTMResponse{Error: err.Error()}
	}
	if err := json.NewEncoder(out).Encode(resp); err != nil {
		return err
	}
	if fromSSH {
		return nil
	}
	return responseError(resp)
}

// Соединение живёт от обнаружения/подготовки до ответа на команду.
// Установка SSH и запуск удалённого процесса не входят в измеренный RTT.
type stationLink struct {
	addr  string
	rtt   time.Duration
	call  func(YTMRequest) (YTMResponse, error)
	close func()
}

func openStation(ctx context.Context, addr string) (*stationLink, error) {
	key, _, _, _, err := ssh.ParseAuthorizedKey([]byte(stationKey(addr)))
	if err != nil {
		return nil, fmt.Errorf("неизвестный SSH-ключ %s", addr)
	}
	cfg := &ssh.ClientConfig{User: sshUser, Auth: []ssh.AuthMethod{ssh.Password(sshPassword)}, HostKeyCallback: ssh.FixedHostKey(key)}
	conn, err := (&net.Dialer{Timeout: sshDialTimeout}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	closeLink := func() { stop(); conn.Close() }
	success := false
	defer func() {
		if !success {
			closeLink()
		}
	}()
	conn.SetDeadline(time.Now().Add(sshDialTimeout))
	c, chans, reqs, err := ssh.NewClientConn(conn, addr, cfg)
	if err != nil {
		return nil, err
	}
	client := ssh.NewClient(c, chans, reqs)
	sess, err := client.NewSession()
	if err != nil {
		return nil, err
	}
	stdin, err := sess.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := sess.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err = sess.Start("exec " + remoteProgram + " --group-link"); err != nil {
		return nil, err
	}
	enc, dec := json.NewEncoder(stdin), json.NewDecoder(stdout)
	success = true
	return &stationLink{addr: addr, close: closeLink, call: func(r YTMRequest) (YTMResponse, error) {
		var resp YTMResponse
		if err := validateControl(r); err != nil {
			return resp, err
		}
		d := sshCmdTimeout
		if r.Step == "ping" || r.Step == "apply" {
			d = sshDialTimeout
		}
		conn.SetDeadline(time.Now().Add(d))
		if err := enc.Encode(r); err != nil {
			return resp, err
		}
		err := dec.Decode(&resp)
		if err == nil && resp.Error != "" {
			err = errors.New(resp.Error)
		}
		return resp, err
	}}, nil
}

func sendSSH(ctx context.Context, addr string, r YTMRequest) (YTMResponse, error) {
	link, err := openStation(ctx, addr)
	if err != nil {
		return YTMResponse{}, err
	}
	defer link.close()
	return link.call(r)
}

func serveGroupLink(in io.Reader, out io.Writer) error {
	dec, enc := json.NewDecoder(io.LimitReader(in, maxControlRequestBytes)), json.NewEncoder(out)
	for {
		var r YTMRequest
		if err := dec.Decode(&r); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		if err := validateControl(r); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(context.Background(), sshCmdTimeout)
		resp, err := socketRequest(ctx, r)
		cancel()
		if err != nil {
			resp = YTMResponse{Error: err.Error()}
		}
		if err = enc.Encode(resp); err != nil {
			return err
		}
	}
}

// Membership is immutable until stop. A fresh ID rejects late commands from an old group.
type groupSession struct {
	plan     *siteQueue
	host, id string
	leader   bool
	members  []string
}

func (s *YTMPlayer) inGroup() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.group != nil || s.cancelGroup != nil
}

func (s *YTMPlayer) leaveGroupLocked() {
	if s.group != nil && s.group.plan != nil {
		s.state.Queue, s.state.Index = s.group.plan.tracks, s.group.plan.index
	}
	if s.groupTimer != nil {
		s.groupTimer.Stop()
		s.groupTimer = nil
	}
	if s.cancelGroup != nil {
		s.cancelGroup()
		s.cancelGroup = nil
	}
	s.group = nil
}

func groupError(err error) YTMResponse        { return YTMResponse{Error: err.Error()} }
func (s *YTMPlayer) groupStatus() YTMResponse { st := s.Status(); return YTMResponse{State: &st} }

func ownStation() (string, error) {
	ips, err := net.InterfaceAddrs()
	if err != nil {
		return "", err
	}
	for _, addr := range stations() {
		h, _, _ := net.SplitHostPort(addr)
		for _, raw := range ips {
			if ip, ok := raw.(*net.IPNet); ok && ip.IP.Equal(net.ParseIP(h)) {
				return addr, nil
			}
		}
	}
	return "", errors.New("у этой Станции нет адреса в stations.json")
}

var pingRequest = YTMRequest{Action: "status", Step: "ping"}

// Обнаружение ограничено доверенными адресами. Проверяем SSH-ключ и ответ
// работающего плеера, не полагаемся на доступность порта.
func discoverStations(ctx context.Context, own string, candidates []string) ([]*stationLink, error) {
	type result struct {
		link *stationLink
		err  error
	}
	ch := make(chan result, len(candidates))
	seen := map[string]bool{own: true}
	for _, addr := range candidates {
		if seen[addr] {
			continue
		}
		seen[addr] = true
		go func() {
			var link *stationLink
			var err error
			for i := 0; i < 2; i++ {
				if ctx.Err() != nil {
					err = ctx.Err()
					break
				}
				link, err = openStation(ctx, addr)
				if err == nil {
					var resp YTMResponse
					resp, err = link.call(pingRequest)
					if err == nil && resp.Ready != "pong" {
						err = errors.New("неподдерживаемая версия плеера")
					}
					if err == nil {
						ch <- result{link: link}
						return
					}
					link.close()
				}
			}
			ch <- result{err: fmt.Errorf("%s: %w", addr, err)}
		}()
	}
	var peers []*stationLink
	var failures []error
	for i := 1; i < len(seen); i++ {
		v := <-ch
		if v.err != nil {
			failures = append(failures, v.err)
		} else {
			peers = append(peers, v.link)
		}
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i].addr < peers[j].addr })
	return peers, errors.Join(failures...)
}

func (s *YTMPlayer) groupCommand(ctx context.Context, r YTMRequest) YTMResponse {
	if r.Step == "ping" {
		return YTMResponse{Ready: "pong"}
	}
	if r.Step == "prepare" || r.Step == "apply" {
		return s.receiveGroup(ctx, r)
	}
	if r.Action == "status" || r.Action == "queue" {
		return s.groupStatus()
	}
	s.mu.Lock()
	g := s.group
	if r.Step != "" && (r.Step != "forward" || g == nil || !g.leader || r.Session != g.id || r.Host != g.host) {
		s.mu.Unlock()
		return groupError(errors.New("группа уже сменилась"))
	}
	if r.Action == "stop" && s.cancelGroup != nil {
		s.cancelGroup()
	}
	s.mu.Unlock()
	if g != nil && !g.leader {
		// Never hold the player lock while waiting for the host to call us back.
		r.Host, r.Session, r.Step, r.Group, r.Targets = g.host, g.id, "forward", false, nil
		resp, err := sendSSH(ctx, g.host, r)
		if err != nil {
			if r.Action == "stop" {
				s.stopSession(g)
			}
			return groupError(err)
		}
		return resp
	}
	if r.Action == "playlist" && r.Query == "detach" && r.Step == "forward" && len(r.Targets) == 1 {
		if err := s.detach(ctx, r.Targets[0]); err != nil {
			return groupError(err)
		}
		return s.groupStatus()
	}
	s.groupOp.Lock()
	defer s.groupOp.Unlock()
	s.mu.Lock()
	current := s.group
	if current != nil && current.plan != nil && (r.Action == "previous" || r.Action == "next") {
		r.Query, r.Action = r.Action, "playlist"
	}
	s.mu.Unlock()
	if current != g {
		if current == nil && r.Action == "stop" {
			return s.doLocal(ctx, r)
		}
		return groupError(errors.New("группа сменилась, повторите команду"))
	}
	if r.Action == "playlist" {
		return s.playlistCommand(ctx, r, g)
	}
	if g == nil && !r.Group {
		return s.doLocal(ctx, r)
	}
	return s.runGroup(ctx, r, g)
}

func (s *YTMPlayer) stopSession(g *groupSession) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if g == nil || s.group != g {
		return
	}
	s.lookupGeneration++
	s.stopLocked()
	s.state.Status = "stopped"
	s.state.PositionMS = 0
	s.state.Error = ""
	s.leaveGroupLocked()
}

func (s *YTMPlayer) receiveGroup(ctx context.Context, r YTMRequest) YTMResponse {
	if r.Session == "" || stationKey(r.Host) == "" {
		return groupError(errors.New("неизвестный хост группы"))
	}
	s.mu.Lock()
	g := s.group
	if g == nil && r.Step == "prepare" && (r.Action == "play" || r.Action == "album") {
		g = &groupSession{host: r.Host, id: r.Session, members: append([]string(nil), r.Targets...)}
		s.group = g
	}
	if g == nil || g.host != r.Host || g.id != r.Session {
		s.mu.Unlock()
		return groupError(errors.New("нет такой группы"))
	}
	if s.groupTimer != nil {
		s.groupTimer.Stop()
		s.groupTimer = nil
	}
	if r.Step == "prepare" && !g.leader {
		// A host lost during preparation must not strand a silent player.
		s.groupTimer = time.AfterFunc(90*time.Second, func() { s.stopSession(g) })
	}
	s.mu.Unlock()
	if r.Action == "stop" {
		s.stopSession(g)
		return s.groupStatus()
	}
	if r.Step == "prepare" {
		return s.prepareGroup(ctx, r, g)
	}
	return s.doLocal(ctx, r)
}

func (s *YTMPlayer) prepareGroup(ctx context.Context, r YTMRequest, g *groupSession) YTMResponse {
	if resp := s.doLocal(ctx, r); resp.Error != "" {
		return resp
	}
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		s.mu.Lock()
		if s.group != g || s.closing {
			s.mu.Unlock()
			return groupError(context.Canceled)
		}
		if s.player != nil && s.player.hold && s.state.Status == "paused" {
			ids := make([]string, len(s.state.Queue))
			for i, t := range s.state.Queue {
				ids[i] = t.ID
			}
			ready := strconv.Itoa(s.state.Index) + ":" + strings.Join(ids, ",")
			s.mu.Unlock()
			return YTMResponse{Ready: ready}
		}
		status, msg := s.state.Status, s.state.Error
		s.mu.Unlock()
		if status == "error" || status == "stopped" {
			return groupError(fmt.Errorf("подготовка: %s %s", status, msg))
		}
		select {
		case <-ctx.Done():
			return groupError(ctx.Err())
		case <-tick.C:
		}
	}
}

func parallelStations(links []*stationLink, fn func(*stationLink) error) error {
	var wg sync.WaitGroup
	errs := make([]error, len(links))
	for i, link := range links {
		wg.Go(func() {
			if err := fn(link); err != nil {
				errs[i] = fmt.Errorf("%s: %w", link.addr, err)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// All players must confirm the same queue and selected track after native preroll.
func prepareStations(links []*stationLink, r YTMRequest) error {
	r.Step = "prepare"
	var mu sync.Mutex
	expected := ""
	return parallelStations(links, func(p *stationLink) error {
		reply, err := p.call(r)
		if err != nil {
			return err
		}
		if reply.Ready == "" {
			return errors.New("нет подтверждения готовности")
		}
		mu.Lock()
		defer mu.Unlock()
		if expected != "" && expected != reply.Ready {
			return errors.New("найдены разные записи или очереди")
		}
		expected = reply.Ready
		log.Printf("Готова %s, трек/очередь %.26s", p.addr, expected)
		return nil
	})
}

// Use the minimum of three application round trips to reduce scheduling noise.
func measureRTT(p *stationLink) error {
	p.rtt = 0
	for i := 0; i < 3; i++ {
		start := time.Now()
		resp, err := p.call(pingRequest)
		elapsed := time.Since(start)
		if err != nil {
			return err
		}
		if resp.Ready != "pong" {
			return errors.New("нет ответа на ping")
		}
		if i == 0 || elapsed < p.rtt {
			p.rtt = elapsed
		}
	}
	return nil
}

// Send at T-RTT/2. All deadlines use the host's monotonic clock.
// Do not wait for any peer's reply before triggering the next one.
func synchronize(ctx context.Context, links []*stationLink, r YTMRequest) error {
	if len(links) == 0 {
		return errors.New("нет участников")
	}
	peers := links[:len(links)-1] // host always last, RTT zero
	pingErr := parallelStations(peers, measureRTT)
	if pingErr != nil && r.Action != "stop" {
		return pingErr
	}
	sort.SliceStable(peers, func(i, j int) bool { return peers[i].rtt > peers[j].rtt })
	r.Step = "apply"
	var wg sync.WaitGroup
	errs := make([]error, len(links))
	deadline := time.Now().Add(links[0].rtt / 2)
	for i, p := range links {
		delay := time.Until(deadline.Add(-p.rtt / 2))
		if delay > 0 {
			select {
			case <-time.After(delay):
			case <-ctx.Done():
			}
		}
		if ctx.Err() != nil && r.Action != "stop" {
			errs[i] = ctx.Err()
			break
		}
		wg.Go(func() {
			_, err := p.call(r)
			if err != nil {
				errs[i] = fmt.Errorf("%s: %w", p.addr, err)
			}
		})
	}
	wg.Wait()
	for _, p := range links {
		log.Printf("Группа %s %s RTT=%s", r.Action, p.addr, p.rtt.Round(time.Microsecond))
	}
	return errors.Join(pingErr, errors.Join(errs...))
}

func (s *YTMPlayer) runGroup(parent context.Context, r YTMRequest, g *groupSession) YTMResponse {
	ctx, cancel := context.WithTimeout(parent, 70*time.Second)
	defer cancel()
	if g != nil && (r.Action == "next" || r.Action == "previous" || r.Action == "seek") {
		st := s.Status()
		if (r.Action == "next" && st.Index+1 >= len(st.Queue)) || (r.Action == "previous" && st.Index <= 0) {
			return groupError(errors.New("достигнут край очереди"))
		}
		if r.Action == "seek" && (r.PositionMS < 0 || r.PositionMS > 7200000) {
			return groupError(errors.New("позиция вне диапазона"))
		}
	}
	own, err := ownStation()
	if err != nil {
		return groupError(err)
	}
	candidates := r.Targets
	if len(candidates) == 0 {
		candidates = stations()
	}
	if g != nil {
		candidates = g.members
	}
	s.mu.Lock()
	if r.Action != "stop" {
		s.cancelGroup = cancel
	}
	s.mu.Unlock()
	defer func() { s.mu.Lock(); s.cancelGroup = nil; s.mu.Unlock() }()
	peers, discoveryErr := discoverStations(ctx, own, candidates)
	if r.announce != nil {
		var offline []string
		for _, a := range candidates {
			if a == own {
				continue
			}
			found := false
			for _, p := range peers {
				if p.addr == a {
					found = true
				}
			}
			if !found {
				offline = append(offline, a)
			}
		}
		r.announce(offline)
	}
	defer func() {
		for _, p := range peers {
			p.close()
		}
	}()
	if g == nil {
		if len(peers) == 0 {
			if r.Action == "play" || r.Action == "album" {
				r.Group = false
				return s.doLocal(ctx, r)
			}
			return groupError(errors.Join(errors.New("нет доступных соседних колонок"), discoveryErr))
		}
		if discoveryErr != nil {
			log.Printf("Пропущены недоступные колонки: %v", discoveryErr)
		}
		if r.Action != "play" && r.Action != "album" {
			return groupError(errors.New("сначала включите трек на всех колонках"))
		}
		g = &groupSession{host: own, id: rand.Text(), leader: true, members: []string{own}}
		for _, p := range peers {
			g.members = append(g.members, p.addr)
		}
		s.mu.Lock()
		if s.group != nil || s.closing || ctx.Err() != nil {
			s.mu.Unlock()
			return groupError(errors.New("уже есть активная группа"))
		}
		s.group = g
		s.mu.Unlock()
		discoveryErr = nil
	} else if discoveryErr != nil && r.Action != "stop" {
		return groupError(discoveryErr)
	}
	r.Host, r.Session, r.Targets, r.Group = g.host, g.id, g.members, false
	local := &stationLink{addr: own, call: func(q YTMRequest) (YTMResponse, error) {
		resp := s.receiveGroup(ctx, q)
		if resp.Error != "" {
			return resp, errors.New(resp.Error)
		}
		return resp, nil
	}}
	links := append(peers, local)
	prepare := r.Action == "play" || r.Action == "album" || r.Action == "next" || r.Action == "previous" || r.Action == "seek"
	if prepare {
		if r.Action == "play" || r.Action == "album" {
			var tracks []Track
			if r.Item != nil {
				tracks = []Track{*r.Item}
			} else {
				q := r.Query
				if r.Action == "album" {
					q = "альбом " + q
				}
				tracks, err = s.catalog.musicLookup(ctx, q)
				if err == nil && len(tracks) == 0 {
					err = errNoTracks
				}
				if err == nil && r.Single {
					tracks = tracks[:1]
				}
			}
			if err == nil {
				r.Action = "play"
				r.Item = &tracks[0]
				s.mu.Lock()
				g.plan = &siteQueue{tracks: tracks}
				s.mu.Unlock()
			}
		}
		if err == nil {
			err = prepareStations(links, r)
		}
		if err == nil && r.Action == "play" && r.PositionMS > 0 {
			r.Action = "seek"
			err = prepareStations(links, r)
		}
		r.Action = "resume"
	}
	if err == nil {
		err = synchronize(ctx, links, r)
	}
	if err != nil && prepare {
		// A missing ready/commit must not leave the other speakers playing alone.
		stop := YTMRequest{Action: "stop", Step: "apply", Host: g.host, Session: g.id}
		cleanup, done := context.WithTimeout(context.Background(), 8*time.Second)
		defer done()
		_ = parallelStations(peers, func(p *stationLink) error {
			if ctx.Err() == nil {
				if _, e := p.call(stop); e == nil {
					return nil
				}
			}
			_, e := sendSSH(cleanup, p.addr, stop)
			return e
		})
		s.stopSession(g)
	}
	if err = errors.Join(discoveryErr, err); err != nil {
		return groupError(err)
	}
	return s.groupStatus()
}
