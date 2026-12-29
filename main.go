package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/gorilla/websocket"
	"golang.org/x/text/encoding/charmap"
)

// ══════════════════════════ 1. Сервер прокси ══════════════════════════

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	if err := runApp(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

const usage = `Запуск без аргументов — голосовой прокси и плеер на этой Станции.
  --search "исполнитель трек"   Поиск YouTube Music без воспроизведения
  --check "исполнитель трек"    Поиск и проверка начала аудиопотока
  --ytm                         Интерактивная консоль поиска и плеера
  --ytm-local                   Прокси на 127.0.0.1 и локальный плеер Станции
  --ytm-serve                   Плеер с Unix-сокетом без голосового прокси
  --control ДЕЙСТВИЕ [ЗАПРОС]    Команда работающему плееру на этой Станции
  --group ДЕЙСТВИЕ [ЗАПРОС]      Эта Станция и соседи из stations.json
  --remote IP:ПОРТ ДЕЙСТВИЕ [ЗАПРОС]   Команда плееру другой Станции по SSH`

// ADB и старые терминалы могут передать байты CP866 или Windows-1251.
// Текст Go, распознанная речь и исправный UTF-8 не требуют преобразования.
func consoleText(s string) string {
	if utf8.ValidString(s) {
		return strings.TrimPrefix(s, "\uFEFF")
	}
	best, bestScore := "", -1<<30
	for _, enc := range []*charmap.Charmap{charmap.Windows1251, charmap.CodePage866} {
		decoded, err := enc.NewDecoder().String(s)
		if err != nil {
			continue
		}
		score := 0
		for _, r := range decoded {
			switch {
			case r >= 'а' && r <= 'я' || r == 'ё':
				score += 3
			case r >= 'А' && r <= 'Я' || r == 'Ё':
				score += 2
			case r >= 128 && !unicode.IsPunct(r) && !unicode.IsSpace(r):
				score -= 5
			}
		}
		if score > bestScore {
			best, bestScore = decoded, score
		}
	}
	return best
}

func runApp(args []string) error {
	if len(args) == 0 {
		args = []string{"--ytm-local"}
	}
	mode := args[0]
	switch mode {
	case "--group-link":
		return serveGroupLink(os.Stdin, os.Stdout)
	case "--control", "--remote", "--group":
		return controlCLI(mode, args[1:], os.Stdin, os.Stdout)
	case "-h", "--help":
		fmt.Println(usage)
		return nil
	case "--search", "--ytm-search", "--check", "--ytm-check":
		query := strings.TrimSpace(consoleText(strings.Join(args[1:], " ")))
		if query == "" {
			return errors.New("укажите название трека после " + mode)
		}
		// Для поиска на ПК не нужны ни процесс плеера, ни локальный HTTP-сервер.
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		c := newCatalog()
		defer c.http.CloseIdleConnections()
		if err := c.loadAuth(); err != nil {
			return err
		}
		return searchMusic(ctx, c, query, mode == "--check" || mode == "--ytm-check", os.Stdout)
	}
	if len(args) != 1 {
		return errors.New(usage)
	}
	switch mode {
	case "--ytm-serve":
		return runYTMService()
	case "--ytm", "--ytm-local":
		debug.SetMemoryLimit(48 << 20)
		debug.SetGCPercent(50)
		p, err := NewYTMPlayer()
		if err != nil {
			return err
		}
		defer p.Close()
		if mode == "--ytm" {
			return musicConsole(p, os.Stdin, os.Stdout)
		}
		return (&voiceProxy{local: p}).serve()
	default:
		return errors.New(usage)
	}
}

func printTracks(out io.Writer, tracks []Track) {
	fmt.Fprintf(out, "Треков: %d\n", len(tracks))
	for i, t := range tracks {
		fmt.Fprintf(out, "%2d. %s — %s  [%d:%02d]  %s\n", i+1, t.Artists, t.Title, t.DurationMS/60000, t.DurationMS/1000%60, t.ID)
	}
}

func searchMusic(ctx context.Context, c *Catalog, query string, check bool, out io.Writer) error {
	tracks, err := c.lookup(ctx, query)
	if err != nil {
		return err
	}
	if len(tracks) == 0 {
		return errNoTracks
	}
	printTracks(out, tracks)
	if !check {
		return nil
	}
	src, err := c.resolve(ctx, tracks[0].ID)
	if err != nil {
		return fmt.Errorf("получение потока первого трека: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, src.url, nil)
	if err != nil {
		return errors.New("некорректный адрес потока")
	}
	req.Header.Set("Range", "bytes=0-4095")
	resp, err := c.http.Do(req)
	if err != nil {
		// Ошибки HTTP-клиента могут содержать временную подписанную ссылку.
		return fmt.Errorf("запрос аудио: %s", streamErrorClass(err))
	}
	defer resp.Body.Close()
	var header [12]byte
	if _, err := io.ReadFull(resp.Body, header[:]); err != nil || resp.StatusCode != http.StatusPartialContent || string(header[4:8]) != "ftyp" {
		return fmt.Errorf("не удалось подтвердить MP4-поток (HTTP %d)", resp.StatusCode)
	}
	fmt.Fprintf(out, "Поток первого трека доступен (HTTP %d, %s).\n", resp.StatusCode, src.mime)
	return nil
}

const consoleHelp = `search НАЗВАНИЕ | select НОМЕР | play НАЗВАНИЕ | album НАЗВАНИЕ
pause | resume | next | previous | seek СЕКУНДЫ | queue | status | stop
login | login-status | login-cancel | auth-status | logout | help | quit`

func musicConsole(p *YTMPlayer, in io.Reader, out io.Writer) error {
	fmt.Fprintln(out, consoleHelp)
	scanner := bufio.NewScanner(in)
	var results []Track
	for {
		fmt.Fprint(out, "ytm> ")
		if !scanner.Scan() {
			return scanner.Err()
		}
		action, query, _ := strings.Cut(strings.TrimSpace(consoleText(scanner.Text())), " ")
		r := YTMRequest{Action: strings.ToLower(action), Query: strings.TrimSpace(query)}
		switch r.Action {
		case "quit", "exit":
			return nil
		case "help":
			fmt.Fprintln(out, consoleHelp)
			continue
		case "":
			continue
		case "search", "play", "album":
			if r.Query == "" {
				fmt.Fprintln(out, "Укажите название.")
				continue
			}
			r.Single = r.Action == "play"
		case "select":
			n, err := strconv.Atoi(r.Query)
			if err != nil || n < 1 || n > len(results) {
				fmt.Fprintln(out, "Выберите номер из последнего поиска.")
				continue
			}
			r.Index, r.Query = n, results[n-1].ID
		case "seek":
			n, err := strconv.Atoi(r.Query)
			if err != nil || n < 0 || n > 7200 {
				fmt.Fprintln(out, "Укажите от 0 до 7200 секунд.")
				continue
			}
			r.PositionMS = int64(n) * 1000
		case "login":
			r.Action = "auth-tv-start"
		case "login-status":
			r.Action = "auth-tv-status"
		case "login-cancel":
			r.Action = "auth-tv-cancel"
		case "logout":
			r.Action = "auth-logout"
		case "pause", "resume", "next", "previous", "queue", "status", "stop", "auth-status":
		default:
			fmt.Fprintln(out, "Неизвестная команда. Список команд — help.")
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		resp := p.Do(ctx, r)
		cancel()
		if r.Action == "search" {
			results = resp.Tracks
		}
		switch {
		case resp.Error != "":
			fmt.Fprintln(out, "Ошибка:", resp.Error)
		case r.Action == "search":
			printTracks(out, results)
		case resp.TVLogin != nil:
			login := resp.TVLogin
			fmt.Fprintln(out, "Вход:", login.Status, login.Error)
			if login.Status == "waiting" {
				fmt.Fprintf(out, "Откройте %s и введите %s. Проверьте вход командой login-status.\n", login.VerificationURL, login.UserCode)
			}
		case resp.Auth != nil:
			fmt.Fprintf(out, "Сессия сохранена: %t, проверена: %t, действительна: %t\n", resp.Auth.Configured, resp.Auth.Checked, resp.Auth.Valid)
		case r.Action == "queue":
			printTracks(out, resp.State.Queue)
		case resp.State != nil:
			st := resp.State
			fmt.Fprintf(out, "%s  %d с", st.Status, st.PositionMS/1000)
			if st.Index >= 0 && st.Index < len(st.Queue) {
				t := st.Queue[st.Index]
				fmt.Fprintf(out, "  [%d/%d] %s — %s", st.Index+1, len(st.Queue), t.Artists, t.Title)
			}
			fmt.Fprintln(out, " ", st.Error)
		}
	}
}

// Прокси и Unix-сокет используют один экземпляр плеера.
type voiceProxy struct {
	local *YTMPlayer
}

func (v *voiceProxy) serve() error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(listenPort))
	server := &http.Server{Addr: addr, Handler: http.HandlerFunc(v.eventHandler), ReadHeaderTimeout: 10 * time.Second}
	done := make(chan error, 1)
	go v.local.serveSite(ctx)
	go serveDiscovery(ctx)
	go v.local.radioLoop(ctx)
	go func() {
		done <- v.local.Serve(ctx, YTMSocketPath)
		server.Close()
	}()
	log.Printf("Голосовой прокси на %s, управление плеером через %s", addr, YTMSocketPath)
	err := server.ListenAndServe()
	cancel()
	socketErr := <-done
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return errors.Join(err, socketErr)
}

func (v *voiceProxy) eventHandler(w http.ResponseWriter, r *http.Request) {
	names := make([]string, 0, len(r.Header))
	for k := range r.Header {
		names = append(names, k)
	}
	sort.Strings(names)
	// Значения заголовков содержат токены аккаунта, поэтому пишем только имена.
	log.Printf("колонка подключилась: %s, заголовки (имена): %v", r.RemoteAddr, names)

	hdr := http.Header{}
	for k, v := range r.Header {
		if !skipHeaders[http.CanonicalHeaderKey(k)] {
			hdr[k] = v
		}
	}

	dialer := websocket.Dialer{
		Proxy:            http.ProxyFromEnvironment,
		HandshakeTimeout: 15 * time.Second,
		Subprotocols:     websocket.Subprotocols(r),
		// Большие сообщения (около 9 КБ) при буфере по умолчанию (4096) уходят
		// фрагментами, и Яндекс на них не отвечает. Буфер больше сообщения.
		WriteBufferSize: 256 * 1024,
	}
	yandexConn, resp, err := dialer.Dial(endPoint+r.URL.RequestURI(), hdr)
	if err != nil {
		if resp != nil {
			log.Printf("Ошибка подключения к Яндексу: %v (HTTP %d)", err, resp.StatusCode)
		} else {
			log.Printf("Ошибка подключения к Яндексу: %v", err)
		}
		http.Error(w, "upstream unavailable", http.StatusBadGateway)
		return
	}
	defer yandexConn.Close()
	log.Printf("Яндекс принял соединение: HTTP %d, subprotocol=%q", resp.StatusCode, yandexConn.Subprotocol())

	respHeader := http.Header{}
	if sp := yandexConn.Subprotocol(); sp != "" {
		respHeader.Set("Sec-Websocket-Protocol", sp)
	}

	clientConn, err := upgrader.Upgrade(w, r, respHeader)
	if err != nil {
		log.Printf("Ошибка апгрейда: %v", err)
		return
	}
	defer clientConn.Close()
	log.Printf("соединение с колонкой открыто, начинаю пересылку")

	// Запись в оба соединения идёт через мьютекс (см. safeConn в tts.go).
	ya := &safeConn{Conn: yandexConn}
	cl := &safeConn{Conn: clientConn}
	currentYandex.Store(ya)
	defer currentYandex.CompareAndSwap(ya, nil)
	rt.reset() // у нового соединения номера потоков начинаются заново

	errc := make(chan error, 2)
	go v.pump(clientConn, ya, false, errc)
	go v.pump(yandexConn, cl, true, errc)

	err = <-errc
	log.Printf("сессия завершена: %v", err)
}

// pump читает кадры из src и пишет их в dst. Для кадров Яндекса решение
// принимает router (передать, удержать, отбросить, выпустить нашу озвучку).
func (v *voiceProxy) pump(src *websocket.Conn, dst *safeConn, fromYandex bool, errc chan<- error) {
	tag := "колонка→Яндекс"
	if fromYandex {
		tag = "Яндекс→колонка"
	}
	for {
		messageType, payload, err := src.ReadMessage()
		if err != nil {
			errc <- fmt.Errorf("%s: чтение: %w", tag, err)
			return
		}
		if fromYandex {
			if err := v.handleFromYandex(dst, messageType, payload); err != nil {
				errc <- fmt.Errorf("%s: запись: %w", tag, err)
				return
			}
			continue
		}
		if desc, quiet := DescribeFromSpeaker(payload, true); !quiet {
			logLeg(legSpeakerToYandex, desc)
		}
		if err := dst.Write(messageType, payload); err != nil {
			errc <- fmt.Errorf("%s: запись: %w", tag, err)
			return
		}
	}
}

func (v *voiceProxy) handleFromYandex(dst *safeConn, messageType int, payload []byte) error {
	res := rt.fromYandex(payload)

	desc, quiet := DescribeFromYandex(payload, true)
	if !quiet {
		if res.pass {
			logLeg(legYandexToSpeaker, desc)
		} else {
			logLeg(legYandexHeld, desc+"  ← "+res.note)
		}
	}
	if res.pass {
		if err := dst.Write(messageType, payload); err != nil {
			return err
		}
	}
	for _, f := range res.extra {
		d, _ := DescribeFromYandex(f, false)
		logLeg(legProxyToSpeaker, "(вместо озвучки Яндекса) "+d)
		if err := dst.Write(websocket.BinaryMessage, f); err != nil {
			return err
		}
	}

	// Итоговый текст голосового запроса: проверяем, не команда ли это для музыки.
	if text, final, ok := AsrText(payload); ok && final && text != "" {
		if ref := asrRef(payload); ref != "" {
			v.handleVoiceCommand(text, ref)
		}
	}
	return nil
}

// ══════════════════════════ 2. Голосовые команды ══════════════════════════

type CommandKind int

const (
	CmdNone CommandKind = iota
	CmdPlay
	CmdPause
	CmdResume
	CmdStop
	CmdNext
	CmdPrevious
)

func (k CommandKind) String() string {
	switch k {
	case CmdNext:
		return "следующий трек"
	case CmdPrevious:
		return "предыдущий трек"
	case CmdPlay:
		return "включить музыку"
	case CmdPause:
		return "пауза"
	case CmdResume:
		return "продолжить"
	case CmdStop:
		return "остановить"
	}
	return "нет команды"
}

// Command: разобранная голосовая команда.
type Command struct {
	Kind        CommandKind
	Query       string // для CmdPlay: что искать (пусто: трек по умолчанию)
	AllStations bool
}

func normalize(s string) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			return unicode.ToLower(r)
		}
		return ' '
	}, s)
	return strings.Join(strings.Fields(s), " ")
}

func inList(t string, list []string) bool {
	for _, item := range list {
		if normalize(item) == t {
			return true
		}
	}
	return false
}

func trimSuffixPhrase(t string, suffixes []string) (string, bool) {
	for _, s := range suffixes {
		s = normalize(s)
		if t == s {
			return "", true
		}
		if rest, ok := strings.CutSuffix(t, " "+s); ok {
			return rest, true
		}
	}
	return t, false
}

func trimPrefixWord(t, w string) (string, bool) {
	if t == w {
		return "", true
	}
	return strings.CutPrefix(t, w+" ")
}

func stripLeadingWords(t string, words []string) string {
	for {
		first, rest, _ := strings.Cut(t, " ")
		if !inList(first, words) {
			return t
		}
		t = rest
	}
}

func parseCommand(text string) Command { return parseMusicCommand(text, false) }
func parseMusicCommand(text string, grouped bool) Command {
	return parseWithPreference(text, grouped, false, false)
}
func parseWithPreference(text string, grouped, optional, required bool) Command {
	t, _ := trimPrefixWord(normalize(text), "алиса")
	if t == "" {
		return Command{}
	}
	// Маркер группы бывает до или после названия. Сравниваем целые слова.
	all := false
	for _, phrase := range allStationsSuffixes {
		marker := " " + normalize(phrase) + " "
		if len(marker) > 2 && strings.Contains(" "+t+" ", marker) {
			t = strings.TrimSpace(strings.ReplaceAll(" "+t+" ", marker, " "))
			all = true
		}
	}
	t, yt := trimSuffixPhrase(t, youtubeSuffixes)

	// Управление: фраза целиком.
	switch {
	case inList(t, nextPhrases):
		return Command{Kind: CmdNext, AllStations: all}
	case inList(t, previousPhrases):
		return Command{Kind: CmdPrevious, AllStations: all}
	case inList(t, pausePhrases):
		return Command{Kind: CmdPause, AllStations: all}
	case inList(t, resumePhrases):
		return Command{Kind: CmdResume, AllStations: all}
	case inList(t, stopPhrases):
		return Command{Kind: CmdStop, AllStations: all}
	}

	// «включи ...»
	rest, ok := trimPrefixWord(t, normalize(verbPlay))
	if !ok || required && !yt {
		return Command{}
	}
	if inList(rest, defaultMusicPhrases) || (rest == "" && yt) {
		return Command{Kind: CmdPlay, AllStations: all}
	}
	query := stripLeadingWords(rest, fillerWords)
	_, album := trimPrefixWord(rest, "альбом")
	if !optional && !yt && !((all || grouped) && (query != rest || album)) {
		return Command{} // «включи свет» не должно запускать поиск.
	}
	return Command{Kind: CmdPlay, Query: query, AllStations: all} // пустой Query = трек по умолчанию
}

// handleVoiceCommand вызывается из pump и ДОЛЖНА возвращаться сразу: пока она
// работает, кадры Яндекса не доходят до колонки. Всё долгое идёт в горутинах.
func (v *voiceProxy) handleVoiceCommand(text, ref string) {
	grouped := v.local.inGroup()
	required := v.local.preferences().Required
	cmd := parseWithPreference(text, grouped, !required, required)
	if cmd.Kind == CmdNone {
		return
	}
	if _, dup := handledReq.LoadOrStore(ref, true); dup {
		return
	}

	log.Printf("Команда: %s, на всех колонках: %t", cmd.Kind, cmd.AllStations)

	var speak func([]string)
	switch cmd.Kind {
	case CmdPlay:
		v.local.mu.Lock()
		leader := v.local.group == nil || v.local.group.leader
		v.local.mu.Unlock()
		if cmd.AllStations && leader {
			rt.register(ref, "pending-"+ref)
			var once sync.Once
			speak = func(offline []string) { once.Do(func() { sendTts(announcement(cmd, false, offline), ref) }) }
		} else {
			sendTts(announcement(cmd, grouped, nil), ref)
		}
	case CmdResume:
		sendTts(silentTTS, ref)
	}
	go func() {
		if speak != nil {
			defer speak(nil)
		}
		if err := v.executeAnnounced(cmd, speak); err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("Ошибка команды %s: %v", cmd.Kind, err)
		}
	}()
}

func (v *voiceProxy) executeMusicCommand(cmd Command) error {
	return v.executeAnnounced(cmd, nil)
}
func (v *voiceProxy) executeAnnounced(cmd Command, speak func([]string)) error {
	r := cmd.request()
	r.announce = speak
	if r.Action == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Second)
	defer cancel()
	r.Group = cmd.AllStations

	return responseError(v.local.Do(ctx, r))
}
