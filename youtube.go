package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	_ "embed"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	yt "github.com/kkdai/youtube/v2"
	"github.com/tdewolff/parse/v2"
	"github.com/tdewolff/parse/v2/js"
)

// ── Каталог YouTube Music, треки и выбор аудиопотока ──

func dataDir() string {
	if s := os.Getenv("YTM_ALICE_DATA"); s != "" {
		return s
	}
	if s := os.Getenv("YAM_VAR"); s != "" {
		return filepath.Join(s, "local.ytm-alice")
	}
	root := os.Getenv("YAM_ROOT")
	if root == "" {
		root = "/data/yam"
	}
	return filepath.Join(root, "var", "local.ytm-alice")
}

func stationCertPool(paths ...string) *x509.CertPool {
	roots, _ := x509.SystemCertPool()
	if roots == nil {
		roots = x509.NewCertPool()
	}
	for _, path := range paths {
		if pem, err := os.ReadFile(path); err == nil {
			roots.AppendCertsFromPEM(pem)
		}
	}
	return roots
}
func newCatalog() *Catalog {
	roots := stationCertPool("/system/vendor/quasar/certs/ca-certificates.crt", "/system/vendor/quasar/ca-certificates.crt")
	h := &http.Client{Timeout: 40 * time.Second, Transport: &http.Transport{Proxy: http.ProxyFromEnvironment, TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}, MaxIdleConns: 4, MaxIdleConnsPerHost: 2, IdleConnTimeout: 30 * time.Second, ResponseHeaderTimeout: 15 * time.Second}}
	return &Catalog{http: h, cache: map[string]catalogEntry{}, streams: map[string]streamInfo{}}
}

type Track struct {
	Radio        bool   `json:"radio,omitempty"`
	ID           string `json:"id"`
	Title        string `json:"title"`
	Artists      string `json:"artists"`
	DurationMS   int64  `json:"duration_ms"`
	ThumbnailURL string `json:"thumbnail_url,omitempty"`
}

// Only return image URLs. Image bytes are fetched and cached by the browser.
func safeThumbnail(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Port() != "" || len(raw) > 2048 {
		return ""
	}
	h := strings.ToLower(u.Hostname())
	for _, domain := range []string{"ytimg.com", "googleusercontent.com", "ggpht.com"} {
		if h == domain || strings.HasSuffix(h, "."+domain) {
			return raw
		}
	}
	return ""
}

func fallbackThumbnail(id string) string {
	if !videoID.MatchString(id) {
		return ""
	}
	return "https://i.ytimg.com/vi/" + id + "/hqdefault.jpg"
}

func thumbnailURL(item any) string {
	paths := [][]any{{"thumbnail", "musicThumbnailRenderer", "thumbnail", "thumbnails"}, {"thumbnail", "thumbnails"}, {"thumbnails"}}
	for _, path := range paths {
		images, ok := get(item, path...).([]any)
		if !ok {
			continue
		}
		best, bestScore := "", 1<<30
		for _, im := range images {
			u := safeThumbnail(str(get(im, "url")))
			if u == "" {
				continue
			}
			width, _ := get(im, "width").(float64)
			score := int(width) - 512
			if score < 0 {
				score = -score
			}
			if score < bestScore {
				best, bestScore = u, score
			}
		}
		if best != "" {
			return best
		}
	}
	return ""
}

type Catalog struct {
	http          *http.Client
	playerSource  string
	mu            sync.Mutex
	cache         map[string]catalogEntry
	streams       map[string]streamInfo
	authMu        sync.RWMutex
	authChange    sync.Mutex
	auth          *Credentials
	authEpoch     atomic.Uint64
	authResult    AuthStatus
	authCheckedAt time.Time
	// YouTube TV client and its short-lived access token (see tv_oauth.go).
	tvMu          sync.Mutex
	tvClient      tvClient
	tvClientAt    time.Time
	tvAccess      string
	tvAccessFor   string
	tvAccessUntil time.Time
	tvLoginMu     sync.Mutex
	tvLogin       TVLoginState
	tvLoginCancel context.CancelFunc
	tvLoginID     uint64
	// YouTube answers 429 to a rate-limited IP; back off instead of retrying.
	limitMu      sync.Mutex
	limitedUntil time.Time
	limitBackoff time.Duration
	// One library client for all tracks so its visitor id and player JS caches work.
	ytMu      sync.Mutex
	ytClient  *yt.Client
	ytCreated time.Time
	// Signature timestamp of the current player program; see music_player.go.
	stsMu     sync.Mutex
	playerSTS int
}
type catalogEntry struct {
	tracks []Track
	until  time.Time
}
type streamInfo struct {
	url, mime                     string
	length                        int64
	until                         time.Time
	id                            string
	initEnd, indexStart, indexEnd int64
}

var videoID = regexp.MustCompile(`^[A-Za-z0-9_-]{11}$`)

func init() {
	// ANDROID_VR URLs can stop serving ranges beyond the preview window.
	// VISIONOS supports full-file playback and seeking without cookies/PO tokens.
	yt.DefaultClient = yt.ClientInfo{Name: "VISIONOS", Version: "1.02", DeviceModel: "RealityDevice17,1", UserAgent: "Mozilla/5.0 (Macintosh; Intel Mac OS X 15_7_3) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Safari/605.1.15"}
}

func get(x any, path ...any) any {
	for _, k := range path {
		switch key := k.(type) {
		case string:
			m, ok := x.(map[string]any)
			if !ok {
				return nil
			}
			x = m[key]
		case int:
			a, ok := x.([]any)
			if !ok || key < 0 || key >= len(a) {
				return nil
			}
			x = a[key]
		}
	}
	return x
}
func str(x any) string { s, _ := x.(string); return s }
func text(x any) string {
	if s := str(get(x, "simpleText")); s != "" {
		return s
	}
	var parts []string
	if a, ok := get(x, "runs").([]any); ok {
		for _, v := range a {
			parts = append(parts, str(get(v, "text")))
		}
	}
	return strings.Join(parts, "")
}
func clockMS(s string) int64 {
	var n int64
	for _, v := range strings.Split(s, ":") {
		p, e := strconv.ParseInt(v, 10, 64)
		if e != nil {
			return 0
		}
		n = n*60 + p
	}
	return n * 1000
}
func firstKey(x any, key string) string {
	switch v := x.(type) {
	case map[string]any:
		if s := str(v[key]); s != "" {
			return s
		}
		// Sort-priority avoids taking a recommendation ID from a context menu.
		for _, k := range []string{"playlistItemData", "navigationEndpoint", "overlay", "flexColumns", "playNavigationEndpoint", "watchEndpoint", "browseEndpoint", "runs"} {
			if s := firstKey(v[k], key); s != "" {
				return s
			}
		}
	case []any:
		for _, a := range v {
			if s := firstKey(a, key); s != "" {
				return s
			}
		}
	}
	return ""
}
func parseTracks(root any) []Track {
	tracks := []Track{}
	seen := map[string]bool{}
	var walk func(any)
	walk = func(x any) {
		switch v := x.(type) {
		case map[string]any:
			if z, ok := v["tileRenderer"]; ok {
				if t, ok := parseTile(z); ok && !seen[t.ID] {
					seen[t.ID] = true
					tracks = append(tracks, t)
				}
				return
			}
			for _, kind := range []string{"musicResponsiveListItemRenderer", "playlistPanelVideoRenderer", "musicTwoRowItemRenderer"} {
				if z, ok := v[kind]; ok {
					id := firstKey(z, "videoId")
					if videoID.MatchString(id) && !seen[id] {
						title := text(get(z, "flexColumns", 0, "musicResponsiveListItemFlexColumnRenderer", "text"))
						if title == "" {
							title = text(get(z, "title"))
						}
						artists := text(get(z, "longBylineText"))
						if artists == "" {
							artists = text(get(z, "shortBylineText"))
						}
						duration := text(get(z, "lengthText"))
						if a, ok := get(z, "flexColumns", 1, "musicResponsiveListItemFlexColumnRenderer", "text", "runs").([]any); ok {
							var names []string
							for _, run := range a {
								bid := str(get(run, "navigationEndpoint", "browseEndpoint", "browseId"))
								s := str(get(run, "text"))
								if strings.HasPrefix(bid, "UC") {
									names = append(names, s)
								}
								if strings.Contains(s, ":") && clockMS(s) > 0 {
									duration = s
								}
							}
							artists = strings.Join(names, ", ")
						}
						if duration == "" {
							duration = text(get(z, "fixedColumns", 0, "musicResponsiveListItemFixedColumnRenderer", "text"))
						}
						if title == "" {
							title = id
						}
						t := Track{ID: id, Title: title, Artists: artists, DurationMS: clockMS(duration), ThumbnailURL: thumbnailURL(z)}
						if t.ThumbnailURL == "" {
							t.ThumbnailURL = fallbackThumbnail(id)
						}
						if t.DurationMS <= 7200000 {
							tracks = append(tracks, t)
							seen[id] = true
						}
					}
					return
				}
			}
			// JSON objects are unordered; preserve the order in their contents arrays.
			keys := make([]string, 0, len(v))
			for k := range v {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				walk(v[k])
			}
		case []any:
			for _, z := range v {
				walk(z)
			}
		}
	}
	walk(root)

	return tracks
}
func (c *Catalog) request(ctx context.Context, endpoint string, body map[string]any) (map[string]any, error) {
	return c.requestWithAuth(ctx, endpoint, body, c.credentials())
}
func (c *Catalog) requestWithAuth(ctx context.Context, endpoint string, body map[string]any, auth *Credentials) (map[string]any, error) {
	return c.requestWithClient(ctx, endpoint, body, auth, "WEB_REMIX")
}
func (c *Catalog) requestWithClient(ctx context.Context, endpoint string, body map[string]any, auth *Credentials, clientName string) (map[string]any, error) {
	if auth.isTV() {
		if tvServes(endpoint, body) {
			return c.tvRequest(ctx, endpoint, body, auth)
		}
		// Search, player and queue lookups go publicly, or with the optional cookies.
		auth = auth.cookieSession()
	}
	if endpoint == "player" {
		if err := c.playbackLimit(); err != nil {
			return nil, err
		}
	}
	prefix := "1."
	if clientName == "WEB" {
		prefix = "2."
	}
	user := map[string]any{}
	if auth != nil && auth.PageID != "" {
		user["onBehalfOfUser"] = auth.PageID
	}
	clientContext := map[string]any{"clientName": clientName, "clientVersion": prefix + time.Now().UTC().Format("20060102") + ".01.00", "hl": "ru", "gl": "US"}
	body["context"] = map[string]any{"client": clientContext, "user": user}
	raw, _ := json.Marshal(body)
	req, _ := http.NewRequestWithContext(ctx, "POST", "https://music.youtube.com/youtubei/v1/"+endpoint+"?alt=json", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "https://music.youtube.com")
	req.Header.Set("User-Agent", "Mozilla/5.0")
	if auth != nil {
		auth.apply(req, time.Now())
	}
	client := *c.http
	// A login redirect must never receive a copied Cookie/Authorization header.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New("YouTube Music: network unavailable")
	}
	defer resp.Body.Close()
	if endpoint == "player" && resp.StatusCode == http.StatusTooManyRequests {
		return nil, c.noteRateLimit()
	}
	if resp.StatusCode != 200 {
		if auth != nil && (resp.StatusCode == 401 || resp.StatusCode == 403) {
			c.setAuthResult(auth, nil, errSessionExpired)
			return nil, errSessionExpired
		}
		return nil, fmt.Errorf("YouTube Music: HTTP %d", resp.StatusCode)
	}
	var out map[string]any
	if err = json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&out); err != nil {
		return nil, errors.New("YouTube Music: некорректный ответ сервера")
	}
	if auth != nil && responseLoggedOut(out) {
		c.setAuthResult(auth, nil, errSessionExpired)
		return nil, errSessionExpired
	}
	return out, nil
}
func (c *Catalog) lookup(ctx context.Context, q string) ([]Track, error) {
	q = strings.TrimSpace(q)
	if !utf8.ValidString(q) || strings.ContainsRune(q, utf8.RuneError) || strings.Trim(q, "? ") == "" && q != "" {
		return nil, errors.New("повреждён текст запроса, проверьте кодировку ввода UTF-8")
	}
	if q == "" || len([]rune(q)) > 500 {
		return nil, errors.New("нужен запрос до 500 символов")
	}
	queryKey := strings.ToLower(q)
	if isLikedQuery(q) {
		if err := c.requireAuth(ctx); err != nil {
			return nil, err
		}
	}
	key := fmt.Sprintf("%d:%s", c.authEpoch.Load(), queryKey)
	c.mu.Lock()
	hit, ok := c.cache[key]
	c.mu.Unlock()
	if ok && time.Now().Before(hit.until) {
		return append([]Track(nil), hit.tracks...), nil
	}
	var tracks []Track
	var err error
	// A song name is not always a valid URL («100% …»): Parse then returns
	// nil, so only a parsed query can be a link.
	u, parseErr := url.Parse(q)
	if isLikedQuery(q) {
		tracks, err = c.browse(ctx, "VLLM")
	} else if parseErr == nil && u.Scheme != "" {
		host := strings.ToLower(u.Hostname())
		if (u.Scheme != "http" && u.Scheme != "https") || !(host == "youtu.be" || host == "youtube.com" || host == "www.youtube.com" || host == "music.youtube.com") {
			return nil, errors.New("поддерживаются только ссылки YouTube")
		}
		if list := u.Query().Get("list"); list != "" {
			tracks, err = c.browse(ctx, "VL"+list)
		} else {
			id := u.Query().Get("v")
			if host == "youtu.be" {
				id = strings.Trim(u.Path, "/")
			}
			if !videoID.MatchString(id) {
				return nil, errors.New("неверный ID трека")
			}
			v, e := c.trackVideo(ctx, id)
			err = e
			if e == nil {
				tracks = []Track{{ID: id, Title: v.Title, Artists: v.Author, DurationMS: v.Duration.Milliseconds(), ThumbnailURL: fallbackThumbnail(id)}}
			}
		}
	} else {
		kind := "songs"
		term := q
		if strings.HasPrefix(queryKey, "альбом ") {
			kind = "albums"
			term = strings.TrimSpace(q[len("альбом "):])
		}
		if strings.HasPrefix(queryKey, "плейлист ") {
			kind = "playlists"
			term = strings.TrimSpace(q[len("плейлист "):])
		}
		params := "EgWKAQIIAWoMEA4QChADEAQQCRAF"
		if kind == "albums" {
			params = "EgWKAQIYAWoMEA4QChADEAQQCRAF"
		}
		if kind == "playlists" {
			params = "Eg-KAQwIABAAGAAgACgBMABqChAEEAMQCRAFEAo%3D"
		}
		var data map[string]any
		data, err = c.requestWithAuth(ctx, "search", map[string]any{"query": term, "params": params}, nil)
		if err == nil {
			if kind == "songs" {
				tracks = parseTracks(data)
			} else {
				id := findBrowse(data, kind)
				if id == "" {
					err = errors.New("альбом или плейлист не найден")
				} else {
					tracks, err = c.browse(ctx, id)
				}
			}
		}
	}
	if err != nil {
		return nil, err
	}
	if len(tracks) == 0 {
		return nil, errNoTracks
	}
	c.mu.Lock()
	if len(c.cache) >= 64 {
		c.cache = map[string]catalogEntry{}
	}
	c.cache[key] = catalogEntry{append([]Track(nil), tracks...), time.Now().Add(15 * time.Minute)}
	c.mu.Unlock()
	return tracks, nil
}
func findBrowse(x any, kind string) string {
	switch v := x.(type) {
	case map[string]any:
		for _, k := range []string{"musicResponsiveListItemRenderer", "musicTwoRowItemRenderer"} {
			if z, ok := v[k]; ok {
				id := firstKey(z, "browseId")
				if kind == "albums" && strings.HasPrefix(id, "MPRE") {
					return id
				}
				if kind == "playlists" && (strings.HasPrefix(id, "VL") || strings.HasPrefix(id, "VM")) {
					return "VL" + strings.TrimPrefix(strings.TrimPrefix(id, "VL"), "VM")
				}
			}
		}
		for _, a := range v {
			if s := findBrowse(a, kind); s != "" {
				return s
			}
		}
	case []any:
		for _, a := range v {
			if s := findBrowse(a, kind); s != "" {
				return s
			}
		}
	}
	return ""
}
func (c *Catalog) browse(ctx context.Context, id string) ([]Track, error) {
	tracks := []Track{}
	seen := map[string]bool{}
	artist := ""
	err := c.browsePages(ctx, id, func(page map[string]any) {
		if artist == "" && strings.HasPrefix(id, "MPREb_") {
			artist = albumArtist(page)
		}
		for _, track := range parseTracks(page) {
			if !seen[track.ID] {
				seen[track.ID] = true
				tracks = append(tracks, track)
			}
		}
	})
	if err != nil {
		return nil, err
	}
	return withArtist(tracks, artist), nil
}

// albumArtist reads the artist from an album page header. Album track rows
// carry only titles, which left «— Born To Die» in the queue and in «что
// играет».
func albumArtist(page any) string {
	var found string
	var walk func(any)
	walk = func(x any) {
		if found != "" {
			return
		}
		switch v := x.(type) {
		case map[string]any:
			if h, ok := v["musicResponsiveHeaderRenderer"]; ok {
				found = strings.TrimSpace(text(get(h, "straplineTextOne")))
				return
			}
			for _, k := range sortedKeys(v) {
				walk(v[k])
			}
		case []any:
			for _, item := range v {
				walk(item)
			}
		}
	}
	walk(page)
	return found
}

func withArtist(tracks []Track, artist string) []Track {
	if artist == "" {
		return tracks
	}
	for i := range tracks {
		if strings.TrimSpace(tracks[i].Artists) == "" {
			tracks[i].Artists = artist
		}
	}
	return tracks
}
func (c *Catalog) resolve(ctx context.Context, id string) (streamInfo, error) {
	if !videoID.MatchString(id) {
		return streamInfo{}, errors.New("неверный ID трека")
	}
	// Also bounds the peak memory of the JS resolver on a 256 MiB Station.
	c.mu.Lock()
	defer c.mu.Unlock()
	if s, ok := c.streams[id]; ok && time.Now().Before(s.until) {
		return s, nil
	}
	v, err := c.trackVideo(ctx, id)
	if err != nil {
		return streamInfo{}, err
	}
	formats := v.Formats.WithAudioChannels()
	formats.Sort()
	var streamErr error
	for _, f := range formats {
		if f.Width != 0 || f.AudioChannels == 0 {
			continue
		}
		// The firmware provides an AAC/MP4 decoder but no Matroska demuxer.
		if !strings.HasPrefix(f.MimeType, "audio/mp4") {
			continue
		}
		link := f.URL
		parsed, parseErr := url.Parse(link)
		var e error
		if link == "" || parseErr != nil || parsed.Query().Get("n") != "" {
			// Legacy decoding can return a malformed n/signature without an
			// error. Use the same current decoder for public and signed-in URLs.
			link, e = c.decipherURL(ctx, id, f)
		}
		if e != nil {
			streamErr = e
			continue
		}
		u, e := url.Parse(link)
		if e != nil || !validAudioURL(u) {
			continue
		}
		s := streamInfo{url: link, mime: f.MimeType, length: f.ContentLength, until: time.Now().Add(time.Hour), id: id}
		if f.InitRange != nil && f.IndexRange != nil {
			s.initEnd, _ = strconv.ParseInt(f.InitRange.End, 10, 64)
			s.indexStart, _ = strconv.ParseInt(f.IndexRange.Start, 10, 64)
			s.indexEnd, _ = strconv.ParseInt(f.IndexRange.End, 10, 64)
		}
		c.clearRateLimit()

		if len(c.streams) >= 12 {
			c.streams = map[string]streamInfo{}
		}
		c.streams[id] = s
		return s, nil
	}
	if streamErr != nil {
		return streamInfo{}, streamErr
	}
	return streamInfo{}, errors.New("YouTube: подходящий аудиопоток отсутствует")
}

// ── Поиск по названию и исполнителю ──

// A voice transcript often spells a Latin artist in Cyrillic. Use a small,
// deterministic phonetic normalization rather than accepting a near-name artist.
func searchWords(value string) []string {
	latin := []string{"a", "b", "v", "g", "d", "e", "zh", "z", "i", "y", "k", "l", "m", "n", "o", "p", "r", "s", "t", "u", "f", "kh", "ts", "ch", "sh", "shch", "", "y", "", "e", "yu", "ya"}
	var out strings.Builder
	for _, ch := range strings.ToLower(value) {
		if ch == 'ё' {
			ch = 'е'
		}
		if ch >= 'а' && ch <= 'я' {
			out.WriteString(latin[ch-'а'])
		} else if unicode.IsLetter(ch) || unicode.IsDigit(ch) {
			out.WriteRune(ch)
		} else {
			out.WriteByte(' ')
		}
	}
	value = strings.NewReplacer("th", "z", "w", "v", "ay", "ai", "ey", "ai", "ei", "ai").Replace(out.String())
	return strings.Fields(value)
}
func relevantTracks(query string, tracks []Track) []Track {
	words := searchWords(query)
	if len(words) == 0 {
		return nil
	}
	type candidate struct {
		track Track
		score float64
	}
	found := []candidate{}
	for _, track := range tracks {
		available := map[string]bool{}
		for _, word := range searchWords(track.Artists + " " + track.Title) {
			available[word] = true
		}
		matched := 0
		for _, word := range words {
			if available[word] {
				matched++
			}
		}
		score := float64(matched) / float64(len(words))
		if score >= 0.8 {
			found = append(found, candidate{track, score})
		}
	}
	sort.SliceStable(found, func(i, j int) bool { return found[i].score > found[j].score })
	result := []Track{}
	seen := map[string]bool{}
	for _, c := range found {
		if seen[c.track.ID] {
			continue
		}
		seen[c.track.ID] = true
		result = append(result, c.track)
		if len(result) == 20 {
			break
		}
	}
	return result
}

// Music search may return a song merely mentioning a requested artist in its
// title. Prefer names/titles beginning with the query (or artist+title), not a
// passing mention such as "Мейдоведение — Yowai The Maid" by another artist.
func relevantSongs(query string, tracks []Track) []Track {
	normalized := strings.Join(searchWords(query), " ")
	result := []Track{}
	for _, track := range relevantTracks(query, tracks) {
		// parseTracks joins featured artists with commas. A request can name only the lead artist.
		lead, _, _ := strings.Cut(track.Artists, ", ")
		for _, candidate := range []string{track.Artists, track.Title, lead + " " + track.Title, track.Artists + " " + track.Title, track.Title + " " + track.Artists} {
			value := strings.Join(searchWords(candidate), " ")
			if value == normalized || strings.HasPrefix(value, normalized+" ") {
				result = append(result, track)
				break
			}
		}
	}
	return result
}

// Playback ranks Music matches first, then tries public videos.
func (c *Catalog) playLookup(ctx context.Context, query string) ([]Track, error) {
	tracks, err := c.lookup(ctx, query)
	q := strings.TrimSpace(query)
	parsed, parseErr := url.Parse(q)
	lower := strings.ToLower(q)
	if (parseErr == nil && parsed.Scheme != "") || isLikedQuery(q) || strings.HasPrefix(lower, "альбом ") || strings.HasPrefix(lower, "плейлист ") {
		return tracks, err
	}
	if err != nil && !errors.Is(err, errNoTracks) {
		return nil, err
	}
	if matching := relevantSongs(q, tracks); len(matching) > 0 {
		return matching, nil
	}
	videos, err := c.searchVideos(ctx, q)
	if err != nil {
		return nil, err
	}
	// The video provider need not translate an artist's Cyrillic phonetic
	// spelling. Search that spelling in Latin too, then prefer artist/title
	// prefixes over a song merely mentioning the requested artist.
	if strings.IndexFunc(q, func(ch rune) bool { return unicode.In(ch, unicode.Cyrillic) }) >= 0 {
		alternative, alternativeErr := c.searchVideos(ctx, strings.Join(searchWords(q), " "))
		if alternativeErr == nil {
			videos = append(videos, alternative...)
		}
	}
	if matching := relevantSongs(q, videos); len(matching) > 0 {
		return matching, nil
	}
	if matching := relevantTracks(q, videos); len(matching) > 0 {
		return matching, nil
	}
	return nil, errNoTracks
}

func (c *Catalog) searchVideos(ctx context.Context, query string) ([]Track, error) {
	payload := map[string]any{"query": query, "params": "EgIQAQ%3D%3D", "context": map[string]any{"client": map[string]any{"clientName": "WEB", "clientVersion": "2." + time.Now().UTC().Format("20060102") + ".01.00", "hl": "ru", "gl": "US"}}}
	raw, _ := json.Marshal(payload)
	req, _ := http.NewRequestWithContext(ctx, "POST", "https://www.youtube.com/youtubei/v1/search", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "Mozilla/5.0")
	client := *c.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	response, err := client.Do(req)
	if err != nil {
		return nil, errors.New("YouTube: поиск видео временно недоступен")
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return nil, fmt.Errorf("YouTube: поиск видео HTTP %d", response.StatusCode)
	}
	var root map[string]any
	if json.NewDecoder(io.LimitReader(response.Body, 4<<20)).Decode(&root) != nil {
		return nil, errors.New("YouTube: некорректный ответ поиска видео")
	}
	result := []Track{}
	seen := map[string]bool{}
	var walk func(any)
	walk = func(value any) {
		switch v := value.(type) {
		case map[string]any:
			if renderer, ok := v["videoRenderer"]; ok {
				id := str(get(renderer, "videoId"))
				title := text(get(renderer, "title"))
				duration := clockMS(text(get(renderer, "lengthText")))
				if videoID.MatchString(id) && !seen[id] && title != "" && duration > 0 && duration <= 7200000 {
					artist := text(get(renderer, "ownerText"))
					if artist == "" {
						artist = text(get(renderer, "shortBylineText"))
					}
					result = append(result, Track{ID: id, Title: title, Artists: artist, DurationMS: duration, ThumbnailURL: thumbnailURL(renderer)})
					seen[id] = true
				}
				return
			}
			for _, key := range sortedKeys(v) {
				walk(v[key])
			}
		case []any:
			for _, item := range v {
				walk(item)
			}
		}
	}
	walk(root)
	return result, nil
}

// ── Загрузка страниц альбома ──

// Continuations belong to shelves, not navigation links or context menus.
func continuationToken(root any) string {
	switch v := root.(type) {
	case map[string]any:
		if token := str(get(v, "continuationItemRenderer", "continuationEndpoint", "continuationCommand", "token")); token != "" {
			return token
		}
		for _, kind := range []string{"nextContinuationData", "reloadContinuationData"} {
			if token := str(get(v, kind, "continuation")); token != "" {
				return token
			}
		}
		keys := make([]string, 0, len(v))
		for key := range v {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			if key == "menu" || key == "navigationEndpoint" || key == "header" {
				continue
			}
			if token := continuationToken(v[key]); token != "" {
				return token
			}
		}
	case []any:
		for _, item := range v {
			if token := continuationToken(item); token != "" {
				return token
			}
		}
	}
	return ""
}

// A playlist page also has a section continuation for endlessly refreshed
// suggestions. Follow only the track shelf when it is present, even when
// that shelf has no next page. Library grids still use the generic walker.
func browseContents(root map[string]any) map[string]any {
	var shelf func(any) (any, bool)
	shelf = func(value any) (any, bool) {
		switch v := value.(type) {
		case map[string]any:
			for _, key := range []string{"musicPlaylistShelfRenderer", "musicPlaylistShelfContinuation", "playlistVideoListRenderer", "playlistVideoListContinuation"} {
				if content, ok := v[key].(map[string]any); ok {
					return content, true
				}
			}
			keys := make([]string, 0, len(v))
			for key := range v {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				if content, ok := shelf(v[key]); ok {
					return content, true
				}
			}
		case []any:
			for _, item := range v {
				if content, ok := shelf(item); ok {
					return content, true
				}
			}
		}
		return nil, false
	}
	if content, ok := shelf(root); ok {
		return content.(map[string]any)
	}
	return root
}

func (c *Catalog) browsePages(ctx context.Context, id string, accept func(map[string]any)) error {
	epoch := c.authEpoch.Load()
	auth := c.credentials()
	// Continuations do not carry the original album ID. Keep the Music client.
	if strings.HasPrefix(id, "MPRE") {
		auth = auth.cookieSession()
	}
	body := map[string]any{"browseId": id}
	seen := map[string]bool{}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		page, err := c.requestWithAuth(ctx, "browse", body, auth)
		if err != nil {
			return err
		}
		if c.authEpoch.Load() != epoch {
			return errors.New("аккаунт изменился; повторите загрузку")
		}
		content := browseContents(page)
		accept(content)
		token := continuationToken(content)
		if token == "" {
			return nil
		}
		if seen[token] {
			return errors.New("YouTube Music повторил страницу плейлиста; повторите загрузку")
		}
		seen[token] = true
		body = map[string]any{"continuation": token}
	}
}

// ── Клиент YouTube и кеширование ответов ──

// The YouTube library makes several page requests per track besides the player
// API call: the youtube.com home page (visitor id), the watch page (only for the
// publish date) and the embed page plus base.js (player JS). With a fresh client
// per track nothing is cached, so every track switch costs up to five requests,
// four of them full HTML/JS pages. Shared IPs (CGNAT) hit 429 quickly that way.
// Keep one client so its own caches work, and answer the redundant pages locally.

const (
	ytClientMaxAge = 6 * time.Hour
	embedCacheAge  = time.Hour
)

type ytPageCache struct {
	catalog *Catalog
	base    http.RoundTripper

	mu        sync.Mutex
	player    map[string][]byte // video id -> compact player response
	embed     []byte
	embedTime time.Time
}

func newYTPageCache(base http.RoundTripper) *ytPageCache {
	if base == nil {
		base = http.DefaultTransport
	}
	if ytNetLog {
		base = netLogTransport{base}
	}
	return &ytPageCache{base: base, player: map[string][]byte{}}
}

func isYouTubeHost(h string) bool { return h == "www.youtube.com" || h == "youtube.com" }

func syntheticResponse(req *http.Request, body []byte) *http.Response {
	return &http.Response{
		StatusCode:    http.StatusOK,
		Status:        "200 OK",
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{"Content-Type": {"text/html; charset=utf-8"}},
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}
}

var ytNetLog = os.Getenv("YTM_ALICE_NETLOG") == "1"

// netLogTransport logs requests that actually leave the Station.
type netLogTransport struct{ base http.RoundTripper }

func (t netLogTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	log.Printf("yt network: %s %s%s -> %d", req.Method, req.URL.Hostname(), req.URL.Path, status)
	return resp, err
}

func (p *ytPageCache) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" || !isYouTubeHost(req.URL.Hostname()) {
		return p.network(req)
	}
	switch {
	case req.Method == http.MethodPost && req.URL.Path == "/youtubei/v1/player":
		return p.playerCall(req)
	case req.Method == http.MethodGet && req.URL.Path == "/watch":
		// The library reads ytInitialPlayerResponse from the watch page; it is the
		// same document the player API has just returned.
		id := req.URL.Query().Get("v")
		p.mu.Lock()
		pr, ok := p.player[id]
		p.mu.Unlock()
		if ok {
			page := fmt.Sprintf("<html><script>var ytInitialPlayerResponse = %s;</script></html>", pr)
			return syntheticResponse(req, []byte(page)), nil
		}
	case req.Method == http.MethodGet && strings.HasPrefix(req.URL.Path, "/embed/"):
		// Only the base.js path is taken from the embed page; it is the same for
		// every video until YouTube ships a new player.
		p.mu.Lock()
		cached := p.embed
		fresh := time.Since(p.embedTime) < embedCacheAge
		p.mu.Unlock()
		if cached != nil && fresh {
			return syntheticResponse(req, cached), nil
		}
		resp, err := p.network(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			return resp, err
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		p.mu.Lock()
		p.embed, p.embedTime = body, time.Now()
		p.mu.Unlock()
		resp.Body = io.NopCloser(bytes.NewReader(body))
		return resp, nil
	}
	return p.network(req)
}

func (p *ytPageCache) playerCall(req *http.Request) (*http.Response, error) {
	var id string
	if req.GetBody != nil {
		if rc, err := req.GetBody(); err == nil {
			var in struct {
				VideoID string `json:"videoId"`
			}
			json.NewDecoder(io.LimitReader(rc, 1<<20)).Decode(&in)
			rc.Close()
			id = in.VideoID
		}
	}
	resp, err := p.network(req)
	if err != nil || resp.StatusCode != http.StatusOK || !videoID.MatchString(id) {
		return resp, err
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	var compact bytes.Buffer
	if json.Compact(&compact, body) == nil {
		p.mu.Lock()
		if len(p.player) >= 8 {
			p.player = map[string][]byte{}
		}
		// The library cuts the JSON at the first "};". Semicolons occur in JSON
		// only inside strings, where \u003b is an equivalent escape.
		p.player[id] = bytes.ReplaceAll(compact.Bytes(), []byte(";"), []byte(`\u003b`))
		p.mu.Unlock()
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	return resp, nil
}

// withYT runs fn with the shared library client, creating it when missing or
// old. A failed call drops the client: the library may have switched it to a
// fallback player profile for that video.
func (c *Catalog) withYT(fn func(*yt.Client) error) error {
	c.ytMu.Lock()
	defer c.ytMu.Unlock()
	if c.ytClient == nil || time.Since(c.ytCreated) > ytClientMaxAge {
		h := *c.http
		pages := newYTPageCache(c.http.Transport)
		pages.catalog = c
		h.Transport = pages
		c.ytClient = &yt.Client{HTTPClient: &h, MaxRoutines: 1}
		c.ytCreated = time.Now()
	}
	err := fn(c.ytClient)
	var limited rateLimited
	if err != nil && !errors.As(err, &limited) {
		c.ytClient = nil
	}
	return err
}

// ── Метаданные и форматы аудио ──

// unavailableTrack marks a permanent restriction on one track, rather than a
// network failure or rate limit. Only this kind can advance the queue.
type unavailableTrack struct{ message string }

func (e unavailableTrack) Error() string { return e.message }

// Some Music tracks require the explicit-content acknowledgement and a browser
// session. Keep that session on the existing, exact music.youtube.com endpoint;
// the public resolver, JS downloads and signed CDN URLs remain credential-free.
func (c *Catalog) musicVideo(ctx context.Context, id string) (*yt.Video, error) {
	playback := map[string]any{"html5Preference": "HTML5_PREF_WANTS"}
	// The signature must match the player program that decodes it: without
	// the timestamp YouTube may sign for another player version, and the CDN
	// answers 403 to every URL decoded with ours.
	if sts := c.signatureTimestamp(ctx, id); sts > 0 {
		playback["signatureTimestamp"] = sts
	}
	data, err := c.request(ctx, "player", map[string]any{"videoId": id, "contentCheckOk": true, "racyCheckOk": true, "playbackContext": map[string]any{"contentPlaybackContext": playback}})
	if err != nil {
		return nil, err
	}
	status := str(get(data, "playabilityStatus", "status"))
	switch status {
	case "OK":
	case "LOGIN_REQUIRED":
		return nil, unavailableTrack{"YouTube: для этого трека нужен вход и подтверждённый возраст аккаунта; подключите или обновите cookies"}
	case "CONTENT_CHECK_REQUIRED", "AGE_CHECK_REQUIRED":
		return nil, unavailableTrack{"YouTube: подтвердите доступ к этому треку в YouTube Music и обновите cookies"}
	case "UNPLAYABLE", "ERROR":
		return nil, unavailableTrack{"YouTube: трек недоступен для этого аккаунта или региона"}
	default:
		return nil, errors.New("YouTube: не удалось получить аудиопоток")
	}
	var formats struct {
		Adaptive []yt.Format `json:"adaptiveFormats"`
		Formats  []yt.Format `json:"formats"`
	}
	raw, _ := json.Marshal(get(data, "streamingData"))
	if json.Unmarshal(raw, &formats) != nil {
		return nil, errors.New("YouTube: некорректное описание аудиопотока")
	}
	seconds, _ := strconv.ParseInt(str(get(data, "videoDetails", "lengthSeconds")), 10, 64)
	return &yt.Video{ID: id, Title: str(get(data, "videoDetails", "title")), Author: str(get(data, "videoDetails", "author")), Duration: time.Duration(seconds) * time.Second, Formats: append(formats.Adaptive, formats.Formats...)}, nil
}

func resolverError(err error) error {
	if errors.Is(err, context.Canceled) {
		return errors.New("загрузка трека отменена")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.New("YouTube: истекло время загрузки трека")
	}
	if errors.Is(err, yt.ErrLoginRequired) {
		return errors.New("YouTube: для этого трека нужен вход и подтверждённый возраст аккаунта")
	}
	if errors.Is(err, yt.ErrVideoPrivate) {
		return errors.New("YouTube: доступ к этому треку ограничен владельцем")
	}
	var status *yt.ErrPlayabiltyStatus
	if errors.As(err, &status) {
		return fmt.Errorf("YouTube: трек недоступен (%s)", status.Status)
	}
	return errors.New("YouTube: не удалось получить аудиопоток")
}

var playerTimestampPattern = regexp.MustCompile(`(?:signatureTimestamp|sts)\s*:\s*(\d{5})`)

// playerTimestamp reads the signature timestamp of a player program; 0 when
// it is missing.
func playerTimestamp(player string) int {
	m := playerTimestampPattern.FindStringSubmatch(player)
	if m == nil {
		return 0
	}
	sts, _ := strconv.Atoi(m[1])
	return sts
}

func (c *Catalog) setSignatureTimestamp(sts int) {
	c.stsMu.Lock()
	c.playerSTS = sts
	c.stsMu.Unlock()
}

// signatureTimestamp returns the timestamp of the current player program,
// loading the program once when no decoding has needed it yet. A failed load
// returns 0 and the request goes without it, as before.
func (c *Catalog) signatureTimestamp(ctx context.Context, id string) int {
	c.stsMu.Lock()
	defer c.stsMu.Unlock()
	if c.playerSTS > 0 {
		return c.playerSTS
	}
	player, err := c.playerProgram(ctx, id)
	if err != nil {
		return 0
	}
	c.playerSTS = playerTimestamp(player)
	return c.playerSTS
}

// ── Ограничения частоты запросов ──

// The limit belongs to the IP, across public and authenticated player clients.
type rateLimited struct{ until time.Time }

func (e rateLimited) Error() string {
	minutes := max(1, int(time.Until(e.until).Minutes())+1)
	return fmt.Sprintf("YouTube временно ограничил запросы с этого IP (429); повторите через %d мин", minutes)
}
func (c *Catalog) playbackLimit() error {
	c.limitMu.Lock()
	defer c.limitMu.Unlock()
	if time.Now().Before(c.limitedUntil) {
		return rateLimited{c.limitedUntil}
	}
	return nil
}
func (c *Catalog) noteRateLimit() error {
	c.limitMu.Lock()
	defer c.limitMu.Unlock()
	c.limitBackoff = min(max(2*c.limitBackoff, 2*time.Minute), 30*time.Minute)
	c.limitedUntil = time.Now().Add(c.limitBackoff)
	return rateLimited{c.limitedUntil}
}
func (c *Catalog) clearRateLimit() {
	c.limitMu.Lock()
	defer c.limitMu.Unlock()
	// Another in-flight metadata request may just have observed a 429.
	if time.Now().Before(c.limitedUntil) {
		return
	}
	c.limitBackoff = 0
	c.limitedUntil = time.Time{}
}
func (c *Catalog) videoInfo(ctx context.Context, client *yt.Client, id string) (*yt.Video, error) {
	if err := c.playbackLimit(); err != nil {
		return nil, err
	}
	return client.GetVideoContext(ctx, id)
}

func (c *Catalog) trackVideo(ctx context.Context, id string) (*yt.Video, error) {
	if err := c.playbackLimit(); err != nil {
		return nil, err
	}
	var v *yt.Video
	var musicErr error
	// The Music player endpoint needs browser cookies; a TV token is not accepted there.
	if auth := c.credentials(); auth != nil && auth.Cookie != "" {
		v, musicErr = c.musicVideo(ctx, id)
		if musicErr == nil {
			return v, nil
		}
		var limited rateLimited
		if errors.As(musicErr, &limited) {
			return nil, musicErr
		}
	}
	err := c.withYT(func(client *yt.Client) (err error) { v, err = c.videoInfo(ctx, client, id); return err })
	if err == nil {
		return v, nil
	}
	var limited rateLimited
	if errors.As(err, &limited) {
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, resolverError(ctx.Err())
	}
	if musicErr != nil {
		return nil, musicErr
	}
	return c.musicVideo(ctx, id)
}

// RoundTrip cannot log wrapped network errors: they may include signed URLs.
func (p *ytPageCache) network(req *http.Request) (*http.Response, error) {
	if p.catalog != nil {
		if err := p.catalog.playbackLimit(); err != nil {
			return nil, err
		}
	}
	response, err := p.base.RoundTrip(req)
	if err == nil && response.StatusCode == http.StatusTooManyRequests && p.catalog != nil {
		response.Body.Close()
		return nil, p.catalog.noteRateLimit()
	}
	return response, err
}

// ── Подготовка JavaScript проигрывателя YouTube ──

func ungroupPlayer(value js.IExpr) js.IExpr {
	for {
		group, ok := value.(*js.GroupExpr)
		if !ok {
			return value
		}
		value = group.X
	}
}

func playerAssignment(op js.TokenType) bool {
	switch op {
	case js.EqToken, js.AddEqToken, js.SubEqToken, js.MulEqToken, js.DivEqToken,
		js.ModEqToken, js.ExpEqToken, js.LtLtEqToken, js.GtGtEqToken, js.GtGtGtEqToken,
		js.BitAndEqToken, js.BitOrEqToken, js.BitXorEqToken, js.AndEqToken, js.OrEqToken, js.NullishEqToken:
		return true
	}
	return false
}

// Mirror the yt-dlp/ejs 0.8.0 preprocessing with a native parser. Meriyah's
// JavaScript AST takes over 25s on a Station Micro. This only parses text;
// all execution stays in the memory- and time-bounded isolated helper.
func preprocessPlayer(source string) (string, error) {
	invalid := errors.New("YouTube изменил структуру декодера аудиопотока")
	if len(source) > 4<<20 {
		return "", invalid
	}
	program, err := js.Parse(parse.NewInputString(source), js.Options{})
	if err != nil {
		return "", invalid
	}
	var body *js.BlockStmt
	skip := 0
	if len(program.List) == 1 || len(program.List) == 2 {
		if expression, ok := program.List[len(program.List)-1].(*js.ExprStmt); ok {
			if call, ok := ungroupPlayer(expression.Value).(*js.CallExpr); ok {
				target := ungroupPlayer(call.X)
				if len(program.List) == 1 {
					switch member := target.(type) {
					case *js.DotExpr:
						target = ungroupPlayer(member.X)
					case *js.IndexExpr:
						target = ungroupPlayer(member.X)
					default:
						target = nil
					}
				} else {
					skip = 1
				}
				if function, ok := target.(*js.FuncDecl); ok {
					body = &function.Body
				}
			}
		}
	}
	if body == nil || len(body.List) < skip {
		return "", invalid
	}
	names := []string{}
	candidate := func(name js.IExpr, function *js.FuncDecl) {
		if function.Async {
			return
		}
		for _, statement := range function.Body.List {
			expression, ok := statement.(*js.ExprStmt)
			if !ok {
				continue
			}
			call, ok := ungroupPlayer(expression.Value).(*js.CallExpr)
			if !ok || call.Optional || len(call.Args.List) != 2 {
				continue
			}
			var object js.IExpr
			switch member := ungroupPlayer(call.X).(type) {
			case *js.DotExpr:
				if member.Optional {
					continue
				}
				object = member.X
			case *js.IndexExpr:
				if member.Optional {
					continue
				}
				object = member.X
			default:
				continue
			}
			if _, ok := ungroupPlayer(object).(*js.Var); !ok {
				continue
			}
			first, ok := call.Args.List[0].Value.(*js.LiteralExpr)
			if !ok || (string(first.Data) != "'alr'" && string(first.Data) != `"alr"`) {
				continue
			}
			second, ok := call.Args.List[1].Value.(*js.LiteralExpr)
			if !ok || (string(second.Data) != "'yes'" && string(second.Data) != `"yes"`) {
				continue
			}
			var text strings.Builder
			name.JS(&text)
			names = append(names, text.String())
			return
		}
	}
	kept := make([]js.IStmt, 0, len(body.List))
	for _, statement := range body.List[skip:] {
		switch value := statement.(type) {
		case *js.FuncDecl:
			if value.Name != nil {
				candidate(value.Name, value)
			}
		case *js.VarDecl:
			for _, binding := range value.List {
				if function, ok := binding.Default.(*js.FuncDecl); ok {
					if name, ok := binding.Binding.(*js.Var); ok {
						candidate(name, function)
					}
				}
			}
		case *js.ExprStmt:
			switch expression := ungroupPlayer(value.Value).(type) {
			case *js.BinaryExpr:
				if !playerAssignment(expression.Op) {
					continue
				}
				if function, ok := ungroupPlayer(expression.Y).(*js.FuncDecl); ok && expression.Op == js.EqToken {
					switch ungroupPlayer(expression.X).(type) {
					case *js.Var, *js.DotExpr, *js.IndexExpr:
						candidate(expression.X, function)
					}
				}
			case *js.LiteralExpr:
			default:
				continue // Do not execute the native player's startup calls.
			}
		}
		kept = append(kept, statement)
	}
	if len(names) == 0 {
		return "", invalid
	}
	body.List = kept
	var code strings.Builder
	for _, kind := range []string{"sig", "n"} {
		code.WriteString("_result." + kind + " = (_input) => {const results=new Set();for(const generate of [")
		for _, name := range names {
			code.WriteString("()=>{const url=(" + name + ")('https://youtube.com/watch?v=yt-dlp-wins','s',")
			if kind == "sig" {
				code.WriteString("encodeURIComponent(_input)")
			} else {
				code.WriteString("undefined")
			}
			code.WriteString(");url.set('n',")
			if kind == "n" {
				code.WriteString("_input")
			} else {
				code.WriteString("undefined")
			}
			code.WriteString(");const proto=Object.getPrototypeOf(url);for(const key of Object.keys(proto).concat(Object.getOwnPropertyNames(proto))){if(!['constructor','set','get','clone'].includes(key)){url[key]();break;}}")
			if kind == "sig" {
				code.WriteString("const s=url.get('s');return s?decodeURIComponent(s):null;")
			} else {
				code.WriteString("return url.get('n')??null;")
			}
			code.WriteString("},")
		}
		code.WriteString("]){try{results.add(generate());}catch(e){}}if(results.size!==1){throw new Error('player transform failed');}return results.values().next().value;};\n")
	}
	generated, err := js.Parse(parse.NewInputString(code.String()), js.Options{})
	if err != nil {
		return "", invalid
	}
	body.List = append(body.List, generated.List...)
	var output strings.Builder
	output.WriteString(playerPrelude)
	program.JS(&output)
	return output.String(), nil
}

// Browser globals supplied by the upstream EJS preprocessing stage.
const playerPrelude = `
if(typeof globalThis.XMLHttpRequest==='undefined'){globalThis.XMLHttpRequest={prototype:{}};}
if(typeof URL==='undefined'){globalThis.location={hash:'',host:'www.youtube.com',hostname:'www.youtube.com',href:'https://www.youtube.com/watch?v=yt-dlp-wins',origin:'https://www.youtube.com',password:'',pathname:'/watch',port:'',protocol:'https:',search:'?v=yt-dlp-wins',username:''};}else{globalThis.location=new URL('https://www.youtube.com/watch?v=yt-dlp-wins');}
if(typeof globalThis.document==='undefined'){globalThis.document=Object.create(null);}
if(typeof globalThis.navigator==='undefined'){globalThis.navigator=Object.create(null);}
if(typeof globalThis.self==='undefined'){globalThis.self=globalThis;}
if(typeof globalThis.window==='undefined'){globalThis.window=globalThis;}
`

// ── Получение URL аудио через resolver ──

// yt-dlp/ejs 0.8.0; includes its dependency license notices.
//
//go:embed resolver/solver.js
var decipherScript []byte

var playerScriptPath = regexp.MustCompile(`/s/player/[A-Za-z0-9_-]+/[A-Za-z0-9._/-]*/base\.js`)

func (c *Catalog) playerProgram(ctx context.Context, id string) (string, error) {
	var program string
	err := c.withYT(func(client *yt.Client) (err error) {
		program, err = readPlayerProgram(ctx, id, client.HTTPClient)
		return err
	})
	return program, err
}
func readPlayerProgram(ctx context.Context, id string, h *http.Client) (string, error) {
	client := *h
	client.CheckRedirect = func(r *http.Request, via []*http.Request) error {
		if len(via) > 4 || r.URL.Scheme != "https" || (r.URL.Host != "www.youtube.com" && r.URL.Host != "youtube.com") {
			return http.ErrUseLastResponse
		}
		return nil
	}
	read := func(target string, limit int64) ([]byte, error) {
		req, err := http.NewRequestWithContext(ctx, "GET", target, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("User-Agent", yt.DefaultClient.UserAgent)
		req.Header.Set("Origin", "https://youtube.com")
		req.AddCookie(&http.Cookie{Name: "CONSENT", Value: "YES+cb.20210328-17-p0.en+FX+999"})
		res, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		if res.StatusCode != 200 {
			return nil, errors.New("player HTTP error")
		}
		data, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
		if err != nil || int64(len(data)) > limit {
			return nil, errors.New("player response too large")
		}
		return data, nil
	}
	html, err := read("https://youtube.com/embed/"+id+"?hl=en", 2<<20)
	if err != nil {
		return "", err
	}
	path := string(playerScriptPath.Find(html))
	if path == "" {
		return "", errors.New("player script missing")
	}
	data, err := read("https://www.youtube.com"+path, 8<<20)
	return string(data), err
}

func runDecipher(ctx context.Context, input any) (map[string]any, error) {
	path := os.Getenv("YTM_ALICE_RESOLVER")
	if path == "" {
		exe, err := os.Executable()
		if err != nil {
			return nil, err
		}
		path = filepath.Join(filepath.Dir(exe), "ytm-alice-resolver")
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	frame := func(data []byte) io.Reader {
		header := make([]byte, 4)
		binary.LittleEndian.PutUint32(header, uint32(len(data)))
		return io.MultiReader(bytes.NewReader(header), bytes.NewReader(data))
	}
	debug.FreeOSMemory()
	ctx, cancel := context.WithTimeout(ctx, 28*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, path)
	cmd.Env = []string{"LANG=C"}
	cmd.Stdin = io.MultiReader(frame(decipherScript), frame(raw))
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		return nil, errors.New("помощник декодирования не установлен; обновите пакет ytm-alice")
	}
	result, readErr := io.ReadAll(io.LimitReader(out, (12<<20)+1))
	if readErr != nil || len(result) > 12<<20 {
		_ = cmd.Process.Kill()
	}
	err = cmd.Wait()
	if err != nil || readErr != nil || len(result) > 12<<20 {
		return nil, errors.New("не удалось декодировать аудиопоток в пределах ресурсов колонки")
	}
	var response map[string]any
	if json.Unmarshal(result, &response) != nil || str(response["type"]) != "result" {
		return nil, errors.New("YouTube изменил формат подписи аудиопотока")
	}
	return response, nil
}

// Caller holds c.mu, serializing the memory-bounded native helper and its cache.
func (c *Catalog) decipherURL(ctx context.Context, id string, format yt.Format) (string, error) {
	link, sig, sp := format.URL, "", "signature"
	if link == "" {
		params, err := url.ParseQuery(format.Cipher)
		if err != nil {
			return "", err
		}
		link, sig = params.Get("url"), params.Get("s")
		if params.Get("sp") != "" {
			sp = params.Get("sp")
		}
	}
	u, err := url.Parse(link)
	if err != nil || !validAudioURL(u) {
		return "", errors.New("некорректный адрес аудиопотока")
	}
	query := u.Query()
	n := query.Get("n")
	requests := []any{}
	if sig != "" {
		requests = append(requests, map[string]any{"type": "sig", "challenges": []string{sig}})
	}
	if n != "" {
		requests = append(requests, map[string]any{"type": "n", "challenges": []string{n}})
	}
	if len(requests) == 0 {
		return u.String(), nil
	}
	if c.playerSource == "" {
		player, err := c.playerProgram(ctx, id)
		if err != nil {
			var limited rateLimited
			if errors.As(err, &limited) {
				return "", err
			}
			return "", errors.New("не удалось загрузить декодер YouTube")
		}
		program, err := preprocessPlayer(player)
		if err != nil {
			return "", err
		}
		c.playerSource = program
		c.setSignatureTimestamp(playerTimestamp(player))
	}
	input := map[string]any{"type": "preprocessed", "preprocessed_player": c.playerSource, "requests": requests}
	result, err := runDecipher(ctx, input)
	if err != nil {
		c.playerSource = ""
		return "", err
	}
	responses, ok := result["responses"].([]any)
	if !ok || len(responses) != len(requests) {
		return "", errors.New("неполный ответ декодера YouTube")
	}
	for i, response := range responses {
		challenge := sig
		key := sp
		if str(requests[i].(map[string]any)["type"]) == "n" {
			challenge = n
			key = "n"
		}
		decoded := str(get(response, "data", challenge))
		if str(get(response, "type")) != "result" || decoded == "" {
			c.playerSource = ""
			return "", errors.New("YouTube изменил формат подписи аудиопотока")
		}
		query.Set(key, decoded)
	}
	u.RawQuery = query.Encode()
	return u.String(), nil
}

func validAudioURL(u *url.URL) bool {
	return u != nil && u.Scheme == "https" && u.User == nil && u.Port() == "" && len(u.Hostname()) > len(".googlevideo.com") && u.Hostname()[len(u.Hostname())-len(".googlevideo.com"):] == ".googlevideo.com"
}

// ── Выбор аккаунта ──

var errSessionExpired = errors.New("Вход в YouTube истёк. Выполните вход заново.")
var errNoAccount = errors.New("Для доступа нужен вход в YouTube Music.")
var errNoTracks = errors.New("треки не найдены")

type YouTubeAccount struct {
	AuthUser     string `json:"auth_user"`
	PageID       string `json:"page_id,omitempty"`
	Name         string `json:"name"`
	Handle       string `json:"handle,omitempty"`
	ThumbnailURL string `json:"thumbnail_url,omitempty"`
	Selected     bool   `json:"selected"`
}

func parseAccounts(root any, fallback string) []YouTubeAccount {
	result := []YouTubeAccount{}
	seen := map[string]bool{}
	var walk func(any)
	walk = func(value any) {
		switch item := value.(type) {
		case map[string]any:
			if renderer, ok := item["accountItemRenderer"]; ok {
				row, _ := renderer.(map[string]any)
				if row["isDisabled"] == true || row["hasChannel"] != true {
					return
				}
				name := text(get(row, "accountName"))
				endpoint := get(row, "serviceEndpoint", "selectActiveIdentityEndpoint")
				tokens, _ := get(endpoint, "supportedTokens").([]any)
				if name == "" || len(tokens) == 0 {
					return
				}
				account := YouTubeAccount{AuthUser: fallback, Name: name, Handle: text(get(row, "channelHandle")), ThumbnailURL: thumbnailURL(map[string]any{"thumbnail": get(row, "accountPhoto")}), Selected: row["isSelected"] == true}
				for _, token := range tokens {
					if page := str(get(token, "pageIdToken", "pageId")); page != "" {
						account.PageID = page
					}
					if index := get(token, "accountSessionToken", "sessionIndex"); index != nil {
						switch index := index.(type) {
						case string:
							account.AuthUser = index
						case float64:
							account.AuthUser = strconv.Itoa(int(index))
						}
					}
					if raw := str(get(token, "accountSigninToken", "signinUrl")); raw != "" {
						if parsed, err := url.Parse(raw); err == nil {
							if index := parsed.Query().Get("authuser"); index != "" {
								account.AuthUser = index
							}
						}
					}
				}
				if !validAccountIndex(account.AuthUser) || !validPageID(account.PageID) {
					return
				}
				key := account.AuthUser + ":" + account.PageID
				if !seen[key] {
					seen[key] = true
					result = append(result, account)
				}
				return
			}
			keys := make([]string, 0, len(item))
			for key := range item {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				walk(item[key])
			}
		case []any:
			for _, entry := range item {
				walk(entry)
			}
		}
	}
	walk(root)
	if len(result) > 30 {
		result = result[:30]
	}
	return result
}
func validAccountIndex(value string) bool {
	n, err := strconv.Atoi(value)
	return err == nil && n >= 0 && n <= 99
}
func validPageID(value string) bool {
	if len(value) > 40 {
		return false
	}
	for _, ch := range value {
		if ch < '0' || ch > '9' {
			return false
		}
	}
	return true
}
func (c *Catalog) discoverAccounts(ctx context.Context, auth *Credentials) ([]YouTubeAccount, error) {
	if err := auth.validate(); err != nil {
		return nil, err
	}
	if auth.isTV() {
		// The Google account is chosen on the code page; there is nothing to switch here.
		account, err := c.tvAccountInfo(ctx, auth)
		if err != nil {
			return nil, err
		}
		return []YouTubeAccount{*account}, nil
	}
	base := *auth
	base.PageID = ""
	data, err := c.requestWithClient(ctx, "account/accounts_list", map[string]any{"requestType": "ACCOUNTS_LIST_REQUEST_TYPE_CHANNEL_SWITCHER", "callCircumstance": "SWITCHING_USERS_FULL"}, &base, "WEB")
	if err != nil {
		if errors.Is(err, errSessionExpired) {
			c.setAuthResult(auth, nil, err)
		}
		return nil, err
	}
	accounts := parseAccounts(data, base.AuthUser)
	if len(accounts) == 0 {
		c.setAuthResult(auth, nil, errSessionExpired)
		return nil, errSessionExpired
	}
	return accounts, nil
}
func (c *Catalog) accountInfo(ctx context.Context, auth *Credentials) (*YouTubeAccount, error) {
	if auth == nil {
		return nil, errNoAccount
	}
	if auth.isTV() {
		return c.tvAccountInfo(ctx, auth)
	}
	if auth.PageID != "" {
		accounts, err := c.discoverAccounts(ctx, auth)
		if err != nil {
			return nil, err
		}
		for _, account := range accounts {
			if account.PageID == auth.PageID && account.AuthUser == auth.AuthUser {
				return &account, nil
			}
		}
		return nil, errors.New("Этот профиль YouTube больше недоступен. Выберите аккаунт заново.")
	}
	data, err := c.requestWithAuth(ctx, "account/account_menu", map[string]any{}, auth)
	if err != nil {
		return nil, err
	}
	header := get(data, "actions", 0, "openPopupAction", "popup", "multiPageMenuRenderer", "header", "activeAccountHeaderRenderer")
	name := text(get(header, "accountName"))
	if name == "" {
		return nil, errSessionExpired
	}
	return &YouTubeAccount{AuthUser: auth.AuthUser, Name: name, Handle: text(get(header, "channelHandle")), ThumbnailURL: thumbnailURL(map[string]any{"thumbnail": get(header, "accountPhoto")}), Selected: true}, nil
}
func (c *Catalog) authStatus() AuthStatus {
	c.authMu.RLock()
	defer c.authMu.RUnlock()
	if c.auth == nil {
		return AuthStatus{}
	}
	status := c.authResult
	status.Configured = true
	status.Method = "cookies"
	if c.auth.isTV() {
		status.Method = "tv"
		status.Cookies = c.auth.Cookie != ""
	}
	return status
}
func (c *Catalog) setAuthResult(auth *Credentials, account *YouTubeAccount, err error) {
	if auth == nil {
		return
	}
	c.authMu.Lock()
	defer c.authMu.Unlock()
	if c.auth == nil || *c.auth != *auth {
		return
	}
	c.authCheckedAt = time.Now()
	c.authResult = AuthStatus{Configured: true, Checked: err == nil || errors.Is(err, errSessionExpired), Valid: err == nil, Expired: errors.Is(err, errSessionExpired), Account: account}
}
func (c *Catalog) requireAuth(ctx context.Context) error {
	auth := c.credentials()
	if auth == nil {
		return errNoAccount
	}
	c.authMu.RLock()
	status, checked := c.authResult, c.authCheckedAt
	c.authMu.RUnlock()
	if status.Expired {
		return errSessionExpired
	}
	if status.Checked && status.Valid && time.Since(checked) < time.Minute {
		return nil
	}
	return c.checkAuth(ctx, auth)
}
func (s *YTMPlayer) catalogError(err error) YTMResponse {
	out := YTMResponse{Error: err.Error()}
	if errors.Is(err, errNoAccount) || errors.Is(err, errSessionExpired) {
		status := s.catalog.authStatus()
		out.Auth = &status
	}
	return out
}

func responseLoggedOut(root any) bool {
	return get(root, "responseContext", "mainAppWebResponseContext", "loggedOut") == true || get(root, "responseContext", "webResponseContextExtensionData", "ytConfigData", "loggedOut") == true
}

// Only descriptive account fields reach the UI. Sign-in URLs, tokens and cookies
// stay out of responses and state. Delegated PageID selects an existing channel.

func (c *Catalog) switchAccount(ctx context.Context, selected string) error {
	c.authChange.Lock()
	defer c.authChange.Unlock()
	auth := c.credentials()
	if auth == nil {
		return errNoAccount
	}
	if auth.isTV() {
		return errors.New("При входе через YouTube TV аккаунт выбирается на странице Google. Выйди и войди по коду заново.")
	}
	accounts, err := c.discoverAccounts(ctx, auth)
	if err != nil {
		return err
	}
	for _, account := range accounts {
		if account.AuthUser+":"+account.PageID == selected {
			auth.AuthUser, auth.PageID = account.AuthUser, account.PageID
			return c.replaceAuthLocked(ctx, auth)
		}
	}
	return errors.New("Профиль не найден. Обнови список аккаунтов.")
}

// ── Вход и хранение сессии ──

const musicOrigin = "https://music.youtube.com"

// Credentials are supplied directly or over the private control socket.
// They are never part of State, response, player arguments, or the package.
type Credentials struct {
	Cookie   string `json:"cookie"`
	AuthUser string `json:"auth_user"`
	PageID   string `json:"page_id,omitempty"`
	// TV is a sign-in through the YouTube TV app. Cookie is then optional and
	// only plays tracks that YouTube serves after sign-in (18+).
	TV *TVToken `json:"tv,omitempty"`
}

func (Credentials) String() string   { return "<YouTube Music session>" }
func (Credentials) GoString() string { return "<YouTube Music session>" }

type AuthStatus struct {
	Configured bool            `json:"configured"`
	Checked    bool            `json:"checked"`
	Valid      bool            `json:"valid"`
	Expired    bool            `json:"expired,omitempty"`
	Method     string          `json:"method,omitempty"`  // cookies or tv
	Cookies    bool            `json:"cookies,omitempty"` // a TV sign-in also has cookies for 18+
	Account    *YouTubeAccount `json:"account,omitempty"`
}

func credentialPath() string { return filepath.Join(dataDir(), "youtube-session.json") }

func (a Credentials) sapisid() string {
	req := &http.Request{Header: http.Header{"Cookie": {a.Cookie}}}
	var fallback string
	for _, cookie := range req.Cookies() {
		if cookie.Name == "__Secure-3PAPISID" {
			return cookie.Value
		}
		if cookie.Name == "SAPISID" {
			fallback = cookie.Value
		}
	}
	return fallback
}

func (a *Credentials) isTV() bool { return a != nil && a.TV != nil }

// cookieSession is the browser part of the credentials, or nil without cookies.
func (a *Credentials) cookieSession() *Credentials {
	if a == nil || a.Cookie == "" {
		return nil
	}
	return &Credentials{Cookie: a.Cookie, AuthUser: a.AuthUser, PageID: a.PageID}
}

func (a *Credentials) validate() error {
	if a.isTV() {
		if err := a.TV.validate(); err != nil {
			return err
		}
		if a.Cookie == "" {
			if (a.AuthUser != "" && a.AuthUser != "0") || a.PageID != "" {
				return errors.New("профиль YouTube выбирается только для cookies")
			}
			a.AuthUser = "0"
			return nil
		}
		session := a.cookieSession()
		if err := session.validate(); err != nil {
			return err
		}
		a.AuthUser = session.AuthUser
		return nil
	}
	if a == nil || len(a.Cookie) == 0 || len(a.Cookie) > 48000 {
		return errors.New("нужна сессия YouTube Music до 48 КБ")
	}
	for _, ch := range a.Cookie {
		if ch < 32 || ch == 127 {
			return errors.New("некорректный Cookie: управляющие символы")
		}
	}
	if a.AuthUser == "" {
		a.AuthUser = "0"
	}
	i, err := strconv.Atoi(a.AuthUser)
	if err != nil || i < 0 || i > 99 {
		return errors.New("номер Google-аккаунта должен быть от 0 до 99")
	}
	if !validPageID(a.PageID) {
		return errors.New("некорректный профиль YouTube")
	}
	if a.sapisid() == "" {
		return errors.New("в сессии нет SAPISID; войдите в YouTube Music в браузере")
	}
	return nil
}

func (a Credentials) apply(req *http.Request, now time.Time) {
	// Do not attach credentials to video resolvers, redirects, or CDN requests.
	if a.Cookie == "" || req.URL.Scheme != "https" || req.URL.Host != "music.youtube.com" {
		return
	}
	stamp := strconv.FormatInt(now.Unix(), 10)
	sum := sha1.Sum([]byte(stamp + " " + a.sapisid() + " " + musicOrigin))
	req.Header.Set("Cookie", a.Cookie)
	req.Header.Set("Authorization", "SAPISIDHASH "+stamp+"_"+hex.EncodeToString(sum[:]))
	req.Header.Set("X-Goog-AuthUser", a.AuthUser)
	req.Header.Set("X-Origin", musicOrigin)
	if a.PageID != "" {
		req.Header.Set("X-Goog-PageId", a.PageID)
	}
}

func (c *Catalog) credentials() *Credentials {
	c.authMu.RLock()
	defer c.authMu.RUnlock()
	if c.auth == nil {
		return nil
	}
	copy := *c.auth
	return &copy
}

func (c *Catalog) loadAuth() error {
	f, err := os.Open(credentialPath())
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return errors.New("не удалось открыть сохранённую сессию YouTube Music")
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return errors.New("файл сессии должен иметь права 600 и быть обычным файлом")
	}
	var auth Credentials
	if err := json.NewDecoder(io.LimitReader(f, maxControlRequestBytes)).Decode(&auth); err != nil {
		return errors.New("повреждён файл сессии YouTube Music; выполните login снова")
	}
	if err := auth.validate(); err != nil {
		return err
	}
	c.authMu.Lock()
	c.auth = &auth
	c.authMu.Unlock()
	return nil
}

func (c *Catalog) checkAuth(ctx context.Context, auth *Credentials) error {
	account, err := c.accountInfo(ctx, auth)
	c.setAuthResult(auth, account, err)
	return err
}

func (c *Catalog) replaceAuth(ctx context.Context, auth *Credentials) error {
	c.authChange.Lock()
	defer c.authChange.Unlock()
	return c.replaceAuthLocked(ctx, auth)
}
func (c *Catalog) replaceAuthLocked(ctx context.Context, auth *Credentials) error {
	if err := auth.validate(); err != nil {
		return err
	}
	copy := *auth
	if copy.isTV() && copy.Cookie != "" {
		if _, err := c.accountInfo(ctx, copy.cookieSession()); err != nil {
			return fmt.Errorf("cookies для треков 18+: %w", err)
		}
	}
	account, err := c.accountInfo(ctx, &copy)
	if err != nil {
		return err
	} // Keep the old session untouched if validation fails.
	if err := os.MkdirAll(dataDir(), 0700); err != nil {
		return errors.New("не удалось создать каталог сессии")
	}
	f, err := os.CreateTemp(dataDir(), ".youtube-session-*")
	if err != nil {
		return errors.New("не удалось сохранить сессию")
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(copy)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(f.Name(), credentialPath())
	}
	if err != nil {
		return fmt.Errorf("не удалось записать сессию: %w", err)
	}
	c.authMu.Lock()
	c.auth = &copy
	c.authResult = AuthStatus{Configured: true, Checked: true, Valid: true, Account: account}
	c.authCheckedAt = time.Now()
	c.authEpoch.Add(1)
	c.authMu.Unlock()
	c.clearPrivateCache()
	return nil
}

// importAuth adds browser cookies to a TV sign-in instead of replacing it.
func (c *Catalog) importAuth(ctx context.Context, auth *Credentials) error {
	c.authChange.Lock()
	defer c.authChange.Unlock()
	if current := c.credentials(); current.isTV() && auth != nil && !auth.isTV() {
		merged := *current
		merged.Cookie, merged.AuthUser, merged.PageID = auth.Cookie, auth.AuthUser, auth.PageID
		auth = &merged
	}
	return c.replaceAuthLocked(ctx, auth)
}

func (c *Catalog) logout() error {
	c.authChange.Lock()
	defer c.authChange.Unlock()
	if err := os.Remove(credentialPath()); err != nil && !os.IsNotExist(err) {
		return errors.New("не удалось удалить сохранённую сессию")
	}
	c.authMu.Lock()
	c.auth = nil
	c.authResult = AuthStatus{}
	c.authCheckedAt = time.Time{}
	c.authEpoch.Add(1)
	c.authMu.Unlock()
	c.clearPrivateCache()
	c.forgetTVAccess()
	return nil
}

func (c *Catalog) clearPrivateCache() {
	c.mu.Lock()
	c.cache = map[string]catalogEntry{}
	c.streams = map[string]streamInfo{}
	c.mu.Unlock()
}

func (s *YTMPlayer) authCommand(ctx context.Context, r YTMRequest) YTMResponse {
	switch r.Action {
	case "auth-accounts", "auth-discover":
		auth := r.Auth
		if r.Action == "auth-accounts" {
			auth = s.catalog.credentials()
		}
		if auth == nil {
			return s.catalogError(errNoAccount)
		}
		accounts, err := s.catalog.discoverAccounts(ctx, auth)
		if err != nil {
			return s.catalogError(err)
		}
		if r.Action == "auth-accounts" {
			for i := range accounts {
				accounts[i].Selected = accounts[i].AuthUser == auth.AuthUser && accounts[i].PageID == auth.PageID
			}
		}
		return YTMResponse{Accounts: accounts}
	case "auth-select":
		if err := s.catalog.switchAccount(ctx, r.Query); err != nil {
			return s.catalogError(err)
		}
		status := s.catalog.authStatus()
		return YTMResponse{Auth: &status}
	case "auth-import":
		if r.Auth == nil {
			return YTMResponse{Error: "отсутствуют данные входа"}
		}
		if err := s.catalog.importAuth(ctx, r.Auth); err != nil {
			return YTMResponse{Error: err.Error()}
		}
		status := s.catalog.authStatus()
		return YTMResponse{Auth: &status}
	case "auth-tv-start":
		login, err := s.catalog.startTVLogin(ctx)
		if err != nil {
			return YTMResponse{Error: err.Error()}
		}
		return YTMResponse{TVLogin: &login}
	case "auth-tv-status":
		login := s.catalog.tvLoginStatus()
		out := YTMResponse{TVLogin: &login}
		if login.Status == "done" {
			status := s.catalog.authStatus()
			out.Auth = &status
		}
		return out
	case "auth-tv-cancel":
		s.catalog.cancelTVLogin()
		return YTMResponse{TVLogin: &TVLoginState{Status: "idle"}}
	case "auth-logout":
		s.catalog.cancelTVLogin()
		if err := s.catalog.logout(); err != nil {
			return YTMResponse{Error: err.Error()}
		}
		// Do not keep stale personal search results selectable after logout.
		s.mu.Lock()
		s.latestSearch = nil
		s.mu.Unlock()
		return YTMResponse{Auth: &AuthStatus{}}
	case "auth-check":
		auth := s.catalog.credentials()
		err := s.catalog.checkAuth(ctx, auth)
		status := s.catalog.authStatus()
		if err != nil {
			return YTMResponse{Auth: &status, Error: err.Error()}
		}
		return YTMResponse{Auth: &status}
	default:
		status := s.catalog.authStatus()
		return YTMResponse{Auth: &status}
	}

}

func isLikedQuery(q string) bool {
	switch strings.ToLower(strings.TrimSpace(q)) {
	case "мои лайки", "понравившиеся", "liked":
		return true
	}
	return false
}

// ── Каталог при входе через ТВ ──

// Personal requests of a YouTube TV sign-in. The Music web client rejects TV
// tokens (HTTP 400), so these go to the TVHTML5 client on www.youtube.com and
// return tileRenderer items instead of Music shelves.
var tvEndpoints = map[string]bool{"browse": true}

// Albums and Music pages exist only in the Music client; read them publicly.
func tvServes(endpoint string, body map[string]any) bool {
	id, _ := body["browseId"].(string)
	return tvEndpoints[endpoint] && !strings.HasPrefix(id, "MPRE") && !strings.HasPrefix(id, "FEmusic_")
}

func (c *Catalog) tvRequest(ctx context.Context, endpoint string, body map[string]any, auth *Credentials) (map[string]any, error) {
	payload := map[string]any{}
	for key, value := range body {
		if key != "context" && key != "isAudioOnly" {
			payload[key] = value
		}
	}
	payload["context"] = map[string]any{"client": map[string]any{"clientName": "TVHTML5", "clientVersion": "7." + time.Now().UTC().Format("20060102") + ".00.00", "hl": "ru", "gl": "US"}}
	raw, _ := json.Marshal(payload)
	client := *c.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	for attempt := 0; ; attempt++ {
		access, err := c.tvAccessToken(ctx, auth.TV)
		if err != nil {
			if errors.Is(err, errSessionExpired) {
				c.setAuthResult(auth, nil, err)
			}
			return nil, err
		}
		req, _ := http.NewRequestWithContext(ctx, "POST", tvOrigin+"/youtubei/v1/"+endpoint+"?prettyPrint=false", bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("User-Agent", tvUserAgent)
		req.Header.Set("Authorization", "Bearer "+access)
		resp, err := client.Do(req)
		if err != nil {
			return nil, errors.New("YouTube: network unavailable")
		}
		if resp.StatusCode == 401 && attempt == 0 {
			// The access token may have been revoked early; refresh it once.
			resp.Body.Close()
			c.forgetTVAccess()
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode == 401 || resp.StatusCode == 403 {
			c.setAuthResult(auth, nil, errTVExpired)
			return nil, errTVExpired
		}
		if resp.StatusCode != 200 {
			return nil, fmt.Errorf("YouTube: HTTP %d", resp.StatusCode)
		}
		var out map[string]any
		if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&out); err != nil {
			return nil, errors.New("YouTube: некорректный ответ сервера")
		}
		if responseLoggedOut(out) {
			c.setAuthResult(auth, nil, errTVExpired)
			return nil, errTVExpired
		}
		return out, nil
	}
}

func tileDuration(tile any) string {
	overlays, _ := get(tile, "header", "tileHeaderRenderer", "thumbnailOverlays").([]any)
	for _, overlay := range overlays {
		if s := text(get(overlay, "thumbnailOverlayTimeStatusRenderer", "text")); s != "" {
			return s
		}
	}
	return ""
}

func parseTile(tile any) (Track, bool) {
	if kind := str(get(tile, "contentType")); kind != "" && kind != "TILE_CONTENT_TYPE_VIDEO" {
		return Track{}, false
	}
	id := str(get(tile, "onSelectCommand", "watchEndpoint", "videoId"))
	if !videoID.MatchString(id) {
		return Track{}, false
	}
	meta := get(tile, "metadata", "tileMetadataRenderer")
	t := Track{ID: id, Title: text(get(meta, "title")), Artists: text(get(meta, "lines", 0, "lineRenderer", "items", 0, "lineItemRenderer", "text")), DurationMS: clockMS(tileDuration(tile)), ThumbnailURL: thumbnailURL(get(tile, "header", "tileHeaderRenderer"))}
	if t.Title == "" {
		t.Title = id
	}
	if t.ThumbnailURL == "" {
		t.ThumbnailURL = fallbackThumbnail(id)
	}
	return t, t.DurationMS <= 7200000
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func (c *Catalog) tvAccountInfo(ctx context.Context, auth *Credentials) (*YouTubeAccount, error) {
	data, err := c.tvRequest(ctx, "account/accounts_list", map[string]any{}, auth)
	if err != nil {
		return nil, err
	}
	account := YouTubeAccount{AuthUser: "0", Name: "Аккаунт Google (YouTube TV)", Selected: true}
	var walk func(any) bool
	walk = func(x any) bool {
		switch v := x.(type) {
		case map[string]any:
			if name := text(v["accountName"]); name != "" {
				account.Name = name
				account.Handle = text(v["channelHandle"])
				account.ThumbnailURL = thumbnailURL(map[string]any{"thumbnail": v["accountPhoto"]})
				return true
			}
			for _, key := range sortedKeys(v) {
				if walk(v[key]) {
					return true
				}
			}
		case []any:
			for _, item := range v {
				if walk(item) {
					return true
				}
			}
		}
		return false
	}
	walk(data)
	return &account, nil
}

// ── Вход по коду устройства ──

// TVLoginState is shown to the user while a code waits for confirmation.
// The device code and tokens never leave the daemon.
type TVLoginState struct {
	Status          string `json:"status"` // idle, waiting, done, failed
	UserCode        string `json:"user_code,omitempty"`
	VerificationURL string `json:"verification_url,omitempty"`
	ExpiresAt       int64  `json:"expires_at,omitempty"`
	Error           string `json:"error,omitempty"`
}

// One poll interval step; tests shorten it.
var tvPollUnit = time.Second

func (c *Catalog) tvLoginStatus() TVLoginState {
	c.tvLoginMu.Lock()
	defer c.tvLoginMu.Unlock()
	if c.tvLogin.Status == "" {
		return TVLoginState{Status: "idle"}
	}
	return c.tvLogin
}

func (c *Catalog) setTVLogin(id uint64, state TVLoginState) {
	c.tvLoginMu.Lock()
	defer c.tvLoginMu.Unlock()
	if c.tvLoginID == id {
		c.tvLogin = state
	}
}

func (c *Catalog) cancelTVLogin() {
	c.tvLoginMu.Lock()
	defer c.tvLoginMu.Unlock()
	if c.tvLoginCancel != nil {
		c.tvLoginCancel()
		c.tvLoginCancel = nil
	}
	c.tvLoginID++
	c.tvLogin = TVLoginState{}
}

// startTVLogin requests a code and waits for it in the background, so the
// control socket is not held for the minutes a person needs to enter it.
func (c *Catalog) startTVLogin(ctx context.Context) (TVLoginState, error) {
	c.cancelTVLogin()
	client, err := c.tvClientCredentials(ctx)
	if err != nil {
		return TVLoginState{}, err
	}
	seed := make([]byte, 16)
	rand.Read(seed)
	code, err := c.tvStartDevice(ctx, client, hex.EncodeToString(seed))
	if err != nil {
		return TVLoginState{}, err
	}
	expires := time.Now().Add(time.Duration(code.ExpiresIn) * time.Second)
	state := TVLoginState{Status: "waiting", UserCode: code.UserCode, VerificationURL: code.VerificationURL, ExpiresAt: expires.Unix()}
	wait, cancel := context.WithDeadline(context.Background(), expires)
	c.tvLoginMu.Lock()
	c.tvLoginID++
	id := c.tvLoginID
	c.tvLogin, c.tvLoginCancel = state, cancel
	c.tvLoginMu.Unlock()
	go c.waitTVLogin(wait, cancel, id, client, code, state, tvPollUnit)
	return state, nil
}

func (c *Catalog) waitTVLogin(ctx context.Context, cancel context.CancelFunc, id uint64, client tvClient, code tvDeviceCode, state TVLoginState, unit time.Duration) {
	defer cancel()
	interval := code.Interval
	fail := func(err error) {
		state.Status, state.Error, state.UserCode = "failed", err.Error(), ""
		c.setTVLogin(id, state)
	}
	for {
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				fail(errors.New("код входа истёк; запроси новый"))
			}
			return
		case <-time.After(time.Duration(interval) * unit):
		}
		token, slowDown, err := c.tvPollDevice(ctx, client, code.DeviceCode)
		if errors.Is(err, errTVPending) || errors.Is(err, errTVNetwork) {
			if slowDown && interval < 60 {
				interval += 5
			}
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				continue // reported by the Done branch
			}
			fail(err)
			return
		}
		// Keep working cookies of the previous sign-in for 18+ tracks.
		if current := c.credentials(); current.cookieSession() != nil {
			hybrid := *current.cookieSession()
			hybrid.TV = token
			if c.replaceAuth(ctx, &hybrid) == nil {
				c.setTVLogin(id, TVLoginState{Status: "done"})
				return
			}
		}
		if err := c.replaceAuth(ctx, &Credentials{TV: token}); err != nil {
			fail(err)
			return
		}
		c.setTVLogin(id, TVLoginState{Status: "done"})
		return
	}
}

// ── Обновление токена YouTube TV ──

// Sign-in through the YouTube TV app: a one-time code entered on another device
// yields a refresh token that does not rotate like browser cookies. YouTube's
// internal API accepts only tokens of its own TV client, so the client id and
// secret are read from the public youtube.com/tv script, as SmartTube does.
// The token is used only with the TVHTML5 client on www.youtube.com.

const (
	tvOrigin    = "https://www.youtube.com"
	tvUserAgent = "Mozilla/5.0 (ChromiumStylePlatform) Cobalt/Version"
	tvScope     = "http://gdata.youtube.com https://www.googleapis.com/auth/youtube-paid-content"
)

// TVToken is stored only in youtube-session.json, like browser cookies.
type TVToken struct {
	ClientID     string `json:"client_id"`
	ClientSecret string `json:"client_secret"`
	RefreshToken string `json:"refresh_token"`
}

func (TVToken) String() string   { return "<YouTube TV token>" }
func (TVToken) GoString() string { return "<YouTube TV token>" }

type tvClient struct{ id, secret string }

type tvDeviceCode struct {
	DeviceCode      string `json:"device_code"`
	UserCode        string `json:"user_code"`
	VerificationURL string `json:"verification_url"`
	ExpiresIn       int    `json:"expires_in"`
	Interval        int    `json:"interval"`
}

type expiredError string

func (e expiredError) Error() string        { return string(e) }
func (e expiredError) Is(target error) bool { return target == errSessionExpired }

var errTVExpired error = expiredError("Вход через YouTube TV отозван или истёк. Выполните вход по коду заново.")
var errTVPending = errors.New("код ещё не подтверждён")
var errTVNetwork = errors.New("YouTube TV: network unavailable")

var (
	tvBaseScript  = regexp.MustCompile(`<script[^>]*\bid="base-js"[^>]*\bsrc="(/s/[^"]+)"|<script[^>]*\bsrc="(/s/[^"]+)"[^>]*\bid="base-js"`)
	tvClientField = regexp.MustCompile(`clientId:"([-\w]+\.apps\.googleusercontent\.com)",\s*[$\w]+:"([-\w]+)"`)
	tvSecretValue = regexp.MustCompile(`^[-\w]{1,200}$`)
)

func (t *TVToken) validate() error {
	if t == nil || len(t.ClientID) > 200 || !strings.HasSuffix(t.ClientID, ".apps.googleusercontent.com") || !tvSecretValue.MatchString(strings.TrimSuffix(t.ClientID, ".apps.googleusercontent.com")) {
		return errors.New("некорректный клиент YouTube TV")
	}
	if !tvSecretValue.MatchString(t.ClientSecret) {
		return errors.New("некорректный секрет клиента YouTube TV")
	}
	if len(t.RefreshToken) == 0 || len(t.RefreshToken) > 2048 {
		return errors.New("некорректный токен YouTube TV")
	}
	for _, ch := range t.RefreshToken {
		if ch <= 32 || ch >= 127 {
			return errors.New("некорректный токен YouTube TV")
		}
	}
	return nil
}

func (c *Catalog) tvGet(ctx context.Context, path string, limit int64) (string, error) {
	req, _ := http.NewRequestWithContext(ctx, "GET", tvOrigin+path, nil)
	req.Header.Set("User-Agent", tvUserAgent)
	client := *c.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		return "", errors.New("YouTube TV: network unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return "", errors.New("YouTube TV: страница входа недоступна")
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit))
	if err != nil {
		return "", errors.New("YouTube TV: network unavailable")
	}
	return string(raw), nil
}

// The client changes rarely; keep it for a day to avoid a 1 MB download per refresh.
func (c *Catalog) tvClientCredentials(ctx context.Context) (tvClient, error) {
	c.tvMu.Lock()
	cached, at := c.tvClient, c.tvClientAt
	c.tvMu.Unlock()
	if cached.id != "" && time.Since(at) < 24*time.Hour {
		return cached, nil
	}
	page, err := c.tvGet(ctx, "/tv", 2<<20)
	if err != nil {
		return tvClient{}, err
	}
	m := tvBaseScript.FindStringSubmatch(page)
	if m == nil {
		return tvClient{}, errors.New("YouTube TV: не найден скрипт входа; вход по коду временно недоступен")
	}
	path := m[1] + m[2]
	if strings.Contains(path, "//") || strings.Contains(path, "..") {
		return tvClient{}, errors.New("YouTube TV: неожиданный адрес скрипта входа")
	}
	script, err := c.tvGet(ctx, path, 8<<20)
	if err != nil {
		return tvClient{}, err
	}
	f := tvClientField.FindStringSubmatch(script)
	if f == nil {
		return tvClient{}, errors.New("YouTube TV: не найден клиент входа; вход по коду временно недоступен")
	}
	client := tvClient{id: f[1], secret: f[2]}
	c.tvMu.Lock()
	c.tvClient, c.tvClientAt = client, time.Now()
	c.tvMu.Unlock()
	return client, nil
}

type tvOAuthReply struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	ExpiresIn    int    `json:"expires_in"`
	Error        string `json:"error"`
}

func (c *Catalog) tvOAuth(ctx context.Context, path string, form url.Values, out any) (int, error) {
	req, _ := http.NewRequestWithContext(ctx, "POST", tvOrigin+path, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("User-Agent", tvUserAgent)
	client := *c.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		return 0, errTVNetwork
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(out); err != nil {
		return resp.StatusCode, errors.New("YouTube TV: некорректный ответ сервера входа")
	}
	return resp.StatusCode, nil
}

func (c *Catalog) tvStartDevice(ctx context.Context, client tvClient, deviceID string) (tvDeviceCode, error) {
	var code tvDeviceCode
	status, err := c.tvOAuth(ctx, "/o/oauth2/device/code", url.Values{"client_id": {client.id}, "scope": {tvScope}, "device_id": {deviceID}, "device_model": {"ytlr::"}}, &code)
	if err != nil {
		return code, err
	}
	if status != 200 || code.DeviceCode == "" || code.UserCode == "" || len(code.UserCode) > 32 {
		return code, errors.New("YouTube TV: не удалось получить код входа")
	}
	if u, e := url.Parse(code.VerificationURL); e != nil || u.Scheme != "https" || !(u.Hostname() == "www.google.com" || u.Hostname() == "google.com") {
		code.VerificationURL = "https://www.google.com/device"
	}
	if code.Interval < 5 {
		code.Interval = 5
	}
	if code.ExpiresIn <= 0 || code.ExpiresIn > 3600 {
		code.ExpiresIn = 1800
	}
	return code, nil
}

// tvPollDevice returns errTVPending until the code is confirmed; slowDown asks to poll less often.
func (c *Catalog) tvPollDevice(ctx context.Context, client tvClient, deviceCode string) (token *TVToken, slowDown bool, err error) {
	var reply tvOAuthReply
	if _, err := c.tvOAuth(ctx, "/o/oauth2/token", url.Values{"client_id": {client.id}, "client_secret": {client.secret}, "code": {deviceCode}, "grant_type": {"http://oauth.net/grant_type/device/1.0"}}, &reply); err != nil {
		return nil, false, err
	}
	switch reply.Error {
	case "":
	case "authorization_pending":
		return nil, false, errTVPending
	case "slow_down":
		return nil, true, errTVPending
	case "access_denied":
		return nil, false, errors.New("вход отклонён на странице Google")
	case "expired_token":
		return nil, false, errors.New("код входа истёк; запроси новый")
	default:
		return nil, false, errors.New("YouTube TV: вход не выполнен")
	}
	token = &TVToken{ClientID: client.id, ClientSecret: client.secret, RefreshToken: reply.RefreshToken}
	if token.validate() != nil {
		return nil, false, errors.New("YouTube TV: сервер не выдал токен обновления")
	}
	c.rememberTVAccess(token, reply.AccessToken, reply.ExpiresIn)
	return token, false, nil
}

func (c *Catalog) rememberTVAccess(token *TVToken, access string, expiresIn int) {
	if access == "" || expiresIn <= 0 {
		return
	}
	c.tvMu.Lock()
	c.tvAccess, c.tvAccessFor = access, token.RefreshToken
	// Refresh a minute early so a long request does not cross the expiry.
	c.tvAccessUntil = time.Now().Add(time.Duration(expiresIn)*time.Second - time.Minute)
	c.tvMu.Unlock()
}

// tvAccessToken returns a short-lived access token, refreshing it when needed.
func (c *Catalog) tvAccessToken(ctx context.Context, token *TVToken) (string, error) {
	if err := token.validate(); err != nil {
		return "", err
	}
	c.tvMu.Lock()
	if c.tvAccessFor == token.RefreshToken && time.Now().Before(c.tvAccessUntil) {
		access := c.tvAccess
		c.tvMu.Unlock()
		return access, nil
	}
	c.tvMu.Unlock()
	var reply tvOAuthReply
	status, err := c.tvOAuth(ctx, "/o/oauth2/token", url.Values{"client_id": {token.ClientID}, "client_secret": {token.ClientSecret}, "refresh_token": {token.RefreshToken}, "grant_type": {"refresh_token"}}, &reply)
	if err != nil {
		return "", err
	}
	if reply.Error == "invalid_grant" || reply.Error == "unauthorized_client" || reply.Error == "invalid_client" {
		return "", errTVExpired
	}
	if status != 200 || reply.AccessToken == "" {
		return "", errors.New("YouTube TV: не удалось обновить вход")
	}
	c.rememberTVAccess(token, reply.AccessToken, reply.ExpiresIn)
	return reply.AccessToken, nil
}

func (c *Catalog) forgetTVAccess() {
	c.tvMu.Lock()
	c.tvAccess, c.tvAccessFor, c.tvAccessUntil = "", "", time.Time{}
	c.tvMu.Unlock()
}
