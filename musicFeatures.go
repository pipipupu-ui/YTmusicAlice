package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type preferences struct {
	Autoplay bool `json:"autoplay"`
	Required bool `json:"required"`
}

func (s *YTMPlayer) preferences() preferences { s.mu.Lock(); defer s.mu.Unlock(); return s.prefs }
func (s *YTMPlayer) configure(name string, value *bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if value == nil {
		return errors.New("не задано значение")
	}
	p := s.prefs
	if name == "required" {
		p.Required = *value
	} else {
		if s.group != nil && !s.group.leader {
			return errors.New("измените автовоспроизведение на хосте")
		}
		p.Autoplay = *value
	}
	if e := saveConfig("settings.json", p); e != nil {
		return e
	}
	s.prefs = p
	if !p.Autoplay {
		q, i := &s.state.Queue, s.state.Index
		if s.group != nil && s.group.plan != nil {
			q, i = &s.group.plan.tracks, s.group.plan.index
		}
		out := (*q)[:0]
		for j, t := range *q {
			if j <= i || !t.Radio {
				out = append(out, t)
			}
		}
		*q = out
	}
	return nil
}
func loadPreferences() preferences {
	p := preferences{Required: true}
	if b, e := os.ReadFile(filepath.Join(dataDir(), "settings.json")); e == nil {
		json.Unmarshal(b, &p)
	}
	return p
}

func (c *Catalog) radio(ctx context.Context, id string) ([]Track, error) {
	body := map[string]any{"videoId": id, "playlistId": "RDAMVM" + id, "isAudioOnly": true, "enablePersistentPlaylistPanel": true}
	auth := c.credentials()
	if auth.isTV() {
		data, err := c.tvRequest(ctx, "next", body, auth)
		if err == nil {
			if ts := parseTracks(data); len(ts) > 1 {
				return ts, nil
			}
		}
	}
	data, err := c.requestWithAuth(ctx, "next", body, auth.cookieSession())
	if err != nil {
		return nil, err
	}
	return parseTracks(data), nil
}
func addRadio(q []Track, more []Track) []Track {
	seen := map[string]bool{}
	for _, t := range q {
		seen[t.ID] = true
	}
	count := 0
	for _, t := range more {
		if !videoID.MatchString(t.ID) || seen[t.ID] {
			continue
		}
		seen[t.ID] = true
		t.Radio = true
		q = append(q, t)
		count++
		if count == 5 {
			break
		}
	}
	return q
}
func (s *YTMPlayer) radioLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var retry time.Time
	var last string
	var previousGeneration uint64
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if !s.preferences().Autoplay {
			continue
		}
		st := s.Status()
		if st.Status != "playing" || st.Index < 0 || len(st.Queue) <= st.Index || len(st.Queue)-st.Index > 3 {
			continue
		}
		id := st.Queue[st.Index].ID
		s.mu.Lock()
		g, gen := s.group, s.generation
		s.mu.Unlock()
		if (id == last && gen == previousGeneration && time.Now().Before(retry)) || g != nil && !g.leader {
			continue
		}
		previousGeneration = gen
		last = id
		retry = time.Now().Add(25 * time.Second)
		epoch := s.catalog.authEpoch.Load()
		req, cancel := context.WithTimeout(ctx, 15*time.Second)
		more, err := s.catalog.radio(req, id)
		cancel()
		if err != nil {
			log.Printf("Рекомендации: %v", err)
			continue
		}
		s.mu.Lock()
		if !s.closing && s.generation == gen && s.group == g && s.prefs.Autoplay && epoch == s.catalog.authEpoch.Load() {
			q, i := &s.state.Queue, &s.state.Index
			if g != nil {
				if g.plan == nil {
					g.plan = &siteQueue{tracks: append([]Track(nil), s.state.Queue...), index: s.state.Index}
				}
				q, i = &g.plan.tracks, &g.plan.index
			}
			if *i >= 0 && *i < len(*q) && (*q)[*i].ID == id {
				if *i > 500 {
					*q = append([]Track(nil), (*q)[*i-450:]...)
					*i = 450
				}
				before := len(*q)
				*q = addRadio(*q, more)
				log.Printf("Рекомендации: добавлено %d", len(*q)-before)
			}
		}
		s.mu.Unlock()
	}
}

func (c *Catalog) collections(ctx context.Context, term, kind string) ([]Track, error) {
	params, prefix := "EgWKAQIYAWoMEA4QChADEAQQCRAF", "MPRE"
	if kind == "artists" {
		params, prefix = "EgWKAQIgAWoMEA4QChADEAQQCRAF", "UC"
	}
	root, err := c.requestWithAuth(ctx, "search", map[string]any{"query": term, "params": params}, c.credentials().cookieSession())
	if err != nil {
		return nil, err
	}
	out := []Track{}
	seen := map[string]bool{}
	var walk func(any)
	walk = func(x any) {
		switch v := x.(type) {
		case []any:
			for _, a := range v {
				walk(a)
			}
		case map[string]any:
			for _, k := range []string{"musicResponsiveListItemRenderer", "musicTwoRowItemRenderer"} {
				z := v[k]
				if z == nil {
					continue
				}
				id := str(get(z, "navigationEndpoint", "browseEndpoint", "browseId"))
				if id == "" {
					id = firstKey(z, "browseId")
				}
				title := text(get(z, "flexColumns", 0, "musicResponsiveListItemFlexColumnRenderer", "text"))
				if title == "" {
					title = text(get(z, "title"))
				}
				if strings.HasPrefix(id, prefix) && !seen[id] && title != "" {
					seen[id] = true
					out = append(out, Track{ID: id, Title: title, Artists: text(get(z, "flexColumns", 1, "musicResponsiveListItemFlexColumnRenderer", "text")), ThumbnailURL: thumbnailURL(z)})
				}
				return
			}
			for _, a := range v {
				walk(a)
			}
		}
	}
	walk(root)
	if len(out) == 0 {
		return nil, errNoTracks
	}
	return out, nil
}
func (c *Catalog) artistSongs(ctx context.Context, id, name string) ([]Track, error) {
	if id == "" {
		artists, err := c.collections(ctx, name, "artists")
		if err != nil {
			return nil, err
		}
		id, name = artists[0].ID, artists[0].Title
	}
	data, err := c.requestWithAuth(ctx, "browse", map[string]any{"browseId": id}, c.credentials().cookieSession())
	if err != nil {
		return nil, err
	}
	var shelf any
	var walk func(any)
	walk = func(v any) {
		if shelf != nil {
			return
		}
		switch a := v.(type) {
		case map[string]any:
			if a["musicShelfRenderer"] != nil {
				shelf = a["musicShelfRenderer"]
				return
			}
			for _, x := range a {
				walk(x)
			}
		case []any:
			for _, x := range a {
				walk(x)
			}
		}
	}
	walk(data)
	tracks := parseTracks(shelf)
	if len(tracks) == 0 {
		tracks = parseTracks(data)
	}
	if len(tracks) == 0 {
		return nil, errNoTracks
	}
	return withArtist(tracks, name), nil
}
func (c *Catalog) musicLookup(ctx context.Context, q string) ([]Track, error) {
	if name, ok := strings.CutPrefix(q, "треки автора "); ok {
		return c.artistSongs(ctx, "", name)
	}
	if id, ok := strings.CutPrefix(q, "collection:MPRE"); ok {
		return c.browse(ctx, "MPRE"+id)
	}
	if id, ok := strings.CutPrefix(q, "collection:UC"); ok {
		return c.artistSongs(ctx, "UC"+id, "")
	}
	return c.playLookup(ctx, q)
}

func announcement(cmd Command, grouped bool, offline []string) string {
	q := cmd.Query
	if q == "" {
		q = defaultTrackQuery
	}
	if !strings.HasPrefix(q, "альбом ") && !strings.HasPrefix(q, "треки автора ") {
		q = "трек " + q
	}
	msg := "Включаю " + q + " на YouTube Music"
	if grouped || cmd.AllStations {
		msg += announceAllSuffix
	}
	for _, addr := range offline {
		ip, _, _ := strings.Cut(addr, ":")
		msg += ". Колонка " + ip[strings.LastIndex(ip, ".")+1:] + " не отвечает"
	}
	return msg
}
