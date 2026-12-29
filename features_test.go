package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestFeaturesVoice(t *testing.T) {
	for _, title := range []string{"трек группа крови", "альбом группа крови", "треки автора кино"} {
		phrase := "Алиса, включи " + title + " на всех колонках"
		if parseWithPreference(phrase, false, false, true).Kind != CmdNone {
			t.Fatal("missing suffix accepted")
		}
		cmd := parseWithPreference(phrase, false, true, false)
		if cmd.Kind != CmdPlay || !cmd.AllStations {
			t.Fatal(cmd)
		}
		if other := parseWithPreference(phrase+" на ютубе", false, false, true); other != cmd {
			t.Fatal(other)
		}
		if got := announcement(cmd, false, []string{"192.168.1.110:2222"}); got != "Включаю "+title+" на YouTube Music на всех колонках. Колонка 110 не отвечает" {
			t.Fatal(got)
		}
	}
	if parseWithPreference("пауза", true, false, true).Kind != CmdPause {
		t.Fatal("controls")
	}
}
func TestFeaturesRadio(t *testing.T) {
	s := testPlayer(t)
	s.catalog.http.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/youtubei/v1/next" || r.Header.Get("Cookie") == "" {
			t.Error("account missing", r.URL.Path)
		}
		var q map[string]any
		json.NewDecoder(r.Body).Decode(&q)
		if q["playlistId"] != "RDAMVMabcdefghijk" {
			t.Error("wrong mix")
		}
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"playlistPanelVideoRenderer":{"videoId":"12345678901","title":{"simpleText":"noise"}}}`))}, nil
	})
	more, e := s.catalog.radio(context.Background(), "abcdefghijk")
	if e != nil || len(more) != 1 {
		t.Fatal(e, more)
	}
	q := siteQueue{tracks: []Track{{ID: "abcdefghijk", Title: "start"}}}
	q.tracks = addRadio(q.tracks, append(more, more[0], q.tracks[0]))
	if len(q.tracks) != 2 || !q.tracks[1].Radio {
		t.Fatal(q)
	}
	if _, err := q.change(YTMRequest{Query: "add", Item: &Track{Title: "manual", ID: "bbbbbbbbbbb"}}); err != nil || q.tracks[1].Radio {
		t.Fatal(q)
	}
	if _, e = q.change(YTMRequest{Query: "next"}); e != nil {
		t.Fatal(e)
	}
	if _, e = q.change(YTMRequest{Query: "history", Index: 0, Item: &q.tracks[0]}); e != nil || q.index != 0 {
		t.Fatal(e)
	}
	on := true
	if e = s.configure("autoplay", &on); e != nil || !loadPreferences().Autoplay {
		t.Fatal(e)
	}
	if len(stations()) != 0 {
		t.Fatal("hardcoded peers")
	}
	if e = saveConfig("stations.json", map[string]string{"192.168.1.250:2222": "test"}); e != nil || len(stations()) != 1 {
		t.Fatal(e)
	}
}
