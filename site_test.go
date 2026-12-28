package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSiteCommands(t *testing.T) {
	s := testPlayer(t)
	srv := httptest.NewServer(&sitePanel{player: s, volume: 40, checked: time.Now()})
	defer srv.Close()
	call := func(payload string, code int) string {
		t.Helper()
		req, _ := http.NewRequest("POST", srv.URL+"/api", strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", srv.URL)
		if code == 403 {
			req.Header.Set("Origin", "http://example.org")
		}
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != code || !json.Valid(b) && code == 200 {
			t.Fatalf("%s: %d %s", payload, resp.StatusCode, b)
		}
		return string(b)
	}
	call(`{"action":"stop"}`, 403)
	call(`{"action":"auth-status"}`, 400)
	call(`{"action":"volume","volume":101}`, 400)
	call(`{"action":"station","id":"127.0.0.1:22"}`, 400)
	call(`{"action":"play","step":"apply"}`, 400)
	call(`{"action":"pick","id":"abcdefghijk"}`, 400)
	if body := call(`{"action":"status"}`, 200); strings.Contains(body, `"auth"`) || !strings.Contains(body, `"volume":40`) {
		t.Fatal(body)
	}
	call(`{"action":"search","query":"Кино"}`, 200)
	call(`{"action":"add","id":"abcdefghijk"}`, 200)
	if st := s.Status(); st.Index != -1 || st.Status != "stopped" {
		t.Fatal(st)
	}
	call(`{"action":"seek","position_ms":1000}`, 400)
	call(`{"action":"resume"}`, 200)
	waitPlaying(t, s, 0)
	call(`{"action":"command","query":"Алиса, пауза"}`, 200)
	if s.Status().Status != "paused" {
		t.Fatal(s.Status())
	}
	call(`{"action":"add","id":"abcdefghijk"}`, 200)
	call(`{"action":"pick","id":"abcdefghijk"}`, 200)
	waitPlaying(t, s, 1)
	call(`{"action":"previous"}`, 200)
	waitPlaying(t, s, 0)
	call(`{"action":"up","index":1,"id":"abcdefghijk"}`, 200)
	call(`{"action":"remove","index":0,"id":"wrong"}`, 400)
	call(`{"action":"remove","index":0,"id":"abcdefghijk"}`, 200)
	call(`{"action":"jump","index":0,"id":"abcdefghijk"}`, 200)
	waitPlaying(t, s, 1)
	call(`{"action":"previous"}`, 200)
	call(`{"action":"clear"}`, 200)
	if len(s.Status().Queue) != 1 {
		t.Fatal(s.Status())
	}
	call(`{"action":"stop"}`, 200)
}

func TestSiteGroupQueue(t *testing.T) {
	s := testPlayer(t)
	s.mu.Lock()
	s.group = &groupSession{host: "host", leader: true, id: "test", members: []string{"host", "client"}}
	s.state.Queue = []Track{{ID: "abcdefghijk", Title: "First"}}
	s.mu.Unlock()
	out := s.Do(t.Context(), YTMRequest{Action: "playlist", Step: "forward", Host: "host", Session: "test", Query: "add", Item: &Track{ID: "12345678901", Title: "Second"}})
	if out.Error != "" || len(out.State.Queue) != 2 {
		t.Fatal(out.Error)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.state.Queue) != 1 {
		t.Fatal("native playback changed")
	}
	s.leaveGroupLocked()
	if len(s.state.Queue) != 2 {
		t.Fatal("queue lost on detach")
	}
}
