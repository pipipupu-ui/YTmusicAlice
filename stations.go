package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"golang.org/x/crypto/ssh"
	"log"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

var bookMu sync.Mutex
var discoveryMu sync.Mutex

func saveConfig(name string, v any) error {
	b, e := json.MarshalIndent(v, "", "  ")
	if e != nil {
		return e
	}
	if e = os.MkdirAll(dataDir(), 0700); e != nil {
		return e
	}
	path := filepath.Join(dataDir(), name)
	if e = os.WriteFile(path+".tmp", b, 0600); e != nil {
		return e
	}
	return os.Rename(path+".tmp", path)
}
func readBook() map[string]string {
	b, e := os.ReadFile(filepath.Join(dataDir(), "stations.json"))
	var m map[string]string
	if os.IsNotExist(e) {
		return map[string]string{}
	}
	if e != nil || json.Unmarshal(b, &m) != nil || m == nil {
		return nil
	}
	return m
}
func stationKey(addr string) string { bookMu.Lock(); defer bookMu.Unlock(); return readBook()[addr] }
func stations() []string {
	bookMu.Lock()
	defer bookMu.Unlock()
	out := []string{}
	for k := range readBook() {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
func localIPv4() net.IP {
	c, e := net.Dial("udp4", "192.0.2.1:9")
	if e == nil {
		defer c.Close()
		if ip := c.LocalAddr().(*net.UDPAddr).IP; ip.IsPrivate() {
			return ip.To4()
		}
	}
	aa, _ := net.InterfaceAddrs()
	for _, a := range aa {
		if n, ok := a.(*net.IPNet); ok && n.IP.To4() != nil && n.IP.IsPrivate() {
			return n.IP.To4()
		}
	}
	return nil
}
func publicKey(addr string) (string, error) {
	c, e := net.DialTimeout("tcp4", addr, 2*time.Second)
	if e != nil {
		return "", e
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(2 * time.Second))
	var key string
	ssh.NewClientConn(c, addr, &ssh.ClientConfig{User: sshUser, HostKeyCallback: func(_ string, _ net.Addr, k ssh.PublicKey) error {
		key = strings.TrimSpace(string(ssh.MarshalAuthorizedKey(k)))
		return errors.New("получен публичный ключ")
	}})
	if key == "" {
		return "", errors.New("нет SSH-ключа " + addr)
	}
	return key, nil
}
func enroll(addr string) error {
	key, e := publicKey(addr)
	if e != nil {
		return e
	}
	bookMu.Lock()
	defer bookMu.Unlock()
	m := readBook()
	if m == nil {
		return errors.New("проверьте stations.json")
	}
	if prev, exists := m[addr]; exists {
		fields := strings.Fields(prev)
		if len(fields) < 2 || strings.Join(fields[:2], " ") != key {
			return errors.New("изменился SSH-ключ " + addr)
		}
		return nil
	}
	m[addr] = key
	return saveConfig("stations.json", m)
}

const discoveryPort = 22223
const probe = "aliceproxy.discovery.v1 "

func serveDiscovery(ctx context.Context) {
	go func() {
		for range 24 {
			if ip := localIPv4(); ip != nil {
				addr := ip.String() + ":2222"
				if stationKey(addr) != "" || enroll(addr) == nil {
					return
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
			}
		}
		log.Print("Не удалось добавить локальную станцию, запустите поиск вручную")
	}()
	c, e := net.ListenUDP("udp4", &net.UDPAddr{Port: discoveryPort})
	if e != nil {
		log.Print(e)
		return
	}
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	var buf [128]byte
	for {
		n, a, e := c.ReadFromUDP(buf[:])
		if e != nil {
			return
		}
		if a.IP.IsPrivate() && n == len(probe)+26 && strings.HasPrefix(string(buf[:n]), probe) {
			c.WriteToUDP(append([]byte("ok "), buf[:n]...), a)
		}
	}
}
func scanStations() (int, error) {
	if !discoveryMu.TryLock() {
		return 0, errors.New("поиск уже идёт")
	}
	defer discoveryMu.Unlock()
	ip := localIPv4()
	if ip == nil {
		return 0, errors.New("нет локальной сети")
	}
	c, e := net.ListenUDP("udp4", &net.UDPAddr{IP: ip})
	if e != nil {
		return 0, e
	}
	defer c.Close()
	nonce := probe + rand.Text()
	dest := net.IPv4bcast
	aa, _ := net.InterfaceAddrs()
	for _, a := range aa {
		if n, ok := a.(*net.IPNet); ok && n.IP.Equal(ip) && len(n.Mask) == 4 {
			dest = append(net.IP(nil), ip...)
			for i := range dest {
				dest[i] |= ^n.Mask[i]
			}
		}
	}
	seen := map[string]bool{}
	for range 2 {
		if _, e = c.WriteToUDP([]byte(nonce), &net.UDPAddr{IP: dest, Port: discoveryPort}); e != nil {
			return 0, e
		}
		c.SetReadDeadline(time.Now().Add(850 * time.Millisecond))
		var b [128]byte
		for len(seen) < 24 {
			n, a, err := c.ReadFromUDP(b[:])
			if err != nil {
				break
			}
			if a.Port == discoveryPort && a.IP.IsPrivate() && !ip.Equal(a.IP) && string(b[:n]) == "ok "+nonce {
				seen[a.IP.String()+":2222"] = true
			}
		}
	}
	if err := enroll(ip.String() + ":2222"); err != nil {
		return 0, err
	}
	var errs []error
	for addr := range seen {
		if err := enroll(addr); err != nil {
			errs = append(errs, err)
		}
	}
	return len(seen), errors.Join(errs...)
}
