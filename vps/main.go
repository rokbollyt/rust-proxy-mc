package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"regexp"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	testHost     = "api.rokboll.xyz"
	testPort     = 80
	testPath     = "/test?cc=1"
	expectedBody = "1banan"
	mcHost       = "test.neuras-smp.pro"
	mcPort       = 25565
	// Russian-speaking CIS + Baltics reachable from Russia (UA excluded because RU<->UA routing is mutually blocked)
	defaultCC = "RU,BY,KZ,UZ,KG,TJ,AM,AZ,GE,MD,EE,LV,LT"
	poolFile  = "/opt/rokboll-proxy/pool.json"
)

var socks5Sources = []string{
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks5&country=RU&proxy_format=ipport&format=text",
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks5&country=BY&proxy_format=ipport&format=text",
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks5&country=KZ&proxy_format=ipport&format=text",
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks5&country=MD&proxy_format=ipport&format=text",
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks5&country=GE&proxy_format=ipport&format=text",
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks5&country=AM&proxy_format=ipport&format=text",
	"https://www.proxy-list.download/api/v1/get?type=socks5&country=RU",
	"https://proxylist.geonode.com/api/proxy-list?limit=500&page=1&country=RU&protocols=socks5&sort_by=lastChecked&sort_type=desc",
	"https://proxylist.geonode.com/api/proxy-list?limit=500&page=2&country=RU&protocols=socks5&sort_by=lastChecked&sort_type=desc",
	"https://proxylist.geonode.com/api/proxy-list?limit=500&page=1&country=KZ&protocols=socks5&sort_by=lastChecked&sort_type=desc",
	"https://proxylist.geonode.com/api/proxy-list?limit=500&page=1&country=BY&protocols=socks5&sort_by=lastChecked&sort_type=desc",
	"https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/RU/data.txt",
	"https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/KZ/data.txt",
	"https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/BY/data.txt",
	"https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/MD/data.txt",
	"https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/GE/data.txt",
	"https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks5.txt",
	"https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/socks5.txt",
	"https://raw.githubusercontent.com/zloi-user/hideip.me/main/socks5.txt",
	"https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/socks5.txt",
	"https://raw.githubusercontent.com/hookzof/socks5_list/master/proxy.txt",
	"https://raw.githubusercontent.com/roosterkid/openproxylist/main/SOCKS5_RAW.txt",
	"https://raw.githubusercontent.com/mmpx12/proxy-list/master/socks5.txt",
	"https://raw.githubusercontent.com/prxchk/proxy-list/main/socks5.txt",
	"https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/socks5.txt",
	"https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/socks5.txt",
	"https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/socks5.txt",
	"https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-socks5.txt",
	"https://raw.githubusercontent.com/officialputuid/KangProxy/KangProxy/socks5/socks5.txt",
	"https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/protocols/socks5/data.txt",
	"https://raw.githubusercontent.com/sunny9577/proxy-scraper/master/generated/socks5_proxies.txt",
	"https://raw.githubusercontent.com/rdavydov/proxy-list/main/proxies/socks5.txt",
	"https://raw.githubusercontent.com/ALIILAPRO/Proxy/main/socks5.txt",
	"https://raw.githubusercontent.com/manuGMG/proxy-365/main/SOCKS5.txt",
	"https://raw.githubusercontent.com/caliphdev/Proxy-List/master/socks5.txt",
	"https://raw.githubusercontent.com/yemixzy/proxy-list/main/proxies/socks5.txt",
	"https://raw.githubusercontent.com/TuanMinPay/live-proxy/master/socks5.txt",
	"https://raw.githubusercontent.com/r00tee/Proxy-List/main/Socks5.txt",
	"https://raw.githubusercontent.com/dpangestuw/Free-Proxy/refs/heads/main/socks5_proxies.txt",
	"https://raw.githubusercontent.com/ClearProxy/checked-proxy-list/main/socks5/raw/all.txt",
	"https://raw.githubusercontent.com/casals-ar/proxy-list/main/socks5",
	"https://raw.githubusercontent.com/zevtyardt/proxy-list/main/socks5.txt",
	"https://raw.githubusercontent.com/elliottophellia/yakumo/master/results/socks5/global/socks5_checked.txt",
	"https://raw.githubusercontent.com/im-razvan/proxy_list/main/socks5.txt",
	"https://raw.githubusercontent.com/Tsprnay/Proxy-lists/master/proxies/socks5.txt",
	"https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/socks5.txt",
	"https://raw.githubusercontent.com/rx443/proxy-list/main/online/socks5.txt",
	"https://raw.githubusercontent.com/gfpcom/free-proxy-list/main/list/socks5.txt",
	"https://raw.githubusercontent.com/Noctiro/getproxy/master/file/socks5.txt",
	"https://raw.githubusercontent.com/B4RC0DE-TM/proxy-list/main/SOCKS5.txt",
	"https://raw.githubusercontent.com/iptJq/proxy-list/main/socks5.txt",
	"https://raw.githubusercontent.com/vmheaven/VMHeaven-Free-Proxy-Updated/main/socks5.txt",
	"https://raw.githubusercontent.com/Skillter/ProxyGather/master/proxies/working-proxies-socks5.txt",
	"https://api.openproxylist.xyz/socks5.txt",
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks5&proxy_format=ipport&format=text",
}

var socks4Sources = []string{
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks4&country=RU&proxy_format=ipport&format=text",
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks4&country=BY&proxy_format=ipport&format=text",
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks4&country=KZ&proxy_format=ipport&format=text",
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks4&country=MD&proxy_format=ipport&format=text",
	"https://www.proxy-list.download/api/v1/get?type=socks4&country=RU",
	"https://proxylist.geonode.com/api/proxy-list?limit=500&page=1&country=RU&protocols=socks4&sort_by=lastChecked&sort_type=desc",
	"https://proxylist.geonode.com/api/proxy-list?limit=500&page=2&country=RU&protocols=socks4&sort_by=lastChecked&sort_type=desc",
	"https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/RU/data.txt",
	"https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/KZ/data.txt",
	"https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/BY/data.txt",
	"https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks4.txt",
	"https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/socks4.txt",
	"https://raw.githubusercontent.com/zloi-user/hideip.me/main/socks4.txt",
	"https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/socks4.txt",
	"https://raw.githubusercontent.com/roosterkid/openproxylist/main/SOCKS4_RAW.txt",
	"https://raw.githubusercontent.com/mmpx12/proxy-list/master/socks4.txt",
	"https://raw.githubusercontent.com/prxchk/proxy-list/main/socks4.txt",
	"https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/socks4.txt",
	"https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/socks4.txt",
	"https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/socks4.txt",
	"https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-socks4.txt",
	"https://raw.githubusercontent.com/officialputuid/KangProxy/KangProxy/socks4/socks4.txt",
	"https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/protocols/socks4/data.txt",
	"https://raw.githubusercontent.com/sunny9577/proxy-scraper/master/generated/socks4_proxies.txt",
	"https://raw.githubusercontent.com/rdavydov/proxy-list/main/proxies/socks4.txt",
	"https://raw.githubusercontent.com/ALIILAPRO/Proxy/main/socks4.txt",
	"https://raw.githubusercontent.com/caliphdev/Proxy-List/master/socks4.txt",
	"https://raw.githubusercontent.com/yemixzy/proxy-list/main/proxies/socks4.txt",
	"https://raw.githubusercontent.com/TuanMinPay/live-proxy/master/socks4.txt",
	"https://raw.githubusercontent.com/r00tee/Proxy-List/main/Socks4.txt",
	"https://raw.githubusercontent.com/dpangestuw/Free-Proxy/refs/heads/main/socks4_proxies.txt",
	"https://raw.githubusercontent.com/ClearProxy/checked-proxy-list/main/socks4/raw/all.txt",
	"https://raw.githubusercontent.com/casals-ar/proxy-list/main/socks4",
	"https://raw.githubusercontent.com/zevtyardt/proxy-list/main/socks4.txt",
	"https://raw.githubusercontent.com/elliottophellia/yakumo/master/results/socks4/global/socks4_checked.txt",
	"https://raw.githubusercontent.com/im-razvan/proxy_list/main/socks4.txt",
	"https://raw.githubusercontent.com/Tsprnay/Proxy-lists/master/proxies/socks4.txt",
	"https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/socks4.txt",
	"https://raw.githubusercontent.com/rx443/proxy-list/main/online/socks4.txt",
	"https://raw.githubusercontent.com/gfpcom/free-proxy-list/main/list/socks4.txt",
	"https://raw.githubusercontent.com/Noctiro/getproxy/master/file/socks4.txt",
	"https://raw.githubusercontent.com/B4RC0DE-TM/proxy-list/main/SOCKS4.txt",
	"https://raw.githubusercontent.com/vmheaven/VMHeaven-Free-Proxy-Updated/main/socks4.txt",
	"https://raw.githubusercontent.com/Skillter/ProxyGather/master/proxies/working-proxies-socks4.txt",
	"https://api.openproxylist.xyz/socks4.txt",
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks4&proxy_format=ipport&format=text",
}

var httpSources = []string{
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=http&country=RU&proxy_format=ipport&format=text",
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=http&country=BY&proxy_format=ipport&format=text",
	"https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=http&country=KZ&proxy_format=ipport&format=text",
	"https://www.proxy-list.download/api/v1/get?type=https&country=RU",
	"https://www.proxy-list.download/api/v1/get?type=http&country=RU",
	"https://proxylist.geonode.com/api/proxy-list?limit=500&page=1&country=RU&protocols=http,https&sort_by=lastChecked&sort_type=desc",
	"https://proxylist.geonode.com/api/proxy-list?limit=500&page=2&country=RU&protocols=http,https&sort_by=lastChecked&sort_type=desc",
	"https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/RU/data.txt",
	"https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/KZ/data.txt",
	"https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/BY/data.txt",
	"https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt",
	"https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/https.txt",
	"https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/http.txt",
	"https://raw.githubusercontent.com/zloi-user/hideip.me/main/https.txt",
	"https://raw.githubusercontent.com/zloi-user/hideip.me/main/http.txt",
	"https://raw.githubusercontent.com/roosterkid/openproxylist/main/HTTPS_RAW.txt",
	"https://raw.githubusercontent.com/mmpx12/proxy-list/master/https.txt",
	"https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt",
	"https://raw.githubusercontent.com/prxchk/proxy-list/main/http.txt",
	"https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/http.txt",
	"https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/https.txt",
	"https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/https.txt",
	"https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-https.txt",
	"https://raw.githubusercontent.com/officialputuid/KangProxy/KangProxy/https/https.txt",
	"https://raw.githubusercontent.com/sunny9577/proxy-scraper/master/generated/http_proxies.txt",
	"https://raw.githubusercontent.com/r00tee/Proxy-List/main/Https.txt",
	"https://raw.githubusercontent.com/ClearProxy/checked-proxy-list/main/http/raw/all.txt",
	"https://raw.githubusercontent.com/casals-ar/proxy-list/main/https",
	"https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/https.txt",
	"https://raw.githubusercontent.com/vmheaven/VMHeaven-Free-Proxy-Updated/main/https.txt",
	"https://raw.githubusercontent.com/Skillter/ProxyGather/master/proxies/working-proxies-http.txt",
	"https://api.openproxylist.xyz/http.txt",
}

var (
	ipPortRe     = regexp.MustCompile(`\b(\d{1,3}(?:\.\d{1,3}){3}):(\d{2,5})\b`)
	protoLineRe  = regexp.MustCompile(`^(https?|socks4|socks5)://(\d{1,3}(?:\.\d{1,3}){3}):(\d{2,5})`)
	tunnelReq    = []byte(fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\nUser-Agent: curl/8.0\r\nConnection: close\r\n\r\n", testPath, testHost))
	connectReq   = []byte(fmt.Sprintf("CONNECT %s:%d HTTP/1.1\r\nHost: %s:%d\r\n\r\n", testHost, testPort, testHost, testPort))
	testIPv4     net.IP
	testIPv4Once sync.Once
	mcIPv4       net.IP
	mcIPv4Once   sync.Once
	mcPingBytes  []byte
	mcPingOnce   sync.Once
)

func getMCIPv4() net.IP {
	mcIPv4Once.Do(func() {
		ips, err := net.LookupIP(mcHost)
		if err == nil {
			for _, ip := range ips {
				if v4 := ip.To4(); v4 != nil {
					mcIPv4 = v4
					return
				}
			}
		}
		mcIPv4 = net.ParseIP("45.93.200.165").To4()
	})
	return mcIPv4
}

func encodeVarInt(v int) []byte {
	var out []byte
	u := uint32(v)
	for {
		b := byte(u & 0x7f)
		u >>= 7
		if u != 0 {
			b |= 0x80
		}
		out = append(out, b)
		if u == 0 {
			break
		}
	}
	return out
}

func getMCPingPacket() []byte {
	mcPingOnce.Do(func() {
		// Handshake packet (id=0, proto=767, host=mcHost, port=mcPort, next_state=1 Status) + Status Request (id=0)
		var hs []byte
		hs = append(hs, 0x00)
		hs = append(hs, encodeVarInt(767)...)
		hs = append(hs, encodeVarInt(len(mcHost))...)
		hs = append(hs, []byte(mcHost)...)
		hs = append(hs, byte(mcPort>>8), byte(mcPort&0xff))
		hs = append(hs, 0x01)
		pkt := append(encodeVarInt(len(hs)), hs...)
		pkt = append(pkt, 0x01, 0x00) // Status Request
		mcPingBytes = pkt
	})
	return mcPingBytes
}

func readVarInt(r io.Reader) (int, bool) {
	var num, shift int
	var b [1]byte
	for i := 0; i < 5; i++ {
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return 0, false
		}
		num |= int(b[0]&0x7f) << shift
		if b[0]&0x80 == 0 {
			return num, true
		}
		shift += 7
	}
	return 0, false
}

func checkMCTunnel(proto, addr string, timeout time.Duration) bool {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return false
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))

	ip := getMCIPv4()
	var rd io.Reader = conn
	switch proto {
	case "socks5":
		if _, err := conn.Write([]byte{0x05, 0x01, 0x00}); err != nil {
			return false
		}
		greet := make([]byte, 2)
		if _, err := io.ReadFull(conn, greet); err != nil || greet[0] != 0x05 || greet[1] != 0x00 {
			return false
		}
		req := []byte{0x05, 0x01, 0x00, 0x01, ip[0], ip[1], ip[2], ip[3], byte(mcPort >> 8), byte(mcPort & 0xff)}
		if _, err := conn.Write(req); err != nil {
			return false
		}
		head := make([]byte, 4)
		if _, err := io.ReadFull(conn, head); err != nil || head[0] != 0x05 || head[1] != 0x00 {
			return false
		}
		var skip int
		switch head[3] {
		case 0x01:
			skip = 6
		case 0x03:
			lb := make([]byte, 1)
			if _, err := io.ReadFull(conn, lb); err != nil {
				return false
			}
			skip = int(lb[0]) + 2
		case 0x04:
			skip = 18
		default:
			return false
		}
		if _, err := io.CopyN(io.Discard, conn, int64(skip)); err != nil {
			return false
		}
	case "socks4":
		req := []byte{0x04, 0x01, byte(mcPort >> 8), byte(mcPort & 0xff), ip[0], ip[1], ip[2], ip[3], 0x00}
		if _, err := conn.Write(req); err != nil {
			return false
		}
		resp := make([]byte, 8)
		if _, err := io.ReadFull(conn, resp); err != nil || resp[1] != 0x5a {
			return false
		}
	default:
		creq := fmt.Sprintf("CONNECT %s:%d HTTP/1.1\r\nHost: %s:%d\r\n\r\n", mcHost, mcPort, mcHost, mcPort)
		if _, err := conn.Write([]byte(creq)); err != nil {
			return false
		}
		br := bufio.NewReaderSize(conn, 512)
		statusLine, err := br.ReadString('\n')
		if err != nil || !strings.Contains(statusLine, " 200") {
			return false
		}
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				return false
			}
			if line == "\r\n" || line == "\n" {
				break
			}
		}
		rd = br
	}

	if _, err := conn.Write(getMCPingPacket()); err != nil {
		return false
	}
	pktLen, ok := readVarInt(rd)
	return ok && pktLen > 10 && pktLen < 262144
}

type candidate struct {
	host string
	port int
}

type result struct {
	Proxy     string `json:"proxy"`
	Addr      string `json:"addr"`
	Type      string `json:"type"`
	Country   string `json:"country"`
	LatencyMs int64  `json:"latency_ms"`
	UpdatedAt int64  `json:"updated_at"`
}

var (
	poolMu sync.RWMutex
	pool   = make(map[string]result)
)

func getTestIPv4() net.IP {
	testIPv4Once.Do(func() {
		ips, err := net.LookupIP(testHost)
		if err == nil {
			for _, ip := range ips {
				if v4 := ip.To4(); v4 != nil {
					testIPv4 = v4
					return
				}
			}
		}
		testIPv4 = net.ParseIP("104.21.14.83").To4()
	})
	return testIPv4
}

func loadPool() {
	b, err := os.ReadFile(poolFile)
	if err != nil {
		return
	}
	var saved []result
	if json.Unmarshal(b, &saved) != nil {
		return
	}
	cutoff := time.Now().Add(-60 * time.Minute).Unix()
	poolMu.Lock()
	for _, r := range saved {
		if r.UpdatedAt >= cutoff && r.Proxy != "" {
			pool[r.Proxy] = r
		}
	}
	n := len(pool)
	poolMu.Unlock()
	log.Printf("[pool] loaded %d proxies from disk", n)
}

func savePool() {
	poolMu.RLock()
	list := make([]result, 0, len(pool))
	for _, r := range pool {
		list = append(list, r)
	}
	poolMu.RUnlock()
	b, err := json.Marshal(list)
	if err != nil {
		return
	}
	_ = os.WriteFile(poolFile+".tmp", b, 0644)
	_ = os.Rename(poolFile+".tmp", poolFile)
}

func clampInt(s string, min, max, fallback int) int {
	if s == "" {
		return fallback
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		return fallback
	}
	if v < min {
		return min
	}
	if v > max {
		return max
	}
	return v
}

func fetchOneSource(ctx context.Context, client *http.Client, u string, proto string) []candidate {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil
	}

	out := make([]candidate, 0, 256)
	if strings.Contains(u, "geonode.com") {
		var payload struct {
			Data []struct {
				IP   string `json:"ip"`
				Port string `json:"port"`
			} `json:"data"`
		}
		if json.Unmarshal(body, &payload) == nil {
			for _, r := range payload.Data {
				p, _ := strconv.Atoi(r.Port)
				if r.IP != "" && p > 0 && p < 65536 {
					out = append(out, candidate{r.IP, p})
				}
			}
		}
		return out
	}
	if strings.Contains(u, "proxifly") && strings.Contains(u, "/countries/") {
		sc := bufio.NewScanner(bytes.NewReader(body))
		for sc.Scan() {
			m := protoLineRe.FindStringSubmatch(sc.Text())
			if m == nil {
				continue
			}
			pr := strings.ToLower(m[1])
			if pr == "https" {
				pr = "http"
			}
			if pr != proto {
				continue
			}
			p, _ := strconv.Atoi(m[3])
			if p > 0 && p < 65536 {
				out = append(out, candidate{m[2], p})
			}
		}
		return out
	}
	matches := ipPortRe.FindAllSubmatch(body, -1)
	for _, m := range matches {
		p, _ := strconv.Atoi(string(m[2]))
		if p > 0 && p < 65536 {
			out = append(out, candidate{string(m[1]), p})
		}
	}
	return out
}

func parseCountryResponse(data []byte, allowedCC string) (string, bool) {
	sep := bytes.Index(data, []byte("\r\n\r\n"))
	if sep == -1 {
		return "", false
	}
	headers := string(data[:sep])
	if !strings.Contains(headers, "200") {
		return "", false
	}
	body := strings.TrimSpace(string(data[sep+4:]))
	if !strings.HasPrefix(body, expectedBody+":") {
		return "", false
	}
	cc := strings.TrimPrefix(body, expectedBody+":")
	if allowedCC == "" || allowedCC == "ANY" {
		return cc, true
	}
	for _, a := range strings.Split(allowedCC, ",") {
		if strings.TrimSpace(a) == cc {
			return cc, true
		}
	}
	return "", false
}

func checkSOCKS5(addr string, timeout time.Duration, allowedCC string) (string, bool) {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return "", false
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))

	if _, err := conn.Write([]byte{0x05, 0x01, 0x00}); err != nil {
		return "", false
	}
	greet := make([]byte, 2)
	if _, err := io.ReadFull(conn, greet); err != nil || greet[0] != 0x05 || greet[1] != 0x00 {
		return "", false
	}

	req := make([]byte, 7+len(testHost))
	req[0], req[1], req[2], req[3] = 0x05, 0x01, 0x00, 0x03
	req[4] = byte(len(testHost))
	copy(req[5:], testHost)
	req[5+len(testHost)] = byte(testPort >> 8)
	req[6+len(testHost)] = byte(testPort & 0xff)
	if _, err := conn.Write(req); err != nil {
		return "", false
	}

	head := make([]byte, 4)
	if _, err := io.ReadFull(conn, head); err != nil || head[0] != 0x05 || head[1] != 0x00 {
		return "", false
	}
	var skip int
	switch head[3] {
	case 0x01:
		skip = 6
	case 0x03:
		lb := make([]byte, 1)
		if _, err := io.ReadFull(conn, lb); err != nil {
			return "", false
		}
		skip = int(lb[0]) + 2
	case 0x04:
		skip = 18
	default:
		return "", false
	}
	if _, err := io.CopyN(io.Discard, conn, int64(skip)); err != nil {
		return "", false
	}

	if _, err := conn.Write(tunnelReq); err != nil {
		return "", false
	}
	buf := make([]byte, 1024)
	n, _ := io.ReadFull(conn, buf)
	if n == 0 {
		return "", false
	}
	return parseCountryResponse(buf[:n], allowedCC)
}

func checkSOCKS4(addr string, timeout time.Duration, allowedCC string) (string, bool) {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return "", false
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))

	ip := getTestIPv4()
	req := []byte{
		0x04, 0x01,
		byte(testPort >> 8), byte(testPort & 0xff),
		ip[0], ip[1], ip[2], ip[3],
		0x00,
	}
	if _, err := conn.Write(req); err != nil {
		return "", false
	}
	resp := make([]byte, 8)
	if _, err := io.ReadFull(conn, resp); err != nil || resp[1] != 0x5a {
		return "", false
	}

	if _, err := conn.Write(tunnelReq); err != nil {
		return "", false
	}
	buf := make([]byte, 1024)
	n, _ := io.ReadFull(conn, buf)
	if n == 0 {
		return "", false
	}
	return parseCountryResponse(buf[:n], allowedCC)
}

// Verifies real HTTP CONNECT tunneling (so the proxy actually tunnels Minecraft TCP!)
func checkHTTPConnect(addr string, timeout time.Duration, allowedCC string) (string, bool) {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return "", false
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))

	if _, err := conn.Write(connectReq); err != nil {
		return "", false
	}
	br := bufio.NewReaderSize(conn, 1024)
	statusLine, err := br.ReadString('\n')
	if err != nil || !strings.Contains(statusLine, " 200") {
		return "", false
	}
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return "", false
		}
		if line == "\r\n" || line == "\n" {
			break
		}
	}

	if _, err := conn.Write(tunnelReq); err != nil {
		return "", false
	}
	buf := make([]byte, 1024)
	n, _ := io.ReadFull(br, buf)
	if n == 0 {
		return "", false
	}
	return parseCountryResponse(buf[:n], allowedCC)
}

func harvestProto(proto string, urls []string, workers int) {
	client := &http.Client{Timeout: 8 * time.Second}
	for {
		seen := make(map[string]struct{}, 8192)
		var totalChecked atomic.Int64
		var totalFound atomic.Int64

		for _, u := range urls {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			raw := fetchOneSource(ctx, client, u, proto)
			cancel()
			if len(raw) == 0 {
				continue
			}

			batch := make([]candidate, 0, len(raw))
			for _, c := range raw {
				k := fmt.Sprintf("%s:%d", c.host, c.port)
				if _, ok := seen[k]; !ok {
					seen[k] = struct{}{}
					batch = append(batch, c)
				}
			}
			raw = nil
			if len(batch) == 0 {
				continue
			}

			var cursor atomic.Int64
			wg := sync.WaitGroup{}
			w := workers
			if len(batch) < w {
				w = len(batch)
			}
			for i := 0; i < w; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						idx := int(cursor.Add(1) - 1)
						if idx >= len(batch) {
							return
						}
						c := batch[idx]
						totalChecked.Add(1)
						addr := fmt.Sprintf("%s:%d", c.host, c.port)
						t0 := time.Now()
						var cc string
						var ok bool
						switch proto {
						case "socks5":
							cc, ok = checkSOCKS5(addr, 2500*time.Millisecond, defaultCC)
						case "socks4":
							cc, ok = checkSOCKS4(addr, 2500*time.Millisecond, defaultCC)
						default:
							cc, ok = checkHTTPConnect(addr, 2500*time.Millisecond, defaultCC)
						}
						if ok && checkMCTunnel(proto, addr, 3000*time.Millisecond) {
							totalFound.Add(1)
							px := proto + "://" + addr
							poolMu.Lock()
							pool[px] = result{
								Proxy:     px,
								Addr:      addr,
								Type:      proto,
								Country:   cc,
								LatencyMs: time.Since(t0).Milliseconds(),
								UpdatedAt: time.Now().Unix(),
							}
							poolMu.Unlock()
						}
					}
				}()
			}
			wg.Wait()
			batch = nil
			if totalFound.Load() > 0 {
				savePool()
			}
			debug.FreeOSMemory()
		}

		cutoff := time.Now().Add(-45 * time.Minute).Unix()
		poolMu.Lock()
		for k, v := range pool {
			if v.Type == proto && v.UpdatedAt < cutoff {
				delete(pool, k)
			}
		}
		poolLen := len(pool)
		poolMu.Unlock()
		savePool()

		log.Printf("[harvest %s] sources=%d checked=%d found=%d total_pool=%d", proto, len(urls), totalChecked.Load(), totalFound.Load(), poolLen)
		seen = nil
		debug.FreeOSMemory()
		time.Sleep(4 * time.Minute)
	}
}

func handleProxy(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := clampInt(q.Get("limit"), 1, 500, 20)
	format := strings.ToLower(q.Get("format"))
	if format == "" {
		format = "txt"
	}
	rawType := strings.ToLower(q.Get("type"))
	if rawType == "" || rawType == "mc" {
		rawType = "all"
	}

	started := time.Now()
	poolMu.RLock()
	working := make([]result, 0, len(pool))
	for _, p := range pool {
		if rawType == "all" || p.Type == rawType {
			working = append(working, p)
		}
	}
	poolMu.RUnlock()

	// Prefer RU/BY/KZ first, then fastest latency
	sort.Slice(working, func(i, j int) bool {
		pi := countryRank(working[i].Country)
		pj := countryRank(working[j].Country)
		if pi != pj {
			return pi < pj
		}
		return working[i].LatencyMs < working[j].LatencyMs
	})
	poolSize := len(working)
	if len(working) > limit {
		working = working[:limit]
	}

	elapsed := time.Since(started).Milliseconds()

	if format == "json" {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"found":      len(working),
			"requested":  limit,
			"pool_size":  poolSize,
			"elapsed_ms": elapsed,
			"country":    defaultCC,
			"proxies":    working,
		})
		return
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Proxy-Found", strconv.Itoa(len(working)))
	w.Header().Set("X-Proxy-Pool", strconv.Itoa(poolSize))
	w.Header().Set("X-Proxy-Elapsed-Ms", strconv.FormatInt(elapsed, 10))
	lines := make([]string, 0, len(working))
	for _, p := range working {
		lines = append(lines, p.Proxy)
	}
	_, _ = w.Write([]byte(strings.Join(lines, "\n")))
}

func countryRank(cc string) int {
	switch cc {
	case "RU":
		return 0
	case "BY", "KZ":
		return 1
	default:
		return 2
	}
}

func main() {
	debug.SetGCPercent(50)
	debug.SetMemoryLimit(24 << 20)

	loadPool()

	// 3 parallel streaming harvesters: socks5 + socks4 + http(CONNECT) = 133 sources
	go harvestProto("socks5", socks5Sources, 80)
	go harvestProto("socks4", socks4Sources, 80)
	go harvestProto("http", httpSources, 60)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8089"
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/test", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		if r.URL.Query().Get("cc") == "1" {
			cc := strings.ToUpper(r.Header.Get("CF-IPCountry"))
			if cc == "" {
				cc = "XX"
			}
			_, _ = w.Write([]byte(expectedBody + ":" + cc))
			return
		}
		_, _ = w.Write([]byte(expectedBody))
	})
	mux.HandleFunc("/proxy", handleProxy)

	log.Printf("listening on :%s (sources: socks5=%d socks4=%d http=%d)", port, len(socks5Sources), len(socks4Sources), len(httpSources))
	log.Fatal(http.ListenAndServe(":"+port, mux))
}
