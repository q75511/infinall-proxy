// infinall-proxy ?infinall.ai (Go ? Docker ?
//
// :
// GET / (embedded SPA)
//   OpenAI    GET  /v1/models
//             POST /v1/chat/completions
// POST /v1/video/generations
//             GET  /v1/video/{id}  /v1/videos
// /api/overview|accounts|keys|videos|logs|settings (Bearer admin)
package main

import (
	"bytes"
	"context"
	crypto_rand "crypto/rand"
	"embed"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/textproto"
	"mime/multipart"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"
)

// config

var (
	port           = envStr("PORT", "8890")
	dataDir        = envStr("DATA_DIR", "/data")
	adminPassword  = envStr("ADMIN_PASSWORD", "")
	upstreamBase   = "https://api.infinall.ai/api/v1"
	upstreamClient = &http.Client{Timeout: 120 * time.Second}
)

func envStr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

// log

type LogEntry struct {
	TS    string                 `json:"ts"`
	Level string                 `json:"level"`
	Msg   string                 `json:"msg"`
	Extra map[string]interface{} `json:"extra,omitempty"`
}

var (
	logMu    sync.Mutex
	logLines []LogEntry
	logFile  *os.File
)

const logMaxBytes = int64(32 << 20) // rotate server.log at 32 MiB

var (
	logFileBytes int64
	logRotateMu  sync.Mutex
)

func rotateLogIfNeeded(need int64) {
	logRotateMu.Lock()
	defer logRotateMu.Unlock()
	if logFile == nil {
		return
	}
	if logFileBytes+need <= logMaxBytes {
		logFileBytes += need
		return
	}
	logFile.Close()
	base := filepath.Join(dataDir, "server.log")
	os.Rename(base, base+".1")
	f, err := os.OpenFile(base, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err == nil {
		logFile = f
		logFileBytes = 0
	} else {
		logFile = nil
	}
}

func doLog(level, msg string, extra map[string]interface{}) {
	e := LogEntry{TS: time.Now().UTC().Format(time.RFC3339), Level: level, Msg: msg, Extra: extra}
	s, _ := json.Marshal(e)
	log.Println(string(s))
	line := string(s) + "\n"
	logMu.Lock()
	logLines = append(logLines, e)
	if len(logLines) > 1000 {
		logLines = logLines[len(logLines)-1000:]
	}
	if logFile != nil {
		rotateLogIfNeeded(int64(len(line)))
		if logFile != nil {
			logFile.WriteString(line)
		}
	}
	logMu.Unlock()
}

// store

type Account struct {
	ID              string                 `json:"id"`
	Email           string                 `json:"email"`
	UserID          string                 `json:"userId"`
	WorkspaceID     string                 `json:"workspaceId,omitempty"` // X-Workspace-Id header
	Plan            string                 `json:"plan"`
	Name            string                 `json:"name"`
	Cookies         string                 `json:"cookies"`
	RefreshToken    string                 `json:"refreshToken"`
	AccessToken     string                 `json:"accessToken"`
	TokenExp        int64                  `json:"tokenExp"`
	Status          string                 `json:"status"` // idle | busy | expired | error:xxx
	AddedAt         int64                  `json:"addedAt"`
	LastRefresh     int64                  `json:"lastRefresh"`
	RefreshFailCnt  int                    `json:"refreshFailCount"`
	Credits         map[string]interface{} `json:"credits"`
	AuthMode        string                 `json:"authMode"`
	// weighted scheduling
	LastAssignedAt int64  `json:"lastAssignedAt"`
	AssignCount    int64  `json:"assignCount"`
	LastCallID     string `json:"lastCallId,omitempty"`
	LastCallAt     int64  `json:"lastCallAt,omitempty"`
}

// CallLog: 14-field per-call record
type CallLog struct {
	CallID       string `json:"callId"`
	StartedAt    int64  `json:"startedAt"`
	UpdatedAt    int64  `json:"updatedAt"`
	RecordedAt   int64  `json:"recordedAt"`
	DurationMs   int64  `json:"durationMs"`
	Phase        string `json:"phase"`
	Model        string `json:"model"`
	Status       string `json:"status"`
	Summary      string `json:"summary"`
	AccountID    string `json:"accountId"`
	AccountEmail string `json:"accountEmail"`
	APIKeyID     string `json:"apiKeyId"`
	APIKeyName   string `json:"apiKeyName"`
	Endpoint     string `json:"endpoint"`
	Request      string `json:"request"`
}

var callLogsMu sync.Mutex
var callLogs []*CallLog

type APIKey struct {
	ID        string `json:"id"`
	Key       string `json:"key"`
	Name      string `json:"name"`
	CreatedAt int64  `json:"createdAt"`
	Disabled  bool   `json:"disabled"`
	Calls     int64  `json:"calls"`
}

type VideoJob struct {
	ID            string                 `json:"id"`
	ProjectID     string                 `json:"projectId"`
	PlanID        string                 `json:"planId"`
	RenderID      string                 `json:"renderId,omitempty"`
	Prompt        string                 `json:"prompt"`
	Model         string                 `json:"model"`
	ModelUpstream string                 `json:"modelUpstream"`
	Params        map[string]interface{} `json:"params"`
	Inputs        []InputMeta            `json:"inputs,omitempty"`
	Status        string                 `json:"status"`
	CreatedAt     int64                  `json:"createdAt"`
	UpdatedAt     int64                  `json:"updatedAt"`
	AccountID     string                 `json:"accountId"`
	CreditsHeld   interface{}            `json:"creditsHeld,omitempty"`
	Charged       interface{}            `json:"chargedCredits,omitempty"`
	Progress      int                    `json:"progress"`
	Error         string                 `json:"error,omitempty"`
	URL           string                 `json:"url,omitempty"`
	LocalPath     string                 `json:"localPath,omitempty"`
	FileSize      int64                  `json:"fileSize,omitempty"`
}

// InputMeta records what was sent upstream, so a job can be explained later
// without keeping the uploaded bytes around.
type InputMeta struct {
	Role     string `json:"role"`
	Name     string `json:"name"`
	MimeType string `json:"mimeType"`
	Bytes    int    `json:"bytes"`
	Source   string `json:"source"` // "upload" or "url"
}

type Settings struct {
	DefaultModel string `json:"defaultModel"`
	RoundRobin   bool   `json:"roundRobin"`
	VideoRetentionDays int `json:"videoRetentionDays"`
	InspectEnabled     bool `json:"inspectEnabled"`
	InspectIntervalMin int `json:"inspectIntervalMin"`
	// request queue: wait for a slot instead of rejecting when saturated
	QueueEnabled      bool `json:"queueEnabled"`
	QueueTimeoutSec   int  `json:"queueTimeoutSec"`
	MaxInflightRenders int `json:"maxInflightRenders"` // cap on concurrent upstream renders
}

type Stats struct {
	Requests int64 `json:"requests"`
	Errors   int64 `json:"errors"`
}

type Store struct {
	mu       sync.Mutex
	Accounts []*Account `json:"accounts"`
	Keys     []*APIKey  `json:"keys"`
	Videos   []*VideoJob `json:"videos"`
	Settings Settings   `json:"settings"`
	Stats    Stats      `json:"stats"`
	RRIndex  int        `json:"-"`
	file     string     `json:"-"`
}

var store = &Store{Settings: Settings{DefaultModel: "minimax-h3-max-turbo", RoundRobin: true}}

func (s *Store) load() {
	s.file = filepath.Join(dataDir, "db.json")
	os.MkdirAll(dataDir, 0755)
	b, err := os.ReadFile(s.file)
	if err == nil {
		json.Unmarshal(b, s)
	}
	if s.Settings.DefaultModel == "" {
		s.Settings = Settings{DefaultModel: "minimax-h3-max-turbo", RoundRobin: true, VideoRetentionDays: 7, InspectEnabled: true, InspectIntervalMin: 30}
	}
	// Migration: a plain bool cannot distinguish "key absent in an older db"
	// from "user explicitly disabled". Probe the raw JSON for key presence and
	// default new switches to on only when they never existed before.
	if err == nil {
		var probe struct {
			Settings map[string]json.RawMessage `json:"settings"`
		}
		if json.Unmarshal(b, &probe) == nil {
			if _, present := probe.Settings["queueEnabled"]; !present {
				s.Settings.QueueEnabled = true // new install / pre-queue db: wait instead of rejecting
			}
		}
	} else {
		s.Settings.QueueEnabled = true
	}
	if s.Settings.QueueTimeoutSec <= 0 {
		s.Settings.QueueTimeoutSec = queueWaitMax
	}
	// MaxInflightRenders defaults to 0 = uncapped: the upstream render queue is
	// effectively unbounded and shared with other users, so holding renders
	// back locally only delays output. The cap stays available as an optional
	// fuse for operators who want to throttle deliberately.
	if s.Settings.MaxInflightRenders < 0 {
		s.Settings.MaxInflightRenders = 0
	}
	doLog("info", "store loaded", map[string]interface{}{"accounts": len(s.Accounts), "keys": len(s.Keys), "videos": len(s.Videos),
		"queue": s.Settings.QueueEnabled, "maxInflight": s.Settings.MaxInflightRenders})
}

func (s *Store) save() {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, _ := json.MarshalIndent(s, "", " ")
	tmp := s.file + ".tmp"
	os.WriteFile(tmp, b, 0644)
	os.Rename(tmp, s.file)
}

// util

func newID(prefix string) string {
	b := make([]byte, 10)
	crypto_rand.Read(b)
	return prefix + "_" + hex.EncodeToString(b)
}

// randIntn is crypto/rand based; math/rand is not imported.
func randIntn(n int) int {
	if n <= 0 {
		return 0
	}
	b := make([]byte, 4)
	crypto_rand.Read(b)
	return int(binary.BigEndian.Uint32(b)) % n
}

func safeJSON(b []byte) map[string]interface{} {
	var m map[string]interface{}
	json.Unmarshal(b, &m)
	return m
}

func jwtPayload(token string) map[string]interface{} {
	parts := strings.Split(token, ".")
	if len(parts) < 2 {
		return nil
	}
	pad := len(parts[1]) % 4
	if pad > 0 {
		parts[1] += strings.Repeat("=", 4-pad)
	}
	b, err := base64.URLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil
	}
	return safeJSON(b)
}

var rtExtractor = regexp.MustCompile(`refresh_token\s*=\s*([A-Za-z0-9._\-+/=]+)`)

func extractRefreshToken(raw string) string {
	s := strings.Trim(strings.TrimSpace(raw), `"'`)
	if m := rtExtractor.FindStringSubmatch(s); m != nil {
		return m[1]
	}
	jwtLike := regexp.MustCompile(`^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$`)
	if jwtLike.MatchString(s) {
		return s
	}
	longTok := regexp.MustCompile(`^[A-Za-z0-9._\-+/=]{16,}$`)
	if longTok.MatchString(s) {
		return s
	}
	return ""
}

// ?

// upstream HTTP

type UpResp struct {
	Status int
	Header http.Header
	Body   []byte
}

// SetCookies from response set-cookie ?header?
func (r *UpResp) SetCookies() []string {
	return r.Header.Values("Set-Cookie")
}

func mergeCookies(old string, resp *UpResp) string {
	jar := map[string]string{}
	eat := func(s string) {
		for _, part := range strings.Split(s, ";") {
			part = strings.TrimSpace(part)
			if i := strings.Index(part, "="); i > 0 {
				jar[part[:i]] = part[i+1:]
			}
		}
	}
	eat(old)
	for _, sc := range resp.SetCookies() {
		eat(strings.Split(sc, ";")[0])
	}
	var pairs []string
	for k, v := range jar {
		pairs = append(pairs, k+"="+v)
	}
	return strings.Join(pairs, "; ")
}

func pickCookie(cookies, name string) string {
	re := regexp.MustCompile(`(?:^|;\s*)` + name + `=([^;]+)`)
	m := re.FindStringSubmatch(cookies)
	if m != nil {
		return m[1]
	}
	return ""
}

func upstream(method, urlPath string, body []byte, cookies string, hdr map[string]string) (*UpResp, error) {
	req, err := http.NewRequest(method, upstreamBase+urlPath, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	// Full browser-fingerprint header set. The upstream is a NestJS app behind
	// AWS WAF; missing Sec-Fetch / Accept-Language headers is exactly the kind
	// of signal that gets an account flagged, so we look like the SPA.
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/141.0.0.0 Safari/537.36")
	req.Header.Set("Origin", "https://app.infinall.ai")
	req.Header.Set("Referer", "https://app.infinall.ai/")
	req.Header.Set("Accept", "application/json, text/plain, */*")
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")
	req.Header.Set("Sec-Ch-Ua", `"Chromium";v="141", "Google Chrome";v="141", "Not?A_Brand";v="24"`)
	req.Header.Set("Sec-Ch-Ua-Mobile", "?0")
	req.Header.Set("Sec-Ch-Ua-Platform", `"Windows"`)
	req.Header.Set("Sec-Fetch-Dest", "empty")
	req.Header.Set("Sec-Fetch-Mode", "cors")
	req.Header.Set("Sec-Fetch-Site", "same-site")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if cookies != "" {
		req.Header.Set("Cookie", cookies)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := upstreamClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	return &UpResp{Status: resp.StatusCode, Header: resp.Header, Body: b}, nil
}

// request + ? panic
// sseClient: short-timeout client for event streams (hangs otherwise)
var sseClient = &http.Client{Timeout: 8 * time.Second}

func upstreamRetry(method, urlPath string, body []byte, cookies string, hdr map[string]string) *UpResp {
	for attempt := 1; attempt <= 3; attempt++ {
		r, err := upstream(method, urlPath, body, cookies, hdr)
		if err == nil {
			return r
		}
		doLog("warn", "upstream fail, retry "+fmt.Sprint(attempt), map[string]interface{}{"err": err.Error(), "path": urlPath})
		time.Sleep(time.Duration(attempt*2) * time.Second)
	}
	return &UpResp{Status: 0, Body: []byte(`{"success":false,"message":"upstream unreachable"}`)}
}

// account/pool

func accountRefresh(acc *Account) error {
	for attempt := 1; attempt <= 3; attempt++ {
		r := upstreamRetry("POST", "/auth/refresh", nil, acc.Cookies, nil)
		if r.Status == 0 {
			continue
		}
		if r.Status == 401 {
			// The refresh token itself is dead (revoked / account banned).
			// No point retrying — mark expired immediately so the inspect
			// loop can remove the account from the pool.
			acc.RefreshFailCnt = 3
			acc.LastRefresh = time.Now().UnixMilli()
			acc.Status = "expired"
			store.save()
			return fmt.Errorf("refresh 401: refresh token revoked")
		}
		if r.Status != 200 {
			acc.RefreshFailCnt++
			acc.LastRefresh = time.Now().UnixMilli()
			if acc.RefreshFailCnt >= 3 {
				acc.Status = "expired"
			}
			store.save()
			return fmt.Errorf("refresh %d: %s", r.Status, truncate(string(r.Body), 120))
		}
		j := safeJSON(r.Body)
		if j["success"] != true {
			return fmt.Errorf("refresh failed: %s", truncate(string(r.Body), 120))
		}
		acc.Cookies = mergeCookies(acc.Cookies, r)
		if data, ok := j["data"].(map[string]interface{}); ok {
			if rt, ok := data["refreshToken"].(string); ok && rt != "" {
				acc.RefreshToken = rt
			}
			if at, ok := data["accessToken"].(string); ok {
				acc.AccessToken = at
				if pl := jwtPayload(at); pl != nil {
					if exp, ok := pl["exp"].(float64); ok {
						acc.TokenExp = int64(exp) * 1000
					}
					if pl2, ok := pl["plan"].(string); ok {
						acc.Plan = pl2
					}
					if em, ok := pl["email"].(string); ok {
						acc.Email = em
					}
				}
			}
		}
		// busy idlexpired ?idle
		if acc.Status != "busy" {
			acc.Status = "idle"
		}
		acc.RefreshFailCnt = 0
		acc.LastRefresh = time.Now().UnixMilli()
		store.save()
		return nil
	}
	acc.RefreshFailCnt++
	store.save()
	return fmt.Errorf("upstream unreachable after 3 attempts")
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// claimIdleAccount atomically picks the account that has been idle longest and
// marks it busy under a single lock hold. Returning nil means nothing was idle
// at that instant; callers that cannot wait should reject, callers that can
// should go through acquireAccount.
func claimIdleAccount() *Account {
	store.mu.Lock()
	defer store.mu.Unlock()
	now := time.Now().UnixMilli()
	var best *Account
	bestScore := -1.0
	for _, a := range store.Accounts {
		if a.Status != "active" && a.Status != "idle" {
			continue
		}
		score := 0.0
		if a.LastAssignedAt == 0 {
			score = 1e9 // never used: always first in line
		} else {
			score = float64(now-a.LastAssignedAt) / 1000.0
		}
		if score > bestScore {
			bestScore = score
			best = a
		}
	}
	if best == nil {
		return nil
	}
	best.Status = "busy"
	best.LastAssignedAt = now
	best.AssignCount++
	return best
}

func accountGetActive() *Account {
	// claimUsableAccount (queue.go) guarantees a fresh token: expired tokens
	// are refreshed on pick and refresh failures move to the next candidate.
	acc := claimUsableAccount()
	if acc == nil {
		// pool looks empty: one refresh pass may bring accounts back
		store.mu.Lock()
		all := append([]*Account{}, store.Accounts...)
		store.mu.Unlock()
		for _, a := range all {
			accountRefresh(a)
		}
		acc = claimUsableAccount()
		if acc == nil {
			return nil
		}
	}
	return acc
}



// authHeadersWith merges extra headers into authHeaders(acc).
// authHeaders builds the header map every account-scoped upstream call needs:
// bearer token plus the multi-tenant workspace header the real browser sends.
func authHeaders(acc *Account) map[string]string {
	h := map[string]string{"Authorization": "Bearer " + acc.AccessToken}
	if acc.WorkspaceID != "" {
		h["X-Workspace-Id"] = acc.WorkspaceID
	}
	return h
}

// authHeadersWith merges extra headers into authHeaders(acc).
func authHeadersWith(acc *Account, extra map[string]string) map[string]string {
	h := authHeaders(acc)
	for k, v := range extra {
		h[k] = v
	}
	return h
}

// accountPeek returns the account without marking it busy (read-only use).
func accountPeek(id string) *Account {
	store.mu.Lock()
	var acc *Account
	for _, a := range store.Accounts {
		if a.ID == id {
			acc = a
		}
	}
	store.mu.Unlock()
	if acc == nil {
		return nil
	}
	if acc.AccessToken == "" || acc.TokenExp-time.Now().UnixMilli() < 120000 {
		accountRefresh(acc)
	}
	return acc
}

func accountGetActiveByID(id string) *Account {
	store.mu.Lock()
	var acc *Account
	for _, a := range store.Accounts {
		if a.ID == id && (a.Status == "active" || a.Status == "idle" || a.Status == "busy") {
			acc = a
		}
	}
	store.mu.Unlock()
	if acc == nil {
		return nil
	}
	now := time.Now().UnixMilli()
	store.mu.Lock()
	acc.Status = "busy"
	acc.LastAssignedAt = now
	acc.AssignCount++
	store.mu.Unlock()
	store.save()
	if acc.AccessToken == "" || acc.TokenExp-time.Now().UnixMilli() < 120000 {
		if err := accountRefresh(acc); err != nil {
			acc.Status = "idle"
			store.save()
			return nil
		}
	}
	return acc
}

// accountRelease: call
func accountRelease(acc *Account) {
	if acc == nil {
		return
	}
	store.mu.Lock()
	if acc.Status == "busy" {
		acc.Status = "idle"
	}
	store.mu.Unlock()
	store.save()
	queue.signal() // wake queued requests: a slot just opened
}

func addAccountFromRT(rtRaw, name string) map[string]interface{} {
	rt := extractRefreshToken(rtRaw)
	if rt == "" {
		return map[string]interface{}{"ok": false, "error": "鏃犳硶璇嗗埆 refresh_token 鏍煎紡"}
	}
	acc := &Account{
		ID: newID("acc"), Email: "pending", Plan: "free", Name: name,
		Cookies: "refresh_token=" + rt, RefreshToken: rt,
		Status: "idle", AddedAt: time.Now().UnixMilli(), AuthMode: "rt",
	}
	if err := accountRefresh(acc); err != nil {
		return map[string]interface{}{"ok": false, "error": err.Error()}
	}
	// ?/users/me — also captures the workspace id so upstream calls can send
	// X-Workspace-Id like the real browser does (multi-tenant routing header).
	if r := upstreamRetry("GET", "/users/me", nil, acc.Cookies, authHeaders(acc)); r.Status == 200 {
		if j := safeJSON(r.Body); j["success"] == true {
			if data, ok := j["data"].(map[string]interface{}); ok {
				if v, ok := data["email"].(string); ok {
					acc.Email = v
				}
				if v, ok := data["id"].(string); ok {
					acc.UserID = v
				}
				if v, ok := data["displayName"].(string); ok {
					acc.Name = v
				}
				if v, ok := data["plan"].(string); ok {
					acc.Plan = v
				}
				if ws, ok := data["workspace"].(map[string]interface{}); ok {
					if v, ok := ws["id"].(string); ok {
						acc.WorkspaceID = v
					}
				}
				if v, ok := data["workspaceId"].(string); ok && acc.WorkspaceID == "" {
					acc.WorkspaceID = v
				}
			}
		}
	}
	acc.Credits = fetchBalance(acc)
	store.mu.Lock()
	store.Accounts = append(store.Accounts, acc)
	store.mu.Unlock()
	store.save()
	doLog("info", "account added (RT)", map[string]interface{}{"id": acc.ID, "email": acc.Email})
	return map[string]interface{}{"ok": true, "accountId": acc.ID, "email": acc.Email, "status": acc.Status, "credits": acc.Credits}
}

func fetchBalance(acc *Account) map[string]interface{} {
	r := upstreamRetry("GET", "/credits/balance", nil, acc.Cookies, authHeaders(acc))
	if r.Status == 200 {
		if j := safeJSON(r.Body); j["success"] == true {
			if d, ok := j["data"].(map[string]interface{}); ok {
				return d
			}
		}
	}
	return nil
}

// model?

type VModel struct {
	ID       string `json:"id"`
	Upstream string `json:"upstream"`
	Name     string `json:"name"`
	Free     bool   `json:"free"`
	MaxSec   int    `json:"maxSec"`
}

var videoModels = []VModel{
	{"minimax-h3-max-turbo", "fal-minimax-h3-max-turbo", "MiniMax H3 Max Turbo", true, 180},
	{"minimax-h3-max", "fal-minimax-h3-max", "MiniMax H3 Max", true, 180},
	{"ltx-2.5-pro", "fal-ltx-2-5-pro", "LTX 2.5 Pro", true, 180},
	{"kling-v3-pro", "fal-kling-v3-pro", "Kling V3 Pro", true, 180},
	{"happyhorse-1.1", "fal-happyhorse-1.1", "HappyHorse 1.1", false, 180},
	{"pixverse-v6", "fal-pixverse-v6", "PixVerse V6", false, 180},
	{"ltx-2.3", "fal-ltx-2.3", "LTX-2.3", false, 180},
	{"p-video-2", "fal-p-video-2", "P-Video 2", false, 180},
	{"heygen-video-1.0", "fal-heygen-video-1.0", "HeyGen Video 1.0", false, 180},
	{"vidu-q3", "fal-vidu-q3", "Vidu Q3", false, 180},
	{"happyhorse-1.0", "fal-happyhorse-1.0", "HappyHorse 1.0", false, 180},
	{"kling-4.0", "fal-kling-4.0", "Kling 4.0", false, 180},
	{"kling-3.0-pro", "fal-kling-3-0-pro", "Kling 3.0 Pro", false, 180},
	{"kling-3.0-omni-pro", "fal-kling-3-0-omni-pro", "Kling 3.0 Omni Pro", false, 180},
	{"kling-3.0-turbo", "fal-kling-3-0-turbo", "Kling 3.0 Turbo", false, 180},
	{"kling-3.0-4k", "fal-kling-3-0-4k", "Kling 3.0 4K", false, 180},
	{"minimax-h3", "fal-minimax-h3", "MiniMax H3", false, 180},
	{"seedance-2.5", "fal-seedance-2.5", "Seedance 2.5", false, 180},
	{"seedance-2.0", "fal-seedance-2.0", "Seedance 2.0", false, 180},
	{"seedance-2.0-fast", "fal-seedance-2.0-fast", "Seedance 2.0 Fast", false, 180},
	{"seedance-2.0-mini", "fal-seedance-2.0-mini", "Seedance 2.0 Mini", false, 180},
	{"veo-3.1-fast", "fal-veo-3.1-fast", "Veo 3.1 Fast", false, 180},
	{"veo-3.1-lite", "fal-veo-3.1-lite", "Veo 3.1 Lite", false, 180},
	{"wan-3.0", "fal-wan-3.0", "Wan 3.0", false, 180},
	{"wan-3.0-prime", "fal-wan-3.0-prime", "Wan 3.0 Prime", false, 180},
	{"wan-2.7", "fal-wan-2.7", "Wan 2.7", false, 180},
	{"grok-imagine-video-1.5", "fal-grok-imagine-video-1.5", "Grok Imagine Video 1.5", false, 180},
	{"grok-imagine-video-1.5-lite", "fal-grok-imagine-video-1.5-lite", "Grok Imagine Video 1.5 Lite", false, 180},
	{"flux-3-video", "fal-flux-3-video", "FLUX 3 Video", false, 180},
}

type CModel struct {
	ID       string `json:"id"`
	Upstream string `json:"upstream"`
	Name     string `json:"name"`
	Provider string `json:"provider"`
}

var chatModels = []CModel{
	{"claude-opus-5.5", "claude-opus-5-5", "Claude Opus 5.5", "Anthropic"},
	{"claude-sonnet-5.5", "claude-sonnet-5-5", "Claude Sonnet 5.5", "Anthropic"},
	{"claude-fable-5.2", "claude-fable-5-2", "Claude Fable 5.2", "Anthropic"},
	{"gpt-6.2-astra", "gpt-6.2-astra", "GPT-6.2 Astra", "OpenAI"},
	{"gpt-6.2-sol", "gpt-6.2-sol", "GPT-6.2 Sol", "OpenAI"},
	{"glm-5.3", "FW-GLM-5.3", "GLM 5.3", "Zhipu"},
	{"kimi-k3.1-pro", "Kimi-K3.1-Pro", "Kimi K3.1 Pro", "Moonshot"},
}

func findVideoModel(idOrUpstream string) *VModel {
	for i := range videoModels {
		if videoModels[i].ID == idOrUpstream || videoModels[i].Upstream == idOrUpstream {
			return &videoModels[i]
		}
	}
	return nil
}

// comment

var exportQualities = map[string]bool{"720p": true, "1080p": true, "2k": true, "4k": true}

func videoCreate(params map[string]interface{}, callLog *CallLog) (int, map[string]interface{}) {
	t0 := time.Now()
	// 14 log?
	callLog.CallID = newID("call")

	callLog.StartedAt = t0.UnixMilli()
	callLog.UpdatedAt = callLog.StartedAt
	callLog.RecordedAt = callLog.StartedAt
	callLog.Phase = "account-pick"
	callLog.Status = "running"
	callLog.Model, _ = params["model"].(string)
	if callLog.Model == "" {
		store.mu.Lock()
		callLog.Model = store.Settings.DefaultModel
		store.mu.Unlock()
	}
	callLog.Endpoint = "/v1/video/generations"
	callLog.Summary = "瑙嗛鐢熸垚璇锋眰"
	if rb, err := json.Marshal(params); err == nil {
		callLog.Request = truncate(string(rb), 500)
	}
	addCallLog(callLog)
	updLog := func(phase, summary string) {
		callLog.Phase = phase
		if summary != "" {
			callLog.Summary = summary
		}
		callLog.UpdatedAt = time.Now().UnixMilli()
		callLog.DurationMs = time.Since(t0).Milliseconds()
		callLog.RecordedAt = time.Now().UnixMilli()
	}

	// Wait for an account AND a render slot. The upstream render queue does
	// not consume bursts, so the gateway caps in-flight renders and queues
	// everything past that cap instead of pushing it upstream. videoCreate
	// runs in its own goroutine per request, so a detached context is fine —
	// the wait budget itself bounds how long we hold the HTTP response.
	acc, queuedAhead := acquireAccount(context.Background(), true)
	if acc == nil {
		updLog("account-pick", "澶辫触锛氬彿姹犳棤鍙鐢ㄨ处鍙/鎺掗槦瓒呮椂")
		finishLog(callLog, "failed")
		return 503, map[string]interface{}{"error": map[string]interface{}{"message": "no available account in pool (or render queue full)", "type": "no_account", "queuedAhead": queuedAhead}}
	}
	if queuedAhead > 0 {
		updLog("account-pick", fmt.Sprintf("served after queue (ahead=%d)", queuedAhead))
	}
	callLog.AccountID = acc.ID
	callLog.AccountEmail = acc.Email
	updLog("account-pick", "account " + acc.Email + " (busy)")
	prompt, _ := params["prompt"].(string)
	if prompt == "" {
		prompt, _ = params["input"].(string) // OpenAI Sora SDK field
	}
	if prompt == "" {
		prompt, _ = params["description"].(string)
	}
	if prompt == "" {
		accountRelease(acc)
		updLog("validate", "澶辫触锛歱rompt 缂哄け")
		finishLog(callLog, "failed")
		return 400, map[string]interface{}{"error": map[string]interface{}{"message": "prompt is required"}}
	}
	modelID, _ := params["model"].(string)
	if modelID == "" {
		store.mu.Lock()
		modelID = store.Settings.DefaultModel
		store.mu.Unlock()
	}
	model := findVideoModel(modelID)
	if model == nil {
		ids := []string{}
		for _, m := range videoModels {
			ids = append(ids, m.ID)
		}
		accountRelease(acc)
		updLog("validate", "澶辫触锛氭湭鐭ユā鍨?"+modelID)
		finishLog(callLog, "failed")
		return 400, map[string]interface{}{"error": map[string]interface{}{"message": "鏈煡妯″瀷: " + modelID, "available": ids}}
	}
	durationSec := 15
	if v, ok := params["durationSec"].(float64); ok && v >= 1 {
		durationSec = int(v)
	} else if v, ok := params["seconds"].(float64); ok && v >= 1 {
		durationSec = int(v)
	}
	if durationSec > model.MaxSec {
		durationSec = model.MaxSec
	}
	quality, _ := params["quality"].(string)
	if !exportQualities[quality] {
		quality = "1080p"
	}
	ratio, _ := params["ratio"].(string)
	if ratio == "" {
		ratio, _ = params["aspectRatio"].(string)
	}
	if ratio == "" {
		ratio = "16:9"
	}
	fps := 30
	if v, ok := params["fps"].(float64); ok {
		fps = int(v)
	}
	variantCount := 1
	if v, ok := params["variantCount"].(float64); ok && v >= 1 {
		variantCount = int(v)
	} else if v, ok := params["n"].(float64); ok && v >= 1 {
		variantCount = int(v)
	}
	if variantCount > 4 {
		variantCount = 4
	}
	planningEnabled := false
	if v, ok := params["planningEnabled"].(bool); ok {
		planningEnabled = v
	}

	// Resolve uploaded files and image URLs into one validated input list.
	// This is what makes image-conditioned generation work: the upstream wants
	// real file parts with positional roles, not a URL field.
	inputFiles, ferr := resolveInputFiles(params)
	if ferr != nil {
		accountRelease(acc)
		updLog("input", "澶辫触: "+truncate(ferr.Error(), 120))
		finishLog(callLog, "failed")
		return 400, map[string]interface{}{"error": map[string]interface{}{
			"message": ferr.Error(), "type": "invalid_request_error"}}
	}

	var createResp *UpResp
	hdr := authHeaders(acc)
	requestObj := map[string]interface{}{
		"prompt":          prompt,
		"quality":         quality,
		"variantCount":    variantCount,
		"durationSec":     durationSec,
		"ratio":           ratio,
		"fps":             fps,
		"model":           model.Upstream,
		"planningEnabled": planningEnabled,
	}
	if len(inputFiles) > 0 {
		requestObj["consentAccepted"] = true
		body, ctype := buildFromInputsBody(requestObj, inputFiles)
		createResp = upstreamRetry("POST", "/video/video-projects/from-inputs", body, acc.Cookies, authHeadersWith(acc, map[string]string{"Content-Type": ctype}))
	} else {
		rj, _ := json.Marshal(requestObj)
		createResp = upstreamRetry("POST", "/video/video-projects", rj, acc.Cookies, hdr)
	}
	if createResp.Status == 0 || createResp.Status >= 400 {
		accountRelease(acc)
		updLog("create-project", "澶辫触: "+fmt.Sprint(createResp.Status)+" "+truncate(string(createResp.Body), 120))
		finishLog(callLog, "failed")
		return apiErr(createResp)
	}
	cj := safeJSON(createResp.Body)
	if cj["success"] != true {
		accountRelease(acc)
		updLog("create-project", "澶辫触: "+truncate(string(createResp.Body), 120))
		finishLog(callLog, "failed")
		return 502, map[string]interface{}{"error": map[string]interface{}{"message": "create failed: " + truncate(string(createResp.Body), 200)}}
	}
	data, _ := cj["data"].(map[string]interface{})
	// ?DTO {data:{project:{id,...}}} {data:{id}}
	projectID := ""
	if proj, ok := data["project"].(map[string]interface{}); ok {
		projectID, _ = proj["id"].(string)
	} else if v, ok := data["id"].(string); ok {
		projectID = v
	}

	// upstream creates plans asynchronously; poll until they appear
	planID := ""
	var creditsHeld interface{}
	for attempt := 0; attempt < 10; attempt++ {
		detailResp := upstreamRetry("GET", "/video/video-projects/"+projectID, nil, acc.Cookies, hdr)
		detail := safeJSON(detailResp.Body)
		if dd, ok := detail["data"].(map[string]interface{}); ok {
			if plans, ok := dd["plans"].([]interface{}); ok && len(plans) > 0 {
				if pe, ok := plans[0].(map[string]interface{}); ok {
					planID, _ = pe["id"].(string)
				}
			}
		}
		if planID != "" {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if planID == "" {
		// studio
		studioResp := upstreamRetry("GET", "/video/video-projects/studio/"+projectID, nil, acc.Cookies, hdr)
		studio := safeJSON(studioResp.Body)
		if sd, ok := studio["data"].([]interface{}); ok && len(sd) > 0 {
			if proj, ok := sd[0].(map[string]interface{}); ok {
				if plans, ok := proj["plans"].([]interface{}); ok && len(plans) > 0 {
					if pe, ok := plans[0].(map[string]interface{}); ok {
						planID, _ = pe["id"].(string)
					}
				}
			}
		}
	}
	if planID == "" {
		accountRelease(acc)
		updLog("get-plan", "澶辫触: no plan created")
		finishLog(callLog, "failed")
		return 502, map[string]interface{}{"error": map[string]interface{}{"message": "no plan created", "projectId": projectID}}
	}
	updLog("get-plan", "plan 灏辩华 "+planID)

	// 3. estimate ?quoteId
	estResp := upstreamRetry("GET", "/video/video-projects/"+projectID+"/plans/"+planID+"/estimate", nil, acc.Cookies, hdr)
	est := safeJSON(estResp.Body)
	quoteID := ""
	if ed, ok := est["data"].(map[string]interface{}); ok {
		if v, ok := ed["quoteId"].(string); ok {
			quoteID = v
		} else if v, ok := ed["id"].(string); ok {
			quoteID = v
		}
		if v, ok := ed["totalCredits"]; ok {
			creditsHeld = v
		} else if v, ok := ed["holdCredits"]; ok {
			creditsHeld = v
		}
	}
	if quoteID == "" {
		accountRelease(acc)
		updLog("estimate", "澶辫触: no quote")
		finishLog(callLog, "failed")
		return 502, map[string]interface{}{"error": map[string]interface{}{"message": "no quote", "projectId": projectID, "planId": planID}}
	}
	updLog("estimate", fmt.Sprintf("鎶ヤ环 %v credits", creditsHeld))

	// 4. approve
	aq, _ := json.Marshal(map[string]interface{}{"quoteId": quoteID})
	aprResp := upstreamRetry("POST", "/video/video-projects/"+projectID+"/plans/"+planID+"/approve", aq, acc.Cookies, hdr)
	if aprResp.Status >= 400 {
		accountRelease(acc)
		updLog("approve", "澶辫触: "+truncate(string(aprResp.Body), 120))
		finishLog(callLog, "failed")
		return 502, map[string]interface{}{"error": map[string]interface{}{"message": "approve failed: " + truncate(string(aprResp.Body), 200), "projectId": projectID, "planId": planID}}
	}
	updLog("approve", "approved, upstream rendering")

	rec := &VideoJob{
		ID: newID("vid"), ProjectID: projectID, PlanID: planID,
		Prompt: prompt, Model: model.ID, ModelUpstream: model.Upstream,
		Params:    map[string]interface{}{"durationSec": durationSec, "quality": quality, "ratio": ratio, "fps": fps, "variantCount": variantCount},
		Inputs:    inputMeta(inputFiles),
		Status:    "running", CreatedAt: time.Now().UnixMilli(), UpdatedAt: time.Now().UnixMilli(),
		AccountID: acc.ID, CreditsHeld: creditsHeld,
	}
	store.mu.Lock()
	store.Videos = append(store.Videos, rec)
	store.mu.Unlock()
	store.save()
	updLog("polling", "浠诲姟 "+rec.ID+" 杞涓紙璐﹀彿淇濇寔 busy 鑷虫覆鏌撳畬鎴愶級")
	// busy render done videoPoll ?release
	go func() {
		videoPoll(rec.ID)
		accountRelease(acc)
		queue.signal() // render slot freed: wake queued submitters
		// closing log
		callLog.Status = "success"
		callLog.Summary = "娓叉煋瀹屾垚 " + rec.ID
		callLog.UpdatedAt = time.Now().UnixMilli()
		callLog.DurationMs = time.Since(t0).Milliseconds()
		callLog.RecordedAt = time.Now().UnixMilli()
	}()
	finishLog(callLog, "success")
	return 200, map[string]interface{}{"id": rec.ID, "status": "running", "projectId": projectID, "model": model.ID, "estimated_credits": creditsHeld, "created_at": time.UnixMilli(rec.CreatedAt).UTC().Format(time.RFC3339)}
}

func addCallLog(l *CallLog) {
	callLogsMu.Lock()
	callLogs = append(callLogs, l)
	if len(callLogs) > 500 {
		callLogs = callLogs[len(callLogs)-500:]
	}
	callLogsMu.Unlock()
}

func finishLog(l *CallLog, status string) {
	l.Status = status
	l.UpdatedAt = time.Now().UnixMilli()
	l.RecordedAt = time.Now().UnixMilli()
}

func apiErr(r *UpResp) (int, map[string]interface{}) {
	j := safeJSON(r.Body)
	if j != nil {
		return r.Status, j
	}
	return r.Status, map[string]interface{}{"error": map[string]interface{}{"message": truncate(string(r.Body), 300)}}
}

func videoPoll(vidID string) {
	for i := 0; i < 240; i++ {
		time.Sleep(10 * time.Second)

		store.mu.Lock()
		var rec *VideoJob
		for _, v := range store.Videos {
			if v.ID == vidID {
				rec = v
				break
			}
		}
		if rec == nil {
			store.mu.Unlock()
			return
		}
		pid := rec.ProjectID
		acctID := rec.AccountID
		store.mu.Unlock()

		acc := accountPeek(acctID)
		if acc == nil {
			acc = accountGetActive()
		}
		if acc == nil {
			continue
		}
		r := upstreamRetry("GET", "/video/video-projects/"+pid+"/jobs", nil, acc.Cookies, authHeaders(acc))
		j := safeJSON(r.Body)
		jobs, _ := j["data"].([]interface{})
		var doneJob, failedJob map[string]interface{}
		maxProg := 0
		for _, ji := range jobs {
			jm, _ := ji.(map[string]interface{})
			step, _ := jm["step"].(string)
			st, _ := jm["status"].(string)
			if p, ok := jm["progress"].(float64); ok && int(p) > maxProg {
				maxProg = int(p)
			}
			if step == "finalize" && st == "completed" {
				doneJob = jm
			}
			if st == "failed" {
				failedJob = jm
			}
		}

		if doneJob != nil {
			rid, _ := doneJob["id"].(string)
			var charged interface{}
			if pl, ok := doneJob["payload"].(map[string]interface{}); ok {
				if cc, ok := pl["chargedCredits"]; ok {
					charged = cc
				}
			}
			// resolve signed URL BEFORE taking the lock (network call must not hold mu)
			signedURL := ""
			if s := upstreamRetry("GET", "/video/renders/"+rid+"/url", nil, acc.Cookies, authHeaders(acc)); s.Status == 200 {
				if sj := safeJSON(s.Body); sj != nil {
					if d, ok := sj["data"].(map[string]interface{}); ok {
						signedURL, _ = d["url"].(string)
					}
				}
			}
			store.mu.Lock()
			rec.RenderID = rid
			rec.Status = "completed"
			rec.Progress = 100
			rec.Charged = charged
			rec.UpdatedAt = time.Now().UnixMilli()
			if signedURL != "" {
				rec.URL = signedURL
			}
			store.mu.Unlock()
			store.save()
			go videoPersist(vidID)
			doLog("info", "video completed", map[string]interface{}{"vid": vidID, "render": rid})
			return
		}

		if failedJob != nil {
			msg := "generation failed"
			if pl, ok := failedJob["payload"].(map[string]interface{}); ok {
				if e, ok := pl["error"].(string); ok && e != "" {
					msg = e
				}
			}
			store.mu.Lock()
			rec.Status = "failed"
			rec.Error = msg
			rec.UpdatedAt = time.Now().UnixMilli()
			store.mu.Unlock()
			store.save()
			doLog("warn", "video failed", map[string]interface{}{"vid": vidID, "err": msg})
			return
		}

		store.mu.Lock()
		if maxProg > rec.Progress {
			rec.Progress = maxProg
			rec.UpdatedAt = time.Now().UnixMilli()
		}
		store.mu.Unlock()
	}

	store.mu.Lock()
	for _, v := range store.Videos {
		if v.ID == vidID {
			v.Status = "timeout"
			v.UpdatedAt = time.Now().UnixMilli()
		}
	}
	store.mu.Unlock()
	store.save()
}

// videoURLFor returns the best playable URL for a job.
// Local persisted file wins (never expires); otherwise fall back to the
// upstream signed URL. The media token is appended for browser playback.
func videoURLFor(rec *VideoJob) string {
	if rec == nil || rec.Status != "completed" {
		return ""
	}
	if rec.LocalPath != "" {
		return "/media/" + rec.ID + ".mp4?t=" + mediaToken
	}
	return rec.URL
}


func videoGetResult(vidID string) *VideoJob {
	store.mu.Lock()
	var rec *VideoJob
	for _, v := range store.Videos {
		if v.ID == vidID {
			rec = v
		}
	}
	if rec == nil {
		store.mu.Unlock()
		return nil
	}
	status := rec.Status
	acctID := rec.AccountID
	projectID := rec.ProjectID
	renderID := rec.RenderID
	localPath := rec.LocalPath
	store.mu.Unlock()

	if status == "running" || status == "timeout" {
		// Only one recovery pass per job at a time; the panel re-lists every
		// 5 s and each pass used to fork a fresh goroutine.
		if _, loaded := recoverInflight.LoadOrStore(vidID, struct{}{}); loaded {
			return rec
		}
		defer recoverInflight.Delete(vidID)

		acc := accountPeek(acctID)
		fallback := false
		if acc == nil {
			acc = accountGetActive()
			fallback = acc != nil // a borrowed account must go back when done
		}
		if acc == nil {
			return rec
		}
		r := upstreamRetry("GET", "/video/video-projects/"+projectID+"/jobs", nil, acc.Cookies, authHeaders(acc))
		// The account borrowed from the pool is released right away — the
		// query is done and the poll loop (if any) uses its own peek/fallback.
		if fallback {
			accountRelease(acc)
		}
		if r.Status == 404 {
			// upstream no longer knows this project: the job can never finish.
			// Mark failed so the zombie stops consuming accounts every cycle.
			store.mu.Lock()
			if rec.Status == "running" || rec.Status == "timeout" {
				rec.Status = "failed"
				rec.Error = "upstream project not found (expired or removed)"
				rec.UpdatedAt = time.Now().UnixMilli()
			}
			store.mu.Unlock()
			store.save()
			doLog("warn", "recovery: upstream 404, job failed permanently", map[string]interface{}{"vid": vidID})
			return rec
		}
		j := safeJSON(r.Body)
		jobs, _ := j["data"].([]interface{})
		var doneJob, failedJob map[string]interface{}
		maxProg := 0
		for _, ji := range jobs {
			jm, _ := ji.(map[string]interface{})
			st, _ := jm["status"].(string)
			if p, ok := jm["progress"].(float64); ok && int(p) > maxProg {
				maxProg = int(p)
			}
			if st == "completed" && jm["step"] == "finalize" {
				doneJob = jm
			}
			if st == "failed" {
				failedJob = jm
			}
		}
		store.mu.Lock()
		if doneJob != nil {
			rid, _ := doneJob["id"].(string)
			rec.RenderID = rid
			rec.Status = "completed"
			rec.Progress = 100
			if pl, ok := doneJob["payload"].(map[string]interface{}); ok {
				if cc, ok := pl["chargedCredits"]; ok {
					rec.Charged = cc
				}
			}
			rec.UpdatedAt = time.Now().UnixMilli()
		} else if failedJob != nil && status == "running" {
			// only a still-running job can be flipped to failed; a timeout that
			// upstream reports failed stays timeout (it already released the
			// account and was reported to the caller as timeout)
			msg := "generation failed"
			if pl, ok := failedJob["payload"].(map[string]interface{}); ok {
				if e, ok := pl["error"].(string); ok && e != "" {
					msg = e
				}
			}
			rec.Status = "failed"
			rec.Error = msg
			rec.UpdatedAt = time.Now().UnixMilli()
		} else if status == "timeout" && doneJob == nil && failedJob == nil {
			// upstream says neither done nor failed: the render is still going,
			// so resume polling instead of leaving it timed out.
			rec.Status = "running"
			if maxProg > rec.Progress {
				rec.Progress = maxProg
			}
			rec.UpdatedAt = time.Now().UnixMilli()
		}
		if maxProg > rec.Progress && rec.Status != "timeout" {
			rec.Progress = maxProg
			rec.UpdatedAt = time.Now().UnixMilli()
		}
		shouldPersist := doneJob != nil
		shouldRepoll := status == "timeout" && rec.Status == "running"
		store.mu.Unlock()
		store.save()
		if shouldPersist {
			go videoPersist(vidID)
		}
		if shouldRepoll {
			// upstream is still rendering; take the polling back over
			go videoPoll(vidID)
		}
		return rec
	}

	if status == "completed" && renderID != "" && localPath == "" {
		go videoPersist(vidID)
	}
	return rec
}

// Chat (OpenAI )


// ------- video persistence / cleanup / inspect -------

func videosDir() string {
	d := filepath.Join(dataDir, "videos")
	os.MkdirAll(d, 0755)
	return d
}

// Download finished render to local disk; set rec.LocalPath.
// persistInflight dedupes concurrent downloads of the same render.
var persistInflight sync.Map

// recoverInflight dedupes concurrent recovery passes of the same job (the
// panel re-lists every 5 s; without this each listing forked a new pass).
var recoverInflight sync.Map

// videoPersist downloads a finished render to local disk (idempotent, deduped).
func videoPersist(vidID string) {
	if _, loaded := persistInflight.LoadOrStore(vidID, struct{}{}); loaded {
		return
	}
	defer persistInflight.Delete(vidID)
	defer func() {
		if r := recover(); r != nil {
			doLog("warn", "persist panic", map[string]interface{}{"vid": vidID})
		}
	}()

	store.mu.Lock()
	var rec *VideoJob
	for _, v := range store.Videos {
		if v.ID == vidID {
			rec = v
		}
	}
	if rec == nil {
		store.mu.Unlock()
		return
	}
	acctID := rec.AccountID
	renderID := rec.RenderID
	already := rec.LocalPath
	store.mu.Unlock()

	if already != "" || renderID == "" {
		return
	}

	acc := accountPeek(acctID)
	borrowed := false
	if acc == nil {
		acc = accountGetActive()
		borrowed = acc != nil
	}
	if acc == nil {
		doLog("warn", "persist: no account", map[string]interface{}{"vid": vidID})
		return
	}
	// A borrowed account is only needed for the two short upstream calls below;
	// release it before the (possibly slow) video download so the pool is not
	// drained by persist passes.
	if borrowed {
		defer accountRelease(acc)
	}

	s := upstreamRetry("GET", "/video/renders/"+renderID+"/url", nil, acc.Cookies, authHeaders(acc))
	sj := safeJSON(s.Body)
	if sj == nil {
		doLog("warn", "persist: no url json", map[string]interface{}{"vid": vidID})
		return
	}
	d, _ := sj["data"].(map[string]interface{})
	signedURL, _ := d["url"].(string)
	if signedURL == "" {
		doLog("warn", "persist: no signed url", map[string]interface{}{"vid": vidID})
		return
	}

	resp, err := upstreamClient.Get(signedURL)
	if err != nil {
		doLog("warn", "persist: download fail", map[string]interface{}{"vid": vidID, "err": err.Error()})
		return
	}
	defer resp.Body.Close()

	local := filepath.Join(videosDir(), vidID+".mp4")
	tmp := local + ".part"
	f, err := os.Create(tmp)
	if err != nil {
		doLog("warn", "persist: create fail", map[string]interface{}{"vid": vidID, "err": err.Error()})
		return
	}
	n, cerr := io.Copy(f, resp.Body)
	f.Close()
	if cerr != nil {
		os.Remove(tmp)
		doLog("warn", "persist: copy fail", map[string]interface{}{"vid": vidID, "err": cerr.Error()})
		return
	}
	if err := os.Rename(tmp, local); err != nil {
		os.Remove(tmp)
		doLog("warn", "persist: rename fail", map[string]interface{}{"vid": vidID, "err": err.Error()})
		return
	}

	store.mu.Lock()
	rec.LocalPath = local
	rec.FileSize = n
	store.mu.Unlock()
	store.save()
	doLog("info", "video persisted", map[string]interface{}{"vid": vidID, "bytes": n})
}

// Periodic cleanup: delete local videos older than retention days.
func cleanupLoop() {
	for {
		time.Sleep(30 * time.Minute)
		store.mu.Lock()
		days := store.Settings.VideoRetentionDays
		store.mu.Unlock()
		if days <= 0 {
			continue
		}
		cutoff := time.Now().AddDate(0, 0, -days).UnixMilli()
		store.mu.Lock()
		removed := 0
		for _, v := range store.Videos {
			if v.LocalPath != "" && v.CreatedAt < cutoff {
				os.Remove(v.LocalPath)
				v.LocalPath = ""
				v.FileSize = 0
				removed++
			}
		}
		store.mu.Unlock()
		if removed > 0 {
			store.save()
			doLog("info", "cleanup removed", map[string]interface{}{"count": removed, "days": days})
		}
	}
}

// Account inspect: refresh + balance, mark expired accounts.
func inspectLoop() {
	for {
		store.mu.Lock()
		mins := store.Settings.InspectIntervalMin
		enabled := store.Settings.InspectEnabled
		store.mu.Unlock()
		if !enabled || mins <= 0 {
			time.Sleep(60 * time.Second)
			continue
		}
		// release stale busy claims (caller died / restarted)
		store.mu.Lock()
		staleCut := time.Now().Add(-30 * time.Minute).UnixMilli()
		for _, a := range store.Accounts {
			if a.Status == "busy" && a.LastAssignedAt > 0 && a.LastAssignedAt < staleCut {
				a.Status = "idle"
			}
		}
		all := append([]*Account{}, store.Accounts...)
		store.mu.Unlock()
		var removed []string
		for _, a := range all {
			err := accountRefresh(a)
			if err != nil {
				// An expired account whose refresh fails is dead: the RT is
				// revoked upstream (or the account is banned). Keeping it only
				// pollutes the pool and the panel. One strike on expired is
				// enough — accounts in good standing never fail refresh.
				if a.Status == "expired" {
					removed = append(removed, a.Email+" ("+a.ID+")")
				}
				continue
			}
			a.Credits = fetchBalance(a)
			time.Sleep(2 * time.Second) // pace: avoid hammering upstream
		}
		if len(removed) > 0 {
			store.mu.Lock()
			kept := store.Accounts[:0]
			for _, a := range store.Accounts {
				drop := false
				for _, em := range removed {
					if a.Email+" ("+a.ID+")" == em {
						drop = true
						break
					}
				}
				if !drop {
					kept = append(kept, a)
				}
			}
			store.Accounts = kept
			store.mu.Unlock()
			doLog("info", "inspect removed dead accounts", map[string]interface{}{"count": len(removed), "emails": removed})
		}
		store.save()
		doLog("info", "inspect round done", map[string]interface{}{"accounts": len(all)})
		time.Sleep(time.Duration(mins) * time.Minute)
	}
}

func chatCompletion(reqBody map[string]interface{}) (int, map[string]interface{}, string, bool, string) {
	// chat does not need a render slot, but it does queue for an account.
	acc, _ := acquireAccount(context.Background(), false)
	defer accountRelease(acc)
	if acc == nil {
		return 503, map[string]interface{}{"error": map[string]interface{}{"message": "no available account in pool", "type": "no_account"}}, "", false, ""
	}
	modelID, _ := reqBody["model"].(string)
	upModel := modelID
	for _, m := range chatModels {
		if m.ID == modelID || m.Upstream == modelID {
			upModel = m.Upstream
		}
	}
	if modelID == "" {
		modelID = upModel
	}
	stream := false
	if v, ok := reqBody["stream"].(bool); ok {
		stream = v
	}
	messages, _ := reqBody["messages"].([]interface{})
	lastUser := ""
	var history []map[string]string
	for _, mi := range messages {
		m, _ := mi.(map[string]interface{})
		role, _ := m["role"].(string)
		content := ""
		switch c := m["content"].(type) {
		case string:
			content = c
		default:
			cb, _ := json.Marshal(c)
			content = string(cb)
		}
		if role == "user" {
			lastUser = content
		} else if role == "assistant" || role == "user" {
			history = append(history, map[string]string{"role": role, "content": content})
		}
	}
	if lastUser == "" {
		lastUser = "hello"
	}

	boundary := "----GoBoundary" + newID("")
	var fd bytes.Buffer
	fd.WriteString("--" + boundary + "\r\nContent-Disposition: form-data; name=\"message\"\r\n\r\n" + lastUser + "\r\n")
	hb, _ := json.Marshal(history)
	fd.WriteString("--" + boundary + "\r\nContent-Disposition: form-data; name=\"history\"\r\n\r\n" + string(hb) + "\r\n")
	fd.WriteString("--" + boundary + "\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n" + upModel + "\r\n")
	fd.WriteString("--" + boundary + "\r\nContent-Disposition: form-data; name=\"conversation_id\"\r\n\r\nconv-" + newID("") + "\r\n")
	fd.WriteString("--" + boundary + "--\r\n")

	r := upstreamRetry("POST", "/chat/api/chat", fd.Bytes(), acc.Cookies, authHeadersWith(acc, map[string]string{"Content-Type": "multipart/form-data; boundary=" + boundary}))
	if r.Status >= 400 || r.Status == 0 {
		j := safeJSON(r.Body)
		if j != nil {
			return r.Status, j, "", false, modelID
		}
		return 502, map[string]interface{}{"error": map[string]interface{}{"message": truncate(string(r.Body), 200)}}, "", false, modelID
	}
	cj := safeJSON(r.Body)
	recAcctID := acc.ID
	runID := ""
	if data, ok := cj["data"].(map[string]interface{}); ok {
		if v, ok := data["runId"].(string); ok {
			runID = v
		} else if v, ok := data["id"].(string); ok {
			runID = v
		}
	}
	if runID == "" {
		if v, ok := cj["run_id"].(string); ok {
			runID = v
		} else if v, ok := cj["id"].(string); ok {
			runID = v
		}
	}
	if runID == "" {
		return 502, map[string]interface{}{"error": map[string]interface{}{"message": "no runId: " + truncate(string(r.Body), 200)}}, "", false, modelID
	}
	// SSE events
	// poll run detail until status=done; content holds the answer
	text := ""
	for i := 0; i < 30; i++ {
		time.Sleep(3 * time.Second)
		acc2 := accountPeek(recAcctID)
		if acc2 == nil {
			acc2 = acc
		}
		rr := upstreamRetry("GET", "/chat/api/runs/"+runID, nil, acc2.Cookies, authHeaders(acc2))
		rj := safeJSON(rr.Body)
		if rj == nil {
			continue
		}
		st, _ := rj["status"].(string)
		if c, ok := rj["content"].(string); ok && c != "" {
			text = c
			break
		}
		if st == "failed" {
			return 502, map[string]interface{}{"error": map[string]interface{}{"message": "run failed"}}, "", false, modelID
		}
		if st == "done" && text == "" {
			break
		}
	}
	return 200, nil, text, stream, modelID
}

// comment

// checkAuthNoCount validates an API key without incrementing its call counter.
func checkAuthNoCount(r *http.Request) bool {
	k := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	if k == "" {
		return false
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	for _, key := range store.Keys {
		if key.Key == k && !key.Disabled {
			return true
		}
	}
	return false
}

// simple token-bucket rate limiter (per API key / per IP)
type bucket struct {
	tokens float64
	last   time.Time
}

var (
	rlMu      sync.Mutex
	rlBuckets = map[string]*bucket{}
	rlRate    = 10.0 // tokens per second
	rlBurst   = 20.0 // burst capacity
)

// rateLimitOK returns false when the caller exceeded its budget.
func rateLimitOK(identity string) bool {
	if identity == "" {
		identity = "anon"
	}
	now := time.Now()
	rlMu.Lock()
	defer rlMu.Unlock()
	b, ok := rlBuckets[identity]
	if !ok {
		rlBuckets[identity] = &bucket{tokens: rlBurst - 1, last: now}
		return true
	}
	elapsed := now.Sub(b.last).Seconds()
	b.tokens += elapsed * rlRate
	if b.tokens > rlBurst {
		b.tokens = rlBurst
	}
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// rlSweep drops idle buckets so the map cannot grow without bound.
func rlSweep() {
	for {
		time.Sleep(10 * time.Minute)
		cutoff := time.Now().Add(-30 * time.Minute)
		rlMu.Lock()
		for k, b := range rlBuckets {
			if b.last.Before(cutoff) {
				delete(rlBuckets, k)
			}
		}
		rlMu.Unlock()
	}
}


func checkAuth(r *http.Request) bool {
	k := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	k = strings.TrimSpace(k)
	if k == "" {
		return false
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	for _, key := range store.Keys {
		if key.Key == k && !key.Disabled {
			key.Calls++
			return true
		}
	}
	return false
}

func checkAdmin(r *http.Request, q url.Values) bool {
	// Accept the admin secret ONLY via header. Query strings leak into
	// browser history, proxy logs and Referer headers, so they are refused.
	k := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if k == "" {
		k = r.Header.Get("X-Admin-Token")
	}
	if k == "" {
		return false
	}
	return subtleConstantTimeEqual(k, adminPassword)
}

// subtleConstantTimeEqual avoids leaking the admin secret through timing.
func subtleConstantTimeEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	var v byte
	for i := 0; i < len(a); i++ {
		v |= a[i] ^ b[i]
	}
	return v == 0
}

// HTTP

func setJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Headers", "authorization,content-type")
	w.Header().Set("Access-Control-Allow-Methods", "GET,POST,DELETE,PATCH,OPTIONS")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

// inputFile is one uploaded or downloaded image handed to the upstream
// from-inputs endpoint. Role is one of the upstream enum values.
type inputFile struct {
	Role     string
	Name     string
	MimeType string
	Bytes    []byte
	Source   string // "upload" or "url"
}

// filesKey is the private params key readBody uses to carry uploads. It never
// reaches the upstream request body.
const filesKey = "__inputFiles"

func readBody(r *http.Request) map[string]interface{} {
	ct := r.Header.Get("Content-Type")
	limit := int64(64 << 20)

	// multipart/form-data: OpenAI SDKs and our own image uploads arrive this way
	if strings.HasPrefix(ct, "multipart/form-data") {
		if err := r.ParseMultipartForm(limit); err != nil {
			return map[string]interface{}{}
		}
		out := map[string]interface{}{}
		for k, v := range r.MultipartForm.Value {
			if len(v) > 0 {
				out[k] = v[0]
			}
		}
		// Files arrive under "files" (upstream convention) or any single-valued
		// field the caller used; order matters because roles are positional.
		var files []inputFile
		for _, field := range []string{"files", "file", "image", "images"} {
			for _, fh := range r.MultipartForm.File[field] {
				f, err := fh.Open()
				if err != nil {
					continue
				}
				b, err := io.ReadAll(io.LimitReader(f, maxInputBytes+1))
				f.Close()
				if err != nil {
					continue
				}
				if int64(len(b)) > maxInputBytes {
					continue
				}
				files = append(files, inputFile{
					Name:     fh.Filename,
					MimeType: fh.Header.Get("Content-Type"),
					Bytes:    b,
					Source:   "upload",
				})
			}
		}
		if len(files) > 0 {
			out[filesKey] = files
		}
		return out
	}

	// application/x-www-form-urlencoded
	if strings.HasPrefix(ct, "application/x-www-form-urlencoded") {
		if err := r.ParseForm(); err != nil {
			return map[string]interface{}{}
		}
		out := map[string]interface{}{}
		for k, v := range r.PostForm {
			if len(v) > 0 {
				out[k] = v[0]
			}
		}
		return out
	}

	// JSON (default)
	b, _ := io.ReadAll(io.LimitReader(r.Body, limit))
	return safeJSON(b)
}

// normalizeBody converts string-typed numeric fields from form posts into numbers
// so downstream code that expects float64 keeps working.
func normalizeBody(in map[string]interface{}) map[string]interface{} {
	if in == nil {
		return map[string]interface{}{}
	}
	numeric := map[string]bool{
		"durationSec": true, "seconds": true, "fps": true, "variantCount": true,
		"n": true, "sceneCount": true, "videoRetentionDays": true, "inspectIntervalMin": true,
	}
	for k, v := range in {
		if s, ok := v.(string); ok && numeric[k] {
			if f, err := strconvParseFloat(s); err == nil {
				in[k] = f
			}
		}
	}
	return in
}

func strconvParseFloat(s string) (float64, error) {
	var f float64
	_, err := fmt.Sscanf(strings.TrimSpace(s), "%g", &f)
	return f, err
}

// ── image inputs ────────────────────────────────────────────────────────────

const (
	maxInputBytes  = int64(50 << 20) // upstream frontend cap per file
	maxInputCount  = 10              // upstream cap per project
	inputFetchTime = 30 * time.Second
)

// imageRoles are the upstream roles an image file may carry. Anything else is
// rejected by the service with "Invalid role for this reference".
var imageRoles = map[string]bool{
	"product_visual":  true,
	"style_reference": true,
}

// videoRoles / audioRoles / docRoles complete the upstream enum. They are
// accepted so callers can drive the other input modes the service supports.
var otherRoles = map[string]bool{
	"clone_source":   true,
	"narration":      true,
	"music_bed":      true,
	"voice_sample":   true,
	"script_source":  true,
	"brand_document": true,
}

func validRole(r string) bool {
	return imageRoles[r] || otherRoles[r]
}

// parseRoles turns the caller's role field into a slice. Accepts a JSON array,
// a comma-separated string, or a single role name.
func parseRoles(v interface{}) []string {
	switch t := v.(type) {
	case []interface{}:
		out := make([]string, 0, len(t))
		for _, e := range t {
			if s, ok := e.(string); ok && strings.TrimSpace(s) != "" {
				out = append(out, strings.TrimSpace(s))
			}
		}
		return out
	case string:
		s := strings.TrimSpace(t)
		if s == "" {
			return nil
		}
		if strings.HasPrefix(s, "[") {
			if arr, err := parseJSONStringArray(s); err == nil {
				return arr
			}
		}
		parts := strings.Split(s, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
		return out
	}
	return nil
}

func parseJSONStringArray(s string) ([]string, error) {
	var arr []string
	if err := json.Unmarshal([]byte(s), &arr); err != nil {
		return nil, err
	}
	return arr, nil
}

// privateHost reports whether a resolved IP must not be fetched. Blocks
// loopback, link-local, private ranges and IPv6 equivalents so a caller cannot
// use this service to probe an internal network.
func privateHost(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() || ip.IsUnspecified() {
		return true
	}
	if ip4 := ip.To4(); ip4 != nil {
		switch {
		case ip4[0] == 10:
			return true
		case ip4[0] == 172 && ip4[1] >= 16 && ip4[1] <= 31:
			return true
		case ip4[0] == 192 && ip4[1] == 168:
			return true
		case ip4[0] == 169 && ip4[1] == 254:
			return true
		case ip4[0] == 100 && ip4[1] >= 64 && ip4[1] <= 127: // CGNAT
			return true
		case ip4[0] == 0:
			return true
		}
		return false
	}
	// IPv6 unique-local fc00::/7 and IPv4-mapped addresses
	if len(ip) == net.IPv6len && (ip[0]&0xfe) == 0xfc {
		return true
	}
	return false
}

// fetchImage downloads one image URL with SSRF and size guards.
func fetchImage(rawURL string) ([]byte, string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, "", fmt.Errorf("bad url: %v", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, "", fmt.Errorf("only http/https urls are accepted")
	}
	host := u.Hostname()
	if host == "" {
		return nil, "", fmt.Errorf("url has no host")
	}
	ips, err := net.LookupIP(host)
	if err != nil || len(ips) == 0 {
		return nil, "", fmt.Errorf("cannot resolve host")
	}
	for _, ip := range ips {
		if privateHost(ip) {
			return nil, "", fmt.Errorf("url resolves to a non-public address")
		}
	}

	client := &http.Client{
		Timeout: inputFetchTime,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 3 {
				return fmt.Errorf("too many redirects")
			}
			h := req.URL.Hostname()
			rs, err := net.LookupIP(h)
			if err != nil || len(rs) == 0 {
				return fmt.Errorf("cannot resolve redirect host")
			}
			for _, ip := range rs {
				if privateHost(ip) {
					return fmt.Errorf("redirect to a non-public address")
				}
			}
			return nil
		},
	}
	req, err := http.NewRequest("GET", rawURL, nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; infinall-proxy)")
	resp, err := client.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", fmt.Errorf("fetch failed: HTTP %d", resp.StatusCode)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxInputBytes+1))
	if err != nil {
		return nil, "", err
	}
	if int64(len(b)) > maxInputBytes {
		return nil, "", fmt.Errorf("image exceeds %d MB", maxInputBytes>>20)
	}
	ct := resp.Header.Get("Content-Type")
	if ct == "" || !strings.HasPrefix(ct, "image/") {
		ct = http.DetectContentType(b)
	}
	return b, ct, nil
}

// resolveInputFiles merges uploaded files with any imageUrl / imageUrls the
// caller sent, assigns roles positionally, and validates the result.
func resolveInputFiles(params map[string]interface{}) ([]inputFile, error) {
	var files []inputFile
	if v, ok := params[filesKey]; ok {
		if fs, ok := v.([]inputFile); ok {
			files = append(files, fs...)
		}
	}

	// Collect URL-sourced images: imageUrl, imageUrls, input_reference
	var urls []string
	for _, k := range []string{"imageUrl", "image_url"} {
		if s, ok := params[k].(string); ok && strings.TrimSpace(s) != "" {
			urls = append(urls, strings.TrimSpace(s))
		}
	}
	for _, k := range []string{"imageUrls", "image_urls"} {
		switch t := params[k].(type) {
		case []interface{}:
			for _, e := range t {
				if s, ok := e.(string); ok && strings.TrimSpace(s) != "" {
					urls = append(urls, strings.TrimSpace(s))
				}
			}
		case string:
			if s := strings.TrimSpace(t); s != "" {
				if strings.HasPrefix(s, "[") {
					if arr, err := parseJSONStringArray(s); err == nil {
						urls = append(urls, arr...)
					}
				} else {
					urls = append(urls, s)
				}
			}
		}
	}
	if s, ok := params["input_reference"].(string); ok && strings.TrimSpace(s) != "" {
		urls = append(urls, strings.TrimSpace(s))
	}

	for _, u := range urls {
		b, ct, err := fetchImage(u)
		if err != nil {
			return nil, fmt.Errorf("image %s: %v", u, err)
		}
		name := filepath.Base(u)
		if name == "" || name == "." || name == "/" {
			name = "image"
		}
		if i := strings.IndexAny(name, "?#"); i >= 0 {
			name = name[:i]
		}
		files = append(files, inputFile{
			Name: name, MimeType: ct, Bytes: b, Source: "url",
		})
	}

	if len(files) == 0 {
		return nil, nil
	}
	if len(files) > maxInputCount {
		return nil, fmt.Errorf("at most %d input files are accepted", maxInputCount)
	}

	// Roles: explicit list wins, otherwise default every image to product_visual.
	roles := parseRoles(params["roles"])
	if len(roles) > 0 && len(roles) != len(files) {
		return nil, fmt.Errorf("roles has %d entries but %d files were supplied",
			len(roles), len(files))
	}
	for i := range files {
		role := "product_visual"
		if i < len(roles) {
			role = roles[i]
		}
		if !validRole(role) {
			return nil, fmt.Errorf("invalid role %q; accepted: product_visual, "+
				"style_reference, clone_source, narration, music_bed, voice_sample, "+
				"script_source, brand_document", role)
		}
		if files[i].MimeType == "" {
			files[i].MimeType = http.DetectContentType(files[i].Bytes)
		}
		files[i].Role = role
	}
	return files, nil
}

// inputMeta projects input files into the metadata kept on a job record.
func inputMeta(files []inputFile) []InputMeta {
	if len(files) == 0 {
		return nil
	}
	out := make([]InputMeta, len(files))
	for i, f := range files {
		out[i] = InputMeta{
			Role:     f.Role,
			Name:     f.Name,
			MimeType: f.MimeType,
			Bytes:    len(f.Bytes),
			Source:   f.Source,
		}
	}
	return out
}

// buildFromInputsBody assembles the multipart body the upstream expects.
func buildFromInputsBody(requestObj map[string]interface{}, files []inputFile) ([]byte, string) {
	boundary := "----GoBoundary" + randHex(16)
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	_ = w.SetBoundary(boundary)

	rj, _ := json.Marshal(requestObj)
	_ = w.WriteField("request", string(rj))

	roles := make([]string, len(files))
	for i, f := range files {
		roles[i] = f.Role
	}
	roleJSON, _ := json.Marshal(roles)
	_ = w.WriteField("roles", string(roleJSON))
	_ = w.WriteField("consentAccepted", "true")

	for _, f := range files {
		ct := f.MimeType
		if ct == "" {
			ct = "application/octet-stream"
		}
		name := f.Name
		if name == "" {
			name = "input"
		}
		h := make(textproto.MIMEHeader)
		h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="files"; filename="%s"`,
			strings.ReplaceAll(name, `"`, "")))
		h.Set("Content-Type", ct)
		part, err := w.CreatePart(h)
		if err != nil {
			continue
		}
		_, _ = part.Write(f.Bytes)
	}
	_ = w.Close()
	return buf.Bytes(), w.FormDataContentType()
}

// secondsOf / sizeOf: OpenAI Sora response fields with sane defaults.
func secondsOf(body map[string]interface{}) interface{} {
	if v, ok := body["durationSec"]; ok && v != nil {
		return v
	}
	if v, ok := body["seconds"]; ok && v != nil {
		return v
	}
	return 15
}

func sizeOf(body map[string]interface{}) interface{} {
	if v, ok := body["quality"]; ok && v != nil {
		return v
	}
	if v, ok := body["size"]; ok && v != nil {
		return v
	}
	return "1080p"
}

// Serve local mp4: playback inline, ?dl=1 forces download.
// handleMedia serves a locally persisted mp4. Requires a valid API key OR
// the admin token, so videos are not world-readable.
func handleMedia(w http.ResponseWriter, r *http.Request) {
	// Three ways in:
	//   1. ?t=<mediaToken>  (panel <video>/<a> tags cannot send headers)
	//   2. Authorization: Bearer <api key>
	//   3. Authorization / X-Admin-Token: <admin secret>
	q := r.URL.Query()
	authorized := false
	if t := q.Get("t"); t != "" && subtleConstantTimeEqual(t, mediaToken) {
		authorized = true
	}
	if !authorized {
		if c, err := r.Cookie("media_t"); err == nil && subtleConstantTimeEqual(c.Value, mediaToken) {
			authorized = true
		}
	}
	if !authorized {
		authorized = checkAuthNoCount(r) || checkAdmin(r, url.Values{})
	}
	if !authorized {
		setJSON(w, 401, map[string]interface{}{"error": map[string]string{"message": "unauthorized"}})
		return
	}

	vidID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/media/"), ".mp4")
	if vidID == "" || strings.ContainsAny(vidID, "/\\.") {
		setJSON(w, 400, map[string]interface{}{"error": map[string]string{"message": "bad video id"}})
		return
	}

	store.mu.Lock()
	var localPath string
	var createdMs int64
	for _, v := range store.Videos {
		if v.ID == vidID {
			localPath = v.LocalPath
			createdMs = v.CreatedAt
		}
	}
	store.mu.Unlock()

	if localPath == "" {
		setJSON(w, 404, map[string]interface{}{"error": map[string]string{"message": "not found or not yet downloaded"}})
		return
	}
	f, err := os.Open(localPath)
	if err != nil {
		setJSON(w, 404, map[string]interface{}{"error": map[string]string{"message": "file missing"}})
		return
	}
	defer f.Close()

	w.Header().Set("Content-Type", "video/mp4")
	if q.Get("dl") == "1" {
		w.Header().Set("Content-Disposition", "attachment; filename=\"infinall-"+vidID+".mp4\"")
	}
	http.ServeContent(w, r, vidID+".mp4", time.UnixMilli(createdMs), f)
}

func handleAPI(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Path
	p = strings.TrimSuffix(p, "/") // tolerate trailing slash from OpenAI clients
	q := r.URL.Query()

	// rate limiting (per API key, falling back to client IP)
	rlID := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	if rlID == "" {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			host = r.RemoteAddr
		}
		rlID = "ip:" + host
	}
	if !rateLimitOK(rlID) {
		w.Header().Set("Retry-After", "1")
		setJSON(w, 429, map[string]interface{}{"error": map[string]interface{}{"message": "rate limit exceeded", "type": "rate_limit_error"}})
		return
	}

	if r.Method == "OPTIONS" {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "authorization,content-type")
		w.Header().Set("Access-Control-Allow-Methods", "GET,POST,DELETE,PATCH,OPTIONS")
		w.WriteHeader(204)
		return
	}

	// OpenAI
	if p == "/v1/models" && r.Method == "GET" {
		if !checkAuth(r) {
			setJSON(w, 401, map[string]interface{}{"error": map[string]string{"message": "invalid api key"}})
			return
		}
		store.mu.Lock()
		store.Stats.Requests++
		store.mu.Unlock()
		out := []map[string]interface{}{}
		for _, m := range chatModels {
			out = append(out, map[string]interface{}{"id": m.ID, "object": "model", "owned_by": m.Provider, "type": "chat"})
		}
		for _, m := range videoModels {
			out = append(out, map[string]interface{}{"id": m.ID, "object": "model", "owned_by": "infinall", "type": "video", "free": m.Free, "max_seconds": m.MaxSec})
		}
		setJSON(w, 200, map[string]interface{}{"object": "list", "data": out})
		return
	}

	if p == "/v1/chat/completions" && r.Method == "POST" {
		if !checkAuth(r) {
			setJSON(w, 401, map[string]interface{}{"error": map[string]string{"message": "invalid api key"}})
			return
		}
		store.mu.Lock()
		store.Stats.Requests++
		store.mu.Unlock()
	body := normalizeBody(readBody(r))
		code, errObj, text, stream, usedModel := chatCompletion(body)
		if errObj != nil {
			store.mu.Lock()
			store.Stats.Errors++
			store.mu.Unlock()
			store.save()
			setJSON(w, code, errObj)
			return
		}
		id_ := "chatcmpl-" + newID("")
		nowS := time.Now().Unix()
		if stream {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			f, _ := w.(http.Flusher)
			chunks := []string{}
			for i := 0; i < len(text); i += 60 {
				e := i + 60
				if e > len(text) {
					e = len(text)
				}
				chunks = append(chunks, text[i:e])
			}
			for _, c := range chunks {
				fmt.Fprintf(w, "data: %s\n\n", mustJSON(map[string]interface{}{
					"id": id_, "object": "chat.completion.chunk", "created": nowS, "model": usedModel,
					"choices": []map[string]interface{}{{"index": 0, "delta": map[string]string{"content": c}, "finish_reason": nil}},
				}))
				if f != nil {
					f.Flush()
				}
			}
			fmt.Fprintf(w, "data: %s\n\n", mustJSON(map[string]interface{}{
				"id": id_, "object": "chat.completion.chunk", "created": nowS, "model": usedModel,
				"choices": []map[string]interface{}{{"index": 0, "delta": map[string]string{}, "finish_reason": "stop"}},
			}))
			fmt.Fprint(w, "data: [DONE]\n\n")
			if f != nil {
				f.Flush()
			}
		} else {
			setJSON(w, 200, map[string]interface{}{
				"id": id_, "object": "chat.completion", "created": nowS, "model": usedModel,
				"choices": []map[string]interface{}{{"index": 0, "message": map[string]string{"role": "assistant", "content": text}, "finish_reason": "stop"}},
				"usage":   map[string]int{"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
			})
		}
		doLog("info", "chat ok", map[string]interface{}{"model": usedModel, "chars": len(text)})
		store.save()
		return
	}

	// OpenAI Sora-compatible video API
	if p == "/v1/videos" && r.Method == "POST" {
		if !checkAuth(r) {
			setJSON(w, 401, map[string]interface{}{"error": map[string]interface{}{"message": "invalid api key", "type": "invalid_request_error"}})
			return
		}
		store.mu.Lock()
		store.Stats.Requests++
		store.mu.Unlock()
	body := normalizeBody(readBody(r))
		k := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		var kName, kID string
		store.mu.Lock()
		for _, key := range store.Keys {
			if key.Key == k {
				kName, kID = key.Name, key.ID
			}
		}
		store.mu.Unlock()
		cl := &CallLog{APIKeyID: kID, APIKeyName: kName}
		code, resp := videoCreate(body, cl)
		if code >= 400 {
			store.mu.Lock()
			store.Stats.Errors++
			store.mu.Unlock()
			store.save()
			setJSON(w, code, resp)
			return
		}
		store.save()
		// OpenAI shape
		out := map[string]interface{}{
			"object":        "video",
			"created_at":    time.Now().Unix(),
			"status":        resp["status"],
			"id":            resp["id"],
			"model":         resp["model"],
			"progress":      0,
			"seconds":       secondsOf(body),
			"size":          sizeOf(body),
		}
		setJSON(w, 200, out)
		return
	}
	// GET /v1/videos/{id}/content redirect to local media
	if strings.HasPrefix(p, "/v1/videos/") && strings.HasSuffix(p, "/content") && r.Method == "GET" {
		if !checkAuth(r) {
			setJSON(w, 401, map[string]interface{}{"error": map[string]interface{}{"message": "invalid api key", "type": "invalid_request_error"}})
			return
		}
		vidID := strings.TrimSuffix(strings.TrimPrefix(p, "/v1/videos/"), "/content")
		http.Redirect(w, r, "/media/"+vidID+".mp4?dl=1", 302)
		return
	}

	// GET /v1/videos/{id} OpenAI shape (Sora-style polling)
	// POST /v1/videos/{id}/cancel — stop a running render.
	// Cancels upstream (credits already spent are not refunded upstream), marks
	// the job failed locally, releases the account and wakes queued requests.
	if strings.HasPrefix(p, "/v1/videos/") && strings.HasSuffix(p, "/cancel") && r.Method == "POST" {
		// API key (OpenAI clients) or admin token (panel stop button)
		if !checkAuthNoCount(r) && !checkAdmin(r, r.URL.Query()) {
			setJSON(w, 401, map[string]interface{}{"error": map[string]interface{}{"message": "invalid api key", "type": "invalid_request_error"}})
			return
		}
		vidID := strings.TrimSuffix(strings.TrimPrefix(p, "/v1/videos/"), "/cancel")
		store.mu.Lock()
		var rec *VideoJob
		for _, v := range store.Videos {
			if v.ID == vidID {
				rec = v
			}
		}
		var acctID, projectID string
		status := ""
		if rec != nil {
			acctID = rec.AccountID
			projectID = rec.ProjectID
			status = rec.Status
		}
		store.mu.Unlock()
		if rec == nil {
			setJSON(w, 404, map[string]interface{}{"error": map[string]interface{}{"message": "video not found", "type": "invalid_request_error"}})
			return
		}
		if status != "running" && status != "timeout" && status != "queued" {
			setJSON(w, 400, map[string]interface{}{"error": map[string]interface{}{
				"message": "job is not cancellable in state " + status, "type": "invalid_request_error"}})
			return
		}

		cancelled := false
		acc := accountPeek(acctID)
		if acc == nil {
			acc = accountGetActive()
		}
		if acc != nil {
			// find the upstream internal job id, then POST cancel
			r := upstreamRetry("GET", "/video/video-projects/"+projectID+"/jobs", nil, acc.Cookies, authHeaders(acc))
			j := safeJSON(r.Body)
			jobs, _ := j["data"].([]interface{})
			for _, ji := range jobs {
				jm, _ := ji.(map[string]interface{})
				st, _ := jm["status"].(string)
				if st != "completed" && st != "failed" && st != "cancelled" {
					if jid, ok := jm["id"].(string); ok {
						c := upstreamRetry("POST", "/video/video-projects/"+projectID+"/jobs/"+jid+"/cancel",
							[]byte(`{}`), acc.Cookies, authHeaders(acc))
						if c.Status < 400 {
							cancelled = true
						} else {
							doLog("warn", "cancel upstream failed", map[string]interface{}{"vid": vidID, "job": jid, "status": c.Status})
						}
						break
					}
				}
			}
		}
		store.mu.Lock()
		if rec.Status == "running" || rec.Status == "timeout" {
			rec.Status = "failed"
			rec.Error = "cancelled by user"
			rec.UpdatedAt = time.Now().UnixMilli()
		}
		store.mu.Unlock()
		store.save()
		doLog("info", "video cancelled", map[string]interface{}{"vid": vidID, "upstreamCancelled": cancelled})
		setJSON(w, 200, map[string]interface{}{
			"ok": true, "id": vidID, "status": "failed",
			"upstreamCancelled": cancelled,
			"note":              "credits already spent are not refunded"})
		return
	}

	if strings.HasPrefix(p, "/v1/videos/") && r.Method == "GET" {
		if !checkAuth(r) {
			setJSON(w, 401, map[string]interface{}{"error": map[string]interface{}{"message": "invalid api key", "type": "invalid_request_error"}})
			return
		}
		vidID := strings.TrimPrefix(p, "/v1/videos/")
		rec := videoGetResult(vidID)
		if rec == nil {
			setJSON(w, 404, map[string]interface{}{"error": map[string]interface{}{"message": "video not found", "type": "invalid_request_error"}})
			return
		}
		progress := 0
		if rec.Status == "completed" {
			progress = 100
		} else {
			progress = rec.Progress
		}
		out := map[string]interface{}{
			"object":     "video",
			"id":         rec.ID,
			"status":     rec.Status,
			"model":      rec.Model,
			"progress":   progress,
			"url":        videoURLFor(rec),
			"video_url":  videoURLFor(rec),
			"created_at": rec.CreatedAt / 1000,
		}
		if rec.Status == "failed" {
			out["error"] = map[string]interface{}{"message": rec.Error}
		}
		setJSON(w, 200, out)
		return
	}

	if p == "/v1/video/generations" && r.Method == "POST" {
		if !checkAuth(r) {
			setJSON(w, 401, map[string]interface{}{"error": map[string]string{"message": "invalid api key"}})
			return
		}
		store.mu.Lock()
		store.Stats.Requests++
		store.mu.Unlock()
	body := normalizeBody(readBody(r))
		k := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")

		var kName, kID string
		store.mu.Lock()
		for _, key := range store.Keys {
			if key.Key == k {
				kName, kID = key.Name, key.ID
			}
		}
		store.mu.Unlock()
		cl := &CallLog{APIKeyID: kID, APIKeyName: kName}
		code, resp := videoCreate(body, cl)
		if code >= 400 {
			store.mu.Lock()
			store.Stats.Errors++
			store.mu.Unlock()
		}
		store.save()
		setJSON(w, code, resp)
		return
	}

	if (strings.HasPrefix(p, "/v1/video/") || strings.HasPrefix(p, "/v1/videos/")) && r.Method == "GET" {
		if !checkAuth(r) {
			setJSON(w, 401, map[string]interface{}{"error": map[string]string{"message": "invalid api key"}})
			return
		}
		vidID := p[strings.LastIndex(p, "/")+1:]
		rec := videoGetResult(vidID)
		if rec == nil {
			setJSON(w, 404, map[string]interface{}{"error": map[string]string{"message": "not found"}})
			return
		}
		videoURL := videoURLFor(rec)
		setJSON(w, 200, map[string]interface{}{
			"id": rec.ID, "status": rec.Status, "model": rec.Model, "prompt": rec.Prompt,
			"params": rec.Params, "progress": rec.Progress, "video_url": videoURL,
			"credits_held": rec.CreditsHeld, "credits_charged": rec.Charged,
			"error": rec.Error,
			"created_at": time.UnixMilli(rec.CreatedAt).UTC().Format(time.RFC3339),
			"updated_at": time.UnixMilli(rec.UpdatedAt).UTC().Format(time.RFC3339),
		})
		return
	}

	if p == "/v1/videos" && r.Method == "GET" {
		if !checkAuth(r) {
			setJSON(w, 401, map[string]interface{}{"error": map[string]string{"message": "invalid api key"}})
			return
		}
		store.mu.Lock()
		out := []map[string]interface{}{}
		for _, v := range store.Videos {
			out = append(out, map[string]interface{}{"id": v.ID, "status": v.Status, "model": v.Model, "prompt": truncate(v.Prompt, 100), "progress": v.Progress, "url": v.URL})
		}
		store.mu.Unlock()
		setJSON(w, 200, map[string]interface{}{"object": "list", "data": out})
		return
	}

	// API
	isAdmin := checkAdmin(r, q)
	if isAdmin {
		// let the browser load /media without extra headers
		http.SetCookie(w, &http.Cookie{Name: "media_t", Value: mediaToken, Path: "/", SameSite: http.SameSiteLaxMode, MaxAge: 86400})
	}
	if !isAdmin {
		setJSON(w, 403, map[string]interface{}{"error": "admin auth required"})
		return
	}

	if p == "/api/media-token" {
		setJSON(w, 200, map[string]interface{}{"token": mediaToken})
		return
	}

	if p == "/api/overview" {
		store.mu.Lock()
		accs := []map[string]interface{}{}
		for _, a := range store.Accounts {
			accs = append(accs, map[string]interface{}{"id": a.ID, "email": a.Email, "name": a.Name, "plan": a.Plan, "status": a.Status, "credits": a.Credits, "addedAt": a.AddedAt, "lastRefresh": a.LastRefresh, "assignCount": a.AssignCount, "lastAssignedAt": a.LastAssignedAt})
		}
		keys := []map[string]interface{}{}
		for _, k := range store.Keys {
			keys = append(keys, map[string]interface{}{"id": k.ID, "key": k.Key, "name": k.Name, "createdAt": k.CreatedAt, "disabled": k.Disabled, "calls": k.Calls})
		}
		vt, vr, vc, vf := 0, 0, 0, 0
		for _, v := range store.Videos {
			vt++
			if v.Status == "running" {
				vr++
			}
			if v.Status == "completed" {
				vc++
			}
			if v.Status == "failed" || v.Status == "timeout" {
				vf++
			}
		}
		ov := map[string]interface{}{
			"accounts": accs, "keys": keys,
			"videos":  map[string]int{"total": vt, "running": vr, "completed": vc, "failed": vf},
			"stats":   store.Stats,
			"settings": store.Settings,
		}
		store.mu.Unlock()
		setJSON(w, 200, ov)
		return
	}

	if p == "/api/accounts" && r.Method == "POST" {
	body := normalizeBody(readBody(r))
		rt, _ := body["refreshToken"].(string)
		if rt == "" {
			rt, _ = body["rt"].(string)
		}
		if rt == "" {
			rt, _ = body["cookie"].(string)
		}
		name, _ := body["name"].(string)
		if rt == "" {
			if jwt, _ := body["jwt"].(string); jwt != "" {
				setJSON(w, 400, map[string]interface{}{"ok": false, "error": "JWT 妯″紡宸插純鐢?鈥?璇锋彁渚?refresh_token锛堥暱鏈熷嚟鎹級"})
				return
			}
			setJSON(w, 400, map[string]interface{}{"ok": false, "error": "闇€瑕?refresh_token 瀛楁"})
			return
		}
		setJSON(w, 200, addAccountFromRT(rt, name))
		return
	}

	if strings.HasPrefix(p, "/api/accounts/") && strings.HasSuffix(p, "/refresh") && r.Method == "POST" {
		aid := strings.Split(strings.TrimPrefix(p, "/api/accounts/"), "/")[0]
		store.mu.Lock()
		var acc *Account
		for _, a := range store.Accounts {
			if a.ID == aid {
				acc = a
			}
		}
		store.mu.Unlock()
		if acc == nil {
			setJSON(w, 404, map[string]interface{}{"error": "not found"})
			return
		}
		err := accountRefresh(acc)
		if err == nil {
			acc.Credits = fetchBalance(acc)
		}
		store.save()
		setJSON(w, 200, map[string]interface{}{"ok": err == nil, "status": acc.Status, "error": errStr(err), "credits": acc.Credits})
		return
	}

	if strings.HasPrefix(p, "/api/accounts/") && r.Method == "DELETE" {
		aid := strings.TrimPrefix(p, "/api/accounts/")
		store.mu.Lock()
		out := store.Accounts[:0]
		for _, a := range store.Accounts {
			if a.ID != aid {
				out = append(out, a)
			}
		}
		store.Accounts = out
		store.mu.Unlock()
		store.save()
		setJSON(w, 200, map[string]interface{}{"ok": true})
		return
	}

	if p == "/api/keys" && r.Method == "POST" {
	body := normalizeBody(readBody(r))
		name, _ := body["name"].(string)
		if name == "" {
			name = "unnamed"
		}
		key := &APIKey{ID: newID("key"), Key: "sk-infinall-" + randHex(24), Name: name, CreatedAt: time.Now().UnixMilli()}
		store.mu.Lock()
		store.Keys = append(store.Keys, key)
		store.mu.Unlock()
		store.save()
		setJSON(w, 200, key)
		return
	}

	if strings.HasPrefix(p, "/api/keys/") && strings.HasSuffix(p, "/toggle") && r.Method == "POST" {
		kid := strings.TrimSuffix(strings.TrimPrefix(p, "/api/keys/"), "/toggle")
		store.mu.Lock()
		for _, k := range store.Keys {
			if k.ID == kid {
				k.Disabled = !k.Disabled
			}
		}
		store.mu.Unlock()
		store.save()
		setJSON(w, 200, map[string]interface{}{"ok": true})
		return
	}

	if strings.HasPrefix(p, "/api/keys/") && r.Method == "DELETE" {
		kid := strings.TrimPrefix(p, "/api/keys/")
		store.mu.Lock()
		out := store.Keys[:0]
		for _, k := range store.Keys {
			if k.ID != kid {
				out = append(out, k)
			}
		}
		store.Keys = out
		store.mu.Unlock()
		store.save()
		setJSON(w, 200, map[string]interface{}{"ok": true})
		return
	}

	if p == "/api/videos" {
		store.mu.Lock()
		vids := append([]*VideoJob{}, store.Videos...)
		store.mu.Unlock()
		out := []map[string]interface{}{}
		for _, v := range vids {
			if v.Status == "completed" && v.RenderID != "" && v.LocalPath == "" {
				go videoPersist(v.ID)
			}
			// recoverable states: still running, or timed out while upstream
			// may have finished long ago. Recover in the background so listing
			// 25 stuck jobs does not serialize dozens of upstream calls.
			if v.Status == "running" || v.Status == "timeout" {
				vid := v.ID
				go videoGetResult(vid)
			}
			out = append(out, map[string]interface{}{"id": v.ID, "projectId": v.ProjectID, "prompt": v.Prompt, "model": v.Model, "params": v.Params, "inputs": v.Inputs, "status": v.Status, "progress": v.Progress, "url": v.URL, "error": v.Error, "createdAt": v.CreatedAt, "creditsHeld": v.CreditsHeld, "chargedCredits": v.Charged, "localPath": v.LocalPath, "fileSize": v.FileSize})
		}
		setJSON(w, 200, out)
		return
	}

	if p == "/api/logs" {
		logMu.Lock()
		lines := append([]LogEntry{}, logLines...)
		logMu.Unlock()
		if len(lines) > 300 {
			lines = lines[len(lines)-300:]
		}
		setJSON(w, 200, lines)
		return
	}

	// calllog?4 ?
	if p == "/api/call-logs" {
		callLogsMu.Lock()
		out := append([]*CallLog{}, callLogs...)
		callLogsMu.Unlock()
		// comment
		for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
			out[i], out[j] = out[j], out[i]
		}
		if len(out) > 300 {
			out = out[:300]
		}
		setJSON(w, 200, out)
		return
	}

	// registration job
	if p == "/api/accounts/release-busy" && r.Method == "POST" {
		store.mu.Lock()
		n := 0
		for _, a := range store.Accounts {
			if a.Status == "busy" {
				a.Status = "idle"
				n++
			}
		}
		store.mu.Unlock()
		store.save()
		setJSON(w, 200, map[string]interface{}{"ok": true, "released": n})
		return
	}
	if p == "/api/settings" && r.Method == "POST" {
	body := normalizeBody(readBody(r))
		store.mu.Lock()
		if v, ok := body["defaultModel"].(string); ok {
			store.Settings.DefaultModel = v
		}
		if v, ok := body["roundRobin"].(bool); ok {
			store.Settings.RoundRobin = v
		}
		if v, ok := body["videoRetentionDays"].(float64); ok {
			store.Settings.VideoRetentionDays = int(v)
		}
		if v, ok := body["inspectEnabled"].(bool); ok {
			store.Settings.InspectEnabled = v
		}
		if v, ok := body["inspectIntervalMin"].(float64); ok {
			store.Settings.InspectIntervalMin = int(v)
		}
		if v, ok := body["queueEnabled"].(bool); ok {
			store.Settings.QueueEnabled = v
		}
		if v, ok := body["queueTimeoutSec"].(float64); ok && v >= 5 {
			store.Settings.QueueTimeoutSec = int(v)
		}
		if v, ok := body["maxInflightRenders"].(float64); ok && v >= 0 {
			// 0 = uncapped (default): the upstream render queue is shared with
			// other users, so throttling locally only delays our own output.
			store.Settings.MaxInflightRenders = int(v)
		}
		st := store.Settings
		store.mu.Unlock()
		store.save()
		setJSON(w, 200, st)
		return
	}

	setJSON(w, 404, map[string]interface{}{"error": map[string]string{"message": "no route: " + p}})
}

func errStr(e error) string {
	if e == nil {
		return ""
	}
	return e.Error()
}

func mustJSON(v interface{}) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func randHex(n int) string {
	b := make([]byte, n)
	crypto_rand.Read(b)
	return hex.EncodeToString(b)
}

// comment

//go:embed panel.html
var panelFS embed.FS

// task

func periodic() {
	for {
		time.Sleep(5 * time.Minute)
		store.mu.Lock()
		all := append([]*Account{}, store.Accounts...)
		store.mu.Unlock()
		for _, a := range all {
			if a.Status == "active" || strings.HasPrefix(a.Status, "error") {
				if err := accountRefresh(a); err == nil {
					a.Credits = fetchBalance(a)
				}
			}
		}
		store.save()
	}
}

// main

func main() {
	store.load()
	if f, err := os.OpenFile(filepath.Join(dataDir, "server.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644); err == nil {
		logFile = f
		if st, err := f.Stat(); err == nil {
			logFileBytes = st.Size()
		}
	}
	go periodic()
	go cleanupLoop()
	go inspectLoop()
	go rlSweep()

	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		store.mu.Lock()
		accs := len(store.Accounts)
		vids := len(store.Videos)
		store.mu.Unlock()
		setJSON(w, 200, map[string]interface{}{
			"status":   "ok",
			"accounts": accs,
			"videos":   vids,
			"uptime_s": int64(time.Since(startedAt).Seconds()),
		})
	})

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" || r.URL.Path == "/index.html" {
			raw, _ := panelFS.ReadFile("panel.html")
			html := strings.ReplaceAll(string(raw), "__MEDIA_TOKEN__", mediaToken)
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			w.Write([]byte(html))
			return
		}
		if strings.HasPrefix(r.URL.Path, "/media/") {
			handleMedia(w, r)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/api/") || strings.HasPrefix(r.URL.Path, "/v1/") {
			handleAPI(w, r)
			return
		}
		setJSON(w, 404, map[string]interface{}{"error": "not found"})
	})

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	doLog("info", "infinall-proxy (go) listening", map[string]interface{}{"port": port, "dataDir": dataDir})
	fmt.Println("infinall-proxy (go) on :" + port)

	// graceful shutdown on SIGTERM/SIGINT
	idleClosed := make(chan struct{})
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		doLog("info", "shutting down", nil)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
		close(idleClosed)
	}()

	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		doLog("error", "listen fail", map[string]interface{}{"err": err.Error()})
		os.Exit(1)
	}
	<-idleClosed
	store.save()
	doLog("info", "stopped", nil)
}

var startedAt = time.Now()

// mediaToken authorises /media reads without exposing the admin password.
// Rotates on every restart.
var mediaToken = randHex(24)

