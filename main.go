// File: main.go
package main

import (
	"bytes"
	"compress/flate"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/joho/godotenv"
	"gopkg.in/yaml.v3"

	// Databento
	dbn "github.com/NimbleMarkets/dbn-go"
	dbnlive "github.com/NimbleMarkets/dbn-go/live"
)

/* ====================
   Config & Inputs
   ==================== */

type WatchEntry struct {
	Symbol string `yaml:"symbol"`
	Name   string `yaml:"name,omitempty"`
}

type AppConfig struct {
	Port                 int    `yaml:"port"`
	Dataset              string `yaml:"dataset"`
	SoundFile            string `yaml:"sound_file"`
	HistoryLimit         int    `yaml:"history_limit"`
	MiniChartLookbackMin int    `yaml:"mini_chart_lookback_min"`
}

type WatchlistFile struct {
	Watchlist []WatchEntry `yaml:"watchlist"`
}

func loadYAML(path string, out any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return yaml.Unmarshal(b, out)
}

func mustET() *time.Location {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		log.Printf("tz load failed (%v); using UTC", err)
		return time.UTC
	}
	return loc
}

/* ====================
   Sessions
   ==================== */

type SessionType string

const (
	SessionPre SessionType = "pre" // 04:00–20:00
	SessionRTH SessionType = "rth" // 09:30–20:00
)

func sessionBounds(et *time.Location, date time.Time, sess SessionType) (startET, endET time.Time) {
	y, m, d := date.In(et).Date()
	// actually start a minute 01 so as to skip the crazyness of 0
	startH, startM := 4, 1
	if sess == SessionRTH {
		startH, startM = 9, 30
	}
	startET = time.Date(y, m, d, startH, startM, 0, 0, et)
	endET = time.Date(y, m, d, 20, 0, 0, 0, et)
	return
}

func etClock(ts time.Time) string { // "HH:MM:SS ET"
	return ts.Format("15:04:05") + " ET"
}

/* ====================
   UI messages
   ==================== */

type statusMsg struct {
	Type  string `json:"type"` // "status"
	Level string `json:"level"`
	Text  string `json:"text"`
}

type alertMsg struct {
	Type   string  `json:"type"`   // "alert"
	Kind   string  `json:"kind"`   // "lod" | "hod"
	Time   string  `json:"time"`   // "HH:MM:SS ET"
	Sym    string  `json:"sym"`
	Name   string  `json:"name,omitempty"`
	Price  float64 `json:"price"`
	TSUnix int64   `json:"ts_unix"` // ms since epoch for ET instant
}

type historyMsg struct {
	Type   string     `json:"type"` // "history"
	Alerts []alertMsg `json:"alerts"`
}

type controlMsg struct {
	Type   string `json:"type"`   // "control"
	Action string `json:"action"` // "pause" | "resume"
}

/* ====================
   Websocket hub
   ==================== */

var wsUpgrader = websocket.Upgrader{
	CheckOrigin:       func(*http.Request) bool { return true },
	EnableCompression: true,
}

type client struct {
	c      *websocket.Conn
	out    chan any
	done   chan struct{}
	paused atomic.Bool
}

type hub struct {
	mu      sync.RWMutex
	clients map[*client]struct{}
	history []alertMsg
	limit   int
}

func newHub(limit int) *hub {
	return &hub{
		clients: make(map[*client]struct{}),
		history: make([]alertMsg, 0, limit),
		limit:   limit,
	}
}
func (h *hub) addHistory(a alertMsg) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.history = append(h.history, a) // keep oldest->newest
	if h.limit > 0 && len(h.history) > h.limit {
		h.history = h.history[len(h.history)-h.limit:]
	}
}
func (h *hub) getHistoryOldestFirst() []alertMsg {
	h.mu.RLock()
	defer h.mu.RUnlock()
	cp := make([]alertMsg, len(h.history))
	copy(cp, h.history)
	return cp
}
func (h *hub) resetHistory() {
	h.mu.Lock()
	h.history = h.history[:0]
	h.mu.Unlock()
}
func (h *hub) broadcast(v any) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for c := range h.clients {
		select { case c.out <- v: default: }
	}
}
func (h *hub) serveWS(w http.ResponseWriter, r *http.Request) {
	conn, err := wsUpgrader.Upgrade(w, r, nil)
	if err != nil { return }
	defer conn.Close()
	conn.EnableWriteCompression(true)
	_ = conn.SetCompressionLevel(flate.BestSpeed)

	cl := &client{ c: conn, out: make(chan any, 256), done: make(chan struct{}) }
	cl.paused.Store(false)

	// register client
	h.mu.Lock()
	h.clients[cl] = struct{}{}
	h.mu.Unlock()

	// single writer goroutine
	go func() {
		ping := time.NewTicker(45 * time.Second); defer ping.Stop()
		for {
			select {
			case v := <-cl.out:
				// While paused, only forward status updates; drop alerts/history.
				if cl.paused.Load() {
					if _, ok := v.(statusMsg); !ok {
						continue
					}
				}
				_ = conn.WriteJSON(v)
			case <-ping.C:
				_ = conn.WriteMessage(websocket.PingMessage, nil)
			case <-cl.done:
				return
			}
		}
	}()

	// queue initial messages via out channel (avoid multiple writers)
	select { case cl.out <- statusMsg{Type: "status", Level: "info", Text: "Connected"}: default: }
	hist := h.getHistoryOldestFirst()
	if len(hist) > 0 {
		select { case cl.out <- historyMsg{Type: "history", Alerts: hist}: default: }
	}

	// reader
	_ = conn.SetReadDeadline(time.Now().Add(90 * time.Second))
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(90 * time.Second))
		return nil
	})
	for {
		mt, data, err := conn.ReadMessage()
		if err != nil { break }
		if mt == websocket.TextMessage {
			var ctrl controlMsg
			if err := json.Unmarshal(data, &ctrl); err == nil && ctrl.Type == "control" {
				switch strings.ToLower(ctrl.Action) {
				case "pause":
					cl.paused.Store(true)
					// Ack via writer goroutine
					select { case cl.out <- statusMsg{Type: "status", Level: "info", Text: "Paused (this tab)"}: default: }
				case "resume":
					cl.paused.Store(false)
					select { case cl.out <- statusMsg{Type: "status", Level: "success", Text: "Resumed (this tab)"}: default: }
				}
			}
		}
	}
	close(cl.done)
	h.mu.Lock()
	delete(h.clients, cl)
	h.mu.Unlock()
}

/* ====================
   Extremes + minute bars
   ==================== */

type instrumentState struct {
	Symbol      string
	Name        string
	LOD         float64
	HOD         float64
	AlertedLow  float64
	AlertedHigh float64
	InstrID     uint32
}

type oneMinBar struct {
	TsET time.Time
	O, H, L, C float64
	V          uint64
}

type barStore struct {
	mu      sync.RWMutex
	byInstr map[uint32][]oneMinBar
	et      *time.Location
}

func newBarStore(et *time.Location) *barStore {
	return &barStore{
		byInstr: make(map[uint32][]oneMinBar),
		et:      et,
	}
}
func (bs *barStore) reset() {
	bs.mu.Lock()
	bs.byInstr = make(map[uint32][]oneMinBar)
	bs.mu.Unlock()
}
func (bs *barStore) addOhlcv(instr uint32, bar *dbn.OhlcvMsg) {
	t := dbn.TimestampToTime(bar.Header.TsEvent).In(bs.et)
	ob := oneMinBar{
		TsET: t,
		O:    dbn.Fixed9ToFloat64(bar.Open),
		H:    dbn.Fixed9ToFloat64(bar.High),
		L:    dbn.Fixed9ToFloat64(bar.Low),
		C:    dbn.Fixed9ToFloat64(bar.Close),
		V:    uint64(bar.Volume),
	}
	bs.mu.Lock()
	slice := bs.byInstr[instr]
	slice = append(slice, ob)
	if len(slice) > 1200 {
		slice = slice[len(slice)-1200:]
	}
	bs.byInstr[instr] = slice
	bs.mu.Unlock()
}

// In barStore
func (bs *barStore) addTick(instr uint32, price float64, ts time.Time) {
	t := ts.In(bs.et)
	minute := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), 0, 0, bs.et)

	bs.mu.Lock()
	defer bs.mu.Unlock()
	slice := bs.byInstr[instr]
	if n := len(slice); n > 0 && slice[n-1].TsET.Equal(minute) {
		b := &slice[n-1]
		if price > b.H { b.H = price }
		if price < b.L { b.L = price }
		b.C = price
		return
	}
	// start a new minute bar
	ob := oneMinBar{TsET: minute, O: price, H: price, L: price, C: price}
	slice = append(slice, ob)
	if len(slice) > 1200 {
		slice = slice[len(slice)-1200:]
	}
	bs.byInstr[instr] = slice
}

type odEngine struct {
	mu            sync.RWMutex
	byInstr       map[uint32]*instrumentState
	bySymbol      map[string]*instrumentState
	allowed       map[string]struct{} // live gating for hot-reload
	et            *time.Location
	startET       time.Time
	endET         time.Time
	alertsAfterET time.Time // suppress alerts before this ET
	h             *hub
	eps           float64
}

func newOdEngine(h *hub, et *time.Location, startET, endET, alertsAfterET time.Time) *odEngine {
	return &odEngine{
		byInstr:       make(map[uint32]*instrumentState),
		bySymbol:      make(map[string]*instrumentState),
		allowed:       make(map[string]struct{}),
		et:            et,
		alertsAfterET: alertsAfterET,
		startET:       startET,
		endET:         endET,
		h:             h,
		eps:           1e-9,
	}
}

func (e *odEngine) setAllowed(symbols []string) {
	m := make(map[string]struct{}, len(symbols))
	for _, s := range symbols {
		ss := strings.ToUpper(strings.TrimSpace(s))
		if ss != "" {
			m[ss] = struct{}{}
		}
	}
	e.mu.Lock()
	e.allowed = m
	e.mu.Unlock()
}

func (e *odEngine) upsertSymbol(instr uint32, sym, name string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	sym = strings.ToUpper(strings.TrimSpace(sym))
	st, ok := e.byInstr[instr]
	if !ok {
		st = &instrumentState{
			Symbol:  sym,
			Name:    name,
			LOD:     math.Inf(1),
			HOD:     math.Inf(-1),
			InstrID: instr,
		}
		e.byInstr[instr] = st
		e.bySymbol[sym] = st
	} else {
		st.Symbol = sym
		if st.Name == "" && name != "" {
			st.Name = name
		}
	}
}

func (e *odEngine) baselineFromBar(instr uint32, bar *dbn.OhlcvMsg) {
	ts := dbn.TimestampToTime(bar.Header.TsEvent).In(e.et)
	if ts.Before(e.startET) || ts.After(e.endET) {
		return
	}
	low := dbn.Fixed9ToFloat64(bar.Low)
	high := dbn.Fixed9ToFloat64(bar.High)

	e.mu.Lock()
	defer e.mu.Unlock()
	st := e.byInstr[instr]
	if st == nil {
		return
	}
	if _, ok := e.allowed[st.Symbol]; !ok {
		return // gate by allowed set
	}

	if low < st.LOD {
		st.LOD = low
	}
	if high > st.HOD {
		st.HOD = high
	}
}

func (e *odEngine) trade(instr uint32, price float64, tsET time.Time) {
	if tsET.Before(e.startET) || tsET.After(e.endET) {
		return
	}

	e.mu.Lock()
	st := e.byInstr[instr]
	if st == nil {
		e.mu.Unlock()
		return
	}
	if _, ok := e.allowed[st.Symbol]; !ok {
		e.mu.Unlock()
		return
	}

	// Suppress alerts for historical/backfill data prior to Start time
	if tsET.Before(e.alertsAfterET) {
		// keep tracking correct in the background
		if price < st.LOD-e.eps {
			st.LOD = price
		}
		if price > st.HOD+e.eps {
			st.HOD = price
		}
		e.mu.Unlock()
		return
	}

	// initialize on first trade after session start (no alerts)
	if math.IsInf(st.LOD, 1) && math.IsInf(st.HOD, -1) {
		st.LOD = price
		st.HOD = price
		e.mu.Unlock()
		return
	}

	// LOD?
	if price < st.LOD-e.eps {
		st.LOD = price
		if st.AlertedLow == 0 || price < st.AlertedLow-e.eps {
			st.AlertedLow = price
			msg := alertMsg{
				Type:   "alert",
				Kind:   "lod",
				Time:   etClock(tsET),
				Sym:    st.Symbol,
				Name:   st.Name,
				Price:  price,
				TSUnix: tsET.UnixNano() / int64(time.Millisecond),
			}
			e.h.addHistory(msg)
			e.mu.Unlock()
			e.h.broadcast(msg)
			return
		}
	}

	// HOD?
	if price > st.HOD+e.eps {
		st.HOD = price
		if st.AlertedHigh == 0 || price > st.AlertedHigh+e.eps {
			st.AlertedHigh = price
			msg := alertMsg{
				Type:   "alert",
				Kind:   "hod",
				Time:   etClock(tsET),
				Sym:    st.Symbol,
				Name:   st.Name,
				Price:  price,
				TSUnix: tsET.UnixNano() / int64(time.Millisecond),
			}
			e.h.addHistory(msg)
			e.mu.Unlock()
			e.h.broadcast(msg)
			return
		}
	}

	e.mu.Unlock()
}

/* ====================
   5‑minute aggregation (for mini‑charts)
   ==================== */

type fiveBar struct {
	Time  int64   `json:"time"` // epoch seconds for Lightweight Charts
	Open  float64 `json:"open"`
	High  float64 `json:"high"`
	Low   float64 `json:"low"`
	Close float64 `json:"close"`
}

func floorTo5m(t time.Time) time.Time {
	m := t.Minute()
	b := (m / 5) * 5
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), b, 0, 0, t.Location())
}

func agg5m(slice []oneMinBar, fromET, toET time.Time) []fiveBar {
	if len(slice) == 0 || !fromET.Before(toET) {
		return []fiveBar{}
	}
	type bucket struct{ o, h, l, c float64; ok bool }
	bmap := make(map[int64]*bucket)
	var keys []int64
	for _, m := range slice {
		if m.TsET.Before(fromET) || m.TsET.After(toET) {
			continue
		}
		start5 := floorTo5m(m.TsET)
		sec := start5.Unix()
		b := bmap[sec]
		if b == nil {
			b = &bucket{o: m.O, h: m.H, l: m.L, c: m.C, ok: true}
			bmap[sec] = b
			keys = append(keys, sec)
			continue
		}
		if m.H > b.h {
			b.h = m.H
		}
		if m.L < b.l {
			b.l = m.L
		}
		b.c = m.C
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	if len(keys) == 0 {
		return []fiveBar{}
	}
	out := make([]fiveBar, 0, len(keys))
	for _, k := range keys {
		b := bmap[k]
		if !b.ok {
			continue
		}
		out = append(out, fiveBar{Time: k, Open: b.o, High: b.h, Low: b.l, Close: b.c})
	}
	return out
}

/* ====================
   Stream manager
   ==================== */

type streamMode string

const (
	modeStopped streamMode = "stopped"
	modeRunning streamMode = "running"
)

type streamManager struct {
	mu      sync.Mutex
	apiKey  string
	dataset string
	symbols []string
	names   map[string]string
	et      *time.Location
	h       *hub
	debug   bool

	// runtime
	client *dbnlive.LiveClient
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mode    streamMode
	session SessionType
	dateET  time.Time
	startET time.Time
	endET   time.Time
	engine  *odEngine
	bars    *barStore
}

func newStreamManager(apiKey, dataset string, symbols []string, names map[string]string, et *time.Location, h *hub, debug bool) *streamManager {
	return &streamManager{
		apiKey:  apiKey,
		dataset: dataset,
		symbols: symbols,
		names:   names,
		et:      et,
		h:       h,
		debug:   debug,
		mode:    modeStopped,
		bars:    newBarStore(et),
	}
}
func (m *streamManager) Status() (running bool, session SessionType, date time.Time, startET, endET time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.client != nil, m.session, m.dateET, m.startET, m.endET
}

func (m *streamManager) Stop() {
	m.mu.Lock()
	cancel := m.cancel
	client := m.client
	m.cancel = nil
	m.client = nil
	m.mode = modeStopped
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if client != nil {
		_ = client.Stop()
	}
	m.wg.Wait()
	m.h.broadcast(statusMsg{Type: "status", Level: "info", Text: "Stopped"})
}

// ReloadWatchlist applies a new symbol set live.
// - Adds live subscriptions for new symbols.
// - Updates engine gating to ignore removed symbols.
func (m *streamManager) ReloadWatchlist(newSymbols []string, newNames map[string]string) (added, removed, kept []string, err error) {
	// Normalize inputs
	normalize := func(ss []string) []string {
		out := make([]string, 0, len(ss))
		seen := make(map[string]struct{}, len(ss))
		for _, s := range ss {
			u := strings.ToUpper(strings.TrimSpace(s))
			if u == "" {
				continue
			}
			if _, ok := seen[u]; ok {
				continue
			}
			seen[u] = struct{}{}
			out = append(out, u)
		}
		return out
	}
	newSymbols = normalize(newSymbols)

	// Snapshot current state
	m.mu.Lock()
	oldSymbols := append([]string(nil), m.symbols...)
	m.symbols = newSymbols
	m.names = newNames
	engine := m.engine
	client := m.client
	start := m.startET
	m.mu.Unlock()

	// Diff sets
	oldSet := make(map[string]struct{}, len(oldSymbols))
	for _, s := range oldSymbols {
		oldSet[s] = struct{}{}
	}
	newSet := make(map[string]struct{}, len(newSymbols))
	for _, s := range newSymbols {
		newSet[s] = struct{}{}
	}

	for s := range newSet {
		if _, ok := oldSet[s]; ok {
			kept = append(kept, s)
		} else {
			added = append(added, s)
		}
	}
	for s := range oldSet {
		if _, ok := newSet[s]; !ok {
			removed = append(removed, s)
		}
	}

	// Update engine gating first (block removed immediately; allow new)
	if engine != nil {
		engine.setAllowed(newSymbols)
	}

	// Subscribe new symbols live (if streaming)
	if client != nil && len(added) > 0 {
		stype, sterr := dbn.STypeFromString("raw_symbol")
		if sterr != nil {
			err = sterr
		} else {
			reqBars := dbnlive.SubscriptionRequestMsg{
				Schema:  "ohlcv-1m",
				Symbols: added,
				StypeIn: stype,
				Start:   start.UTC(),
			}
			if e1 := client.Subscribe(reqBars); e1 != nil {
				err = fmt.Errorf("subscribe bars failed: %w", e1)
			}
			reqTrades := dbnlive.SubscriptionRequestMsg{
				Schema:  "trades",
				Symbols: added,
				StypeIn: stype,
				Start:   start.UTC(),
			}
			if e2 := client.Subscribe(reqTrades); e2 != nil {
				if err != nil {
					err = fmt.Errorf("%v; subscribe trades failed: %w", err, e2)
				} else {
					err = fmt.Errorf("subscribe trades failed: %w", e2)
				}
			}
		}
	}

	// Notify UI
	m.h.broadcast(statusMsg{
		Type:  "status",
		Level: "success",
		Text:  fmt.Sprintf("Watchlist reloaded: +%d / -%d (kept %d)", len(added), len(removed), len(kept)),
	})
	return
}

func (m *streamManager) Start(dateStr string, sess SessionType) error {
	// parse date (YYYY-MM-DD or YYYYMMDD)
	dateStr = strings.ReplaceAll(strings.TrimSpace(dateStr), "-", "")
	if len(dateStr) != 8 {
		return fmt.Errorf("bad date")
	}
	yr := atoi(dateStr[0:4])
	mo := atoi(dateStr[4:6])
	da := atoi(dateStr[6:8])
	dt := time.Date(yr, time.Month(mo), da, 0, 0, 0, 0, m.et)

	start, end := sessionBounds(m.et, dt, sess)

	// stop existing
	m.Stop()

	// new client
	lcfg := dbnlive.LiveConfig{}
	_ = lcfg.SetFromEnv()
	lcfg.Dataset = m.dataset
	client, err := dbnlive.NewLiveClient(lcfg)
	if err != nil {
		return err
	}
	if sessionID, err := client.Authenticate(m.apiKey); err != nil {
		return err
	} else if m.debug {
		log.Printf("[DBN] authenticated. session=%s dataset=%s", sessionID, m.dataset)
	}
	stype, err := dbn.STypeFromString("raw_symbol")
	if err != nil {
		return err
	}

	// engine + bars
	m.bars.reset()
	nowET := time.Now().In(m.et) // alerts are suppressed before this instant
	engine := newOdEngine(m.h, m.et, start, end, nowET)
	engine.setAllowed(m.symbols) // initial allowed set

	// subs: 1m bars from session start, trades from session start
	subBars := dbnlive.SubscriptionRequestMsg{
		Schema:  "ohlcv-1m",
		Symbols: m.symbols,
		StypeIn: stype,
		Start:   start.UTC(),
	}
	if err := client.Subscribe(subBars); err != nil {
		_ = client.Stop()
		return err
	}
	// NOTE: orbscanner drives “actual prints” off tick‑level updates.
	// Here we accept either MBP0 or TradeMsg depending on gateway/dataset.
	subTrades := dbnlive.SubscriptionRequestMsg{
		Schema:  "trades",
		Symbols: m.symbols,
		StypeIn: stype,
		Start:   start.UTC(),
	}
	if err := client.Subscribe(subTrades); err != nil {
		_ = client.Stop()
		return err
	}
	if err := client.Start(); err != nil {
		_ = client.Stop()
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())

	// record runtime
	m.mu.Lock()
	m.client = client
	m.cancel = cancel
	m.mode = modeRunning
	m.session = sess
	m.dateET = dt
	m.startET = start
	m.endET = end
	m.engine = engine
	m.mu.Unlock()

	// announce + clear history
	label := map[SessionType]string{SessionPre: "Pre‑market", SessionRTH: "RTH"}[sess]
	m.h.resetHistory()
	m.h.broadcast(statusMsg{
		Type: "status", Level: "success",
		Text: fmt.Sprintf("%s started (%s–%s ET)", label, start.Format("15:04"), end.Format("15:04")),
	})

	// scanner loop (EOF‑safe + rich diagnostics)
	m.wg.Add(1)
	go func(clientForThisRun *dbnlive.LiveClient) {
		defer m.wg.Done()
		sc := clientForThisRun.GetDbnScanner()
		if sc == nil {
			return
		}
		defer func() {
			_ = clientForThisRun.Stop()
			m.mu.Lock()
			if m.client == clientForThisRun {
				m.client = nil
				m.cancel = nil
				m.mode = modeStopped
			}
			m.mu.Unlock()
			m.h.broadcast(statusMsg{Type: "status", Level: "info", Text: "Stream ended"})
		}()

		// rolling stats + rate‑limited error logs
		var nBars, nMbp0, nMaps, nSystem, nErr int64
		var lastET time.Time
		errGate := time.Time{}
		backoff := 200 * time.Millisecond
		if m.debug {
			log.Printf("[DBN] subscriptions: bars=%v trades=%v start=%s ET",
				len(m.symbols), len(m.symbols), start.Format("2006-01-02 15:04:05"))
		}
		statsTicker := time.NewTicker(10 * time.Second)
		defer statsTicker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-statsTicker.C:
				if m.debug {
					lt := "-"
					if !lastET.IsZero() {
						lt = etClock(lastET)
					}
					log.Printf("[DBN] stats: maps=%d bars=%d mbp0=%d system=%d errs=%d last=%s",
						nMaps, nBars, nMbp0, nSystem, nErr, lt)
				}
			default:
			}
			if !sc.Next() {
				// Back‑off on EOF/temporary conditions to avoid log spam & hot loop.
				if ctx.Err() != nil {
					return
				}
				if err := sc.Error(); err != nil && !errors.Is(err, context.Canceled) {
					nErr++
					now := time.Now()
					if now.Sub(errGate) > 2*time.Second {
						errGate = now
						if errors.Is(err, io.EOF) {
							log.Printf("[DBN] scanner: EOF (no data). Backing off %s…", backoff)
						} else {
							log.Printf("[DBN] scanner error: %v (backoff %s)", err, backoff)
						}
					}
				}
				time.Sleep(backoff)
				continue
			}
			hdr, err := sc.GetLastHeader()
			if err != nil {
				nErr++
				continue
			}
			switch hdr.RType {

			case (&dbn.SymbolMappingMsg{}).RType():
				sm, err := sc.DecodeSymbolMappingMsg()
				if err != nil {
					continue
				}
				nMaps++
				inSym  := strings.ToUpper(strings.TrimSpace(sm.StypeInSymbol))
				outSym := strings.ToUpper(strings.TrimSpace(sm.StypeOutSymbol))
				sym := inSym
				if sym == "" { // defensive fallback
					sym = outSym
				}
				name := m.names[sym]
				engine.upsertSymbol(sm.Header.InstrumentID, sym, name)
				if m.debug {
					log.Printf("[MAP] map in=%q out=%q -> instr=%d", inSym, outSym, sm.Header.InstrumentID)
				}

			case (&dbn.OhlcvMsg{}).RType():
				bar, err := dbn.DbnScannerDecode[dbn.OhlcvMsg](sc)
				if err != nil {
					continue
				}
				nBars++
				engine.baselineFromBar(bar.Header.InstrumentID, bar)
				m.bars.addOhlcv(bar.Header.InstrumentID, bar)
				if m.debug {
					lastET = dbn.TimestampToTime(bar.Header.TsEvent).In(m.et)
				}

			// --- IMPORTANT: tick stream used for actual breaks (orbscanner approach) ---
			case dbn.RType_Mbp0:
				mbp, err := dbn.DbnScannerDecode[dbn.Mbp0Msg](sc)
				if err != nil {
					continue
				}
				tsET := dbn.TimestampToTime(mbp.Header.TsEvent).In(m.et)
				px := dbn.Fixed9ToFloat64(mbp.Price)
				nMbp0++
				lastET = tsET
				engine.trade(mbp.Header.InstrumentID, px, tsET)

				// NEW: drive 1‑minute bars off ticks so charts render instantly
				m.bars.addTick(mbp.Header.InstrumentID, px, tsET)

			// No TradeMsg fallback: we stick to MBP0 like orbscanner.

			case dbn.RType_System:
				nSystem++
				b := sc.GetLastRecord()
				n := len(b)
				tsET := dbn.TimestampToTime(hdr.TsEvent).In(m.et)
				const rheaderSize = 16
				var code uint8
				var msg string
				if n >= rheaderSize+1 {
					code = b[n-1]
					msg = string(dbn.TrimNullBytes(b[rheaderSize : n-1]))
				}
				switch code {
				case 1:
					if m.debug { log.Printf("[ACK] %s @ %s ET", msg, etClock(tsET)) }
				case 0, 4:
					if m.debug { /* heartbeat / end-of-interval */ }
				default:
					if m.debug { log.Printf("[SYSTEM] code=%d msg=%q @ %s ET", code, msg, etClock(tsET)) }
				}

			default:
				// ignore others
			}
		}
	}(client)

	return nil
}

/* ====================
   HTTP serving
   ==================== */

func serveStatic(mux *http.ServeMux, webDir string, soundPath string) {
	abs, _ := filepath.Abs(webDir)
	log.Printf("Serving static from %s", abs)

	// index (no-cache)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		http.ServeFile(w, r, filepath.Join(webDir, "index.html"))
	})
	// assets (cache a bit)
	fs := http.FileServer(http.Dir(webDir))
	mux.Handle("/assets/", http.StripPrefix("/assets/", fs))

	// serve more-news page
	mux.HandleFunc("/news.html", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		http.ServeFile(w, r, filepath.Join(webDir, "news.html"))
	})

	// alert sound → always available under /alert.mp3
	mux.HandleFunc("/alert.mp3", func(w http.ResponseWriter, r *http.Request) {
		if soundPath == "" {
			http.NotFound(w, r)
			return
		}
		http.ServeFile(w, r, soundPath)
	})
}

/* ====================
   News & SEC helpers
   ==================== */

type NewsItem struct {
	Title     string `json:"title"`
	Source    string `json:"source"`
	URL       string `json:"url"`
	Published string `json:"published"`
}

type SecFiling struct {
	FiledAt             string `json:"filedAt"`
	FormType            string `json:"formType"`
	Description         string `json:"description"`
	CompanyName         string `json:"companyName"`
	LinkToFilingDetails string `json:"linkToFilingDetails"`
}

func nextDayStr(dateStr string) string {
	t, err := time.Parse("2006-01-02", dateStr)
	if err != nil {
		return dateStr
	}
	return t.Add(24 * time.Hour).Format("2006-01-02")
}

func priorOpenDayStr(dateStr string) string {
	// Monday → Friday; otherwise previous weekday
	t, err := time.Parse("2006-01-02", dateStr)
	if err != nil {
		return dateStr
	}
	switch t.Weekday() {
	case time.Monday:
		return t.AddDate(0, 0, -3).Format("2006-01-02")
	default:
		return t.AddDate(0, 0, -1).Format("2006-01-02")
	}
}

func parseRFC3339Maybe(s string) time.Time {
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t
	}
	if t, err := time.Parse("2006-01-02 15:04:05", s); err == nil {
		return t
	}
	return time.Time{}
}

// Shared short-timeout HTTP client to avoid handler hangs
var httpClient = &http.Client{Timeout: 8 * time.Second}

func fetchPolygonNews(polygonKey, ticker, fromDate, toDateIncl string) []NewsItem {
	if polygonKey == "" {
		return nil
	}
	toLt := nextDayStr(toDateIncl)
	u := fmt.Sprintf(
		"https://api.polygon.io/v2/reference/news?ticker=%s&published_utc.gte=%s&published_utc.lt=%s&limit=50&sort=published_utc.desc&apiKey=%s",
		ticker, fromDate, toLt, polygonKey,
	)
	resp, err := httpClient.Get(u)
	if err != nil || resp.StatusCode != http.StatusOK {
		if resp != nil {
			_ = resp.Body.Close()
		}
		return nil
	}
	defer resp.Body.Close()
	var pr struct {
		Results []map[string]any `json:"results"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&pr); err != nil {
		return nil
	}
	out := make([]NewsItem, 0, len(pr.Results))
	for _, m := range pr.Results {
		title, _ := m["title"].(string)
		url, _ := m["url"].(string)
		pub, _ := m["published_utc"].(string)
		src := ""
		if pubr, ok := m["publisher"].(map[string]any); ok {
			if name, ok := pubr["name"].(string); ok {
				src = name
			}
		}
		if title != "" && url != "" && pub != "" {
			out = append(out, NewsItem{Title: title, Source: src, URL: url, Published: pub})
		}
	}
	return out
}

func fetchFmpNews(fmpKey, ticker, fromDate, toDateIncl string) []NewsItem {
	if fmpKey == "" {
		return nil
	}
	u := fmt.Sprintf(
		"https://financialmodelingprep.com/api/v3/stock_news?tickers=%s&from=%s&to=%s&limit=50&apikey=%s",
		ticker, fromDate, toDateIncl, fmpKey,
	)
	resp, err := httpClient.Get(u)
	if err != nil || resp.StatusCode != http.StatusOK {
		if resp != nil {
			_ = resp.Body.Close()
		}
		return nil
	}
	defer resp.Body.Close()
	var arr []map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&arr); err != nil {
		return nil
	}
	out := make([]NewsItem, 0, len(arr))
	for _, m := range arr {
		title, _ := m["title"].(string)
		url, _ := m["url"].(string)
		pub, _ := m["publishedDate"].(string)
		src, _ := m["site"].(string)
		if title != "" && url != "" && pub != "" {
			out = append(out, NewsItem{Title: title, Source: src, URL: url, Published: pub})
		}
	}
	return out
}

func fetchSecFilings(secKey, ticker, dateStr string) []SecFiling {
	if secKey == "" {
		return nil
	}
	body := map[string]any{
		"query": fmt.Sprintf("ticker:%s AND filedAt:[%s TO %s]", ticker, dateStr, dateStr),
		"from":  "0",
		"size":  "50",
		"sort":  []map[string]map[string]string{{"filedAt": {"order": "desc"}}},
	}
	b, _ := json.Marshal(body)
	req, err := http.NewRequest("POST", "https://api.sec-api.io?token="+secKey, bytes.NewReader(b))
	if err != nil {
		return nil
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		if resp != nil {
			_ = resp.Body.Close()
		}
		return nil
	}
	defer resp.Body.Close()
	var out struct {
		Filings []map[string]any `json:"filings"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil
	}
	results := make([]SecFiling, 0, len(out.Filings))
	for _, f := range out.Filings {
		results = append(results, SecFiling{
			FiledAt:             strField(f, "filedAt"),
			FormType:            strField(f, "formType"),
			Description:         strField(f, "description"),
			CompanyName:         strField(f, "companyName"),
			LinkToFilingDetails: strField(f, "linkToFilingDetails"),
		})
	}
	sort.Slice(results, func(i, j int) bool {
		return parseRFC3339Maybe(results[i].FiledAt).After(parseRFC3339Maybe(results[j].FiledAt))
	})
	return results
}

func strField(m map[string]any, k string) string {
	if v, ok := m[k]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

/* ====================
   main
   ==================== */

func main() {
	// CLI: only a port override
	portOverride := flag.Int("port", 0, "override port in config.yaml")
	flag.Parse()

	// ENV
	_ = godotenv.Load(".env")
	debugEnv := strings.ToLower(strings.TrimSpace(os.Getenv("BREAKWATCH_DEBUG")))
	debug := debugEnv == "1" || debugEnv == "true" || debugEnv == "yes"
	dbKey := strings.TrimSpace(os.Getenv("DATABENTO_API_KEY"))
	if dbKey == "" {
		log.Fatal("DATABENTO_API_KEY is missing (set in .env or environment)")
	}
	polygonKey := strings.TrimSpace(os.Getenv("POLYGON_API_KEY"))
	fmpKey := strings.TrimSpace(os.Getenv("FMP_API_KEY")) // optional
	secKey := strings.TrimSpace(os.Getenv("SEC_API_KEY")) // for SEC filings

	// Load config + watchlist
	var cfg AppConfig
	if err := loadYAML("config.yaml", &cfg); err != nil {
		log.Fatalf("load config.yaml: %v", err)
	}
	var wl WatchlistFile
	if err := loadYAML("watchlist.yaml", &wl); err != nil {
		log.Fatalf("load watchlist.yaml: %v", err)
	}
	if cfg.Port == 0 {
		cfg.Port = 8088
	}
	if *portOverride != 0 {
		cfg.Port = *portOverride
	}
	if cfg.HistoryLimit <= 0 {
		cfg.HistoryLimit = 500
	}
	if cfg.Dataset == "" {
		cfg.Dataset = "EQUS.MINI"
	}
	if cfg.MiniChartLookbackMin <= 0 {
		cfg.MiniChartLookbackMin = 120
	}

	if len(wl.Watchlist) == 0 {
		log.Fatal("watchlist is empty")
	}

	// Normalize initial symbols
	var symbols []string
	nameBySymbol := make(map[string]string)
	seen := make(map[string]struct{})
	for _, w := range wl.Watchlist {
		s := strings.ToUpper(strings.TrimSpace(w.Symbol))
		if s == "" {
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		symbols = append(symbols, s)
		if w.Name != "" {
			nameBySymbol[s] = w.Name
		}
	}

	// Time zone
	et := mustET()

	// Hub + UI server
	h := newHub(cfg.HistoryLimit)
	mux := http.NewServeMux()
	serveStatic(mux, "web", normalizedSoundPath(cfg.SoundFile))
	mux.HandleFunc("/ws", h.serveWS)

	// Stream manager
	mgr := newStreamManager(dbKey, cfg.Dataset, symbols, nameBySymbol, et, h, debug)

	// API: start/stop
	type streamReq struct {
		Mode    string `json:"mode"`              // "start" | "stop"
		Date    string `json:"date,omitempty"`    // YYYY-MM-DD or YYYYMMDD
		Session string `json:"session,omitempty"` // "pre" | "rth"
	}
	type streamResp struct {
		OK     bool   `json:"ok"`
		Status string `json:"status"`
	}
	mux.HandleFunc("/api/stream", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		var req streamReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		switch strings.ToLower(req.Mode) {
		case "stop":
			mgr.Stop()
			_ = json.NewEncoder(w).Encode(streamResp{OK: true, Status: "Stopped"})
		case "start":
			sess := SessionRTH
			if strings.ToLower(strings.TrimSpace(req.Session)) == "pre" {
				sess = SessionPre
			}
			if strings.TrimSpace(req.Date) == "" {
				now := time.Now().In(et)
				req.Date = now.Format("2006-01-02")
			}
			if err := mgr.Start(req.Date, sess); err != nil {
				_ = json.NewEncoder(w).Encode(streamResp{OK: false, Status: "Start failed: " + err.Error()})
				return
			}
			_ = json.NewEncoder(w).Encode(streamResp{OK: true, Status: "Stream starting"})
		default:
			_ = json.NewEncoder(w).Encode(streamResp{OK: false, Status: "Unknown mode"})
		}
	})

	// API: status
	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		running, sess, date, start, end := mgr.Status()
		type status struct {
			Running              bool   `json:"running"`
			Session              string `json:"session"`
			Date                 string `json:"date"`
			StartET              string `json:"startET"`
			EndET                string `json:"endET"`
			Dataset              string `json:"dataset"`
			Port                 int    `json:"port"`
			MiniChartLookbackMin int    `json:"mini_chart_lookback_min"`
		}
		resp := status{
			Running:              running,
			Session:              string(sess),
			Date:                 "",
			StartET:              "",
			EndET:                "",
			Dataset:              cfg.Dataset,
			Port:                 cfg.Port,
			MiniChartLookbackMin: cfg.MiniChartLookbackMin,
		}
		if !date.IsZero() {
			resp.Date = date.Format("2006-01-02")
		}
		if !start.IsZero() {
			resp.StartET = start.Format("15:04")
		}
		if !end.IsZero() {
			resp.EndET = end.Format("15:04")
		}
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(resp)
	})

	// API: clear history
	mux.HandleFunc("/api/clear", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		h.resetHistory()
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	})

	// API: 5m bars for mini‑charts
	// /api/bars?symbol=TSLA&at=<ms>&mins=<windowMins>
	mux.HandleFunc("/api/bars", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		q := r.URL.Query()
		sym := strings.ToUpper(strings.TrimSpace(q.Get("symbol")))
		atms := strings.TrimSpace(q.Get("at"))
		mins := strings.TrimSpace(q.Get("mins"))

		windowMin := cfg.MiniChartLookbackMin
		if windowMin <= 0 {
			windowMin = 120
		}
		if m, err := strconvAtoi(mins); err == nil && m > 0 && m <= 720 {
			windowMin = m
		}

		atUnix, _ := strconvAtoi64(atms)
		atET := time.Unix(0, atUnix*int64(time.Millisecond)).In(et)

		mgr.mu.Lock()
		engine := mgr.engine
		bstore := mgr.bars
		start, end := mgr.startET, mgr.endET
		mgr.mu.Unlock()

		type resp struct {
			OK     bool      `json:"ok"`
			Symbol string    `json:"symbol"`
			Bars   []fiveBar `json:"bars"`
		}
		out := resp{OK: true, Symbol: sym, Bars: []fiveBar{}}

		if engine == nil || bstore == nil {
			_ = json.NewEncoder(w).Encode(out)
			return
		}

		engine.mu.RLock()
		st, ok := engine.bySymbol[sym]
		engine.mu.RUnlock()
		if !ok || st == nil {
			_ = json.NewEncoder(w).Encode(out)
			return
		}

		// Clamp "to" inside the session first, then derive "from".
		to := atET
		if to.After(end) {
			to = end
		}
		if to.Before(start) {
			to = start
		}
		from := to.Add(-time.Duration(windowMin) * time.Minute)
		if from.Before(start) {
			from = start
		}

		bstore.mu.RLock()
		minsSlice := append([]oneMinBar(nil), bstore.byInstr[st.InstrID]...)
		bstore.mu.RUnlock()

		fives := agg5m(minsSlice, from, to)
		if fives == nil {
			fives = []fiveBar{} // never let this become null in JSON
		}
		out.Bars = fives
		_ = json.NewEncoder(w).Encode(out)
	})

	/* === API: news + SEC (for alert cards & more-news page) === */
	mux.HandleFunc("/api/extra", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		q := r.URL.Query()
		ticker := strings.ToUpper(strings.TrimSpace(q.Get("ticker")))
		dateStr := strings.TrimSpace(q.Get("date"))
		if ticker == "" || dateStr == "" {
			http.Error(w, "ticker and date required", http.StatusBadRequest)
			return
		}
		// figure news window
		from := priorOpenDayStr(dateStr)
		to := dateStr

		// fetch
		var news []NewsItem
		n1 := fetchPolygonNews(polygonKey, ticker, from, to)
		news = append(news, n1...)
		n2 := fetchFmpNews(fmpKey, ticker, from, to)
		news = append(news, n2...)
		// dedupe by URL
		uniq := make(map[string]NewsItem)
		for _, n := range news {
			uniq[n.URL] = n
		}
		news = news[:0]
		for _, v := range uniq {
			news = append(news, v)
		}
		sort.Slice(news, func(i, j int) bool {
			return parseRFC3339Maybe(news[i].Published).After(parseRFC3339Maybe(news[j].Published))
		})
		// SEC filings only for day-of-alert
		filings := fetchSecFilings(secKey, ticker, dateStr)

		_ = json.NewEncoder(w).Encode(map[string]any{
			"news":    news,
			"filings": filings,
		})
	})

	/* === API: watchlist hot‑reload === */
	type wlReloadReq struct {
		Path string `json:"path,omitempty"` // optional override path; default "watchlist.yaml"
	}
	type wlReloadResp struct {
		OK      bool     `json:"ok"`
		Status  string   `json:"status"`
		Added   []string `json:"added"`
		Removed []string `json:"removed"`
		Kept    []string `json:"kept"`
	}
	// GET helper: see current symbols
	mux.HandleFunc("/api/watchlist", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			mgr.mu.Lock()
			syms := append([]string(nil), mgr.symbols...)
			mgr.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"symbols": syms})
			return
		}
		http.Error(w, "GET only", http.StatusMethodNotAllowed)
	})
	// POST reload
	mux.HandleFunc("/api/watchlist/reload", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		var req wlReloadReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		path := strings.TrimSpace(req.Path)
		if path == "" {
			path = "watchlist.yaml"
		}

		var wl WatchlistFile
		if err := loadYAML(path, &wl); err != nil {
			_ = json.NewEncoder(w).Encode(wlReloadResp{OK: false, Status: "Reload failed: " + err.Error()})
			return
		}
		if len(wl.Watchlist) == 0 {
			_ = json.NewEncoder(w).Encode(wlReloadResp{OK: false, Status: "Reload ignored: watchlist empty"})
			return
		}
		// Normalize
		var nsymbols []string
		nnames := make(map[string]string)
		seen := make(map[string]struct{})
		for _, wle := range wl.Watchlist {
			s := strings.ToUpper(strings.TrimSpace(wle.Symbol))
			if s == "" {
				continue
			}
			if _, ok := seen[s]; ok {
				continue
			}
			seen[s] = struct{}{}
			nsymbols = append(nsymbols, s)
			if wle.Name != "" {
				nnames[s] = wle.Name
			}
		}
		added, removed, kept, err := mgr.ReloadWatchlist(nsymbols, nnames)
		status := fmt.Sprintf("Watchlist reloaded: +%d / -%d (kept %d)", len(added), len(removed), len(kept))
		if err != nil {
			status += " — with warnings (check server logs)"
		}
		_ = json.NewEncoder(w).Encode(wlReloadResp{
			OK: true, Status: status, Added: added, Removed: removed, Kept: kept,
		})
	})

	// HTTP server
	httpSrv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("UI: http://localhost:%d  (sound: /alert.mp3)", cfg.Port)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("http server: %v", err)
	}
}

/* ====================
   helpers
   ==================== */

func normalizedSoundPath(p string) string {
	if p = strings.TrimSpace(p); p == "" {
		return ""
	}
	if filepath.IsAbs(p) {
		return p
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return p
	}
	return abs
}

// tiny atoi helpers
func atoi(s string) int {
	n := 0
	sign := 1
	for i, r := range s {
		if i == 0 && r == '-' {
			sign = -1
			continue
		}
		if r < '0' || r > '9' {
			return 0
		}
		n = n*10 + int(r-'0')
	}
	return n * sign
}
func strconvAtoi(s string) (int, error) {
	n := 0
	sign := 1
	for i, r := range s {
		if i == 0 && r == '-' {
			sign = -1
			continue
		}
		if r < '0' || r > '9' {
			return 0, fmt.Errorf("bad int")
		}
		n = n*10 + int(r-'0')
	}
	return n * sign, nil
}
func strconvAtoi64(s string) (int64, error) {
	var n int64 = 0
	sign := int64(1)
	for i, r := range s {
		if i == 0 && r == '-' {
			sign = -1
			continue
		}
		if r < '0' || r > '9' {
			return 0, fmt.Errorf("bad int64")
		}
		n = n*10 + int64(r-'0')
	}
	return n * sign, nil
}
