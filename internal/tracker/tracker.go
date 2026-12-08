package tracker

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sort"
	"sync"
	"time"

	"minitorrent/internal/manifest"
)

const (
	maxAnnounceBodyBytes = 64 << 10 // 64 KiB
	maxManifestBytes     = 32 << 20 // 32 MiB: um arquivo de 1 GB tem cerca de 270 KB de manifesto
)

// PeerInfo representa um peer anunciado no enxame de um infohash.
type PeerInfo struct {
	ID       string    `json:"id"`
	Addr     string    `json:"addr"`
	Seed     bool      `json:"seed"`
	Mode     string    `json:"mode,omitempty"`
	LastSeen time.Time `json:"last_seen"`
}

// AnnounceRequest é o payload enviado pelo peer ao tracker.
type AnnounceRequest struct {
	InfoHash string `json:"infohash"`
	ID       string `json:"id"`
	Addr     string `json:"addr"`
	Seed     bool   `json:"seed"`
	Mode     string `json:"mode,omitempty"`  // "", "p2p", "cs"
	Event    string `json:"event,omitempty"` // "", "started", "stopped"
}

// AnnounceResponse é o que o tracker devolve ao peer.
type AnnounceResponse struct {
	Interval   time.Duration `json:"interval"`
	IntervalMs int64         `json:"interval_ms"`
	Peers      []PeerInfo    `json:"peers"`
	Swarms     int           `json:"swarms"` // enxames ativos no tracker (ajuda a perceber manifesto trocado)
}

// Server mantém os enxames ativos em memória e expõe endpoints HTTP.
type Server struct {
	interval time.Duration
	ttl      time.Duration

	mu        sync.Mutex
	swarms    map[string]map[string]PeerInfo // infohash -> peerID -> PeerInfo
	manifests map[string]*manifest.Manifest  // infohash -> manifesto publicado pela semente
}

// NewServer cria um tracker com intervalo de heartbeat e TTL de expiração.
func NewServer(interval, ttl time.Duration) *Server {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	if ttl <= interval {
		ttl = 3 * interval
	}
	return &Server{
		interval:  interval,
		ttl:       ttl,
		swarms:    make(map[string]map[string]PeerInfo),
		manifests: make(map[string]*manifest.Manifest),
	}
}

// pruneExpiredLocked remove peers sem heartbeat além do TTL.
// Convenção em Go: sufixo `Locked` indica que o chamador já segurou `s.mu`.
func (s *Server) pruneExpiredLocked(now time.Time) {
	for ih, peers := range s.swarms {
		for id, p := range peers {
			if now.Sub(p.LastSeen) > s.ttl {
				delete(peers, id)
			}
		}
		if len(peers) == 0 {
			delete(s.swarms, ih)
		}
	}
}

// Announce atualiza o estado de um peer e retorna os peers ativos do enxame
// e quantos enxames o tracker conhece.
func (s *Server) Announce(req AnnounceRequest) ([]PeerInfo, int, error) {
	if req.InfoHash == "" || req.ID == "" {
		return nil, 0, errors.New("infohash e id são obrigatórios")
	}

	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()

	s.pruneExpiredLocked(now)

	peers, ok := s.swarms[req.InfoHash]
	if !ok {
		if req.Event == "stopped" {
			return []PeerInfo{}, len(s.swarms), nil
		}
		peers = make(map[string]PeerInfo)
		s.swarms[req.InfoHash] = peers
	}

	if req.Event == "stopped" {
		if _, ok := peers[req.ID]; ok {
			log.Printf("peer %s saiu do enxame %s", req.ID, short(req.InfoHash))
		}
		delete(peers, req.ID)
		if len(peers) == 0 {
			delete(s.swarms, req.InfoHash)
		}
		return []PeerInfo{}, len(s.swarms), nil
	}

	if req.Addr == "" {
		return nil, 0, errors.New("addr é obrigatório no anúncio")
	}

	old, ok := peers[req.ID]
	if ok && old.Addr != req.Addr {
		// Dois nós com o mesmo id se confundiriam: cada um acharia que o outro
		// é ele mesmo, e a semente recusaria o segundo como "já conectado".
		return nil, 0, fmt.Errorf("id %q já está em uso por %s; escolha outro -id", req.ID, old.Addr)
	}
	if !ok {
		log.Printf("peer %s em %s no enxame %s", req.ID, req.Addr, short(req.InfoHash))
	}
	peers[req.ID] = PeerInfo{
		ID:       req.ID,
		Addr:     req.Addr,
		Seed:     req.Seed,
		Mode:     req.Mode,
		LastSeen: now,
	}

	out := make([]PeerInfo, 0, len(peers))
	for _, p := range peers {
		out = append(out, p)
	}
	return out, len(s.swarms), nil
}

// PublishManifest guarda o manifesto que a semente publica, para que quem vai
// baixar não precise copiar o arquivo .json de uma máquina para outra.
func (s *Server) PublishManifest(m *manifest.Manifest) string {
	ihRaw := m.InfoHash()
	ih := hex.EncodeToString(ihRaw[:])
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.manifests[ih]; !ok {
		log.Printf("manifesto de %s publicado: enxame %s (%d blocos)", m.Name, short(ih), m.NumPieces())
	}
	s.manifests[ih] = m
	return ih
}

// Manifest devolve o manifesto de um infohash. Com infohash vazio, devolve o
// único manifesto publicado (o caso comum: um arquivo sendo distribuído).
func (s *Server) Manifest(infohash string) (*manifest.Manifest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if infohash != "" {
		m, ok := s.manifests[infohash]
		if !ok {
			return nil, fmt.Errorf("nenhum manifesto publicado com infohash %s", infohash)
		}
		return m, nil
	}
	if len(s.manifests) == 0 {
		return nil, errors.New("nenhum manifesto publicado ainda (a semente já está rodando?)")
	}
	ihs := make([]string, 0, len(s.manifests))
	var only *manifest.Manifest
	for ih, m := range s.manifests {
		ihs = append(ihs, ih+" ("+m.Name+")")
		only = m
	}
	if len(ihs) == 1 {
		return only, nil
	}
	sort.Strings(ihs)
	return nil, fmt.Errorf("há %d manifestos publicados; escolha um com -infohash: %v", len(ihs), ihs)
}

// SwarmsSnapshot devolve uma cópia segura dos enxames ativos para inspeção.
func (s *Server) SwarmsSnapshot() map[string][]PeerInfo {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()

	s.pruneExpiredLocked(now)

	snap := make(map[string][]PeerInfo, len(s.swarms))
	for ih, peers := range s.swarms {
		list := make([]PeerInfo, 0, len(peers))
		for _, p := range peers {
			list = append(list, p)
		}
		snap[ih] = list
	}
	return snap
}

func (s *Server) handleAnnounce(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodGet {
		http.Error(w, "método não permitido", http.StatusMethodNotAllowed)
		return
	}

	var req AnnounceRequest
	if r.Method == http.MethodPost {
		r.Body = http.MaxBytesReader(w, r.Body, maxAnnounceBodyBytes)
		defer r.Body.Close()
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "JSON inválido", http.StatusBadRequest)
			return
		}
	} else {
		q := r.URL.Query()
		req = AnnounceRequest{
			InfoHash: q.Get("infohash"),
			ID:       q.Get("id"),
			Addr:     q.Get("addr"),
			Seed:     q.Get("seed") == "1" || q.Get("seed") == "true",
			Mode:     q.Get("mode"),
			Event:    q.Get("event"),
		}
	}

	req.Addr = reachableAddr(req.Addr, r.RemoteAddr)
	peers, swarms, err := s.Announce(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	peers = rewriteLocalPeers(peers, r)

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(AnnounceResponse{
		Interval:   s.interval,
		IntervalMs: s.interval.Milliseconds(),
		Peers:      peers,
		Swarms:     swarms,
	})
}

// reachableAddr troca um ip de loopback ou não especificado (127.0.0.1,
// 0.0.0.0, "") pelo ip de onde o anúncio chegou. Um peer de outra máquina que
// anunciasse 127.0.0.1 seria inalcançável: os outros tentariam conectar em si
// mesmos. Anúncios feitos da própria máquina do tracker ficam como estão.
func reachableAddr(addr, remote string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	rhost, _, err := net.SplitHostPort(remote)
	if err != nil {
		return addr
	}
	rip := net.ParseIP(rhost)
	if rip == nil || rip.IsLoopback() {
		return addr
	}
	ip := net.ParseIP(host)
	if host == "" || (ip != nil && (ip.IsLoopback() || ip.IsUnspecified())) {
		return net.JoinHostPort(rhost, port)
	}
	return addr
}

// rewriteLocalPeers: peers que se registraram da própria máquina do tracker com
// 127.0.0.1 (por exemplo, a semente rodando ao lado dele) são devolvidos a quem
// pergunta de outra máquina com o ip do tracker visto por ela.
func rewriteLocalPeers(peers []PeerInfo, r *http.Request) []PeerInfo {
	rhost, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return peers
	}
	if ip := net.ParseIP(rhost); ip == nil || ip.IsLoopback() {
		return peers
	}
	local, ok := r.Context().Value(http.LocalAddrContextKey).(net.Addr)
	if !ok {
		return peers
	}
	lhost, _, err := net.SplitHostPort(local.String())
	if err != nil {
		return peers
	}
	for i, p := range peers {
		host, port, err := net.SplitHostPort(p.Addr)
		if err != nil {
			continue
		}
		if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
			peers[i].Addr = net.JoinHostPort(lhost, port)
		}
	}
	return peers
}

// handleManifest: POST publica um manifesto (a semente faz isso sozinha);
// GET /manifest?infohash=... devolve o manifesto, e sem infohash devolve o
// único publicado.
func (s *Server) handleManifest(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxManifestBytes))
		if err != nil {
			http.Error(w, "manifesto grande demais ou corpo inválido", http.StatusBadRequest)
			return
		}
		m, err := manifest.Parse(data)
		if err != nil {
			http.Error(w, "manifesto inválido: "+err.Error(), http.StatusBadRequest)
			return
		}
		ih := s.PublishManifest(m)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"infohash": ih})
	case http.MethodGet:
		m, err := s.Manifest(r.URL.Query().Get("infohash"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(m.Canonical())
	default:
		http.Error(w, "método não permitido", http.StatusMethodNotAllowed)
	}
}

func short(ih string) string {
	if len(ih) > 12 {
		return ih[:12]
	}
	return ih
}

func (s *Server) handleSwarms(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "método não permitido", http.StatusMethodNotAllowed)
		return
	}
	snap := s.SwarmsSnapshot()
	for ih, peers := range snap {
		snap[ih] = rewriteLocalPeers(peers, r)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(snap)
}

// Run inicia o servidor HTTP em `addr` e encerra suavemente quando `ctx` é cancelado.
func (s *Server) Run(ctx context.Context, addr string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/announce", s.handleAnnounce)
	mux.HandleFunc("/swarms", s.handleSwarms)
	mux.HandleFunc("/manifest", s.handleManifest)

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("escutar em %s: %w", addr, err)
	}

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		err := srv.Serve(ln)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	log.Printf("tracker ouvindo em %s (interval=%s, ttl=%s)", ln.Addr().String(), s.interval, s.ttl)

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		<-errCh
		return nil
	case err := <-errCh:
		return err
	}
}
