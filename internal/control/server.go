package control

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"regexp"
	"sipbridge/internal/admissionconfig"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	pb "sipbridge/internal/controlpb"
)

const Subprotocol = "sipbridge.control.json.v1"
const ServingMinor = 1
const MaxEnvelope = 1024 * 1024
const LocalChallengeCapability = "sip.local-challenge.v1"
const SubscriptionResetCapability = "sip.subscription-reset.v1"
const BlfNotifyAcceptanceCapability = "sip.blf-notify-acceptance.v1"

var reference = regexp.MustCompile(`^[A-Za-z0-9_.:@+\-]{1,96}$`)

type Config struct {
	Limits                                                                          *admissionconfig.Settings
	Process                                                                         *pb.ProcessRef
	TLS                                                                             *TLSContext
	Authenticator                                                                   Authenticator
	AllowPlain                                                                      bool
	AllowedURIs                                                                     []string
	MaxSessions                                                                     int
	MaxClaims                                                                       int
	HelloTimeout, WriteTimeout, HeartbeatInterval, HeartbeatTimeout, ReloadInterval time.Duration
	OnReloadError                                                                   func(error)
	Capabilities                                                                    []string
	InboundAuthPolicy                                                               *pb.InboundAuthPolicy
	StateAuthority                                                                  *pb.StateAuthority
	StateBackend                                                                    pb.SessionHelloAck_StateBackend
	DialogIDKey                                                                     []byte
	OnMessage                                                                       func(*Peer, *pb.Envelope) error
	OnStatus                                                                        func(*Peer, *pb.SessionStatus) error
	OnDisconnect                                                                    func(*Peer)
	OnApplicationLease                                                              func(context.Context, *pb.ProcessRef, string) (*pb.ApplicationLease, error)
	OnControllerSession                                                             func(context.Context, *Peer, *pb.SessionHello) (*pb.ApplicationLease, error)
	OnControllerRenew                                                               func(context.Context, *Peer) (*pb.ApplicationLease, error)
	OnDiagnostic                                                                    func(Diagnostic)
}

type claim struct {
	principal string
	pending   *session
	epoch     string
	attempt   uint64
	current   *session
	expires   time.Time
}

type Server struct {
	capabilityRelease func(*ApplicationCapability)
	cfg               Config
	baseline          []string
	protocolMinor     uint32
	mu                sync.Mutex
	claims            map[string]*claim
	all               map[*session]struct{}
	attachments       map[string]*session
	slots             chan struct{}
	closed            bool
	http              *http.Server

	rpcCapacityRejected atomic.Uint64
}

func NewServer(cfg Config) (*Server, error) {
	if !validProcess(cfg.Process) {
		return nil, errors.New("control process identity is required")
	}
	if cfg.Authenticator == nil {
		authenticator, err := NewMTLSAuthenticator(cfg.AllowedURIs)
		if err != nil {
			return nil, err
		}
		cfg.Authenticator = authenticator
	}
	if !cfg.Authenticator.Valid() {
		return nil, errors.New("control authentication is unavailable")
	}
	if cfg.TLS == nil && !cfg.AllowPlain || cfg.TLS != nil && cfg.AllowPlain {
		return nil, errors.New("select TLS or explicit plaintext control transport")
	}
	if _, mutual := cfg.Authenticator.(*MTLSAuthenticator); mutual && (cfg.TLS == nil || cfg.TLS.public) {
		return nil, errors.New("mutual TLS authentication requires verified client certificates")
	}
	if _, bearer := cfg.Authenticator.(*BearerAuthenticator); bearer {
		if len(cfg.AllowedURIs) != 0 || cfg.TLS != nil && !cfg.TLS.public {
			return nil, errors.New("bearer authentication requires no client-certificate settings")
		}
	}
	var baseline []string
	var protocolMinor uint32
	switch cfg.StateBackend {
	case pb.SessionHelloAck_STATE_BACKEND_UNSPECIFIED:
		// Standalone session and checkpoint fixtures use minor zero.
	case pb.SessionHelloAck_MEMORY, pb.SessionHelloAck_REDIS:
		protocolMinor = ServingMinor
		baseline = []string{"sip.v1", StateCapability, NativeCompletionCapability, CommandAdmissionCapability,
			CommandBudgetCapability, DialogContinuityCapability, RequestDecisionCapability}
		if cfg.StateBackend == pb.SessionHelloAck_REDIS {
			baseline = append(baseline, DialogSocketCapability, DialogSocketResumeCapability, ControlAttachmentCapability)
		}
		for _, capability := range cfg.Capabilities {
			if capability != LocalChallengeCapability && capability != ReinviteAckCapability && capability != SubscriptionResetCapability &&
				(capability != BlfNotifyAcceptanceCapability || cfg.StateBackend != pb.SessionHelloAck_REDIS) {
				return nil, errors.New("only optional capabilities may be configured for serving")
			}
		}
		if len(cfg.DialogIDKey) < 32 || len(cfg.DialogIDKey) > 1024 {
			return nil, errors.New("serving dialog IDs require an identity key")
		}
		cfg.DialogIDKey = slices.Clone(cfg.DialogIDKey)
	default:
		return nil, errors.New("invalid serving state backend")
	}
	features := append(slices.Clone(cfg.Capabilities), baseline...)
	if cfg.InboundAuthPolicy != nil && !slices.Contains(features, LocalChallengeCapability) {
		return nil, errors.New("initial authentication policy requires local challenge capability")
	}
	if HasStateCapability(features) {
		a := cfg.StateAuthority
		if !slices.Contains(features, "sip.v1") || a == nil || !reference.MatchString(a.Service) || !reference.MatchString(a.Generation) || !reference.MatchString(a.PrimaryId) || a.SchemaVersion == 0 {
			return nil, errors.New("state capability requires a valid state authority")
		}
	}
	if slices.Contains(features, NativeCompletionCapability) &&
		(!HasStateCapability(features) || cfg.StateAuthority.GetSchemaVersion() != 1 || cfg.OnApplicationLease == nil && cfg.OnControllerSession == nil) {
		return nil, errors.New("native completion requires schema 1 and an application lease authority")
	}
	if slices.Contains(features, ControllerReattachCapability) &&
		(!slices.Contains(features, NativeCompletionCapability) || cfg.OnControllerSession == nil || cfg.OnControllerRenew == nil) {
		return nil, errors.New("controller reattach requires session and renewal hooks")
	}
	if slices.Contains(features, DialogSocketResumeCapability) && !slices.Contains(features, DialogSocketCapability) {
		return nil, errors.New("dialog socket resume requires direct socket routing")
	}
	if slices.Contains(features, ControlAttachmentCapability) &&
		(!slices.Contains(features, NativeCompletionCapability) || !slices.Contains(features, DialogSocketCapability) ||
			cfg.OnControllerSession == nil || cfg.OnControllerRenew == nil || cfg.OnDisconnect == nil) {
		return nil, errors.New("exact control attachments require native dialog socket handling and controller lifecycle hooks")
	}
	if slices.Contains(features, RequestDecisionCapability) {
		for _, required := range requestDecisionDependencies {
			if !slices.Contains(features, required) {
				return nil, errors.New("request decisions require native state, completion, admission, budget and continuity")
			}
		}
	}
	for _, u := range cfg.AllowedURIs {
		if u == "" || strings.Contains(u, "*") {
			return nil, errors.New("URI identity allowlist must be exact")
		}
	}
	if cfg.MaxSessions == 0 {
		cfg.MaxSessions = 64
	}
	if cfg.MaxClaims == 0 {
		cfg.MaxClaims = 256
	}
	if cfg.MaxSessions < 1 || cfg.MaxSessions > 64 || cfg.MaxClaims < cfg.MaxSessions || cfg.MaxClaims > 4096 {
		return nil, errors.New("invalid control admission bounds")
	}
	if cfg.HelloTimeout == 0 {
		cfg.HelloTimeout = 5 * time.Second
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = 2 * time.Second
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = time.Second
	}
	if cfg.HeartbeatTimeout == 0 {
		cfg.HeartbeatTimeout = 6 * time.Second
	}
	if cfg.ReloadInterval == 0 {
		cfg.ReloadInterval = 5 * time.Second
	}
	if cfg.HelloTimeout <= 0 || cfg.HelloTimeout > 5*time.Second || cfg.WriteTimeout <= 0 || cfg.WriteTimeout > 2*time.Second || cfg.HeartbeatInterval < time.Millisecond || cfg.HeartbeatInterval > time.Minute || cfg.HeartbeatTimeout < 2*cfg.HeartbeatInterval || cfg.HeartbeatTimeout > 2*time.Minute || cfg.ReloadInterval <= 0 {
		return nil, errors.New("invalid control deadlines")
	}
	s := &Server{cfg: cfg, baseline: baseline, protocolMinor: protocolMinor, claims: make(map[string]*claim), all: make(map[*session]struct{}), attachments: make(map[string]*session), slots: make(chan struct{}, cfg.MaxSessions)}
	s.http = &http.Server{Handler: s, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 * 1024}
	return s, nil
}

func validProcess(p *pb.ProcessRef) bool {
	return p != nil && reference.MatchString(p.InstanceId) && reference.MatchString(p.Epoch)
}

// CredentialsValid reports only the selected control transport and authenticator.
// Public SIP TLS and state readiness have their own checks.
func (s *Server) CredentialsValid() bool {
	return s.cfg.Authenticator.Valid() && (s.cfg.TLS == nil || s.cfg.TLS.Valid())
}

func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	if s.cfg.TLS == nil {
		address, ok := listener.Addr().(*net.TCPAddr)
		if !ok || !address.IP.IsLoopback() {
			return errors.New("plaintext control requires a loopback listener")
		}
	}
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		ticker := time.NewTicker(s.cfg.ReloadInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				s.Close()
				return
			case <-ticker.C:
				if s.cfg.TLS != nil {
					if err := s.cfg.TLS.Reload(); err != nil && s.cfg.OnReloadError != nil {
						s.cfg.OnReloadError(err)
					}
				}
				if err := s.cfg.Authenticator.Reload(); err != nil && s.cfg.OnReloadError != nil {
					s.cfg.OnReloadError(err)
				}
			}
		}
	}()
	if s.cfg.TLS != nil {
		listener = tls.NewListener(listener, s.cfg.TLS.Config())
	}
	err := s.http.Serve(listener)
	s.Close()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *Server) Close() {
	s.mu.Lock()
	s.closed = true
	for p := range s.all {
		p.stop()
	}
	s.mu.Unlock()
	s.http.Close()
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	principal, err := s.cfg.Authenticator.Authenticate(r)
	if err != nil || principal == "" || r.TLS == nil && !s.cfg.AllowPlain {
		status := http.StatusForbidden
		if _, bearer := s.cfg.Authenticator.(*BearerAuthenticator); bearer {
			status = http.StatusUnauthorized
			w.Header().Set("WWW-Authenticate", "Bearer")
		}
		http.Error(w, "control authentication failed", status)
		return
	}
	if r.URL.Path == "/sip-readyz" {
		http.Error(w, "SIP service is not implemented", http.StatusServiceUnavailable)
		return
	}
	if r.URL.Path != "/v1/control" || r.URL.RawQuery != "" || r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	protocols := strings.Split(r.Header.Get("Sec-WebSocket-Protocol"), ",")
	for i := range protocols {
		protocols[i] = strings.TrimSpace(protocols[i])
	}
	if r.Header.Get("Origin") != "" || !slices.Contains(protocols, Subprotocol) {
		http.Error(w, "unsupported control upgrade", http.StatusBadRequest)
		return
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		http.Error(w, "control session capacity", http.StatusServiceUnavailable)
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{Subprotocol}, CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		return
	}
	defer conn.CloseNow()
	conn.SetReadLimit(MaxEnvelope)
	ctx, cancel := context.WithCancel(r.Context())
	p := &session{server: s, principal: principal, conn: conn, ctx: ctx, cancel: cancel, bound: MaxEnvelope, pending: make(map[string]chan *pb.Envelope), expired: make(map[string]time.Time)}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		cancel()
		return
	}
	s.all[p] = struct{}{}
	s.mu.Unlock()
	defer func() {
		p.stop()
		p.applicationCapability.release()
		defer s.release(p)
		if p.established && s.cfg.OnDisconnect != nil {
			s.cfg.OnDisconnect(&Peer{p})
		}
	}()
	if err := p.hello(); err != nil {
		conn.Close(websocket.StatusPolicyViolation, err.Error())
		return
	}
	go p.heartbeat()
	for {
		envelope, err := p.read(p.ctx)
		if err != nil {
			return
		}
		if !p.handle(envelope) {
			if _, status := envelope.Payload.(*pb.Envelope_Status); !status {
				p.diagnostic("protocol", nil, envelope, false)
			}
			conn.Close(websocket.StatusPolicyViolation, "invalid control message")
			return
		}
	}
}

func (s *Server) release(p *session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.all, p)
	delete(s.attachments, p.id)
	if p.process != nil {
		if c := s.claims[p.process.InstanceId]; c != nil {
			if c.pending == p {
				c.pending = nil
			}
			if c.current == p {
				c.current = nil
				c.expires = time.Now().Add(5 * time.Minute)
			}
			if c.current == nil && c.pending == nil && c.epoch == "" {
				delete(s.claims, p.process.InstanceId)
			}
		}
	}
}

func (s *Server) reserveRecoveryClaim(p *session, hello *pb.SessionHello) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("server stopping")
	}
	now := time.Now()
	for id, c := range s.claims {
		if c.current == nil && c.pending == nil && !now.Before(c.expires) {
			delete(s.claims, id)
		}
	}
	c := s.claims[hello.Controller.InstanceId]
	if c != nil {
		if c.pending != nil {
			return errors.New("controller handshake in progress")
		}
		if c.principal != p.principal {
			return errors.New("controller identity claim conflict")
		}
		if c.epoch == hello.Controller.Epoch && hello.ConnectionAttempt <= c.attempt {
			return errors.New("stale connection attempt")
		}
		if c.epoch != hello.Controller.Epoch && c.current != nil && hello.Recovery == nil {
			return errors.New("active epoch collision")
		}
	} else {
		if len(s.claims) >= s.cfg.MaxClaims {
			return errors.New("claim capacity")
		}
		c = &claim{principal: p.principal}
		s.claims[hello.Controller.InstanceId] = c
	}
	p.process = proto.Clone(hello.Controller).(*pb.ProcessRef)
	c.pending = p
	return nil
}

func (s *Server) acceptClaim(p *session, hello *pb.SessionHello) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("server stopping")
	}
	now := time.Now()
	for id, c := range s.claims {
		if c.current == nil && c.pending == nil && !now.Before(c.expires) {
			delete(s.claims, id)
		}
	}
	c := s.claims[hello.Controller.InstanceId]
	if c != nil {
		if c.pending != nil && c.pending != p {
			return errors.New("controller handshake in progress")
		}
		if c.principal != p.principal {
			return errors.New("controller identity claim conflict")
		}
		if c.current != nil && slices.Contains(p.capabilities, NativeCompletionCapability) && !slices.Contains(p.capabilities, ControllerReattachCapability) {
			return errors.New("controller session is still active")
		}
		if c.epoch == hello.Controller.Epoch && hello.ConnectionAttempt <= c.attempt {
			return errors.New("stale connection attempt")
		}
		if c.epoch != hello.Controller.Epoch && c.current != nil && (c.pending != p || hello.Recovery == nil) {
			return errors.New("active epoch collision")
		}
	} else if len(s.claims) >= s.cfg.MaxClaims {
		return errors.New("claim capacity")
	}
	if c != nil && c.current != nil {
		c.current.stop()
	}
	s.claims[hello.Controller.InstanceId] = &claim{principal: p.principal, epoch: hello.Controller.Epoch, attempt: hello.ConnectionAttempt, current: p}
	p.process = hello.Controller
	if slices.Contains(p.capabilities, ControllerReattachCapability) {
		application, generation := p.applicationLease.GetApplication(), p.applicationLease.GetAttachmentGeneration()
		for _, otherClaim := range s.claims {
			other := otherClaim.current
			if other == nil || other == p || other.principal != p.principal {
				continue
			}
			other.mu.Lock()
			stale := proto.Equal(other.applicationLease.GetApplication(), application) && other.applicationLease.GetAttachmentGeneration() < generation
			other.mu.Unlock()
			if stale {
				other.stop()
			}
		}
	}
	return nil
}

type session struct {
	server                *Server
	conn                  *websocket.Conn
	ctx                   context.Context
	cancel                context.CancelFunc
	process               *pb.ProcessRef
	principal             string
	established           bool // Published under server.mu after HelloAck is written.
	id                    string
	bound                 int
	mu                    sync.Mutex
	writeOnce             sync.Once
	writeGate             chan struct{}
	nonce                 string
	sent                  time.Time
	capabilities          []string
	status                *pb.SessionStatus
	applicationLease      *pb.ApplicationLease
	applicationCapability *ApplicationCapability
	leaseRenewed          time.Time
	pending               map[string]chan *pb.Envelope
	expired               map[string]time.Time

	subscriptionGeneration uint64
}

const CommandBudgetCapability = "sip.command-budget.v1"
const CommandAdmissionCapability = "sip.command-admission.v1"
const DialogContinuityCapability = "sip.dialog-continuity.v1"
const StateCapability = "sip.state.v1"
const ReinviteAckCapability = "sip.reinvite-ack.v1"

const RequestDecisionCapability = "sip.request-decision.v1"

var requestDecisionDependencies = [...]string{"sip.v1", StateCapability, NativeCompletionCapability, CommandAdmissionCapability, CommandBudgetCapability, DialogContinuityCapability}

// HasStateCapability requires the common state contract for every adapter.
func HasStateCapability(capabilities []string) bool {
	return slices.Contains(capabilities, StateCapability)
}

const NativeCompletionCapability = "sip.native-completion.v1"
const ControllerReattachCapability = "sip.controller-reattach.v1"
const ControlAttachmentCapability = "sip.control-attachment.v1"

func (p *session) stop() {
	p.cancel()
	// stop can run under Server.mu; notify only from the established defer.
	p.mu.Lock()
	capability := p.applicationCapability
	p.mu.Unlock()
	capability.invalidate()
	p.conn.CloseNow()
}

func (p *session) read(ctx context.Context) (*pb.Envelope, error) {
	kind, data, err := p.conn.Read(ctx)
	if err != nil {
		p.diagnostic("read-transport", err, nil, false)
		return nil, err
	}
	if kind != websocket.MessageText || len(data) == 0 || len(data) > p.bound {
		p.diagnostic("read-frame", nil, nil, false)
		return nil, errors.New("invalid frame")
	}
	e, err := decodeJSONEnvelope(data)
	if err != nil {
		p.diagnostic("read-decode", nil, nil, false)
		return nil, err
	}
	limit := uint32(2000)
	if e.GetCommand() != nil && slices.Contains(p.capabilities, CommandBudgetCapability) {
		limit = 40000
	} else if e.GetRequestDecision() != nil {
		limit = admissionconfig.MaxInviteDecisionMS
	}
	if !reference.MatchString(e.CorrelationId) || e.Payload == nil || e.RemainingBudgetMs > limit {
		p.diagnostic("read-envelope", nil, e, false)
		return nil, errors.New("invalid envelope")
	}
	if e.GetResult().GetRetirementProof() != nil {
		return nil, errors.New("only SIPbridge issues dialog retirement proofs")
	}
	if err := normalizeDialogIDs(e, p.server.cfg.StateAuthority, p.server.cfg.DialogIDKey, p.server.protocolMinor == ServingMinor); err != nil {
		p.diagnostic("read-dialog-id", err, e, false)
		return nil, err
	}
	return e, nil
}

// acquireWrite never starts a worker for an expired queued RPC. The token
// bounds detached physical writes to exactly one per authenticated session.
func (p *session) acquireWrite(caller, transport context.Context) error {
	if err := caller.Err(); err != nil {
		return err
	}
	if err := transport.Err(); err != nil {
		return err
	}
	p.writeOnce.Do(func() { p.writeGate = make(chan struct{}, 1) })
	select {
	case p.writeGate <- struct{}{}:
		if err := caller.Err(); err != nil {
			p.releaseWrite()
			return err
		}
		if err := transport.Err(); err != nil {
			p.releaseWrite()
			return err
		}
		return nil
	case <-caller.Done():
		return caller.Err()
	case <-transport.Done():
		return transport.Err()
	}
}

func (p *session) releaseWrite() { <-p.writeGate }

func (p *session) write(e *pb.Envelope) error {
	ctx, cancel := context.WithTimeout(p.ctx, p.server.cfg.WriteTimeout)
	defer cancel()
	if err := p.acquireWrite(ctx, ctx); err != nil {
		return err
	}
	defer p.releaseWrite()
	return p.writeAdmitted(ctx, p.ctx, e, time.Time{})
}

// Once admitted, the physical frame belongs to the session transport deadline,
// even when its RPC caller stops waiting. Only the writer releases its token.
func (p *session) writeAdmitted(transport, caller context.Context, e *pb.Envelope, invoked time.Time) error {
	if err := caller.Err(); err != nil {
		return err
	}
	if err := transport.Err(); err != nil {
		return err
	}
	if !invoked.IsZero() && e.RemainingBudgetMs > 0 {
		remaining := time.Duration(e.RemainingBudgetMs)*time.Millisecond - time.Since(invoked)
		if deadline, ok := caller.Deadline(); ok && time.Until(deadline) < remaining {
			remaining = time.Until(deadline)
		}
		if remaining < time.Millisecond {
			return context.DeadlineExceeded
		}
		e.RemainingBudgetMs = uint32(remaining / time.Millisecond)
	}
	e.SessionId = p.id
	if e.GetResult().GetRetirementProof() != nil && p.server.protocolMinor != ServingMinor {
		return errors.New("dialog retirement proof requires the current control contract")
	}
	if p.server.protocolMinor == ServingMinor {
		wire, err := projectDialogIDs(e, p.server.cfg.StateAuthority, p.server.cfg.DialogIDKey)
		if err != nil {
			return err
		}
		e = wire
	}
	data, err := encodeJSONEnvelope(e)
	if err != nil {
		return err
	}
	if len(data) > p.bound {
		return errors.New("outgoing envelope exceeds negotiated bound")
	}
	if err := caller.Err(); err != nil {
		return err
	}
	if err := transport.Err(); err != nil {
		return err
	}
	err = p.conn.Write(transport, websocket.MessageText, data)
	if err != nil {
		p.diagnostic("write", err, e, caller.Err() != nil)
	}
	return err
}

func (p *session) hello() error {
	ctx, cancel := context.WithTimeout(p.ctx, p.server.cfg.HelloTimeout)
	defer cancel()
	e, err := p.read(ctx)
	if err != nil {
		return errors.New("hello required")
	}
	h := e.GetHello()
	if e.SessionId != "" || e.RemainingBudgetMs != 0 || h == nil || !validProcess(h.Controller) || h.ConnectionAttempt == 0 || h.Major != 1 || h.MinMinor > p.server.protocolMinor || h.MaxMinor < p.server.protocolMinor || h.Bounds == nil || h.Bounds.MaxEnvelopeBytes < 512 || h.Bounds.MaxEnvelopeBytes > MaxEnvelope || len(h.Capabilities) > 32 {
		return errors.New("unsupported hello")
	}
	var negotiated []string
	seen := make(map[string]bool)
	for _, capability := range h.Capabilities {
		if !reference.MatchString(capability) || seen[capability] {
			return errors.New("invalid capabilities")
		}
		seen[capability] = true
		if slices.Contains(p.server.cfg.Capabilities, capability) {
			negotiated = append(negotiated, capability)
		}
	}
	// Native handlers see the baseline as available; HelloAck carries only the offered intersection.
	p.capabilities = append(slices.Clone(p.server.baseline), negotiated...)
	if HasStateCapability(p.server.cfg.Capabilities) && (!slices.Contains(p.capabilities, "sip.v1") || !HasStateCapability(p.capabilities)) {
		return errors.New("state runtime requires sip.v1 and a compatible state capability")
	}
	if slices.Contains(p.server.cfg.Capabilities, NativeCompletionCapability) && !slices.Contains(p.capabilities, NativeCompletionCapability) {
		return errors.New("state runtime requires sip.native-completion.v1")
	}
	if slices.Contains(p.server.cfg.Capabilities, RequestDecisionCapability) {
		if !slices.Contains(p.capabilities, RequestDecisionCapability) {
			return errors.New("memory runtime requires sip.request-decision.v1")
		}
		for _, required := range requestDecisionDependencies {
			if !slices.Contains(p.capabilities, required) {
				return errors.New("request decision dependencies are not negotiated")
			}
		}
	}
	if p.server.cfg.InboundAuthPolicy != nil && !slices.Contains(p.capabilities, LocalChallengeCapability) {
		return errors.New("configured initial authentication requires sip.local-challenge.v1")
	}
	if h.Recovery != nil && !slices.Contains(p.capabilities, ControllerReattachCapability) {
		return errors.New("controller recovery capability required")
	}
	if slices.Contains(p.capabilities, ControlAttachmentCapability) && !slices.Contains(p.capabilities, DialogSocketCapability) {
		return errors.New("exact control attachments require dialog socket handling")
	}
	if slices.Contains(p.capabilities, DialogSocketResumeCapability) && !slices.Contains(p.capabilities, DialogSocketCapability) {
		return errors.New("dialog socket resume requires direct socket routing")
	}
	if recovery := h.Recovery; recovery != nil && (!validProcess(recovery.Application) || !reference.MatchString(recovery.Term) ||
		!reference.MatchString(recovery.AttemptId) || recovery.AttachmentGeneration == 0 ||
		len(recovery.Token) < 32 || len(recovery.Token) > 512 || strings.ContainsAny(recovery.Token, " \r\n\t")) {
		return errors.New("invalid controller recovery request")
	}
	p.id = uuid.NewString()
	p.bound = int(h.Bounds.MaxEnvelopeBytes)
	p.conn.SetReadLimit(int64(p.bound))
	recoverable := slices.Contains(p.capabilities, ControllerReattachCapability)
	if recoverable {
		if err := p.server.reserveRecoveryClaim(p, h); err != nil {
			return err
		}
	} else if err := p.server.acceptClaim(p, h); err != nil {
		return err
	}
	var authority *pb.StateAuthority
	if HasStateCapability(p.capabilities) {
		authority = p.server.cfg.StateAuthority
	}
	if slices.Contains(p.capabilities, NativeCompletionCapability) {
		var lease *pb.ApplicationLease
		started := time.Now()
		if slices.Contains(p.capabilities, ControllerReattachCapability) || slices.Contains(p.capabilities, ControlAttachmentCapability) {
			lease, err = p.server.cfg.OnControllerSession(ctx, &Peer{p}, h)
		} else if p.server.cfg.OnApplicationLease != nil {
			lease, err = p.server.cfg.OnApplicationLease(ctx, p.process, "")
		} else {
			return errors.New("native application lease unavailable")
		}
		if err != nil || !p.validLease(lease, authority, true) {
			return errors.New("native application lease acquisition failed")
		}
		if slices.Contains(p.capabilities, ControllerReattachCapability) {
			if h.Recovery == nil && !proto.Equal(lease.Application, p.process) || h.Recovery != nil &&
				(!proto.Equal(lease.Application, h.Recovery.Application) || lease.Term != h.Recovery.Term) {
				return errors.New("controller recovery owner mismatch")
			}
		}
		p.applicationLease, p.leaseRenewed = proto.Clone(lease).(*pb.ApplicationLease), time.Now()
		p.server.mu.Lock()
		released := p.server.capabilityRelease
		p.server.mu.Unlock()
		p.mu.Lock()
		p.applicationCapability = newApplicationCapability(lease, started, released)
		p.mu.Unlock()
	}
	if recoverable {
		if err := p.server.acceptClaim(p, h); err != nil {
			return err
		}
	}
	if err := p.write(&pb.Envelope{CorrelationId: e.CorrelationId, Payload: &pb.Envelope_HelloAck{HelloAck: &pb.SessionHelloAck{
		Sipbridge: p.server.cfg.Process, SessionId: p.id, Major: 1, Minor: p.server.protocolMinor, Capabilities: negotiated, Bounds: &pb.Bounds{MaxEnvelopeBytes: uint32(p.bound)},
		HeartbeatIntervalMs: uint32(p.server.cfg.HeartbeatInterval / time.Millisecond), HeartbeatTimeoutMs: uint32(p.server.cfg.HeartbeatTimeout / time.Millisecond),
		StateAuthority: authority, ApplicationLease: p.applicationLease, InboundAuthPolicy: p.server.cfg.InboundAuthPolicy, StateBackend: p.server.cfg.StateBackend,
	}}}); err != nil {
		return err
	}
	p.server.mu.Lock()
	p.established = true
	if slices.Contains(p.capabilities, ControlAttachmentCapability) {
		p.server.attachments[p.id] = p
	}
	p.server.mu.Unlock()
	return nil
}

func (p *session) handle(e *pb.Envelope) bool {
	if p.ctx.Err() != nil || e.SessionId != p.id {
		if _, status := e.Payload.(*pb.Envelope_Status); status {
			p.diagnostic("status-session", nil, e, false)
		}
		return false
	}
	switch payload := e.Payload.(type) {
	case *pb.Envelope_Hello, *pb.Envelope_HelloAck:
		return false
	case *pb.Envelope_Ping:
		if e.RemainingBudgetMs != 0 {
			return false
		}
		if !reference.MatchString(payload.Ping.GetNonce()) {
			return false
		}
		return p.write(&pb.Envelope{CorrelationId: e.CorrelationId, Payload: &pb.Envelope_Pong{Pong: payload.Ping}}) == nil
	case *pb.Envelope_Pong:
		if e.RemainingBudgetMs != 0 {
			return false
		}
		p.mu.Lock()
		if p.nonce == "" || payload.Pong.GetNonce() != p.nonce || e.CorrelationId != p.nonce || time.Since(p.sent) >= p.server.cfg.HeartbeatTimeout {
			p.mu.Unlock()
			return false
		}
		p.nonce = ""
		p.mu.Unlock()
		err := p.renewApplicationLease()
		return err == nil || !errors.Is(err, ErrApplicationLeaseFenced)
	case *pb.Envelope_Status:
		if e.RemainingBudgetMs != 0 {
			p.diagnostic("status-budget", nil, e, false)
			return false
		}
		s := payload.Status
		if s == nil {
			p.diagnostic("status-envelope", nil, e, false)
			return false
		}
		if p.server.cfg.OnStatus == nil {
			if s.AdmitCalls || s.AdmitSubscriptions || s.RetainedReady || s.BindingsReady {
				p.diagnostic("status-capability", nil, e, false)
				return false
			}
			return true
		}
		if !slices.Contains(p.capabilities, "sip.v1") {
			p.diagnostic("status-capability", nil, e, false)
			return false
		}
		if err := p.server.cfg.OnStatus(&Peer{p}, s); err != nil {
			p.diagnostic(statusCallbackStage(err), err, e, false)
			return false
		}
		p.mu.Lock()
		p.status = proto.Clone(s).(*pb.SessionStatus)
		p.mu.Unlock()
		return true
	default:
		if !slices.Contains(p.capabilities, "sip.v1") {
			return false
		}
		direct := slices.Contains(p.capabilities, RequestDecisionCapability)
		resetEnabled := slices.Contains(p.capabilities, SubscriptionResetCapability)
		if decision := e.GetRequestDecision(); decision != nil && (!direct || e.RemainingBudgetMs == 0 || (decision.SubscriptionGeneration != nil && !resetEnabled)) {
			return false
		}
		if reset := e.GetSubscriptionReset(); reset != nil && (!resetEnabled || reset.Generation == 0 || e.RemainingBudgetMs == 0) {
			return false
		}
		if e.GetCommand().GetBlfNotify() != nil && !slices.Contains(p.capabilities, BlfNotifyAcceptanceCapability) {
			return false
		}
		if e.GetBlfNotifyReady() != nil || (e.GetBlfNotifyGrant() != nil && !slices.Contains(p.capabilities, BlfNotifyAcceptanceCapability)) {
			return false
		}
		if direct && (e.GetIngest() != nil || e.GetRouteResult() != nil || e.GetRequest() != nil) {
			return false
		}
		if slices.Contains(p.capabilities, ControllerReattachCapability) && (e.GetIngest() != nil || e.GetCommand() != nil || e.GetRequestDecision() != nil) {
			p.mu.Lock()
			ready := p.status.GetRetainedReady() && p.status.GetBindingsReady()
			p.mu.Unlock()
			if !ready {
				return p.write(&pb.Envelope{CorrelationId: e.CorrelationId, Payload: &pb.Envelope_Result{Result: &pb.OperationResult{
					Certainty: pb.OperationResult_NOT_ACCEPTED, Error: "controller recovery is not ready",
				}}}) == nil
			}
		}
		if inventory := e.GetControllerContexts(); inventory != nil {
			if !slices.Contains(p.capabilities, ControllerReattachCapability) || inventory.Limit > 64 ||
				len(inventory.Cursor) > 32768 || strings.ContainsAny(inventory.Cursor, " \r\n\t") {
				return false
			}
		}
		if (e.GetSendPermit() != nil || e.GetCredentialResult() != nil || e.GetInspectEffect() != nil || e.GetDeliverEffect() != nil || e.GetCredentialLookup() != nil || e.GetProbeApplication() != nil || e.GetApplicationStatus() != nil) && !HasStateCapability(p.capabilities) {
			return false
		}
		if ingest := e.GetIngest(); ingest != nil && (ingest.Admission == pb.OwnerIngest_TLS_DIALOG_CONTINUITY || ingest.Admission == pb.OwnerIngest_TLS_TRANSACTION_CONTINUITY) && !slices.Contains(p.capabilities, DialogContinuityCapability) {
			return false
		}
		if e.GetResult() != nil || e.GetDelivery() != nil || e.GetRouteResult() != nil || e.GetFlowAdoptionResult() != nil || e.GetSendPermit() != nil || e.GetCredentialResult() != nil || e.GetApplicationStatus() != nil || e.GetBlfNotifyGrant() != nil {
			p.mu.Lock()
			waiter := p.pending[e.CorrelationId]
			_, expired := p.expired[e.CorrelationId]
			p.mu.Unlock()
			if waiter != nil {
				select {
				case waiter <- e:
				default:
				}
				return true
			}
			return expired
		}
		return p.server.cfg.OnMessage != nil && p.server.cfg.OnMessage(&Peer{p}, e) == nil
	}
}

func (p *session) heartbeat() {
	ticker := time.NewTicker(p.server.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-p.ctx.Done():
			return
		case now := <-ticker.C:
			p.mu.Lock()
			capability := p.applicationCapability
			p.mu.Unlock()
			if capability != nil && capability.Guard(capability.application, capability.term, nil) != nil {
				capability.release()
			}
			p.mu.Lock()
			if p.nonce != "" {
				expired := now.Sub(p.sent) >= p.server.cfg.HeartbeatTimeout
				p.mu.Unlock()
				if expired {
					p.diagnostic("heartbeat-timeout", nil, nil, false)
					p.stop()
					return
				}
				continue
			}
			id := uuid.NewString()
			p.nonce = id
			p.sent = now
			p.mu.Unlock()
			if p.write(&pb.Envelope{CorrelationId: id, Payload: &pb.Envelope_Ping{Ping: &pb.Heartbeat{Nonce: id}}}) != nil {
				p.stop()
				return
			}
		}
	}
}
