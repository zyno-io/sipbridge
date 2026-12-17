package engine

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/emiago/sipgo/sip/portable"
	"sipbridge/internal/capture"
	"sipbridge/internal/control"
	pb "sipbridge/internal/controlpb"
)

// ResidentMemoryOptions limits the actual resident records and completion
// obligations. Authority names this process-lifetime memory authority.
type ResidentMemoryOptions struct {
	Authority   *pb.StateAuthority
	MaxContexts int
	MaxBytes    int64
}

// ResidentMemory owns the process-local SIP authority. mu protects indexes,
// accounting, and the deadline heap; protocol values have per-context locks.
type ResidentMemory struct {
	phoneDomain bool
	cfg         Config
	control     *control.Server
	authority   *pb.StateAuthority
	ctx         context.Context
	cancel      context.CancelFunc

	subscriptionGeneration     atomic.Uint64
	subscriptionResetMu        sync.Mutex
	subscriptionResetDone      uint64
	subscriptionResetNextBatch time.Time

	mu                  sync.Mutex
	closed              bool
	contexts            map[string]*residentContext
	transactions        map[string]*residentContext
	dialogs             map[string]*residentContext
	admissions          map[string]residentAdmission
	admissionByWire     map[[32]byte]string
	admissionCounts     map[string]int
	classCounts         [residentNativeRefusal + 1]int
	pendingPools        map[admissionPool]*residentPendingPool
	refusalDispositions map[string]residentRefusalDisposition
	admissionSerial     uint64
	deadlines           residentDeadlines
	deadlineWake        chan struct{}
	reserved            int64
	bytes               int64
	maxBytes            int64
	maxContexts         int
	owners              map[string]map[*residentContext]struct{}
	leases              map[string]*residentLease
	subscriptionFlows   map[string]map[*residentContext]struct{}
	work                chan struct{}
	ingressWork         chan struct{}
	eventWork           chan struct{}
	callbackMetrics     callbackStatistics
	wg                  sync.WaitGroup
}

// residentContext owns only the records for one application context, rather
// than an aggregate of every context sharing a Call-ID.
type residentContext struct {
	admissionClass        residentAdmissionClass
	admissionSource       string
	admissionPool         admissionPool
	applicationCapability *control.ApplicationCapability
	receiptPins           int
	reservedOutputs       int
	reservedEvents        int
	ownerKey              string
	directUnbound         bool
	ownerLost             bool
	ownerCleanupAt        time.Time
	borrowed              int64
	budget                *residentBudget
	subscriptionBudget    *residentBudget
	requiredNotifyBudget  *residentBudget
	subscriptionBorrowed  int64
	retireReady           bool
	retireGeneration      uint64
	bytes                 int64
	reserved              int64
	mu                    sync.Mutex
	snapshot              *pb.ContextSnapshot
	flow                  *pb.FlowRef
	revision              uint64
	transactions          map[string]*residentTransaction
	requests              map[string]string
	dialogs               map[string]*residentDialog
	outputs               map[string]*residentOutput
	events                map[string]*residentEvent
	subscription          *stateSubscription
	selectedDialog        string
	cancelled             bool
	command               *residentCommand
	commandOperation      string
	commandFingerprint    [32]byte

	subscriptionGeneration  uint64
	blfSubscriptionRevision uint64
	blf                     residentBlfReceipt
	pendingBlf              *residentPendingBlf
}

type residentAdmission struct {
	pool     admissionPool
	callID   string
	source   string
	wireHash [32]byte
	expires  time.Time
}

type residentTransaction struct {
	attribution             capture.Attribution
	direct                  bool
	decisionPending         bool
	decisionProposal        *pb.FlowAdoptionRequest
	requestDialog           string
	emissions               uint16
	provisionalEmissions    uint16
	policy                  *pb.CommandAdmission
	budget                  *residentBudget
	borrowed                int64
	retireAt                time.Time
	selectors               []string
	charged                 int64
	retired                 bool
	reliableRegisterWritten bool
	finalSubscriptionNotify bool
	blfVersion              uint64
	blfRevision             uint64
	inviteWritten           bool
	wireHash                [32]byte
	command                 *residentCommand
	cleanup                 bool
	cancelElsewhere         bool
	credential              *pb.CredentialRef
	digestAttempts          uint32
	digestHandled           bool
	deadline                time.Time
	successfulACK           *residentSuccessfulACK
	native                  portable.Transaction
	flow                    *pb.FlowRef
	requestID               string
	application             *pb.ProcessRef
	presentDeadline         time.Time
}

type residentDialog struct {
	completionFlow     *pb.FlowRef
	completionBorrowed int64
	borrowed           int64
	budget             *residentBudget
	ackWritten         bool
	transaction        string
	localTransaction   string
	native             portable.Dialog
}
