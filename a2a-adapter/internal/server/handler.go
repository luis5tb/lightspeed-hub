package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
	agenticv1alpha1 "github.com/openshift/lightspeed-agentic-operator/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/openshift/lightspeed-hub/a2a-adapter/internal/auth"
	"github.com/openshift/lightspeed-hub/a2a-adapter/internal/run"
	"github.com/openshift/lightspeed-hub/a2a-adapter/internal/store"
)

// Config holds the server's tunables.
type Config struct {
	// Namespace is where AgenticRuns (and their run-token Secrets) live —
	// the operator namespace (the single-namespace deployment).
	Namespace string
	// RunTokenAudience and ExecutionTokenAudience configure the local aud
	// downscoping guard for exchanged credentials stored in run-token Secrets.
	RunTokenAudience       string
	ExecutionTokenAudience string
	// TargetHeader is the fixed hub-leg transport header carrying the
	// target cluster (the target rules; "X-Hub-Cluster" proposed, renameable
	// at the chart level).
	TargetHeader string
	// AllowedTargets is the parsed allow-list of spoke names (from
	// --allowed-targets). EMPTY (default) = no enforcement: any
	// well-formed target is accepted and the kube API admission policy
	// remains the only target gate. When non-empty, a fresh submit whose
	// resolved target is not listed fails fast BEFORE any AgenticRun or
	// run-token Secret is created, with a status message naming the
	// valid clusters so the caller's retry loop can self-correct on its
	// next message. This is a UX/validation layer, NOT a security
	// boundary — the admission policy is the hard gate.
	AllowedTargets []string
	// ClockSkew is the grace after exp in the pre-start expiry check
	// (the pre-start expiry check; see auth.Expired).
	ClockSkew time.Duration
	// StreamDeadline bounds a message/stream hold (restart and stream semantics; default
	// 30 min, less than the operator's agent execution budget). A renewal
	// pause does NOT count against it: while a task is
	// auth-required the deadline is pushed out, and the pause's own
	// bound (RenewalTimeout) ends the stream instead.
	StreamDeadline time.Duration
	// RenewalTimeout bounds how long a task stays auth-required before
	// the adapter fails it with a credential-timeout reason (default
	// 900 s, aligned with the orchestrator's worker-side bound; the
	// orchestrator gives up after two renewals, so a pause older than
	// one worker bound can no longer be answered).
	RenewalTimeout time.Duration
	// MaxPauses caps the total credential pauses per run (the pause bounds,
	// default 3) so a flapping credential cannot pause-loop forever.
	MaxPauses int
	// TerminalCleanupGrace is how long a terminal run's run-token Secret
	// survives before deletion (terminal-run cleanup; the grace absorbs the
	// terminal→non-terminal revision re-open edge).
	TerminalCleanupGrace time.Duration
	// SweepInterval is how often the watcher's sweeper checks pause
	// deadlines and cleanup due-times.
	SweepInterval time.Duration
	// Now overrides the clock (tests).
	Now func() time.Time
}

func (c Config) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

// Deps are the handler's collaborators.
type Deps struct {
	Store *store.Store
	// Credentials extracts Token A (+ binding) from the inbound request
	// (the caller credential handoff). Adapter-fallback mode: auth.HeaderSource.
	Credentials auth.CredentialSource
	// Exchanger performs the A→H exchange when the credential source did
	// not (adapter-fallback placement, the token exchange). Nil means the source
	// must supply TokenH itself (future protected-channel placement).
	Exchanger auth.Exchanger
	// RunTokenExchanger, when non-nil, exchanges Token A for the RUN TOKEN
	// R that is written to the run-token Secret (initial submit and
	// renewal) instead of Token A itself. R's audience is the spoke
	// gateway's exchanger and its lifespan the exchange client's, so a
	// short-lived A does not cut an AgenticRun step short and the stored
	// credential is unusable anywhere but the spoke gateway. Nil keeps
	// storing Token A (the original contract).
	RunTokenExchanger auth.Exchanger
	// ExecutionTokenExchanger mints an execution-only token. It is used only
	// for an approved Execution on a spoke, before the caller's approval
	// patch is sent to the API.
	ExecutionTokenExchanger auth.Exchanger
	// Readers reads AgenticRuns as the ADAPTER SA (RBAC:
	// get/list/watch in the run namespace). Used for tasks/get,
	// projections, and restart recovery.
	Readers run.RunClient
	// Results reads Result CRs and AgenticRunApprovals as the ADAPTER SA
	// (the watch contract/: artifacts, token usage, approval state).
	Results run.ResultClient
	// Submitters builds per-request RunClients authenticated AS THE
	// CALLER via Token H for run creation and approval decisions. Revisions
	// and adapter bookkeeping are written through Readers as the adapter SA
	// after ownership checks.
	Submitters run.RunClientFactory
	// Runs maps messages onto AgenticRun CRs (the run mapping).
	Runs *run.Creator
	// Tokens writes and deletes run-token Secrets (the run-token contract), as the
	// adapter SA.
	Tokens *run.TokenWriter
	// Logger receives audit-style lines. Never token values.
	Logger *slog.Logger
}

// Handler implements a2asrv.RequestHandler: the A2A surface of the A2A surface
// on top of the store + AgenticRun machinery.
type Handler struct {
	cfg   Config
	deps  Deps
	locks *runLocks
}

var _ a2asrv.RequestHandler = (*Handler)(nil)

// New validates and wires a Handler.
func New(cfg Config, deps Deps) (*Handler, error) {
	if err := fillDefaults(&cfg, &deps); err != nil {
		return nil, err
	}
	return &Handler{cfg: cfg, deps: deps, locks: newRunLocks()}, nil
}

func fillDefaults(cfg *Config, deps *Deps) error {
	if cfg.Namespace == "" {
		return errors.New("server: namespace is required")
	}
	if cfg.TargetHeader == "" {
		cfg.TargetHeader = "X-Hub-Cluster"
	}
	if cfg.StreamDeadline == 0 {
		cfg.StreamDeadline = 30 * time.Minute
	}
	if cfg.RenewalTimeout == 0 {
		cfg.RenewalTimeout = 900 * time.Second
	}
	if cfg.MaxPauses == 0 {
		cfg.MaxPauses = 3
	}
	if cfg.TerminalCleanupGrace == 0 {
		cfg.TerminalCleanupGrace = time.Minute
	}
	if cfg.SweepInterval == 0 {
		cfg.SweepInterval = 5 * time.Second
	}
	if deps.Store == nil || deps.Credentials == nil || deps.Readers == nil ||
		deps.Results == nil || deps.Submitters == nil || deps.Runs == nil || deps.Tokens == nil {
		return errors.New("server: all deps are required")
	}
	if cfg.ExecutionTokenAudience != "" {
		if cfg.RunTokenAudience == "" {
			return errors.New("server: execution token audience requires run token audience")
		}
		if deps.RunTokenExchanger == nil || deps.ExecutionTokenExchanger == nil {
			return errors.New("server: execution token audience requires both run and execution token exchangers")
		}
	}
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	return nil
}

// ---- request capture -------------------------------------------------------

// The SDK's JSON-RPC layer does not hand the *http.Request to the handler;
// this middleware stashes it in the context so CredentialSource can read
// the inbound Authorization and target headers.
type ctxKeyRequest struct{}

// WithRequestCapture must wrap the JSON-RPC handler on the HTTP mux.
func WithRequestCapture(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKeyRequest{}, r)))
	})
}

func requestFromContext(ctx context.Context) (*http.Request, error) {
	req, ok := ctx.Value(ctxKeyRequest{}).(*http.Request)
	if !ok {
		return nil, errors.New("no http request in context (WithRequestCapture missing?)")
	}
	return req, nil
}

// ---- credential helpers ----------------------------------------------------

func (h *Handler) credential(ctx context.Context) (*auth.Credential, error) {
	req, err := requestFromContext(ctx)
	if err != nil {
		return nil, err
	}
	cred, err := h.deps.Credentials.Credential(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", a2a.ErrUnauthenticated, err)
	}
	return cred, nil
}

// tokenH returns the hub-audience token for kube API calls, exchanging A
// if the credential source did not (the token exchange adapter-fallback).
func (h *Handler) tokenH(ctx context.Context, cred *auth.Credential) (string, error) {
	if cred.TokenH != "" {
		return cred.TokenH, nil
	}
	if h.deps.Exchanger == nil {
		return "", fmt.Errorf("%w: credential source supplied no TokenH and no exchanger is configured", a2a.ErrInternalError)
	}
	tokenH, err := h.deps.Exchanger.Exchange(ctx, cred.TokenA)
	if err != nil {
		var xe *auth.ExchangeError
		if errors.As(err, &xe) {
			switch xe.Kind {
			case auth.ErrorKindInvalidGrant:
				// Typically: Token A does not carry the exchanging client
				// as audience (documented prerequisite).
				return "", fmt.Errorf("%w: subject token rejected by exchange", a2a.ErrUnauthenticated)
			case auth.ErrorKindInvalidClient, auth.ErrorKindDenied:
				return "", fmt.Errorf("%w: %v", a2a.ErrUnauthorized, err)
			}
		}
		return "", fmt.Errorf("%w: %v", a2a.ErrInternalError, err)
	}
	return tokenH, nil
}

// runCredential returns the credential to store in the run-token Secret:
// Token A itself, or -- when a RunTokenExchanger is configured -- the run
// token R exchanged from it. Exchange failures map like tokenH's. The
// returned value must never be logged.
func (h *Handler) runCredential(ctx context.Context, cred *auth.Credential) (string, error) {
	if h.deps.RunTokenExchanger == nil {
		return cred.TokenA, nil
	}
	tokenR, err := h.deps.RunTokenExchanger.Exchange(ctx, cred.TokenA)
	if err != nil {
		var xe *auth.ExchangeError
		if errors.As(err, &xe) {
			switch xe.Kind {
			case auth.ErrorKindInvalidGrant:
				return "", fmt.Errorf("%w: subject token rejected by run-token exchange", a2a.ErrUnauthenticated)
			case auth.ErrorKindInvalidClient, auth.ErrorKindDenied:
				return "", fmt.Errorf("%w: run-token exchange: %v", a2a.ErrUnauthorized, err)
			}
		}
		return "", fmt.Errorf("%w: run-token exchange: %v", a2a.ErrInternalError, err)
	}
	if err := h.checkRunTokenAudience(tokenR); err != nil {
		return "", err
	}
	return tokenR, nil
}

func (h *Handler) executionCredential(ctx context.Context, cred *auth.Credential) (string, error) {
	if h.deps.ExecutionTokenExchanger == nil {
		return "", fmt.Errorf("execution-token exchange is not configured")
	}
	token, err := h.deps.ExecutionTokenExchanger.Exchange(ctx, cred.TokenA)
	if err != nil {
		var xe *auth.ExchangeError
		if errors.As(err, &xe) {
			switch xe.Kind {
			case auth.ErrorKindInvalidGrant:
				return "", fmt.Errorf("%w: subject token rejected by execution-token exchange", a2a.ErrUnauthenticated)
			case auth.ErrorKindInvalidClient, auth.ErrorKindDenied:
				return "", fmt.Errorf("%w: execution-token exchange: %v", a2a.ErrUnauthorized, err)
			}
		}
		return "", fmt.Errorf("%w: execution-token exchange: %v", a2a.ErrInternalError, err)
	}
	if err := h.checkExecutionTokenAudience(token); err != nil {
		return "", err
	}
	return token, nil
}

// ---- message parsing helpers -----------------------------------------------

// textOf joins the message's text parts verbatim (the run mapping:
// spec.request = text parts, joined).
func textOf(msg *a2a.Message) string {
	var texts []string
	for _, part := range msg.Parts {
		if tp, ok := part.(a2a.TextPart); ok {
			texts = append(texts, tp.Text)
		}
	}
	return strings.Join(texts, "\n")
}

// dataPartsOf returns the data payloads of all DataParts.
func dataPartsOf(msg *a2a.Message) []map[string]any {
	var out []map[string]any
	for _, part := range msg.Parts {
		if dp, ok := part.(a2a.DataPart); ok {
			out = append(out, dp.Data)
		}
	}
	return out
}

// reviseOf extracts the "revise" structured follow-up DataPart
// (the revisionFeedback path) — a DataPart carrying {"revise": "<text>"}.
func reviseOf(msg *a2a.Message) string {
	for _, dp := range dataPartsOf(msg) {
		if raw, ok := dp["revise"]; ok {
			if s, ok := raw.(string); ok {
				return s
			}
		}
	}
	return ""
}

// validateFollowUpCommand rejects combinations whose order could otherwise
// partially authorize a write before another command in the same message is
// found to be invalid. One message carries at most one approve, reject, or
// revise command.
func validateFollowUpCommand(msg *a2a.Message) error {
	commands := 0
	for _, data := range dataPartsOf(msg) {
		for _, key := range []string{"approve", "reject", "revise"} {
			if _, ok := data[key]; ok {
				commands++
			}
		}
	}
	if commands > 1 {
		return fmt.Errorf("approve, reject, and revise commands are mutually exclusive")
	}
	return nil
}

// approvalDecision is the parsed approve/reject DataPart (the watch contract: the
// structured decision DataPart, replied on the same task with a new
// messageId). MINIMAL REPRESENTATION, documented: the specification's full
// vocabulary is approve/reject/modify/redirect, but the operator's
// AgenticRunApproval only accepts Approved/Denied per stage (plus an
// execution option index) — "modify"/"redirect" have no CR-side mapping
// and are rejected as invalid params rather than silently degraded.
// The stage is REQUIRED (Analysis|Execution|Verification|Escalation):
// guessing it would put words in the approver's mouth.
type approvalDecision struct {
	Stage   agenticv1alpha1.ApprovalStageType
	Denied  bool
	Option  *int32
	Comment string // optional free-text reason (log only; no CR field)
}

func approvalDecisionOf(msg *a2a.Message) (*approvalDecision, error) {
	for _, dp := range dataPartsOf(msg) {
		raw, ok := dp["approve"]
		if !ok {
			raw, ok = dp["reject"]
		}
		if !ok {
			continue
		}
		fields, _ := raw.(map[string]any)
		if fields == nil {
			return nil, fmt.Errorf("approval decision DataPart must be an object with a stage field")
		}
		stageRaw, _ := fields["stage"].(string)
		stage := agenticv1alpha1.ApprovalStageType(stageRaw)
		switch stage {
		case agenticv1alpha1.ApprovalStageAnalysis, agenticv1alpha1.ApprovalStageExecution,
			agenticv1alpha1.ApprovalStageVerification, agenticv1alpha1.ApprovalStageEscalation:
		default:
			return nil, fmt.Errorf("approval decision requires a valid stage (Analysis|Execution|Verification|Escalation), got %q", stageRaw)
		}
		dec := &approvalDecision{Stage: stage, Denied: dp["reject"] != nil}
		if c, ok := fields["comment"].(string); ok {
			dec.Comment = c
		}
		if rawOption, exists := fields["option"]; exists {
			if stage != agenticv1alpha1.ApprovalStageExecution {
				return nil, fmt.Errorf("option index only applies to an Execution approval")
			}
			opt, ok := rawOption.(float64)
			if !ok {
				return nil, fmt.Errorf("option index must be a non-negative whole number")
			}
			if opt < 0 || opt != float64(int64(opt)) || opt > float64(int32(^uint32(0)>>1)) {
				return nil, fmt.Errorf("option index must be a non-negative whole number")
			}
			v := int32(opt)
			dec.Option = &v
		}
		return dec, nil
	}
	return nil, nil
}

// ---- projection (the projection contract) -------------------------------------------------

// taskFromRecord refreshes and projects a task record into an A2A Task.
// It is the single read path for tasks/get, stream events, and send
// responses: state from the CR's derived phase (+ the auth-required pause
// overlay from the record), status message from the run's own conditions,
// artifacts and token usage from the Result CRs referenced in
// status.steps.
func (h *Handler) taskFromRecord(ctx context.Context, rec *store.TaskRecord) (*a2a.Task, error) {
	_, task, err := h.project(ctx, rec)
	return task, err
}

// project refreshes rec in place (state, artifact snapshot, terminal
// overlay) and returns the refreshed record plus its A2A projection. It
// never mutates the store — callers decide whether to PutTask.
func (h *Handler) project(ctx context.Context, rec *store.TaskRecord) (*store.TaskRecord, *a2a.Task, error) {
	if !rec.HasRun {
		// Parked pre-submit (the pre-start expiry check): the record is authoritative.
		state := a2a.TaskStateAuthRequired
		message := StatusMessageFor(nil, state)
		if rec.AdapterTerminal {
			state = a2a.TaskStateFailed
			message = rec.FailureReason
		}
		rec.State = string(state)
		now := h.cfg.now()
		return rec, &a2a.Task{
			ID:        a2a.TaskID(rec.TaskID),
			ContextID: rec.ContextID,
			Status:    a2a.TaskStatus{State: state, Timestamp: &now, Message: h.statusMessage(message)},
		}, nil
	}

	runCR, err := h.deps.Readers.GetRun(ctx, h.cfg.Namespace, rec.RunName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// CR GC'd by the operator's TTL: a documented, non-surprising
			// terminal answer (restart and stream semantics).
			return nil, nil, a2a.ErrTaskNotFound
		}
		return nil, nil, fmt.Errorf("get agenticrun %s: %w", rec.RunName, err)
	}
	if runCR.Annotations[run.AnnotationTaskID] != rec.TaskID {
		// The record and the CR disagree about who owns this name — treat
		// as missing rather than projecting someone else's run.
		return nil, nil, a2a.ErrTaskNotFound
	}

	state := TaskStateFor(runCR)
	if state == a2a.TaskStateInputRequired && revisionAnalysisPending(runCR) {
		// The CR may still expose the previous generation's Proposed phase
		// while its accepted revision is being analyzed. Use durable CR state
		// so message/send, get, resubscribe, and recovery share this projection.
		state = a2a.TaskStateWorking
	}
	if agenticv1alpha1.DerivePhase(runCR.Status.Conditions) == agenticv1alpha1.AgenticRunPhaseProposed {
		// This pattern has one manual gate: Execution after analysis. Once
		// that stage has any decision, the operator may not have reconciled
		// yet; expose working rather than infer a phantom Verification or
		// Escalation gate from an absent ApprovalPolicy entry.
		approval, approvalErr := h.deps.Results.GetApproval(ctx, h.cfg.Namespace, runCR.Name)
		if approvalErr == nil && executionWasDecided(approval) {
			state = a2a.TaskStateWorking
		}
	}
	message := StatusMessageFor(runCR, state)
	executionRejected := state == a2a.TaskStateFailed &&
		agenticv1alpha1.DerivePhase(runCR.Status.Conditions) == agenticv1alpha1.AgenticRunPhaseDenied &&
		h.deniedAtExecution(ctx, runCR)

	artifacts, usage := h.artifactsFor(ctx, runCR)
	ids := make([]string, len(artifacts))
	for i, art := range artifacts {
		ids[i] = string(art.ID)
	}
	rec.ArtifactIDs = ids

	// Overlays: an adapter-side terminal failure (pause deadline/cap)
	// wins; then the auth-required pause — on the EXISTING
	// task, never a new task.
	if rec.AdapterTerminal {
		state = a2a.TaskStateFailed
		message = rec.FailureReason
	} else if rec.AuthPaused {
		state = a2a.TaskStateAuthRequired
		message = StatusMessageFor(nil, a2a.TaskStateAuthRequired)
	}
	if executionRejected {
		// Execution denial is an approval outcome, not an execution
		// failure: the analysis artifact is the completed caller result.
		state = a2a.TaskStateCompleted
		message = "Execution rejected by approver; analysis result attached."
	}
	rec.State = string(state)
	var statusMsg *a2a.Message
	if state == a2a.TaskStateInputRequired {
		statusMsg = h.approvalDetail(ctx, runCR)
	}

	now := h.cfg.now()
	task := &a2a.Task{
		ID:        a2a.TaskID(rec.TaskID),
		ContextID: rec.ContextID,
		Status:    a2a.TaskStatus{State: state, Timestamp: &now, Message: statusMsg},
		Artifacts: artifacts,
	}
	if task.Status.Message == nil {
		task.Status.Message = h.statusMessage(message)
	}
	if usage != nil {
		task.Metadata = map[string]any{"tokenUsage": usage}
	}
	return rec, task, nil
}

// HealthHandler serves GET /healthz: a plain 200 with no auth. The
// adapter is an internal-only Service behind the NetworkPolicy (the policy gateway
// namespace ingress only), so an unauthenticated liveness/readiness probe
// is safe by construction — see the README's HTTP surface section.
func HealthHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
}

func (h *Handler) statusMessage(text string) *a2a.Message {
	if text == "" {
		return nil
	}
	return &a2a.Message{
		Role:  a2a.MessageRoleAgent,
		ID:    string(a2a.NewTaskID()),
		Parts: []a2a.Part{a2a.TextPart{Text: text}},
	}
}

// approvalDetail names the pending stage using the same approval-stage
// heuristic and attaches the cross-service approvalRequest contract. Missing
// or unreadable analysis results are intentionally represented as no options.
func (h *Handler) approvalDetail(ctx context.Context, runCR *agenticv1alpha1.AgenticRun) *a2a.Message {
	// Proposed is the operator's actual checkpoint: the policy-gated
	// Execution approval after automatic Analysis approval. Do not infer
	// another stage merely because it is absent from the append-only spec.
	pending := agenticv1alpha1.ApprovalStageExecution
	options, _ := h.analysisOptions(ctx, runCR)
	var labels []string
	for _, option := range options {
		labels = append(labels, fmt.Sprintf("%d) %s", option.Number, option.Title))
	}
	optionText := strings.Join(labels, " ")
	if optionText == "" {
		optionText = "none returned"
	}
	target := runCR.Spec.TargetCluster
	if target == "" {
		target = "hub-local"
	}
	text := fmt.Sprintf("Analysis complete. Approval required to run the %s stage on cluster %s. Options: %s. Reply approve (optionally choosing an option number) or reject.", pending, target, optionText)
	if pending != agenticv1alpha1.ApprovalStageExecution {
		text = fmt.Sprintf("Approval required for the %s stage on cluster %s. Options: %s. Reply approve or reject.", pending, target, optionText)
	}
	return &a2a.Message{
		Role: a2a.MessageRoleAgent,
		ID:   string(a2a.NewTaskID()),
		Parts: []a2a.Part{
			a2a.TextPart{Text: text},
			a2a.DataPart{Data: map[string]any{"approvalRequest": map[string]any{
				"stage":         string(pending),
				"run":           runCR.Name,
				"targetCluster": runCR.Spec.TargetCluster,
				"options":       options,
				"decisions":     []string{"approve", "reject"},
			}}},
		},
	}
}

type approvalOption struct {
	Index   int    `json:"index"`
	Number  int    `json:"number"`
	Title   string `json:"title"`
	Summary string `json:"summary"`
}

// analysisOptions returns the latest successful AnalysisResult's options
// in the exact index order consumed by ExecutionApproval.option.
func (h *Handler) analysisOptions(ctx context.Context, runCR *agenticv1alpha1.AgenticRun) ([]approvalOption, bool) {
	name, ok := newestSucceeded(runCR.Status.Steps.Analysis.Results)
	if !ok {
		return []approvalOption{}, false
	}
	result, err := h.deps.Results.GetAnalysisResult(ctx, h.cfg.Namespace, name)
	if err != nil || result == nil {
		return []approvalOption{}, false
	}
	options := make([]approvalOption, 0, len(result.Status.Options))
	for index, option := range result.Status.Options {
		summary := []rune(option.Summary)
		if len(summary) > 500 {
			summary = summary[:500]
		}
		options = append(options, approvalOption{
			Index: index, Number: index + 1, Title: option.Title, Summary: string(summary),
		})
	}
	return options, true
}

func (h *Handler) deniedAtExecution(ctx context.Context, runCR *agenticv1alpha1.AgenticRun) bool {
	if cond := findCondition(runCR, agenticv1alpha1.AgenticRunConditionAnalyzed); cond == nil || cond.Status != metav1.ConditionTrue {
		return false
	}
	approval, err := h.deps.Results.GetApproval(ctx, h.cfg.Namespace, runCR.Name)
	if err != nil || approval == nil {
		return false
	}
	for _, stage := range approval.Spec.Stages {
		if stage.Type == agenticv1alpha1.ApprovalStageExecution && stage.Decision == agenticv1alpha1.ApprovalDecisionDenied {
			return true
		}
	}
	return false
}

// artifactsFor builds the A2A artifacts (the phase mapping) from the Result CRs
// referenced in the run's status.steps: one artifact per step kind, from
// the NEWEST Succeeded attempt. Artifact IDs are derived from the Result
// CR's UID so they are stable across adapter restarts. Also returns the
// aggregated token usage, if any Result CR exposes it. Missing Result CRs
// (not yet created, or already GC'd) are simply absent — never an error.
func (h *Handler) artifactsFor(ctx context.Context, runCR *agenticv1alpha1.AgenticRun) ([]*a2a.Artifact, map[string]any) {
	var artifacts []*a2a.Artifact
	var in, out int64
	addUsage := func(u agenticv1alpha1.TokenUsage) {
		if u.InputTokens != nil {
			in += *u.InputTokens
		}
		if u.OutputTokens != nil {
			out += *u.OutputTokens
		}
	}

	refs := runCR.Status.Steps.Analysis.Results
	if name, ok := newestSucceeded(refs); ok {
		if res, err := h.deps.Results.GetAnalysisResult(ctx, h.cfg.Namespace, name); err == nil {
			artifacts = append(artifacts, resultArtifact("analysis", string(res.UID), analysisText(res), res.Status))
			addUsage(res.Status.TokenUsage)
		}
	}
	refs = runCR.Status.Steps.Execution.Results
	if name, ok := newestSucceeded(refs); ok {
		if res, err := h.deps.Results.GetExecutionResult(ctx, h.cfg.Namespace, name); err == nil {
			artifacts = append(artifacts, resultArtifact("execution", string(res.UID), executionText(res), res.Status))
			addUsage(res.Status.TokenUsage)
		}
	}
	refs = runCR.Status.Steps.Verification.Results
	if name, ok := newestSucceeded(refs); ok {
		if res, err := h.deps.Results.GetVerificationResult(ctx, h.cfg.Namespace, name); err == nil {
			artifacts = append(artifacts, resultArtifact("verification", string(res.UID), verificationText(res), res.Status))
			addUsage(res.Status.TokenUsage)
		}
	}
	refs = runCR.Status.Steps.Escalation.Results
	if name, ok := newestSucceeded(refs); ok {
		if res, err := h.deps.Results.GetEscalationResult(ctx, h.cfg.Namespace, name); err == nil {
			artifacts = append(artifacts, resultArtifact("escalation", string(res.UID), "escalation result", res.Status))
			addUsage(res.Status.TokenUsage)
		}
	}

	var usage map[string]any
	if in > 0 || out > 0 {
		usage = map[string]any{"inputTokens": in, "outputTokens": out}
	}
	return artifacts, usage
}

func newestSucceeded(refs []agenticv1alpha1.StepResultRef) (string, bool) {
	for i := len(refs) - 1; i >= 0; i-- {
		if refs[i].Outcome == agenticv1alpha1.ActionOutcomeSucceeded {
			return refs[i].Name, true
		}
	}
	return "", false
}

func analysisText(res *agenticv1alpha1.AnalysisResult) string {
	if res.Status.Diagnosis.Summary != "" {
		return res.Status.Diagnosis.Summary
	}
	var titles []string
	for _, opt := range res.Status.Options {
		titles = append(titles, opt.Title)
	}
	if len(titles) == 0 {
		return "analysis result"
	}
	return strings.Join(titles, "; ")
}

func executionText(res *agenticv1alpha1.ExecutionResult) string {
	var acts []string
	for _, a := range res.Status.ActionsTaken {
		acts = append(acts, fmt.Sprintf("%s: %s (%s)", a.Type, a.Description, a.Outcome))
	}
	if len(acts) == 0 {
		return "execution result"
	}
	return strings.Join(acts, "\n")
}

func verificationText(res *agenticv1alpha1.VerificationResult) string {
	if res.Status.Summary != "" {
		return res.Status.Summary
	}
	return "verification result"
}

// resultArtifact builds the artifact: a text part (human summary) plus a
// structured DataPart carrying the result CR's status payload (the
// analysis options schema etc., the phase mapping).
func resultArtifact(step string, uid, text string, status any) *a2a.Artifact {
	data := map[string]any{}
	if raw, err := json.Marshal(status); err == nil {
		_ = json.Unmarshal(raw, &data)
	}
	return &a2a.Artifact{
		// Stable across adapter restarts (the phase mapping): derived from the
		// Result CR's UID, never freshly generated.
		ID:   a2a.ArtifactID("result-" + string(uid)),
		Name: step,
		Parts: []a2a.Part{
			a2a.TextPart{Text: text},
			a2a.DataPart{Data: data},
		},
	}
}

// findTask locates a task record, lazily rehydrating from AgenticRun
// annotations after an adapter restart (restart and stream semantics), then enforces
// ownership (the Secret ownership rules): a principal mismatch is TaskNotFound, never
// AccessDenied — do not confirm task existence to a non-owner.
func (h *Handler) findTask(ctx context.Context, taskID string, principal string) (*store.TaskRecord, error) {
	if rec, ok := h.deps.Store.Task(taskID); ok {
		return rec, nil
	}
	list, err := h.deps.Readers.ListRuns(ctx, h.cfg.Namespace)
	if err != nil {
		return nil, fmt.Errorf("list agenticruns for recovery: %w", err)
	}
	for i := range list.Items {
		runCR := &list.Items[i]
		if runCR.Annotations[run.AnnotationTaskID] != taskID {
			continue
		}
		if runCR.UID == "" {
			continue
		}
		// Lazy recovery can race Sweep's first lifecycle projection. Serialize
		// the cache fill with that projection, then prefer its current record
		// rather than replacing adapter-only terminal state with a CR-derived
		// record that cannot contain it.
		unlock := h.locks.Lock(string(runCR.UID))
		currentRun, getErr := h.deps.Readers.GetRun(ctx, h.cfg.Namespace, runCR.Name)
		if getErr != nil {
			unlock()
			if apierrors.IsNotFound(getErr) {
				continue
			}
			return nil, fmt.Errorf("get agenticrun for task recovery: %w", getErr)
		}
		if currentRun.UID != runCR.UID || currentRun.Annotations[run.AnnotationTaskID] != taskID {
			unlock()
			continue
		}
		if current, ok := h.deps.Store.Task(taskID); ok {
			unlock()
			if !current.HasRun || current.RunName != currentRun.Name || current.RunUID != string(currentRun.UID) {
				return nil, a2a.ErrTaskNotFound
			}
			return current, nil
		}
		rec := recordFromRun(currentRun)
		h.deps.Store.PutTask(rec)
		unlock()
		h.deps.Logger.Info("rehydrated task from agenticrun",
			"task_id", rec.TaskID, "run", rec.RunName)
		return rec, nil
	}
	return nil, a2a.ErrTaskNotFound
}

// recordFromRun rebuilds a task record from an AgenticRun's annotations
// (lazy rehydration, restart and stream semantics). When the CR carries a live
// CredentialsExpired condition, the pause state is restored with it:
// AuthPausedAt is anchored to the condition's lastTransitionTime (the
// ORIGINAL wall-clock pause start — not "now" — so an adapter restart
// cannot extend the renewal deadline), and PauseCount is restored from the
// a2a.lightspeed.io/credential-pauses annotation so the pause cap cannot
// be reset by a crash loop.
func recordFromRun(runCR *agenticv1alpha1.AgenticRun) *store.TaskRecord {
	rec := &store.TaskRecord{
		TaskID:        runCR.Annotations[run.AnnotationTaskID],
		ContextID:     runCR.Annotations[run.AnnotationContextID],
		RunName:       runCR.Name,
		RunUID:        string(runCR.UID),
		Principal:     runCR.Annotations[run.AnnotationPrincipal],
		Target:        runCR.Spec.TargetCluster,
		LastMessageID: runCR.Annotations[run.AnnotationMessageID],
		HasRun:        true,
		State:         string(TaskStateFor(runCR)),
		CreatedAt:     runCR.CreationTimestamp.Time,
	}
	// The pause COUNTER is cumulative and independent of the condition's
	// current state (it survives renewals and condition clears).
	if n, err := strconv.Atoi(runCR.Annotations[run.AnnotationCredentialPauses]); err == nil && n > 0 {
		rec.PauseCount = n
	}
	if cond := findCondition(runCR, agenticv1alpha1.AgenticRunConditionCredentialsExpired); cond != nil &&
		cond.Status == metav1.ConditionTrue && !RunTerminalPhase(runCR) {
		rec.AuthPaused = true
		rec.AuthPausedAt = cond.LastTransitionTime.Time
		rec.CredentialPauseObservedAt = cond.LastTransitionTime.Time
		if rec.AuthPausedAt.IsZero() {
			// Defensive: a condition without a transition time (never
			// produced by a real API server) falls back to the CR's
			// creation, not to "now" — the deadline must not be extended
			// by missing data.
			rec.AuthPausedAt = runCR.CreationTimestamp.Time
		}
	}
	return rec
}

// Recover rebuilds the in-memory store from AgenticRun annotations at
// startup (restart and stream semantics: no REQUIRED in-memory state; every CR-backed task
// is recoverable). Tasks parked in auth-required without a CR are
// legitimately unrecoverable — the caller re-sends.
func (h *Handler) Recover(ctx context.Context) error {
	list, err := h.deps.Readers.ListRuns(ctx, h.cfg.Namespace)
	if err != nil {
		return fmt.Errorf("list agenticruns for recovery: %w", err)
	}
	for i := range list.Items {
		runCR := &list.Items[i]
		if runCR.Annotations[run.AnnotationTaskID] == "" {
			continue // not ours
		}
		h.deps.Store.PutTask(recordFromRun(runCR))
		if err := h.reconcileExecutionToken(ctx, runCR.Name); err != nil {
			h.deps.Logger.Error("startup execution-token reconciliation failed; sweeper will retry",
				"run", runCR.Name, "run_uid", string(runCR.UID), "error", err)
		}
	}
	h.deps.Logger.Info("startup recovery complete", "runs", len(list.Items))
	return nil
}

// ---- message/send core -----------------------------------------------------

// handleSend implements message/send (and the submission half of
// message/stream): the ID mapping rules ID mapping, CR mapping, target
// rules, pre-start expiry check, run-token write, step 3-5
// renewal acceptance (ownership + immutability validated, Secret
// rewritten, task returned to its in-flight state).
func (h *Handler) handleSend(ctx context.Context, params *a2a.MessageSendParams) (*a2a.Task, error) {
	cred, err := h.credential(ctx)
	if err != nil {
		return nil, err
	}
	msg := params.Message
	if msg == nil || msg.ID == "" {
		return nil, fmt.Errorf("%w: message and messageId are required", a2a.ErrInvalidParams)
	}
	taskID := string(msg.TaskID)
	if taskID == "" {
		taskID = string(a2a.NewTaskID())
	}
	contextID := msg.ContextID
	if contextID == "" {
		contextID = a2a.NewContextID()
	}

	req, _ := requestFromContext(ctx)
	principal := auth.PrincipalID(cred.Subject, cred.Issuer)

	// Duplicate messageId: return the current task record WITHOUT
	// re-submitting (the ID mapping rules). This makes a re-delivered renewal
	// message idempotent — no second Secret rewrite, no second approval
	// patch. Ownership still applies: a non-owner replaying a
	// known messageId gets TaskNotFound, not the task.
	if rec, ok := h.deps.Store.TaskForMessage(msg.ID); ok {
		if rec.Principal != principal {
			return nil, a2a.ErrTaskNotFound
		}
		return h.taskFromRecord(ctx, rec)
	}
	if err := validateFollowUpCommand(msg); err != nil {
		return nil, fmt.Errorf("%w: %v", a2a.ErrInvalidParams, err)
	}

	// Deterministic target rules: structured data only,
	// duplicates/conflicts rejected.
	target, err := run.ResolveTarget(
		req.Header.Values(h.cfg.TargetHeader),
		msg.Metadata[run.MetadataTargetKey],
		dataPartsOf(msg),
	)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", a2a.ErrInvalidParams, err)
	}

	rec, exists := h.deps.Store.Task(taskID)
	if !exists {
		// Rehydrate-and-mask (the Secret ownership rules, same as findTask): after a
		// restart the in-memory store is empty, so a caller-supplied
		// taskID must be resolved against the AgenticRun annotations
		// BEFORE any create path runs — otherwise a foreign principal
		// sending the victim's taskID with a fresh messageId would
		// shadow the victim's record with a new (attacker-owned) one.
		// A rehydrated record owned by someone else hits the ownership
		// check below and is masked as TaskNotFound.
		r, err := h.findTask(ctx, taskID, principal)
		if err != nil {
			if !errors.Is(err, a2a.ErrTaskNotFound) {
				return nil, err
			}
		} else {
			rec, exists = r, true
		}
	}
	if exists {
		// Ownership (the Secret ownership rules): mismatch masks existence.
		if rec.Principal != principal {
			return nil, a2a.ErrTaskNotFound
		}
		if rec.ContextID != contextID {
			return nil, fmt.Errorf("%w: contextId mismatch for existing task", a2a.ErrInvalidParams)
		}
		// Target immutability on resume: a mismatched target is rejected,
		// never OR-matched (the Secret ownership rules). Immutability protects a BOUND
		// RUN — a pre-submit record (parked auth-required, or an
		// adapter-failed allow-list rejection) has no run to protect, and
		// accepting a corrected target there is exactly the caller's
		// self-correcting retry loop.
		if rec.HasRun && target != "" && target != rec.Target {
			return nil, fmt.Errorf("%w: target is immutable for an existing task", a2a.ErrInvalidParams)
		}
	}

	// Pre-start expiry check (the pre-start expiry check): a dead Token A is never
	// written into a run-token Secret.
	expired, expErr := auth.Expired(cred.TokenA, h.cfg.now(), h.cfg.ClockSkew)
	if expErr != nil && !errors.Is(expErr, auth.ErrNoExpiry) {
		return nil, fmt.Errorf("%w: credential exp check: %v", a2a.ErrInvalidParams, expErr)
	}
	if expired {
		if rec == nil || !rec.HasRun {
			// No CR exists (fresh task, or parked pre-submit): park in
			// auth-required with the pause clock running.
			if rec == nil {
				rec = &store.TaskRecord{
					TaskID:    taskID,
					ContextID: contextID,
					Principal: principal,
					Target:    target,
					CreatedAt: h.cfg.now(),
				}
			}
			rec.HasRun = false
			rec.AuthPaused = true
			rec.AuthPausedAt = h.cfg.now()
			rec.State = string(a2a.TaskStateAuthRequired)
			rec.LastMessageID = msg.ID
			rec.PendingRequest = textOf(msg)
			h.deps.Store.PutTask(rec)
			h.deps.Logger.Warn("parked task in auth-required: token expired before submit",
				"task_id", taskID, "principal", principal, "credential_fp", cred.Fingerprint)
			return h.taskFromRecord(ctx, rec)
		}
		// Run-backed task, dead renewal token ( step 3 with a stale
		// A'): do NOT write a dead token and do NOT destroy the run
		// binding — the task stays wherever it is (auth-required if the
		// run paused; the previous state otherwise) and the caller may
		// retry with a live token. This branch is before handleFollowUp's
		// run lock, so reload the record and validate its binding under the
		// shared lock before updating message bookkeeping. A stale request
		// copy must not overwrite a pause-deadline terminal transition.
		if rec.RunUID == "" || rec.RunName == "" {
			return nil, a2a.ErrTaskNotFound
		}
		unlock := h.locks.Lock(rec.RunUID)
		defer unlock()
		current, ok := h.deps.Store.Task(taskID)
		if !ok || !current.HasRun || current.RunUID != rec.RunUID || current.RunName != rec.RunName ||
			current.Principal != principal || current.ContextID != contextID {
			return nil, a2a.ErrTaskNotFound
		}
		runCR, err := h.deps.Readers.GetRun(ctx, h.cfg.Namespace, current.RunName)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil, a2a.ErrTaskNotFound
			}
			return nil, fmt.Errorf("%w: %v", a2a.ErrInternalError, err)
		}
		if string(runCR.UID) != current.RunUID || runCR.Annotations[run.AnnotationTaskID] != taskID ||
			runCR.Annotations[run.AnnotationPrincipal] != principal || runCR.Annotations[run.AnnotationContextID] != contextID {
			return nil, a2a.ErrTaskNotFound
		}
		if current.Target != runCR.Spec.TargetCluster || (target != "" && target != runCR.Spec.TargetCluster) {
			return nil, fmt.Errorf("%w: target is immutable for an existing task", a2a.ErrInvalidParams)
		}
		current.LastMessageID = msg.ID
		h.deps.Store.PutTask(current)
		h.deps.Logger.Warn("renewal follow-up carried an expired token; not written",
			"task_id", taskID, "run", current.RunName, "credential_fp", cred.Fingerprint)
		return h.taskFromRecord(ctx, current)
	}

	// Follow-up on a live run: revision feedback, an approval decision,
	// and/or credential renewal (the run mapping revise; steps 3-7).
	if exists && rec.HasRun {
		return h.handleFollowUp(ctx, rec, msg, cred, target)
	}

	// Fresh submit (new task, or a parked auth-required task now holding
	// fresh A — the parked task's original question wins over the
	// credential-only renewal text).
	request := textOf(msg)
	if rec != nil && rec.PendingRequest != "" {
		request = rec.PendingRequest
	}
	if request == "" {
		return nil, fmt.Errorf("%w: message carries no text parts", a2a.ErrInvalidParams)
	}
	if target == "" && rec != nil {
		target = rec.Target
	}

	// Fail-fast target allow-list (--allowed-targets): reject an
	// unlisted target BEFORE any AgenticRun or run-token Secret exists.
	// The task fails with a message naming the valid clusters, so the
	// caller's retry loop self-corrects on its next message (a new
	// message on the same task with a corrected target re-enters this
	// path — the pre-submit record carries no run to be immutable
	// about). Empty target (hub-local) is not a spoke and is not
	// filtered here. NOT a security boundary: the admission policy on
	// the kube API is the hard gate; this exists to give the caller a
	// fast, actionable error instead of a run that dies at admission.
	if target != "" && !h.targetAllowed(target) {
		return h.failPreSubmitTarget(ctx, rec, taskID, contextID, principal, msg, target)
	}

	tokenH, err := h.tokenH(ctx, cred)
	if err != nil {
		return nil, err
	}
	rc, err := h.deps.Submitters(ctx, tokenH)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", a2a.ErrInternalError, err)
	}

	newRun := h.deps.Runs.NewRun(run.NewRunInput{
		ContextID: contextID,
		TaskID:    taskID,
		Principal: principal,
		Target:    target,
		Request:   request,
		MessageID: msg.ID,
	})
	submitted, err := h.deps.Runs.Submit(ctx, rc, newRun)
	if err != nil {
		// ErrRunCollision (taskId collision) fails closed (the ID mapping rules).
		return nil, fmt.Errorf("%w: %v", a2a.ErrInternalError, err)
	}

	// Write the run-token Secret immediately after CR creation:
	// the name needs the server-assigned UID; the common path
	// never pauses. The stored credential is Token A or, with a
	// RunTokenExchanger, the run token R (see runCredential).
	runCred, err := h.runCredential(ctx, cred)
	if err != nil {
		return nil, err
	}
	if err := h.deps.Tokens.Write(ctx, submitted, runCred); err != nil {
		return nil, fmt.Errorf("%w: %v", a2a.ErrInternalError, err)
	}

	rec = &store.TaskRecord{
		TaskID:        taskID,
		ContextID:     contextID,
		RunName:       submitted.Name,
		RunUID:        string(submitted.UID),
		Principal:     principal,
		Target:        submitted.Spec.TargetCluster,
		LastMessageID: msg.ID,
		HasRun:        true,
		State:         string(TaskStateFor(submitted)),
		CreatedAt:     h.cfg.now(),
	}
	h.deps.Store.PutTask(rec)
	h.deps.Logger.Info("submitted agenticrun",
		"task_id", taskID, "run", submitted.Name, "run_uid", string(submitted.UID),
		"principal", principal, "target", target, "credential_fp", cred.Fingerprint)
	return h.taskFromRecord(ctx, rec)
}

// targetAllowed reports whether the resolved target passes the allow-list.
// An empty list enforces nothing (the default; admission policy is the hard
// gate). The list is sorted at config-parse time, so the failure message
// names the clusters in a stable order.
func (h *Handler) targetAllowed(target string) bool {
	if len(h.cfg.AllowedTargets) == 0 {
		return true
	}
	for _, allowed := range h.cfg.AllowedTargets {
		if target == allowed {
			return true
		}
	}
	return false
}

// failPreSubmitTarget parks the task as adapter-terminally FAILED with a
// self-correcting status message, following the expired-A pre-create
// convention: no AgenticRun, no run-token Secret, the record is
// authoritative. The message names the valid clusters so the caller loop
// can retry with a corrected target on its next message; the original
// request text is parked too, so the corrected retry submits it even if
// the retry message itself carries only the corrected target.
func (h *Handler) failPreSubmitTarget(ctx context.Context, rec *store.TaskRecord, taskID, contextID, principal string, msg *a2a.Message, target string) (*a2a.Task, error) {
	if rec == nil {
		rec = &store.TaskRecord{
			TaskID:    taskID,
			ContextID: contextID,
			Principal: principal,
			CreatedAt: h.cfg.now(),
		}
	}
	rec.HasRun = false
	// Target left unset on a fresh record: nothing was bound, and an
	// unset target keeps the corrected retry out of the immutability
	// check's way (parked records keep theirs; the !HasRun exemption
	// covers them).
	rec.AdapterTerminal = true
	rec.FailureReason = fmt.Sprintf("unknown target %q; available clusters: %s",
		target, strings.Join(h.cfg.AllowedTargets, ", "))
	rec.LastMessageID = msg.ID
	if rec.PendingRequest == "" {
		rec.PendingRequest = textOf(msg)
	}
	h.deps.Store.PutTask(rec)
	h.deps.Logger.Warn("rejected target not in allow-list",
		"task_id", taskID, "target", target, "principal", principal)
	return h.taskFromRecord(ctx, rec)
}

// handleFollowUp implements the follow-up paths on an existing, run-backed
// task: renewal, revision feedback, and approval
// decisions. Ownership, context, and target-header checks have
// already passed in handleSend.
func (h *Handler) handleFollowUp(ctx context.Context, rec *store.TaskRecord, msg *a2a.Message, cred *auth.Credential, target string) (*a2a.Task, error) {
	runCR, err := h.deps.Readers.GetRun(ctx, h.cfg.Namespace, rec.RunName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, a2a.ErrTaskNotFound
		}
		return nil, fmt.Errorf("%w: %v", a2a.ErrInternalError, err)
	}

	// Verify target immutability against the bound run's ACTUAL spec
	// (the pause contract step 4): spec.targetCluster is CEL-immutable in the
	// CRD, but the adapter verifies rather than trusting its own record.
	if target != "" && target != runCR.Spec.TargetCluster {
		return nil, fmt.Errorf("%w: target is immutable for an existing task", a2a.ErrInvalidParams)
	}
	if rec.Target != runCR.Spec.TargetCluster {
		return nil, fmt.Errorf("%w: bound run's targetCluster changed under the task record", a2a.ErrInternalError)
	}
	principal := auth.PrincipalID(cred.Subject, cred.Issuer)
	if runCR.Annotations[run.AnnotationPrincipal] != principal {
		return nil, a2a.ErrTaskNotFound
	}
	lockedUID := string(runCR.UID)
	if lockedUID == "" {
		return nil, a2a.ErrTaskNotFound
	}
	unlock := h.locks.Lock(lockedUID)
	defer unlock()
	// Re-read after acquiring the per-run lock: a request that waited behind
	// another decision/revision must validate and act on the new durable CR.
	runCR, err = h.deps.Readers.GetRun(ctx, h.cfg.Namespace, rec.RunName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, a2a.ErrTaskNotFound
		}
		return nil, fmt.Errorf("%w: %v", a2a.ErrInternalError, err)
	}
	if string(runCR.UID) != lockedUID {
		// Deterministic names can be reused after TTL deletion. Never use a
		// run object that changed identity while this request waited for the
		// original UID's lock.
		return nil, a2a.ErrTaskNotFound
	}
	if runCR.Annotations[run.AnnotationPrincipal] != principal {
		return nil, a2a.ErrTaskNotFound
	}
	if target != "" && target != runCR.Spec.TargetCluster {
		return nil, fmt.Errorf("%w: target is immutable for an existing task", a2a.ErrInvalidParams)
	}
	if rec.Target != runCR.Spec.TargetCluster {
		return nil, fmt.Errorf("%w: bound run's targetCluster changed under the task record", a2a.ErrInternalError)
	}
	currentRec, ok := h.deps.Store.Task(rec.TaskID)
	if !ok || currentRec.RunName != runCR.Name ||
		(currentRec.RunUID != "" && currentRec.RunUID != string(runCR.UID)) ||
		currentRec.Principal != principal {
		return nil, a2a.ErrTaskNotFound
	}
	rec = currentRec

	terminal := RunTerminalPhase(runCR) || rec.AdapterTerminal

	// Approval decision: forwarded to the AgenticRunApproval CR AS
	// THE CALLER, so the operator's mutating admission webhook records the true
	// approver.
	decision, err := approvalDecisionOf(msg)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", a2a.ErrInvalidParams, err)
	}
	if rec.AdapterTerminal {
		// The store reload above is authoritative: a request-local copy can
		// predate pause-cap/deadline failure and must not reopen that task.
		rec.LastMessageID = msg.ID
		h.deps.Store.PutTask(rec)
		return h.taskFromRecord(ctx, rec)
	}
	if decision != nil && !RunTerminalPhase(runCR) {
		omittedReplay, err := h.submitApprovalDecision(ctx, cred, rec, runCR, decision)
		if err != nil {
			return nil, err
		}
		if omittedReplay {
			// An omitted durable decision is already effectively approved and
			// immutable. Treat its matching replay as a complete no-op rather
			// than falling through to the generic credential-renewal path.
			rec.LastMessageID = msg.ID
			h.deps.Store.PutTask(rec)
			return h.taskFromRecord(ctx, rec)
		}
	}

	// Revision feedback: the CRD's same-run refinement path.
	if feedback := reviseOf(msg); feedback != "" {
		approval, approvalErr := h.deps.Results.GetApproval(ctx, h.cfg.Namespace, rec.RunName)
		if approvalErr != nil && !apierrors.IsNotFound(approvalErr) {
			return nil, fmt.Errorf("%w: read approval before revision: %v", a2a.ErrInternalError, approvalErr)
		}
		if executionWasDecided(approval) {
			return nil, a2a.NewError(a2a.ErrInvalidParams,
				"execution was already decided for this run; start a new task to request a different remediation")
		}
		if err := h.deps.Runs.SubmitRevision(ctx, h.deps.Readers, rec.RunName, feedback, principal); err != nil {
			if errors.Is(err, run.ErrRevisionNotOwned) {
				return nil, a2a.ErrTaskNotFound
			}
			return nil, fmt.Errorf("%w: %v", a2a.ErrInternalError, err)
		}
		h.deps.Logger.Info("accepted same-run revision",
			"task_id", rec.TaskID, "run", rec.RunName, "principal", principal)
	}

	if terminal {
		//: a fresh A does not revive a terminal/cancelled task, and
		// 's revision re-open edge says park new A on the NEXT
		// message — so no Secret rewrite here. The revision above may
		// re-open the run; the watch will observe terminal→non-terminal
		// and the next valid follow-up renews through this same path.
		rec.LastMessageID = msg.ID
		h.deps.Store.PutTask(rec)
		h.deps.Logger.Info("follow-up on terminal task: credential not rewritten",
			"task_id", rec.TaskID, "run", rec.RunName)
		return h.taskFromRecord(ctx, rec)
	}
	if decision != nil && decision.Denied {
		// A rejection is a decision, not a credential renewal. In particular,
		// it must never mint the approval-only execution credential.
		rec.LastMessageID = msg.ID
		h.deps.Store.PutTask(rec)
		return h.taskFromRecord(ctx, rec)
	}
	if decision != nil && decision.Stage == agenticv1alpha1.ApprovalStageExecution &&
		!decision.Denied && runCR.Spec.TargetCluster != "" && h.deps.ExecutionTokenExchanger != nil {
		// submitApprovalDecision already wrote both keys atomically before
		// patching the approval as the caller.
		rec.AuthPaused = false
		rec.LastMessageID = msg.ID
		h.deps.Store.PutTask(rec)
		return h.taskFromRecord(ctx, rec)
	}

	// Renewal: rewrite token-a with fresh A. Labels are
	// untouched (run/token.go); the resourceVersion change is the operator's
	// resume signal (it re-attempts the paused step within its 30 s
	// requeue — gateway-credential-mode.md "Resume latency"). With a
	// RunTokenExchanger the fresh A is exchanged into a fresh R first. An
	// approved Execution that has not finished also renews token-execution.
	runCred, err := h.runCredential(ctx, cred)
	if err != nil {
		return nil, err
	}
	var writeErr error
	if h.deps.ExecutionTokenExchanger != nil && h.executionCredentialAllowed(ctx, runCR) {
		executionCred, err := h.executionCredential(ctx, cred)
		if err != nil {
			return nil, err
		}
		writeErr = h.deps.Tokens.WriteWithExecution(ctx, runCR, runCred, executionCred)
	} else {
		if h.deps.ExecutionTokenExchanger != nil {
			if err := h.deps.Tokens.RemoveExecution(ctx, string(runCR.UID)); err != nil {
				return nil, fmt.Errorf("%w: remove stale execution credential: %v", a2a.ErrInternalError, err)
			}
		}
		writeErr = h.deps.Tokens.Write(ctx, runCR, runCred)
	}
	if writeErr != nil {
		return nil, fmt.Errorf("%w: %v", a2a.ErrInternalError, writeErr)
	}
	rec.AuthPaused = false
	rec.LastMessageID = msg.ID
	h.deps.Store.PutTask(rec) // signals streams: back to in-flight
	h.deps.Logger.Info("renewed run credential",
		"task_id", rec.TaskID, "run", rec.RunName, "credential_fp", cred.Fingerprint)
	return h.taskFromRecord(ctx, rec)
}

// submitApprovalDecision writes the decision to AgenticRunApproval as the
// caller (Token H). Existing decisions are checked before option bounds so
// an idempotent replay still succeeds after the operator trims unselected
// options from the AnalysisResult.
func (h *Handler) submitApprovalDecision(ctx context.Context, cred *auth.Credential, rec *store.TaskRecord, runCR *agenticv1alpha1.AgenticRun, decision *approvalDecision) (bool, error) {
	approval, err := h.deps.Results.GetApproval(ctx, h.cfg.Namespace, rec.RunName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, fmt.Errorf("%w: no AgenticRunApproval exists for run %s", a2a.ErrInvalidParams, rec.RunName)
		}
		return false, fmt.Errorf("%w: %v", a2a.ErrInternalError, err)
	}

	requestedDecision := agenticv1alpha1.ApprovalDecisionApproved
	if decision.Denied {
		requestedDecision = agenticv1alpha1.ApprovalDecisionDenied
	}
	var existingStage *agenticv1alpha1.ApprovalStage
	for i := range approval.Spec.Stages {
		if approval.Spec.Stages[i].Type == decision.Stage {
			existingStage = &approval.Spec.Stages[i]
			break
		}
	}
	if existingStage != nil {
		existingDecision := effectiveApprovalDecision(existingStage.Decision)
		if existingDecision != requestedDecision {
			return false, fmt.Errorf("%w: stage %s already has decision %s (immutable)", a2a.ErrInvalidParams, decision.Stage, existingDecision)
		}
		if decision.Stage == agenticv1alpha1.ApprovalStageExecution && !decision.Denied {
			var existingOption *int32
			if existingStage.Execution != nil {
				existingOption = existingStage.Execution.Option
			}
			if !sameOption(existingOption, decision.Option) {
				return false, fmt.Errorf("%w: stage %s already has a different option (immutable)", a2a.ErrInvalidParams, decision.Stage)
			}
		}
		if existingStage.Decision == "" {
			// An omitted decision is effectively approved but does not prove
			// that this adapter bound the approval to the current analysis.
			// Its matching replay must not mutate approval, annotations, or
			// credentials (including the generic run-token renewal path).
			return true, nil
		}
		if decision.Stage != agenticv1alpha1.ApprovalStageExecution || decision.Denied ||
			runCR.Spec.TargetCluster == "" || h.deps.ExecutionTokenExchanger == nil {
			return false, nil // idempotent replay without an execution credential
		}
		if executionFinished(runCR) {
			return false, nil // completed/terminal Execution replay never mints again
		}
		if !h.executionCredentialAllowed(ctx, runCR) {
			if cleanupErr := h.deps.Tokens.RemoveExecution(ctx, string(runCR.UID)); cleanupErr != nil {
				h.deps.Logger.Error("remove execution token for stale approved analysis", "task_id", rec.TaskID, "run", rec.RunName, "error", cleanupErr)
			}
			return false, fmt.Errorf("%w: current analysis no longer matches the approved execution; start a new task", a2a.ErrInvalidParams)
		}
		return false, h.renewExecutionApprovalCredentials(ctx, cred, rec, runCR)
	}

	if decision.Stage == agenticv1alpha1.ApprovalStageExecution && decision.Option != nil {
		options, known := h.analysisOptions(ctx, runCR)
		if known && int(*decision.Option) >= len(options) {
			if len(options) == 0 {
				return false, fmt.Errorf("%w: this analysis has no remediation options; omit option or request a new analysis", a2a.ErrInvalidParams)
			}
			return false, fmt.Errorf("%w: option index %d is out of range; choose an option index from 0 to %d or omit option", a2a.ErrInvalidParams, *decision.Option, len(options)-1)
		}
	}
	approval.Spec.Stages = append(approval.Spec.Stages,
		agenticv1alpha1.NewApprovalStage(decision.Stage, requestedDecision, "", decision.Option))

	tokenH, err := h.tokenH(ctx, cred)
	if err != nil {
		return false, err
	}
	rc, err := h.deps.Submitters(ctx, tokenH)
	if err != nil {
		return false, fmt.Errorf("%w: %v", a2a.ErrInternalError, err)
	}
	dualCredential := decision.Stage == agenticv1alpha1.ApprovalStageExecution &&
		!decision.Denied && runCR.Spec.TargetCluster != "" && h.deps.ExecutionTokenExchanger != nil
	if dualCredential {
		identity, current := h.latestAnalysisIdentity(ctx, runCR)
		if !current || identity == "" {
			return false, fmt.Errorf("%w: current analysis is not ready for execution approval; retry after analysis completes", a2a.ErrInvalidParams)
		}
		principal := auth.PrincipalID(cred.Subject, cred.Issuer)
		if err := h.recordApprovedAnalysis(ctx, runCR, principal, identity); err != nil {
			return false, fmt.Errorf("%w: %v", a2a.ErrInternalError, err)
		}
		if err := h.renewExecutionApprovalCredentials(ctx, cred, rec, runCR); err != nil {
			return false, err
		}
	}
	if err := rc.UpdateApproval(ctx, approval); err != nil {
		if dualCredential {
			latest, readErr := h.deps.Results.GetApproval(ctx, h.cfg.Namespace, rec.RunName)
			if readErr != nil {
				// An uncertain read cannot establish that approval is absent.
				// Leave cleanup to the durable sweeper rather than removing a
				// credential for an approval that may have committed.
				h.deps.Logger.Warn("approval update failed and current decision could not be read; defer execution-token reconciliation",
					"task_id", rec.TaskID, "run", rec.RunName, "error", readErr)
			} else if !executionStageApproved(latest) {
				if cleanupErr := h.deps.Tokens.RemoveExecution(ctx, string(runCR.UID)); cleanupErr != nil {
					h.deps.Logger.Error("remove execution token after approval patch failure", "task_id", rec.TaskID, "run", rec.RunName, "error", cleanupErr)
				}
			}
		}
		return false, fmt.Errorf("%w: %v", a2a.ErrInternalError, err)
	}
	h.deps.Logger.Info("forwarded approval decision",
		"task_id", rec.TaskID, "run", rec.RunName, "stage", decision.Stage,
		"decision", requestedDecision, "principal", auth.PrincipalID(cred.Subject, cred.Issuer))
	return false, nil
}

func (h *Handler) renewExecutionApprovalCredentials(ctx context.Context, cred *auth.Credential, rec *store.TaskRecord, runCR *agenticv1alpha1.AgenticRun) error {
	runToken, err := h.runCredential(ctx, cred)
	if err != nil {
		return err
	}
	executionToken, err := h.executionCredential(ctx, cred)
	if err != nil {
		return err
	}
	if err := h.deps.Tokens.WriteWithExecution(ctx, runCR, runToken, executionToken); err != nil {
		return fmt.Errorf("%w: %v", a2a.ErrInternalError, err)
	}
	h.deps.Logger.Info("prepared execution credentials for approved analysis",
		"task_id", rec.TaskID, "run", rec.RunName, "credential_fp", cred.Fingerprint)
	return nil
}

// executionApprovedAndPending is recomputed from durable CR state for every
// renewal. The execution credential is needed after approval but must be
// removed once execution has reported completion/failure.
func (h *Handler) executionApprovedAndPending(ctx context.Context, runCR *agenticv1alpha1.AgenticRun) bool {
	return h.executionCredentialAllowed(ctx, runCR)
}

// ---- a2asrv.RequestHandler -------------------------------------------------

// OnSendMessage handles message/send.
func (h *Handler) OnSendMessage(ctx context.Context, params *a2a.MessageSendParams) (a2a.SendMessageResult, error) {
	return h.handleSend(ctx, params)
}

// OnSendMessageStream handles message/stream: submit, then hold the SSE
// stream open until the run reaches a terminal phase or the wall-clock
// deadline (restart and stream semantics). Updates are PUSHED: the watch controller
// projects CR changes into the task store, and the store's per-task signal
// channel wakes this loop (watch updates replaced polling). A renewal pause does
// not count against the deadline — while auth-required the deadline is
// pushed out and the pause's own bound ends the stream instead.
func (h *Handler) OnSendMessageStream(ctx context.Context, params *a2a.MessageSendParams) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		approvalContinuation := false
		if params != nil && params.Message != nil && params.Message.TaskID != "" {
			decision, _ := approvalDecisionOf(params.Message)
			approvalContinuation = decision != nil
		}
		task, err := h.handleSend(ctx, params)
		if err != nil {
			yield(nil, err)
			return
		}
		if !yield(task, nil) {
			return
		}
		if task.Status.State == a2a.TaskStateAuthRequired && !taskHasRun(h.deps.Store, string(task.ID)) {
			// Parked before submit: the renewal follow-up is a NEW
			// message/send on the same task — end this stream.
			yield(h.statusEvent(task, a2a.TaskStateAuthRequired, true), nil)
			return
		}
		if TerminalState(task.Status.State) {
			yield(h.statusEvent(task, task.Status.State, true), nil)
			return
		}
		h.streamUpdates(ctx, string(task.ID), yield,
			approvalContinuation && task.Status.State == a2a.TaskStateInputRequired)
	}
}

func taskHasRun(s *store.Store, taskID string) bool {
	rec, ok := s.Task(taskID)
	return ok && rec.HasRun
}

// streamUpdates is the shared SSE tail for message/stream and
// tasks/resubscribe: subscribe to the task's store signal, project on
// every wake-up, emit artifact events for new artifacts and status events
// for state changes, end on terminal or deadline.
func (h *Handler) streamUpdates(ctx context.Context, taskID string, yield func(a2a.Event, error) bool, waitPastInputRequired bool) {
	signals, cancel := h.deps.Store.Subscribe(taskID)
	defer cancel()

	state := a2a.TaskStateUnspecified
	if waitPastInputRequired {
		// The task yielded by message/stream already contains this checkpoint.
		// Do not finalize the approval-response stream on the unchanged old
		// Proposed phase; wait for execution, a terminal result, or a new
		// input-required checkpoint after a real transition.
		state = a2a.TaskStateInputRequired
	}
	emitted := map[a2a.ArtifactID]bool{}
	// Anchored once; not armed at all while the task sits in a renewal
	// pause.
	deadline := h.cfg.now().Add(h.cfg.StreamDeadline)
	for {
		rec, ok := h.deps.Store.Task(taskID)
		if !ok {
			yield(nil, a2a.ErrTaskNotFound)
			return
		}
		rec, task, err := h.project(ctx, rec)
		if err != nil {
			yield(nil, err)
			return
		}
		for _, art := range task.Artifacts {
			if !emitted[art.ID] {
				emitted[art.ID] = true
				ev := &a2a.TaskArtifactUpdateEvent{
					TaskID:    task.ID,
					ContextID: task.ContextID,
					Artifact:  art,
					LastChunk: true,
				}
				if !yield(ev, nil) {
					return
				}
			}
		}
		if task.Status.State != state {
			state = task.Status.State
			final := StreamFinalState(state)
			if !yield(h.statusEvent(task, state, final), nil) {
				return
			}
			if final {
				return
			}
		}
		// A renewal pause does not consume the stream deadline:
		// while paused, the stream-deadline timer is not armed at all —
		// the pause's OWN bound (enforced by the watcher's
		// sweeper) fails the task and ends this stream through the
		// normal terminal path, and a renewal signal re-arms the
		// deadline. This is the "renewal waits have their own
		// bound" made literal.
		var timeout <-chan time.Time
		if !rec.AuthPaused {
			if h.cfg.Now != nil {
				// Frozen test clock: time.Until cannot see it — wait
				// the full window in real time; signals still wake us.
				timeout = time.After(h.cfg.StreamDeadline)
			} else {
				timeout = time.After(time.Until(deadline))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-signals:
		case <-timeout:
			// The deadline event must say so explicitly — the last
			// projected task's status message may describe an older
			// state.
			now := h.cfg.now()
			yield(&a2a.TaskStatusUpdateEvent{
				TaskID:    task.ID,
				ContextID: task.ContextID,
				Final:     true,
				Status: a2a.TaskStatus{
					State:     a2a.TaskStateFailed,
					Timestamp: &now,
					Message: &a2a.Message{
						Role:  a2a.MessageRoleAgent,
						ID:    string(a2a.NewTaskID()),
						Parts: []a2a.Part{a2a.TextPart{Text: "stream deadline exceeded, poll tasks/get"}},
					},
				},
			}, nil)
			return
		}
	}
}

func (h *Handler) statusEvent(task *a2a.Task, state a2a.TaskState, final bool) a2a.Event {
	now := h.cfg.now()
	message := &a2a.Message{
		Role:  a2a.MessageRoleAgent,
		ID:    string(a2a.NewTaskID()),
		Parts: []a2a.Part{a2a.TextPart{Text: streamStatusText(state, task)}},
	}
	if state == a2a.TaskStateInputRequired && task.Status.Message != nil {
		message = task.Status.Message
	}
	return &a2a.TaskStatusUpdateEvent{
		TaskID:    task.ID,
		ContextID: task.ContextID,
		Final:     final,
		Status: a2a.TaskStatus{
			State:     state,
			Timestamp: &now,
			Message:   message,
		},
	}
}

func streamStatusText(state a2a.TaskState, task *a2a.Task) string {
	if task.Status.Message != nil && len(task.Status.Message.Parts) > 0 {
		if tp, ok := task.Status.Message.Parts[0].(a2a.TextPart); ok && tp.Text != "" {
			return tp.Text
		}
	}
	switch state {
	case a2a.TaskStateFailed:
		return "stream deadline exceeded, poll tasks/get"
	case a2a.TaskStateAuthRequired:
		return "credential expired; renew with a follow-up message on this task"
	default:
		return "run progress: " + string(state)
	}
}

// OnGetTask handles tasks/get. Ownership is validated first (the Secret ownership rules).
func (h *Handler) OnGetTask(ctx context.Context, params *a2a.TaskQueryParams) (*a2a.Task, error) {
	cred, err := h.credential(ctx)
	if err != nil {
		return nil, err
	}
	principal := auth.PrincipalID(cred.Subject, cred.Issuer)
	rec, err := h.findTask(ctx, string(params.ID), principal)
	if err != nil {
		return nil, err
	}
	if rec.Principal != principal {
		return nil, a2a.ErrTaskNotFound
	}
	return h.taskFromRecord(ctx, rec)
}

// OnCancelTask handles tasks/cancel.
//
// DESIGN CHOICE (stop semantics are still unresolved): the only stop semantic
// visible in the operator's types is EmergencyStopped (with its
// RBAC/audit weight), and the adapter must not write conditions on runs
// (the pause contract). Until stop semantics are decided, non-terminal
// tasks return ErrTaskNotCancelable. Terminal tasks (including a run
// already Stopping, which projects canceled) return their terminal state
// (restart and stream semantics), which IS implemented.
func (h *Handler) OnCancelTask(ctx context.Context, params *a2a.TaskIDParams) (*a2a.Task, error) {
	cred, err := h.credential(ctx)
	if err != nil {
		return nil, err
	}
	principal := auth.PrincipalID(cred.Subject, cred.Issuer)
	rec, err := h.findTask(ctx, string(params.ID), principal)
	if err != nil {
		return nil, err
	}
	if rec.Principal != principal {
		return nil, a2a.ErrTaskNotFound
	}
	task, err := h.taskFromRecord(ctx, rec)
	if err != nil {
		return nil, err
	}
	if TerminalState(task.Status.State) {
		return task, nil
	}
	return nil, fmt.Errorf("%w: tasks/cancel is not implemented (AgenticRun stop semantics are unresolved)", a2a.ErrTaskNotCancelable)
}

// OnResubscribeToTask handles tasks/resubscribe (watch-driven): a
// client that disconnected mid-run reattaches to the task's update stream.
// Ownership is validated first (the Secret ownership rules) — a non-owner receives
// TaskNotFound, never the stream.
func (h *Handler) OnResubscribeToTask(ctx context.Context, params *a2a.TaskIDParams) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		cred, err := h.credential(ctx)
		if err != nil {
			yield(nil, err)
			return
		}
		principal := auth.PrincipalID(cred.Subject, cred.Issuer)
		rec, err := h.findTask(ctx, string(params.ID), principal)
		if err != nil {
			yield(nil, err)
			return
		}
		if rec.Principal != principal {
			yield(nil, a2a.ErrTaskNotFound)
			return
		}
		task, err := h.taskFromRecord(ctx, rec)
		if err != nil {
			yield(nil, err)
			return
		}
		if !yield(task, nil) {
			return
		}
		if TerminalState(task.Status.State) {
			yield(h.statusEvent(task, task.Status.State, true), nil)
			return
		}
		h.streamUpdates(ctx, string(params.ID), yield, false)
	}
}

// OnListTasks: not supported (not in the A2A surface).
func (h *Handler) OnListTasks(context.Context, *a2a.ListTasksRequest) (*a2a.ListTasksResponse, error) {
	return nil, a2a.ErrUnsupportedOperation
}

// Push-notification configs are not part of the initial surface.
func (h *Handler) OnGetTaskPushConfig(context.Context, *a2a.GetTaskPushConfigParams) (*a2a.TaskPushConfig, error) {
	return nil, a2a.ErrPushNotificationNotSupported
}

func (h *Handler) OnListTaskPushConfig(context.Context, *a2a.ListTaskPushConfigParams) ([]*a2a.TaskPushConfig, error) {
	return nil, a2a.ErrPushNotificationNotSupported
}

func (h *Handler) OnSetTaskPushConfig(context.Context, *a2a.TaskPushConfig) (*a2a.TaskPushConfig, error) {
	return nil, a2a.ErrPushNotificationNotSupported
}

func (h *Handler) OnDeleteTaskPushConfig(context.Context, *a2a.DeleteTaskPushConfigParams) error {
	return a2a.ErrPushNotificationNotSupported
}

// OnGetExtendedAgentCard: only the unauthenticated card is served.
func (h *Handler) OnGetExtendedAgentCard(context.Context) (*a2a.AgentCard, error) {
	return nil, a2a.ErrAuthenticatedExtendedCardNotConfigured
}
