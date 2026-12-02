// Package run maps A2A messages onto AgenticRun CRs (the run mapping) and owns
// the run-token Secret lifecycle on the write side (the run-token contract).
package run

import (
	"context"

	agenticv1alpha1 "github.com/openshift/lightspeed-agentic-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
)

// RunClient is the adapter's narrow interface over the AgenticRun and
// AgenticRunApproval APIs. The reader client is the adapter SA and performs
// reads, same-run revision writes, and adapter-owned annotation updates after
// ownership checks. The per-request caller client (Token H) performs run
// creation and approval decisions, preserving caller attribution at the operator's
// admission webhook (the caller credential handoff). RBAC notes for the chart (later) are
// in the hub-adapter README.
type RunClient interface {
	CreateRun(ctx context.Context, run *agenticv1alpha1.AgenticRun) error
	GetRun(ctx context.Context, namespace, name string) (*agenticv1alpha1.AgenticRun, error)
	UpdateRun(ctx context.Context, run *agenticv1alpha1.AgenticRun) error
	ListRuns(ctx context.Context, namespace string) (*agenticv1alpha1.AgenticRunList, error)
	// UpdateApproval appends a decision stage to an AgenticRunApproval —
	// ALWAYS as the caller (Token H): the operator's mutating admission webhook
	// stamps spec.approver from the AdmissionReview userInfo, so patching
	// as the adapter SA would falsify attribution.
	UpdateApproval(ctx context.Context, approval *agenticv1alpha1.AgenticRunApproval) error
}

// ResultClient reads the Result CRs referenced from AgenticRun status and
// the per-run AgenticRunApproval (the watch contract watching; artifacts),
// always as the adapter SA.
type ResultClient interface {
	GetAnalysisResult(ctx context.Context, namespace, name string) (*agenticv1alpha1.AnalysisResult, error)
	GetExecutionResult(ctx context.Context, namespace, name string) (*agenticv1alpha1.ExecutionResult, error)
	GetVerificationResult(ctx context.Context, namespace, name string) (*agenticv1alpha1.VerificationResult, error)
	GetEscalationResult(ctx context.Context, namespace, name string) (*agenticv1alpha1.EscalationResult, error)
	// GetApproval fetches the AgenticRunApproval for a run (1:1, same name
	// and namespace per the operator's agenticrunapproval_types.go).
	GetApproval(ctx context.Context, namespace, name string) (*agenticv1alpha1.AgenticRunApproval, error)
}

// SecretClient is the adapter's narrow interface over the Secret API,
// always exercised with the adapter's own service account (the service-account contract:
// the SA holds the Role on run-token Secrets in the run namespace). Delete
// is the terminal-run cleanup grant (see the README RBAC table).
type SecretClient interface {
	CreateSecret(ctx context.Context, secret *corev1.Secret) error
	GetSecret(ctx context.Context, namespace, name string) (*corev1.Secret, error)
	UpdateSecret(ctx context.Context, secret *corev1.Secret) error
	DeleteSecret(ctx context.Context, namespace, name string) error
}

// RunClientFactory builds a per-request RunClient authenticated as the
// caller via Token H (never the adapter SA). The returned client is used
// for CreateRun and UpdateApproval on that request only.
type RunClientFactory func(ctx context.Context, tokenH string) (RunClient, error)
