package server

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/a2aproject/a2a-go/a2a"
)

// CardConfig holds the agent-card fields derived from deployment config
// (the agent card contract). The card advertises one skill — Red Hat cluster
// investigation via lightspeed-hub — text input, text + structured output,
// streaming support, and an approval checkpoint before cluster changes.
type CardConfig struct {
	Name             string
	Description      string
	URL              string // the externally reachable origin (through the policy gateway)
	Version          string
	ProtocolVersion  string
	SkillID          string
	SkillName        string
	SkillDescription string
	Tags             []string
}

// AgentCard builds the a2a.AgentCard from config.
func AgentCard(cfg CardConfig) *a2a.AgentCard {
	protocolVersion := cfg.ProtocolVersion
	if protocolVersion == "" {
		protocolVersion = "0.3.0"
	}
	const checkpoint = "Runs end at an approval checkpoint (input-required with an approvalRequest DataPart) before any cluster change."
	description := appendApprovalCheckpoint(cfg.Description, checkpoint)
	skillDescription := appendApprovalCheckpoint(cfg.SkillDescription, checkpoint)
	return &a2a.AgentCard{
		Name:               cfg.Name,
		Description:        description,
		URL:                cfg.URL,
		Version:            cfg.Version,
		ProtocolVersion:    protocolVersion,
		PreferredTransport: a2a.TransportProtocolJSONRPC,
		Capabilities: a2a.AgentCapabilities{
			Streaming:              true,
			PushNotifications:      false,
			StateTransitionHistory: false,
		},
		DefaultInputModes:  []string{"text/plain"},
		DefaultOutputModes: []string{"text/plain", "application/json"},
		Skills: []a2a.AgentSkill{
			{
				ID:          cfg.SkillID,
				Name:        cfg.SkillName,
				Description: skillDescription,
				Tags:        cfg.Tags,
			},
		},
	}
}

func appendApprovalCheckpoint(description, checkpoint string) string {
	if strings.Contains(description, "input-required with an approvalRequest DataPart") {
		return description
	}
	if description == "" {
		return checkpoint
	}
	return description + " " + checkpoint
}

// AgentCardPaths are the HTTP paths the agent card is served at.
//
// /.well-known/agent-card.json is the standard discovery path (the agent card contract).
// /a2a/.well-known/agent-card.json exists for the gateway proxy pass-through
// card: the public RPC URL is https://the gateway proxy.apps.<domain>/a2a, so A2A
// clients resolve the card at {rpcUrl}/.well-known/agent-card.json, and the
// pinned the policy gateway image has no path-rewrite filter, so it forwards that path
// to the adapter unchanged. Serving the card here (rather than a static copy
// in the policy gateway) keeps the advertised protocolVersion/capabilities in lockstep
// with what this adapter actually implements.
var AgentCardPaths = []string{
	"/.well-known/agent-card.json",
	"/a2a/.well-known/agent-card.json",
}

// ServeAgentCard returns an http.Handler serving the agent card JSON at
// AgentCardPaths (the agent card contract).
func ServeAgentCard(card *a2a.AgentCard) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		if err := enc.Encode(card); err != nil {
			http.Error(w, "encode agent card: "+err.Error(), http.StatusInternalServerError)
		}
	})
}
