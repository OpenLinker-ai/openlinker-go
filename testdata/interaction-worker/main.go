package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	sdk "github.com/OpenLinker-ai/openlinker-go"
)

type options struct {
	Platform, Mode, Dir, Agent, Token, Node string
}

func handle(ctx context.Context, r sdk.RuntimeContext) (sdk.RuntimeResult, error) {
	fmt.Println("started")
	if !r.InteractionPolicy().CanWait || !r.InteractionPolicy().Question || r.Authority == nil {
		fmt.Println("missing policy or authority")
		return sdk.RuntimeResult{}, errors.New("missing policy or authority")
	}
	local, done := context.WithTimeout(ctx, 10*time.Second)
	defer done()
	answer, err := r.RequestInteraction(local, sdk.RuntimeInteractionRequest{Kind: "question", Tool: "ask_user", Environment: "sandbox", Prompt: "private e2e question"})
	if err == nil && (answer.Decision != "answer" || answer.Answer != "private e2e reply") {
		err = errors.New("invalid e2e answer")
	}
	if err != nil {
		fmt.Println("interaction error", err)
		return sdk.RuntimeResult{}, err
	}
	fmt.Println("delivered")
	return sdk.RuntimeResult{Status: "success", Output: map[string]any{"ok": true}}, nil
}

func main() {
	var input options
	if err := json.NewDecoder(os.Stdin).Decode(&input); err != nil {
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	go func() { _, _ = io.Copy(io.Discard, os.Stdin); cancel() }()
	worker, err := sdk.NewRuntimeWorker(sdk.RuntimeWorkerConfig{PlatformURL: input.Platform, Transport: sdk.RuntimeTransportMode(input.Mode),
		DataDir: input.Dir, AgentID: input.Agent, AgentToken: input.Token, NodeID: input.Node, RequireTokenOnly: true, ClaimWait: time.Second, CommandWait: time.Second,
		RetryMinimum: 50 * time.Millisecond, RetryMaximum: 150 * time.Millisecond, HeartbeatInterval: time.Second,
		OptionalFeatures: []string{sdk.RuntimeInteractionFeature, sdk.RuntimeQuestionFeature}, OnReady: func(sdk.RuntimeReadyPayload) { fmt.Println("ready") },
		Handler: sdk.RuntimeHandlerFunc(handle)})
	if err == nil {
		err = worker.Start(ctx)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		fmt.Println("worker failure", err)
		os.Exit(1)
	}
}
