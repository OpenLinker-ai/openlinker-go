package openlinker_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	openlinker "github.com/OpenLinker-ai/openlinker-go"
)

func TestListSharedAgents(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.RequestURI != "/api/v1/collaboration/shared-agents" || r.ContentLength != 0 {
			t.Errorf("unexpected request: %s %s, length %d", r.Method, r.RequestURI, r.ContentLength)
		}
		if r.Header.Get("Authorization") != "Bearer ol_user_test" {
			t.Error("expected the user token")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[
			{"id":"agent-1","slug":"editor","name":"Editor","description":"Review","role":"manager","connection_mode":"runtime","grant_id":"grant-1","grant_version":4294967297,"can_run":false,"connection_status":"missing_feature"},
			{"id":"agent-2","slug":"writer","name":"Writer","description":"","role":"caller","connection_mode":"direct_http","grant_id":"grant-2","grant_version":2,"can_run":true}
		]}`))
	}))
	defer server.Close()
	client, err := openlinker.NewClient(server.URL+"/api/v1", openlinker.WithUserToken("ol_user_test"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := client.ListSharedAgents(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := openlinker.ListSharedAgentsResponse{Items: []openlinker.SharedAgent{
		{ID: "agent-1", Slug: "editor", Name: "Editor", Description: "Review", Role: "manager", ConnectionMode: "runtime", GrantID: "grant-1", GrantVersion: 4294967297, CanRun: false, ConnectionStatus: "missing_feature"},
		{ID: "agent-2", Slug: "writer", Name: "Writer", Role: "caller", ConnectionMode: "direct_http", GrantID: "grant-2", GrantVersion: 2, CanRun: true},
	}}
	if !slices.Equal(result.Items, want.Items) {
		t.Fatalf("shared agents = %+v, want %+v", result.Items, want.Items)
	}
}

func TestListSharedAgentsDistinguishesEmptyAndHidden(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") == "Bearer ol_user_read" {
			_, _ = w.Write([]byte(`{"items":[]}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":"NOT_FOUND","message":"resource unavailable"}}`))
	}))
	defer server.Close()
	client, err := openlinker.NewClient(server.URL, openlinker.WithUserToken("ol_user_read"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := client.ListSharedAgents(context.Background())
	if err != nil || result == nil || result.Items == nil || len(result.Items) != 0 {
		t.Fatalf("empty list = %+v, error = %v", result, err)
	}
	denied, err := openlinker.NewClient(server.URL, openlinker.WithUserToken("ol_user_denied"))
	if err != nil {
		t.Fatal(err)
	}
	result, err = denied.ListSharedAgents(context.Background())
	var apiErr *openlinker.Error
	if result != nil || !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusNotFound || apiErr.Code != "NOT_FOUND" {
		t.Fatalf("hidden list = %+v, error = %v", result, err)
	}
}
