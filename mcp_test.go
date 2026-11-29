package lucida

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type fakeReq struct{ session string }
type fakeRes struct{ isError bool }

func TestWrapMCPToolEmitsCallWithoutArguments(t *testing.T) {
	c := NewTestClientWithFlags(nil)
	o := MCPOptions[*fakeReq, *fakeRes]{
		Info: func(r *fakeReq) MCPInfo {
			return MCPInfo{Harness: "claude-code", SessionID: r.session, Intent: "find docs"}
		},
		IsError: func(r *fakeRes) bool { return r != nil && r.isError },
	}
	ok := WrapMCPTool(c, "search", o, func(context.Context, *fakeReq, string) (*fakeRes, any, error) {
		return &fakeRes{}, "secret result", nil
	})
	flagged := WrapMCPTool(c, "flagged", o, func(context.Context, *fakeReq, string) (*fakeRes, any, error) {
		return &fakeRes{isError: true}, nil, nil
	})
	failed := WrapMCPTool(c, "failed", o, func(context.Context, *fakeReq, string) (*fakeRes, any, error) { return nil, nil, errors.New("leak") })
	ctx := context.Background()
	ok(ctx, &fakeReq{"s1"}, "secret arg")
	flagged(ctx, &fakeReq{"s1"}, "")
	if _, _, err := failed(ctx, &fakeReq{"s1"}, ""); err == nil {
		t.Fatal("error must pass through")
	}
	ev := c.Captured()
	if len(ev) != 3 {
		t.Fatalf("events = %d", len(ev))
	}
	p := ev[0].Properties
	if ev[0].Event != MCPToolCallEvent || ev[0].DistinctID != "s1" || p["tool"] != "search" || p["ok"] != true ||
		p["harness"] != "claude-code" || p["mcp_session_id"] != "s1" || p["intent"] != "find docs" {
		t.Fatalf("first = %+v", ev[0])
	}
	if ev[1].Properties["ok"] != false || ev[2].Properties["ok"] != false {
		t.Fatalf("outcomes = %v %v", ev[1].Properties["ok"], ev[2].Properties["ok"])
	}
	for _, e := range ev {
		for k, v := range e.Properties {
			if s, _ := v.(string); strings.Contains(s, "secret") || strings.Contains(s, "leak") {
				t.Fatalf("%s leaked %q", k, s)
			}
		}
	}
}

func TestMCPFeedbackHandler(t *testing.T) {
	c := NewTestClientWithFlags(nil)
	h := MCPFeedbackHandler[*fakeReq, *fakeRes, any](c, MCPOptions[*fakeReq, *fakeRes]{Info: func(r *fakeReq) MCPInfo { return MCPInfo{DistinctID: "u1"} }})
	if _, _, err := h(context.Background(), &fakeReq{}, MCPFeedbackInput{MissingCapability: "csv export"}); err != nil {
		t.Fatal(err)
	}
	ev := c.Captured()
	if len(ev) != 1 || ev[0].Event != MCPFeedbackEvent || ev[0].Properties["missing_capability"] != "csv export" {
		t.Fatalf("feedback = %+v", ev)
	}
	if _, has := ev[0].Properties["text"]; has {
		t.Fatal("empty text must be omitted")
	}
}
