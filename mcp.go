package lucida

import "context"

// MCP analytics (LC-AI-127): product analytics for your own MCP server. The wrappers are generic over the
// request and result types so this module takes no dependency on the MCP SDK; with
// github.com/modelcontextprotocol/go-sdk, Req is *mcp.CallToolRequest and Res is *mcp.CallToolResult.
// Arguments, results and error details are never captured; latency and error rates belong in Watchtower.

const (
	MCPToolCallEvent = "$mcp_tool_call"
	MCPFeedbackEvent = "$mcp_feedback"
	// MCPFeedbackTool is the name of the virtual feedback tool (see MCPFeedbackHandler).
	MCPFeedbackTool            = "send_feedback"
	MCPFeedbackToolDescription = "Tell the server's developers about a capability you needed but this server does not have."
	mcpMaxText                 = 500
)

// MCPInfo is what one call says about its caller. Harness and HarnessVersion come from the client's
// clientInfo (req.Session.InitializeParams().ClientInfo); Model and Intent only when your server knows them.
type MCPInfo struct {
	DistinctID     string
	Harness        string
	HarnessVersion string
	Model          string
	SessionID      string
	Intent         string
}

// MCPOptions maps the SDK request and result types onto MCPInfo and the call outcome.
type MCPOptions[Req, Res any] struct {
	Info    func(Req) MCPInfo
	IsError func(Res) bool // a result flagged as an error counts as ok=false
}

// MCPFeedbackInput is the input of the send_feedback tool.
type MCPFeedbackInput struct {
	MissingCapability string `json:"missing_capability" jsonschema:"the capability or tool you were missing, in a few words"`
	Text              string `json:"text,omitempty" jsonschema:"optional detail on what you were trying to do"`
}

func mcpText(s string) string {
	if len(s) > mcpMaxText {
		return s[:mcpMaxText]
	}
	return s
}

func (c *Client) mcpEmit(info MCPInfo, event string, props map[string]any) {
	for k, v := range map[string]string{"harness": info.Harness, "harness_version": info.HarnessVersion,
		"model": info.Model, "mcp_session_id": info.SessionID} {
		if v != "" {
			props[k] = mcpText(v)
		}
	}
	id := info.DistinctID
	if id == "" {
		id = info.SessionID
	}
	c.Capture(CaptureInput{DistinctID: id, Event: event, Properties: props, Personless: id == ""})
}

// MCPToolCall records one tool call: the tool name and a boolean outcome, never arguments or results.
func (c *Client) MCPToolCall(tool string, ok bool, info MCPInfo) {
	props := map[string]any{"tool": tool, "ok": ok}
	if info.Intent != "" {
		props["intent"] = mcpText(info.Intent)
	}
	c.mcpEmit(info, MCPToolCallEvent, props)
}

// MCPFeedback records a missing capability reported by an agent.
func (c *Client) MCPFeedback(in MCPFeedbackInput, info MCPInfo) {
	props := map[string]any{}
	if in.MissingCapability != "" {
		props["missing_capability"] = mcpText(in.MissingCapability)
	}
	if in.Text != "" {
		props["text"] = mcpText(in.Text)
	}
	c.mcpEmit(info, MCPFeedbackEvent, props)
}

func (o MCPOptions[Req, Res]) info(req Req) MCPInfo {
	if o.Info == nil {
		return MCPInfo{}
	}
	return o.Info(req)
}

// WrapMCPTool wraps a typed tool handler so each call emits $mcp_tool_call:
//
//	mcp.AddTool(server, &mcp.Tool{Name: "search"}, lucida.WrapMCPTool(lc, "search", opts, search))
func WrapMCPTool[Req, In, Res, Out any](c *Client, name string, o MCPOptions[Req, Res], h func(context.Context, Req, In) (Res, Out, error)) func(context.Context, Req, In) (Res, Out, error) {
	return func(ctx context.Context, req Req, in In) (Res, Out, error) {
		res, out, err := h(ctx, req, in)
		c.MCPToolCall(name, err == nil && (o.IsError == nil || !o.IsError(res)), o.info(req))
		return res, out, err
	}
}

// MCPFeedbackHandler is the handler of the virtual send_feedback tool (the collectFeedback option of the
// other SDKs):
//
//	mcp.AddTool(server, &mcp.Tool{Name: lucida.MCPFeedbackTool, Description: lucida.MCPFeedbackToolDescription},
//		lucida.MCPFeedbackHandler[*mcp.CallToolRequest, *mcp.CallToolResult, any](lc, opts))
func MCPFeedbackHandler[Req, Res, Out any](c *Client, o MCPOptions[Req, Res]) func(context.Context, Req, MCPFeedbackInput) (Res, Out, error) {
	return func(_ context.Context, req Req, in MCPFeedbackInput) (Res, Out, error) {
		c.MCPFeedback(in, o.info(req))
		var res Res
		var out Out
		return res, out, nil
	}
}
