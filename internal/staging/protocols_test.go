package staging

import "testing"

func TestClassifyAnthropicAndChatSSEFrames(t *testing.T) {
	anthCases := []struct {
		name string
		raw  string
		want FrameKind
	}{
		{
			name: "Anthropic ping",
			raw:  "event: ping\ndata: {\"type\":\"ping\"}\n\n",
			want: FrameNonCommitting,
		},
		{
			name: "Anthropic message_start",
			raw:  "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\"}}\n\n",
			want: FrameNonCommitting,
		},
		{
			name: "Anthropic 空 text block start",
			raw:  "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
			want: FrameNonCommitting,
		},
		{
			name: "Anthropic signature_delta",
			raw:  "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"signature_delta\",\"signature\":\"abc\"}}\n\n",
			want: FrameNonCommitting,
		},
		{
			name: "Anthropic text_delta",
			raw:  "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"Hello\"}}\n\n",
			want: FrameCommitting,
		},
		{
			name: "Anthropic tool_use block start",
			raw:  "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"content_block\":{\"type\":\"tool_use\",\"id\":\"tu_1\",\"name\":\"read\"}}\n\n",
			want: FrameCommitting,
		},
		{
			name: "Anthropic 流前 overloaded_error",
			raw:  "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded\"}}\n\n",
			want: FrameStagingAbort,
		},
	}
	for _, tc := range anthCases {
		t.Run(tc.name, func(t *testing.T) {
			got, _, _ := ClassifySSEFrameByProtocol("messages", []byte(tc.raw))
			if got != tc.want {
				t.Fatalf("期望 %v, 实际 %v", tc.want, got)
			}
		})
	}

	chatCases := []struct {
		name string
		raw  string
		want FrameKind
	}{
		{
			name: "Chat 空 role delta 首帧",
			raw:  "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}\n\n",
			want: FrameNonCommitting,
		},
		{
			name: "Chat 实质文本 delta",
			raw:  "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi\"},\"finish_reason\":null}]}\n\n",
			want: FrameCommitting,
		},
		{
			name: "Chat 实质 tool_calls delta",
			raw:  "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\"}]},\"finish_reason\":null}]}\n\n",
			want: FrameCommitting,
		},
		{
			name: "Chat 流内 error 对象",
			raw:  "data: {\"error\":{\"message\":\"upstream overloaded\",\"type\":\"server_error\"}}\n\n",
			want: FrameStagingAbort,
		},
		{
			name: "Chat finish_reason=error",
			raw:  "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"error\"}]}\n\n",
			want: FrameStagingAbort,
		},
		{
			name: "Chat 未输出即 DONE",
			raw:  "data: [DONE]\n\n",
			want: FrameStagingAbort,
		},
	}
	for _, tc := range chatCases {
		t.Run(tc.name, func(t *testing.T) {
			got, _, _ := ClassifySSEFrameByProtocol("chat_completions", []byte(tc.raw))
			if got != tc.want {
				t.Fatalf("期望 %v, 实际 %v", tc.want, got)
			}
		})
	}
}
