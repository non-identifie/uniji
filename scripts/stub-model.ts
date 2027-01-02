// A model that answers each adapter's CLI from a script, so a live turn spends no token.

import type { Adapter } from "./adapter-check.ts";

export const STEPS = ["tool", "permission", "background", "stop", "subagent", "question", "after"] as const;
export type Step = (typeof STEPS)[number];

const MARK = "probe:";
/** The text a prompt carries to name the step the model plays. */
export const promptFor = (step: Step) => `${MARK}${step} Follow the script.`;
export const CHILD_PROMPT = `${MARK}child Reply ready.`;
/** Picked in the form, so the request that carries the answer to the model is a step of its own. */
export const ANSWER = `${MARK}answered`;
export const PROBE_FILE = "probe-permission.txt";

export type Seen = { step: string | undefined; steps: string[]; answered: boolean; hasTools?: boolean };
type Call = { name: string; namespace?: string; input: Record<string, unknown> };
export type Reply = { text: string } | { call: Call };

type CalledStep = Exclude<Step, "after" | "question">;
const CALLS: Record<Adapter, Record<CalledStep, Call> & { question?: Call }> = {
  "claude-agent-acp": {
    tool: { name: "Bash", input: { command: "echo probe-tool", description: "Echo" } },
    permission: { name: "Write", input: { file_path: `${PROBE_FILE}`, content: "probe\n" } },
    background: { name: "Bash", input: { command: "sleep 6; echo probe-background", description: "Wait", run_in_background: true } },
    stop: { name: "Bash", input: { command: "sleep 300; echo probe-stop", description: "Wait", run_in_background: true } },
    subagent: { name: "Agent", input: { description: "Probe child", prompt: CHILD_PROMPT, subagent_type: "general-purpose" } },
  },
  "codex-acp": {
    tool: { name: "exec_command", input: { cmd: "echo probe-tool" } },
    permission: {
      name: "exec_command",
      input: { cmd: `echo probe > ${PROBE_FILE}`, sandbox_permissions: "require_escalated", justification: "Write the probe file?" },
    },
    background: { name: "exec_command", input: { cmd: "sleep 8; echo probe-background", yield_time_ms: 250 } },
    stop: { name: "exec_command", input: { cmd: "sleep 300; echo probe-stop", yield_time_ms: 250 } },
    subagent: { name: "spawn_agent", namespace: "multi_agent_v1", input: { message: CHILD_PROMPT } },
    question: { name: "request_user_input_async", input: { questions: [{ title: "Which environment?", options: [ANSWER, "Neither"] }] } },
  },
};

type Block = { type: string; text?: string; content?: unknown };
type Message = { role?: string; type?: string; content?: string | Block[] };

const blocks = (message: Message): Block[] =>
  typeof message.content === "string" ? [{ type: "text", text: message.content }] : (message.content ?? []);

const isResult = (entry: Block | Message) => entry.type === "tool_result" || /_call_output$/.test(entry.type ?? "");

/** What a request asks for: the last step marked in its conversation, and whether a tool already answered it. */
export function readConversation(entries: Message[]): Seen {
  const seen: Seen = { step: undefined, steps: [], answered: false };
  for (const entry of entries) {
    if (isResult(entry)) seen.answered = true;
    if (entry.role !== "user") continue;
    for (const block of blocks(entry)) {
      if (isResult(block)) seen.answered = true;
      const step = block.text?.match(/probe:(\w+)/)?.[1];
      if (!step) continue;
      seen.step = step;
      seen.steps.push(step);
      seen.answered = false;
    }
  }
  return seen;
}

export function replyTo(adapter: Adapter, seen: Seen, hasTools: boolean, workspace: string): Reply {
  const call = CALLS[adapter][seen.step as keyof (typeof CALLS)[Adapter]];
  if (!hasTools || seen.answered || !call) return { text: seen.step === "child" ? "child ready" : `done ${seen.step ?? ""}`.trim() };
  if (call.name !== "Write") return { call };
  return { call: { ...call, input: { ...call.input, file_path: `${workspace}/${PROBE_FILE}` } } };
}

const sse = (events: { type: string }[]) =>
  new Response(events.map((event) => `event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`).join(""), {
    headers: { "Content-Type": "text/event-stream" },
  });

const unique = () => crypto.randomUUID().replaceAll("-", "");

export function messagesEvents(reply: Reply): { type: string; [key: string]: unknown }[] {
  const block =
    "text" in reply
      ? { type: "text", text: "" }
      : { type: "tool_use", id: `toolu_${unique()}`, name: reply.call.name, input: {} };
  const delta =
    "text" in reply
      ? { type: "text_delta", text: reply.text }
      : { type: "input_json_delta", partial_json: JSON.stringify(reply.call.input) };
  return [
    {
      type: "message_start",
      message: {
        id: `msg_${unique()}`,
        type: "message",
        role: "assistant",
        model: "claude-opus-5-5",
        content: [],
        stop_reason: null,
        stop_sequence: null,
        usage: { input_tokens: 10, output_tokens: 1 },
      },
    },
    { type: "content_block_start", index: 0, content_block: block },
    { type: "content_block_delta", index: 0, delta },
    { type: "content_block_stop", index: 0 },
    {
      type: "message_delta",
      delta: { stop_reason: "text" in reply ? "end_turn" : "tool_use", stop_sequence: null },
      usage: { output_tokens: 5 },
    },
    { type: "message_stop" },
  ];
}

export function responsesEvents(reply: Reply): { type: string; [key: string]: unknown }[] {
  const id = `resp_${unique()}`;
  const item =
    "text" in reply
      ? { type: "message", id: `msg_${unique()}`, role: "assistant", content: [{ type: "output_text", text: reply.text, annotations: [] }] }
      : {
          type: "function_call",
          id: `fc_${unique()}`,
          call_id: `call_${unique()}`,
          name: reply.call.name,
          ...(reply.call.namespace ? { namespace: reply.call.namespace } : {}),
          arguments: JSON.stringify(reply.call.input),
        };
  return [
    { type: "response.created", response: { id } },
    { type: "response.output_item.done", output_index: 0, item },
    {
      type: "response.completed",
      response: {
        id,
        usage: {
          input_tokens: 10,
          input_tokens_details: { cached_tokens: 0 },
          output_tokens: 5,
          output_tokens_details: { reasoning_tokens: 0 },
          total_tokens: 15,
        },
      },
    },
  ];
}

export type StubModel = { url: string; seen: Seen[]; overBudget: () => boolean; stop: () => void };

/** Past `budget` requests every further one is refused, so a turn that loops ends rather than runs on. */
export function startStubModel(adapter: Adapter, workspace: string, budget: number): StubModel {
  const seen: Seen[] = [];
  let requests = 0;
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    idleTimeout: 120,
    async fetch(request) {
      const path = new URL(request.url).pathname;
      if (path.endsWith("/count_tokens")) return Response.json({ input_tokens: 10 });
      const messages = path.endsWith("/messages");
      if (!messages && !path.endsWith("/responses")) return Response.json({ error: { message: "not served" } }, { status: 404 });
      requests++;
      if (requests > budget) return Response.json({ type: "error", error: { type: "invalid_request_error", message: "probe budget spent" } }, { status: 400 });
      const body = (await request.json()) as { tools?: unknown[]; messages?: Message[]; input?: Message[] };
      const hasTools = (body.tools?.length ?? 0) > 0;
      const read = readConversation(body.messages ?? body.input ?? []);
      seen.push({ ...read, hasTools });
      const reply = replyTo(adapter, read, hasTools, workspace);
      return sse(messages ? messagesEvents(reply) : responsesEvents(reply));
    },
  });
  return {
    url: `http://127.0.0.1:${server.port}`,
    seen,
    overBudget: () => requests > budget,
    stop: () => void server.stop(true),
  };
}
