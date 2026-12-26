// Uniji's hook for OpenCode, written by `uniji hooks install` and deleted by `uniji hooks uninstall`.
import { spawn } from "node:child_process"
import { appendFile } from "node:fs/promises"
import { homedir } from "node:os"
import { join } from "node:path"

const uniji = "/path/to/uniji"

/** The sessions whose start was raised, each with what its first prompt is still to carry. Outlives a reload. */
const starts = (globalThis[Symbol.for("uniji.starts")] ??= new Map())

/** What this process has said. Outlives a reload, and each directory loads the plugin. */
const logged = (globalThis[Symbol.for("uniji.logged")] ??= {})

/** Says each `kind` once, in OpenCode's log: OpenCode drops its server's standard error. */
async function logOnce(kind, message) {
  if (logged[kind]) return
  logged[kind] = true
  const data = process.env.XDG_DATA_HOME || join(homedir(), ".local/share")
  const told = `${message}. Said once per OpenCode process`
  const line = `timestamp=${new Date().toISOString()} level=WARN run=uniji message=${JSON.stringify(told)}\n`
  await appendFile(join(data, "opencode/log/opencode.log"), line).catch(() => console.error(told))
}

const logSilence = (event, why) =>
  logOnce("silence", `Uniji's hooks do not run, first on ${event}: ${why}. Calls and prompts go on without them`)

const logUnplaced = (tool, why) =>
  logOnce("unplaced", `Uniji's hooks on one MCP tool do not run, since its server is not known, first on ${tool}: ${why}. Calls go on without them`)

function answered(said) {
  if (!said.trim()) return {}
  try {
    return JSON.parse(said)
  } catch {
    // The parser's own message quotes the text, which may hold a secret.
    throw new Error("its answer is not JSON")
  }
}

/** Has `uniji` run the event's hooks. One that is missing, too old or fails answers nothing, and the event goes on. */
async function raise(event, payload) {
  try {
    const env = { ...process.env }
    // The background service may have been started from the shell of an agent Uniji hosts, and is not that agent.
    if (env.OPENCODE_CLIENT !== "acp") delete env.UNIJI_ADAPTER
    const input = JSON.stringify(payload)
    const said = await new Promise((resolve, reject) => {
      const child = spawn(uniji, ["hook", event, "--agent", "opencode"], { env, stdio: ["pipe", "pipe", "inherit"] })
      let out = ""
      child.on("error", reject)
      child.stdout.setEncoding("utf8").on("data", (text) => (out += text))
      child.on("close", (code, signal) =>
        code === 0 ? resolve(out) : reject(new Error(`${uniji} exited with ${code ?? signal}`)),
      )
      child.stdin.on("error", () => {})
      child.stdin.end(input)
    })
    return answered(said)
  } catch (error) {
    await logSilence(event, error.message)
    return {}
  }
}

function contentOf(result) {
  if (Array.isArray(result.content)) return result.content
  const { content = result.output } = result
  if (content === undefined) return []
  return [{ type: "text", text: typeof content === "string" ? content : JSON.stringify(content) }]
}

const unplaced = (parts) => parts?.map(({ mention, ...part }) => part)

export default {
  id: "uniji",
  setup: async (ctx) => {
    const pending = new Map()
    const later = (sessionID, text) => pending.set(sessionID, [...(pending.get(sessionID) ?? []), text])

    const session = (sessionID) => ctx.session.get({ sessionID }).catch(() => undefined)

    /** The session a person opened: a sub-agent's calls are its parent's, as in every other agent. */
    async function opened(sessionID) {
      const { parentID } = (await session(sessionID)) ?? {}
      return parentID ? opened(parentID) : sessionID
    }

    const listed = (tool, list, none) =>
      list.catch(async (error) => {
        await logUnplaced(tool, error?.message ?? error)
        return none
      })

    /** A release before 2.4.0 gives the call's name alone, so its namespace is looked up. */
    const registered = async (tool) => (await listed(tool, ctx.tool.list(), [])).find(({ id }) => id === tool)

    async function mcp({ tool, info: told }) {
      const info = told ?? (await registered(tool))
      const { namespace } = info?.options ?? {}
      if (!namespace) return undefined
      const { data } = await listed(tool, ctx.mcp.list(), { data: [] })
      const server = data.find(({ name }) => name.replace(/[^a-zA-Z0-9_-]/g, "_") === namespace)
      return server && { server: server.name, name: info.name }
    }

    const call = async (event) => ({
      session_id: await opened(event.sessionID),
      cwd: ctx.location.directory,
      tool_name: event.tool,
      tool_input: event.input,
      tool_use_id: event.id,
      mcp: await mcp(event),
    })

    await ctx.tool.hook("execute.before", async (event) => {
      const said = await raise("PreToolUse", await call(event))
      if (said.deny !== undefined) throw new Error(said.deny)
      if (said.input !== undefined) event.input = said.input
      if (said.context) later(event.sessionID, said.context)
    })

    await ctx.tool.hook("execute.after", async (event) => {
      const gave = event.status === "error" ? { error: event.error.message } : { tool_response: event.result }
      const { context } = await raise("PostToolUse", { ...(await call(event)), ...gave })
      if (!context) return
      // A Code Mode program reads a call's output alone, so the model would never see content added to it.
      if (event.codemode) return later(event.sessionID, context)
      if (event.status === "error") {
        const { message, error, metadata } = event.error
        event.error = new event.error.constructor({ message: `${message}\n\n${context}`, error, metadata })
      } else {
        event.result = { ...event.result, content: [...contentOf(event.result), { type: "text", text: context }] }
      }
    })

    await ctx.session.hook("context", (event) => {
      const said = pending.get(event.sessionID)
      if (!said) return
      pending.delete(event.sessionID)
      event.system.push({ type: "text", text: said.join("\n\n") })
    })

    await ctx.session.hook("prompt", async (event) => {
      const { sessionID } = event
      const { parentID, fork, time } = (await session(sessionID)) ?? {}
      if (parentID) return
      const envelope = { session_id: sessionID, cwd: ctx.location.directory }
      if (!starts.has(sessionID)) {
        const source = time?.busy ? "resume" : fork ? "fork" : "startup"
        starts.set(sessionID, raise("SessionStart", { ...envelope, source }))
      }
      const start = await starts.get(sessionID)
      const said = await raise("UserPromptSubmit", { ...envelope, prompt: event.prompt.text })
      if (said.deny !== undefined) {
        // OpenCode answers a refused prompt with a bare error, so the reason goes where the person reads.
        const refusal = {
          text: `A Uniji hook refused the person's last prompt, which you were not shown: ${said.deny}`,
          description: `Prompt refused by a hook: ${said.deny}`,
        }
        await ctx.session.synthetic({ sessionID, ...refusal, resume: false }).catch(() => {})
        throw new Error(said.deny)
      }
      if (said.input !== undefined) {
        const { files, agents, skills } = event.prompt
        // A mention is a place in the text it replaces.
        const attached = { files: unplaced(files), agents: unplaced(agents), skills: unplaced(skills) }
        event.prompt = { ...event.prompt, ...attached, text: said.input }
      }
      const first = starts.get(sessionID) === undefined ? undefined : start?.context
      starts.set(sessionID, undefined)
      const added = [first, said.context].filter(Boolean)
      if (added.length) event.prompt.text = [event.prompt.text, ...added].join("\n\n")
    })
  },
}
