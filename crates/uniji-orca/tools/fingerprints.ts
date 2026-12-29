// Writes tests/fixtures/fingerprints.json from Orca's own fingerprint code, so the payload
// fingerprint the crate seals into every write is pinned to what Orca's host recomputes.
//
//   git -C <orca> archive v1.4.312 src/shared | tar -x -C <dir>
//   bun crates/uniji-orca/tools/fingerprints.ts <dir> > crates/uniji-orca/tests/fixtures/fingerprints.json

import { join } from 'node:path'

const root = process.argv[2]
if (!root) {
  console.error('usage: bun fingerprints.ts <directory holding Orca src/ at tag v1.4.312>')
  process.exit(2)
}
const {
  structuredAgentSessionPayloadFingerprint: payload,
  structuredAgentSessionCreateFingerprint: create
} = await import(
  join(root, 'src/shared/agent-session/lifecycle/operations/structured-agent-session-mutation.ts')
)

const sessionId = 'd1a2b3c4-0000-4000-8000-000000000001'
const writes = [
  { method: 'agentSession.send', sessionId, fields: { body: { kind: 'message', role: 'user', blocks: [{ type: 'text', text: 'Hello' }] } } },
  {
    method: 'agentSession.send',
    sessionId,
    fields: {
      body: {
        kind: 'message',
        role: 'user',
        blocks: [
          { type: 'text', text: 'Quote "this", then\na tab\tand é ✓ 🦀' },
          { type: 'image-ref', path: '/tmp/orca/attachments/shot.png' }
        ]
      },
      delivery: 'queue-if-active'
    }
  },
  { method: 'agentSession.cancel', sessionId, fields: {} },
  { method: 'agentSession.cancel', sessionId, fields: { turnId: 'turn-7' } },
  { method: 'agentSession.rewind', sessionId, fields: { itemId: 'orca:m-2', expectedEpoch: 'context-v1:7' } },
  { method: 'agentSession.rewind', sessionId, fields: { itemId: 'orca:m-2', expectedEpoch: 'epoch-1', restoreFiles: true } },
  { method: 'agentSession.send', sessionId, fields: { body: { kind: 'message', role: 'user', blocks: [{ type: 'text', text: '' }] }, n: 3, z: null, a: [1, 2] } }
].map((write) => ({ ...write, fingerprint: payload(write) }))

const creates = [
  { sessionId, worktree: 'path:/Users/demo/project', agent: 'claude' },
  { sessionId, worktree: 'id:wt-1', agent: 'codex' },
  {
    sessionId,
    worktree: 'id:wt-1',
    agent: 'claude',
    forkFrom: { sessionId: 'd1a2b3c4-0000-4000-8000-000000000002', throughItemId: 'claude:a-1' }
  }
].map((input) => ({
  ...input,
  fields: (({ sessionId: _, ...fields }) => fields)(input),
  fingerprint: create(input)
}))

console.log(JSON.stringify({ orca: 'v1.4.312', writes, creates }, null, 2))
