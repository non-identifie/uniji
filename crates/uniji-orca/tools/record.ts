// Records what a paired Orca host answers, decrypted, for the fake host the crate's tests dial.
// Prints JSON holding real conversation text: scrub it before it reaches tests/fixtures/.
//
//   orca pair --address <host> --json | jq -r .result.pairingUrl > <link file>
//   bun crates/uniji-orca/tools/record.ts <dir as in vectors.ts> "$(cat <link file>)" > <recording>
//   orca pair revoke <deviceId>

import { join } from 'node:path'

const [root, link] = process.argv.slice(2)
if (!root || !link) {
  console.error('usage: bun record.ts <directory holding Orca src/> <orca://pair link>')
  process.exit(2)
}
const e2ee = join(root, 'src/shared/remote-runtime/e2ee')
const { createPairedE2EEClientHandshake } = await import(join(e2ee, 'paired-e2ee-client-handshake.ts'))
const { NODE_PAIRED_E2EE_PRIMITIVES } = await import(join(e2ee, 'node/paired-e2ee-node-primitives.ts'))

const CLIENT_CAPABILITIES = [
  'agent-session.structured.v1',
  'agent-session.structured.claude.v1',
  'agent-session.structured.registered-agents.v1',
  'agent-session.turn-item.v1'
]
const code = new URL(link).searchParams.get('code')!
const offer = JSON.parse(Buffer.from(code, 'base64url').toString('utf8'))

const handshake = createPairedE2EEClientHandshake({
  primitives: NODE_PAIRED_E2EE_PRIMITIVES,
  hostPublicKeyB64: offer.publicKeyB64,
  framing: 'v2',
  transport: 'direct',
  v2TokenCapabilities: true
})

type Step = { send?: unknown; receive?: unknown; close?: { code: number; reason: string } }
const steps: Step[] = []
const ws = new WebSocket(offer.endpoint)
let state: 'hello' | 'auth' | 'open' = 'hello'
const replies = new Map<string, (value: unknown) => void>()

const send = (request: Record<string, unknown>) => {
  steps.push({ send: request })
  ws.send(handshake.channel.sealText(JSON.stringify(request)))
}
const call = (id: string, method: string, params: unknown) =>
  new Promise((resolve) => {
    replies.set(id, resolve)
    send({ id, deviceToken: offer.deviceToken, method, params })
  })

ws.onopen = () => ws.send(handshake.helloText())
ws.onclose = (event) => {
  steps.push({ close: { code: event.code, reason: event.reason } })
}
ws.onmessage = async (event) => {
  const text = String(event.data)
  if (state === 'hello') {
    if (handshake.acceptReadyText(text) !== 'accepted') throw new Error(`ready refused: ${text}`)
    state = 'auth'
    ws.send(
      await handshake.sealAuth(
        { kind: 'token', deviceToken: offer.deviceToken },
        { clientCapabilities: CLIENT_CAPABILITIES }
      )
    )
    return
  }
  const plaintext = handshake.channel.openText(text)
  if (plaintext === null) throw new Error('a frame failed to open')
  const message = JSON.parse(plaintext)
  if (state === 'auth') {
    if (handshake.classifyAuthReply(plaintext).kind !== 'authenticated') {
      throw new Error(`auth refused: ${plaintext}`)
    }
    state = 'open'
    void run()
    return
  }
  if (message._keepalive) return
  steps.push({ receive: message })
  const resolve = replies.get(message.id)
  if (resolve && !message.streaming) {
    replies.delete(message.id)
    resolve(message)
  }
}

async function run() {
  await call('status', 'status.get', {})
  send({
    id: 'sessions',
    deviceToken: offer.deviceToken,
    method: 'agentSession.subscribeStatus',
    params: {}
  })
  await Bun.sleep(3000)
  ws.close(1000)
  await Bun.sleep(200)
  console.log(JSON.stringify({ orca: 'v1.4.312', capabilities: CLIENT_CAPABILITIES, steps }, null, 2))
  process.exit(0)
}
