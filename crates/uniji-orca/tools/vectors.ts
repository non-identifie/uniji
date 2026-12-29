// Writes tests/fixtures/vectors.json from Orca's own E2EE v2 code, so the crate's handshake and
// framing are pinned to what Orca computes rather than to a reading of it.
//
//   git -C <orca> archive v1.4.312 src/shared/remote-runtime | tar -x -C <dir>
//   (cd <dir> && bun add tweetnacl@1.0.3 @noble/hashes@1.8.2)
//   bun crates/uniji-orca/tools/vectors.ts <dir> > crates/uniji-orca/tests/fixtures/vectors.json

import { join } from 'node:path'

const root = process.argv[2]
if (!root) {
  console.error('usage: bun vectors.ts <directory holding Orca src/ at tag v1.4.312>')
  process.exit(2)
}
const e2ee = join(root, 'src/shared/remote-runtime/e2ee')
const nacl = (await import(join(root, 'node_modules/tweetnacl/nacl-fast.js'))).default
const contract = await import(join(e2ee, 'mobile-e2ee-v2-contract.ts'))
const framing = await import(join(e2ee, 'mobile-e2ee-v2-framing.ts'))
const schedule = await import(join(e2ee, 'paired-e2ee-v2-key-schedule.ts'))
const { PairedE2EEV2ClientSession } = await import(join(e2ee, 'paired-e2ee-v2-client-session.ts'))
const { NODE_PAIRED_E2EE_PRIMITIVES } = await import(join(e2ee, 'node/paired-e2ee-node-primitives.ts'))

const filled = (byte: number) => new Uint8Array(32).fill(byte)
const hex = (bytes: Uint8Array) => Buffer.from(bytes).toString('hex')
const b64 = (bytes: Uint8Array) => Buffer.from(bytes).toString('base64')

const client = nacl.box.keyPair.fromSecretKey(filled(0x11))
const host = nacl.box.keyPair.fromSecretKey(filled(0x22))
const clientNonce = filled(0x33)
const desktopNonce = filled(0x44)

const session = PairedE2EEV2ClientSession.create({
  primitives: NODE_PAIRED_E2EE_PRIMITIVES,
  desktopPublicKeyB64: b64(host.publicKey),
  transport: 'direct',
  clientKeyPair: client,
  clientNonce
})
const hello = session.hello
const ready = {
  type: 'e2ee_ready',
  v: 2,
  desktopPublicKeyB64: b64(host.publicKey),
  clientNonceB64: hello.clientNonceB64,
  desktopNonceB64: b64(desktopNonce),
  selection: { framing: 2, payloadKinds: ['text', 'binary'] },
  context: hello.context
}
const handshake = contract.validateMobileE2EEV2Handshake(hello, ready)
if (!handshake || !session.acceptReady(ready)) {
  throw new Error('Orca refused its own handshake')
}
const transcript = contract.encodeMobileE2EEV2Transcript(handshake)
const sharedSecret = nacl.box.before(host.publicKey, client.secretKey)
const keys = schedule.derivePairedE2EEV2KeySchedule({
  sharedSecret,
  transcript,
  clientNonce,
  desktopNonce
})

const auth = JSON.stringify({
  type: 'e2ee_auth',
  v: 2,
  transcriptHashB64: session.transcriptHashB64,
  deviceToken: 'ab'.repeat(24),
  clientCapabilities: ['agent-session.structured.v1']
})
const request = JSON.stringify({ id: 'r1', method: 'status.get', params: {} })
const toHost = [auth, request].map((plaintext) => ({ plaintext, frame: session.sealText(plaintext) }))

const reply = JSON.stringify({ type: 'e2ee_authenticated', v: 2, transcriptHashB64: session.transcriptHashB64 })
const sealToClient = (payload: Uint8Array, payloadKind: 'text' | 'binary', counter: bigint) =>
  framing.sealMobileE2EEV2Frame({
    payload,
    key: keys.desktopToMobileKey,
    sessionId: keys.sessionId,
    direction: 'desktop-to-mobile',
    payloadKind,
    counter
  })
const toClient = [
  { kind: 'text', counter: 0, plaintext: reply, frame: b64(sealToClient(Buffer.from(reply), 'text', 0n)) },
  {
    kind: 'binary',
    counter: 1,
    payloadHex: '00010203',
    frameHex: hex(sealToClient(Uint8Array.of(0, 1, 2, 3), 'binary', 1n))
  }
]

console.log(
  JSON.stringify(
    {
      orca: 'v1.4.312',
      clientSecretKeyHex: hex(client.secretKey),
      hostSecretKeyHex: hex(host.secretKey),
      hostPublicKeyB64: b64(host.publicKey),
      clientNonceHex: hex(clientNonce),
      desktopNonceHex: hex(desktopNonce),
      hello,
      ready,
      transcriptHex: hex(transcript),
      agreedHex: hex(sharedSecret),
      transcriptHashHex: hex(keys.transcriptHash),
      toHostHex: hex(keys.mobileToDesktopKey),
      toClientHex: hex(keys.desktopToMobileKey),
      sessionIdHex: hex(keys.sessionId),
      toHost,
      toClient
    },
    null,
    2
  )
)
