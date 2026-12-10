// Probe: gRPC to the Firestore emulator through the plain HttpClient over undici h2c.
// 1. Commit + GetDocument: grpc-status arrives in the trailers.
// 2. GetDocument of a missing doc: trailers-only response (status in the headers).
// 3. Listen: a bidi stream. A second AddTarget is written only after the first
//    response message arrived, so an answer for target 2 proves full duplex.
//
//   firebase emulators:start --only firestore --project demo-effect-firebase
//   node scratchpad/grpc-trailers-probe.ts
import { NodeHttpClient } from "@effect/platform-node"
import { Console, Effect, Queue, Stream } from "effect"
import { HttpBody, HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http"
import { ProtobufReader, ProtobufWriter } from "effect/protobuf"

const origin = "http://127.0.0.1:8080"
const database = "projects/demo-effect-firebase/databases/(default)"
const docName = `${database}/documents/probe/trailers-${Date.now()}`
const { Len, Varint } = ProtobufWriter.WireType

const frame = (message: Uint8Array): Uint8Array => {
  const out = new Uint8Array(5 + message.length)
  new DataView(out.buffer).setUint32(1, message.length)
  out.set(message, 5)
  return out
}

const deframe = <E, R>(bytes: Stream.Stream<Uint8Array, E, R>): Stream.Stream<Uint8Array, E, R> =>
  Stream.suspend(() => {
    let buffer = new Uint8Array(0)
    return Stream.flatMap(bytes, (chunk) => {
      const joined = new Uint8Array(buffer.length + chunk.length)
      joined.set(buffer)
      joined.set(chunk, buffer.length)
      const messages: Array<Uint8Array> = []
      let offset = 0
      while (joined.length - offset >= 5) {
        const length = new DataView(joined.buffer, joined.byteOffset + offset).getUint32(1)
        if (joined.length - offset < 5 + length) break
        messages.push(joined.slice(offset + 5, offset + 5 + length))
        offset += 5 + length
      }
      buffer = joined.slice(offset)
      return Stream.fromIterable(messages)
    })
  })

const grpcRequest = (method: string, body: Stream.Stream<Uint8Array>) =>
  HttpClientRequest.post(`${origin}/google.firestore.v1.Firestore/${method}`).pipe(
    HttpClientRequest.setHeaders({
      te: "trailers",
      authorization: "Bearer owner",
      "google-cloud-resource-prefix": database,
      "x-goog-request-params": `database=${encodeURIComponent(database)}`
    }),
    HttpClientRequest.setBody(HttpBody.stream(Stream.map(body, frame), "application/grpc"))
  )

const statusOf = (response: HttpClientResponse.HttpClientResponse) =>
  Effect.gen(function*() {
    const messages = yield* Stream.runCollect(deframe(response.stream))
    const trailers = yield* response.trailers
    return {
      httpStatus: response.status,
      messages: messages.length,
      headerStatus: response.headers["grpc-status"],
      trailerStatus: trailers["grpc-status"],
      trailerMessage: trailers["grpc-message"]
    }
  })

const commitRequest = () => {
  const w = ProtobufWriter.make()
  w.tag(1, Len).string(database)
  w.tag(2, Len).fork()
  w.tag(1, Len).fork()
  w.tag(1, Len).string(docName)
  w.join()
  w.join()
  return w.finish().slice()
}

const getDocumentRequest = (name: string) => {
  const w = ProtobufWriter.make()
  w.tag(1, Len).string(name)
  return w.finish().slice()
}

const addTarget = (targetId: number) => {
  const w = ProtobufWriter.make()
  w.tag(1, Len).string(database)
  w.tag(2, Len).fork()
  w.tag(3, Len).fork()
  w.tag(2, Len).string(docName)
  w.join()
  w.tag(5, Varint).int32(targetId)
  w.join()
  return w.finish().slice()
}

const changeTypes = ["NO_CHANGE", "ADD", "REMOVE", "CURRENT", "RESET"]

const readListenResponse = (bytes: Uint8Array) => {
  const r = ProtobufReader.make(bytes)
  let kind = "other"
  let type = "NO_CHANGE"
  const targetIds: Array<number> = []
  while (!r.isDone()) {
    const tag = r.tag()
    if (ProtobufReader.fieldNumber(tag) === 2) {
      kind = "targetChange"
      const t = r.delimited()
      while (!t.isDone()) {
        const inner = t.tag()
        const field = ProtobufReader.fieldNumber(inner)
        if (field === 1) type = changeTypes[t.int32()] ?? "?"
        else if (field === 2 && ProtobufReader.wireType(inner) === Len) {
          const packed = t.delimited()
          while (!packed.isDone()) targetIds.push(packed.int32())
        } else if (field === 2) targetIds.push(t.int32())
        else t.skip(inner)
      }
    } else if (ProtobufReader.fieldNumber(tag) === 3) {
      kind = "documentChange"
      r.skip(tag)
    } else {
      r.skip(tag)
    }
  }
  return { kind, type, targetIds }
}

const unary = Effect.gen(function*() {
  const client = yield* HttpClient.HttpClient
  const commit = yield* client.execute(grpcRequest("Commit", Stream.make(commitRequest())))
  yield* Console.log("Commit", yield* statusOf(commit))
  const found = yield* client.execute(grpcRequest("GetDocument", Stream.make(getDocumentRequest(docName))))
  yield* Console.log("GetDocument (exists)", yield* statusOf(found))
  const missing = yield* client.execute(
    grpcRequest("GetDocument", Stream.make(getDocumentRequest(`${database}/documents/probe/missing`)))
  )
  yield* Console.log("GetDocument (missing)", yield* statusOf(missing))
})

const listen = Effect.gen(function*() {
  const client = yield* HttpClient.HttpClient
  const outgoing = yield* Queue.unbounded<Uint8Array, Queue.Done>()
  yield* Queue.offer(outgoing, addTarget(1))
  const response = yield* client.execute(grpcRequest("Listen", Stream.fromQueue(outgoing)))
  yield* Console.log("Listen response head", response.status, response.headers["content-type"])
  let sentSecond = false
  yield* deframe(response.stream).pipe(
    Stream.map(readListenResponse),
    Stream.tap((message) => Console.log("  ←", message)),
    Stream.tap((message) =>
      Effect.gen(function*() {
        if (!sentSecond && message.kind === "targetChange") {
          sentSecond = true
          yield* Console.log("  → AddTarget 2, written after the first response message")
          yield* Queue.offer(outgoing, addTarget(2))
        }
      })
    ),
    Stream.takeUntil((message) => message.type === "CURRENT" && message.targetIds.includes(2)),
    Stream.runDrain
  )
  yield* Console.log("Listen: target 2 is CURRENT, so the request body stayed writable after the response began")
  yield* Queue.end(outgoing)
})

Effect.gen(function*() {
  yield* unary
  yield* listen.pipe(Effect.timeout("10 seconds"))
}).pipe(
  Effect.provide(NodeHttpClient.layerUndiciOptions({ allowH2: true, useH2c: true } as any)),
  Effect.runPromise
).then(
  () => process.exit(0),
  (error) => {
    console.error(error)
    process.exit(1)
  }
)
