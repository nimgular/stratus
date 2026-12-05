## stratus/serve — the runtime.
##
## initIoRing + initPool + accept loop + one task per connection. The only
## module that touches std/httpserver's mutable connection; everything below
## is values.

import std/[result, strutils, cpuinfo]
import std/httpserver
import std/http/httpmsg
import std/ioring
import std/threadpool
import vessel
import stratus/http

type
  Config* = object
    port*: uint16
    bodyLimit*: int
    headMs*: int
    requestMs*: int
    idleMs*: int
    maxRequests*: int
    serverName*: string
    checkTargets*: bool
    compression*: bool
    poolSize*: int

proc defaultConfig*(port: uint16): Config =
  Config(port: port,
         bodyLimit: 1024 * 1024,
         headMs: DefaultHeadMs,
         requestMs: DefaultRequestMs,
         idleMs: DefaultIdleMs,
         maxRequests: DefaultMaxRequests,
         serverName: "",
         checkTargets: true,
         compression: false,
         # The pool default is deliberately small: on this workload 13 workers
         # (cores-1) burn more CPU and have worse p99 than 4. See
         # benchmarks/README.md and docs/enhancements/scheduling.md.
         poolSize: max(2, min(4, cpuinfo.countProcessors() div 2)))

# --------------------------------------------------------------- request --

proc requestOf(c: var HttpConnection; tags: HttpTags; bodyLimit: int): Request {.passive, raises.} =
  result = Request(headers: newSeq[Header](), peer: "")
  result.methodTag = c.meth
  result.meth = ""          # materialised lazily by methodName()
  result.path = c.path
  result.query = c.query
  result.peer = $c.peer

  # Count first, then fill: one allocation instead of geometric seq growth.
  var n = 0
  for t in c.request.headers:
    if t != tag(tXhdr):
      inc n
  for (name, value) in c.request.otherHeaders:
    inc n
  result.headers = newSeq[Header](n)
  var i = 0
  for t in c.request.headers:
    if t == tag(tXhdr):
      continue
    result.headers[i].name = tags.name(t)
    result.headers[i].value = c.request.getStr(t)
    inc i
  for (name, value) in c.request.otherHeaders:
    result.headers[i].name = name
    result.headers[i].value = value
    inc i

  try:
    result.body = c.readBody(bodyLimit)
  except:
    result.tooLarge = true
    result.body = ""

# --------------------------------------------------------------- response --

proc addHeaders(m: var HttpMsg; h: Headers) =
  var i = 0
  while i < h.len:
    m.addOtherHeader(h[i].name, h[i].value)
    inc i

proc emit*(x: Exchange; c: var HttpConnection; m: var HttpMsg) {.passive, raises.} =
  ## Serialize exactly one response. next() already decided framing rules
  ## for HEAD, 204 and 304; this only adds the headers and the body.
  ## The message is reused per connection: one buffer instead of one per response.
  m.reset()
  c.prepare(m, x.pending.status)
  addHeaders(m, x.pending.headers)

  case x.pending.body
  of bkEmpty:
    c.respond(m, "")
  of bkBytes:
    c.respond(m, x.pending.data)
  of bkStream:
    c.beginStream(m)
    var buf: array[4096, char] = default(array[4096, char])
    while true:
      let n = read(x.pending.src, buf)
      if n <= 0:
        break
      c.write(toOpenArray(buf, 0, n - 1))
    c.finish()
  of bkUpgrade:
    ## The upgraded protocol owns the connection now. The 101 is written by
    ## hand: `prepare` would add `Connection: close` (the request is not
    ## keep-alive) and the handler's headers are the whole response.
    let fd = c.fd
    var (rd, wr) = c.takeStreams()
    var head = "HTTP/1.1 101 Switching Protocols\r\n"
    var i = 0
    while i < x.pending.headers.len:
      head.add x.pending.headers[i].name
      head.add ": "
      head.add x.pending.headers[i].value
      head.add "\r\n"
      inc i
    head.add "\r\n"
    wr.write(head)
    wr.flush()
    if x.upgradeHook != nil:
      x.upgradeHook(x, fd, rd, wr)
    else:
      wr.close()
      rd.close()

# -------------------------------------------------------------- serving --

proc serveConn*(sealed: Sealed; c: sink HttpConnection; cfg: Config) {.passive.} =
  ## One task per connection. Non-raising on purpose: delay() rejects a
  ## raises callee, because there is nobody to receive the error.
  var conn = c
  var res = initHttpMsg(sealed.tags)
  try:
    while conn.next():
      let req = requestOf(conn, sealed.tags, cfg.bodyLimit)
      let x = newExchange(req, sealed.graph.resolver().child(), sealed.tags,
                          afterMs(cfg.requestMs), -1)
      if req.tooLarge:
        x.fail(tooLarge(cfg.bodyLimit))
        emit(x, conn, res)
        conn.close()
        return
      answer(sealed, x)
      emit(x, conn, res)
  except ErrorCode:
    # Connection-level failure (client gone, socket error): close quietly.
    # Handler errors are already turned into a 500 by answer().
    discard

proc run*(sealed: Sealed; cfg: Config) {.passive, raises.} =
  initIoRing()
  # std/ioring starts the pool at import time (cores-1 workers) and initPool
  # is idempotent, so cfg.poolSize would otherwise be ignored. At startup,
  # before any connection is accepted, restart it with the requested size.
  if cfg.poolSize > 0 and cfg.poolSize != workerCount:
    shutdownPool()
    initPool(cfg.poolSize)
  else:
    initPool(cfg.poolSize)

  var s = listenHttp(cfg.port, sealed.tags)
  s.headMs = cfg.headMs
  s.requestMs = cfg.requestMs
  s.idleMs = cfg.idleMs
  s.maxRequests = cfg.maxRequests
  s.serverName = cfg.serverName
  s.checkTargets = cfg.checkTargets
  s.compression = cfg.compression

  while true:
    let c = s.accept()
    if c.isClosed:
      break
    # -1 lets the pool pick the lane; work stealing balances better than
    # spreading connections ourselves (measured: round-robin was 4-19% slower).
    submit(delay(serveConn(sealed, c, cfg)), -1)

  s.close()

proc run*(app: App; cfg: Config) {.passive, raises.} =
  let s = app.seal().need()
  run(s, cfg)
