# Upgrade hand-off: the 101 goes out before the hook, the hook owns the
# streams, and the fd is the connection's original descriptor.
#
# The route answers `upgrade("websocket")` and registers an upgrade handler.
# The client reads the raw 101, sends four bytes, and gets them back from the
# hook. The hook asserts the fd is valid: it is what a WebSocket runtime uses
# to dup(2) a writer half or shutdown(2) the connection.

import std / [httpserver, ioring, threadpool, atomics, assertions, streamio,
              syncio, strutils]
import vessel
import stratus/http
import stratus/serve

let tags = newHttpTags()

var gPort: int = 0
var listening: int = 0
var clientDone: int = 0
var hookDone: int = 0
var received: string = ""

proc awaitFlag(flag: var int; name: string) =
  const BudgetMs = 10_000
  let start = monoNow()
  while atomicLoad(flag, moAcquire) == 0:
    if millisUntil(monoNow(), start) > BudgetMs: break
  assert atomicLoad(flag, moAcquire) == 1, name & " never finished"
  atomicStore(flag, 0, moRelease)

proc wsHandler(x: Exchange) {.passive.} =
  assert x.req.peer.len > 0, "the request must carry the peer address"
  var r = upgrade("websocket")
  r.setHeader("Upgrade", "websocket")
  r.setHeader("Connection", "Upgrade")
  r.setHeader("Sec-WebSocket-Accept", "acc")
  x.respond(r)
  x.onUpgrade(proc (x: Exchange; fd: cint; rd: sink Reader;
                    wr: sink Writer) {.passive.} =
    assert fd >= 0, "the upgrade must see the connection fd"
    var buf: array[16, char] = default(array[16, char])
    try:
      let n = rd.read(buf)
      if n > 0:
        var s = ""
        for i in 0 ..< n: s.add buf[i]
        received = s
        wr.write(toOpenArray(buf, 0, n - 1))
        wr.flush()
      wr.close()
      rd.close()
    except ErrorCode:
      wr.abort()
    atomicStore(hookDone, 1, moRelease))

proc serverChain() {.passive.} =
  let app = stratus(newGraph()).mount("/", routes().get("/ws", wsHandler))
  var sealed: Sealed
  try:
    sealed = app.seal().need()
  except:
    quit "seal failed"
  var s = try: listenHttp(0'u16, sealed.tags) except ErrorCode: quit "listen failed"
  gPort = int(boundPort(s.fd))
  atomicStore(listening, 1, moRelease)
  let c = s.accept()
  if not c.isClosed:
    serveConn(sealed, c, defaultConfig(0'u16))
  s.close()

proc clientChain() {.passive.} =
  try:
    var (r, w) = connect("127.0.0.1:" & $gPort, nil, afterMs(5000))
    w.write("GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
    w.flush()

    var head = ""
    var b: array[1, char] = default(array[1, char])
    while not head.endsWith("\r\n\r\n"):
      let n = r.read(b)
      assert n > 0, "the 101 head ended early"
      head.add b[0]
    assert head.contains("101 Switching Protocols"), head
    assert head.contains("Upgrade: websocket"), head
    assert head.contains("Connection: Upgrade"), head
    assert head.contains("Sec-WebSocket-Accept: acc"), head

    w.write("ping")
    w.flush()
    var echo: array[4, char] = default(array[4, char])
    var got = 0
    while got < 4:
      let n = r.read(toOpenArray(echo, got, 3))
      assert n > 0, "the echo ended early"
      got += n
    assert echo[0] == 'p' and echo[1] == 'i' and echo[2] == 'n' and
           echo[3] == 'g', "the hook did not echo the bytes"
    w.close()
    r.close()
  except ErrorCode as e:
    assert false, "client failed: " & $e
  atomicStore(clientDone, 1, moRelease)

proc main() =
  initIoRing()
  submit(delay(serverChain()), 0)
  let start = monoNow()
  while atomicLoad(listening, moAcquire) == 0:
    if millisUntil(monoNow(), start) > 5000: break
  assert atomicLoad(listening, moAcquire) == 1, "the listener never came up"
  submit(delay(clientChain()), 1)
  awaitFlag(clientDone, "client")
  awaitFlag(hookDone, "hook")
  assert received == "ping", "the hook received '" & received & "'"

main()

{.feature: "assumeSync".}  # test program: globals shared freely
