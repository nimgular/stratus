## stratus/http/exchange — the request/response exchange.
##
## No socket here: a Request is a value, so a handler can be driven in a test
## by building one. The HTTP adapter (server.nim) is the only place that
## touches std/httpserver.

import std/[strutils, uri]
import std/http/httpmsg
import std/streamio
import std/ioring
import std/result
import std/threadpool
import vessel
import ./types

type
  Request* = object
    meth*: string
    methodTag*: TagId
    path*: string
    query*: string
    headers*: Headers
    body*: string
    peer*: string
    tooLarge*: bool

  Handler* = proc (x: Exchange) {.passive, closure.}
    ## The only callable shape the kernel stores. Void, because delay() cannot
    ## capture a return value (H3); the response goes into the exchange.

  UpgradeHandler* = nil proc (x: Exchange; fd: cint; rd: sink Reader;
                              wr: sink Writer) {.passive.}
    ## The protocol behind an upgrade. It owns the streams from here on and
    ## runs until the upgraded session ends. `fd` is the connection's
    ## descriptor, valid until `takeStreams()`; it is for `dup(2)` and
    ## `shutdown(2)`, not for closing.

  Exchange* = ref object
    req*: Request
    params*: seq[(string, string)]
    scope*: Resolver
    deadline*: Deadline
    lane*: int
    resume*: Continuation
    pending*: Response
    answered*: bool
    renderer*: FaultRenderer
    tags*: HttpTags
    upgradeHook*: UpgradeHandler

  # Extractors are values that carry their own name. M3 turns them into the
  # multi-parameter sugar; M1 uses the direct get() form.
  Path*[T] = object
    name*: string
  Query*[T] = object
    name*: string
  Body* = object
    limit*: int

proc newExchange*(req: Request; scope: Resolver; tags: HttpTags;
                  deadline: Deadline = never; lane = -1): Exchange =
  result = Exchange(
    req: req,
    params: @[],
    scope: scope,
    deadline: deadline,
    lane: lane,
    pending: empty(),
    answered: false,
    renderer: problemJson(),
    tags: tags)

# ------------------------------------------------------------- answering --

proc respond*(x: Exchange; r: sink Response) =
  ## First answer wins. The kernel never sends two responses; a handler that
  ## tries is ignored rather than allowed to corrupt the stream.
  if x.answered: return
  x.pending = r
  x.answered = true

proc respond*[T: IntoResponse](x: Exchange; v: T) =
  x.respond(v.intoResponse())

proc fail*(x: Exchange; f: Fault) =
  if x.answered: return
  x.respond(x.renderer.render(f))

proc respond*[T: IntoResponse](x: Exchange; r: Result[T, Fault]) =
  ## Interpret a Result at the HTTP boundary: Ok becomes a value, Err becomes
  ## a Fault. The Exchange is the subject: the HTTP layer answers.
  case r
  of Ok(v): x.respond(v)
  of Err(f): x.fail(f)

proc isAnswered*(x: Exchange): bool =
  result = x.answered

proc onUpgrade*(x: Exchange; h: UpgradeHandler) =
  ## Registers the handler that runs after the 101 and owns the streams.
  ## `respond(upgrade(...))` must come first; the handler is the terminal of
  ## the upgrade, not a second response.
  x.upgradeHook = h

# ----------------------------------------------------------- request data --

proc methodName*(x: Exchange): string =
  ## Materialised only when needed (404 body, logs). Real requests carry the
  ## TagId; tests carry the string.
  if x.req.meth.len > 0:
    result = x.req.meth
  elif x.req.methodTag.uint32 != 0'u32:
    result = x.tags.name(x.req.methodTag)
  else:
    result = ""

proc header*(x: Exchange; name: string): string =
  result = x.req.headers.get(name)

proc pathParam*(x: Exchange; name: string): string =
  var i = 0
  while i < x.params.len:
    if x.params[i][0] == name:
      return x.params[i][1]
    inc i
  result = ""

proc pathInt*(x: Exchange; name: string): int =
  let s = x.pathParam(name)
  try:
    result = parseInt(s)
  except:
    result = -1

proc queryParam*(x: Exchange; name: string): string =
  let parts = x.req.query.split('&')
  var i = 0
  while i < parts.len:
    let kv = parts[i].split('=', maxsplit = 1)
    if kv.len == 2 and kv[0] == name:
      try:
        return decodeUrl(kv[1])
      except:
        return kv[1]
    inc i
  result = ""

proc bodyText*(x: Exchange): string =
  result = x.req.body

# ------------------------------------------------------------- extractors --

proc get*(x: Exchange; p: Path[int]): int =
  result = x.pathInt(p.name)

proc get*(x: Exchange; p: Path[string]): string =
  result = x.pathParam(p.name)

proc get*(x: Exchange; p: Query[int]): int =
  let s = x.queryParam(p.name)
  try:
    result = parseInt(s)
  except:
    result = -1

proc get*(x: Exchange; p: Query[string]): string =
  result = x.queryParam(p.name)

proc get*(x: Exchange; p: Body): string =
  result = x.bodyText()

proc get*(p: Path[int]; x: Exchange): int = x.get(p)
proc get*(p: Path[string]; x: Exchange): string = x.get(p)
proc get*(p: Query[int]; x: Exchange): int = x.get(p)
proc get*(p: Query[string]; x: Exchange): string = x.get(p)
proc get*(p: Body; x: Exchange): string = x.get(p)

# --------------------------------------------------------------- the seam --

proc runStep(h: Handler; x: Exchange) {.passive.} =
  ## A named, void, non-raising wrapper. delay() only accepts that shape.
  h(x)
  submit(x.resume)

proc call*(h: Handler; x: Exchange) {.passive.} =
  ## Hand the handler to the pool and park this lane until it finishes.
  ## The child must resume on the same lane: delay() is thread-affine.
  x.resume = delay()
  submit(delay(runStep(h, x)), x.lane)
  suspend()
