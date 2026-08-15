# Sharded Account-Routing Framework — Design Notes

## What this is

A C++ framework for routing messages to worker threads by account, where
each thread owns a slice ("shard") of accounts and can process its own
data without locking — plus a broadcast path for the (rarer) case where a
message needs to reach every shard and have its results collected back
into one place.

This is a from-scratch reimplementation of a design pattern from a
multi-threading refactor of a production trading system I worked on. The
code here is written independently for this sample — no names, message
shapes, or implementation details are copied from any employer's
codebase.

## Why this problem is interesting

Most of the system's messages are trivially parallel: hash the account
ID, send the message to that shard's thread, done — no locking needed
because each shard thread is the sole owner of its slice of data. The
hard part is the minority of messages that don't fit that model: things
like "reconcile balances across every account" or "broadcast a
configuration change to every shard and confirm they all applied it."
Those need to fan out to every shard and then reassemble a single
answer, while every shard is still, at that same moment, independently
processing its own normal per-account traffic.

## The three layers

```
┌─────────────────────────────────────────────────────────────┐
│  LAYER 3 — BUSINESS LAYER                                    │
│  (example_usage.cpp)                                         │
│  Concrete message types, ShardLocalStore, actual handler     │
│  logic. Only this layer knows what a message DOES.           │
└───────────────────────────┬───────────────────────────────────┘
                             │ registers handlers / message types
┌───────────────────────────▼───────────────────────────────────┐
│  LAYER 2 — BUSINESS-PLATFORM LAYER                            │
│  (routing_framework.hpp: BusinessPlatformRouter,              │
│   BroadcastCoordinator)                                       │
│  Routing POLICY (account → shard hash, business-vs-ops) and   │
│  broadcast COORDINATION (fan-out + async collect). Knows      │
│  about accounts and message categories, not message content.  │
└───────────────────────────┬───────────────────────────────────┘
                             │ RouteCallback, board(), begin_wait()
┌───────────────────────────▼───────────────────────────────────┐
│  LAYER 1 — PLATFORM LAYER                                     │
│  (routing_framework.hpp: PlatformDispatcher, IMessageQueue,   │
│   IAsyncWaitCoordinator)                                       │
│  Generic queues, dispatch thread, non-blocking broadcast/wait  │
│  primitives. Knows nothing about accounts or business rules.   │
└─────────────────────────────────────────────────────────────┘
```

The rule I held myself to while writing this: **a lower layer must never
`#include` or otherwise depend on anything from a higher layer.**
`routing_framework.hpp` compiles with zero knowledge of "balance sweeps"
or account balances; `example_usage.cpp` is the only file that knows
those things exist. The only place the two meet is a single glue lambda
(in the wiring sketch at the bottom of `example_usage.cpp`) that
unwraps a generic `MessageEnvelope` into the concrete business payload —
kept to one line specifically so that boundary stays visible instead of
leaking through the rest of the code.

## The two-phase broadcast pattern

The routing decision (`BusinessPlatformRouter::route()`) makes a
three-way choice for every message. The common case — a plain business
message — is routed straight to one shard by hashing the account ID and
never touches the maintenance thread or a phase flag at all; that path
is covered in "Why this problem is interesting" above. The other two
outcomes are what this section walks through: a broadcast-style message
is processed in two passes through that same routing decision,
distinguished by a phase flag carried **on the message itself** (not a
shared/global flag — see "What I'd flag as a risk" below for why that
distinction matters):

1. **First pass** — routed to a single maintenance thread. What happens
   there depends entirely on that specific message's registered handler,
   not on "the maintenance thread" as a category: an ops message that
   never needs broadcasting (type 2 in the diagram) is simply handled
   and answered right there — done, no further routing. A message whose
   handler determines it needs a broadcast (type 3, `BalanceSweepHandler`
   in this sample) does its once-only prep work, then flips its own
   phase and re-submits itself to the pipeline. Both are maintenance-
   thread work; only the second kind loops back through routing.
2. **Second pass** — the router sees the flipped phase, and instead of
   picking one shard, it fires the broadcast: `begin_wait()` registers a
   non-blocking completion context first, and only then does `board()`
   copy the message to every shard's queue — that order matters, not
   just style, since a shard fast enough to process and call `report()`
   before the wait context exists would have that report silently
   dropped. Each shard thread processes its own copy independently
   ("phase 2"), and reports its result back. Once every shard has
   reported (or a timeout elapses), the framework calls a
   business-supplied completion handler exactly once.

Both `board()` and `begin_wait()` are enqueue-and-return / register-and-
return operations — neither one waits for anything, which is what makes
it safe for the routing decision function to trigger them directly
without becoming a bottleneck on the dispatch thread.

**Shard numbering**: the maintenance thread is conceptually "shard 0" —
it's the thread the original design's "index 0" convention for
maintenance-mode routing refers to. Business shard threads are numbered
1..N (not 0..N-1), so a `PlainResponse::shard` value of 1 always means
the first *business* shard, never the maintenance thread. Internally
`PlatformDispatcher` still stores business shards in a plain 0-indexed
array — `RouteDecision::index` is translated (`index - 1`) at the one
point that array is touched, so the 1-based numbering is a routing/
reporting-level convention, not a change to how the array itself works.

## What I'd flag as a risk in a design review

Two structural limitations fall directly out of the shard-isolation
model, and I think they're worth stating plainly rather than glossing
over:

**No cross-shard transactionality.** Each shard commits its own local
state independently; there's no two-phase commit or rollback across
shards. If three shards apply their part of a broadcast update and a
fourth fails or times out, the first three aren't rolled back. The
framework's answer to this is detection, not prevention: the completion
callback receives an explicit `completed_fully` flag and a full/partial
result list, so the business layer can alert on it — but it's a
best-effort completeness check, not a correctness guarantee. Getting a
real cross-shard atomicity guarantee would mean introducing
cross-thread locking on the hot path, which defeats the reason this
sharded design exists in the first place. That tradeoff is a deliberate
one, but it should be an explicit, documented one — not a surprise
someone discovers during an incident.

**The completion callback never runs on a shard thread — and this
sample deliberately doesn't show the mechanism that guarantees that.**
`IAsyncWaitCoordinator` is an interface, not an implementation: `report()`
(called by shard threads) hands off a response and returns immediately;
`begin_wait()` (called by the dispatch thread) registers the completion
callback and also returns immediately. Neither one runs that callback
itself. How the platform actually satisfies "invoke the callback exactly
once, on completion or timeout, never inline" — a timer wheel, an event
loop, a thread pool — is platform infrastructure, the same category as
`IMessageQueue`'s concrete backing, and left out of this sample on
purpose. What the interface does pin down is the contract: collecting
results, timing out, and answering the broadcast is coordination work,
and coordination work does not belong on a thread whose job is
per-account business processing. Each shard's `ShardLocalStore` is
`thread_local` and intentionally has no accessor that could hand a
reference to another thread; the completion handler's signature is
restricted to `vector<PlainResponse>` — value types, safe to move
across threads — and there's structurally no way to write an overload
that accepts a reference into a shard's memory store.

**Per-message phase flags are a property of the message, not a shared
one.** `phase` lives on each message's own `MessageContext`, so two
concurrent broadcasts each carry their own independent flag — there's no
design tradeoff here, since a global/shared flag was never a coherent
alternative for state that's intrinsically per-message. Worth stating
explicitly anyway: the naive-looking alternative (a single shared
boolean) would silently misroute an unrelated ops message whenever two
broadcasts happened to overlap.

## What's out of scope for this sample

- `IMessageQueue`'s and `IAsyncWaitCoordinator`'s concrete implementations
  (a lock-free MPSC queue and whatever async-wait primitive the platform
  provides, respectively) are deliberately left as interfaces only — this
  sample is about the routing/broadcast mechanism, not queue or
  timer/event-loop plumbing.
- Object-pool/allocator concerns for the per-message envelopes are a
  separate, orthogonal piece of the real system and aren't part of this
  routing design.

## Files

- `routing_framework.hpp` — Layers 1 and 2: the routing/broadcast
  mechanism itself.
- `example_usage.cpp` — Layer 3: a concrete message type, its
  handlers, and a wiring sketch (in comments) showing how they'd be
  registered against Layers 1-2. This is a design sample meant to be
  read, not a runnable program — `IMessageQueue`'s and
  `IAsyncWaitCoordinator`'s concrete backing and per-thread drive loops
  are intentionally left as description rather than working code, since
  they're infrastructure rather than the design being demonstrated.
