// routing_framework.hpp
//
// A sharded message-routing framework for account-keyed, multi-threaded
// processing, with support for cross-shard broadcast + async result
// aggregation.
//
// This is a from-scratch reimplementation of a design pattern I built for a
// production trading system's multi-threading refactor. Names, message
// shapes, and implementation details are generic and written independently
// for this sample — nothing here is copied from, or 1:1-mappable to, any
// employer's codebase.
//
// ---------------------------------------------------------------------
// THREE-LAYER ARCHITECTURE (this file covers Layers 1-2; see
// example_usage.cpp for Layer 3)
// ---------------------------------------------------------------------
//   Layer 1 — PLATFORM LAYER
//       Generic message-queue + threading substrate. Knows nothing about
//       "accounts", "shards", or business semantics. Provides two
//       primitives: a routing-callback hook, and a broadcast/async-wait
//       pair. Section marked [PLATFORM LAYER] below.
//
//   Layer 2 — BUSINESS-PLATFORM LAYER
//       Implements the routing *policy* (account -> shard hashing,
//       business-vs-ops classification) and the broadcast *coordination*
//       (fan-out + collect). Knows about accounts and message categories,
//       but not about what any specific message actually does. Section
//       marked [BUSINESS-PLATFORM LAYER] below.
//
//   Layer 3 — BUSINESS LAYER
//       Registers concrete message types and handlers, owns the
//       shard-local memory store, and implements actual business logic.
//       See example_usage.cpp.
// ---------------------------------------------------------------------

#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace routing {

using AccountKey  = std::uint64_t;
using MessageId   = std::uint64_t;
using ShardIndex  = std::uint32_t;

// =======================================================================
// [PLATFORM LAYER] — generic substrate, no business knowledge
// =======================================================================

enum class RouteMode { Shard, Maintenance };

struct RouteDecision {
    RouteMode  mode;
    ShardIndex index;   // 1-based shard number for RouteMode::Shard (business
                         // shard threads are numbered 1..N); ignored for
                         // RouteMode::Maintenance, whose single thread is
                         // conceptually "shard 0" — reserved, not part of
                         // the 1..N business-shard array.
};

// Base envelope the platform moves around. Business payload is opaque to
// this layer — it's carried as type-erased storage the business layer
// knows how to interpret.
struct MessageEnvelope {
    MessageId id;
    std::shared_ptr<void> payload;   // business payload, opaque here
};

// Routing is a decision function: given a message, say where it goes.
// PLATFORM LAYER INVARIANT: this callback runs on the single dispatch
// thread's hot path and must never *block* — every platform primitive it
// calls (board(), IAsyncWaitCoordinator::begin_wait()) is required to be
// non-blocking (enqueue-and-return / register-and-return). It is allowed
// to trigger those non-blocking primitives as a side effect of routing an
// already-prepared broadcast message — see BusinessPlatformRouter::route()
// below, which does exactly that. What it must NOT do is anything that
// can wait, lock across threads for an unbounded time, or perform I/O.
using RouteCallback = std::function<RouteDecision(const MessageEnvelope&)>;

// The queue interface the dispatch mechanism depends on. Deliberately just
// an interface, not an implementation: this file's job is the ROUTING and
// BROADCAST mechanism, not queue concurrency primitives. Production code
// backs this with a lock-free MPSC queue; that concrete backing is
// platform infrastructure and intentionally not shown in this sample.
// PlatformDispatcher only ever calls push()/try_pop() through this
// interface and never owns or constructs a concrete queue itself.
class IMessageQueue {
public:
    virtual ~IMessageQueue() = default;
    virtual void push(MessageEnvelope msg) = 0;
    virtual bool try_pop(MessageEnvelope& out) = 0;
};

// The dispatch mechanism itself. Takes its queues by dependency injection
// (references/pointers owned elsewhere) so this class stays entirely about
// *routing decisions and broadcast fan-out*, with zero queue-implementation
// concerns living inside it.
class PlatformDispatcher {
public:
    PlatformDispatcher(IMessageQueue& ingress,
                        IMessageQueue& maintenance_queue,
                        std::vector<IMessageQueue*> shard_queues,
                        RouteCallback route_cb)
        : ingress_(ingress),
          maintenance_queue_(maintenance_queue),
          shard_queues_(std::move(shard_queues)),
          route_cb_(std::move(route_cb)) {}

    std::size_t shard_count() const { return shard_queues_.size(); }

    // One iteration of the dispatch loop: pop the next message, ask the
    // routing callback where it goes, hand it to that destination queue.
    // A real deployment runs this on a dedicated thread in a tight loop;
    // exposed as a single step here so it's easy to reason about / test.
    // This — not the queue behind it — is the actual dispatch mechanism.
    void dispatch_one() {
        MessageEnvelope msg;
        if (!ingress_.try_pop(msg)) return;

        RouteDecision decision = route_cb_(msg);   // must be fast, pure
        if (decision.mode == RouteMode::Maintenance) {
            maintenance_queue_.push(std::move(msg));
        } else if (decision.index == 0) {
            // Sentinel from BusinessPlatformRouter::route(): board() has
            // already fanned this broadcast out to every real shard: this
            // is the "framework discards the original request" step from
            // the source design, not an access into shard_queues_.
        } else {
            // decision.index is the 1-based business-shard number;
            // shard_queues_ is a plain 0-indexed array internally.
            shard_queues_.at(decision.index - 1)->push(std::move(msg));
        }
    }

    // PLATFORM PRIMITIVE: fan a message out to every shard queue. Pure
    // copy-and-enqueue-via-interface — the platform layer does not know
    // or care *why* a broadcast was requested, only that it was.
    void board(const MessageEnvelope& msg) {
        for (auto* q : shard_queues_) {
            MessageEnvelope copy = msg;   // shallow copy; payload is
                                           // shared_ptr<void>, business
                                           // layer decides value vs. ref
                                           // semantics for the payload
            q->push(std::move(copy));
        }
    }

private:
    IMessageQueue&                ingress_;
    IMessageQueue&                maintenance_queue_;
    std::vector<IMessageQueue*>   shard_queues_;
    RouteCallback                 route_cb_;
};

// PLATFORM PRIMITIVE: non-blocking wait-for-N-or-timeout.
//
// Left as an interface only, same treatment as IMessageQueue above: how
// asyncwait is actually implemented (timer wheel, event loop, thread
// pool — whatever the platform team backs it with) is platform
// infrastructure, not part of this design. What the design DOES specify
// is the contract: begin_wait() takes the completion callback directly
// and returns immediately; report() is a lightweight append-and-return
// call made by a shard thread; and the platform guarantees on_done fires
// exactly once — on completion or timeout — on its own infrastructure,
// never inline on the calling thread and never on a shard thread. The
// business-platform layer (BroadcastCoordinator below) only ever calls
// through this interface; it doesn't know or care how it's implemented.
struct PlainResponse {
    ShardIndex   shard;
    bool         ok;
    std::string  detail;
};

class IAsyncWaitCoordinator {
public:
    using CompletionCallback =
        std::function<void(std::vector<PlainResponse> /*collected*/,
                            bool /*completed_fully*/)>;
    virtual ~IAsyncWaitCoordinator() = default;

    // Called once by the dispatch thread, right before board(). Returns
    // immediately. on_done is the "collect and answer" logic — it's
    // where the business layer actually assembles and sends the reply;
    // this call just tells the platform to invoke it once N reports are
    // in or the timeout elapses, whichever comes first.
    virtual void begin_wait(MessageId id, std::size_t expected_count,
                             std::chrono::milliseconds timeout,
                             CompletionCallback on_done) = 0;

    // Called by each shard thread once it finishes its copy of a
    // broadcast message. Lightweight: hand the response to the platform
    // and return immediately — never blocks, never itself decides
    // whether the wait is complete.
    virtual void report(MessageId id, PlainResponse resp) = 0;
};

// =======================================================================
// [BUSINESS-PLATFORM LAYER] — routing policy + broadcast coordination
// =======================================================================
//
// Knows about "accounts" and "business vs. ops" classification, but is
// still agnostic to what any specific ops message actually does — that's
// Layer 3's job.

enum class MsgCategory { Business, Ops };

// KNOWN FIX vs. an earlier draft: broadcast phase lives on the message's
// own context, not as a single shared/global flag. A global flag would
// race across concurrently-in-flight broadcasts and would need manual
// resetting; keying it per-message removes both problems.
enum class BroadcastPhase { NotStarted, BizStage };

struct MessageContext {
    MessageId       id;
    AccountKey      account;
    MsgCategory     category;
    BroadcastPhase  phase = BroadcastPhase::NotStarted;
};

// Owns the "kick off a broadcast and asynchronously collect the result"
// call chain: board() + begin_wait(), both non-blocking platform
// primitives. Kept as its own class (single responsibility, easy to unit
// test / mock) even though — per the PLATFORM LAYER INVARIANT above — it
// is safe to call directly from the routing callback, since neither of
// its two calls can block.
class BroadcastCoordinator {
public:
    BroadcastCoordinator(PlatformDispatcher& dispatcher,
                          IAsyncWaitCoordinator& waiter)
        : dispatcher_(dispatcher), waiter_(waiter) {}

    // Non-blocking: registers the wait context, fans the message out to
    // every shard, and returns immediately.
    void initiate(const MessageEnvelope& msg, MessageId id,
                   std::chrono::milliseconds timeout,
                   IAsyncWaitCoordinator::CompletionCallback on_done) {
        waiter_.begin_wait(id, dispatcher_.shard_count(), timeout,
                            std::move(on_done));
        dispatcher_.board(msg);
        // KNOWN LIMITATION: initiate() does not, and structurally cannot,
        // guarantee that all N shard-local executions of the "phase 2"
        // handler commit as one atomic unit. Each shard applies its own
        // local update independently and reports back via
        // IAsyncWaitCoordinator::report(); there is no two-phase-commit or
        // rollback across shards. This framework trades cross-shard
        // transactionality for shard-thread isolation (no locking on the
        // hot path) — see DESIGN.md, "Known Limitations", for why that
        // tradeoff was accepted and how the result-handle contract
        // compensates for it (best-effort completeness check + alert on
        // partial results, not a correctness guarantee).
    }

private:
    PlatformDispatcher&    dispatcher_;
    IAsyncWaitCoordinator&  waiter_;
};

// Routing policy. Registered as the PlatformDispatcher's RouteCallback.
// For an ops message that has already been prepared for broadcast (i.e.
// Layer 3's maintenance-thread handler has run once and flipped the
// phase), routing IS the trigger for the broadcast — this mirrors the
// original design directly: "decide where an already-prepared broadcast
// message goes" and "kick off the broadcast" are the same event. That's
// only safe because BroadcastCoordinator::initiate() is non-blocking; see
// the PLATFORM LAYER INVARIANT comment above route_cb_'s declaration.
class BusinessPlatformRouter {
public:
    BusinessPlatformRouter(std::size_t shard_count,
                            BroadcastCoordinator& broadcaster,
                            std::chrono::milliseconds broadcast_timeout,
                            IAsyncWaitCoordinator::CompletionCallback on_broadcast_done)
        : shard_count_(shard_count),
          broadcaster_(broadcaster),
          broadcast_timeout_(broadcast_timeout),
          on_broadcast_done_(std::move(on_broadcast_done)) {}

    RouteDecision route(const MessageEnvelope& msg, const MessageContext& ctx) {
        if (ctx.category == MsgCategory::Business) {
            // Business shard threads are numbered 1..shard_count_; shard 0
            // is reserved for the maintenance thread's conceptual slot
            // (never a real entry in shard_queues_).
            ShardIndex shard =
                static_cast<ShardIndex>(ctx.account % shard_count_) + 1;
            return {RouteMode::Shard, shard};
        }
        if (ctx.phase == BroadcastPhase::NotStarted) {
            // Not yet prepared -> maintenance thread ("shard 0") runs
            // "phase 1" first.
            return {RouteMode::Maintenance, 0};
        }
        // Already prepared -> fire the broadcast now (non-blocking) and
        // let the platform drop the original triggering message; the N
        // shard copies created by board() are what actually get
        // processed by Layer 3's "phase 2" handler. The index below is
        // the original design's "drop" sentinel, not a real shard 0 —
        // there is no business shard numbered 0.
        broadcaster_.initiate(msg, ctx.id, broadcast_timeout_,
                               on_broadcast_done_);
        return {RouteMode::Shard, 0};
    }

private:
    std::size_t                                  shard_count_;
    BroadcastCoordinator&                        broadcaster_;
    std::chrono::milliseconds                    broadcast_timeout_;
    IAsyncWaitCoordinator::CompletionCallback      on_broadcast_done_;
};

}  // namespace routing
