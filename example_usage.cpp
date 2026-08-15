// example_usage.cpp
//
// [BUSINESS LAYER] — Layer 3 of the architecture described in
// routing_framework.hpp. Everything in this file is what a concrete
// application team would write: message payload shapes, the shard-local
// memory store, and the actual handler logic for one broadcast-style ops
// message (the equivalent of "FUNC_XYZ" in the original design doc).
//
// This layer is the only one that knows what an "account balance
// snapshot" (or whatever the message actually does) means. Layers 1-2
// never see this file's types.

#include "routing_framework.hpp"

#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <unordered_map>

namespace business {

using namespace routing;

// ---------------------------------------------------------------------
// Shard-local memory store.
//
// Balances are stored as int64_t minor currency units (cents), not
// double: floating point loses precision under repeated addition/
// subtraction, which is a correctness bug for money, not just a style
// preference. This is the same reason real trading/ledger systems avoid
// float/double for balances.
//
// Deliberately NOT thread-safe and NOT copyable/movable across threads:
// each shard's worker thread owns exactly one instance, created on that
// thread and never handed to another thread. That's what lets shard
// handlers touch it without locking. See the KNOWN LIMITATION note on
// BroadcastCoordinator::initiate() in routing_framework.hpp — this
// isolation is the reason cross-shard atomicity isn't available, and the
// reason the async result-handle callback (below) is only ever given
// PlainResponse values, never a reference into this store.
// ---------------------------------------------------------------------
class ShardLocalStore {
public:
    void set_balance(AccountKey acct, std::int64_t balance_minor_units) {
        balances_[acct] = balance_minor_units;
    }
    std::int64_t balance(AccountKey acct) const {
        auto it = balances_.find(acct);
        return it == balances_.end() ? 0 : it->second;
    }

private:
    std::unordered_map<AccountKey, std::int64_t> balances_;
};

// thread_local: only the shard worker thread that owns this instance can
// ever see it. There is intentionally no accessor that lets any other
// thread reach in and grab a reference — that would defeat the isolation
// the whole design relies on.
thread_local ShardLocalStore t_shard_store;

// ---------------------------------------------------------------------
// The concrete message payload + context this example works with.
// Bridges Layer 1's opaque MessageEnvelope::payload to something Layer 3
// can actually read.
// ---------------------------------------------------------------------
struct BalanceSweepMsg {
    MessageContext ctx;              // routing metadata (category/phase)
    std::string    reason;           // e.g. "end-of-day reconciliation"
};

MessageEnvelope wrap(std::shared_ptr<BalanceSweepMsg> m) {
    MessageEnvelope env;
    env.id      = m->ctx.id;
    env.payload = m;   // shared_ptr<void> aliasing shared_ptr<BalanceSweepMsg>
    return env;
}

BalanceSweepMsg& unwrap(const MessageEnvelope& env) {
    return *std::static_pointer_cast<BalanceSweepMsg>(env.payload);
}

// ---------------------------------------------------------------------
// This is the equivalent of the original design's "FUNC_XYZ": one
// handler, two phases, distinguished by ctx.phase rather than a shared
// global flag.
// ---------------------------------------------------------------------
class BalanceSweepHandler {
public:
    // Phase 1 — runs on the MAINTENANCE thread only. No shard-local
    // store access here: the maintenance thread doesn't own any shard's
    // store. Does whatever cross-cutting prep the sweep needs, flips the
    // phase, and re-submits the message to the ingress queue so routing
    // picks it up a second time.
    static void phase1_prepare(IMessageQueue& ingress,
                                std::shared_ptr<BalanceSweepMsg> msg) {
        std::cout << "[maintenance] preparing balance sweep: "
                  << msg->reason << "\n";
        msg->ctx.phase = BroadcastPhase::BizStage;
        ingress.push(wrap(msg));   // re-enters the pipeline
    }

    // Phase 2 — runs independently on EACH shard worker thread, once per
    // shard, on that shard's own copy of the message (delivered via
    // PlatformDispatcher::board()). Safe to touch t_shard_store because
    // we're on the store's owning thread.
    static PlainResponse phase2_on_shard(ShardIndex shard,
                                          const BalanceSweepMsg& msg) {
        // Real logic would iterate accounts owned by this shard and
        // reconcile balances; kept trivial here since the sweep's actual
        // business rules aren't the point of this sample.
        (void)msg;
        std::int64_t total_minor_units = 0;
        // t_shard_store would be walked here in a real implementation.
        return PlainResponse{shard, /*ok=*/true,
                              "reconciled, total=" + std::to_string(total_minor_units)};
    }

    // Fires once, after all shards report or the wait times out — this is
    // the "collect and answer" logic passed as begin_wait()'s callback
    // (see IAsyncWaitCoordinator in routing_framework.hpp). Runs on
    // whatever infrastructure the platform's asyncwait implementation
    // uses — never on a shard's owning thread, never on the dispatch
    // thread, and never on the maintenance thread. That's exactly why its
    // parameter is vector<PlainResponse>: a value type with no path back
    // into any shard's thread-owned memory. There is no overload of this
    // function (and no sane way to write one) that accepts a
    // ShardLocalStore reference — that's the structural enforcement of
    // the isolation rule, not just a comment.
    static void on_collected(std::vector<PlainResponse> results,
                              bool completed_fully) {
        if (!completed_fully) {
            // System-level constraint, stated directly rather than
            // hidden: we do NOT attempt to guarantee all-shard
            // completion. We detect partial completion and alert on it;
            // making it atomic would require cross-shard locking this
            // design specifically avoids.
            std::cerr << "[alert] balance sweep incomplete: "
                      << results.size() << " shard(s) reported before "
                      << "timeout\n";
        }
        for (auto& r : results) {
            std::cout << "[result] shard " << r.shard << ": "
                      << (r.ok ? "ok" : "FAILED") << " — " << r.detail
                      << "\n";
        }
    }
};

}  // namespace business

// ---------------------------------------------------------------------
// Wiring sketch — not a runnable program, just what an application's
// startup code would do once to connect Layer 3's handlers to the
// Layer 1/2 machinery. IMessageQueue's and IAsyncWaitCoordinator's
// concrete backing (a lock-free MPSC queue and whatever async-wait
// primitive the platform provides, respectively) and per-thread drive
// loops are omitted here; they're infrastructure, not part of this
// design.
// ---------------------------------------------------------------------
//
//   constexpr std::size_t kShardCount = 4;
//
//   BroadcastCoordinator broadcaster(dispatcher, waiter);  // waiter: IAsyncWaitCoordinator&
//   BusinessPlatformRouter router(
//       kShardCount, broadcaster, std::chrono::milliseconds(500),
//       [](std::vector<PlainResponse> results, bool completed_fully) {
//           BalanceSweepHandler::on_collected(std::move(results),
//                                              completed_fully);
//       });
//
//   PlatformDispatcher dispatcher(
//       ingress, maintenance_queue, shard_queues,
//       [&router](const MessageEnvelope& env) {
//           return router.route(env, unwrap(env).ctx);
//       });
//
//   // Dispatch thread: loop calling dispatcher.dispatch_one().
//   // Maintenance thread: pop maintenance_queue, dispatch by message
//   //   type to its handler (e.g. BalanceSweepHandler::phase1_prepare
//   //   for a broadcast-needing ops message; a different, simpler
//   //   handler for a non-broadcast ops message that just answers and
//   //   is done).
//   // Each shard thread: loop popping its own queue, calling that
//   //   message type's phase2 handler (e.g. phase2_on_shard), then
//   //   waiter.report(id, response) — a lightweight call into the
//   //   platform's async-wait primitive, not a wait of its own.
//
// A broadcast in flight: ingress receives a BalanceSweepMsg with
// category=Ops, phase=NotStarted -> routed to maintenance_queue ->
// phase1_prepare() flips phase to BizStage and re-submits
// to ingress -> routed again, this time triggering
// broadcaster.initiate() -> board() fans a copy into every shard queue
// -> each shard thread runs phase2_on_shard() and calls
// waiter.report() -> once all reports are in (or the timeout fires),
// the platform's asyncwait implementation invokes on_collected() —
// the callback passed to begin_wait() — on its own infrastructure,
// never on a shard thread.
