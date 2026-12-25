// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-2026 CodePros

//! SONNY-8470: clusters on real files under a random schedule. Messages are
//! delayed, reordered, duplicated and lost; nodes stop at every step of a
//! consumer cycle and of a snapshot commit, and start again from their files.
//! Checked throughout: one leader per term, what a node acknowledged stays in
//! its log unless a later term's leader replaces it, an entry a leader reported
//! committed is in every later leader's log, and every node applies the same
//! entries. At the end the cluster must converge.
//!
//! RAFT_SEEDS (count) and RAFT_SEED (first) select the runs; RAFT_POOL=1 ticks
//! every cluster with a thread pool.

const std = @import("std");
const tp = @import("thread_pool");
const rpc = @import("rpc.zig");
const stg = @import("storage.zig");
const node_mod = @import("node.zig");
const trans = @import("transport.zig");
const fstg = @import("file_storage.zig");
const cluster = @import("cluster_testing.zig");
const mem = @import("membership.zig");

const RaftNode = node_mod.RaftNode;
const FileStorage = fstg.FileStorage;
const alloc = std.testing.allocator;

const MAX = 6;

/// An applied entry: its term and its first eight data bytes.
const Applied = struct { term: u64, id: u64 };

const Node = struct {
    path: []const u8,
    fs: FileStorage = undefined,
    raft: RaftNode = undefined,
    up: bool = false,
    /// The state machine: entry i + 1 at position i.
    sm: std.ArrayList(Applied) = .empty,
    /// The highest entry it acknowledged to the leader of `acked_term`.
    acked: u64 = 0,
    acked_term: u64 = 0,
};

const Options = struct {
    nodes: u64 = 3,
    voters: u64 = 3,
    steps: u32 = 1500,
    staged: bool,
    config_changes: bool = false,
    /// The transport vouches for the senders.
    verified: bool = false,
    /// Leaders build their messages on a thread pool.
    pool: bool = false,
};

const Sim = struct {
    opt: Options,
    prng: std.Random.DefaultPrng,
    router: cluster.Router = undefined,
    nodes: [MAX + 1]Node = undefined,
    leaders: std.AutoHashMap(u64, u64),
    /// Entries some leader reported committed.
    committed: std.ArrayList(Applied) = .empty,
    next_id: u64 = 1,
    /// How often each action of `act` is taken; differs between seeds.
    weights: [8]u32 = undefined,
    /// Percent of tries that leave a waiting snapshot chunk where it is.
    hold_snapshots: u32 = 0,
    /// Percent of messages lost on arrival.
    lose: u32 = 0,
    pool: ?*tp.ThreadPool = null,

    fn rand(self: *Sim) std.Random {
        return self.prng.random();
    }

    fn chance(self: *Sim, percent: u32) bool {
        return self.rand().uintLessThan(u32, 100) < percent;
    }

    fn start(self: *Sim, id: u64) !void {
        const n = &self.nodes[id];
        n.fs = try FileStorage.init(alloc, n.path);
        errdefer n.fs.deinit();
        var peers: [MAX]u64 = undefined;
        var count: usize = 0;
        for (1..self.opt.voters + 1) |p| if (p != id) {
            peers[count] = p;
            count += 1;
        };
        n.raft = try RaftNode.init(alloc, .{
            .id = id,
            .peers = peers[0..count],
            .rng_seed = self.rand().int(u64),
            .snapshot_chunk_size = 1024,
            .max_entries_per_msg = 5,
            .stage_received_snapshots = self.opt.staged,
            .pre_vote = self.chance(50),
        }, n.fs.storage());
        n.raft.setTransport(self.router.transport(id));
        n.up = true;
        errdefer n.raft.deinit();
        errdefer n.up = false;
        n.sm.clearRetainingCapacity();
        if (n.raft.log.snapshot_index > 0) try self.loadSnapshot(n);
        try std.testing.expectEqual(n.raft.log.applied, n.sm.items.len);
        try self.check(id);
    }

    fn stop(self: *Sim, id: u64) void {
        const n = &self.nodes[id];
        if (!n.up) return;
        n.raft.deinit();
        n.fs.deinit();
        n.up = false;
    }

    /// The state machine is what the storage's snapshot says.
    fn loadSnapshot(_: *Sim, n: *Node) !void {
        const got = (try n.fs.loadSnapshotImpl()) orelse return error.SnapshotMissing;
        defer stg.freeSnapshot(alloc, got);
        n.sm.clearRetainingCapacity();
        var i: usize = 0;
        while (i < got.data.len) : (i += 16) try n.sm.append(alloc, .{
            .term = std.mem.readInt(u64, got.data[i..][0..8], .little),
            .id = std.mem.readInt(u64, got.data[i + 8 ..][0..8], .little),
        });
        try std.testing.expectEqual(got.metadata.index, n.sm.items.len);
    }

    fn encode(n: *Node) ![]u8 {
        const out = try alloc.alloc(u8, n.sm.items.len * 16);
        for (n.sm.items, 0..) |a, i| {
            std.mem.writeInt(u64, out[i * 16 ..][0..8], a.term, .little);
            std.mem.writeInt(u64, out[i * 16 + 8 ..][0..8], a.id, .little);
        }
        return out;
    }

    fn valueOf(e: rpc.Entry) Applied {
        const id = if (e.kind == .normal and e.data.len == 8) std.mem.readInt(u64, e.data[0..8], .little) else 0;
        return .{ .term = e.term, .id = id };
    }

    /// One consumer cycle, which may stop (crash) after any part of it, and
    /// into which other messages may fall.
    fn cycle(self: *Sim, id: u64, faults: bool) !void {
        const n = &self.nodes[id];
        const ready = try n.raft.ready();
        if (faults and self.chance(20)) try self.deliverTo(id);
        if (faults and self.chance(3)) return self.stop(id);
        if (faults and self.chance(4)) n.fs.crash_at = self.crashPoint();
        n.raft.advancePersist() catch |err| {
            if (err != error.SimulatedCrash and !(err == error.InputOutput and faults)) return err;
            return self.stop(id);
        };
        n.fs.crash_at = .none;
        // Messages leave one by one: a crash may fall between two.
        for (ready.messages) |out| {
            if (faults and self.chance(1)) return self.stop(id);
            self.router.enqueue(id, out.to, out.msg);
            const claim: struct { u64, u64 } = switch (out.msg) {
                .append_entries_response => |r| .{ r.term, if (r.success) r.match_index else 0 },
                .install_snapshot_response => |r| .{ r.term, if (r.success) r.last_index else 0 },
                else => continue,
            };
            if (claim[0] > n.acked_term) {
                n.acked_term = claim[0];
                n.acked = 0;
            }
            if (claim[0] == n.acked_term) n.acked = @max(n.acked, claim[1]);
        }
        if (faults and self.chance(3)) return self.stop(id);
        if (faults and self.chance(20)) try self.deliverTo(id);

        if (ready.snapshot != null) try self.loadSnapshot(n);
        for (ready.committed_entries) |e| {
            if (e.index <= n.sm.items.len) continue;
            try std.testing.expectEqual(n.sm.items.len + 1, e.index);
            try n.sm.append(alloc, valueOf(e));
        }
        try n.raft.advanceApply();
        try self.check(id);
    }

    fn crashPoint(self: *Sim) FileStorage.CrashPoint {
        const all = std.enums.values(FileStorage.CrashPoint);
        return all[1 + self.rand().uintLessThan(usize, all.len - 1)];
    }

    /// Give node `id` one random waiting message.
    fn deliverTo(self: *Sim, id: u64) !void {
        const q = &self.router.queue;
        if (q.items.len == 0) return;
        const from = self.rand().uintLessThan(usize, q.items.len);
        for (0..q.items.len) |k| {
            const at = (from + k) % q.items.len;
            if (q.items[at].to != id) continue;
            if (q.items[at].msg == .install_snapshot and self.chance(self.hold_snapshots)) continue;
            const env = q.items[at];
            // Now and then it arrives again later.
            if (self.chance(8)) self.router.enqueue(env.from, env.to, env.msg);
            _ = q.orderedRemove(at);
            defer trans.InProcessTransport.freeMessage(alloc, env.msg);
            if (self.nodes[id].up and !self.chance(self.lose)) try self.step(id, env.from, env.msg);
            return;
        }
    }

    fn step(self: *Sim, id: u64, from: u64, msg: rpc.Message) !void {
        try self.nodes[id].raft.stepFrom(.{ .id = from, .verified = self.opt.verified }, msg);
        try self.check(id);
    }

    fn check(self: *Sim, id: u64) !void {
        const n = &self.nodes[id];
        const r = &n.raft;
        // Only a later term's leader may replace what was acknowledged.
        if (r.current_term < n.acked_term) return error.TermForgotten;
        if (r.current_term == n.acked_term and r.log.lastIndex() < n.acked) return error.AcknowledgedEntryLost;
        if (r.role == .leader) {
            const got = try self.leaders.getOrPut(r.current_term);
            if (!got.found_existing) {
                got.value_ptr.* = id;
                // A new leader holds every entry reported committed.
                if (r.log.lastIndex() < self.committed.items.len) return error.CommittedEntryLost;
                for (self.committed.items, 1..) |c, i| {
                    if (i < r.log.snapshot_index) continue;
                    if (try r.log.term(i) != c.term) return error.CommittedEntryLost;
                }
            } else if (got.value_ptr.* != id) return error.TwoLeadersInOneTerm;

            while (self.committed.items.len < r.log.committed) {
                const i = self.committed.items.len + 1;
                if (i <= r.log.snapshot_index) {
                    // Only what it applied is in a snapshot.
                    if (i > n.sm.items.len) break;
                    try self.committed.append(alloc, n.sm.items[i - 1]);
                    continue;
                }
                const got_entry = try r.log.slice(i, i + 1);
                defer rpc.freeEntries(alloc, got_entry);
                try self.committed.append(alloc, valueOf(got_entry[0]));
            }
        }
        const common = @min(n.sm.items.len, self.committed.items.len);
        for (n.sm.items[0..common], self.committed.items[0..common]) |a, c| {
            if (a.term != c.term or a.id != c.id) return error.AppliedEntriesDiffer;
        }
    }

    fn snapshot(self: *Sim, id: u64, faults: bool) !void {
        const n = &self.nodes[id];
        if (n.sm.items.len == 0) return;
        // A snapshot installed since is not what the state machine is at.
        const overtaken = n.raft.log.applied != n.sm.items.len;
        const data = try encode(n);
        defer alloc.free(data);
        if (faults and self.chance(10)) n.fs.crash_at = self.crashPoint();
        const result: anyerror!void = if (overtaken or self.chance(50)) n.raft.reportSnapshot(data) else blk: {
            var point = try n.raft.snapshotPoint();
            defer point.deinit();
            const s = n.fs.storage();
            var staged = s.stageSnapshot(alloc, .{ .metadata = point.metadata(), .data = data }) catch |err| break :blk err;
            defer s.releaseStagedSnapshot(&staged);
            break :blk n.raft.commitSnapshot(&staged);
        };
        n.fs.crash_at = .none;
        if (overtaken) return std.testing.expectError(error.SnapshotOutOfDate, result);
        result catch |err| switch (err) {
            // The node may go on after such an error, or not.
            error.SimulatedCrash, error.InputOutput => if (self.chance(50)) self.stop(id),
            error.SnapshotOutOfDate => {},
            else => return err,
        };
    }

    fn propose(self: *Sim, id: u64) !void {
        var data: [8]u8 = undefined;
        std.mem.writeInt(u64, &data, self.next_id, .little);
        self.nodes[id].raft.propose(&data) catch |err| switch (err) {
            error.NotLeader => return,
            else => return err,
        };
        self.next_id += 1;
    }

    fn changeConfig(self: *Sim, id: u64) !void {
        var ids: [MAX]u64 = undefined;
        for (&ids, 1..) |*p, i| p.* = i;
        self.rand().shuffle(u64, ids[0..self.opt.nodes]);
        const count = 1 + self.rand().uintLessThan(usize, self.opt.nodes);
        self.nodes[id].raft.proposeConfigChange(ids[0..count]) catch |err| switch (err) {
            error.NotLeader, error.ConfigChangePending => {},
            else => return err,
        };
    }

    fn act(self: *Sim) !void {
        const id = 1 + self.rand().uintLessThan(u64, self.opt.nodes);
        const n = &self.nodes[id];
        if (!n.up) {
            if (self.chance(15)) try self.start(id);
            return;
        }
        switch (self.rand().weightedIndex(u32, &self.weights)) {
            0 => try self.deliverTo(id),
            1 => {
                try n.raft.tick(self.pool);
                try self.check(id);
            },
            2 => try self.cycle(id, true),
            3 => for (0..self.rand().uintLessThan(usize, 8)) |_| try self.propose(id),
            4 => try self.snapshot(id, true),
            5 => if (self.opt.config_changes) try self.changeConfig(id),
            6 => self.router.isolated[id] = !self.router.isolated[id],
            else => self.stop(id),
        }
        // Lose what a node behind a partition was sent, and any excess.
        const q = &self.router.queue;
        var i: usize = 0;
        while (i < q.items.len) {
            const env = q.items[i];
            if (self.router.isolated[env.to] or self.router.isolated[env.from] or (q.items.len > 150 and self.chance(30))) {
                trans.InProcessTransport.freeMessage(alloc, env.msg);
                _ = q.orderedRemove(i);
            } else i += 1;
        }
    }

    /// Without faults: every node of the cluster catches up.
    fn converge(self: *Sim) !void {
        self.router.isolated = @splat(false);
        for (1..self.opt.nodes + 1) |id| if (!self.nodes[id].up) try self.start(id);
        var round: u32 = 0;
        while (round < 3000) : (round += 1) {
            for (1..self.opt.nodes + 1) |id| {
                try self.nodes[id].raft.tick(self.pool);
                try self.check(id);
                try self.cycle(id, false);
            }
            while (self.router.queue.items.len > 0) {
                const env = self.router.queue.orderedRemove(0);
                defer trans.InProcessTransport.freeMessage(alloc, env.msg);
                try self.step(env.to, env.from, env.msg);
            }
            if (round % 50 == 20) for (1..self.opt.nodes + 1) |id| try self.propose(id);
            if (round > 100 and round % 50 == 49 and self.converged()) return;
        }
        if (try self.votersRefuseUnknown()) return;
        for (1..self.opt.nodes + 1) |id| {
            const r = &self.nodes[id].raft;
            std.debug.print("node {d}: {s} term {d} first {d} last {d} committed {d} applied {d} voters {any} outgoing {any}\n", .{
                id,                                       @tagName(r.role),
                r.current_term,                           r.log.snapshot_index,
                r.log.lastIndex(),                        r.log.committed,
                self.nodes[id].sm.items.len,              r.membership_state.voters.items,
                r.membership_state.voters_outgoing.items,
            });
        }
        return error.DidNotConverge;
    }

    /// The voters of the newest leader's config all applied everything.
    fn converged(self: *Sim) bool {
        var leader: ?*RaftNode = null;
        for (1..self.opt.nodes + 1) |id| {
            const r = &self.nodes[id].raft;
            if (r.role == .leader and (leader == null or r.current_term > leader.?.current_term)) leader = r;
        }
        const l = leader orelse return false;
        const cfg = l.membership_state.config();
        if (cfg.is_joint or l.log.committed != l.log.lastIndex()) return false;
        for (cfg.voters) |id| {
            if (self.nodes[id].sm.items.len != self.committed.items.len) return false;
        }
        return self.committed.items.len == l.log.committed;
    }

    /// Nobody can be elected, but somebody could if voters did not refuse an
    /// unverified candidate that no config they hold names (SEC-0134).
    fn votersRefuseUnknown(self: *Sim) !bool {
        if (self.opt.verified) return false;
        var without_rule = false;
        for (1..self.opt.nodes + 1) |id| {
            const r = &self.nodes[id].raft;
            if (r.role == .leader) return false;
            const cfg = r.membership_state.config();
            if (try self.electable(r, cfg, true)) return false;
            if (mem.isVoter(cfg, id) and try self.electable(r, cfg, false)) without_rule = true;
        }
        return without_rule;
    }

    fn electable(self: *Sim, candidate: *RaftNode, cfg: rpc.ClusterConfig, rule: bool) !bool {
        for ([_][]const u64{ cfg.voters, cfg.voters_outgoing }) |voters| {
            var granted: usize = 0;
            for (voters) |id| {
                const v = &self.nodes[id].raft;
                if (rule and self.refuses(id, candidate)) continue;
                if (v.log.isUpToDate(candidate.log.lastIndex(), try candidate.log.term(candidate.log.lastIndex()))) granted += 1;
            }
            if (voters.len > 0 and granted <= voters.len / 2) return false;
        }
        return true;
    }

    /// Whether node `id` refuses its vote to `sender`, whom it does not know.
    fn refuses(self: *Sim, id: u64, sender: *RaftNode) bool {
        if (self.opt.verified or id == sender.id) return false;
        for (self.nodes[id].raft.configs.items.items) |item| {
            const cfg = (mem.MembershipState.deserializeConfig(alloc, item.data) catch return false).config;
            defer alloc.free(cfg.voters);
            defer alloc.free(cfg.voters_outgoing);
            if (mem.isVoter(cfg, sender.id)) return false;
        }
        return true;
    }
};

fn runSeed(seed: u64, opt: Options) !void {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var sim: Sim = .{
        .opt = opt,
        .prng = std.Random.DefaultPrng.init(seed),
        .leaders = std.AutoHashMap(u64, u64).init(alloc),
    };
    defer sim.leaders.deinit();
    defer sim.committed.deinit(alloc);
    sim.router.init(alloc);
    defer sim.router.deinit();
    var pool: tp.ThreadPool = undefined;
    if (opt.pool or setting("RAFT_POOL", 0) != 0) {
        pool = try tp.ThreadPool.init(alloc, .{ .max_threads = 2 });
        sim.pool = &pool;
    }
    defer if (sim.pool) |p| p.deinit();
    var made: u64 = 0;
    defer for (1..made + 1) |id| {
        sim.stop(id);
        sim.nodes[id].sm.deinit(alloc);
        alloc.free(sim.nodes[id].path);
    };
    for (1..opt.nodes + 1) |id| {
        sim.nodes[id] = .{ .path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/{d}", .{ tmp.sub_path, id }) };
        made = id;
        try sim.start(id);
    }
    // Messages, ticks, cycles, proposals, snapshots, config changes,
    // partitions, crashes.
    for (&sim.weights, [_][2]u32{ .{ 30, 60 }, .{ 5, 25 }, .{ 15, 40 }, .{ 2, 12 }, .{ 0, 12 }, .{ 1, 3 }, .{ 0, 2 }, .{ 0, 2 } }) |*w, range| {
        w.* = sim.rand().intRangeAtMost(u32, range[0], range[1]);
    }
    sim.hold_snapshots = sim.rand().uintAtMost(u32, 99);
    sim.lose = sim.rand().uintAtMost(u32, 40);
    for (0..opt.steps) |_| try sim.act();
    try sim.converge();
}

fn setting(name: [*:0]const u8, default: u64) u64 {
    const text = std.c.getenv(name) orelse return default;
    return std.fmt.parseInt(u64, std.mem.span(text), 10) catch default;
}

fn runSeeds(opt: Options) !void {
    // Refused messages and interrupted commits are the point here.
    std.testing.log_level = .err;
    const first = setting("RAFT_SEED", 1);
    var failed: ?anyerror = null;
    for (first..first + setting("RAFT_SEEDS", 3)) |seed| {
        runSeed(seed, opt) catch |err| {
            std.debug.print("RAFT_SEED={d}: {s}\n", .{ seed, @errorName(err) });
            if (@errorReturnTrace()) |t| std.debug.dumpErrorReturnTrace(t);
            failed = err;
        };
    }
    if (failed) |err| return err;
}

test "SONNY-8470: random schedules lose no committed entry (snapshots received in memory)" {
    try runSeeds(.{ .staged = false, .pool = true });
}

test "SONNY-8470: random schedules lose no committed entry (snapshots received into files)" {
    try runSeeds(.{ .staged = true });
}

test "SONNY-8470: random schedules with config changes lose no committed entry (senders verified)" {
    try runSeeds(.{ .staged = true, .nodes = 6, .steps = 3000, .config_changes = true, .verified = true });
}

test "SONNY-8470: random schedules with config changes lose no committed entry (senders not verified)" {
    try runSeeds(.{ .staged = true, .nodes = 6, .steps = 3000, .config_changes = true });
}
