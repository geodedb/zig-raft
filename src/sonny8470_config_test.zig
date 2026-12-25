// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-2026 CodePros

//! SONNY-8470: a node uses the newest configuration in its log, committed or
//! not (Raft §6), and the one before it when that entry is replaced.

const std = @import("std");
const rpc = @import("rpc.zig");
const stg = @import("storage.zig");
const state = @import("state.zig");
const mem = @import("membership.zig");
const node_mod = @import("node.zig");
const fstg = @import("file_storage.zig");
const tc = @import("cluster_testing.zig");

const RaftNode = node_mod.RaftNode;
const alloc = std.testing.allocator;
const testing = std.testing;

const old = [_]u64{ 1, 2, 3 };
const new = [_]u64{ 4, 5, 6 };
const joint: rpc.ClusterConfig = .{ .voters = &new, .voters_outgoing = &old, .is_joint = true };
const final: rpc.ClusterConfig = .{ .voters = &new, .voters_outgoing = &.{}, .is_joint = false };

/// Node `id` of {1,2,3} on storage in memory.
const Fixture = struct {
    ms: stg.InMemoryStorage,
    n: RaftNode,

    fn init(self: *Fixture, id: u64) !void {
        self.ms = stg.InMemoryStorage.init(alloc);
        errdefer self.ms.deinit();
        self.n = try start(&self.ms, id);
    }

    fn start(ms: *stg.InMemoryStorage, id: u64) !RaftNode {
        var peers: [2]u64 = undefined;
        var k: usize = 0;
        for (old) |p| if (p != id) {
            peers[k] = p;
            k += 1;
        };
        return RaftNode.init(alloc, .{ .id = id, .peers = &peers, .pre_vote = false, .rng_seed = 7 }, ms.storage());
    }

    fn restart(self: *Fixture) !void {
        const id = self.n.id;
        self.n.deinit();
        self.n = try start(&self.ms, id);
    }

    fn deinit(self: *Fixture) void {
        self.n.deinit();
        self.ms.deinit();
    }

    /// Entries from the leader of `term`: `cfg` as a config entry, or a
    /// normal one for null.
    fn append(self: *Fixture, term: u64, prev: u64, prev_term: u64, cfgs: []const ?rpc.ClusterConfig, commit: u64) !void {
        var entries: [4]rpc.Entry = undefined;
        for (cfgs, 0..) |cfg, i| entries[i] = .{
            .index = prev + 1 + i,
            .term = term,
            .kind = if (cfg == null) .normal else .config,
            .data = if (cfg) |c| try mem.MembershipState.serializeConfig(alloc, c) else "payload",
        };
        defer for (cfgs, 0..) |cfg, i| if (cfg != null) alloc.free(entries[i].data);
        const leader: u64 = if (self.n.id == 1) 3 else 1;
        try self.n.step(leader, .{ .append_entries = .{
            .term = term,
            .leader_id = leader,
            .prev_log_index = prev,
            .prev_log_term = prev_term,
            .entries = entries[0..cfgs.len],
            .leader_commit = commit,
        } });
    }

    fn drain(self: *Fixture) !void {
        _ = try self.n.ready();
        try self.n.advance();
    }

    /// Campaign, with the votes of `voters` only.
    fn campaign(self: *Fixture, voters: []const u64) !bool {
        const n = &self.n;
        const before = n.current_term;
        var i: u32 = 0;
        while (n.current_term == before and i < 100) : (i += 1) try n.tick(null);
        for (voters) |v| if (n.role == .candidate) {
            try n.step(v, .{ .request_vote_response = .{ .term = n.current_term, .vote_granted = true, .pre_vote = false } });
        };
        return n.role == .leader;
    }

    fn expect(self: *Fixture, cfg: rpc.ClusterConfig) !void {
        const got = self.n.membership_state.config();
        try testing.expectEqual(cfg.is_joint, got.is_joint);
        try testing.expectEqual(cfg.voters.len, got.voters.len);
        for (cfg.voters) |v| try testing.expect(std.mem.indexOfScalar(u64, got.voters, v) != null);
        try testing.expectEqual(cfg.voters_outgoing.len, got.voters_outgoing.len);
        for (cfg.voters_outgoing) |v| try testing.expect(std.mem.indexOfScalar(u64, got.voters_outgoing, v) != null);
        try testing.expectEqual(cfg.is_joint, self.n.pending_config_index != 0);
    }
};

const old_config: rpc.ClusterConfig = .{ .voters = &old, .voters_outgoing = &.{}, .is_joint = false };

test "SONNY-8470: a node that holds a joint config needs both majorities, committed or not" {
    for ([_]bool{ false, true }) |restart| {
        var f: Fixture = undefined;
        try f.init(2);
        defer f.deinit();
        try f.append(1, 0, 0, &.{ null, joint }, 1);
        try f.drain();
        if (restart) try f.restart();
        try f.expect(joint);
        // The old majority alone.
        try testing.expect(!try f.campaign(&.{3}));
        try testing.expect(try f.campaign(&.{ 3, 4, 5 }));
    }
}

test "SONNY-8470: a replaced config entry gives way to the config before it" {
    for ([_]bool{ false, true }) |persisted| {
        var f: Fixture = undefined;
        try f.init(2);
        defer f.deinit();
        try f.append(1, 0, 0, &.{ null, joint, final }, 1);
        if (persisted) try f.drain();
        try f.expect(final);
        // Only the last one goes, then the other too.
        try f.append(2, 2, 1, &.{null}, 1);
        if (persisted) try f.drain();
        try f.expect(joint);
        try f.append(3, 1, 1, &.{ null, null }, 1);
        try f.drain();
        try f.expect(old_config);
        try f.restart();
        try f.expect(old_config);
    }
}

test "SONNY-8470: a leader whose config change was replaced does not finish it when it leads again" {
    var f: Fixture = undefined;
    try f.init(1);
    defer f.deinit();
    try testing.expect(try f.campaign(&.{2}));
    try f.n.proposeConfigChange(&new);
    try f.expect(joint);
    try f.drain();
    const term = f.n.current_term;
    // Node 3 leads and replaces it.
    try f.append(term + 1, 1, term, &.{ null, null }, 3);
    try f.drain();
    try f.expect(old_config);

    try testing.expect(try f.campaign(&.{2}));
    const last = f.n.log.lastIndex();
    try f.drain();
    for (0..5) |_| try f.n.tick(null);
    try testing.expectEqual(last, f.n.log.lastIndex());
    try f.expect(old_config);
}

test "SONNY-8470: a snapshot carries the config at its index, not one after it" {
    var f: Fixture = undefined;
    try f.init(2);
    defer f.deinit();
    try f.append(1, 0, 0, &.{ null, joint }, 1);
    try f.drain();
    var point = try f.n.snapshotPoint();
    defer point.deinit();
    try testing.expectEqual(@as(u64, 1), point.index);
    try testing.expect(!point.is_joint);
    try testing.expectEqual(@as(usize, 3), point.voters.len);
    try f.n.reportSnapshot("state at 1");
    try testing.expect(!f.ms.snapshot_data.?.metadata.config.is_joint);
    // The log after it is still in use.
    try f.expect(joint);
    // Replaced now, it leaves what the snapshot says.
    try f.append(2, 1, 1, &.{null}, 2);
    try f.expect(old_config);
}

test "SONNY-8470: an installed snapshot brings its config, unless the log goes on after it" {
    const digest = d: {
        var out: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash("state", &out, .{});
        break :d out;
    };
    for ([_]u64{ 1, 2 }) |term| {
        var f: Fixture = undefined;
        try f.init(2);
        defer f.deinit();
        try f.append(1, 0, 0, &.{ null, null, joint }, 1);
        try f.drain();
        try f.n.step(1, .{ .install_snapshot = .{
            .term = 2,
            .leader_id = 1,
            .last_included_index = 2,
            .last_included_term = term,
            .offset = 0,
            .data = "state",
            .done = true,
            .checksum = digest,
            .config = old_config,
        } });
        try f.drain();
        try testing.expectEqual(@as(u64, if (term == 1) 3 else 2), f.n.log.lastIndex());
        try f.expect(if (term == 1) joint else old_config);
        try f.restart();
        try f.expect(if (term == 1) joint else old_config);
    }
}

test "SONNY-8470: a node outside an uncommitted final config can still be elected to commit it" {
    var f: Fixture = undefined;
    try f.init(2);
    defer f.deinit();
    try f.append(1, 0, 0, &.{ joint, final }, 1);
    try f.drain();
    try testing.expect(try f.campaign(&.{ 4, 5 }));
    // It leads until the final config is committed.
    try f.drain();
    try f.n.tick(null);
    try testing.expectEqual(state.Role.leader, f.n.role);
    const last = f.n.log.lastIndex();
    for ([_]u64{ 4, 5 }) |p| try f.n.step(p, .{ .append_entries_response = .{
        .term = f.n.current_term,
        .success = true,
        .match_index = last,
        .conflict_index = 0,
        .conflict_term = 0,
    } });
    try testing.expectEqual(last, f.n.log.committed);
    try f.drain();
    try f.n.tick(null);
    try testing.expectEqual(state.Role.follower, f.n.role);
    // Now nobody needs it any more.
    try testing.expect(!try f.campaign(&.{ 4, 5 }));
}

test "SONNY-8470: a config entry no node can apply is not accepted" {
    var f: Fixture = undefined;
    try f.init(2);
    defer f.deinit();
    for ([_][]const u8{ "\x02", "\x00\x00\x00\x00\x00", "\x00\x01\x00\x00\x00" ++ "\x00" ** 8 }) |data| {
        try f.n.step(1, .{ .append_entries = .{
            .term = 1,
            .leader_id = 1,
            .prev_log_index = 0,
            .prev_log_term = 0,
            .entries = &.{.{ .index = 1, .term = 1, .kind = .config, .data = data }},
            .leader_commit = 0,
        } });
        try testing.expectEqual(@as(u64, 0), f.n.log.lastIndex());
        try f.expect(old_config);
    }
}

test "SONNY-8470: a node that ran out of memory over a config entry catches up on it" {
    const data = try mem.MembershipState.serializeConfig(alloc, joint);
    defer alloc.free(data);
    const msg: rpc.Message = .{ .append_entries = .{
        .term = 1,
        .leader_id = 1,
        .prev_log_index = 0,
        .prev_log_term = 0,
        .entries = &.{.{ .index = 1, .term = 1, .kind = .config, .data = data }},
        .leader_commit = 0,
    } };
    var stale: usize = 0;
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var fa = testing.FailingAllocator.init(alloc, .{});
        var ms = stg.InMemoryStorage.init(alloc);
        defer ms.deinit();
        var n = try RaftNode.init(fa.allocator(), .{ .id = 2, .peers = &.{ 1, 3 }, .pre_vote = false }, ms.storage());
        defer n.deinit();
        fa.fail_index = fa.alloc_index + fail_index;
        n.step(1, msg) catch {};
        fa.fail_index = std.math.maxInt(usize);
        if (n.log.lastIndex() == 1 and !n.membership_state.is_joint) stale += 1;
        // Whatever the log holds counts before the node does anything else.
        try n.tick(null);
        try testing.expectEqual(n.log.lastIndex() == 1, n.membership_state.is_joint);
        if (!fa.has_induced_failure) break;
    }
    try testing.expect(stale > 0);
}

test "SONNY-8470: a snapshot taken before a config entry was noted still has it" {
    const data = try mem.MembershipState.serializeConfig(alloc, joint);
    defer alloc.free(data);
    const msg: rpc.Message = .{ .append_entries = .{
        .term = 1,
        .leader_id = 1,
        .prev_log_index = 0,
        .prev_log_term = 0,
        .entries = &.{.{ .index = 1, .term = 1, .kind = .config, .data = data }},
        .leader_commit = 1,
    } };
    for ([_]bool{ false, true }) |staged| {
        var stale: usize = 0;
        var fail_index: usize = 0;
        while (true) : (fail_index += 1) {
            var fa = testing.FailingAllocator.init(alloc, .{});
            var ms = stg.InMemoryStorage.init(alloc);
            defer ms.deinit();
            var n = try RaftNode.init(fa.allocator(), .{ .id = 2, .peers = &.{ 1, 3 }, .pre_vote = false }, ms.storage());
            defer n.deinit();
            fa.fail_index = fa.alloc_index + fail_index;
            n.step(1, msg) catch {};
            const failed = fa.has_induced_failure;
            fa.fail_index = std.math.maxInt(usize);
            _ = try n.ready();
            try n.advance();
            if (n.log.applied == 1) {
                if (!n.membership_state.is_joint) stale += 1;
                if (staged) {
                    var point = try n.snapshotPoint();
                    defer point.deinit();
                    var s = try ms.storage().stageSnapshot(alloc, .{ .metadata = point.metadata(), .data = "state" });
                    defer ms.storage().releaseStagedSnapshot(&s);
                    try n.commitSnapshot(&s);
                } else try n.reportSnapshot("state");
                try testing.expect(ms.snapshot_data.?.metadata.config.is_joint);
                try n.tick(null);
                try testing.expect(n.membership_state.is_joint);
            }
            if (!failed) break;
        }
        try testing.expect(stale > 0);
    }
}

test "SONNY-8470: a config whose entry was dropped before its replacement was stored does not stay" {
    const payload: rpc.Message = .{ .append_entries = .{
        .term = 2,
        .leader_id = 1,
        .prev_log_index = 1,
        .prev_log_term = 1,
        .entries = &.{.{ .index = 2, .term = 2, .kind = .normal, .data = "payload" }},
        .leader_commit = 1,
    } };
    const data = try mem.MembershipState.serializeConfig(alloc, joint);
    defer alloc.free(data);
    var dropped: usize = 0;
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var fa = testing.FailingAllocator.init(alloc, .{});
        var ms = stg.InMemoryStorage.init(alloc);
        defer ms.deinit();
        var n = try RaftNode.init(fa.allocator(), .{ .id = 2, .peers = &.{ 1, 3 }, .pre_vote = false }, ms.storage());
        defer n.deinit();
        try n.step(1, .{ .append_entries = .{
            .term = 1,
            .leader_id = 1,
            .prev_log_index = 0,
            .prev_log_term = 0,
            .entries = &.{
                .{ .index = 1, .term = 1, .kind = .normal, .data = "payload" },
                .{ .index = 2, .term = 1, .kind = .config, .data = data },
            },
            .leader_commit = 1,
        } });
        // Leave no spare room in the log's list.
        n.log.unstable_entries.shrinkAndFree(fa.allocator(), n.log.unstable_entries.items.len);
        fa.fail_index = fa.alloc_index + fail_index;
        n.step(1, payload) catch {};
        const failed = fa.has_induced_failure;
        fa.fail_index = std.math.maxInt(usize);
        if (n.log.lastIndex() == 1) dropped += 1;
        try n.tick(null);
        try testing.expectEqual(try n.log.holds(2, 1), n.membership_state.is_joint);
        if (!failed) break;
    }
    try testing.expect(dropped > 0);
}

// --- Whose requests a node processes ---------------------------------------

const two: rpc.ClusterConfig = .{ .voters = &.{ 1, 2 }, .voters_outgoing = &.{}, .is_joint = false };
const two_joint: rpc.ClusterConfig = .{ .voters = &.{ 1, 2 }, .voters_outgoing = &old, .is_joint = true };

const Request = enum { vote, pre_vote, append, install };

/// A request from `id`, up to date with a log of three entries of term 1.
fn request(kind: Request, id: u64, term: u64) rpc.Message {
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash("state", &digest, .{});
    return switch (kind) {
        .vote, .pre_vote => .{ .request_vote = .{
            .term = term,
            .candidate_id = id,
            .last_log_index = 3,
            .last_log_term = 1,
            .pre_vote = kind == .pre_vote,
        } },
        .append => .{ .append_entries = .{
            .term = term,
            .leader_id = id,
            .prev_log_index = 3,
            .prev_log_term = 1,
            .entries = &.{},
            .leader_commit = 3,
        } },
        .install => .{ .install_snapshot = .{
            .term = term,
            .leader_id = id,
            .last_included_index = 10,
            .last_included_term = 1,
            .offset = 0,
            .data = "state",
            .done = true,
            .checksum = digest,
            .config = two,
        } },
    };
}

/// Whether the node granted the vote or follows the sender; if not, nothing
/// about it may have changed.
fn processed(n: *RaftNode, sender: node_mod.Sender, kind: Request, term: u64) !bool {
    const before = .{ n.current_term, n.voted_for, n.leader_id, n.role, n.log.lastIndex(), n.log.snapshot_index };
    try n.stepFrom(sender, request(kind, sender.id, term));
    var granted = false;
    const rd = try n.ready();
    for (rd.messages) |out| if (out.msg == .request_vote_response) {
        granted = out.msg.request_vote_response.vote_granted;
    };
    try n.advance();
    if (granted or (n.leader_id != before[2] and n.leader_id == sender.id)) {
        if (kind == .install) try testing.expectEqual(@as(u64, 10), n.log.snapshot_index);
        return true;
    }
    try testing.expectEqual(before, .{ n.current_term, n.voted_for, n.leader_id, n.role, n.log.lastIndex(), n.log.snapshot_index });
    return false;
}

fn leaderSilent(n: *RaftNode) void {
    n.election_state.election_elapsed = n.election_state.election_tick;
}

test "SONNY-8470: a node that hears from a leader, or leads, refuses votes and keeps its term" {
    for ([_]Request{ .vote, .pre_vote }) |kind| {
        var f: Fixture = undefined;
        try f.init(2);
        defer f.deinit();
        try f.append(1, 0, 0, &.{ null, null, null }, 3);
        try f.drain();
        try testing.expect(!try processed(&f.n, .{ .id = 3 }, kind, 2));
        for (1..f.n.election_state.election_tick) |_| f.n.election_state.tickElection();
        try testing.expect(!try processed(&f.n, .{ .id = 3 }, kind, 2));
        f.n.election_state.tickElection();
        try testing.expect(try processed(&f.n, .{ .id = 3 }, kind, 2));
    }
    var f: Fixture = undefined;
    try f.init(1);
    defer f.deinit();
    try testing.expect(try f.campaign(&.{2}));
    try f.drain();
    const term = f.n.current_term;
    for ([_]Request{ .vote, .pre_vote }) |kind| try testing.expect(!try processed(&f.n, .{ .id = 3 }, kind, term + 5));
    try testing.expectEqual(state.Role.leader, f.n.role);
}

test "SONNY-8470: a vote or snapshot of a node no config names needs a transport that verified it" {
    for (std.enums.values(Request)) |kind| for ([_]bool{ false, true }) |compacted| for ([_]bool{ false, true }) |verified| {
        var f: Fixture = undefined;
        try f.init(2);
        defer f.deinit();
        // Node 3 leaves the cluster.
        try f.append(1, 0, 0, &.{ null, two_joint, two }, 3);
        try f.drain();
        try f.expect(two);
        if (compacted) try f.n.reportSnapshot("state at 3");
        leaderSilent(&f.n);
        // Until it is compacted a config before the newest one names node 3.
        // AppendEntries of a valid term are always processed.
        try testing.expectEqual(kind == .append or !compacted or verified, try processed(&f.n, .{ .id = 3, .verified = verified }, kind, 2));
        // Never named.
        leaderSilent(&f.n);
        try testing.expectEqual(kind == .append or verified, try processed(&f.n, .{ .id = 9, .verified = verified }, kind, 3));
        try testing.expect(!try processed(&f.n, .{ .id = 0, .verified = verified }, kind, 4));
    };
}

test "SONNY-8470: a node takes a snapshot from the leader it follows in this term, named or not" {
    var f: Fixture = undefined;
    try f.init(2);
    defer f.deinit();
    try f.append(1, 0, 0, &.{ null, null, null }, 3);
    try f.drain();
    try testing.expect(try processed(&f.n, .{ .id = 9 }, .append, 2));
    // Not from another node, nor in a term it has not led yet.
    try testing.expect(!try processed(&f.n, .{ .id = 8 }, .install, 2));
    try f.n.step(9, request(.install, 9, 3));
    try testing.expectEqual(@as(u64, 2), f.n.current_term);
    try testing.expectEqual(@as(u64, 0), f.n.log.snapshot_index);
    try f.n.step(9, request(.install, 9, 2));
    try f.drain();
    try testing.expectEqual(@as(u64, 10), f.n.log.snapshot_index);
}

/// Nodes 1..3 with the given configs, connected by a router; node 3 on real
/// files.
const Trio = struct {
    router: tc.Router,
    cluster: tc.Cluster,
    stores: [3]stg.InMemoryStorage,
    tmp: testing.TmpDir,
    path: []const u8,
    files: fstg.FileStorage,
    nodes: [4]RaftNode,

    fn init(self: *Trio, cfgs: [3]node_mod.Config) !void {
        self.router.init(alloc);
        self.cluster = .{ .router = &self.router };
        self.tmp = testing.tmpDir(.{});
        self.path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/raft", .{self.tmp.sub_path});
        self.files = try fstg.FileStorage.init(alloc, self.path);
        for (cfgs, 1..) |cfg, id| {
            if (id < 3) self.stores[id] = stg.InMemoryStorage.init(alloc);
            var c = cfg;
            c.id = id;
            c.rng_seed = id;
            self.nodes[id] = try RaftNode.init(alloc, c, if (id < 3) self.stores[id].storage() else self.files.storage());
            self.nodes[id].setTransport(self.router.transport(id));
            self.cluster.nodes[id] = &self.nodes[id];
        }
    }

    fn deinit(self: *Trio) void {
        for (1..4) |id| {
            self.nodes[id].deinit();
            if (id < 3) self.stores[id].deinit();
        }
        self.files.deinit();
        alloc.free(self.path);
        self.tmp.cleanup();
        self.cluster.deinit();
        self.router.deinit();
    }

    /// Stop node 3 and start it again from its files.
    fn restartThird(self: *Trio, cfg: node_mod.Config) !void {
        self.nodes[3].deinit();
        self.files.deinit();
        self.files = try fstg.FileStorage.init(alloc, self.path);
        var c = cfg;
        c.rng_seed = 3;
        self.nodes[3] = try RaftNode.init(alloc, c, self.files.storage());
        self.nodes[3].setTransport(self.router.transport(3));
    }

    fn tickAll(self: *Trio) !void {
        for (1..4) |id| try self.cluster.tick(id);
    }
};

test "SONNY-8470: a new node, or one with an old config, catches up from a leader it does not know" {
    const state_at = "a state of several chunks. " ** 200;
    // Knows nobody, or only nodes that are gone.
    for ([_][]const u64{ &.{}, &.{ 7, 8 } }) |peers| for ([_]bool{ false, true }) |compacted| for ([_]bool{ false, true }) |staged| {
        var t: Trio = undefined;
        try t.init(.{
            .{ .id = 1, .peers = &.{2}, .snapshot_chunk_size = 1024 },
            .{ .id = 2, .peers = &.{1} },
            .{ .id = 3, .peers = peers, .stage_received_snapshots = staged },
        });
        defer t.deinit();
        try t.cluster.electOne();
        try t.cluster.proposeMany(5);
        if (compacted) for (t.nodes[1..3]) |*n| try n.reportSnapshot(state_at);

        try t.nodes[1].proposeConfigChange(&.{ 1, 2, 3 });
        try t.cluster.settle();
        for (0..60) |_| try t.tickAll();
        try t.nodes[1].propose("after");
        for (0..5) |_| try t.tickAll();

        const n = &t.nodes[3];
        try testing.expectEqual(state.Role.leader, t.nodes[1].role);
        try testing.expectEqual(@as(?u64, 1), n.leader_id);
        try testing.expectEqual(t.nodes[1].log.lastIndex(), n.log.applied);
        try testing.expectEqual(t.nodes[1].log.snapshot_index, n.log.snapshot_index);
        try testing.expectEqual(@as(usize, 3), n.membership_state.voters.items.len);
        try testing.expect(!n.membership_state.is_joint);
        if (compacted) {
            const got = (try t.files.storage().loadSnapshot()).?;
            defer stg.freeSnapshot(alloc, got);
            try testing.expectEqualStrings(state_at, got.data);
        }
    };
}

test "SONNY-8470: a joining node does not campaign before the cluster names it, and then does" {
    for ([_]bool{ false, true }) |pre_vote| for ([_][]const u64{ &.{}, &.{ 1, 2 } }) |peers| for ([_]bool{ false, true }) |compacted| {
        const third: node_mod.Config = .{ .id = 3, .peers = peers, .pre_vote = pre_vote, .joining = true };
        var t: Trio = undefined;
        try t.init(.{
            .{ .id = 1, .peers = &.{2}, .pre_vote = pre_vote },
            .{ .id = 2, .peers = &.{1}, .pre_vote = pre_vote },
            third,
        });
        defer t.deinit();
        try t.cluster.electOne();
        try t.cluster.proposeMany(5);
        if (compacted) for (t.nodes[1..3]) |*n| try n.reportSnapshot("state");

        // Many election timeouts, before and after a restart.
        const n = &t.nodes[3];
        for (0..2) |_| {
            for (0..200) |_| {
                try t.cluster.tick(3);
                try testing.expectEqual(state.Role.follower, n.role);
            }
            try testing.expectEqual(@as(u64, 0), n.current_term);
            try testing.expectEqual(@as(u64, 0), n.log.lastIndex());
            try testing.expectEqual(@as(u64, 0), n.stats().elections_started);
            try t.restartThird(third);
        }

        try t.nodes[1].proposeConfigChange(&.{ 1, 2, 3 });
        try t.cluster.settle();
        for (0..60) |_| try t.tickAll();
        try testing.expectEqual(state.Role.leader, t.nodes[1].role);
        try testing.expectEqual(t.nodes[1].log.lastIndex(), n.log.applied);
        try testing.expectEqual(@as(usize, 3), n.membership_state.voters.items.len);

        // It takes part in elections like the others now, with the option
        // still set.
        try t.restartThird(third);
        t.router.isolated[1] = true;
        for (0..400) |_| for (2..4) |id| {
            if (t.nodes[2].role != .leader and n.role != .leader) try t.cluster.tick(id);
        };
        try testing.expect(n.role == .leader or t.nodes[2].role == .leader);
        // And it can win one, once node 2 no longer hears from a leader.
        for (0..400) |_| if (n.role != .leader) {
            t.nodes[2].election_state.election_elapsed = t.nodes[2].election_state.election_tick;
            try t.cluster.tick(3);
        };
        try testing.expect(n.stats().elections_started > 0);
    };
}

test "SONNY-8470: a node its config does not name votes once its leader is gone" {
    // Whatever its timeout, and however long the leader has been gone.
    for ([_]u32{ 10, 11, 19 }) |timeout| for (0..45) |extra| {
        var ms = stg.InMemoryStorage.init(alloc);
        defer ms.deinit();
        var n = try RaftNode.init(alloc, .{ .id = 4, .peers = &.{}, .joining = true, .pre_vote = false, .election_tick = 10 }, ms.storage());
        defer n.deinit();
        try n.step(1, .{ .append_entries = .{ .term = 1, .leader_id = 1, .prev_log_index = 0, .prev_log_term = 0, .entries = &.{}, .leader_commit = 0 } });
        n.election_state.election_timeout = timeout;
        for (0..timeout + extra) |_| try n.tick(null);
        try testing.expectEqual(state.Role.follower, n.role);
        try n.stepFrom(.{ .id = 2, .verified = true }, .{ .request_vote = .{ .term = 2, .candidate_id = 2, .last_log_index = 1, .last_log_term = 1, .pre_vote = false } });
        try testing.expectEqual(@as(u64, 2), n.current_term);
        try testing.expectEqual(@as(?u64, 2), n.voted_for);
    };
}

test "SONNY-8470: a joining node whose config entry is replaced waits again" {
    var ms = stg.InMemoryStorage.init(alloc);
    defer ms.deinit();
    var n = try RaftNode.init(alloc, .{ .id = 2, .peers = &.{}, .joining = true, .pre_vote = false }, ms.storage());
    defer n.deinit();
    const data = try mem.MembershipState.serializeConfig(alloc, joint_adding);
    defer alloc.free(data);
    for ([_]rpc.Entry{
        .{ .index = 1, .term = 1, .kind = .config, .data = data },
        .{ .index = 1, .term = 2, .kind = .normal, .data = "payload" },
    }) |e| {
        try n.step(1, .{ .append_entries = .{ .term = e.term, .leader_id = 1, .prev_log_index = 0, .prev_log_term = 0, .entries = &.{e}, .leader_commit = 0 } });
        const cfg = n.membership_state.config();
        try testing.expectEqual(e.kind == .config, std.mem.indexOfScalar(u64, cfg.voters, 2) != null);
    }
    _ = try n.ready();
    try n.advance();
    for (0..200) |_| try n.tick(null);
    try testing.expectEqual(@as(u64, 0), n.stats().elections_started);
}

const joint_adding: rpc.ClusterConfig = .{ .voters = &.{ 1, 2, 3 }, .voters_outgoing = &.{ 1, 3 }, .is_joint = true };

test "SONNY-8470: the others elect a leader after the first one stops, whatever their timeouts" {
    for ([_][2]u32{ .{ 10, 10 }, .{ 10, 50 }, .{ 50, 10 } }) |ticks| for ([_]bool{ false, true }) |pre_vote| {
        var t: Trio = undefined;
        try t.init(.{
            .{ .id = 1, .peers = &.{ 2, 3 }, .pre_vote = pre_vote },
            .{ .id = 2, .peers = &.{ 1, 3 }, .pre_vote = pre_vote, .election_tick = ticks[0] },
            .{ .id = 3, .peers = &.{ 1, 2 }, .pre_vote = pre_vote, .election_tick = ticks[1] },
        });
        defer t.deinit();
        try t.cluster.electOne();
        try t.cluster.proposeMany(3);
        t.router.isolated[1] = true;
        var i: u32 = 0;
        while (t.nodes[2].role != .leader and t.nodes[3].role != .leader) : (i += 1) {
            // Twice the longest timeout, after which both have campaigned.
            try testing.expect(i < 4 * @max(ticks[0], ticks[1]));
            for (2..4) |id| try t.cluster.tick(id);
        }
        // The old leader follows when it is back.
        t.router.isolated[1] = false;
        for (0..5) |_| try t.tickAll();
        try testing.expectEqual(state.Role.follower, t.nodes[1].role);
    };
}

test "SONNY-8470: a verified node outside the config has no vote" {
    var f: Fixture = undefined;
    try f.init(1);
    defer f.deinit();
    try testing.expect(!try f.campaign(&.{}));
    const grant: rpc.Message = .{ .request_vote_response = .{ .term = f.n.current_term, .vote_granted = true, .pre_vote = false } };
    for ([_]u64{ 4, 5, 6 }) |id| try f.n.stepFrom(.{ .id = id, .verified = true }, grant);
    try testing.expectEqual(state.Role.candidate, f.n.role);
    try f.n.stepFrom(.{ .id = 3, .verified = true }, grant);
    try testing.expectEqual(state.Role.leader, f.n.role);
}

test "SONNY-8470: a removed node that missed its removal neither deposes the leader nor leads" {
    for ([_]bool{ false, true }) |verified| for ([_]bool{ false, true }) |compacted| for ([_]bool{ false, true }) |pre_vote| {
        var router: tc.Router = undefined;
        router.init(alloc);
        defer router.deinit();
        var cluster: tc.Cluster = .{ .router = &router, .verified = verified };
        defer cluster.deinit();
        var stores: [4]stg.InMemoryStorage = undefined;
        var nodes: [4]RaftNode = undefined;
        for (1..4) |id| {
            stores[id] = stg.InMemoryStorage.init(alloc);
            nodes[id] = try RaftNode.init(alloc, .{
                .id = id,
                .peers = switch (id) {
                    1 => &.{ 2, 3 },
                    2 => &.{ 1, 3 },
                    else => &.{ 1, 2 },
                },
                .pre_vote = pre_vote,
                .rng_seed = id,
            }, stores[id].storage());
            nodes[id].setTransport(router.transport(id));
            cluster.nodes[id] = &nodes[id];
        }
        defer for (1..4) |id| {
            nodes[id].deinit();
            stores[id].deinit();
        };
        try cluster.electOne();
        router.isolated[3] = true;
        try nodes[1].proposeConfigChange(&.{ 1, 2 });
        try cluster.settle();
        for (0..10) |_| try cluster.tick(1);
        for (nodes[1..3]) |*n| {
            try testing.expect(!n.membership_state.is_joint);
            try testing.expectEqual(@as(usize, 2), n.membership_state.voters.items.len);
            try testing.expectEqual(n.log.lastIndex(), n.log.applied);
            if (compacted) try n.reportSnapshot("state");
        }
        try testing.expectEqual(@as(usize, 3), nodes[3].membership_state.voters.items.len);

        router.isolated[3] = false;
        const term = nodes[1].current_term;
        for (0..200) |_| {
            for (1..4) |id| try cluster.tick(id);
            try testing.expectEqual(state.Role.leader, nodes[1].role);
            try testing.expectEqual(term, nodes[1].current_term);
            try testing.expect(nodes[3].role != .leader);
        }
        // Nor does it lead once the leader is gone.
        router.isolated[1] = true;
        for (0..200) |_| {
            for (2..4) |id| try cluster.tick(id);
            try testing.expect(nodes[3].role != .leader);
        }
    };
}
