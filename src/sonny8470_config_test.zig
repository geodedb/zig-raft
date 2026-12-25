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
