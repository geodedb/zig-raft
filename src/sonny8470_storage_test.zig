// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-2026 CodePros

//! SONNY-8470: what a snapshot, a Ready and the entry log may contain, and
//! which reads and writes the storage refuses.

const std = @import("std");
const tp = @import("thread_pool");
const rpc = @import("rpc.zig");
const stg = @import("storage.zig");
const state = @import("state.zig");
const node_mod = @import("node.zig");
const trans = @import("transport.zig");
const fstg = @import("file_storage.zig");

const RaftNode = node_mod.RaftNode;
const FileStorage = fstg.FileStorage;
const alloc = std.testing.allocator;
const testing = std.testing;

fn io() std.Io {
    return std.Io.Threaded.global_single_threaded.io();
}

const Store = struct {
    tmp: testing.TmpDir,
    path: []const u8,
    fs: FileStorage,

    fn init(self: *Store) !void {
        self.tmp = testing.tmpDir(.{});
        errdefer self.tmp.cleanup();
        self.path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/raft", .{self.tmp.sub_path});
        errdefer alloc.free(self.path);
        self.fs = try FileStorage.init(alloc, self.path);
    }

    fn deinit(self: *Store) void {
        self.fs.deinit();
        alloc.free(self.path);
        self.tmp.cleanup();
    }

    /// As after a failed append.
    fn closeLog(self: *Store) void {
        self.fs.wal_log.?.deinit();
        self.fs.wal_log = null;
    }
};

const cfg3 = rpc.ClusterConfig{ .voters = &.{ 1, 2, 3 }, .voters_outgoing = &.{}, .is_joint = false };

fn entry(index: u64, term: u64) rpc.Entry {
    return .{ .index = index, .term = term, .kind = .normal, .data = "payload" };
}

fn run(buf: []rpc.Entry, first: u64, last: u64) []const rpc.Entry {
    for (first..last + 1, 0..) |index, i| buf[i] = entry(index, 1);
    return buf[0 .. last + 1 - first];
}

fn ae(prev: u64, entries: []const rpc.Entry, commit: u64) rpc.Message {
    return .{ .append_entries = .{
        .term = 1,
        .leader_id = 1,
        .prev_log_index = prev,
        .prev_log_term = if (prev == 0) 0 else 1,
        .entries = entries,
        .leader_commit = commit,
    } };
}

fn install(index: u64, data: []const u8) rpc.Message {
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(data, &digest, .{});
    return .{ .install_snapshot = .{
        .term = 1,
        .leader_id = 1,
        .last_included_index = index,
        .last_included_term = 1,
        .offset = 0,
        .data = data,
        .done = true,
        .checksum = digest,
        .config = cfg3,
    } };
}

fn drain(n: *RaftNode) !void {
    _ = try n.ready();
    try n.advance();
}

/// Node 1 of three leads in term 1; its peers answer nothing yet.
fn lead(n: *RaftNode) !void {
    while (n.role != .candidate) try n.tick(null);
    try n.step(2, .{ .request_vote_response = .{ .term = n.current_term, .vote_granted = true, .pre_vote = false } });
    try testing.expectEqual(state.Role.leader, n.role);
    try drain(n);
}

/// Peer 2 holds everything up to `index`.
fn ack(n: *RaftNode, index: u64) !void {
    try n.step(2, .{ .append_entries_response = .{ .term = n.current_term, .success = true, .match_index = index, .conflict_index = 0, .conflict_term = 0 } });
    try drain(n);
}

const leader_config: node_mod.Config = .{ .id = 1, .peers = &.{ 2, 3 }, .pre_vote = false, .rng_seed = 1 };

// --- Snapshots --------------------------------------------------------------

test "SONNY-8470: a state is not saved as the snapshot installed after it" {
    for ([_]bool{ false, true }) |staged| for ([_]bool{ false, true }) |in_cycle| {
        var store: Store = undefined;
        try store.init();
        defer store.deinit();
        var n = try RaftNode.init(alloc, .{ .id = 2, .peers = &.{ 1, 3 }, .stage_received_snapshots = staged }, store.fs.storage());
        defer n.deinit();
        var buf: [16]rpc.Entry = undefined;
        try n.step(1, ae(0, run(&buf, 1, 15), 15));
        if (!in_cycle) try drain(&n) else _ = try n.ready();
        try n.step(1, install(20, "state at 20"));
        if (in_cycle) try n.advance();
        // The state machine is at 15.
        try testing.expectError(error.SnapshotOutOfDate, n.reportSnapshot("state at 15"));
        try testing.expectEqual(@as(u64, 0), store.fs.snapshot_index);
        try drain(&n);
        const got = (try store.fs.loadSnapshotImpl()).?;
        defer stg.freeSnapshot(alloc, got);
        try testing.expectEqualStrings("state at 20", got.data);
        // At 20 there is nothing new to save either.
        try testing.expectError(error.SnapshotOutOfDate, n.reportSnapshot("state at 20"));
    };
}

test "SONNY-8470: a snapshot is saved for the index its caller states" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    var n = try RaftNode.init(alloc, .{ .id = 2, .peers = &.{ 1, 3 } }, store.fs.storage());
    defer n.deinit();
    var buf: [16]rpc.Entry = undefined;
    try n.step(1, ae(0, run(&buf, 1, 15), 12));
    try drain(&n);
    try testing.expectError(error.SnapshotNotApplied, n.reportSnapshotAt(13, "state at 13"));
    try n.reportSnapshotAt(10, "state at 10");
    try testing.expectError(error.SnapshotOutOfDate, n.reportSnapshotAt(10, "state at 10"));
    try testing.expectEqual(@as(u64, 10), store.fs.snapshot_index);
    try testing.expectEqual(@as(u64, 1), store.fs.snapshot_term);
    try testing.expectEqual(@as(u64, 15), n.log.lastIndex());
    try testing.expectEqual(@as(u64, 12), n.log.applied);
}

test "SONNY-8470: an acknowledgement without an index counts for the snapshot that was sent" {
    var ms = stg.InMemoryStorage.init(alloc);
    defer ms.deinit();
    var n = try RaftNode.init(alloc, leader_config, ms.storage());
    defer n.deinit();
    try lead(&n);
    for (2..11) |_| try n.propose("x");
    try drain(&n);
    try ack(&n, 10);
    try n.reportSnapshot("state at 10");
    const p = n.replication_state.?.peers.getPtr(3).?;
    p.next_index = 5;
    try n.tick(null);
    try testing.expectEqual(@as(u64, 10), p.pending_snapshot_index);
    for (11..51) |_| try n.propose("x");
    try drain(&n);
    try ack(&n, 50);
    try n.reportSnapshot("state at 50");
    try testing.expectEqual(@as(u64, 50), n.log.snapshot_index);

    const old_ack: rpc.Message = .{ .install_snapshot_response = .{ .term = n.current_term, .success = true, .last_index = 0 } };
    try n.step(3, old_ack);
    try testing.expectEqual(@as(u64, 10), p.match_index);
    try testing.expectEqual(@as(u64, 0), p.pending_snapshot_index);
    // Nothing was sent since.
    try n.step(3, old_ack);
    try testing.expectEqual(@as(u64, 10), p.match_index);
}

// --- Entries ----------------------------------------------------------------

test "SONNY-8470: an entry no message or record can hold is not proposed" {
    const MiB = 1 << 20;
    const big = try alloc.alloc(u8, 17 * MiB);
    defer alloc.free(big);
    @memset(big, 'x');
    for ([_]struct { u64, u64, usize }{
        .{ 100, 50, 50 },
        .{ 0, 50, 50 },
        .{ 50, 100, 50 },
        // One record of the log: 16 MiB less its header, checksum, term and kind.
        .{ 0, 64 * MiB, 16 * MiB - 12 - 4 - 9 },
        .{ 32 * MiB, 64 * MiB, 16 * MiB - 12 - 4 - 9 },
    }) |c| {
        var store: Store = undefined;
        try store.init();
        defer store.deinit();
        var config = leader_config;
        config.max_entry_size = c[0];
        config.max_bytes_per_msg = c[1];
        var n = try RaftNode.init(alloc, config, store.fs.storage());
        defer n.deinit();
        try lead(&n);
        try testing.expectError(error.EntryTooLarge, n.propose(big[0 .. c[2] + 1]));
        try n.propose(big[0..c[2]]);
        try drain(&n);
        try testing.expectEqual(n.log.lastIndex(), try store.fs.lastIndexImpl());
    }
}

test "SONNY-8470: a long backlog comes in several Readys, complete and in order" {
    const MiB = 1 << 20;
    const data = try alloc.alloc(u8, MiB);
    defer alloc.free(data);
    @memset(data, 'x');
    var ms = stg.InMemoryStorage.init(alloc);
    defer ms.deinit();
    const count = 40;
    for (1..count + 1) |i| try ms.appendEntriesImpl(&.{.{ .index = i, .term = 1, .kind = .normal, .data = data }});
    var n = try RaftNode.init(alloc, .{ .id = 2, .peers = &.{ 1, 3 } }, ms.storage());
    defer n.deinit();
    try n.step(1, ae(count, &.{}, count));
    try testing.expectEqual(@as(u64, count), n.log.committed);
    var next: u64 = 1;
    var readys: u32 = 0;
    while (next <= count) : (readys += 1) {
        try testing.expect(readys < count);
        const rd = try n.ready();
        var bytes: usize = 0;
        for (rd.committed_entries) |e| {
            try testing.expectEqual(next, e.index);
            next += 1;
            bytes += e.data.len;
        }
        try testing.expect(bytes <= 32 * MiB);
        try n.advance();
        try testing.expectEqual(next - 1, n.log.applied);
    }
    try testing.expect(readys > 1);
}

fn noHardState(_: *anyopaque, _: state.HardState) anyerror!void {
    return error.InputOutput;
}

test "SONNY-8470: a Ready that was not persisted cannot be applied" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    var vtable = store.fs.storage().vtable.*;
    var n = try RaftNode.init(alloc, .{ .id = 2, .peers = &.{ 1, 3 } }, .{ .ptr = store.fs.storage().ptr, .vtable = &vtable });
    defer n.deinit();
    try n.step(1, install(20, "state at 20"));
    _ = try n.ready();
    try testing.expectError(error.ReadyNotPersisted, n.advanceApply());
    vtable.saveHardState = noHardState;
    try testing.expectError(error.InputOutput, n.advancePersist());
    try testing.expectError(error.ReadyNotPersisted, n.advanceApply());
    vtable.saveHardState = store.fs.storage().vtable.saveHardState;
    try n.advance();
    try testing.expectEqual(@as(u64, 20), store.fs.snapshot_index);
}

// --- The entry log ----------------------------------------------------------

test "SONNY-8470: a read does not open the log; a heartbeat with a pool opens it once" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    var n = try RaftNode.init(alloc, leader_config, store.fs.storage());
    defer n.deinit();
    try lead(&n);
    for (0..5) |_| try n.propose("x");
    try drain(&n);
    var ipt = trans.InProcessTransport.init(alloc);
    defer ipt.deinit();
    for ([_]u64{ 2, 3 }) |p| try ipt.register(p);
    n.setTransport(ipt.transport());

    store.closeLog();
    try testing.expectError(stg.StorageError.Unavailable, store.fs.entriesImpl(1, 3));
    try testing.expect(store.fs.wal_log == null);
    const before = store.fs.log_syncs;
    var pool = try tp.ThreadPool.init(alloc, .{ .max_threads = 2 });
    defer pool.deinit();
    for (0..2) |_| try n.tick(&pool);
    try testing.expectEqual(before + 1, store.fs.log_syncs);
    for ([_]u64{ 2, 3 }) |p| {
        const msgs = try ipt.drain(p, alloc);
        defer alloc.free(msgs);
        defer for (msgs) |m| trans.InProcessTransport.freeMessage(alloc, m);
        try testing.expectEqual(@as(usize, 6), msgs[0].append_entries.entries.len);
    }
}

test "SONNY-8470: a gap is neither written to the log nor read from it" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try testing.expectError(error.LogGap, store.fs.appendEntriesImpl(&.{entry(2, 1)}));
    try store.fs.appendEntriesImpl(&.{ entry(1, 1), entry(2, 1) });
    try testing.expectError(error.LogGap, store.fs.appendEntriesImpl(&.{entry(4, 1)}));
    try testing.expectError(error.LogGap, store.fs.appendEntriesImpl(&.{ entry(3, 1), entry(5, 1) }));
    try testing.expectEqual(@as(u64, 2), try store.fs.lastIndexImpl());
    // A record under another index than the one asked for.
    _ = try store.fs.wal_log.?.appendBatchWithLsns(&.{4}, &.{"\x01\x00\x00\x00\x00\x00\x00\x00\x01four"});
    try store.fs.index.append(alloc, .{ .raft_index = 3, .term = 1, .data_len = 4 });
    try testing.expectError(stg.StorageError.LogCorrupted, store.fs.entriesImpl(1, 4));
}

test "SONNY-8470: a log that lost records while it was closed is not continued" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try store.fs.appendEntriesImpl(&.{ entry(1, 1), entry(2, 1) });
    const end = store.fs.wal_log.?.file_end;
    try store.fs.appendEntriesImpl(&.{entry(3, 1)});
    store.closeLog();
    {
        const file = try store.tmp.dir.openFile(io(), "raft/entries.wal", .{ .mode = .read_write });
        defer file.close(io());
        try file.setLength(io(), end);
    }
    try testing.expectError(stg.StorageError.LogCorrupted, store.fs.appendEntriesImpl(&.{entry(4, 1)}));
}

test "SONNY-8470: a directory's name is synced on every start" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    store.fs.deinit();
    store.fs = try FileStorage.init(alloc, store.path);
    // The directory itself and the one it is in.
    try testing.expect(store.fs.dir_syncs >= 2);

    // A path without a directory part, one character long.
    var cwd = try std.Io.Dir.cwd().openDir(io(), ".", .{});
    defer cwd.close(io());
    try testing.expectEqual(@as(c_int, 0), std.c.fchdir(store.tmp.dir.handle));
    defer _ = std.c.fchdir(cwd.handle);
    var fs = try FileStorage.init(alloc, "d");
    defer fs.deinit();
    try testing.expect(fs.dir_syncs >= 2);
}
