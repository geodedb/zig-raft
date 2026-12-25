// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-2026 CodePros

//! SONNY-8470: ownership on error paths, and what a restart or a retry finds
//! after a failed write. Driven through real files under the leak-checking
//! allocator.

const std = @import("std");
const tp = @import("thread_pool");
const rpc = @import("rpc.zig");
const stg = @import("storage.zig");
const state = @import("state.zig");
const mem = @import("membership.zig");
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
    open: bool = true,

    fn init(self: *Store) !void {
        self.tmp = testing.tmpDir(.{});
        errdefer self.tmp.cleanup();
        self.path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/raft", .{self.tmp.sub_path});
        errdefer alloc.free(self.path);
        self.fs = try FileStorage.init(alloc, self.path);
        self.open = true;
    }

    fn reopen(self: *Store) !void {
        self.fs.deinit();
        self.open = false;
        self.fs = try FileStorage.init(alloc, self.path);
        self.open = true;
    }

    /// Close, then expect the next open to fail; leaves a usable store.
    fn expectRefused(self: *Store, repair: *const fn (*Store) anyerror!void) !void {
        self.fs.deinit();
        const opened = FileStorage.init(alloc, self.path);
        var refused = true;
        if (opened) |fs| {
            var o = fs;
            o.deinit();
            refused = false;
        } else |_| {}
        try repair(self);
        self.fs = try FileStorage.init(alloc, self.path);
        try testing.expect(refused);
    }

    fn write(self: *Store, name: []const u8, bytes: []const u8) !void {
        var buf: [64]u8 = undefined;
        try self.tmp.dir.writeFile(io(), .{ .sub_path = try std.fmt.bufPrint(&buf, "raft/{s}", .{name}), .data = bytes });
    }

    fn delete(self: *Store, name: []const u8) !void {
        var buf: [64]u8 = undefined;
        try self.tmp.dir.deleteFile(io(), try std.fmt.bufPrint(&buf, "raft/{s}", .{name}));
    }

    fn deinit(self: *Store) void {
        if (self.open) self.fs.deinit();
        alloc.free(self.path);
        self.tmp.cleanup();
    }
};

const cfg3 = rpc.ClusterConfig{ .voters = &.{ 1, 2, 3 }, .voters_outgoing = &.{}, .is_joint = false };

fn follower(a: std.mem.Allocator, store: *Store, staged: bool) !RaftNode {
    return RaftNode.init(a, .{ .id = 2, .peers = &.{ 1, 3 }, .stage_received_snapshots = staged }, store.fs.storage());
}

fn entry(index: u64, term: u64) rpc.Entry {
    return .{ .index = index, .term = term, .kind = .normal, .data = "payload" };
}

fn ae(term: u64, prev_index: u64, prev_term: u64, entries: []const rpc.Entry, commit: u64) rpc.Message {
    return .{ .append_entries = .{
        .term = term,
        .leader_id = 1,
        .prev_log_index = prev_index,
        .prev_log_term = prev_term,
        .entries = entries,
        .leader_commit = commit,
    } };
}

fn vote(term: u64, candidate: u64, last_index: u64, last_term: u64) rpc.Message {
    return .{ .request_vote = .{
        .term = term,
        .candidate_id = candidate,
        .last_log_index = last_index,
        .last_log_term = last_term,
        .pre_vote = false,
    } };
}

fn install(index: u64, term: u64, data: []const u8) rpc.Message {
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(data, &digest, .{});
    return .{ .install_snapshot = .{
        .term = term,
        .leader_id = 1,
        .last_included_index = index,
        .last_included_term = term,
        .offset = 0,
        .data = data,
        .done = true,
        .checksum = digest,
        .config = cfg3,
    } };
}

/// The leader has not been heard from for the shortest election timeout, so
/// a vote depends on the logs again.
fn leaderSilent(n: *RaftNode) void {
    n.election_state.election_elapsed = n.election_state.election_tick;
}

fn drain(n: *RaftNode) !void {
    _ = try n.ready();
    try n.advance();
}

// --- The log a node reports -------------------------------------------------

test "SONNY-8470: lastIndex and lastTerm follow a conflicting tail replaced by a shorter one" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try store.fs.appendEntriesImpl(&.{ entry(1, 1), entry(2, 1), entry(3, 1), entry(4, 1), entry(5, 1) });
    var n = try follower(alloc, &store, false);
    defer n.deinit();

    // A leader of term 2 replaces 3..5 with one entry.
    try n.step(1, ae(2, 2, 1, &.{entry(3, 2)}, 3));
    try drain(&n);
    try testing.expectEqual(@as(u64, 3), try store.fs.lastIndexImpl());
    try testing.expectEqual(@as(u64, 3), n.log.lastIndex());
    try testing.expectEqual(@as(u64, 2), n.log.lastTerm());

    // A candidate whose log ends in term 1 lacks the committed entry 3.
    leaderSilent(&n);
    try n.step(3, vote(3, 3, 5, 1));
    const rd = try n.ready();
    try testing.expectEqual(@as(usize, 1), rd.messages.len);
    try testing.expect(!rd.messages[0].msg.request_vote_response.vote_granted);
    try n.advance();
}

test "SONNY-8470: an AppendEntries that would replace a committed entry is refused" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    var n = try follower(alloc, &store, false);
    defer n.deinit();
    try n.step(1, ae(1, 0, 0, &.{ entry(1, 1), entry(2, 1) }, 2));
    try drain(&n);
    try testing.expectError(error.CommittedEntryConflict, n.step(1, ae(2, 1, 1, &.{entry(2, 2)}, 2)));
    try testing.expectEqual(@as(u64, 1), try n.log.term(2));
}

// --- Hard state -------------------------------------------------------------

test "SONNY-8470: a vote granted between advancePersist() and advanceApply() is persisted" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    {
        var n = try follower(alloc, &store, false);
        defer n.deinit();
        _ = try n.ready();
        try n.advancePersist();
        try n.step(3, vote(7, 3, 0, 0));
        try n.advanceApply();
        const rd = try n.ready();
        try testing.expectEqual(@as(usize, 1), rd.messages.len);
        try testing.expect(rd.messages[0].msg.request_vote_response.vote_granted);
        try n.advancePersist();
        // From here the consumer may send the vote.
        try n.advanceApply();
    }
    try store.reopen();
    const hs = try store.fs.loadHardStateImpl();
    try testing.expectEqual(@as(u64, 7), hs.current_term);
    try testing.expectEqual(@as(?u64, 3), hs.voted_for);
}

fn repairHardState(s: *Store) anyerror!void {
    try s.delete("hard_state");
}

test "SONNY-8470: a damaged hard_state fails init instead of forgetting the vote" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try store.fs.saveHardStateImpl(.{ .current_term = 9, .voted_for = 3 });
    try store.write("hard_state", &([_]u8{0xAB} ** 20));
    try store.expectRefused(&repairHardState);
}

test "SONNY-8470: hard state round-trips, and the id that means no vote is not saved as one" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    const max = std.math.maxInt(u64);
    for ([_]state.HardState{
        .{ .current_term = 0, .voted_for = null },
        .{ .current_term = max, .voted_for = 0 },
        .{ .current_term = max - 1, .voted_for = max - 1 },
        .{ .current_term = 1 << 63, .voted_for = 1 << 63 },
    }) |hs| {
        try store.fs.saveHardStateImpl(hs);
        try store.reopen();
        try testing.expect(hs.eql(try store.fs.loadHardStateImpl()));
    }
    try testing.expectError(error.InvalidHardState, store.fs.saveHardStateImpl(.{ .current_term = 4, .voted_for = max }));
}

test "SONNY-8470: saving the hard state closes its file once when the rename fails" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try store.tmp.dir.createDirPath(io(), "raft/hard_state/x");
    if (store.fs.saveHardStateImpl(.{ .current_term = 1, .voted_for = 1 })) |_| return error.TestUnexpectedResult else |_| {}
    try store.tmp.dir.deleteTree(io(), "raft/hard_state");
    try store.fs.saveHardStateImpl(.{ .current_term = 1, .voted_for = 1 });
}

// --- Snapshots --------------------------------------------------------------

fn repairMeta(s: *Store) anyerror!void {
    try s.delete("snapshot.meta");
}

test "SONNY-8470: a damaged snapshot.meta fails init instead of opening without the snapshot" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try store.fs.saveSnapshotImpl(.{ .metadata = .{ .index = 5, .term = 1, .config = cfg3 }, .data = "state" });
    try store.write("snapshot.meta", &([_]u8{0xAB} ** 81));
    try store.expectRefused(&repairMeta);
}

test "SONNY-8470: a config length near the end of u32 in snapshot.meta is an error" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    var meta: [60]u8 = .{0} ** 60;
    std.mem.writeInt(u64, meta[0..8], 5, .little);
    std.mem.writeInt(u32, meta[48..52], std.math.maxInt(u32), .little);
    std.mem.writeInt(u32, meta[56..60], std.hash.Crc32.hash(meta[0..56]), .little);
    try store.write("snapshot.meta", &meta);
    try store.expectRefused(&repairMeta);
}

test "SONNY-8470: a snapshot whose data file is missing is an error, not no snapshot" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try store.fs.saveSnapshotImpl(.{ .metadata = .{ .index = 5, .term = 1, .config = cfg3 }, .data = "state" });
    try store.delete("snapshot.data");
    try testing.expectError(stg.StorageError.Unavailable, store.fs.loadSnapshotImpl());
    try testing.expectError(stg.StorageError.Unavailable, store.fs.loadSnapshotMetadataImpl());
}

test "SONNY-8470: a staged snapshot whose sync failed is not committed by a retry" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    const s = store.fs.storage();
    var staged = try s.beginStagedSnapshot(alloc, .{ .index = 5, .term = 1, .config = cfg3 });
    defer s.releaseStagedSnapshot(&staged);
    try s.appendStagedSnapshot(&staged, "state");
    _ = staged.finish();
    store.fs.crash_at = .staged_sync;
    try testing.expectError(error.InputOutput, s.syncStagedSnapshot(&staged));
    store.fs.crash_at = .none;
    // A second fsync of the same file succeeds without writing what the
    // first one lost.
    if (s.commitStagedSnapshot(&staged)) |_| return error.TestUnexpectedResult else |_| {}
    try testing.expectEqual(@as(u64, 0), store.fs.snapshot_index);
}

test "SONNY-8470: advancePersist() retried after a commit failed past its commit point finishes it" {
    for ([_]FileStorage.CrashPoint{ .after_meta_rename, .after_data_rename }) |point| {
        var store: Store = undefined;
        try store.init();
        defer store.deinit();
        try store.fs.appendEntriesImpl(&.{ entry(1, 1), entry(2, 1), entry(3, 1) });
        var n = try follower(alloc, &store, true);
        defer n.deinit();
        try n.step(1, install(2, 2, "state"));
        _ = try n.ready();
        store.fs.crash_at = point;
        try testing.expectError(error.SimulatedCrash, n.advancePersist());
        store.fs.crash_at = .none;
        try n.advancePersist();
        try n.advanceApply();
        const got = (try store.fs.loadSnapshotImpl()).?;
        defer stg.freeSnapshot(alloc, got);
        try testing.expectEqualStrings("state", got.data);
        // Entry 3 followed a conflicting entry 2.
        try testing.expectEqual(@as(u64, 2), try store.fs.lastIndexImpl());
        try n.step(1, ae(2, 2, 2, &.{entry(3, 2)}, 3));
        try drain(&n);
        try store.reopen();
        try testing.expectEqual(@as(u64, 2), try store.fs.termImpl(3));
    }
}

test "SONNY-8470: init drops a log that conflicts with a snapshot whose commit was interrupted" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try store.fs.appendEntriesImpl(&.{ entry(1, 1), entry(2, 1), entry(3, 1) });
    store.fs.crash_at = .after_meta_rename;
    try testing.expectError(error.SimulatedCrash, store.fs.saveSnapshotImpl(.{ .metadata = .{ .index = 2, .term = 2, .config = cfg3 }, .data = "state" }));
    try store.reopen();
    try testing.expectEqual(@as(u64, 2), try store.fs.lastIndexImpl());
}

test "SONNY-8470: an install that ran out of memory is installed when it is sent again" {
    for ([_]bool{ false, true }) |staged| {
        var fail_index: usize = 0;
        while (true) : (fail_index += 1) {
            var store: Store = undefined;
            try store.init();
            defer store.deinit();
            var fa = testing.FailingAllocator.init(alloc, .{});
            var n = try follower(fa.allocator(), &store, staged);
            defer n.deinit();
            fa.fail_index = fa.alloc_index + fail_index;
            const failed = if (n.step(1, install(5, 1, "state"))) |_| false else |_| true;
            const done = !fa.has_induced_failure;
            fa.fail_index = std.math.maxInt(usize);
            // A refusal is answered; an error is returned. Either way the
            // leader sends the snapshot again.
            if (failed) try n.step(1, install(5, 1, "state"));
            const rd = try n.ready();
            for (rd.messages) |m| {
                if (m.msg.install_snapshot_response.success) try testing.expect(rd.snapshot != null);
            }
            try n.advance();
            if (done) break;
        }
    }
}

test "SONNY-8470: a snapshot that could not be saved is asked for again" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    var n = try RaftNode.init(alloc, .{ .id = 2, .peers = &.{ 1, 3 }, .snapshot_threshold = 2 }, store.fs.storage());
    defer n.deinit();
    try n.step(1, ae(1, 0, 0, &.{ entry(1, 1), entry(2, 1) }, 2));
    try drain(&n);
    try store.tmp.dir.createDirPath(io(), "raft/snapshot.meta/x");
    if (n.reportSnapshot("state")) |_| return error.TestUnexpectedResult else |_| {}
    const rd = try n.ready();
    try testing.expect(rd.should_snapshot);
    try n.advance();
}

fn refuseCompact(_: *anyopaque, _: u64) anyerror!void {
    return error.InputOutput;
}

test "SONNY-8470: a saved snapshot is still known when the log cannot be compacted after it" {
    var ms = stg.InMemoryStorage.init(alloc);
    defer ms.deinit();
    var vtable = ms.storage().vtable.*;
    var n = try RaftNode.init(alloc, .{ .id = 2, .peers = &.{ 1, 3 } }, .{ .ptr = ms.storage().ptr, .vtable = &vtable });
    defer n.deinit();
    try n.step(1, ae(1, 0, 0, &.{ entry(1, 1), entry(2, 1) }, 2));
    try drain(&n);
    vtable.compact = refuseCompact;
    try testing.expectError(error.InputOutput, n.reportSnapshot("state"));
    try testing.expectEqual(@as(u64, 2), ms.snapshot_data.?.metadata.index);
    try testing.expectEqual(@as(u64, 2), n.snapshot_state.snapshot_index);
}

test "SONNY-8470: InMemoryStorage keeps its snapshot when saving a new one runs out of memory" {
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var fa = testing.FailingAllocator.init(alloc, .{});
        var ms = stg.InMemoryStorage.init(fa.allocator());
        defer ms.deinit();
        try ms.saveSnapshotImpl(.{ .metadata = .{ .index = 1, .term = 1, .config = cfg3 }, .data = "old" });
        fa.fail_index = fa.alloc_index + fail_index;
        const joint = rpc.ClusterConfig{ .voters = &.{1}, .voters_outgoing = &.{2}, .is_joint = true };
        if (ms.saveSnapshotImpl(.{ .metadata = .{ .index = 2, .term = 1, .config = joint }, .data = "new" })) |_| break else |_| {}
        try testing.expectEqualStrings("old", ms.snapshot_data.?.data);
    }
}

// --- The entry log ----------------------------------------------------------

test "SONNY-8470: appending entries frees only what it allocated" {
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var tmp = testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/raft", .{tmp.sub_path});
        defer alloc.free(path);
        var fa = testing.FailingAllocator.init(alloc, .{});
        var fs = try FileStorage.init(fa.allocator(), path);
        defer fs.deinit();
        fa.fail_index = fa.alloc_index + fail_index;
        if (fs.appendEntriesImpl(&.{ entry(1, 1), entry(2, 1), entry(3, 1) })) |_| break else |_| {}
        // The retry writes all of them.
        fa.fail_index = std.math.maxInt(usize);
        try fs.appendEntriesImpl(&.{ entry(1, 1), entry(2, 1), entry(3, 1) });
        try testing.expectEqual(@as(u64, 3), try fs.lastIndexImpl());
    }
}

test "SONNY-8470: entries appended after a failed write survive a restart" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try store.fs.appendEntriesImpl(&.{ entry(1, 1), entry(2, 1) });

    // A write that stops part way, as on a full disk.
    var ignore = std.posix.Sigaction{ .handler = .{ .handler = std.posix.SIG.IGN }, .mask = std.posix.sigemptyset(), .flags = 0 };
    var old: std.posix.Sigaction = undefined;
    std.posix.sigaction(.XFSZ, &ignore, &old);
    defer std.posix.sigaction(.XFSZ, &old, null);
    const limit = try std.posix.getrlimit(.FSIZE);
    try std.posix.setrlimit(.FSIZE, .{ .cur = store.fs.wal_log.?.file_end + 20, .max = limit.max });
    const got = store.fs.appendEntriesImpl(&.{entry(3, 1)});
    try std.posix.setrlimit(.FSIZE, limit);
    if (got) |_| return error.TestUnexpectedResult else |_| {}

    try store.fs.appendEntriesImpl(&.{entry(3, 1)});
    try store.reopen();
    try testing.expectEqual(@as(u64, 3), try store.fs.lastIndexImpl());
}

test "SONNY-8470: a batch written but not synced is written again by the retry" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try store.fs.appendEntriesImpl(&.{ entry(1, 1), entry(2, 1) });
    // What a failed fdatasync leaves: the records in the file, the error
    // returned, the index without them.
    _ = try store.fs.wal_log.?.appendBatchWithLsns(&.{3}, &.{"\x01\x00\x00\x00\x00\x00\x00\x00\x01lost"});
    try store.fs.appendEntriesImpl(&.{entry(3, 2)});
    try store.reopen();
    try testing.expectEqual(@as(u64, 2), try store.fs.termImpl(3));
    const got = try store.fs.entriesImpl(1, 4);
    defer rpc.freeEntries(alloc, got);
    try testing.expectEqualStrings("payload", got[2].data);
}

/// What wal leaves when it cannot go on with its file: a closed handle that
/// refuses every call.
fn poisonWal(store: *Store) void {
    const w = &store.fs.wal_log.?;
    w.file.close(io());
    w.poisoned = true;
}

test "SONNY-8470: compaction with a log that must be opened again keeps the log usable" {
    // Replaced: wal compacted the file, then could not go on with it. Not
    // replaced: the handle was refusing calls before.
    for ([_]bool{ true, false }) |replaced| for ([_]bool{ true, false }) |save| {
        var store: Store = undefined;
        try store.init();
        defer store.deinit();
        try store.fs.appendEntriesImpl(&.{ entry(1, 1), entry(2, 1), entry(3, 1), entry(4, 1), entry(5, 1) });
        if (replaced) try store.fs.wal_log.?.compact(3);
        poisonWal(&store);
        if (save) {
            try store.fs.saveSnapshotImpl(.{ .metadata = .{ .index = 3, .term = 1, .config = cfg3 }, .data = "state" });
        } else {
            try store.fs.compactImpl(3);
        }
        try testing.expectEqual(@as(u64, 3), store.fs.snapshot_index);
        try testing.expectError(stg.StorageError.Compacted, store.fs.entriesImpl(3, 6));
        // Opening it again makes the replaced file's name durable before
        // anything is appended to it.
        const before = store.fs.dir_syncs;
        try store.fs.appendEntriesImpl(&.{entry(6, 1)});
        try testing.expect(store.fs.dir_syncs > before);
        try store.reopen();
        const got = try store.fs.entriesImpl(4, 7);
        defer rpc.freeEntries(alloc, got);
        try testing.expectEqual(@as(usize, 3), got.len);
    };
}

test "SONNY-8470: a new entries.wal is made durable in its directory" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    const before = store.fs.dir_syncs;
    try store.fs.appendEntriesImpl(&.{entry(1, 1)});
    try testing.expect(store.fs.dir_syncs > before);
}

test "SONNY-8470: a range with a missing entry is an error" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try store.fs.appendEntriesImpl(&.{ entry(1, 1), entry(2, 1), entry(3, 1), entry(4, 1) });
    _ = store.fs.index.orderedRemove(2);
    try testing.expectError(stg.StorageError.Unavailable, store.fs.entriesImpl(1, 5));
}

fn repairWal(s: *Store) anyerror!void {
    try s.delete("entries.wal");
}

test "SONNY-8470: a valid record too short for an entry fails init" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try store.fs.appendEntriesImpl(&.{entry(1, 1)});
    _ = try store.fs.wal_log.?.appendWithLsn(2, "abc");
    try store.expectRefused(&repairWal);
}

// --- Messages from peers ----------------------------------------------------

test "SONNY-8470: an acknowledgement past the leader's log does not move the peer" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    var n = try RaftNode.init(alloc, .{ .id = 2, .peers = &.{ 1, 3 }, .pre_vote = false, .rng_seed = 1 }, store.fs.storage());
    defer n.deinit();
    while (n.role != .candidate) try n.tick(null);
    try drain(&n);
    try n.step(1, .{ .request_vote_response = .{ .term = n.current_term, .vote_granted = true, .pre_vote = false } });
    try testing.expectEqual(state.Role.leader, n.role);
    try drain(&n);
    const next = n.replication_state.?.peers.get(3).?.next_index;
    try n.step(3, .{ .append_entries_response = .{ .term = n.current_term, .success = true, .match_index = std.math.maxInt(u64), .conflict_index = 0, .conflict_term = 0 } });
    try testing.expectEqual(next, n.replication_state.?.peers.get(3).?.next_index);
    try testing.expectEqual(@as(u64, 0), n.log.committed);
}

/// Whether `n` can still become leader by election.
fn canLead(n: *RaftNode) !bool {
    for (0..200) |_| {
        if (n.role == .leader) return true;
        n.tick(null) catch return false;
        if (n.role == .candidate) n.step(1, .{ .request_vote_response = .{ .term = n.current_term, .vote_granted = true, .pre_vote = false } }) catch return false;
        try drain(n);
    }
    return n.role == .leader;
}

test "SONNY-8470: no message leaves a node without a higher term or index to use" {
    const max = std.math.maxInt(u64);
    const Start = enum { follower, candidate, leader };
    for ([_]Start{ .follower, .candidate, .leader }) |start| for ([_]u64{ max, max - 1, max - 1000, max / 2 + (1 << 40) }) |x| {
        const msgs = [_]rpc.Message{
            vote(x, 1, 0, 0),
            .{ .request_vote_response = .{ .term = x, .vote_granted = false, .pre_vote = false } },
            ae(x, 0, 0, &.{}, 0),
            // A term the leader does not have itself.
            ae(5, 0, 0, &.{entry(1, x)}, 0),
            .{ .append_entries_response = .{ .term = x, .success = false, .match_index = 0, .conflict_index = 0, .conflict_term = 0 } },
            install(5, x, "x"),
            install(x, 5, "x"),
            .{ .install_snapshot_response = .{ .term = x, .success = false } },
        };
        for (msgs) |m| {
            var ms = stg.InMemoryStorage.init(alloc);
            defer ms.deinit();
            var n = try RaftNode.init(alloc, .{ .id = 2, .peers = &.{ 1, 3 }, .pre_vote = false, .rng_seed = 1 }, ms.storage());
            defer n.deinit();
            switch (start) {
                .follower => {},
                .candidate => while (n.role != .candidate) try n.tick(null),
                .leader => try testing.expect(try canLead(&n)),
            }
            n.step(1, m) catch {};
            try drain(&n);
            try testing.expect(n.current_term < 100);
            try testing.expect(n.log.lastTerm() < 100);
            try testing.expect(n.log.lastIndex() < 100);
            try testing.expect(try canLead(&n));
        }
    };
}

test "SONNY-8470: a node follows a cluster to any term reached by elections" {
    const half = std.math.maxInt(u64) / 2;
    var ms = stg.InMemoryStorage.init(alloc);
    defer ms.deinit();
    var n = try memFollower(&ms);
    defer n.deinit();
    // A node at term 0 joins; later terms go past the middle.
    for ([_]u64{ 1 << 40, half, half + 1000, half + 1001 }) |term| {
        try n.step(1, ae(term, 0, 0, &.{}, 0));
        try drain(&n);
        try testing.expectEqual(term, n.current_term);
    }
}

fn memFollower(ms: *stg.InMemoryStorage) !RaftNode {
    return RaftNode.init(alloc, .{ .id = 2, .peers = &.{ 1, 3 } }, ms.storage());
}

test "SONNY-8470: messages with extreme terms and indexes do not crash a node" {
    const max = std.math.maxInt(u64);
    const edge = [_]u64{ 0, 1, 2, max - 1, max };
    for ([_]bool{ false, true }) |staged| for (edge) |term| for (edge) |a| for (edge) |b| {
        var ms = stg.InMemoryStorage.init(alloc);
        defer ms.deinit();
        var n = try RaftNode.init(alloc, .{ .id = 2, .peers = &.{ 1, 3 }, .stage_received_snapshots = staged, .rng_seed = 1 }, ms.storage());
        defer n.deinit();
        const e = [_]rpc.Entry{entry(a +| 1, b)};
        const msgs = [_]rpc.Message{
            vote(term, 1, a, b),
            ae(term, a, b, &.{}, max),
            ae(term, a, b, &e, max),
            install(a, term, "x"),
            .{ .append_entries_response = .{ .term = term, .success = false, .match_index = a, .conflict_index = b, .conflict_term = a } },
            .{ .append_entries_response = .{ .term = term, .success = true, .match_index = a, .conflict_index = b, .conflict_term = b } },
            .{ .install_snapshot_response = .{ .term = term, .success = true, .last_index = a, .next_offset = b } },
            .{ .install_snapshot_response = .{ .term = term, .success = false, .last_index = a, .next_offset = b } },
        };
        for (msgs) |m| {
            n.step(1, m) catch {};
            _ = try n.ready();
            try n.advance();
            for (0..25) |_| n.tick(null) catch {};
            n.step(1, .{ .request_vote_response = .{ .term = n.current_term, .vote_granted = true, .pre_vote = true } }) catch {};
            n.step(1, .{ .request_vote_response = .{ .term = n.current_term, .vote_granted = true, .pre_vote = false } }) catch {};
            n.step(1, m) catch {};
            _ = try n.ready();
            try n.advance();
        }
    };
}

test "SONNY-8470: cluster configs round-trip, and damaged ones never crash" {
    var prng = std.Random.DefaultPrng.init(8470);
    const r = prng.random();
    for (0..500) |_| {
        var ids: [40]u64 = undefined;
        for (&ids) |*id| id.* = switch (r.uintLessThan(u8, 4)) {
            0 => std.math.maxInt(u64),
            1 => 0,
            else => r.int(u64),
        };
        const nv = r.uintLessThan(usize, 20);
        const no = r.uintLessThan(usize, 20);
        const joint = r.boolean();
        const cfg = rpc.ClusterConfig{ .voters = ids[0..nv], .voters_outgoing = if (joint) ids[20..][0..no] else &.{}, .is_joint = joint };
        const bytes = try mem.MembershipState.serializeConfig(alloc, cfg);
        defer alloc.free(bytes);
        const got = try mem.MembershipState.deserializeConfig(alloc, bytes);
        defer alloc.free(got.voters_buf);
        defer alloc.free(got.voters_outgoing_buf);
        try testing.expectEqualSlices(u64, cfg.voters, got.config.voters);
        try testing.expectEqualSlices(u64, cfg.voters_outgoing, got.config.voters_outgoing);
        try testing.expectEqual(joint, got.config.is_joint);

        bytes[r.uintLessThan(usize, bytes.len)] = r.int(u8);
        if (mem.MembershipState.deserializeConfig(alloc, bytes[0..r.uintLessThan(usize, bytes.len + 1)])) |d| {
            alloc.free(d.voters_buf);
            alloc.free(d.voters_outgoing_buf);
        } else |_| {}
    }
}

fn holdWorker(_: *anyopaque, _: *tp.TaskContext) void {
    std.Io.sleep(io(), .fromMilliseconds(300), .awake) catch {};
}

test "SONNY-8470: a heartbeat round with a full pool still sends every peer its entries" {
    var ms = stg.InMemoryStorage.init(alloc);
    defer ms.deinit();
    const peers = [_]u64{ 1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13 };
    var ipt = trans.InProcessTransport.init(alloc);
    defer ipt.deinit();
    for (peers) |p| try ipt.register(p);
    var n = try RaftNode.init(alloc, .{ .id = 2, .peers = &peers, .pre_vote = false, .rng_seed = 1 }, ms.storage());
    defer n.deinit();
    n.setTransport(ipt.transport());
    while (n.role != .candidate) try n.tick(null);
    for (peers) |p| {
        if (n.role == .candidate) try n.step(p, .{ .request_vote_response = .{ .term = n.current_term, .vote_granted = true, .pre_vote = false } });
    }
    try testing.expectEqual(state.Role.leader, n.role);
    try drain(&n);

    var pool = try tp.ThreadPool.init(alloc, .{ .max_threads = 1, .queue_capacity = 2 });
    defer pool.deinit();
    var ctx: u8 = 0;
    _ = try pool.submit(holdWorker, &ctx, .{});
    try n.tick(&pool);
    try testing.expect(n.perf_stats.heartbeat_partial_submits > 0);
    for (peers) |p| {
        const msgs = try ipt.drain(p, alloc);
        defer alloc.free(msgs);
        defer for (msgs) |m| trans.InProcessTransport.freeMessage(alloc, m);
        try testing.expectEqual(@as(usize, 1), msgs.len);
        try testing.expectEqual(@as(usize, 1), msgs[0].append_entries.entries.len);
    }
}

// --- A snapshot and the log after it ----------------------------------------

/// Entries first..last of `term`.
fn run(buf: []rpc.Entry, first: u64, last: u64, term: u64) []const rpc.Entry {
    const n: usize = @intCast(last - first + 1);
    for (buf[0..n], 0..) |*e, i| e.* = entry(first + i, term);
    return buf[0..n];
}

/// The highest index this Ready acknowledges to an appending leader.
fn ackedThrough(messages: anytype) u64 {
    var high: u64 = 0;
    for (messages) |out| switch (out.msg) {
        .append_entries_response => |r| if (r.success) {
            high = @max(high, r.match_index);
        },
        else => {},
    };
    return high;
}

fn stagedFiles(store: *Store) !usize {
    var dir = try store.tmp.dir.openDir(io(), "raft", .{ .iterate = true });
    defer dir.close(io());
    var it = dir.iterate();
    var n: usize = 0;
    while (try it.next(io())) |e| {
        if (std.mem.startsWith(u8, e.name, "snapshot.stage.")) n += 1;
    }
    return n;
}

fn expectVote(n: *RaftNode, msg: rpc.Message, granted: bool) !void {
    try n.step(msg.request_vote.candidate_id, msg);
    const rd = try n.ready();
    var seen = false;
    for (rd.messages) |out| switch (out.msg) {
        .request_vote_response => |r| {
            seen = true;
            try testing.expectEqual(granted, r.vote_granted);
        },
        else => {},
    };
    try testing.expect(seen);
    try n.advance();
}

test "SONNY-8470: a snapshot the log already reaches keeps the entries after it" {
    var buf: [16]rpc.Entry = undefined;
    for ([_]bool{ false, true }) |staged| for ([_]bool{ false, true }) |one_ready| for ([_]u64{ 4, 10 }) |commit| {
        var store: Store = undefined;
        try store.init();
        defer store.deinit();
        try store.fs.appendEntriesImpl(run(&buf, 1, 4, 1));
        {
            var n = try follower(alloc, &store, staged);
            defer n.deinit();
            try n.step(1, ae(1, 4, 1, run(&buf, 5, 15, 1), commit));
            if (!one_ready) try drain(&n);
            try n.step(1, install(10, 1, "state at 10"));

            const rd = try n.ready();
            try testing.expect(rd.snapshot == null);
            var installed: ?u64 = null;
            for (rd.messages) |out| if (out.msg == .install_snapshot_response) {
                try testing.expect(out.msg.install_snapshot_response.success);
                installed = out.msg.install_snapshot_response.last_index;
            };
            try testing.expectEqual(@as(?u64, 10), installed);
            const acked = ackedThrough(rd.messages);
            try testing.expectEqual(@as(u64, if (one_ready) 15 else 0), acked);
            try n.advance();

            try testing.expectEqual(@as(u64, 15), n.log.lastIndex());
            try testing.expectEqual(@as(u64, 10), n.log.committed);
            try testing.expectEqual(@as(u64, 10), n.log.applied);
            try testing.expectEqual(@as(u64, 15), try store.fs.lastIndexImpl());
            try testing.expectEqual(@as(usize, 0), try stagedFiles(&store));
            leaderSilent(&n);
            try expectVote(&n, vote(2, 3, 10, 1), false);
        }
        // The same after a restart.
        try store.reopen();
        var n = try follower(alloc, &store, staged);
        defer n.deinit();
        try testing.expectEqual(@as(u64, 15), n.log.lastIndex());
        try expectVote(&n, vote(3, 3, 10, 1), false);
        try expectVote(&n, vote(4, 3, 15, 1), true);
    };
}

test "SONNY-8470: a snapshot the log reaches while its chunks arrive leaves no staged file" {
    var buf: [16]rpc.Entry = undefined;
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    var n = try follower(alloc, &store, true);
    defer n.deinit();
    var first = install(10, 1, "state at 10");
    first.install_snapshot.data = "state";
    first.install_snapshot.done = false;
    try n.step(1, first);
    try testing.expectEqual(@as(usize, 1), try stagedFiles(&store));
    try n.step(1, ae(1, 0, 0, run(&buf, 1, 15, 1), 4));
    try drain(&n);
    var last = install(10, 1, "state at 10");
    last.install_snapshot.data = " at 10";
    last.install_snapshot.offset = 5;
    try n.step(1, last);
    try drain(&n);
    try testing.expectEqual(@as(u64, 15), n.log.lastIndex());
    try testing.expectEqual(@as(u64, 10), n.log.committed);
    try testing.expectEqual(@as(usize, 0), try stagedFiles(&store));
}

test "SONNY-8470: a snapshot that replaces the log takes the queued acknowledgements past it along" {
    var buf: [16]rpc.Entry = undefined;
    for ([_]bool{ false, true }) |staged| {
        var store: Store = undefined;
        try store.init();
        defer store.deinit();
        var n = try follower(alloc, &store, staged);
        defer n.deinit();
        try n.step(1, ae(1, 0, 0, run(&buf, 1, 15, 1), 4));
        // Term 2's leader holds another entry 10.
        try n.step(1, install(10, 2, "state at 10"));
        const rd = try n.ready();
        try testing.expect(ackedThrough(rd.messages) <= 10);
        try n.advance();
        try testing.expectEqual(@as(u64, 10), n.log.lastIndex());
        try testing.expectEqual(@as(u64, 10), try store.fs.lastIndexImpl());
    }
}

test "SONNY-8470: entries a snapshot replaces before they are written are not acknowledged" {
    var buf: [16]rpc.Entry = undefined;
    for ([_]bool{ false, true }) |staged| {
        var store: Store = undefined;
        try store.init();
        defer store.deinit();
        var n = try follower(alloc, &store, staged);
        defer n.deinit();
        try n.step(1, ae(1, 0, 0, run(&buf, 1, 5, 1), 0));
        const rd = try n.ready();
        try n.step(1, install(20, 1, "state at 20"));
        try n.advancePersist();
        // What may be sent now must be on disk now.
        try testing.expect(ackedThrough(rd.messages) <= try store.fs.lastIndexImpl());
        try n.advanceApply();
        try drain(&n);
        try testing.expectEqual(@as(u64, 20), try store.fs.lastIndexImpl());
    }
}

// --- What storage and log know of each other --------------------------------

test "SONNY-8470: a config entry delivered before a newer snapshot does not undo its config" {
    for ([_]bool{ false, true }) |staged| {
        var store: Store = undefined;
        try store.init();
        defer store.deinit();
        var n = try follower(alloc, &store, staged);
        defer n.deinit();
        const data = try mem.MembershipState.serializeConfig(alloc, .{ .voters = &.{ 1, 2, 3, 4, 5 }, .voters_outgoing = &.{}, .is_joint = false });
        defer alloc.free(data);
        const config: rpc.Entry = .{ .index = 2, .term = 1, .kind = .config, .data = data };
        try n.step(1, ae(1, 0, 0, &.{ entry(1, 1), config }, 2));
        _ = try n.ready();
        // The config at 20 is cfg3.
        try n.step(1, install(20, 1, "state at 20"));
        try n.advance();
        try testing.expectEqualSlices(u64, cfg3.voters, n.membership_state.voters.items);
        try drain(&n);
        try testing.expectEqualSlices(u64, cfg3.voters, n.membership_state.voters.items);
    }
}

test "SONNY-8470: rewriting entries keeps the ones already stored at every step" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try store.fs.appendEntriesImpl(&.{ entry(1, 1), entry(2, 1), entry(3, 1), entry(4, 1), entry(5, 1) });
    store.fs.crash_at = .after_truncate;
    // Written again unchanged: nothing goes.
    try store.fs.appendEntriesImpl(&.{ entry(3, 1), entry(4, 1), entry(5, 1) });
    // Only the last one differs.
    try testing.expectError(error.SimulatedCrash, store.fs.appendEntriesImpl(&.{ entry(3, 1), entry(4, 1), entry(5, 2) }));
    store.fs.crash_at = .none;
    try store.reopen();
    try testing.expectEqual(@as(u64, 4), try store.fs.lastIndexImpl());
    try store.fs.appendEntriesImpl(&.{ entry(4, 1), entry(5, 2), entry(6, 2) });
    // The log ends where the entries written last do.
    try store.fs.appendEntriesImpl(&.{ entry(4, 1), entry(5, 2) });
    try store.reopen();
    try testing.expectEqual(@as(u64, 5), try store.fs.lastIndexImpl());
    try testing.expectEqual(@as(u64, 2), try store.fs.termImpl(5));
    const got = try store.fs.entriesImpl(1, 6);
    defer rpc.freeEntries(alloc, got);
    for (got) |e| try testing.expectEqualStrings("payload", e.data);
}

test "SONNY-8470: a log found on open is synced before it is used" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try store.fs.appendEntriesImpl(&.{ entry(1, 1), entry(2, 1) });
    try store.reopen();
    try testing.expect(store.fs.log_syncs > 0);
    try testing.expectEqual(@as(u64, 2), try store.fs.lastIndexImpl());
}

test "SONNY-8470: open makes the names of what it found and created durable" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    // A vote, no log: the last run may have stopped before the directory sync.
    try store.fs.saveHardStateImpl(.{ .current_term = 3, .voted_for = 1 });
    try store.reopen();
    try testing.expect(store.fs.dir_syncs > 0);

    // The data directory and the one above it are new: they and the one that
    // was there.
    const path = try std.fmt.allocPrint(alloc, "{s}/new/deeper", .{store.path});
    defer alloc.free(path);
    var fs = try FileStorage.init(alloc, path);
    defer fs.deinit();
    try testing.expect(fs.dir_syncs >= 3);
}

test "SONNY-8470: the log follows a snapshot saved by a call that reported an error" {
    for ([_]FileStorage.CrashPoint{ .after_meta_rename, .after_data_rename }) |point| for ([_]bool{ false, true }) |staged| {
        var store: Store = undefined;
        try store.init();
        defer store.deinit();
        var n = try follower(alloc, &store, staged);
        defer n.deinit();
        try n.step(1, ae(1, 0, 0, &.{ entry(1, 1), entry(2, 1), entry(3, 1) }, 2));
        try drain(&n);

        store.fs.crash_at = point;
        const saved: anyerror!void = if (!staged) n.reportSnapshot("state") else blk: {
            const s = store.fs.storage();
            var st = try s.stageSnapshot(alloc, .{ .metadata = .{ .index = 2, .term = 1, .config = cfg3 }, .data = "state" });
            defer s.releaseStagedSnapshot(&st);
            break :blk n.commitSnapshot(&st);
        };
        store.fs.crash_at = .none;
        // Success only if everything is known already.
        if (saved) |_| try testing.expectEqual(@as(u64, 2), n.log.snapshot_index) else |_| {}
        // Entries it covers, sent again before the next cycle.
        try n.step(1, ae(1, 0, 0, &.{ entry(1, 1), entry(2, 1), entry(3, 1) }, 2));
        try drain(&n);
        try testing.expectEqual(@as(u64, 2), store.fs.snapshot_index);
        try testing.expectEqual(@as(u64, 2), n.log.snapshot_index);
        try testing.expectEqual(@as(u64, 1), n.log.snapshot_term);
        try testing.expectEqual(@as(u64, 2), n.snapshot_state.snapshot_index);
        try n.step(1, ae(1, 3, 1, &.{entry(4, 1)}, 4));
        try drain(&n);
        try testing.expectEqual(@as(u64, 4), n.log.applied);
    };
}

fn unreadableTerm(_: *anyopaque, _: u64) anyerror!u64 {
    return error.InputOutput;
}

test "SONNY-8470: a log whose terms cannot be read neither grants votes nor drops entries" {
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    try store.fs.appendEntriesImpl(&.{ entry(1, 5), entry(2, 5), entry(3, 5) });
    try store.fs.saveHardStateImpl(.{ .current_term = 5, .voted_for = null });
    var vtable = store.fs.storage().vtable.*;
    var n = try RaftNode.init(alloc, .{ .id = 2, .peers = &.{ 1, 3 } }, .{ .ptr = store.fs.storage().ptr, .vtable = &vtable });
    defer n.deinit();
    vtable.term = unreadableTerm;
    try testing.expectError(error.InputOutput, n.step(3, vote(6, 3, 1, 1)));
    try testing.expectEqual(@as(?u64, null), n.voted_for);
    try testing.expect(!n.log.isUpToDate(1, 1));
    // From the start of the log, whose term needs no read.
    try testing.expectError(error.InputOutput, n.step(1, ae(6, 0, 0, &.{ entry(1, 5), entry(2, 5) }, 0)));
    vtable.term = store.fs.storage().vtable.term;
    try drain(&n);
    try testing.expectEqual(@as(u64, 3), n.log.lastIndex());
    try testing.expectEqual(@as(u64, 3), try store.fs.lastIndexImpl());
}

// --- Catching up, and the size of a config ----------------------------------

test "SONNY-8470: a follower that compacted past what the leader knows of it says what it holds" {
    var buf: [16]rpc.Entry = undefined;
    var store: Store = undefined;
    try store.init();
    defer store.deinit();
    var n = try follower(alloc, &store, true);
    defer n.deinit();
    try n.step(1, ae(1, 0, 0, run(&buf, 1, 12, 1), 10));
    try drain(&n);
    try n.reportSnapshot("state at 10");

    // The acknowledgement was lost: the leader goes on from entry 5.
    try n.step(1, ae(1, 4, 1, run(&buf, 5, 9, 1), 10));
    const rd = try n.ready();
    try testing.expectEqual(@as(usize, 1), rd.messages.len);
    const r = rd.messages[0].msg.append_entries_response;
    try testing.expect(r.success);
    try testing.expectEqual(@as(u64, 10), r.match_index);
    try n.advance();
    try testing.expectEqual(@as(u64, 12), n.log.lastIndex());
}

test "SONNY-8470: a config change with more voters than a peer accepts is refused" {
    var ms = stg.InMemoryStorage.init(alloc);
    defer ms.deinit();
    var n = try RaftNode.init(alloc, .{ .id = 1, .peers = &.{}, .pre_vote = false, .rng_seed = 1 }, ms.storage());
    defer n.deinit();
    while (n.role == .follower) try n.tick(null);
    if (n.role == .candidate) try n.step(1, .{ .request_vote_response = .{ .term = n.current_term, .vote_granted = true, .pre_vote = false } });
    try testing.expectEqual(state.Role.leader, n.role);
    var ids: [mem.MAX_VOTERS_PER_SET + 1]u64 = undefined;
    for (&ids, 1..) |*id, i| id.* = i;
    const last = n.log.lastIndex();
    try testing.expectError(error.InvalidData, n.proposeConfigChange(&ids));
    try testing.expectError(error.InvalidData, n.proposeConfigChange(&.{}));
    try testing.expectEqual(last, n.log.lastIndex());
    try testing.expect(!n.membership_state.is_joint);
    try n.proposeConfigChange(ids[0..mem.MAX_VOTERS_PER_SET]);
}

test "SONNY-8470: a pre-vote from a node with a lower term counts" {
    var stores: [2]stg.InMemoryStorage = .{ stg.InMemoryStorage.init(alloc), stg.InMemoryStorage.init(alloc) };
    defer for (&stores) |*ms| ms.deinit();
    try stores[0].storage().saveHardState(.{ .current_term = 9, .voted_for = null });
    try stores[1].storage().saveHardState(.{ .current_term = 2, .voted_for = null });
    var ahead = try RaftNode.init(alloc, .{ .id = 1, .peers = &.{ 2, 3 }, .rng_seed = 1 }, stores[0].storage());
    defer ahead.deinit();
    var behind = try RaftNode.init(alloc, .{ .id = 2, .peers = &.{ 1, 3 }, .rng_seed = 2 }, stores[1].storage());
    defer behind.deinit();
    while (ahead.role == .follower) try ahead.tick(null);
    try testing.expect(ahead.is_pre_vote_election);
    const asks = try ahead.ready();
    try testing.expectEqual(@as(u64, 2), asks.messages[0].to);
    try behind.step(1, asks.messages[0].msg);
    const rd = try behind.ready();
    try ahead.step(2, rd.messages[0].msg);
    try ahead.advance();
    // On to the real election.
    try testing.expect(!ahead.is_pre_vote_election);
    try testing.expectEqual(@as(u64, 10), ahead.current_term);
    // It promised nothing.
    try testing.expectEqual(@as(u64, 2), behind.current_term);
    try testing.expectEqual(@as(?u64, null), behind.voted_for);
    try behind.advance();
}
