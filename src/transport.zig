// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-2025 CodePros

const std = @import("std");
const rpc = @import("rpc.zig");

/// Transport interface for sending Raft messages between nodes.
///
/// **Security requirement:** Transport implementations MUST authenticate peers
/// to prevent impersonation attacks. Recommended approaches:
/// - mTLS with per-node certificates
/// - HMAC-signed message envelopes with a shared cluster secret
/// - IPSec or WireGuard tunnels between nodes
///
/// The `from` parameter passed to `RaftNode.step()` is validated against the
/// message's internal sender ID, but this only detects misrouting — it cannot
/// prevent a malicious node from crafting messages with arbitrary sender fields.
/// Peer authentication at the transport layer is the only defense. A transport
/// that ties the node ID to credentials of that very node says so with
/// `RaftNode.stepFrom` and `Sender.verified`; a token shared by the cluster
/// is not enough for that.
pub const Transport = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        send: *const fn (*anyopaque, to: u64, msg: rpc.Message) void,
    };

    /// Send a message to a peer. Silently drops on failure (Raft retries via heartbeat).
    pub fn send(self: Transport, to: u64, msg: rpc.Message) void {
        self.vtable.send(self.ptr, to, msg);
    }
};

pub const InProcessTransport = struct {
    /// Maps node_id -> inbox (ArrayList of Messages)
    inboxes: std.AutoHashMap(u64, std.ArrayList(rpc.Message)),
    allocator: std.mem.Allocator,

    const vtable = Transport.VTable{
        .send = &sendImpl,
    };

    pub fn init(allocator: std.mem.Allocator) InProcessTransport {
        return .{
            .inboxes = std.AutoHashMap(u64, std.ArrayList(rpc.Message)).init(allocator),
            .allocator = allocator,
        };
    }

    pub fn deinit(self: *InProcessTransport) void {
        var it = self.inboxes.valueIterator();
        while (it.next()) |inbox| {
            for (inbox.items) |msg| freeMessage(self.allocator, msg);
            inbox.deinit(self.allocator);
        }
        self.inboxes.deinit();
    }

    /// Register a node so it can receive messages.
    pub fn register(self: *InProcessTransport, id: u64) !void {
        try self.inboxes.put(id, .empty);
    }

    /// Get a Transport handle. The returned Transport's send() delivers messages
    /// to the target node's inbox. Multiple calls share the same underlying state.
    pub fn transport(self: *InProcessTransport) Transport {
        return .{
            .ptr = @ptrCast(self),
            .vtable = &vtable,
        };
    }

    /// Drain all pending messages for a node. Returns owned slice, caller must
    /// free it, and each message's payload with `freeMessage`.
    pub fn drain(self: *InProcessTransport, id: u64, allocator: std.mem.Allocator) ![]rpc.Message {
        const inbox = self.inboxes.getPtr(id) orelse return try allocator.alloc(rpc.Message, 0);
        const items = inbox.items;
        const result = try allocator.alloc(rpc.Message, items.len);
        @memcpy(result, items);
        inbox.clearRetainingCapacity();
        return result;
    }

    /// Check how many messages are pending for a node.
    pub fn pendingCount(self: *InProcessTransport, id: u64) usize {
        const inbox = self.inboxes.getPtr(id) orelse return 0;
        return inbox.items.len;
    }

    fn sendImpl(ptr: *anyopaque, to: u64, msg: rpc.Message) void {
        const self: *InProcessTransport = @ptrCast(@alignCast(ptr));
        const inbox = self.inboxes.getPtr(to) orelse return;
        // Deep-copy AppendEntries entries, data included, and an
        // InstallSnapshot's chunk data and configuration: the sender frees
        // them once send returns (SEC-0140, SONNY-6592, SONNY-6636).
        var copied_msg = msg;
        switch (msg) {
            .append_entries => |ae| {
                if (ae.entries.len > 0) {
                    const dup = rpc.dupeEntries(self.allocator, ae.entries) catch return;
                    copied_msg = rpc.Message{ .append_entries = .{
                        .term = ae.term,
                        .leader_id = ae.leader_id,
                        .prev_log_index = ae.prev_log_index,
                        .prev_log_term = ae.prev_log_term,
                        .entries = dup,
                        .leader_commit = ae.leader_commit,
                    } };
                }
            },
            .install_snapshot => |is| {
                const data = self.allocator.dupe(u8, is.data) catch return;
                const voters = self.allocator.dupe(u64, is.config.voters) catch {
                    self.allocator.free(data);
                    return;
                };
                const outgoing = self.allocator.dupe(u64, is.config.voters_outgoing) catch {
                    self.allocator.free(data);
                    self.allocator.free(voters);
                    return;
                };
                var c = is;
                c.data = data;
                c.config.voters = voters;
                c.config.voters_outgoing = outgoing;
                copied_msg = .{ .install_snapshot = c };
            },
            else => {},
        }
        inbox.append(self.allocator, copied_msg) catch freeMessage(self.allocator, copied_msg);
    }

    /// Free the payload `sendImpl` copied into a queued message.
    pub fn freeMessage(allocator: std.mem.Allocator, msg: rpc.Message) void {
        switch (msg) {
            .append_entries => |ae| rpc.freeEntries(allocator, ae.entries),
            .install_snapshot => |is| {
                allocator.free(is.data);
                allocator.free(is.config.voters);
                allocator.free(is.config.voters_outgoing);
            },
            else => {},
        }
    }
};

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test "send and drain single message" {
    var ipt = InProcessTransport.init(std.testing.allocator);
    defer ipt.deinit();

    try ipt.register(1);
    const t = ipt.transport();

    const msg = rpc.Message{ .request_vote = .{
        .term = 1,
        .candidate_id = 2,
        .last_log_index = 0,
        .last_log_term = 0,
        .pre_vote = false,
    } };
    t.send(1, msg);

    const msgs = try ipt.drain(1, std.testing.allocator);
    defer std.testing.allocator.free(msgs);

    try std.testing.expectEqual(@as(usize, 1), msgs.len);
    try std.testing.expectEqual(@as(u64, 1), msgs[0].request_vote.term);
}

test "send to unregistered node is silently dropped" {
    var ipt = InProcessTransport.init(std.testing.allocator);
    defer ipt.deinit();

    const t = ipt.transport();
    const msg = rpc.Message{ .request_vote = .{
        .term = 1,
        .candidate_id = 2,
        .last_log_index = 0,
        .last_log_term = 0,
        .pre_vote = false,
    } };
    // Should not crash
    t.send(99, msg);
}

test "multiple messages accumulate in inbox" {
    var ipt = InProcessTransport.init(std.testing.allocator);
    defer ipt.deinit();

    try ipt.register(1);
    const t = ipt.transport();

    for (0..5) |i| {
        t.send(1, rpc.Message{ .append_entries_response = .{
            .term = @intCast(i),
            .success = true,
            .match_index = @intCast(i),
            .conflict_index = 0,
            .conflict_term = 0,
        } });
    }

    try std.testing.expectEqual(@as(usize, 5), ipt.pendingCount(1));

    const msgs = try ipt.drain(1, std.testing.allocator);
    defer std.testing.allocator.free(msgs);

    try std.testing.expectEqual(@as(usize, 5), msgs.len);
    for (0..5) |i| {
        try std.testing.expectEqual(@as(u64, @intCast(i)), msgs[i].append_entries_response.term);
    }
}

test "drain clears inbox — second drain returns empty" {
    var ipt = InProcessTransport.init(std.testing.allocator);
    defer ipt.deinit();

    try ipt.register(1);
    const t = ipt.transport();

    t.send(1, rpc.Message{ .request_vote_response = .{
        .term = 1,
        .vote_granted = true,
        .pre_vote = false,
    } });

    const first = try ipt.drain(1, std.testing.allocator);
    defer std.testing.allocator.free(first);
    try std.testing.expectEqual(@as(usize, 1), first.len);

    const second = try ipt.drain(1, std.testing.allocator);
    defer std.testing.allocator.free(second);
    try std.testing.expectEqual(@as(usize, 0), second.len);
}

test "pendingCount accuracy" {
    var ipt = InProcessTransport.init(std.testing.allocator);
    defer ipt.deinit();

    // Unregistered node returns 0
    try std.testing.expectEqual(@as(usize, 0), ipt.pendingCount(42));

    try ipt.register(1);
    try std.testing.expectEqual(@as(usize, 0), ipt.pendingCount(1));

    const t = ipt.transport();
    t.send(1, rpc.Message{ .request_vote = .{
        .term = 1,
        .candidate_id = 2,
        .last_log_index = 0,
        .last_log_term = 0,
        .pre_vote = false,
    } });
    try std.testing.expectEqual(@as(usize, 1), ipt.pendingCount(1));

    t.send(1, rpc.Message{ .request_vote = .{
        .term = 2,
        .candidate_id = 3,
        .last_log_index = 0,
        .last_log_term = 0,
        .pre_vote = false,
    } });
    try std.testing.expectEqual(@as(usize, 2), ipt.pendingCount(1));

    const msgs = try ipt.drain(1, std.testing.allocator);
    defer std.testing.allocator.free(msgs);
    try std.testing.expectEqual(@as(usize, 0), ipt.pendingCount(1));
}

test "InProcessTransport copies InstallSnapshot chunk data and configuration (SONNY-6636)" {
    const a = std.testing.allocator;
    var ipt = InProcessTransport.init(a);
    defer ipt.deinit();
    try ipt.register(2);

    // The leader frees a chunk and its configuration as soon as send returns.
    const data = try a.dupe(u8, "chunk-bytes");
    const voters = try a.dupe(u64, &.{ 1, 2, 3 });
    const outgoing = try a.dupe(u64, &.{1});
    ipt.transport().send(2, .{ .install_snapshot = .{
        .term = 1,
        .leader_id = 1,
        .last_included_index = 5,
        .last_included_term = 1,
        .offset = 0,
        .data = data,
        .done = true,
        .checksum = .{7} ** 32,
        .config = .{ .voters = voters, .voters_outgoing = outgoing, .is_joint = true },
    } });
    @memset(data, 0);
    @memset(voters, 0);
    @memset(outgoing, 0);
    a.free(data);
    a.free(voters);
    a.free(outgoing);

    const msgs = try ipt.drain(2, a);
    defer a.free(msgs);
    defer for (msgs) |m| InProcessTransport.freeMessage(a, m);
    try std.testing.expectEqual(@as(usize, 1), msgs.len);
    const is = msgs[0].install_snapshot;
    try std.testing.expectEqualStrings("chunk-bytes", is.data);
    try std.testing.expectEqualSlices(u64, &.{ 1, 2, 3 }, is.config.voters);
    try std.testing.expectEqualSlices(u64, &.{1}, is.config.voters_outgoing);
    try std.testing.expect(is.config.is_joint);
}
