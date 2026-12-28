"""F50-F52 (Research): Tests for framed relay protocol and in-flight channel checkpointing."""
import json
import socket
import threading
import unittest

from framed_relay import (
    KIND_ACK,
    KIND_CHECKPOINT,
    KIND_DATA,
    KIND_RESUME,
    BackpressureError,
    ChannelState,
    Frame,
    FramedChannelEndpoint,
    ProtocolError,
    read_frame,
)


def _tcp_pair():
    with socket.create_server(("127.0.0.1", 0)) as srv:
        a = socket.create_connection(srv.getsockname(), timeout=5)
        b, _ = srv.accept()
        a.settimeout(5)
        b.settimeout(5)
        return a, b


class TestFramedRelay(unittest.TestCase):
    def test_wire_roundtrip_and_corruption_rejection(self):
        a, b = _tcp_pair()
        try:
            frame = Frame(kind=KIND_DATA, epoch=1, seq=1, payload=b"msg-101")
            a.sendall(frame.encode())
            got = read_frame(b)
            self.assertEqual(got, frame)

            # Corrupt one payload byte -> CRC mismatch must fail closed.
            bad = bytearray(frame.encode())
            bad[-6] ^= 0xFF
            a.sendall(bytes(bad))
            with self.assertRaises(ProtocolError):
                read_frame(b)

            # Bad magic bytes must fail closed.
            bad_magic = b"XX" + frame.encode()[2:]
            a.sendall(bad_magic)
            with self.assertRaises(ProtocolError):
                read_frame(b)
        finally:
            a.close()
            b.close()

    def test_inflight_checkpoint_retransmission_and_duplicate_suppression(self):
        sender = FramedChannelEndpoint("app", max_inflight=4, epoch=1)
        receiver = FramedChannelEndpoint("db", max_inflight=4, epoch=1)

        f101 = sender.enqueue_data(b"msg-101")
        f102 = sender.enqueue_data(b"msg-102")
        f103 = sender.enqueue_data(b"msg-103")  # in flight at checkpoint
        f104 = sender.enqueue_data(b"msg-104")  # buffered at checkpoint

        # Deliver 101 and 102 across TCP socket #1 and return ACK.
        s1_a, s1_b = _tcp_pair()
        try:
            s1_a.sendall(f101.encode())
            p1, ack1 = receiver.receive_frame(read_frame(s1_b))
            self.assertEqual(p1, b"msg-101")
            s1_b.sendall(ack1.encode())
            sender.receive_frame(read_frame(s1_a))

            s1_a.sendall(f102.encode())
            p2, ack2 = receiver.receive_frame(read_frame(s1_b))
            self.assertEqual(p2, b"msg-102")
            # Simulate dropped ACK for 102 so sender still buffers 102, 103, 104!
        finally:
            s1_a.close()
            s1_b.close()

        # Capture explicit ChannelState at epoch 2.
        s_state = sender.checkpoint(new_epoch=2)
        r_state = receiver.checkpoint(new_epoch=2)

        self.assertEqual(s_state.sent_offset, 4)
        self.assertEqual(s_state.acked_offset, 1)
        self.assertEqual([f.seq for f in s_state.undelivered_frames], [2, 3, 4])
        self.assertEqual(r_state.received_offset, 2)

        # Round-trip ChannelState through JSON to simulate persistence / restore.
        restored_sender = FramedChannelEndpoint("app", max_inflight=4, epoch=1)
        restored_receiver = FramedChannelEndpoint("db", max_inflight=4, epoch=1)
        restored_sender.restore_from_state(ChannelState.from_dict(json.loads(json.dumps(s_state.to_dict()))))
        restored_receiver.restore_from_state(ChannelState.from_dict(json.loads(json.dumps(r_state.to_dict()))))

        # Reconnect over TCP socket #2, deliberately re-inject duplicate msg-102, then replay 103/104.
        s2_a, s2_b = _tcp_pair()
        try:
            # Stale epoch frame from epoch 1 must be rejected after cutover to epoch 2.
            with self.assertRaises(ProtocolError):
                restored_receiver.receive_frame(f102)

            # Duplicate seq=2 re-sent under current epoch 2 must be suppressed without double delivery.
            dup_f102 = Frame(kind=KIND_DATA, epoch=2, seq=f102.seq, payload=f102.payload)
            dup_payload, dup_ack = restored_receiver.receive_frame(dup_f102)
            self.assertIsNone(dup_payload)
            self.assertEqual(dup_ack.kind, KIND_ACK)
            self.assertEqual(dup_ack.seq, 2)
            self.assertEqual(restored_receiver.duplicates_suppressed, 1)

            # Sender exchanges RESUME -> ACK(2) and replays strictly [103, 104].
            s2_a.sendall(Frame(kind=KIND_RESUME, epoch=2, seq=0).encode())
            _, resume_ack = restored_receiver.receive_frame(read_frame(s2_b))
            s2_b.sendall(resume_ack.encode())
            peer_ack = read_frame(s2_a)
            replay = restored_sender.frames_to_retransmit(peer_ack.seq)
            self.assertEqual([f.seq for f in replay], [3, 4])

            for frame in replay:
                updated = Frame(kind=frame.kind, epoch=2, seq=frame.seq, payload=frame.payload)
                s2_a.sendall(updated.encode())
                delivered, ack = restored_receiver.receive_frame(read_frame(s2_b))
                self.assertIsNotNone(delivered)
                s2_b.sendall(ack.encode())
                restored_sender.receive_frame(read_frame(s2_a))
        finally:
            s2_a.close()
            s2_b.close()

        # Receiver has exact ordered, duplicate-free sequence 101..104.
        self.assertEqual(
            receiver.delivered_messages() + restored_receiver.delivered_messages(),
            [b"msg-101", b"msg-102", b"msg-103", b"msg-104"],
        )
        # Sender buffer is completely drained.
        final_state = restored_sender.checkpoint()
        self.assertEqual(final_state.acked_offset, 4)
        self.assertEqual(final_state.undelivered_frames, [])

    def test_backpressure_and_stale_epoch_and_out_of_order(self):
        ep = FramedChannelEndpoint("app", max_inflight=2, epoch=2)
        ep.enqueue_data(b"a")
        ep.enqueue_data(b"b")
        with self.assertRaises(BackpressureError):
            ep.enqueue_data(b"c")

        # Stale epoch rejected.
        with self.assertRaises(ProtocolError):
            ep.receive_frame(Frame(kind=KIND_DATA, epoch=1, seq=1, payload=b"old"))

        # Out-of-order jump rejected.
        with self.assertRaises(ProtocolError):
            ep.receive_frame(Frame(kind=KIND_DATA, epoch=2, seq=3, payload=b"gap"))

        # Checkpoint marker advances epoch safely.
        _, ack = ep.receive_frame(Frame(kind=KIND_CHECKPOINT, epoch=3, seq=0))
        self.assertEqual(ack.epoch, 3)
        self.assertEqual(ep.epoch, 3)


if __name__ == "__main__":
    unittest.main()
