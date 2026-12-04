import argparse
import asyncio
import json
import random
import socket


def get_preference(node_id: int, song: int) -> str:
    """Return this node's song preference: L (likes), D (dislikes), or I (indifferent)."""
    
    # Node IDs start at 1, while string positions start at 0.
    digit = str(song)[node_id - 1]

    if digit in "12":
        return "L"
    elif digit in "34":
        return "D"
    return "I"

def get_vote(node_id: int, song: int, op: str) -> str:
    """Return YES or NO for an ADD or DELETE operation using this node's preference."""
    

    preference = get_preference(node_id, song)

    # Indifferent nodes approve both operation types.
    if preference == "I":
        return "YES"
    if preference == "L" and op == "ADD":
        return "YES"
    if preference == "D" and op == "DELETE":
        return "YES"
    return "NO"


def validate_proposal(node_id: int, song: int, op: str, playlist: set[int]) -> bool:
    """Return whether a new user proposal satisfies preference and playlist rules."""
    preference = get_preference(node_id, song)

    # Permission to originate an operation depends on the node's preference.
    if op == "ADD":
        return preference == "L" and song not in playlist
    if op == "DELETE":
        return preference == "D" and song in playlist
    return False


class PaxosNode:
    """Represent one student's local state and modified Paxos behavior."""

    def __init__(self, node_id: int, node_addresses: dict[int, tuple[str, int]]) -> None:
        """Initialize this node's identity, network addresses, and empty protocol state."""
        self.node_id = node_id
        self.node_addresses = node_addresses
        self.paused = False

        # Operations are (op, song) tuples; their list positions are log indices.
        self.playlist: set[int] = set()
        self.changelog: list[tuple[str, int]] = []

        # Buffer decisions so they can be applied in order even if received out of order.
        self.decided: dict[int, tuple[str, int]] = {}

        # Each log index has its own ballot, promise, and accepted operation records.
        self.highest_seen_ballots: dict[int, int] = {}
        self.promised_ballots: dict[int, int] = {}
        self.accepted_ballots: dict[int, int] = {}
        self.accepted_operations: dict[int, tuple[str, int]] = {}

        # Track the proposal attempt and collected replies for each active log index.
        self.active_proposals: dict[int, dict] = {}

        # Keep references to receive tasks until their connections have been processed.
        self.receive_tasks: set[asyncio.Task] = set()
        self.command_tasks: set[asyncio.Task] = set()

        # Map message types to the asynchronous Paxos handlers as they are added.
        self.message_handlers = {
            "PREPARE": self.handle_prepare,
            "PROMISE": self.handle_promise,
            "VOTE_REQUEST": self.handle_vote_request,
            "VOTE_REPLY": self.handle_vote_reply,
            "ACCEPT": self.handle_accept,
            "ACCEPTED": self.handle_accepted,
            "DECIDE": self.handle_decide,
            "SYNC_REQUEST": self.handle_sync_request,
            "SYNC_REPLY": self.handle_sync_reply,
        }

        # Create this node's playlist, change log, and message log at startup.
        self.write_output_files()
        open(f"messages_{self.node_id}.log", "a", encoding="utf-8").close()

    def next_ballot(self, log_index: int) -> int:
        """Generate and remember a unique ballot above any seen for this log index."""
        highest_seen = self.highest_seen_ballots.get(log_index, 0)

        # Each node uses its own sequence: node 1 uses 1, 6, 11; node 2 uses 2, 7, 12.
        ballot = (highest_seen // 5) * 5 + self.node_id
        if ballot <= highest_seen:
            ballot += 5

        self.highest_seen_ballots[log_index] = ballot
        return ballot

    async def propose_song(self, song: int, op: str) -> bool:
        """Start a valid local proposal and return whether the attempt was started."""
        if self.paused or not validate_proposal(self.node_id, song, op, self.playlist):
            return False

        log_index = len(self.changelog)
        while log_index in self.decided:
            log_index += 1

        # Keep an existing attempt at this index intact until it finishes.
        if log_index in self.active_proposals:
            return False

        ballot = self.next_ballot(log_index)
        operation = (op, song)

        # Initialize the attempt before broadcasting so replies can be recorded immediately.
        self.active_proposals[log_index] = {
            "ballot_num": ballot,
            "original_operation": operation,
            "operation": operation,
            "phase": "PREPARE",
            "promises": {},
            "yes_votes": set(),
            "no_votes": set(),
            "accepted_by": set(),
            "vote_timer": None,
        }

        await self.broadcast_message({
            "type": "PREPARE",
            "ballot_num": ballot,
            "log_index": log_index,
        })
        return True

    async def request_sync(self) -> None:
        """Ask the other nodes for decided entries starting at the first missing log index."""
        request = {
            "type": "SYNC_REQUEST",
            "from_index": len(self.changelog),
        }
        sends = []
        for peer_id in self.node_addresses:
            if peer_id != self.node_id:
                sends.append(self.send_message(peer_id, request))
        await asyncio.gather(*sends)

    async def sync_loop(self) -> None:
        """Keep requesting missing decisions in the background while the node is running."""
        # while True:
        #     if not self.paused:
        #         await self.request_sync()
            # await asyncio.sleep(10)  
        return

    async def handle_sync_request(self, message: dict) -> None:
        """Reply with decided entries starting at the requesting node's missing index."""
        entries = []
        for log_index in sorted(self.decided):
            if log_index >= message["from_index"]:
                op, song = self.decided[log_index]
                entries.append([log_index, op, song])

        reply = {
            "type": "SYNC_REPLY",
            "entries": entries,
        }
        await self.send_message(message["sender"], reply)

    async def handle_sync_reply(self, message: dict) -> None:
        """Merge a peer's decided entries using the normal ordered decision handler."""
        for log_index, op, song in message["entries"]:
            await self.handle_decide({
                "log_index": log_index,
                "O": (op, song),
            })

    async def handle_command(self, request: dict) -> dict:
        """Handle one client command and return a JSON-serializable result."""
        command = request["command"]

        if command in ("ADD", "DELETE"):
            started = await self.propose_song(request["song"], command)
            if started:
                return {"ok": True, "status": "started"}
            return {"ok": False, "status": "rejected"}

        if command == "PAUSE":
            self.paused = True
            return {"ok": True, "status": "paused"}

        if command == "RESUME":
            self.paused = False
            await self.request_sync()
            return {"ok": True, "status": "resumed"}

        return {"ok": False, "status": "unknown_command"}

    async def handle_command_connection(self, connection: socket.socket) -> None:
        """Read one client command, execute it, and send its delayed JSON reply."""
        with connection:
            connection.setblocking(False)
            loop = asyncio.get_running_loop()
            data = bytearray()

            try:
                while b"\n" not in data:
                    chunk = await loop.sock_recv(connection, 4096)
                    if not chunk:
                        return
                    data.extend(chunk)
            except OSError:
                return

            request = json.loads(data.split(b"\n", 1)[0].decode("utf-8"))
            # Client connections use ID 0 in this node's message log.
            self.log_message("<--", 0, {"type": "COMMAND", **request})
            reply = await self.handle_command(request)

            # Administrative replies remain available while protocol traffic is paused.
            await asyncio.sleep(random.uniform(3, 6))
            payload = (json.dumps(reply) + "\n").encode("utf-8")
            try:
                await loop.sock_sendall(connection, payload)
            except OSError:
                return
            self.log_message("-->", 0, {"type": "COMMAND_REPLY", **reply})

    def log_message(self, direction: str, peer_id: int, message: dict) -> None:
        """Append a sent (-->) or received (<--) message to this node's message log."""
        fields = []
        for key, value in message.items():
            # The node IDs and message type are already included in the line's heading.
            if key in ("type", "sender"):
                continue
            if key in ("O", "accept_op") and value is not None:
                value = f"{value[0]} {value[1]}"
            fields.append(f"{key}={value}")

        line = f"{self.node_id} {direction} {peer_id}: {message['type']:<14} {'   '.join(fields)}\n"
        with open(f"messages_{self.node_id}.log", "a", encoding="utf-8") as log_file:
            log_file.write(line)

    def write_output_files(self) -> None:
        """Write the sorted playlist and applied change log to this node's output files."""
        with open(f"playlist_{self.node_id}.txt", "w", encoding="utf-8") as playlist_file:
            for song in sorted(self.playlist):
                playlist_file.write(f"{song}\n")

        with open(f"changes_{self.node_id}.log", "w", encoding="utf-8") as changes_file:
            for index, (op, song) in enumerate(self.changelog):
                changes_file.write(f"{index} {op} {song}\n")

    async def send_message(self, peer_id: int, message: dict) -> None:
        """Send a JSON message over TCP after an independent random 3-6 second delay."""
        if self.paused:
            return

        # Include the sender and end each JSON message with a newline for framing.
        message = {**message, "sender": self.node_id}
        payload = (json.dumps(message) + "\n").encode("utf-8")

        await asyncio.sleep(random.uniform(3, 6))
        if self.paused:
            return

        loop = asyncio.get_running_loop()
        address = self.node_addresses[peer_id]
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as connection:
                connection.setblocking(False)
                await loop.sock_connect(connection, address)
                if self.paused:
                    return
                await loop.sock_sendall(connection, payload)
        except OSError:
            # An unavailable peer does not stop the node from handling other messages.
            return

        self.log_message("-->", peer_id, message)

    async def broadcast_message(self, message: dict) -> None:
        """Send a message concurrently to all configured nodes, including this node."""
        sends = []

        for peer_id in self.node_addresses:
            sends.append(self.send_message(peer_id, message))

        # Schedule all sends together so their random delays run independently.
        await asyncio.gather(*sends)

    async def receive_message(self, connection: socket.socket) -> dict | None:
        """Read and log one JSON message, close its connection, then dispatch it."""
        with connection:
            connection.setblocking(False)
            if self.paused:
                return None

            loop = asyncio.get_running_loop()
            data = bytearray()

            # TCP may deliver one message in several chunks; read until its newline.
            try:
                while b"\n" not in data:
                    chunk = await loop.sock_recv(connection, 4096)
                    if not chunk or self.paused:
                        return None
                    data.extend(chunk)
            except OSError:
                return None

            message = json.loads(data.split(b"\n", 1)[0].decode("utf-8"))
            self.log_message("<--", message["sender"], message)

        await self.handle_message(message)
        return message

    async def handle_message(self, message: dict) -> None:
        """Record a Paxos ballot when present and run the registered message handler."""
        if self.paused:
            return

        # Synchronization messages request decided entries without starting a ballot.
        if "ballot_num" in message:
            log_index = message["log_index"]
            ballot = message["ballot_num"]
            self.highest_seen_ballots[log_index] = max(
                self.highest_seen_ballots.get(log_index, 0), ballot
            )

        handler = self.message_handlers.get(message["type"])
        if handler is not None:
            await handler(message)

    async def handle_prepare(self, message: dict) -> None:
        """Promise a higher ballot for this log index and report any accepted operation."""
        log_index = message["log_index"]
        ballot = message["ballot_num"]

        if ballot <= self.promised_ballots.get(log_index, 0):
            return

        # Record the promise before awaiting the reply so other requests see it immediately.
        self.promised_ballots[log_index] = ballot
        reply = {
            "type": "PROMISE",
            "ballot_num": ballot,
            "log_index": log_index,
            "accept_num": self.accepted_ballots.get(log_index),
            "accept_op": self.accepted_operations.get(log_index),
        }
        await self.send_message(message["sender"], reply)

    def vote_timeout(self, log_index: int, ballot: int) -> None:
        """Abort a proposal still waiting for votes when its voting deadline expires."""
        proposal = self.active_proposals.get(log_index)
        if proposal is None or proposal["ballot_num"] != ballot or proposal["phase"] != "VOTE":
            return

        proposal["phase"] = "ABORTED"
        proposal["vote_timer"] = None
        del self.active_proposals[log_index]
        print(f"Node {self.node_id}: vote timed out at log index {log_index}", flush=True)

    async def handle_promise(self, message: dict) -> None:
        """Collect two distinct promises, then adopt an accepted value or request votes."""
        log_index = message["log_index"]
        ballot = message["ballot_num"]
        proposal = self.active_proposals.get(log_index)

        # Collect replies only for the active PREPARE round.
        if proposal is None or proposal["ballot_num"] != ballot or proposal["phase"] != "PREPARE":
            return

        proposal["promises"][message["sender"]] = message
        if len(proposal["promises"]) < 2:
            return

        highest_accepted = None
        for promise in proposal["promises"].values():
            if promise["accept_num"] is not None:
                if highest_accepted is None or promise["accept_num"] > highest_accepted["accept_num"]:
                    highest_accepted = promise

        # Fix the candidate and phase before broadcasting the next message.
        if highest_accepted is not None:
            proposal["operation"] = tuple(highest_accepted["accept_op"])
            proposal["phase"] = "ACCEPT"
            outgoing_type = "ACCEPT"
        else:
            proposal["phase"] = "VOTE"
            outgoing_type = "VOTE_REQUEST"
            proposal["vote_timer"] = asyncio.get_running_loop().call_later(
                25, self.vote_timeout, log_index, ballot
            )

        await self.broadcast_message({
            "type": outgoing_type,
            "ballot_num": ballot,
            "log_index": log_index,
            "O": proposal["operation"],
        })

    async def handle_vote_request(self, message: dict) -> None:
        """Reply to a vote request with this node's preference-based YES or NO vote."""
        op, song = message["O"]
        reply = {
            "type": "VOTE_REPLY",
            "ballot_num": message["ballot_num"],
            "log_index": message["log_index"],
            "O": (op, song),
            "vote": get_vote(self.node_id, song, op),
        }
        await self.send_message(message["sender"], reply)

    async def handle_vote_reply(self, message: dict) -> None:
        """Count distinct votes, broadcasting ACCEPT after three YES votes or aborting after three NO votes."""
        log_index = message["log_index"]
        ballot = message["ballot_num"]
        proposal = self.active_proposals.get(log_index)

        # Count votes only for the current ballot, candidate, and voting phase.
        if proposal is None or proposal["ballot_num"] != ballot or proposal["phase"] != "VOTE":
            return
        if tuple(message["O"]) != proposal["operation"]:
            return

        sender = message["sender"]
        if sender in proposal["yes_votes"] or sender in proposal["no_votes"]:
            return

        if message["vote"] == "YES":
            proposal["yes_votes"].add(sender)
        else:
            proposal["no_votes"].add(sender)

        if len(proposal["yes_votes"]) < 3 and len(proposal["no_votes"]) < 3:
            return

        proposal["vote_timer"].cancel()
        proposal["vote_timer"] = None

        if len(proposal["yes_votes"]) >= 3:
            # End voting before awaiting the broadcast so later votes cannot restart it.
            proposal["phase"] = "ACCEPT"
            await self.broadcast_message({
                "type": "ACCEPT",
                "ballot_num": ballot,
                "log_index": log_index,
                "O": proposal["operation"],
            })
        else:
            proposal["phase"] = "ABORTED"
            del self.active_proposals[log_index]
            print(f"Node {self.node_id}: three NO votes at log index {log_index}", flush=True)

    async def handle_accept(self, message: dict) -> None:
        """Record an ACCEPT allowed by the promised ballot and send an ACCEPTED reply."""
        log_index = message["log_index"]
        ballot = message["ballot_num"]
        if ballot < self.promised_ballots.get(log_index, 0):
            return

        operation = tuple(message["O"])

        # Update all acceptor state before awaiting the reply.
        self.promised_ballots[log_index] = ballot
        self.accepted_ballots[log_index] = ballot
        self.accepted_operations[log_index] = operation

        reply = {
            "type": "ACCEPTED",
            "ballot_num": ballot,
            "log_index": log_index,
            "O": operation,
        }
        await self.send_message(message["sender"], reply)

    async def handle_accepted(self, message: dict) -> None:
        """Collect four matching ACCEPTED replies and broadcast DECIDE once."""
        log_index = message["log_index"]
        ballot = message["ballot_num"]
        proposal = self.active_proposals.get(log_index)

        if proposal is None or proposal["ballot_num"] != ballot or proposal["phase"] != "ACCEPT":
            return
        if tuple(message["O"]) != proposal["operation"]:
            return

        proposal["accepted_by"].add(message["sender"])
        if len(proposal["accepted_by"]) < 4:
            return

        # Record the DECIDE phase before awaiting the broadcast.
        proposal["phase"] = "DECIDE"
        await self.broadcast_message({
            "type": "DECIDE",
            "ballot_num": ballot,
            "log_index": log_index,
            "O": proposal["operation"],
        })

    async def handle_decide(self, message: dict) -> None:
        """Record a final decision, finish the local attempt, and apply decisions in order."""
        log_index = message["log_index"]
        operation = tuple(message["O"])

        # Each decided index is final; repeated DECIDE messages leave it unchanged.
        if log_index in self.decided:
            return
        self.decided[log_index] = operation

        proposal = self.active_proposals.pop(log_index, None)
        if proposal is not None:
            if proposal["vote_timer"] is not None:
                proposal["vote_timer"].cancel()

        # Apply the consecutive decided prefix, leaving later entries buffered until gaps close.
        while len(self.changelog) in self.decided:
            next_operation = self.decided[len(self.changelog)]
            op, song = next_operation
            if op == "ADD":
                self.playlist.add(song)
            else:
                self.playlist.remove(song)
            self.changelog.append(next_operation)

        self.write_output_files()

    async def start_server(self) -> None:
        """Listen on this node's address and receive connections concurrently."""
        loop = asyncio.get_running_loop()
        address = self.node_addresses[self.node_id]

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
            server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server.bind(address)
            server.listen()
            server.setblocking(False)
            print(f"Node {self.node_id} listening on {address}", flush=True)

            try:
                while True:
                    connection, _ = await loop.sock_accept(server)

                    # Start receiving without waiting for this connection to finish.
                    task = asyncio.create_task(self.receive_message(connection))
                    self.receive_tasks.add(task)
                    task.add_done_callback(self.receive_tasks.discard)
            finally:
                # Close active connections when the listener is stopped.
                for task in self.receive_tasks:
                    task.cancel()
                await asyncio.gather(*self.receive_tasks, return_exceptions=True)
                for proposal in self.active_proposals.values():
                    if proposal["vote_timer"] is not None:
                        proposal["vote_timer"].cancel()

    async def start_command_server(self, address: tuple[str, int]) -> None:
        """Listen for concurrent client commands, including commands sent while paused."""
        loop = asyncio.get_running_loop()

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
            server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server.bind(address)
            server.listen()
            server.setblocking(False)
            print(f"Node {self.node_id} command listener on {address}", flush=True)

            try:
                while True:
                    connection, _ = await loop.sock_accept(server)
                    task = asyncio.create_task(self.handle_command_connection(connection))
                    self.command_tasks.add(task)
                    task.add_done_callback(self.command_tasks.discard)
            finally:
                for task in self.command_tasks:
                    task.cancel()
                await asyncio.gather(*self.command_tasks, return_exceptions=True)


async def main() -> None:
    """Create the selected node and run its listeners and background synchronization."""
    parser = argparse.ArgumentParser(description="Run one student playlist node.")
    parser.add_argument("node", type=int, help="Student node ID (1-5).")
    args = parser.parse_args()

    node_addresses = {}
    for node_id in range(1, 6):
        node_addresses[node_id] = ("127.0.0.1", 5000 + node_id)

    node = PaxosNode(args.node, node_addresses)
    command_address = ("127.0.0.1", 6000 + args.node)

    # Listeners and background synchronization share the event loop.
    await asyncio.gather(
        node.start_server(),
        node.start_command_server(command_address),
        node.sync_loop(),
    )


if __name__ == "__main__":
    asyncio.run(main())
