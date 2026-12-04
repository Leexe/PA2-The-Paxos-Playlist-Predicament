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

        # Map message types to the asynchronous Paxos handlers as they are added.
        self.message_handlers = {
            "PREPARE": self.handle_prepare,
            "PROMISE": self.handle_promise,
        }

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
        """Record a received protocol ballot and run the registered message handler."""
        if self.paused:
            return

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
