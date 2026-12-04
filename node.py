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

    def next_ballot(self, log_index: int) -> int:
        """Generate and remember a unique ballot above any seen for this log index."""
        highest_seen = self.highest_seen_ballots.get(log_index, 0)

        # Each node uses its own sequence: node 1 uses 1, 6, 11; node 2 uses 2, 7, 12.
        ballot = (highest_seen // 5) * 5 + self.node_id
        if ballot <= highest_seen:
            ballot += 5

        self.highest_seen_ballots[log_index] = ballot
        return ballot
