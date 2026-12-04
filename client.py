import argparse
import json
import random
import socket
import time


def send_command(address: tuple[str, int], command: str, song: int | None = None) -> dict:
    """Send one delayed TCP command and return the node's JSON reply."""
    request = {"command": command.upper()}
    if song is not None:
        request["song"] = song

    payload = (json.dumps(request) + "\n").encode("utf-8")
    time.sleep(random.uniform(3, 6))

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as connection:
        connection.connect(address)
        connection.sendall(payload)

        # Read the complete newline-delimited reply through a text file wrapper.
        with connection.makefile("r", encoding="utf-8") as reply_file:
            reply = reply_file.readline()

    return json.loads(reply)


def main() -> None:
    """Parse a command-line request, send it to the selected node, and print its reply."""
    parser = argparse.ArgumentParser(description="Send a command to a playlist node.")
    commands = parser.add_subparsers(dest="command", required=True)

    for command in ("add", "delete", "pause", "resume"):
        command_parser = commands.add_parser(command)
        command_parser.add_argument("node", type=int, help="Student node ID (1-5).")
        if command in ("add", "delete"):
            command_parser.add_argument("song", type=int, help="Five-digit song number.")
        else:
            command_parser.set_defaults(song=None)

    args = parser.parse_args()

    # Node k receives client commands on port 6000 + k.
    address = ("127.0.0.1", 6000 + args.node)
    reply = send_command(address, args.command, args.song)
    print(json.dumps(reply))


if __name__ == "__main__":
    main()
