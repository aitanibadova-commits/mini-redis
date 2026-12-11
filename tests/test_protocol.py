import pytest

from miniredis.protocol import OK, Error, Parser, ProtocolError, encode, encode_command


def test_parse_single_command():
    p = Parser()
    p.feed(b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n")
    assert p.commands() == [[b"GET", b"key"]]


def test_parse_split_across_packets():
    data = encode_command([b"SET", b"k", b"hello world"])
    p = Parser()
    got = []
    for i in range(len(data)):  # one byte at a time
        p.feed(data[i:i + 1])
        got += p.commands()
    assert got == [[b"SET", b"k", b"hello world"]]


def test_parse_pipelined():
    p = Parser()
    p.feed(encode_command(["INCR", "a"]) * 3 + b"*1\r\n$4\r\nPI")
    assert p.commands() == [[b"INCR", b"a"]] * 3
    p.feed(b"NG\r\n")
    assert p.commands() == [[b"PING"]]


def test_binary_safe_values():
    payload = b"\x00\r\n\xff binary"
    p = Parser()
    p.feed(encode_command([b"SET", b"k", payload]))
    assert p.commands()[0][2] == payload


def test_inline_commands():
    p = Parser()
    p.feed(b"SET a 1\r\nPING\n\r\n")
    assert p.commands() == [[b"SET", b"a", b"1"], [b"PING"]]


def test_protocol_errors():
    p = Parser()
    p.feed(b"*1\r\n+oops\r\n")
    with pytest.raises(ProtocolError):
        p.commands()
    p = Parser()
    p.feed(b"*x\r\n")
    with pytest.raises(ProtocolError):
        p.commands()


@pytest.mark.parametrize(
    "value, expected",
    [
        (OK, b"+OK\r\n"),
        (Error("boom"), b"-ERR boom\r\n"),
        (None, b"$-1\r\n"),
        (42, b":42\r\n"),
        (b"hi", b"$2\r\nhi\r\n"),
        ([b"a", 1, None], b"*3\r\n$1\r\na\r\n:1\r\n$-1\r\n"),
        ([], b"*0\r\n"),
    ],
)
def test_encode(value, expected):
    assert encode(value) == expected
