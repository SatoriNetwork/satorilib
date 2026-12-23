"""EvmClient picks each transaction's nonce so back-to-back sends never reuse
one, even when a load-balanced RPC still reports the count from before the
last send (central's root publish then mintDevFee hit "nonce too low")."""

from types import SimpleNamespace

import pytest

from satorilib.chain.evm import EvmClient


class _Eth:
    def __init__(self, count):
        self.count = count  # what the (lagging) node answers, every time
        self.sent = []
        self.gas_price = 1
        self.chain_id = 84532
        self.account = SimpleNamespace(from_key=lambda key: _Account())

    def get_transaction_count(self, address, block="latest"):
        return self.count

    def estimate_gas(self, tx):
        return 21000

    def send_raw_transaction(self, raw):
        self.sent.append(raw)
        return bytes([len(self.sent)])

    def wait_for_transaction_receipt(self, txhash):
        return SimpleNamespace(status=1)


class _Account:
    address = "0x9d3109b8A045D63056Aa5C1d2c883F3F9fA18817"

    def sign_transaction(self, tx):
        return SimpleNamespace(raw_transaction=tx["nonce"])


def _client(count):
    return EvmClient("http://stub", private_key="0x01", w3=SimpleNamespace(eth=_Eth(count)))


TO = "0x1efF47bc3a10a45D4B230B5d10E37751FE6AA718"


def test_back_to_back_sends_use_consecutive_nonces_on_a_lagging_node():
    c = _client(1040)
    c.send(to=TO, data="0x")
    c.send(to=TO, data="0x")
    assert c.w3.eth.sent == [1040, 1041]


def test_the_node_wins_when_it_is_ahead():
    c = _client(1040)
    c.send(to=TO, data="0x")
    c.w3.eth.count = 1050  # sent from elsewhere meanwhile
    c.send(to=TO, data="0x")
    assert c.w3.eth.sent == [1040, 1050]


def test_gas_pad_is_added_to_the_estimate():
    c = _client(1)
    signed = []
    c.w3.eth.account = SimpleNamespace(from_key=lambda key: SimpleNamespace(
        address=_Account.address, sign_transaction=lambda tx: signed.append(tx) or SimpleNamespace(raw_transaction=0)))
    c.send(to=TO, data="0x", gas_pad=500_000)
    c.send(to=TO, data="0x")
    assert [tx["gas"] for tx in signed] == [521_000, 21_000]


# ── a send whose outcome is not known says which transaction it was ───────────

def _raiser(err):
    def f(*args, **kwargs):
        raise err
    return f


def _hashed(c):
    """The stub's account, its signed transaction carrying its hash as eth-account's does."""
    c.w3.eth.account = SimpleNamespace(from_key=lambda key: SimpleNamespace(
        address=_Account.address,
        sign_transaction=lambda tx: SimpleNamespace(raw_transaction=tx["nonce"], hash=b"\xab" * 32)))
    return c


def test_a_raising_send_raw_transaction_carries_the_signed_hash():
    c = _hashed(_client(1))
    c.w3.eth.send_raw_transaction = _raiser(ConnectionError("lost"))
    with pytest.raises(ConnectionError, match="lost") as e:
        c.send(to=TO, data="0x")
    assert e.value.tx_hash == "0x" + "ab" * 32


def test_a_raising_receipt_wait_carries_the_hash():
    c = _client(1)
    c.w3.eth.wait_for_transaction_receipt = _raiser(TimeoutError("no receipt"))
    with pytest.raises(TimeoutError, match="no receipt") as e:
        c.send(to=TO, data="0x")
    assert e.value.tx_hash == "0x01"


def test_an_error_before_the_send_and_a_revert_carry_no_hash():
    c = _client(1)
    c.w3.eth.estimate_gas = _raiser(ValueError("would revert"))
    with pytest.raises(ValueError) as e:
        c.send(to=TO, data="0x")
    assert not hasattr(e.value, "tx_hash") and c.w3.eth.sent == []

    c = _client(1)
    c.w3.eth.wait_for_transaction_receipt = lambda h: SimpleNamespace(status=0)
    with pytest.raises(RuntimeError, match="reverted: 0x01") as e:
        c.send(to=TO, data="0x")
    assert not hasattr(e.value, "tx_hash")


def test_a_send_the_node_refuses_for_want_of_funds_carries_no_hash():
    c = _hashed(_client(1))
    c.w3.eth.send_raw_transaction = _raiser(
        ValueError({"code": -32000, "message": "Insufficient funds for gas * price + value"}))
    with pytest.raises(ValueError) as e:
        c.send(to=TO, data="0x")
    assert not hasattr(e.value, "tx_hash")


def test_a_send_the_node_says_it_knows_carries_the_hash():
    c = _hashed(_client(1))
    c.w3.eth.send_raw_transaction = _raiser(ValueError({"code": -32000, "message": "already known"}))
    with pytest.raises(ValueError) as e:
        c.send(to=TO, data="0x")
    assert e.value.tx_hash == "0x" + "ab" * 32
