"""The wallet's link to its alias, and register in the current form.

The link is an EIP-191 (personal_sign) signature by the wallet of exactly

    Satori: link this alias to my wallet
    alias: 0x<the alias's address, EIP-55>
    wallet: 0x<the wallet's address, EIP-55>
    issued: <unix seconds>

Register sends alias-pubkey, nostr-pubkey, neuron-version, the link as
wallet-link (base64 of the message's UTF-8) and wallet-signature, and the
alias's proof: message (a fresh challenge) and signature (the alias's EIP-191
signature of it). Its answer names wallet_address (the linked wallet's Base
address, or null) and may carry wallet_link_error.
"""

import base64
import hashlib
from unittest.mock import MagicMock, patch

import pytest
import yaml
from eth_account import Account
from eth_account.messages import encode_defunct

from satorilib.server.server import SatoriServerClient, registerRetry
from satorilib.wallet.evrmore.identity import EvrmoreIdentity
from satorilib.wallet.evrmore.wallet import EvrmoreWallet
from satorilib.wallet.link import (
    LINK_TITLE, linkFields, linkHeaders, linkIsFor, linkMessage, makeLink)

CENTRAL = "http://central.test"
NOSTR = "ab" * 32


def _key(tmp_path, name: str, seed: bytes) -> EvrmoreWallet:
    path = tmp_path / f"{name}.yaml"
    path.write_text(yaml.dump({"entropy": base64.b64encode(hashlib.sha256(seed).digest()).decode()}))
    return EvrmoreWallet(identity=EvrmoreIdentity(walletPath=str(path)), skipSave=True)


@pytest.fixture
def alias(tmp_path) -> EvrmoreWallet:
    return _key(tmp_path, "alias", b"satori link test alias")


@pytest.fixture
def wallet(tmp_path) -> EvrmoreWallet:
    return _key(tmp_path, "wallet", b"satori link test wallet")


def test_message_is_exactly_four_lines(alias, wallet):
    message = linkMessage(alias.ethAddress.lower(), wallet.ethAddress.lower(), 1761200000)
    assert message == (
        "Satori: link this alias to my wallet\n"
        f"alias: {alias.ethAddress}\n"
        f"wallet: {wallet.ethAddress}\n"
        "issued: 1761200000")
    assert message.split("\n")[0] == LINK_TITLE
    assert alias.ethAddress != alias.ethAddress.lower()  # EIP-55, not lower case


def test_link_is_signed_by_the_wallet(alias, wallet):
    link = makeLink(wallet, alias.ethAddress, issued=1761200000)
    assert set(link) == {"message", "signature"}
    assert linkFields(link["message"]) == {
        "alias": alias.ethAddress, "wallet": wallet.ethAddress, "issued": 1761200000}
    signer = Account.recover_message(encode_defunct(text=link["message"]), signature=link["signature"])
    assert signer == wallet.ethAddress


def test_issued_defaults_to_now(alias, wallet):
    with patch("satorilib.wallet.link.time.time", return_value=1761200123.9):
        link = makeLink(wallet, alias.ethAddress)
    assert linkFields(link["message"])["issued"] == 1761200123


def test_link_is_for_this_alias_and_wallet_only(tmp_path, alias, wallet):
    link = makeLink(wallet, alias.ethAddress)
    other = _key(tmp_path, "other", b"satori link test other")
    assert linkIsFor(link, alias.ethAddress, wallet.ethAddress)
    assert not linkIsFor(link, other.ethAddress, wallet.ethAddress)
    assert not linkIsFor(link, alias.ethAddress, other.ethAddress)
    assert not linkIsFor(None, alias.ethAddress, wallet.ethAddress)
    forged = {"message": link["message"], "signature": other.ethSign(link["message"])}
    assert not linkIsFor(forged, alias.ethAddress, wallet.ethAddress)


def test_headers_carry_the_message_as_base64_of_its_utf8(alias, wallet):
    link = makeLink(wallet, alias.ethAddress)
    headers = linkHeaders(link)
    assert set(headers) == {"wallet-link", "wallet-signature"}
    assert "\n" not in headers["wallet-link"]
    assert base64.b64decode(headers["wallet-link"]).decode("utf-8") == link["message"]
    assert headers["wallet-signature"] == link["signature"]
    assert linkHeaders(None) == {}


# register #################################################################


def _answer(body: dict):
    response = MagicMock(status_code=200, ok=True, text=str(body))
    response.json.return_value = body
    return response


def test_register_without_a_link_sends_the_alias_alone(alias):
    client = SatoriServerClient(alias=alias, url=CENTRAL)
    with patch("satorilib.server.server.requests.post",
               return_value=_answer({"success": True, "peer_id": 7, "wallet_address": None})) as post, \
            patch.object(client, "_getChallenge", return_value="c1"):
        answer = client.register(nostrPubkey=NOSTR, version="1.2.3")
    (url,), kwargs = post.call_args
    assert url == CENTRAL + "/api/v1/peer/register"
    assert kwargs["headers"] == {
        "alias-pubkey": alias.pubkey, "alias-scoring": "offchain,onchain", "alias-reported-by": "neuron",
        "nostr-pubkey": NOSTR, "neuron-version": "1.2.3",
        "message": "c1", "signature": alias.ethSign("c1")}
    assert answer["wallet_address"] is None


def test_register_proves_the_alias_with_a_fresh_challenge_each_time(alias):
    client = SatoriServerClient(alias=alias, url=CENTRAL)
    with patch("satorilib.server.server.requests.post",
               return_value=_answer({"success": True, "wallet_address": None})) as post, \
            patch.object(client, "_getChallenge", side_effect=["c1", "c2"]):
        client.register()
        client.register()
    sent = [call.kwargs["headers"] for call in post.call_args_list]
    assert [h["message"] for h in sent] == ["c1", "c2"]
    for h in sent:
        signer = Account.recover_message(encode_defunct(text=h["message"]), signature=h["signature"])
        assert signer == alias.ethAddress


def test_register_sends_the_link(alias, wallet):
    link = makeLink(wallet, alias.ethAddress)
    client = SatoriServerClient(alias=alias, url=CENTRAL)
    with patch("satorilib.server.server.requests.post",
               return_value=_answer({"success": True, "wallet_address": wallet.ethAddress})) as post, \
            patch.object(client, "_getChallenge", return_value="c1"):
        client.register(walletLink=link, nostrPubkey=NOSTR, version="1.2.3")
    headers = post.call_args.kwargs["headers"]
    assert set(headers) == {
        "alias-pubkey", "alias-scoring", "alias-reported-by", "nostr-pubkey", "neuron-version", "wallet-link",
        "wallet-signature", "message", "signature"}
    assert "wallet-pubkey" not in headers and "vault-pubkey" not in headers
    assert base64.b64decode(headers["wallet-link"]).decode() == link["message"]


def test_register_refusal_raises(alias):
    client = SatoriServerClient(alias=alias, url=CENTRAL)
    refused = MagicMock(status_code=409, ok=False, text="taken")
    with patch("satorilib.server.server.requests.post", return_value=refused), \
            patch.object(client, "_getChallenge", return_value="c1"):
        with pytest.raises(Exception, match="409"):
            client.register()


def test_checkin_reads_the_wallet_address_and_link_error(alias, wallet):
    link = makeLink(wallet, alias.ethAddress)
    client = SatoriServerClient(alias=alias, url=CENTRAL)
    body = {"success": True, "wallet_address": None, "wallet_link_error": "issued is too old"}
    with patch("satorilib.server.server.requests.post", return_value=_answer(body)), \
            patch.object(client, "_getChallenge", return_value="c"):
        result = client.checkin(walletLink=link, nostrPubkey=NOSTR, version="1")
    assert result["walletAddress"] is None
    assert result["walletLinkError"] == "issued is too old"

    body = {"success": True, "wallet_address": wallet.ethAddress}
    with patch("satorilib.server.server.requests.post", return_value=_answer(body)), \
            patch.object(client, "_getChallenge", return_value="c"):
        result = client.checkin(walletLink=link)
    assert result["walletAddress"] == wallet.ethAddress
    assert result["walletLinkError"] is None


def test_checkin_registers_before_a_wallet_exists(alias):
    client = SatoriServerClient(alias=alias, url=CENTRAL)
    with patch("satorilib.server.server.requests.post",
               return_value=_answer({"success": True, "wallet_address": None})) as post, \
            patch.object(client, "_getChallenge", return_value="c"):
        client.checkin(nostrPubkey=NOSTR)
    assert post.call_count == 1
    assert post.call_args.kwargs["headers"]["alias-pubkey"] == alias.pubkey


def test_checkin_says_whether_central_took_the_registration(alias):
    client = SatoriServerClient(alias=alias, url=CENTRAL)
    with patch("satorilib.server.server.requests.post",
               return_value=_answer({"success": True, "wallet_address": None})), \
            patch.object(client, "_getChallenge", return_value="c"):
        assert client.checkin(nostrPubkey=NOSTR)["registered"] is True
    # central unreachable: the answer still comes, and says so
    with patch("satorilib.server.server.requests.post", side_effect=OSError("no route")), \
            patch.object(client, "_getChallenge", return_value="c"):
        assert client.checkin(nostrPubkey=NOSTR)["registered"] is False


# the proof, and asking again ##############################################

NO_PROOF = "moving this alias to another wallet needs the alias's signature of a challenge: "


@pytest.mark.parametrize("challenge", [
    MagicMock(status_code=503), MagicMock(status_code=200, json=lambda: {}), OSError("no route")],
    ids=["refused", "empty", "unreachable"])
def test_without_a_challenge_register_sends_no_time_in_a_proofs_place(alias, challenge):
    client = SatoriServerClient(alias=alias, url=CENTRAL)
    with patch("satorilib.server.server.requests.get", side_effect=[challenge]), \
            patch("satorilib.server.server.requests.post", return_value=_answer({"success": True})) as post:
        client.register(nostrPubkey=NOSTR, nostrSecret="5e" * 32)
    assert not {"message", "signature", "Authorization"} & set(post.call_args.kwargs["headers"])
    assert "data" not in post.call_args.kwargs


def test_login_and_the_legacy_auth_still_take_the_time_for_a_challenge(alias):
    client = SatoriServerClient(alias=alias, url=CENTRAL)
    with patch("satorilib.server.server.requests.get", side_effect=OSError("no route")):
        assert float(client._getChallenge()) > 0
        assert client._getChallenge(fallback=False) is None


@pytest.mark.parametrize("status, linkError, again", [
    (200, None, False),
    (200, NO_PROOF + "none sent (message, signature)", True),
    (200, NO_PROOF + "the challenge is unknown or expired", True),
    (200, NO_PROOF + "the signature is not by this alias", False),
    (200, NO_PROOF + "the signature cannot be checked: bad", False),
    (200, "the link is older than the one held for this alias", False),
    (200, "this alias is a wallet with aliases of its own", False),
    (200, "the wallet conflicts with another peer's keys", False),
    (None, None, True),
    (400, None, True),
    (401, None, True),
    (429, None, True),
    (500, None, True),
    (503, None, True),
    (409, None, False),
])
def test_which_register_answers_a_retry_mends(status, linkError, again):
    assert registerRetry(status, linkError) is again


@pytest.mark.parametrize("post, again", [
    ({"return_value": _answer({"success": True})}, False),
    ({"return_value": _answer({"success": True, "wallet_link_error": NO_PROOF + "none sent (message, signature)"})},
     True),
    ({"return_value": MagicMock(status_code=401, text="needs its own signature")}, True),
    ({"return_value": MagicMock(status_code=409, text="taken")}, False),
    ({"return_value": MagicMock(status_code=502, text="bad gateway")}, True),
    ({"side_effect": OSError("no route")}, True),
], ids=["linked", "want of proof", "401", "409", "502", "no answer"])
def test_checkin_says_whether_to_ask_again(alias, post, again):
    client = SatoriServerClient(alias=alias, url=CENTRAL)
    with patch("satorilib.server.server.requests.post", **post), \
            patch.object(client, "_getChallenge", return_value="c"):
        assert client.checkin()["retry"] is again
