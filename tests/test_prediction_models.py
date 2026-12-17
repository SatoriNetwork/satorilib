"""Tests for the optional `game` of an observation (central's games)."""
import json


class TestObservationGame:
    """A prediction of one of central's streams rides as an observation of
    `<stream>_pred` and can name the game it is for (central's games)."""

    def test_an_observation_that_names_no_game_is_the_event_it_always_was(self):
        from satorilib.satori_nostr.models import DatastreamObservation
        plain = DatastreamObservation(stream_name='bitcoin_pred', timestamp=1711234560, value='67450.25', seq_num=7)
        assert plain.game is None
        assert plain.to_dict() == {
            'stream_name': 'bitcoin_pred', 'timestamp': 1711234560, 'value': '67450.25', 'seq_num': 7}
        assert DatastreamObservation.from_json(plain.to_json()) == plain

    def test_a_named_game_rides_in_the_event_and_comes_back(self):
        from satorilib.satori_nostr.models import DatastreamObservation
        named = DatastreamObservation(
            stream_name='bitcoin_pred', timestamp=1711234560, value='67450.25', seq_num=7, game='daily')
        assert json.loads(named.to_json())['game'] == 'daily'
        assert DatastreamObservation.from_json(named.to_json()) == named
