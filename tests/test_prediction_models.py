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


class TestObservationRange:
    """A prediction can carry an 80% range, `[low, high]`, beside its number
    (central's games ask for one: `range` in a game type's rules)."""

    def test_a_range_rides_in_the_event_and_comes_back(self):
        from satorilib.satori_nostr.models import DatastreamObservation
        ranged = DatastreamObservation(
            stream_name='bitcoin_pred', timestamp=1711234560, value='67450.25', seq_num=7,
            game='daily', range=[66000.5, 69000.0])
        assert json.loads(ranged.to_json())['range'] == [66000.5, 69000.0]
        assert DatastreamObservation.from_json(ranged.to_json()) == ranged

    def test_a_reader_of_the_three_keys_reads_a_ranged_event_as_before(self):
        # Central's collector before it knew of ranges, and a v3.4 neuron: value, timestamp, game.
        from satorilib.satori_nostr.models import DatastreamObservation
        content = json.loads(DatastreamObservation(
            stream_name='bitcoin_pred', timestamp=1711234560, value='67450.25', seq_num=7,
            game='daily', range=[66000.5, 69000.0]).to_json())
        assert (content['value'], content['timestamp'], content.get('game')) == ('67450.25', 1711234560, 'daily')

    def test_an_event_without_a_range_reads_as_none(self):
        from satorilib.satori_nostr.models import DatastreamObservation
        old = json.dumps({'stream_name': 'bitcoin_pred', 'timestamp': 1711234560, 'value': '1', 'seq_num': 7})
        assert DatastreamObservation.from_json(old).range is None
