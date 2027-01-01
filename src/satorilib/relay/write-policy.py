#!/usr/bin/env python3
"""A Satori relay's write policy. strfry asks it about each event before storing it, a line a request, and does
what the line back says.

It takes anyone's events of the kinds Satori's programs write to a relay, and no other. Once the store is full it
takes none, so a full relay stays up and is still read: left to fill its last page, strfry stops."""
import json
import os
import re
import sys

KINDS = {
    10002,  # a node's relay list
    34600,  # a stream's announcement
    34601,  # an observation or a prediction
    34602,  # a subscription
    34603,  # a payment to a stream's publisher
    34609,  # a request for access to a stream
    34610,  # a stream's history
    25050,  # the setup of a direct link
    # Satori GO's notes
    34620,  # a channel's payment
    34621,  # a shared wallet
    34622,  # a shared wallet's payment
    34623,  # a signature on it
    34624,  # a no to it
}

# The store and its cap are strfry's own settings, read from the strfry.conf beside this file; a db path that is not
# absolute starts where strfry runs, as this does. Full is the store's file at 15/16 of the cap: the rest is room
# for the events strfry had taken already when the file got there, and for strfry's own housekeeping.
CONF = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'strfry.conf')).read()
STORE = os.path.join(re.search(r'^\s*db\s*=\s*"(.+)"', CONF, re.M).group(1), 'data.mdb')
FULL_BYTES = int(re.search(r'^\s*mapsize\s*=\s*(\d+)', CONF, re.M).group(1)) // 16 * 15


def refusal(request):
    """Why the request's event is not stored, or None when it is: Satori's kinds and no other."""
    kind = request['event'].get('kind')
    if not isinstance(kind, int) or kind not in KINDS:
        return f'blocked: this relay stores only Satori Network events, not kind {kind}'
    return None


def main(rule=refusal):
    """Answers strfry's requests by `rule`, and refuses what it would take once the store is full. A relay with
    another rule for an event, as a Satori node's private relay has, runs this with its own."""
    for line in sys.stdin:
        try:
            request = json.loads(line)
            event_id = request['event']['id']
        except (ValueError, LookupError, TypeError):
            continue        # not a request about an event: strfry waits for no answer to it
        if request.get('type') != 'new' or not isinstance(event_id, str) or not event_id:
            continue
        why = rule(request) or (os.path.getsize(STORE) >= FULL_BYTES and "error: this relay's store is full")
        answer = {'id': event_id, 'action': 'reject', 'msg': why} if why else {'id': event_id, 'action': 'accept'}
        print(json.dumps(answer), flush=True)


if __name__ == '__main__':
    main()
