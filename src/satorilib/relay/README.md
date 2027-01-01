# Satori Nostr Relay

Run a Nostr relay for the Satori Network and earn a share of each day's reward.

**Most runners want the Satori node instead.** It runs a relay for you, lists it so Satori finds it, and its pay comes with your node's other rewards: see [A public relay with one line](https://github.com/SatoriNetwork/satori-lite#a-public-relay-with-one-line) in the node's README. This bundle is the relay alone, and it is paid only while a registered node lists it ([Getting found](#getting-found)).

This bundle runs a [strfry](https://github.com/hoytech/strfry) relay behind nginx. nginx also serves the relay's NIP-11 document, whose `pubkey` is the relay's Nostr key. That key decides where the relay is paid ([How you are paid](#how-you-are-paid)).

```
Satori central ──fetch NIP-11──→ nginx ──→ nip11.json (pubkey = your relay key)
Nostr clients  ──WebSocket────→ nginx ──→ strfry
```

## Setup

You need a Linux VPS with Docker and a public IPv4 address: central connects over IPv4, so a relay reachable only over IPv6 is never paid.

1. Pick the relay's key. With your node's (Settings, "Run your own relay" shows it), the relay's pay comes with your node's other rewards, and there is nothing else to set up. Any other Nostr keypair works too: the relay is then paid at that key's own address, so keep its private key; it is what claims the pay.

2. Configure and start:

```bash
cp .env.example .env      # set NOSTR_PUBKEY (64 lowercase hex characters)
docker compose up -d
```

3. Check it from another machine:

```bash
curl -H "Accept: application/nostr+json" http://YOUR_IP:7777
```

You should see your key as `pubkey`.

Plain `ws://YOUR_IP:7777` works. For `wss://your-domain`, put Caddy or nginx in front for TLS. The address must be public: central does not connect to private ones.

## Getting found

There is nothing to register. Central builds its relay list from the relay lists (NIP-65) that registered nodes publish. On a node that predicts, open Settings, External Relay Connections, and add your relay URL. The node lists the relays it is connected to in its relay list, which it republishes daily. Central picks the relay up at its next daily reload.

Central watches at most 100 relays, those the most nodes list. A relay outside those is not paid.

## How you are paid

- Central keeps one connection to each relay it knows. Time counts only while the relay holds at least one Satori stream announcement, and messages count only when written by registered nodes.
- Every relay connected 20 hours or more on a UTC day shares that day's relay pool (0.1% of the daily off-chain reward pool) equally, so more relays mean a smaller share: for 2026-12-30 the pool was 0.70 SATORI, 0.23 for each of three relays. No profit is promised. Message counts are published in the audit (`https://network.satorinet.io/api/v1/audit/relays/latest`) but do not change the amount today.
- Your share is credited just after 00:00 UTC. If the relay runs with a registered node's key, it goes with that node's other rewards: to the node's reward address if set, else its wallet, and you claim it as you claim those. With any other key, it goes to the Base address of `02 || NOSTR_PUBKEY` (the even-y convention). Shares add up until you claim them.
- Relay pay used to go to the relay key's own address, a node's relay included. What was credited there stays there and takes that key to claim: open the Key Normalization Tool on a node's Settings page and enter the relay's private key (about half of all keys need this step so the wallet address matches). Import the normalized key at https://app.satorinet.io and claim there. A claim costs a little ETH on Base for gas. The SATORI is then at that address, in any Base wallet that holds the key.

## Capacity

The bundle sets its own connection limits (`nginx.conf`, and `ulimits` in `docker-compose.yml`), so there is nothing to tune. Measured on a 4 core machine: one relay held 40,000 open connections using about 1.4 GB of memory (about 35 KB each). That is connections held open, not traffic. With the stock nginx limits the same machine stopped at about 1,900.

If you put Caddy or nginx in front for TLS, that proxy needs room for the same number of connections (in nginx: `worker_connections` and `worker_rlimit_nofile`).

After changing `strfry.conf` or `.env`, `docker compose up -d --build` is enough: nginx finds the new strfry container by itself.

## Disk

The relay stores only the kinds of event Satori's programs write (`write-policy.py`) and refuses any other. It takes at most 8 GiB of disk for events (`mapsize` in `strfry.conf`) and 60 MB for logs (`logging` in `docker-compose.yml`), so nobody who writes to it can fill the machine. A full relay still answers but refuses new events until it is emptied: `docker compose down -v`, then `docker compose up -d`.

## Configuration

| Variable | Required | Description |
|----------|----------|-------------|
| `NOSTR_PUBKEY` | Yes | The relay's Nostr public key (64 lowercase hex characters); it decides where the relay is paid ([How you are paid](#how-you-are-paid)) |
| `RELAY_NAME` | No | Relay display name (default: "Satori Relay") |
| `RELAY_DESCRIPTION` | No | Relay description |
| `RELAY_CONTACT` | No | Admin contact (email or URL) |
| `RELAY_PORT` | No | Port to expose (default: 7777) |

## Architecture

```
docker compose
├── init       (writes nip11.json from NOSTR_PUBKEY, runs once)
├── strfry     (the relay, port 7777 inside the compose network)
└── nginx      (serves NIP-11, proxies the WebSocket, published on RELAY_PORT)
```
