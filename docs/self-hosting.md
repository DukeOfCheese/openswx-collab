# Self-hosting

This is about the Rust server (`crates/serverd`, the program `openswx-collab-server`, version 0.3), which
speaks protocol version 2. The Python server 0.1.x (protocol 1, the image
`ghcr.io/dukeofcheese/openswx-collab-server` at `latest` or a `0.1` tag, and `deploy/docker-compose.yml`)
is still in the repository for openswx releases that speak only version 1; its settings were the same where
both have them, and [the end of this page](#the-python-server-01x) says what differs.

What has been run: the whole test suite on SQLite and on PostgreSQL 16, files in a folder and in an
in-process S3 server; the image from `deploy/Dockerfile.rust` and the Compose files below (SQLite;
PostgreSQL; PostgreSQL with Garage) on a Raspberry Pi 5 (arm64, Debian 13, Docker 26), checked with
`tools/check_deploy_rust.py --docker`. What has not: AWS S3, Cloudflare R2 or Backblaze itself, and a
real mail relay with the Rust server.

**One server needs none of the directory or region settings.** They are only for
[a split server](#a-split-server-regions): accounts in one place, organisations and documents in several
regions.

## Smallest install

Download the program from a release on GitHub (from 0.2.0): an archive for Linux x86_64 or aarch64 (static,
runs on any distribution), Windows x86_64 or macOS arm64 or x86_64, each with a `.sha256` to check it
against. The macOS binaries are not signed: a download in a browser is quarantined by Gatekeeper, so
download with `curl` or run `xattr -d com.apple.quarantine openswx-collab-server`. Or run the image
`ghcr.io/dukeofcheese/openswx-collab-server:<version>` (amd64 and arm64; also tagged
`<major>.<minor>`; its `latest` is the Python server until openswx's client speaks version 2). Or
build the program (Rust 1.94 or later; `cargo` from [rustup](https://rustup.rs)):

```
cargo build --release -p oswx-serverd             # target/release/openswx-collab-server
OSWX_COLLAB_PUBLIC_URL=https://collab.example.org target/release/openswx-collab-server serve --host 127.0.0.1 --port 8787
```

Data goes to `./data` (the SQLite database `collab.db` and the folder `storage`). Back up that folder (with
the server stopped, or with `sqlite3 data/collab.db ".backup backup.db"` for the database).

```
openswx-collab-server serve [--host 127.0.0.1] [--port 8787]
openswx-collab-server migrate             # upgrade the database (whatever AUTO_MIGRATE says)
openswx-collab-server db-status           # where the database is, and what this version needs
openswx-collab-server create-admin <email> [name]
openswx-collab-server reset-password <email>
openswx-collab-server disable-account <email>
openswx-collab-server enable-account <email>
openswx-collab-server region add <id> --api-base <url> [--name <text>] [--accepting true|false]
openswx-collab-server region list         # both: a split server only
openswx-collab-server --help              # every setting, with its default
```

`disable-account` stops an account from signing in and ends its sessions; its open documents close within
`OSWX_COLLAB_ACCESS_RECHECK` (30 s by default), or at once through `PUT /api/admin/users/{id}/disabled`.
(On a split server every region closes them within about a second.)
`enable-account` lets it sign in again; the sessions it had stay ended. Both leave an account that is already
as asked alone and say so. `disable-account` is refused for the last active server admin (exit 1). An edition
with extensions may add commands of its own beside these (see "Seat limits and other extensions"); a command named like a
built-in one (or like another added one) makes the program panic when it starts, naming the command.

`create-admin` and `reset-password` take the password from `OSWX_COLLAB_PASSWORD`, or ask for it twice on
the terminal.

**Exit codes.** 0: done (`serve`: stopped in order). 1: failed (`serve`: could not start, did not stop in
order within `OSWX_COLLAB_SHUTDOWN_TIMEOUT`, or was told twice to stop; `db-status`: a missing SQLite
file, a database written by a newer version, or one that cannot be reached). 2: the command line or a
setting was wrong; the message names the variable and never repeats its value. `db-status` never creates a
database: on a missing SQLite file it says so and exits 1. An empty database (a PostgreSQL database the
server has not set up yet) is not an error: it prints `database at none (an empty
database); this server needs <version>` and exits 0, as it does for an older database that `migrate` would
upgrade.

## Docker Compose

The image is published from 0.2.0 (`ghcr.io/dukeofcheese/openswx-collab-server:0.2.0`, or `:0.2` for the
newest 0.2.x; never `latest`, which is still the Python server). The Compose files below build it from your
checkout instead, with `deploy/Dockerfile.rust` (a slim Debian with the one binary, running as an
unprivileged user, about 125 MB). The build takes a few minutes on a laptop and most of an hour on a Raspberry Pi; it uses two
compiler jobs unless `CARGO_BUILD_JOBS` in `deploy/.env` says otherwise.

```
cp deploy/.env.example deploy/.env        # set PUBLIC_URL (and POSTGRES_PASSWORD for PostgreSQL)

# SQLite and files in one volume:
docker compose -f deploy/docker-compose.rust.yml --env-file deploy/.env up -d --build

# PostgreSQL:
docker compose -f deploy/docker-compose.rust.yml -f deploy/docker-compose.rust-postgres.yml \
  --env-file deploy/.env up -d --build

# PostgreSQL, and files in an S3 bucket (Garage, a small S3 server, as a single node):
docker compose -f deploy/docker-compose.rust.yml -f deploy/docker-compose.rust-postgres.yml \
  -f deploy/docker-compose.s3.yml --env-file deploy/.env up -d --build
```

The server is published on `127.0.0.1:8787` of the host only; set `HOST_PORT` in `deploy/.env` if that
port is taken. The Compose project is called `openswx-collab-rust`, and its volumes `rust-data` (the
server's `/data`) and `rust-db` (PostgreSQL), so it does not touch a Python stack on the same machine.

`docker-compose.s3.yml` runs [Garage](https://garagehq.deuxfleurs.fr); it makes its bucket and key by
itself from three values you put in `deploy/.env` (the example file shows how to generate them). The
server refuses to start until the bucket can be written, read, listed and deleted from, so it may restart
a few times while Garage comes up. To use a store you already have (AWS S3, Cloudflare R2), skip that
file and set `OSWX_COLLAB_STORAGE_URL`, `OSWX_COLLAB_S3_ENDPOINT` and the `AWS_*` variables on the server
(see [S3-compatible storage](#s3-compatible-storage)).

The Compose file passes on only the settings `deploy/.env.example` lists. For any other setting (below),
edit the `environment:` block in `deploy/docker-compose.rust.yml`, or keep your changes apart in an override
file of your own and add it with one more `-f`:

```
# deploy/docker-compose.override.yml
services:
  server:
    environment:
      OSWX_COLLAB_SESSION_DAYS: "14"
      OSWX_COLLAB_LOG: json
```

```
docker compose -f deploy/docker-compose.rust.yml -f deploy/docker-compose.override.yml \
  --env-file deploy/.env up -d
```

Stopping: `docker stop` sends SIGTERM and waits 10 s; the server closes every open document (writing its
snapshot) and the journal within `OSWX_COLLAB_SHUTDOWN_TIMEOUT` (8 s). Keep `stop_grace_period` above it.
A server of a cluster also drains first (see [Stopping](#stopping)): give it at least
`OSWX_COLLAB_DRAIN_GRACE` + `OSWX_COLLAB_SHUTDOWN_TIMEOUT` + 2 s (15 s by default).

**Two servers.** `deploy/docker-compose.rust-cluster.yml` runs a cluster on one machine: two servers
(`node1`, `node2`) on one PostgreSQL database, Garage for the files, and Caddy (`deploy/Caddyfile.cluster`)
in front, which sends each connection to one of them in turn and health-checks `GET /api/ready` every
second, so that a server that is stopping gets no new clients. It is a complete file, not an override:

```
# set OSWX_COLLAB_CLUSTER_SECRET (32 to 256 characters) as well as the values for PostgreSQL and Garage
docker compose -f deploy/docker-compose.rust-cluster.yml --env-file deploy/.env up -d --build
```

The proxy is published on `127.0.0.1:${HOST_PORT}` (8787 unless set) only, so put your TLS proxy on the
host in front of it, as in [TLS and the proxy in front](#tls-and-the-proxy-in-front). Caddy believes
`X-Forwarded-For` only from the network's gateway (172.30.87.1), where the host's proxy arrives from, so
that proxy **must append the client's address** to `X-Forwarded-For` and not pass on a value the client
sent. `OSWX_COLLAB_CLUSTER_SECRET` is required (`deploy/.env.example` has a commented line for it). The
subnet 172.30.87.0/24 is written in four places (the network's `subnet` and `gateway`, Caddy's
`trusted_proxies`, and `OSWX_COLLAB_TRUSTED_PROXIES`): change one and you change all four. The servers
reach each other by their service names, and `stop_grace_period` is 20 s. Two servers on one machine
add no capacity; the file is the shape to copy for two machines, and what the tests and
`tools/check_deploy_rust.py --docker` run.

The image's health check asks `GET /api/health`. `GET /api/ready` also checks the database and the storage
(on S3 that costs a request): use it for a load balancer. It gives its answer again for a second and runs
one check at a time, so many callers cost one check, and a balancer that polls every second (as the
cluster's Caddy does) costs one storage request a second per server: poll less often if requests on your
storage are billed. It logs why the server is not ready when that starts, then at most once a minute.

## TLS and the proxy in front

The server speaks plain HTTP. Put a proxy in front that terminates TLS and passes WebSockets. With Caddy
that is the whole configuration:

```
collab.example.org {
    reverse_proxy 127.0.0.1:8787
}
```

**The client's address.** The server keeps its sign-in limits per client address, read from
`X-Forwarded-For` on connections from `OSWX_COLLAB_TRUSTED_PROXIES` (by default `127.0.0.1` and `::1`, a
proxy on the same machine). The per-address connection limit is applied when a connection is accepted, so
it does not apply to a trusted proxy's connections at all: limit connections per client in the proxy. With
nginx that is `limit_conn_zone $binary_remote_addr zone=perclient:10m;` in `http` and `limit_conn
perclient 512;` in the `location`; Caddy's standard build has no such setting.

The server reads `X-Forwarded-For` from the right: the last entry is what the proxy next to it saw, and
the client is the first address that is not one of your proxies; anything a client wrote to the left of
that is ignored. An entry that is not a bare address (a host name, an address with a port) ends the
reading: the client is then the last address read before it, which is usually your proxy. So a proxy that
appends `ip:port` puts every client on one address, and one set of sign-in limits. **The proxy must append
the bare address it saw to `X-Forwarded-For`** (Caddy, nginx with `$proxy_add_x_forwarded_for`, Traefik
and HAProxy with `option forwardfor` all do), never pass on a client's header unchanged as the only entry.
A range wider than /8 (IPv4) or /16 (IPv6) is refused.

With Docker Compose a proxy on the host reaches the server through the published port, so its connections
arrive from the Compose network's **gateway** (`172.30.87.1`), not from `127.0.0.1`. The Compose file
therefore gives that network a fixed subnet, `NETWORK_SUBNET` in `deploy/.env` (`172.30.87.0/24` unless
set), and sets `OSWX_COLLAB_TRUSTED_PROXIES` to it. Change it if it overlaps a network the machine already
has. Without it every client would share the gateway's address, and so one set of sign-in limits and one
connection limit for all of them. With it, the gateway's connections are not counted against the
per-address connection limit at all: limit connections per client in the proxy, as above.

## First account and invites

The first account registered becomes the server admin and can create organisations. Everyone else joins
with an invite link made by an organisation owner or admin. Set `OSWX_COLLAB_OPEN_REGISTRATION=true` to let
anyone sign up and create their own organisation.

On a server that has no accounts, whoever registers first is that admin: make your own with `create-admin`
before the server can be reached from outside.

Locked out? On the server (with Compose: `docker compose -f deploy/docker-compose.rust.yml exec server
openswx-collab-server ...`):

```
openswx-collab-server create-admin you@example.org
openswx-collab-server reset-password someone@example.org
```

`reset-password` lifts the hourly sign-in limit (L2) on the address and its ceiling on failed sign-ins from new
networks (429), as a reset by email does: see [What the error answers mean](#what-the-error-answers-mean).
(The limits' hashes are keyed; without `OSWX_COLLAB_CLUSTER_SECRET` the running server's key lives in its memory
alone, so the command cannot find the address's L2 count and it expires on its own within the hour. With the
secret set, give the command the same one. On a split server it is `OSWX_COLLAB_DIRECTORY_SECRET` that keys
them.)

A server admin can also find an account by its address and disable or enable it over the REST API
(`GET /api/admin/users?email=` and `PUT /api/admin/users/{user_id}/disabled`, in
[the protocol](protocol.md)), without a shell on the server. The command line is for when nobody can sign
in. Neither can disable the last server admin, and neither can disable your own account over the API.

## Sign-in with Google or GitHub

Create an OAuth app with the provider and set the callback address to

- Google: `<PUBLIC_URL>/api/auth/oauth/google/callback`
- GitHub: `<PUBLIC_URL>/api/auth/oauth/github/callback`

then set `OSWX_COLLAB_GOOGLE_CLIENT_ID` / `_SECRET` or `OSWX_COLLAB_GITHUB_CLIENT_ID` / `_SECRET`.
A provider with no credentials (or only one of the pair) is simply not offered.

On a split server each region sends the browser back to its own `PUBLIC_URL`, so every region's callback
address must be registered with the provider (where an app takes only one address, give each region an app
of its own).

Someone who already has a password account adds a provider from inside openswx while signed in. A
provider sign-in never takes over a password account just because the address matches (unless it is the
first, admin, account or one the operator created): otherwise a person could register someone else's
address and wait for its owner to arrive.

## Settings

All are environment variables, read once at start. A setting that cannot be read stops the program before
it opens anything. Booleans are `true`/`false`, `1`/`0`, `yes`/`no` or `on`/`off`; anything else is an
error. Seconds may have a fraction. `openswx-collab-server --help` prints the same list. The four settings of
a split server are under [A split server](#a-split-server-regions).

### The database

| Variable | Default | |
|---|---|---|
| `OSWX_COLLAB_DATABASE_URL` | `sqlite+aiosqlite:///./data/collab.db` (the same as `sqlite://./data/collab.db`) | `sqlite://<path>` (`sqlite:///abs/path` is absolute) or `postgres://user:password@host/database`. The Python forms `sqlite+aiosqlite:///…` and `postgresql+asyncpg://…` are accepted. No in-memory database, no `?` options on a SQLite path |
| `OSWX_COLLAB_AUTO_MIGRATE` | `true` | upgrade the schema when `serve` starts; `false`: refuse to start on an older database until `migrate` is run |
| `OSWX_COLLAB_DATABASE_POOL` | `10` | PostgreSQL connections for requests |
| `OSWX_COLLAB_DATABASE_JOURNAL_POOL` | `2` | PostgreSQL connections the journal (live edits) has to itself, besides those |
| `OSWX_COLLAB_DATABASE_LOCK_TIMEOUT` | `5` | seconds a request waits for another's row lock on PostgreSQL before it is answered 409 "try again"; at most 20 |
| `OSWX_COLLAB_DATABASE_JOURNAL_LOCK_TIMEOUT` | `2` | seconds the journal waits for a row lock before it writes its batch again one document at a time; at most 7.5 |

PostgreSQL runs every statement under a 30 s time limit, at READ COMMITTED with row locks; give the server
`DATABASE_POOL` + `DATABASE_JOURNAL_POOL` + 1 connections (and `max_connections` in PostgreSQL to match):
the one more is the server's heartbeat (its own row in the `nodes` table), which has a connection to itself so
that a busy journal never makes the server take itself for lost; its statements end after 1.5 s.

### Storage for blobs and snapshots

| Variable | Default | |
|---|---|---|
| `OSWX_COLLAB_STORAGE_URL` | `./data/storage` | a folder, or `s3://<bucket>/<prefix>` (the prefix may be empty; letters, digits, `.`, `_`, `-`, `/`) |
| `OSWX_COLLAB_S3_ENDPOINT` | | an S3-compatible store's address, `http://host:port` or `https://host:port`; empty: AWS S3 |
| `OSWX_COLLAB_S3_PATH_STYLE` | on when an endpoint is set | `true`: the bucket in the path (`https://host/bucket/key`); `false`: in the host name |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | | the S3 credentials (both of the first two, or neither); none: the machine's own AWS role |
| `AWS_DEFAULT_REGION` (or `AWS_REGION`) | `us-east-1` | the bucket's region |
| `OSWX_COLLAB_BLOB_IDLE_TIMEOUT` | `60` | seconds without a byte before a blob upload or download is given up |
| `OSWX_COLLAB_MAX_BLOB_BYTES` | `268435456` (256 MiB) | the largest blob |
| `OSWX_COLLAB_UPLOAD_MEMORY` | `754974720` (720 MiB) | bytes the blob uploads running at once may hold in all. Each is charged what its storage holds for one: about 45 MiB for S3 (part buffers), 4 MiB for a folder. One that does not fit waits a few seconds, then 503. A blob already stored takes nothing |
| `OSWX_COLLAB_MAX_BLOB_UPLOADS_PER_ORG` | `8` | blob uploads at once for one organisation; one more: 429 |
| `OSWX_COLLAB_MAX_BLOB_UPLOADS_PER_USER` | `4` | blob uploads at once for one account; one more: 429 |
| `OSWX_COLLAB_MIN_UPLOAD_RATE` | `4096` | bytes a second an upload, or any request body, must keep up on average; 0: no floor. A blob upload that falls behind is answered 400 and nothing is stored |
| `OSWX_COLLAB_UPLOAD_RATE_GRACE` | `30` | seconds of slack against that rate: how long a body may take to start, or pause once it has earned the time back |
| `OSWX_COLLAB_UPLOAD_TIME_LIMIT`, `OSWX_COLLAB_UPLOAD_TIME_RATE` | `600`, `65536` | an upload of n bytes may take at most `max(LIMIT, n / RATE)` seconds (10 minutes, more for a blob over 37.5 MiB), then 400 |

`OSWX_COLLAB_MAX_BLOB_UPLOADS` (the Python server's count of uploads at once) is gone: the server **refuses
to start while it is set**, naming `UPLOAD_MEMORY`. With the defaults, sixteen S3 uploads fit at once (720 /
45), or as many folder uploads as people send.

### Serving

| Variable | Default | |
|---|---|---|
| `OSWX_COLLAB_PUBLIC_URL` | `http://localhost:8787` | how clients and browsers reach the server (OAuth callbacks, invite and reset links) |
| `OSWX_COLLAB_TRUSTED_PROXIES` | `127.0.0.1, ::1` | addresses and CIDR ranges (commas or spaces) of the proxies whose `X-Forwarded-For` is believed; none wider than /8 or /16 |
| `OSWX_COLLAB_REQUEST_TIMEOUT` | `60` | seconds from a request's head, or the last of its body, to the beginning of its answer; then 503 `the request took too long; try again`. Not for blob uploads, downloads, exports or document connections |
| `OSWX_COLLAB_WRITE_TIMEOUT` | `60` | seconds a client may take nothing of what it is sent before its connection is closed |
| `OSWX_COLLAB_MAX_CONNECTIONS` | `4096` | connections held open at once, document connections included; at most **65,536** (a client takes a document's peer list of at most that many) |
| `OSWX_COLLAB_MAX_CONNECTIONS_PER_ADDRESS` | `512` | connections from one address, as the connection arrives (an IPv6 address counts as its /64); a trusted proxy's connections are not counted (limit connections per client in the proxy); 0: no limit |
| `OSWX_COLLAB_MAX_LARGE_BODIES` | `16` | request bodies over 1 MiB (document creation, up to 8 MB) read at once; one more: 503 |
| `OSWX_COLLAB_MAX_EXPORTS` | `2` | organisation exports running at once, and account exports at once apart from them; one more: 429. An account runs one export at a time. A client that reads an export more slowly than `MIN_UPLOAD_RATE` on average loses it, and so does one that pauses for longer than the time it has in hand against that rate: at most `UPLOAD_RATE_GRACE` (30 s by default) and never more than 60 s; 60 s when `MIN_UPLOAD_RATE=0`. An export takes at most 30 minutes |
| `OSWX_COLLAB_SIGN_IN_ALARM` | `300` | failed sign-ins in ten minutes, over all accounts and all servers, 1 to 1000000, at which the alarm turns on and the limit per network (N1) drops from 100 to 20 failures in ten minutes; it turns off when the count falls below. `oswx_collab_sign_in_alarm` shows it |
| `OSWX_COLLAB_SHUTDOWN_TIMEOUT` | `8` | seconds an orderly stop may take before the process ends anyway (counted from the end of the drain grace) |
| `OSWX_COLLAB_DRAIN_GRACE` | `5` | seconds a server of a cluster (with a cluster secret) goes on serving after it is told to stop, as `draining`, with `/api/ready` at 503 and no new document opened, before its documents are handed to the other servers; 0 to 300 |
| `OSWX_COLLAB_METRICS_TOKEN` | | the bearer token `GET /metrics` asks for: 16 to 256 printable ASCII characters, no spaces; empty: no `/metrics` (404) |
| `OSWX_COLLAB_CLUSTER_SECRET` | | the secret every server of a cluster shares: 32 to 256 characters, set on each of them; PostgreSQL only (an error with SQLite); never logged; it also keys the hashes of the sign-in limits, so changing it resets their counts and known networks. Empty: one server. See [Several servers](#several-servers) |
| `OSWX_COLLAB_NODE_ADDRESS` | | how the other servers reach this one: `http://host[:port]` or `https://host[:port]`, at most 512 characters, nothing after the port; required when the secret is set |
| `OSWX_COLLAB_NODE_DEAD_AFTER` | `5` | seconds without a heartbeat before the other servers take this one for dead, 4 to 60; the same on every server of a cluster (a server refuses to start beside one that uses another value). A client reconnects about this plus 2 s after a server dies; with a cluster secret, a lower value closes every document of a server on a database stall of `dead_after - 2` s (without one, a server closes its documents only after a stall of `dead_after` s) |
| `OSWX_COLLAB_LOG` | `text` | `text`, or `json` for one JSON object a line |
| `OSWX_COLLAB_LOG_LEVEL` | `info` | `error`, `warn`, `info`, `debug` or `trace` for the server's own crates (or `oswx=<level>`); other crates log warnings and errors only unless named: `debug,sqlx=info,hyper=trace` |

When the server holds `MAX_CONNECTIONS`, a new connection takes the place of the one that has waited
longest without finishing its first request (someone holding sockets open a byte at a time), or failing
that the one idle longest; never one with a request in its handler, an answer still being sent, or a
document connection. Eight more connections (the **health reserve**) answer `GET /api/health` alone, so a
health check gets through when the server is full; past those a connection is accepted and closed at once.
One address over `MAX_CONNECTIONS_PER_ADDRESS` likewise replaces its own oldest idle connection.
Document connections (WebSockets) are never closed to make room, so they may take at most
`MAX_CONNECTIONS` less an eighth of it, and less at least 256 (3,584 of the default 4,096): the rest stay
for REST. One more is refused at once with close code 4429 (`server_full`), which tells the client to
try again later.

Every connection is an open file. Keep the process's limit on open files (`ulimit -n`) above
`MAX_CONNECTIONS` plus about 260 (the health reserve and the database, storage and log). **Docker gives a
container a soft limit of 1,024 since version 25**, which is too low: `deploy/docker-compose.rust.yml` sets
`ulimits: nofile: 65536`; with `docker run`, pass `--ulimit nofile=65536:65536`. At start the server raises
its soft limit to the hard limit and warns in the log when that is still below what `MAX_CONNECTIONS`
needs. If it runs out anyway, it closes an idle connection for each one it cannot accept (so a health check
can still get in) and logs that at most once a minute. A request head must arrive within 30 s, and a kept-alive connection idle for 30 s is closed.

`/metrics` is Prometheus text (requests, rooms, connections, the journal, uploads, mail, sign-in limits).
Three of them watch sign-in guessing: `oswx_collab_sign_in_failures_total` (wrong passwords, on this
server), `oswx_collab_rate_limited_total{limit="L1|L2|R1|O1|N1|N2|C1"}` (requests refused by each limit, on
this server; see the 429 paragraph below for what each is) and the gauge `oswx_collab_sign_in_alarm` (1
while the alarm is on). With an edition whose extensions take events, the gauge
`oswx_collab_outbox_oldest_seconds` is the age of the oldest event waiting to be delivered: 0 when none waits or
this server does not deliver (in a cluster one server does). A value that keeps growing usually means the
extension is not taking an event (this server's log names the row it stopped at), and later events pile up in
the database until it does. It also grows while a row written by a newer version waits (during a rolling
upgrade). A split server has two more gauges: see [Watching a split server](#watching-a-split-server).
**Make the token
long and random** (`openssl rand -hex 32`): it is compared in constant time, but it is all that stands
between the internet and the server's counters. Better still, do not route `/metrics` through the public
proxy at all.

Logs go to standard error. They never hold a token, a password, an invite, a login code or document
content; a panic is logged with where it happened, never its message.

### Accounts

| Variable | Default | |
|---|---|---|
| `OSWX_COLLAB_OPEN_REGISTRATION` | `false` | anyone may register; `false`: the first account, then invites |
| `OSWX_COLLAB_SESSION_DAYS` | `30` | days a sign-in lasts |
| `OSWX_COLLAB_RESET_MINUTES` | `60` | minutes a password reset link works |
| `OSWX_COLLAB_PASSWORD` | | the password `create-admin` and `reset-password` set (asked for on the terminal when unset) |
| `OSWX_COLLAB_GOOGLE_CLIENT_ID`, `_SECRET`; `OSWX_COLLAB_GITHUB_CLIENT_ID`, `_SECRET` | | sign-in with Google and GitHub (both of a pair) |

### Email

| Variable | Default | |
|---|---|---|
| `OSWX_COLLAB_SMTP_HOST`, `OSWX_COLLAB_SMTP_FROM` | | your mail provider's SMTP server and the sender address (one your provider lets you send from); both, or no email is sent |
| `OSWX_COLLAB_SMTP_PORT` | `587` | |
| `OSWX_COLLAB_SMTP_SECURITY` | `starttls` | `starttls`, `ssl` (usually port 465) or `none` |
| `OSWX_COLLAB_SMTP_USER`, `OSWX_COLLAB_SMTP_PASSWORD` | | the login, if the server needs one |
| `OSWX_COLLAB_SMTP_FROM_NAME` | `openswx collaboration` | the sender's name |
| `OSWX_COLLAB_MAX_MAIL_SENDS` | `16` | emails on their way at once; one more is not sent |

### Documents

| Variable | Default | |
|---|---|---|
| `OSWX_COLLAB_SNAPSHOT_EVERY` | `200` | changes between two stored copies of a document |
| `OSWX_COLLAB_CATCHUP_LIMIT` | `500` | a reconnecting client further behind than this gets the whole document |
| `OSWX_COLLAB_MAX_CHANGE_BYTES` | `8388608` (8 MiB) | the largest change |
| `OSWX_COLLAB_MAX_CONNECTIONS_PER_USER` | `64` | open document connections of one account; one more is refused (close 4429) |
| `OSWX_COLLAB_PRESENCE_RATE` | `60` | presence and draft messages a second from one connection |
| `OSWX_COLLAB_LOCK_TTL` | `45` | seconds: a connected client that stays silent this long loses its locks |
| `OSWX_COLLAB_LOCK_GRACE` | `60` | seconds: a disconnected client keeps its locks this long |
| `OSWX_COLLAB_ROOM_IDLE` | `120` | seconds: an open document nobody is connected to is unloaded (snapshot written) |
| `OSWX_COLLAB_SWEEP_INTERVAL` | `5` | seconds between sweeps of open documents (lock expiry, expired sessions) |
| `OSWX_COLLAB_ACCESS_RECHECK` | `30` | seconds between checks of open connections against sessions and roles, on every server; with several servers it is also the backstop for a revocation the bus lost |

## Email

Optional. Without it, invites are links you pass on yourself and forgotten passwords are reset by you
(`openswx-collab-server reset-password`). With it, an invite made for an address is emailed, and people can
reset a forgotten password themselves through a link that works for an hour. Any provider works: your own
mail server, Google Workspace, Microsoft 365, Postmark, Amazon SES.

**Certificates.** The mail server's certificate must be for the name in `OSWX_COLLAB_SMTP_HOST` and lead
to one of Mozilla's roots (built into the program, so it works in a container without a certificate
bundle) or to a root in the machine's own trust store. A relay with a certificate from a private authority
works once that authority is installed in the trust store (in the image: copy it to
`/usr/local/share/ca-certificates/` and run `update-ca-certificates` in a derived image, or point
`SSL_CERT_FILE` at a bundle that holds it). There is no setting that turns the check off.

**`emailed: false`.** Sending happens after the invite is stored. An invite's answer says `emailed: true`
only if the mail server took the message within 10 seconds. `false` means it was not confirmed: the mail
server refused it or could not be reached (the reason is in the log, without the address), the server was
already sending `MAX_MAIL_SENDS` emails, or it is **still on its way** (a slow relay). The invite exists
either way and its link is in the answer, which openswx shows.

**Invites are limited**, so that nobody can use the server to mail strangers: an organisation has at most
50 invites emailed an hour and an account 200 a day (past either, the invite is made, not emailed, and the
log says so without the address), and an organisation has at most 1,000 open invites (unused and unexpired;
one more is 409). A password reset request answers 202 for any well-formed request, whether or not there
is such an account and when the request was limited (501 when the server cannot send email).

## S3-compatible storage

Set `OSWX_COLLAB_STORAGE_URL=s3://<bucket>/<prefix>`. **The bucket must exist**; the server never creates
it, and at start it refuses to run until it can write, read, list and delete under the prefix (including
when the store is merely down at that moment: Compose restarts it). A folder and a bucket hold the same
bytes under the same keys, so moving between them is a plain copy (`aws s3 sync`, `rclone`).

- **Permissions** the key needs: `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`,
  `s3:AbortMultipartUpload` on `bucket/prefix/*`, and `s3:ListBucket` on the bucket (it may be limited to
  the prefix). Without `ListBucket`, S3 answers 403 instead of 404 for a missing object, which the server
  treats as an outage.
- **Credentials**: the access key and secret (and `AWS_SESSION_TOKEN` for temporary ones), or, with none
  set, an EC2 instance's own role. ECS task roles and EKS service-account roles (IRSA) are not read: hand
  such credentials over as the three variables.
- **Lifecycle rule**: abort incomplete multipart uploads after a day (AWS:
  `AbortIncompleteMultipartUpload`, `DaysAfterInitiation: 1`; Garage and MinIO have their own). Without it,
  the parts of uploads cut off by a crash are kept (and billed) for ever.
- **Versioning**: leave it off, or add a rule that expires non-current versions. Otherwise deleted
  organisations do not free space and their data is not really gone.
- **Path style**: MinIO and Garage want the bucket in the path, which is the default whenever
  `OSWX_COLLAB_S3_ENDPOINT` is set. AWS gets the bucket in the host name; a bucket with dots in its name on
  AWS needs `OSWX_COLLAB_S3_PATH_STYLE=true`.
- **R2**: endpoint `https://<account>.r2.cloudflarestorage.com`, region `auto`. **Backblaze B2**: endpoint
  `https://s3.<region>.backblazeb2.com`, region as in the endpoint (from their documentation, not tested).
  **Garage** (the Compose file): region `garage`, as in `deploy/garage.toml`.
- Uploads go in parts of 8 MiB (the last part may be a little larger); compressed with zstd.
- An `http://` endpoint is used only when written with `http://`.
- The server's HTTPS clients (S3, and the OAuth providers) trust the machine's trust store as well as
  Mozilla's roots.
- **A bucket deleted while the server runs** is noticed by `/api/ready` within a second, but documents and uploads
  notice only once 30 s have passed since the bucket last answered: until then a missing object reads as
  absent (a change referring to a blob is refused `missing_blob`, an upload fails with 500).

## What the error answers mean

For someone reading the server's logs or a user's report:

- **409 `another request changed the same thing at the same moment; try again`**: PostgreSQL put one
  request behind another (a serialisation conflict or deadlock), or the request waited
  `DATABASE_LOCK_TIMEOUT` for another's row lock. Nothing was written; sending it again works. A few now
  and then is normal; many mean one organisation is very busy.
- **503 `the server is busy; try again`**: nothing was done. No database connection came free in time
  (raise `DATABASE_POOL`), a statement ran out of its 30 s, or one organisation's queue is full: requests
  that change an organisation's data run **one at a time per organisation**, queued in the server without
  holding a database connection, and at most 64 wait for one organisation, none longer than 10 s. Other
  organisations are not held up by it. Also 503: `the request took too long; try again`
  (`REQUEST_TIMEOUT`), a full upload memory, too many large bodies at once, or a full server.
- **500 `server error`**: something unexpected; the log has the cause (a database refusing a duplicate a
  route did not expect, a storage error). Report it.
- **402**, or another 4xx with a `code`: an extension (seat limits, a paid plan) refused; the message says why.
  Every answer but a panic's 500 carries an `x-request-id`, which an extension's log also has: ask for it with a report.
- **429**: a sign-in or OAuth limit (the next paragraph), uploads or exports at once: an account's or organisation's
  uploads at once; one export at a time per account, and `MAX_EXPORTS` organisation exports and as many
  account exports per server. Password reset requests over their limit (5 an hour) still
  answer 202, and nothing is sent.

**Sign-in and OAuth limits.** They are counted in the database (the table `rate_counts`), so every server
on it counts the same and nothing needs forwarding between servers. Each answer is 429 `too many attempts; try
again in a few minutes` with a `Retry-After` header naming the wait in seconds, except C1. A client is its
address (an IPv6 address counts as its /64); a network is its IPv4 /24 or IPv6 /64.

| limit | what is counted | at most |
|---|---|---|
| L1 | sign-ins for one email address from one client | 10 in 10 minutes |
| L2 | sign-ins for one email address, from anywhere | 100 in an hour |
| N1 | failed sign-ins, any account, from one network | 100 in 10 minutes (20 while the alarm is on) |
| C1 | failed sign-ins for one account from networks it has not signed in from | 100 in all (no window) |
| R1 | password reset requests for one email address (with the client, and from anywhere) | 5 in an hour |
| N2 | password reset requests from one network | 20 in an hour |
| O1 | OAuth starts and links from one client | 600 in 10 minutes |

A success clears L1 and L2 for the address (and takes back its count in
N1) and C1 for the account; a sign-in with Google or GitHub to an existing account (the browser's code traded at
`exchange`) is such a success too. A sign-in from a network the account signed in from in the last 90 days (up to
20 networks are remembered) bypasses C1 and does not count in it; L2 is counted there but not enforced (L1 and N1 still apply).
Reset requests over R1 or N2 still answer 202, and nothing is sent. C1 answers 429 `too many failed
sign-ins: reset your password, or sign in from a network you have used before`, **without `Retry-After`**,
as waiting does not end it. The same refusal costs the same time for an address with an account and for one
without. The wait named is exact except at a bucket boundary or across clock skew (see below). If the database
fails while a limit is checked, the request is refused (500, or the error's own status): a limit is never skipped.
`rate_counts` holds only keyed hashes (HMAC-SHA256) of the address, client and network, never the text; likewise
`sign_in_networks`. The key is never stored in the database, so a copy of the database cannot be used to find out
whose address or network is in it by trying the likely ones (there are only 2^24 IPv4 /24s). With
`OSWX_COLLAB_CLUSTER_SECRET` set the key is derived from the secret (HMAC-SHA256 of the secret over
`openswx-collab limits key v1`), so every server of the cluster agrees. Without it (one server) the key is 32
random bytes made at start and kept in memory only, so **counts and known networks start afresh when the
server restarts**: a user's next failed sign-ins from a network the server no longer knows count towards C1
(ceiling 100) until they sign in again. **Changing the cluster secret does the same**, on every server. On a
split server the counts and networks are in the directory, and the key comes from
`OSWX_COLLAB_DIRECTORY_SECRET` instead, which every region must have alike. The
hashes are still personal data (whoever has the key and the database can test a guess): `sign_in_networks` is
kept 90 days and erased with the account. Over a million
rows the alarm turns on and keys not yet counted for L1, L2 and R1 are neither recorded nor enforced.

**The limits are not exact to the attempt.** Each count is kept in buckets of a tenth of its window (60 s
for the 10-minute limits, 360 s for the hourly ones). On PostgreSQL two attempts either side of a bucket
boundary lock different rows and may both pass, and servers whose clocks differ see the boundary at
different times; so a limit can let one attempt more than its maximum through per bucket boundary (or
within the clock skew between servers), never more.

**A password sign-in refused by a limit on the address.** The limits of 100 attempts an hour (L2) and 100
failures (C1) for one email address make guessing from many addresses slow, but they also let someone keep
an account (an admin's too) from signing in with its password, by guessing wrong from many addresses. What
still works:

- **sessions already open** (openswx stays signed in): the limits apply only to signing in;
- **a sign-in with Google or GitHub**, if the account has one linked: it is not counted against the address,
  and when it ends in a session it lifts C1, L2 and the client's L1 for the account and makes the client's
  network known (the provider has vouched for the person, which is as strong as a reset by email);
- **a sign-in from a network the account has used** (in the last 90 days): C1 does not apply there;
- **a password reset**, by email or with `openswx-collab-server reset-password`: L2 and C1 for the account
  are lifted, and so is L1 for the client that completes the reset (the command is not a client of its own
  address, so it lifts L2 and C1 only). Other clients' L1 counts, and N1, cannot be found from the account and
  expire within 10 minutes;
- **waiting**: L1, L2 and N1 count only their window, so the refusals stop an hour at most after the guessing
  stops (C1 has no window: it ends with a reset, a sign-in with a provider, or a sign-in from a known network).

## Leaving

People can delete their own account (their work stays with the organisation, credited to "Deleted
user") and export what the server holds about them. Organisation owners can export everything in the
organisation as a zip, and delete it.

On a split server a deleted account is emptied in the directory at once, and each region removes its
memberships and its copy of the account within about a second (later for a region that cannot reach the
directory). An organisation must still keep an owner; if a deletion slips past that check, its
longest-standing admin is made owner, and one with no admin is left without an owner. An account's export is
gathered from the directory and from each region that holds part of it (see [the protocol](protocol.md)).

**Deletion is two steps.** Deleting a project or an organisation answers at once: one short transaction
marks it, and from then on it is gone for everyone (no query finds it, its open documents are closed, its
name is free, nothing more is written to it). The rows and files are then removed **in the background**, a
chunk at a time, so that other organisations' editing never waits for a large deletion; a server that
stops in the middle goes on after its next start. Until then the space is still used. Something that cannot
be removed (storage refusing, say) is tried again later, with a warning in the log, and holds up nothing
else. A document deleted on its own stays as a marked row with its snapshots (assemblies may still show
what they used).

## Upgrading

New versions may change the database. `serve` upgrades it **before it starts listening**, so a slow
upgrade shows as a server that is not up yet (the health check fails meanwhile); back the database up
before you start a new version. To control when that happens, set `OSWX_COLLAB_AUTO_MIGRATE=false`: the
server then refuses to start on an older database until you run

```
openswx-collab-server migrate      # docker compose -f deploy/docker-compose.rust.yml ... run --rm server openswx-collab-server migrate
openswx-collab-server db-status    # exits 1 on a missing SQLite file or a database written by a newer version
```

A split server has two databases, and `migrate` alone upgrades only the region's: see
[A split server](#a-split-server-regions).

A database written by a newer version is never opened by an older one. An edition with extensions adds its
own migrations, which run in the same places; **a migration holds its locks while it runs**, so on a
database that a running server is using, a long one (an extension adding an index to a big table) stops
writes, live edits included, until it is done. Run `migrate` with the server stopped, or at a quiet time.
Two servers creating an empty database at the same moment fail safely: start one first.

A database from the Python server is not opened (the schema is different), and there is no import:
start the Rust server with a new database.

## Stopping

`serve` stops in order on Ctrl-C, SIGTERM and **SIGHUP** (a hang-up stops it too: it does not reload
anything; run it under systemd, Docker or `nohup`, not in a terminal you close). It stops accepting
connections, lets requests in their handlers finish for up to half of `SHUTDOWN_TIMEOUT`, closes every open
document with its snapshot written, writes out the journal and ends; told a second time, it ends at once.
A server of a cluster first drains for `OSWX_COLLAB_DRAIN_GRACE` seconds (5 unless set; `SHUTDOWN_TIMEOUT`
counts from the end of it), and then hands each document over (snapshot, lease released) before it sends its
clients elsewhere; `docker stop`'s 10 s are not enough for both then, so raise `stop_grace_period` to at
least the grace plus `SHUTDOWN_TIMEOUT` plus 2 s (15 s by default).

While it drains, `GET /api/ready` answers 503 `this server is stopping` at once. **The load balancer must
health-check `/api/ready`** (not `/api/health`, which stays 200) and take a server out of rotation on a 503;
the grace is the time it needs to notice. A balancer that does not check sends clients to a server that
closes them 4410, which they answer by reconnecting, so nothing is lost but they are moved twice.
A server without a cluster secret **does not drain**: it stops as described first, closes its clients
1001 and has no grace.
Nothing acknowledged is lost by a hard stop either: every acknowledged change is in the database first.

On **Windows** the same happens on Ctrl-C and Ctrl-Break, but when the console window is closed, the user
logs off or the system shuts down, Windows gives a process only a few seconds before it ends it, which may
be less than an orderly stop takes: stop the server with Ctrl-C first, or run it as a service with a longer
stop time.

## Several servers

One server per SQLite database: a second server started on it is refused ("another server ... is using this
database"). A server that crashed only delays the next start, by at most `OSWX_COLLAB_NODE_DEAD_AFTER` + 1 s.

Several servers on one PostgreSQL database need `OSWX_COLLAB_CLUSTER_SECRET` and `OSWX_COLLAB_NODE_ADDRESS`
on each, the same `OSWX_COLLAB_NODE_DEAD_AFTER`, and clocks within 1 s of each other. There is one
cluster per database, and never one on SQLite. (On a [split server](#a-split-server-regions) each region is
one cluster.) The database URL of every server must be a direct
connection, or a session-pooled one: `LISTEN` does not work through a transaction pooler such as
PgBouncer's, and the bus would then silently do nothing, leaving only the 30 s recheck. A cluster you
can start from is
`deploy/docker-compose.rust-cluster.yml` (see [Docker Compose](#docker-compose)).

The servers talk to each other over **PgBus**: PostgreSQL's `LISTEN` and `NOTIFY`, on the channel
`oswx_bus` of the database they share (each server holds two more connections for it, one to listen and
one to send, besides the heartbeat's). It carries what one server tells the others: a session or role that
ended (so the connections close at once), who is online in a document, and what a room tells its clients.
It delivers a message **at most once**: a message is not sent if it is over 7,000 bytes, and one that is
lost (a dropped connection, a listener that fell behind) is not repeated. Nothing depends on one message arriving: a
server that notices a gap checks all its sessions and open connections against the database at once, and
every server does it every `OSWX_COLLAB_ACCESS_RECHECK` seconds (30 by default) anyway, so a lost
revocation takes effect within that time at worst. The recheck runs on every server, with or without a
cluster.

- **A server that dies** is taken over: after `OSWX_COLLAB_NODE_DEAD_AFTER` seconds without a heartbeat the
  next server a client reaches takes the document from its last snapshot and the journal, and the client
  resends what was not acknowledged. Clients are back within `dead_after` + 2 s (7 s by default; about 5 s
  was measured with the cluster file on a Raspberry Pi), with nothing acknowledged lost. A client relayed
  through a server to the dead holder is closed 4410 as soon as the holder is no longer in the live set,
  and reconnects.
- **A server that lost its place** (its heartbeat failed for `dead_after` less 2 s on a cluster, so another
  server may hold its documents) closes its documents 4410, opens nothing and answers `/api/ready` 503
  `this server lost its place` until a heartbeat succeeds. On a database that takes one server (SQLite, or
  PostgreSQL without a cluster secret) a slow heartbeat does not do this: only a row that lapsed does,
  because no other server could have taken the documents.
- **A document whose journal fails** (the database could not say whether a change was stored) opens again
  after 100 ms, then 200 ms and so on up to 5 s while it keeps failing, and the delay is forgotten after
  60 s; the clients get 4410 and a document that fails does not hold the others up.
- **Limits are per server**: `max_connections`, `max_connections_per_address` and
  `max_connections_per_user` count each server's own connections, so an account may hold the per-user
  limit on every server. (The sign-in, reset and OAuth limits are shared: they live in the database.)

A client may reach any server (a load balancer needs no stickiness). When the document is open on another
server, the one the client reached **relays** its WebSocket to the holder, and forwards a document restore
(`POST /api/documents/{id}/restore`) the same way. Both need the cluster secret; a server without it
answers as before (4410 `moved` for a WebSocket, 503 `busy` for REST). So:

- `OSWX_COLLAB_NODE_ADDRESS` must be reachable from **every other server** (their private address, not the
  public URL), and the servers must be able to open a connection to it. A server whose address is empty or
  unreachable cannot be relayed to: the clients waiting on it are closed 4410 and reconnect.
- List the servers' private network in `OSWX_COLLAB_TRUSTED_PROXIES`. A relayed connection reaches the
  holder from the relaying server's address; the holder reads the client's real address from a header it
  believes only with the cluster secret, but the per-address connection limit still counts the relaying
  server unless its address is trusted (the relay sends no `X-Forwarded-For`).
- A request a server relayed or forwarded is never passed on again: the receiving server answers 4410 or
  503 `busy` if it no longer holds the document (the next attempt lands on the right server).
- Who is online in documents held by other servers is published on the bus (only with the cluster secret):
  at most once a second per document, every list again every 30 s, retracted when a server stops (best
  effort) and dropped when a server is no longer alive. Past roughly 15,000 occupied documents on one server
  a refresh takes longer than the lists live (256 messages a second, lists last 60 s), and other servers show
  some of its lists intermittently; nothing else is affected.
- The hello (it holds the session token) and the secret are never logged. A relayed client costs the relaying
  server one more connection (its socket to the holder, one more open file; the client's own counts against
  `max_connections` here, and its socket to the holder counts there). With a cluster secret the server
  therefore asks for as many open files as `max_connections`, its reserve and the most document connections
  it takes (`max_connections` less an eighth, and less at least 256) add up to, plus 256, and warns at
  start-up if its limit (`ulimit -n`) is lower.
- A holder whose queue for a document is full stops reading its sockets and so stops answering the relay's
  pings: a relayed client is then closed 4410 after 8 s of silence, where a client connected to the holder
  itself would wait. It reconnects at once. (The relay pings a holder only when nothing has come from it for
  2 s.)
- A node address that starts with `https://` is relayed to over TLS, and the certificate must lead to one of
  Mozilla's roots or to the machine's trust store, as for the mail server; a forwarded restore trusts the
  same roots.
- A forwarded restore that fails before it reached the holder (the holder cannot be reached) is 503 `busy`:
  nothing was done. One that times out or fails after the request was sent is 504 `outcome_unknown`: the
  restore may have been done, so the client should reload the document before it tries again.

## A split server (regions)

One server, or one cluster, needs none of this. A split server keeps the accounts, sessions and sign-in of
everybody in one **directory** database, and each **region's** organisations and documents in a database of its
own, served by the region's own servers at the region's own address. A region is one server, or a cluster as
under [Several servers](#several-servers); no region reads another's database. Every region holds the
directory's credentials, so whoever controls one region's server can reach every account.

**Turning an existing one-database server into a split one is not supported yet.** Start a split server with
new databases. Never point these settings at a database already in use: the server and its commands refuse a
region's database that has accounts of its own, and a directory that has organisations of its own. A database
that was set up with split settings, even only by `migrate` or `region add`, is half of a split server: once
the settings are removed again it is refused for good, and only a backup from before goes back.

### Settings

| Variable | Default | |
|---|---|---|
| `OSWX_COLLAB_DIRECTORY_DATABASE_URL` | | the directory: a `postgres://` URL, the same database for every region; empty: one database. `OSWX_COLLAB_DATABASE_URL` then names this region's database, which must be PostgreSQL too and another database, or another schema (`?options=-csearch_path%3D<schema>`), than the directory's |
| `OSWX_COLLAB_REGION` | | this server's region: a lower-case letter, then at most 31 lower-case letters, digits or `-`. Needed with a directory, refused without one |
| `OSWX_COLLAB_DIRECTORY_SECRET` | | 32 to 256 characters, the same on every server of every region. Needed with a directory, refused without one |
| `OSWX_COLLAB_DIRECTORY_GRACE` | `300` | seconds, 0 to 3600: how long after the directory confirmed a session this server goes on answering it while the directory cannot be reached; 0: no grace beyond the 30 s a session is trusted anyway. **Do not pass it empty:** an empty value is refused (exit 2), so leave the variable out rather than passing it through as `${...:-}` |

The two secrets key different things. `OSWX_COLLAB_DIRECTORY_SECRET` keys the hashes of the sign-in limits and
of the networks accounts sign in from (in the directory, so every region must have the same one; changing it
resets them). `OSWX_COLLAB_CLUSTER_SECRET` is still what the servers of one region share; give each region its
own.

Set `OSWX_COLLAB_PUBLIC_URL` to the region's address (the one given to `region add`): invite links use the
address in the directory, password reset links and OAuth callbacks the `PUBLIC_URL` of the server that made
them. Give each region its own file storage. A server holds up to `OSWX_COLLAB_DATABASE_POOL` + 2 connections
to the directory besides those to its region's database: set the directory's `max_connections` for every
server of every region. Back up the directory and every region's database.

### Setting it up

1. Make the directory database and one database per region.
2. Set the settings above on each region's servers.
3. **Make the server admin first:** `openswx-collab-server create-admin you@example.org`. No server can start
   until its region is added, so nobody can register before you. (On a server with no accounts, the first to
   register becomes the admin.) No `migrate` is needed before it: the command sets up the directory's tables
   itself (with `OSWX_COLLAB_AUTO_MIGRATE=0`, run `migrate --scope all` first).
4. Add every region to the directory, from any server with the settings:

   ```
   openswx-collab-server region add eu --api-base https://eu.collab.example.org --name Europe
   openswx-collab-server region add us --api-base https://us.collab.example.org
   openswx-collab-server region list
   ```

   `--api-base` is `https://host[:port]` (`http://` only for a loopback host), with nothing after it. Running
   `region add` again for a region changes what you name. A server whose region is not listed does not start,
   and one that waits to be restarted starts as soon as it is.
5. **Check `OSWX_COLLAB_REGION` on each server, then start it.** A server's first start claims its new, empty
   database for whichever region of the directory the setting names: given another region's id by mistake, it
   serves as that region, and nothing can notice. To undo that, stop the server before anybody uses it, give it
   a new empty database and the right id, and start it again.

**With Docker Compose** the Compose files do not pass these four settings on: add them in an override file (see
[Docker Compose](#docker-compose)). Put only in `deploy/.env`, they never reach the server, which then starts
with one database and says nothing. Run the commands of steps 3 and 4 with `run`, as `exec` needs a container
that is running:

```
docker compose -f deploy/docker-compose.rust.yml -f deploy/docker-compose.rust-postgres.yml \
  -f deploy/docker-compose.override.yml --env-file deploy/.env \
  run --rm server openswx-collab-server create-admin you@example.org
```

A server refuses to start when the two URLs reach the same database and schema, when either is the other kind,
or when the region's database belongs to another region. `db-status` prints a line for the directory and one
for the region.

`serve` upgrades both databases, as `OSWX_COLLAB_AUTO_MIGRATE` allows. By hand it is
`openswx-collab-server migrate --scope directory|region|all`; without `--scope` only this server's region is
upgraded. Upgrade all regions together: once one server has upgraded the directory, an older server cannot
start against it.

Organisations are made in the region of the server asked, unless the request names another. `region add <id>
--api-base <url> --accepting false` stops new ones in a region. That, and a changed address, take up to a
minute to reach running servers.

### When the directory cannot be reached

`GET /api/ready` stays 200 with `"directory": false`, so that a load balancer does not take servers out and
close the documents open on them. A request that needs the directory is answered 503 `busy`, usually within
10 seconds. The log says the directory does not answer, at most once a minute.

**Goes on:** open documents, with changes saved in the region's database and roles still checked; requests and
new connections with a session this server saw the directory confirm within `OSWX_COLLAB_DIRECTORY_GRACE`
seconds, for what needs only the region (projects, documents, blobs, history, exporting an organisation).

**Stops (503 `busy`; a WebSocket closes 4408, which clients retry):** signing in, registering and signing out;
sessions this server has not seen confirmed, or whose grace is over; the lists of organisations and
`/api/server`; making and deleting organisations; invites (making and accepting); changes to
accounts, including the account commands. Nobody is signed out by it. What happened in other regions (a
sign-out, a disabled or deleted account) reaches this region when the directory is back.

- **An open document stays open for the whole outage**, not only for the grace, even if its account was signed
  out or disabled elsewhere, until its session expires; `disable-account` does not work meanwhile. To cut
  someone off, have an admin remove them from the organisation or the project in this region: roles are still
  checked. That works only while the admin's own session has its grace. After that, only stopping the region's
  servers closes the document, and they cannot start again until the directory is back.
- The grace is per server and in memory. A restart loses it, and **a server cannot start while the directory is
  down**. A server that may have missed a message from its cluster loses it too: it forgets every session, and
  answers them 503 until the directory answers.
- To users a wrong directory password, or a directory database that is not there, looks the same as an outage
  once the server runs. The warning in the log says which it is.
- A sign-out (or password change, or disabling) whose message a server never received, followed by an outage:
  that server still takes the session's requests and new connections for up to the grace. A longer grace rides
  out longer outages and keeps such a session usable longer.

### Watching a split server

`/metrics` has two gauges more. Each is reported by the one server of a region that does that work (0 on the
others). Alert on either when it stays above a few seconds.

- `oswx_collab_directory_index_oldest_seconds`: how long the oldest change of this region's organisations and
  memberships had waited to reach the directory. While it grows, other regions list them as they were. Look
  for: the directory not reachable; a row written by a newer version during a rolling upgrade (the log names
  it: finish the upgrade); a region the directory no longer lists (`region add` it, unless you retired it: see
  [Retiring a region](#retiring-a-region)).
- `oswx_collab_directory_tail_oldest_seconds`: how long the oldest thing that happened to accounts has waited
  to be applied in this region. While it grows, sign-outs, disabled and deleted accounts from elsewhere are
  not applied here (and account events wait for this region's extension). Look for: the directory not
  reachable; an event this version cannot read (the log has its id and kind: upgrade this region).

### Restoring

A directory that is restored from a backup, or fails over to a replica that lags, gives event ids it has given
before. A region that had read them would pass the new events by: sign-outs, disabled and deleted accounts.
So a server whose region has read past the last id the directory has given **does not start**, and one that is
running stops applying the directory's events, says so in the log once a minute and lets
`oswx_collab_directory_tail_oldest_seconds` grow. Do the steps below after **any** restore or failover that lost
writes, on either side, whether or not anything was refused. A server that starts again, or a gauge that is back
at 0, does not mean that it is repaired: once the directory has given enough new ids, nothing looks wrong any
more, and the events in between are lost.

The server's database role reads `directory_events_id_seq`. If another role ran the migrations, give it that
right in the directory: `GRANT SELECT ON SEQUENCE directory_events_id_seq TO <the server's role>;`.

1. Stop the servers of **every** region. (This closes every open document and forgets every cached session.)
   Then **back up every region's database as it is now**: step 4 empties copies of accounts for good.
2. Restore the database. A region added to the directory after its backup has to be added again
   (`region add`).
3. **After restoring the directory** (skip this step for a region's database), have it give ids past what any
   region has read. In each region's database (and schema), note `last_id`:

   ```sql
   SELECT region, last_id FROM directory_cursor;
   ```

   In the directory's database, note the last id it has given:

   ```sql
   SELECT CASE WHEN is_called THEN last_value ELSE last_value - 1 END FROM directory_events_id_seq;
   ```

   Take the largest of all these numbers, add 1, and put it in place of `5001` here, in the directory's
   database. Never give it a smaller number than the directory's own, plus 1:

   ```sql
   ALTER TABLE directory_events ALTER COLUMN id RESTART WITH 5001;
   ```

4. In the database of each affected region (every region after restoring the directory; the restored one
   after restoring a region), have the region ask about every account it holds a copy of:

   ```sql
   INSERT INTO event_outbox (created_at, kind, payload)
   SELECT extract(epoch FROM now()), 'account_region',
          json_build_object('kind', 'account_region', 'user', id)::text
   FROM users;
   ```

5. Start the servers. Each region writes itself down as holding these copies again, and is told what became of
   each account: a changed one is copied anew, and one the directory has deleted, or does not have, is emptied
   as a deleted account is. Wait until `oswx_collab_directory_index_oldest_seconds` and
   `oswx_collab_directory_tail_oldest_seconds` are 0.

**What a restored directory has lost, nothing brings back.** An account made after the backup is gone, and step 4
**empties its copies for good**: its memberships go, and an organisation it alone owned gets another owner or
none. Only the backups of step 1 can undo that. Sessions begun after the backup are gone (sign
in again) and sessions that ended since work again. Accounts deleted or disabled and passwords changed since are
as they were before: do those again. Audit events that had not yet reached a region do not arrive.

**Accounts deleted since the backup** are back in the directory, with their address and password, but a region that
had already emptied its copy never fills it again: such an account can sign in, and cannot create or join an
organisation there. To find them, run this in each region's database:

```sql
SELECT id FROM users WHERE deleted_at IS NOT NULL;
```

and look for those ids in the directory:

```sql
SELECT id, email FROM users WHERE deleted_at IS NULL AND id IN ('<id>', '<id>');
```

Each one found had been deleted. There is no command that deletes an account: stop each with
`openswx-collab-server disable-account <email>`. This cannot find an account that no region had a copy of, or whose
deletion had reached no region before the restore: those are fully back, and their owners have to delete them again.

**What stays behind in the directory's list of organisations.** It is only written when something changes.
By itself the server repairs just this: an organisation the directory holds as still being made is listed, if
its region has it, or removed, if not (`directory.reconcile`, after 10 minutes). The rest stays until the same
thing changes again, and in the other regions only: the region that has an organisation serves it all along.

- After the **directory** is restored: organisations made after the backup are not listed, and later changes to
  them do not add them (a sole owner of one can delete their account). Organisations deleted since are listed
  again. Renames and changes of members or roles since are undone in the lists: someone who joined since is
  missing until their role changes, someone removed since stays listed, and a name is put right when the
  organisation is next renamed.
- After a **region** is restored: organisations made since its backup stay listed and cannot be opened.
  Organisations deleted since are back in the region and not listed. Memberships, roles and names changed since
  are as they were in the region and as they are now in the lists, until changed again. Changes that had not
  reached the directory when the backup was made are sent again, and can put an older name or role in the
  lists.
- Events the directory had already removed (7 days old and read by every region) are not sent again to a
  restored region; step 4 makes up for those about accounts.
- A restored region gives the ids of its own events (`event_outbox`) again. An extension that remembers ids to
  recognise a repeated event has to forget those after the backup, or it takes new events for old ones.

### Retiring a region

The directory keeps each event until every region has read it, so a region that is only switched off holds
back that pruning and the table grows. To retire a region, `us` here:

1. `openswx-collab-server region add us --api-base <its address> --accepting false`, and wait a minute.
2. Have the owners of its organisations delete them. Only an owner can: there is no command for the operator,
   and an organisation without an owner cannot be deleted. In the directory's database,
   `SELECT org_id, name, state FROM org_directory WHERE region = 'us';` should then find nothing (one that was
   half made takes up to 11 minutes to go). Any that are left are lost to their members in step 5.
3. Wait until `oswx_collab_directory_index_oldest_seconds`, `oswx_collab_directory_tail_oldest_seconds` and
   `oswx_collab_outbox_oldest_seconds` are 0 on every server of the region.
4. Stop its servers, and make sure they cannot restart.
5. In the directory's database (and schema):

   ```sql
   BEGIN;
   DELETE FROM region_cursors WHERE region = 'us';
   DELETE FROM account_orgs WHERE org_id IN (SELECT org_id FROM org_directory WHERE region = 'us');
   DELETE FROM org_directory WHERE region = 'us';
   DELETE FROM account_regions WHERE region = 'us';
   DELETE FROM regions WHERE id = 'us';
   COMMIT;
   ```

6. Destroy the region's database, file storage and backups: they still hold names, addresses and history, and
   an account deleted later is never emptied there. Never add the id again with the old database; the same id
   with a new, empty one is fine.

## Seat limits and other extensions

Not in the open server or its image: an edition with extensions (seat limits, billing) is a program of its
own that calls `oswx_serverd::run` with its extensions, or `oswx_serverd::run_with` to add commands of its own
(`crates/server/src/ext.rs`, `crates/serverd/src/lib.rs`). Without one there is no limit. When an extension
refuses something the answer is 402, or another 4xx with a code (see "Refusals by an extension" in
[the protocol](protocol.md)); when it does not answer within 5 s, 409.

What an extension author should know, as the open server keeps it:

- **Hooks are told who acts.** The refusing and notifying hooks (`may_add_member`, `member_added`,
  `member_removed`, `before_org_delete`, `quota`) take a `Context`: the account, the hash of the session (never
  the token), the address, the `User-Agent` (at most 256 characters), the `x-oswx-client` header and the
  request's id. A command line action has the client `cli`. A hook is bounded by `hook_timeout` (5 s): one
  that times out or panics is a refusal (409) when it is asked before the change. A member hook that does so
  after the change is logged and ignored; `on_event` is tried again (below). `on_event` gets the same context
  as `Delivery.ctx`.
- **Events.** An event is stored with the change it is about and then given to `on_event`, **at least once**:
  until it answers `Ok` the same event comes again, with the same `Delivery.id`, and later events wait. The
  stored row holds the request's address and user agent until it is delivered. An extension that returns
  `false` from `wants_events` has no events stored.
- **Events that stay.** Some stored events are never delivered: those no version running here can read, and
  those still waiting when the edition is replaced by the open server or its `wants_events` turns `false`
  (then no job runs, and `oswx_collab_outbox_oldest_seconds` says 0). They hold addresses, even after the
  account is deleted. `DELETE FROM event_outbox`, while no server is running, removes them, and loses those
  events.
- **Routes** come in groups (`ExtRoutes`), each with its own body limit (up to 64 MiB) and time limit
  (1 s to 600 s). They may not set a fallback or repeat a route the server has. A request with a method
  a route does not have gets the server's own 405, which runs outside an extension's layers (a guard, a header). A route
  that must look like a 404 to those not meant to see it (a hidden console, say) needs a fallback of its
  own for the other methods, or the 405 shows that the path exists.
- **Tables.** `AppState::ext_db(scope)` gives SQL access to the extension's own tables on both databases
  (`$1, $2, ...` placeholders): reads, and transactions of its own (`ExtDb::begin`). Migrations are
  `Migration { id, scope, sql }`, the same ids and scopes for SQLite and PostgreSQL, applied after the server's own; the scope (`directory`, `region` or
  `both`) says where the tables belong once regions exist, and today every scope is the one database. A
  released migration is never edited.
- **The bus.** `Everywhere::ext(topic, payload)` tells the extension of every node, itself included. A topic
  is 1 to 64 bytes of `a-z 0-9 _ . -` and a payload at most 4,096 bytes of JSON text, without the zero
  character. Delivery is **at most once**, and at most 64 messages are handled at once on a node: past that a
  message is dropped and the extension's `on_bus_gap` is called, which means "you may have missed messages".
  A payload is **not authenticated**: anyone who can write to the database's notification channel can send
  one. Treat a message as a nudge to look at the database again, never as proof of anything, and poll as the
  backstop.
- **Jobs.** `AppState::jobs().run_once(name, every, job)`, called from `Extensions::start` on every node,
  runs a named job on one node of the cluster at a time (`^[a-z][a-z0-9_.]{0,63}$`, at least 1 s apart).
  The job holds its lease on one node at a time, under an epoch that rises when the holder changes, and a
  node takes it only from one that is not alive or has let it go. Only what the job writes through
  `JobLease::fence` in a transaction is exclusive: a job that must not act twice does its database writes
  that way (open the server's transaction with `state.store.begin()`, call `fence` on it, write through
  `tx.ext()`, then commit; a transaction from `ExtDb::begin` cannot be fenced). Anything else it does (mail, files, bus messages) is **at least once**, because two runs can
  overlap in a failure. How soon another node takes over depends on the servers' clocks agreeing: keep
  them within the allowance under "Several servers" (1 s). A draining or stopping node hands its jobs
  over at once; one that lost its place ends its run.
- **Commands.** `run_with(ext, commands)` adds `ExtCommand`s to the program; `CommandEnv::open` opens the
  database for them. The program exits 0 with the line printed, or 1 with the error.
- **Tests.** The crate feature `testing` of `oswx-server` gives a real server per test
  (`oswx_server::testing`). Never enable it in a release build.

## Limits to know about

- **One node holds a document.** An open document lives in the memory of one server process, which orders
  and stores its changes. Run one process per database: a second server on a SQLite database, or on a
  PostgreSQL database without the cluster settings, is refused at start. With the cluster settings
  several servers share a PostgreSQL database (see [Several servers](#several-servers)): each document is
  still held by one of them, and the others carry its clients to it. Do not put one cluster's servers on
  SQLite, and do not run two clusters on one database (they would share the bus channel).
- **A bus message is at most 7,000 bytes.** A message over it is not sent and the other servers never
  hear it (PostgreSQL's own limit is 8,000). Only a `notify`, a frame for the clients of a document, could
  get there (its frame is sent encoded, so a frame over about 5,000 bytes is not carried), and the one
  frame that can be long, `reference.update`, is split into messages that fit. The messages that keep
  access right (revocations) are small, and the recheck backstops them.
- **A relay can be closed once for nothing.** A relay to a server that has only just registered again
  (its row lapsed, or it restarted, and it came back) can be closed 4410 once; the client's reconnect
  heals it.
- **A holder that stays alive but stops serving one document** (its heartbeat goes on while one room is
  stuck) is not detected, and nothing moves that document to another server. Restart that server.
- **Locks are in memory.** A restart releases them; edits are never lost, because every accepted change
  is in the database before it is acknowledged.
- **Deleted documents stay in the database** (marked deleted) with their snapshots; deleted projects and
  organisations are removed in the background (above). A deleted assembly no longer counts as using its
  parts.

## The Python server (0.1.x)

`deploy/Dockerfile`, `deploy/docker-compose.yml` and `deploy/docker-compose.build.yml` run the Python
server, which speaks protocol 1 and serves openswx 0.4. They stay until openswx's client speaks version 2
(the Python server is retired in a later release). Its settings are the subset above that it had. Differences that matter to an operator: it reads
`OSWX_COLLAB_MAX_BLOB_UPLOADS` (the Rust server refuses to start with it), it has none of the
connection, upload-memory, request-time, metrics and log settings, and its database is not readable by
the Rust server. It does **not** read `OSWX_COLLAB_TRUSTED_PROXIES`: the line in its Compose file takes
effect only with the Rust server. It believes `X-Forwarded-For` only from `127.0.0.1` (as uvicorn does),
so behind the Compose network's gateway every client shares the gateway's address for its sign-in
limit. `tools/check_deploy.py` checks its files; `tools/check_deploy_rust.py` checks the Rust
ones.
