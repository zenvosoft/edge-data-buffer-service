# Edge Data Buffer Service

Stands between machines and the systems that need their data. Records are written to disk before a
machine gets its answer, wait there while the network or the receiver is down, and are sent in order
afterwards. Every record is accounted for: delivered, waiting, refused, or listed as lost with the cause.

**Status:** compiled with Go 1.27.5 and checked on Windows on 22 December 2026 by an automated run
through its pages, forms and API with test data, and by unit tests that cover outages, refused records, a full
buffer, damaged files, restarts and two buffers in a chain. It was not tested with real machines, over a
real mobile line, or by cutting the power of a computer. It has not been used in production.

## Features

- **Safe before the answer.** Records are appended to checked files (CRC-32C for each line) and flushed to
  the disk. Only then does the source get its answer, so it knows what it may forget.
- **Repeats and gaps.** Sources can number their records. Repeated records are skipped, missing numbers are
  listed, and late records close their gap. A source that starts its numbers again is noticed, not swallowed.
- **Three ways in:** a JSON API, a plain text protocol over TCP for simple devices, and files that somebody
  carries from a machine without a network.
- **Three ways out:** HTTP POST with JSON, files with one record per line, or fetched and acknowledged through the API.
  Each stream can go to several destinations, and each destination has its own position.
- **After an outage** high priority streams go first. A limit for the records per second protects a
  weak line or database.
- **One bad record stops nothing.** If the receiver refuses a request, the buffer halves it until the
  record is found, sets that record aside for a decision and goes on.
- **A full buffer follows your rules:** each stream either deletes its oldest records or refuses new ones, and
  less important data makes room for more important data.
- **Replay** of delivered records, for example after the receiver was restored from an old backup.
- **Outage planner:** how much space an outage of a given length needs, and how long it takes to catch up.
- **Buffers in a chain:** a buffer in the cell can send to a buffer of the site. Gaps on the way are found.
- Dashboard with alarms, planned pauses, outage list, reports by day, CSV exports and a status address for
  your monitoring system.

<!-- included -->
## Included in the application

- Setup page that creates the first administrator with a one-time code from the console
- Users with four roles, password change and an administrator page to manage them
- API tokens with their own role, which can be revoked at any time
- Audit trail of changes, with who, when and what
- Download of a backup of all records from the browser
- Pages that adapt to phones, tablets and wide screens, and a print layout
- One program file with all pages inside: no database server, no Node.js, no Docker, no third-party packages
<!-- /included -->

## Run

Needs Go 1.24 or later. There are no other dependencies.

    go run .

Open http://127.0.0.1:8043. On the first start, the console prints a setup code for creating the
administrator.

| Variable | Default | Purpose |
| --- | --- | --- |
| `ADDR` | `127.0.0.1:8043` | Address to listen on. Use `0.0.0.0:8043` to reach it from other computers. The line port uses the same host |
| `DATA_DIR` | `data` | Folder for settings and accounts |
| `SPOOL_DIR` | `data/spool` | Folder for the records. Put it on an industrial SSD, not on an SD card |
| `EXPORT_DIR` | `data/export` | Folder for file destinations, with one folder for each |
| `TLS_CERT`, `TLS_KEY` | empty | Certificate files for HTTPS |
| `COOKIE_SECURE` | empty | Set to `true` behind an HTTPS proxy |

Run the unit tests with `go test ./...`

## Set up

1. Settings: give the buffer a name and the space it may use. The name cannot change after the first record.
2. Add a stream for each source. Decide on priority and on what happens when the buffer is full.
3. Add a destination and choose its streams.
4. Create an API token with the role of a technician for the sources, and send the first records.
5. After a day, open the outage planner and check that the space is enough for your longest expected outage.

Install the buffer close to the machines, on their side of the connection that fails.

## Rules and formulas

- Records of a stream get the numbers 1, 2, 3 and so on in the buffer. For each destination:
  taken over = delivered + waiting + lost or skipped + refused.
- Complete = received ÷ (received + numbers the source skipped).
- Time until full = (space − waiting data) ÷ average inflow of the last 24 hours.
- Time to catch up = backlog ÷ (records accepted per hour − new records per hour).
- After a failure the next attempt comes after 5 seconds, then twice as long each time, up to 5 minutes.
- The answers 400, 409, 413 and 422 mean that the content is refused. If more records in a row are refused than
  the setting allows, the receiver counts as faulty and nothing more is set aside. All other errors are tried again.
- When the space is used up: first, delivered records that are kept for a replay are deleted. Then streams that allow it lose
  their oldest records, lowest priority first, but never for less important data. If that is not
  enough, new records are refused with status 503 and the source has to keep them.
- Space is freed in files of about 4 MB. Records are deleted only when every destination of the stream is past them.

<!-- pages -->
## Pages

| Page | Address | Lowest role |
|---|---|---|
| Dashboard | `/dashboard` | Viewer |
| Streams | `/streams` | Viewer |
| Destinations | `/destinations` | Viewer |
| Refused records | `/rejects` | Viewer |
| Missing records | `/losses` | Viewer |
| Outages | `/outages` | Viewer |
| Outage planner | `/planner` | Viewer |
| Load a file | `/import` | Technician |
| Reports | `/reports` | Viewer |
| Settings | `/settings` | Automation engineer |
| Users | `/admin/users` | Administrator |
| API tokens | `/admin/tokens` | Administrator |
| Audit trail | `/admin/audit` | Administrator |
| Download backup | `/admin/backup` | Administrator |
| Public start page | `/` | none |
| Health check | `/healthz` | none |
<!-- /pages -->

## Roles

| Role | Can do |
| --- | --- |
| Viewer | Read everything, including the records |
| Technician | Also pause and resume, send now, load files, download waiting records, explain gaps, accept new numbering |
| Automation engineer | Also manage streams, destinations and settings, replay, skip, and decide on refused records |
| Administrator | Also manage users, API tokens, the audit trail and backups |

## API

An administrator creates tokens under "API tokens". Sources and collecting systems need a technician token.

    BASE=http://127.0.0.1:8043/api/v1
    AUTH="Authorization: Bearer TOKEN"

    # store records; the answer comes when they are on the disk
    curl -X POST $BASE/ingest -H "$AUTH" -d '{"stream":"PRESS-1","records":[
      {"seq":101,"at":"2026-12-22T06:00:00Z","data":{"force":41.2}},
      {"seq":102,"at":"2026-12-22T06:00:01Z","data":{"force":41.5}}]}'
    # {"stream":"PRESS-1","accepted":2,"duplicates":0,"missing":0,"last_seq":102}

    # where to go on after a restart of the source
    curl -H "$AUTH" "$BASE/position?stream=PRESS-1"

    # fetch and acknowledge; records are given again until they are acknowledged
    curl -H "$AUTH" "$BASE/records?destination=HIST&stream=PRESS-1&limit=500"
    curl -X POST $BASE/ack -H "$AUTH" -d '{"destination":"HIST","stream":"PRESS-1","through":500}'

    # state and alarms for a monitoring system
    curl -H "$AUTH" "$BASE/status"

`seq` and `at` are optional. Without `seq` the buffer cannot find repeats or gaps. If a source counts from 1 after
each start, it sends a new name in `run` each time, such as `"run":"2026-12-22T05:58"`. Repeat a request without
fear if the answer did not arrive. Status 422 means that the request will never be accepted, 503 that it should be sent again later.

An HTTP destination gets this body. Any answer from 200, 201, 202 and 204 counts as delivered.

    {"buffer":"EDGE-1","stream":"PRESS-1","first":1,"last":2,"late":false,"records":[
      {"n":1,"seq":101,"at":"2026-12-22T06:00:00Z","received":"2026-12-22T06:00:00.4Z","data":{"force":41.2}}, ...]}

A record can arrive twice, after a lost answer or a replay. Store the highest `n` for each stream and
ignore lower ones, unless `late` is true: then it is a single record that was sent again by hand.

To send to another buffer, use its address `/api/v1/receive` and the header `Authorization` with the value `Bearer TOKEN`.

### Text lines over TCP

Turn on the line port in the settings. The first line is `AUTH` and a token. Each further line has a stream, a number, a time
and data, separated by one space. A dash stands for no number, or for the time of arrival. Data can be JSON or text.

    AUTH TOKEN
    OK
    PRESS-1 103 2026-12-22T06:00:02Z {"force":40.9}
    OK 103
    PRESS-1@boot-7 1 - 41.0
    OK 1

`OK` means stored, `NO` that the line is wrong, `WAIT` that the buffer has no room and the line must be sent again
later. The connection is not encrypted, so use it only inside the machine network.

<!-- endpoints -->
### All API endpoints

| Method | Address | Lowest role |
|---|---|---|
| POST | `/api/v1/ingest` | Technician |
| POST | `/api/v1/receive` | Technician |
| GET | `/api/v1/position` | Viewer |
| GET | `/api/v1/records` | Technician |
| POST | `/api/v1/ack` | Technician |
| GET | `/api/v1/status` | Viewer |
<!-- /endpoints -->

## Limits

- It takes records from programs and devices that send them. It does not read PLCs, OPC UA or MQTT itself.
- "On the disk" is what the operating system reports after a flush. A disk that lies about it can still lose data when the power fails.
- One computer keeps one copy. If its disk dies, the waiting records are gone. Use mirrored disks where that matters.
- The backup from the browser holds settings and accounts, not the waiting records. Copy the `SPOOL_DIR` folder while the program is stopped.
- Delivery is at least once, not exactly once.
- Each request from a source needs a disk flush. Send records in groups rather than one by one if there are many.
- Alarms are shown on the dashboard and in the status address. The program sends no emails or messages.
- The header value of a destination is stored readable in the data folder and in backups. Protect both.
- This is a path for data. Do not use it for control, interlocks or safety functions.

<!-- zenvosoft -->
## Data and security

- Data is stored in the data folder. Every change is written to disk before it is confirmed, and replayed after a crash.
- Passwords are stored as salted PBKDF2-SHA256 hashes with 600,000 rounds. API tokens are stored as hashes only.
- Sign-in is blocked for a few minutes after repeated wrong passwords, and sessions end after 12 hours.
- Forms are protected against cross-site requests, and pages are sent with a content security policy.
- The server listens on this computer only until you change `ADDR`. Turn on HTTPS before you use it over a network.
- To restore the records, save the backup as `snapshot.json` in an empty data folder and start the application. Files that the application keeps outside its records, where it has any, must be copied separately.

## Project layout

    main.go                 settings and start
    internal/domain/        records, business rules and calculations
    internal/handlers/      pages, forms, CSV exports and JSON API
    internal/platform/      storage, sign-in, audit trail and web server
    ui/templates/           HTML pages
    ui/static/              styles

Build one program file with `go build -trimpath -o bin/ .`

## About Zenvosoft

[Zenvosoft](https://www.zenvosoft.com) provides engineering and technology services for small and medium
businesses, with 20+ years of experience in software, automation and IT projects. We start with the work
your team does today, agree on a measurable result, and hand over code and documentation your team can maintain.

**What we do**

- [AI engineering](https://www.zenvosoft.com/services/ai-solutions)
- [Factory automation](https://www.zenvosoft.com/services/factory-automation)
- [Custom software](https://www.zenvosoft.com/services/custom-software-development)
- [Business automation](https://www.zenvosoft.com/services/business-process-automation)
- [Cloud and DevOps](https://www.zenvosoft.com/services/cloud-devops)
- [Data and analytics](https://www.zenvosoft.com/services/data-engineering-analytics)
- [Managed IT and security](https://www.zenvosoft.com/services/managed-it-cybersecurity)
- [Digital platforms](https://www.zenvosoft.com/services/commerce-digital-platforms)
- [SEO, technical SEO and AEO](https://www.zenvosoft.com/services/seo-technical-seo-aeo)

## Contact

Do you want this application adapted to your site, connected to your machines or ERP, or installed for you?

- Contact page: https://www.zenvosoft.com/contact
- Email: [hello@zenvosoft.com](mailto:hello@zenvosoft.com)
- Website: https://www.zenvosoft.com

## Contributors

Designed, written and maintained by **Zenvosoft**.

Copyright 2026 Zenvosoft.
<!-- /zenvosoft -->
