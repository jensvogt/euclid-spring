# euclid-spring-boot-starter

![Release](https://img.shields.io/github/v/release/jensvogt/euclid-spring)
![Downloads](https://img.shields.io/github/downloads/jensvogt/euclid-spring/total)
![License](https://img.shields.io/github/license/jensvogt/euclid-spring)
![Language](https://img.shields.io/github/languages/top/jensvogt/euclid-spring)
![CI](https://img.shields.io/github/actions/workflow/status/jensvogt/euclid-spring/build.yml)

Spring Boot auto-configuration for [euclid-jdk](https://github.com/jensvogt/euclid-jdk), the Java
client library for the [Euclid](https://github.com/jensvogt/euclid) access and SQS APIs. Adds an
auto-configured `EuclidEqs`, `EuclidEsm`, `EuclidEes` and `EuclidEns` beans, and annotations for
declaring handlers: `@QueueListener` for the messages of a queue, `@TopicListener` for the messages
published to a topic, and `@BucketListener` for a bucket's object events.

Requires Java 25 and Spring Boot 4.

## Installation

```xml
<dependency>
    <groupId>io.github.jensvogt</groupId>
    <artifactId>euclid-spring-boot-starter</artifactId>
    <version>0.1.3</version>
</dependency>
```

## Configuration

```properties
euclid.base-url=https://euclid.example.com
euclid.username=jens
euclid.password=secret
# optional, the namespace to make active for the session; unscoped when unset
euclid.namespace=development
# optional, defaults to /etc/euclid/euclid_cert.crt if readable
euclid.ca-cert-path=
```

This logs in once (see `EuclidEam#login()` in euclid-jdk) and exposes that session's `EuclidEqs`,
`EuclidEsm`, `EuclidEes` and `EuclidEns` clients as beans, injectable like any other Spring bean.

`euclid.namespace` is applied at login, so every namespace-scoped call those clients make is
restricted to it. It is worth setting as soon as more than one namespace exists: an unscoped
session resolving a bucket or queue *by name* has nothing to tell two of the same name apart with.

As with any Spring Boot property these bind from the environment, so `EUCLID_BASE_URL`,
`EUCLID_USERNAME`, `EUCLID_PASSWORD` and `EUCLID_NAMESPACE` work without naming them in a file.
Prefer that to writing `euclid.username=${EUCLID_USERNAME}` in your own YAML: configuration
properties binding leaves an unresolvable placeholder as its literal text rather than failing, so a
missing or misspelled variable is sent to the server as the string `${EUCLID_USERNAME}` and comes
back as `401 Invalid credentials` instead of saying what was wrong.

### Applications euclid deploys

An application started by euclid itself (EAP) is configured entirely from the environment the
manager gives it, and needs no properties file. It authenticates in one of two ways, neither of
which involves a password:

| The application runs as | euclid provides | How it authenticates |
| --- | --- | --- |
| a named user who may log in | `EUCLID_ACCESS_KEY_ID`, `EUCLID_SECRET_ACCESS_KEY` | signed requests (SigV4) |
| a technical principal | `EUCLID_CREDENTIALS_FILE` | the bearer token in that file |

A technical principal — the `app-<id>` identity euclid creates for the application — has no
password and is given no access key, so the token file is the only thing it can present. The file
is JSON, mode `0600`, and holds the token together with the identity it names:

```json
{"token":"…","expiresAt":"2026-09-02T12:00:00Z","userId":"app-file-copy",
 "accountId":"000000000000","region":"eu-central-1","endpoint":"https://localhost:5566"}
```

The starter picks whichever is present, preferring the access key, and falls back to
`euclid.username`/`euclid.password` only when there is neither. Set `euclid.credentials-file`
yourself to point at such a file outside euclid; otherwise leave all of this alone.

The token expires - an hour by default (`euclid.modules.eap.credentials-ttl-seconds` on the server),
with euclid rewriting the file at half that - so the clients do not keep the one they started with.
Each takes its token from the file per request (`TokenRefreshable` in euclid-jdk), and the file is
re-read whenever its modification time changes, which is exactly when euclid renames a new one into
place. A process that runs for weeks keeps working without restarting or rebuilding its beans. If
the file becomes unreadable the last good token stays in use and a warning is logged, since a token
with time left on it is better than an application that stops.

## `@QueueListener`

```java
@Component
public class OrderEvents {

    @QueueListener("orders")
    public void onMessage(String body) {
        // handle the message body
    }
}
```

The queue name is resolved to its ERN at startup via `EuclidEqs#getQueueErn`. Handler methods may
take a `String` (the message body), a `de.jensvogt.euclid.dto.eqs.model.Message` (the full
envelope), or a type of their own, which the body is deserialized into as JSON. Messages are deleted
from the queue after the handler returns, unless `autoDelete = false`:

```java
@QueueListener(value = "orders", maxMessages = 5, waitTime = 10, autoDelete = false)
public void onMessage(Message message) {
    ...
}
```

`waitTime` defaults to zero, which is short polling: every receive comes straight back, and the
listener waits between polls of an empty queue itself, starting at 100 ms and doubling up to two
seconds. A queue with messages is polled again at once. A message sent to an idle queue is therefore
picked up within about two seconds.

A `waitTime` above zero makes it a long poll, where EQS holds the receive open until a message
arrives or the wait runs out. That picks up messages without delay, but every waiting receive
occupies one of the EQS instance's worker threads for the whole wait. With enough listeners waiting,
no thread is left for the sends that fill the queues, and those start to time out. Use it only where
the latency matters.

## `@TopicListener`

```java
@Component
public class OrderBroadcasts {

    @TopicListener("order-events")
    public void onMessage(String body) {
        // handle the published message
    }
}
```

A topic is not read directly — it fans out to the queues subscribed to it, and that is the only
delivery ENS has. So at startup the container resolves the topic's ERN via `EuclidEns#getTopicErn`,
creates the delivery queue if it does not exist yet, subscribes it to the topic unless a
subscription to that queue is already registered, and from then on receives from that queue exactly
as `@QueueListener` does — websocket wake-up included. Handler methods take the same parameters as a
queue listener: a `String`, a `Message`, or a type of their own.

The queue is what decides fan-out, so it defaults to one per handler,
`<spring.application.name>-<topic>-<method>`. Two instances of one application therefore share a
queue and split the messages between them, while two handlers — or two applications — each subscribe
their own queue and so each receive every message, which is the point of publishing to a topic.
Name it explicitly to share one deliberately, or to receive from a queue somebody else subscribed:

```java
@TopicListener(value = "order-events", queue = "order-audit", maxMessages = 5, waitTime = 10, autoDelete = false)
public void onMessage(Message message) {
    ...
}
```

## `@BucketListener`

```java
@Component
public class InvoiceUploads {

    @BucketListener("invoices")
    public void onObject(Event event) {
        // event.eventType() is esm.object.created / .updated / .deleted,
        // event.payload() carries key, ern, size, contentType and md5Sum
    }
}
```

At startup the container gives the listener a queue of its own, subscribes that queue to the
bucket's object events — filtered by `eventTypes`, `prefix` and `directories` — and receives from it
exactly as `@QueueListener` does, websocket wake-up included. The server applies the filters as it
publishes, so only matching events are ever put in the queue.

Handler methods may take an `Event` (the envelope: event type, the id of this delivery, how many
times it has been delivered, and the notification as a payload map), a `Map<String, Object>`, or a
type of their own, which the notification is converted into naming only the fields it cares about:

```java
public record UploadedObject(String key, long size, String contentType) {
}

@BucketListener(value = "invoices", prefix = "reports/", eventTypes = "esm.object.created")
public void onReport(UploadedObject object) {
    ...
}
```

`prefix` restricts delivery to keys starting with it, and `directories = true` additionally
delivers the zero-byte directory markers an FTP `MKD` leaves behind, which are filtered out by
default.

### The delivery queue

The queue belongs to one run of the application: it is created at startup, named
`<spring.application.name>-<bucket>-<method>-<run id>`, and deleted along with its subscription when
the context closes. A queue left behind by a run that was killed before it could do that is deleted
by the next run's sweep, once its owner has stopped refreshing the heartbeat tag it stamps on its
own queue.

Two things follow from the queue being per-run. Events published while no instance is running are
not kept — there is no queue to keep them in. And every running instance has its own queue, so each
receives every event rather than the instances sharing the work between them.

```java
@BucketListener(value = "invoices", queue = "invoice-import",
                maxMessages = 5, waitTime = 10, visibilityTimeout = 60, concurrency = 4)
public void onObject(Event event) {
    ...
}
```

A handler that throws leaves its event in the queue, to be delivered again once the
`visibilityTimeout` expires.

### Retries and the dead letter queue

A message that keeps failing is not redelivered forever: after `maxRetries` deliveries EQS moves it
to the listener's dead letter queue, `<queue>-dlqueue`. `@TopicListener` and `@BucketListener` take
`maxRetries` (1 to 1000), and `euclid.listener.max-retries` sets it for every listener that does not
set its own:

```properties
euclid.listener.max-retries=5
```

Left unset in both places, a queue the listener creates allows 3 deliveries, and a queue that
already exists keeps whatever limit it has — so a limit set by hand (EQS `set-queue-max-retries`)
is not undone by the next restart. Once set, it is applied
on every start to a queue that already exists, too: a topic listener's queue, or a shared bucket
listener's. A server too old to change the limit leaves it as it was, with a warning in the log.

## Threading

Each listener runs `concurrency` polling threads of its own, started when the context is refreshed
and stopped when it closes. They are virtual threads: a poller spends its life parked in a long
poll, which is what a virtual thread costs least to do.

Each thread runs its own loop — receive a batch of up to `maxMessages`, hand the batch to the
handler **one message at a time**, receive again. So a batch is never processed in parallel;
parallelism comes only from having more than one thread, each fetching its own batch. With one
thread and a handler taking a second, a batch of ten takes ten seconds and nothing else is fetched
meanwhile.

`concurrency` defaults to 1, and `euclid.listener.concurrency` changes that for every listener that
does not set its own:

```properties
euclid.listener.concurrency=4
```

One is the default deliberately. A listener's threads are not a pool it borrows from — each is
dedicated to that listener for the life of the application and polls its queue the whole time, so
a higher default multiplies the requests made against EQS by every listener in every application,
busy or idle. One thread also keeps a queue's messages being handled in the order they
arrived, which more than one cannot promise.

### Stopping

When the application shuts down - a redeploy, or euclid scaling the pool down - the container stops
fetching at once, but lets a handler that is already running finish, for up to
`euclid.listener.shutdown-grace` (15 seconds by default):

```properties
euclid.listener.shutdown-grace=15s
```

Only a handler that outlasts it is interrupted. Interrupting at once, as earlier versions did, cut
off whatever the handler was in the middle of - a database transaction lost its connection while
Spring closed the pool under it. Keep the value below what euclid's worker gives a process between
SIGTERM and SIGKILL (`euclid.worker.stop-grace-seconds`, 20 by default), or the process is killed
before the grace is up. A message whose handler did not get to start, or was interrupted, is not
lost: it is deleted only after its handler returns, so it is delivered again once its lease expires.

Raise it when a handler blocks long enough that the queue grows while one thread works, and check
that `visibilityTimeout` still comfortably exceeds `maxMessages` × handler time — otherwise the tail
of a batch loses its lease and is delivered again while it is still being handled.

Threads are named `euclid-<queue|topic|bucket>-<n>`, so a thread dump says which listener is busy.
