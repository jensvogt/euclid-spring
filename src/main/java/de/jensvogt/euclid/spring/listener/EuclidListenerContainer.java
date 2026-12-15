package de.jensvogt.euclid.spring.listener;

import de.jensvogt.euclid.dto.ees.model.Event;
import de.jensvogt.euclid.dto.ens.model.Subscription;
import de.jensvogt.euclid.dto.eqs.model.Message;
import de.jensvogt.euclid.exception.EuclidServiceException;
import de.jensvogt.euclid.dto.com.Variant;
import de.jensvogt.euclid.dto.eqs.model.Queue;
import de.jensvogt.euclid.dto.emo.Metric;
import de.jensvogt.euclid.module.eap.EuclidEap;
import de.jensvogt.euclid.module.emo.EuclidEmo;
import de.jensvogt.euclid.module.ens.EuclidEns;
import de.jensvogt.euclid.module.eqs.EuclidEqs;
import de.jensvogt.euclid.module.esm.EuclidEsm;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.SmartLifecycle;
import org.springframework.util.StringUtils;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Polls Euclid on behalf of {@code @QueueListener}-, {@code @TopicListener}- and
 * {@code @BucketListener}-annotated methods registered by the matching bean post processors,
 * dispatching what arrives to their handler and removing it afterward - deleting the message for a
 * queue listener, acknowledging the event for a bucket listener - unless that is turned off.
 *
 * <p>They poll different things. A queue listener receives the messages of one EQS queue. A topic
 * listener receives from the queue it subscribes to an ENS topic, since fanning out to queues is
 * the only delivery a topic has. A bucket listener receives from a queue of its own, which it
 * subscribes to a bucket's object events and takes down again when the context closes - so all
 * three are a queue poll once they have started.
 *
 * <p>Starts {@code concurrency} polling threads per registration when the Spring context is
 * refreshed, and stops them all on context close. Each thread runs a loop of its own: receive a
 * batch, hand the batch to the handler one message at a time, receive again. Messages are
 * therefore handled in parallel only across threads, never within a batch.
 */
public class EuclidListenerContainer implements SmartLifecycle {

    private static final Log logger = LogFactory.getLog(EuclidListenerContainer.class);

    /** Message attribute the event type is read from, when the server sets one. */
    private static final String EVENT_TYPE_ATTRIBUTE = "eventType";

    /** Tag a bucket listener stamps on its queue to say the run that owns it is still alive. */
    private static final String HEARTBEAT_TAG = "euclid.listener.heartbeat";

    /** How often that tag is refreshed. */
    private static final long HEARTBEAT_SECONDS = 60;

    /**
     * How long a queue may go without a heartbeat before a sweep treats it as abandoned. Several
     * missed beats rather than one, so a slow tag write or a paused process is not mistaken for a
     * dead one.
     */
    private static final long HEARTBEAT_STALE_SECONDS = 300;

    /** How many queues one sweep looks at - far more than an application has listeners. */
    private static final long SWEEP_PAGE_SIZE = 200;

    /**
     * Suffix of the dead letter queue a listener's queue redrives into.
     *
     * <p>Deliberately without the run id that a bucket listener's own queue carries. A dead letter
     * queue that belonged to one run would be swept away with it, taking the failures it exists to
     * preserve - and the run that produced them is exactly the one that is no longer there to ask.
     * One per listener, outliving every run of it.
     *
     * <p>Without a dead letter queue EQS has nowhere to put a message that keeps failing, and the
     * check that would move it is skipped entirely: a poison message is redelivered for ever. Seen
     * on a parsing queue as a message with {@code receivedCount} of 19 against a
     * {@code maxReceiveCount} of 3.
     *
     * <p>Spelled {@code -dlqueue} rather than {@code -dlq} to match what applications on this
     * installation already name theirs - {@code ftp-file-distribution-onix-queue} beside
     * {@code ftp-file-distribution-onix-dlqueue}, and eight more pairs like it. A framework that
     * invents its own spelling for a thing the applications around it already name consistently
     * makes every listing need reading twice.
     */
    private static final String DLQ_SUFFIX = "-dlqueue";

    /** The status EQS refuses a receive on a stopped queue with. */
    private static final int HTTP_CONFLICT = 409;

    /**
     * How long a listener waits before asking again while its queue is stopped.
     *
     * <p>Short enough that starting the queue again feels immediate to whoever did it, long enough
     * that a queue left stopped is not a stream of requests. Nothing is polled to discover the
     * change - the next receive succeeding is what says the queue is back.
     */
    private static final Duration QUEUE_STOPPED_RETRY = Duration.ofSeconds(5);

    /**
     * How long a listener that could not start waits before trying again, doubling up to
     * {@link #STARTUP_RETRY_MAX}.
     *
     * <p>Retried at all because giving up is silent. A listener that cannot resolve its queue at
     * startup used to log once and never poll, while the process stayed up and reported itself
     * healthy - so nothing restarted it. Seen when euclid restarted overnight and relaunched its
     * applications half a minute before ESM was back: the parser came up without its bucket
     * listener, and 360,382 Vollmeldungen waited in its queue for a day and a half with nothing
     * receiving them.
     */
    private static final Duration STARTUP_RETRY_INITIAL = Duration.ofSeconds(1);

    /**
     * The longest wait between two attempts to start a listener. Short enough that one whose
     * modules come back starts within half a minute, long enough that one which never will - a
     * queue name nobody created - is a line in the log every half minute rather than a stream.
     */
    private static final Duration STARTUP_RETRY_MAX = Duration.ofSeconds(30);

    /**
     * How long a poller waits after a poll fails for any reason other than a stopped queue,
     * doubling up to {@link #POLL_RETRY_MAX} while the failures continue and starting over once a
     * poll succeeds.
     */
    private static final Duration POLL_RETRY_INITIAL = Duration.ofSeconds(1);

    /**
     * The longest wait between two failed polls. Shorter than {@link #STARTUP_RETRY_MAX}: a
     * listener that was running is one whose modules are expected back - a restart, a moment of
     * load - and it should be consuming again within seconds of them answering.
     */
    private static final Duration POLL_RETRY_MAX = Duration.ofSeconds(10);

    /**
     * How long a short-polling listener waits after a poll that found its queue empty, doubling up
     * to {@link #IDLE_POLL_MAX} while the queue stays empty and starting over as soon as a poll
     * returns messages.
     *
     * <p>A short poll ({@code waitTime} of zero) comes straight back, so without a wait here every
     * idle listener would ask EQS as fast as it answers. The wait is the client's rather than the
     * server's on purpose: a long poll holds one of the EQS instance's few worker threads for its
     * whole duration, and with enough consumers waiting there is no thread left for the sends that
     * would fill their queues - which is how a plain send-message came to time out.
     */
    private static final Duration IDLE_POLL_INITIAL = Duration.ofMillis(100);

    /**
     * The longest wait between two polls of an empty queue, and so the longest a message sent to
     * an idle queue waits before it is picked up. Kept short because that is latency every first
     * message after a quiet spell pays; one cheap counter read per listener thread every two
     * seconds is what it costs.
     */
    private static final Duration IDLE_POLL_MAX = Duration.ofSeconds(2);

    /** Queue settings a delivery queue is created with, beyond its visibility timeout. */
    private static final long DEFAULT_MAX_RETRIES = 3;
    private static final long DEFAULT_MAX_MESSAGE_LENGTH = 1024 * 1024;

    /**
     * The two a bucket listener names itself, and a topic listener - whose queue is not per-run
     * and has no annotation to take them from - does not. Same values {@code createQueue(name)}
     * would have applied.
     */
    private static final long DEFAULT_VISIBILITY_SECONDS = 30;
    private static final String DEFAULT_PRIORITY = "MEDIUM";


    private final ObjectProvider<EuclidEqs> euclidSqsProvider;
    private final ObjectProvider<EuclidEsm> euclidEsmProvider;
    private final ObjectProvider<EuclidEns> euclidEnsProvider;
    private final ObjectProvider<JsonMapper> objectMapperProvider;

    private final ObjectProvider<EuclidEmo> euclidEmoProvider;

    /**
     * The client the autoscaler's own copy of the load figures goes through.
     *
     * <p>Separate from {@link #euclidEmoProvider} on purpose. EMO aggregates into five-minute
     * buckets before anything can read them, which is right for a graph and five minutes too slow
     * for a control loop - so the same numbers go both ways: to EMO for the history, and to EAP for
     * the autoscaler, which reads them from the instance record within a reconcile.
     */
    private final ObjectProvider<EuclidEap> euclidEapProvider;

    /**
     * Nanoseconds this process has spent inside listener handlers since the last report.
     *
     * <p>Summed across every listener thread, so it exceeds wall-clock time whenever more than one
     * handler runs at once - which is the point: it is measured against the concurrency the
     * listeners were sized for, not against the clock.
     */
    private final AtomicLong busyNanos = new AtomicLong();

    /**
     * Handlers running right now: incremented when one is entered and decremented when it returns,
     * however it returns.
     *
     * <p>Reported to EAP alongside the load, where it means "do not stop me". Utilisation cannot
     * say that: it is an average over the last window, so an instance that picked up a long message
     * two seconds ago reports almost nothing and reads as idle - and scale-down stops exactly the
     * instance that is part-way through something. The work in flight is then abandoned, comes back
     * when its lease expires, and is done again by whoever is running next, which is the cycle this
     * number exists to break.
     *
     * <p>Distinct from {@link #busyNanos} on purpose. That one is how much work was done and is
     * reset every window; this one is how much is underway and is a gauge - what it says now is the
     * whole answer.
     */
    private final AtomicLong activeHandlers = new AtomicLong();

    /**
     * The last count each polled queue gave, and the queues whose count is currently failing - see
     * backlog().
     */
    private final Map<String, Long> lastCounts = new ConcurrentHashMap<>();
    private final Set<String> uncountable = ConcurrentHashMap.newKeySet();

    /**
     * The threads polling a queue, and of those the ones running a handler right now. stop()
     * interrupts the first kind and waits for the second - see there.
     */
    private final Set<Thread> pollers = ConcurrentHashMap.newKeySet();
    private final Set<Thread> handling = ConcurrentHashMap.newKeySet();

    /**
     * How long stop() waits for handlers already running to finish before interrupting them. Just
     * under what euclid's worker gives a process between SIGTERM and SIGKILL (20 s), so they finish
     * rather than being killed. Set from {@code euclid.listener.shutdown-grace}.
     */
    private volatile Duration shutdownGrace = Duration.ofSeconds(15);

    /**
     * Whether the last attempt to report load to EAP failed, so the first failure of a run can be
     * logged loudly and the ones after it quietly.
     */
    private final AtomicBoolean loadReportFailed = new AtomicBoolean(false);

    /**
     * The same for the metrics push to EMO, kept apart from {@link #loadReportFailed} because the
     * two fail for different reasons and cost different things - one blinds the autoscaler, the
     * other leaves a gap in a graph. One flag for both would have reported whichever failed first
     * and gone quiet about the other.
     */
    private final AtomicBoolean metricsPushFailed = new AtomicBoolean(false);

    /**
     * Every queue this process is polling, however, its listener arrived at one - named outright,
     * subscribed to a topic, or created for a bucket's object events. Recorded where they are all
     * the same thing (a queue being polled) rather than per listener type, so a listener kind
     * added later is covered without anyone remembering to.
     */
    private final Set<String> polledQueueErns = ConcurrentHashMap.newKeySet();

    /**
     * When the current measurement window began, so utilisation is a fraction of elapsed capacity
     * rather than of an assumed interval.
     */
    private final AtomicLong windowStartNanos = new AtomicLong(System.nanoTime());

    private EuclidEqs euclidSqs;

    /**
     * The same EQS client, marked as internal traffic, for the calls this container makes about
     * the system rather than on behalf of a listener: reading a queue's depth to report it, and
     * keeping a bucket delivery queue's heartbeat fresh. Both poll every few seconds, and counted
     * as load they would hold EQS awake for as long as this application runs.
     */
    private EuclidEqs euclidSqsInternal;
    private EuclidEsm euclidEsm;
    private EuclidEns euclidEns;
    private JsonMapper jsonMapper;
    private ObjectMapper payloadMapper;

    /**
     * The queue and subscription each bucket listener created, so stop() can take them down again.
     * Written from the thread that prepared the listener and read by whichever thread shuts the
     * context down, hence a concurrent map.
     */
    private final Map<String, BucketDelivery> bucketDeliveries = new ConcurrentHashMap<>();

    private final List<QueueRegistration> queueRegistrations = new ArrayList<>();
    private final List<TopicRegistration> topicRegistrations = new ArrayList<>();
    private final List<BucketRegistration> bucketRegistrations = new ArrayList<>();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private ExecutorService executor;

    /**
     * Refreshes the heartbeat tag of every bucket listener's queue; created only if there is a
     * bucket listener to keep alive.
     */
    private ScheduledExecutorService heartbeats;

    /**
     * Identifies this run, so the queue a bucket listener creates belongs to it alone - which is
     * what makes deleting that queue on shutdown safe, and what lets another run recognise the
     * queues a crashed one left behind.
     */
    private final String runId = UUID.randomUUID().toString().substring(0, 8);

    /**
     * How long {@link #stop()} lets handlers that are already running finish before interrupting
     * them.
     *
     * @param shutdownGrace the grace; zero interrupts at once, as every version before this did
     */
    public void setShutdownGrace(Duration shutdownGrace) {
        this.shutdownGrace = shutdownGrace == null || shutdownGrace.isNegative() ? Duration.ZERO : shutdownGrace;
    }

    public EuclidListenerContainer(ObjectProvider<EuclidEqs> euclidSqsProvider,
                                   ObjectProvider<EuclidEsm> euclidEsmProvider,
                                   ObjectProvider<EuclidEns> euclidEnsProvider,
                                   ObjectProvider<EuclidEmo> euclidEmoProvider,
                                   ObjectProvider<EuclidEap> euclidEapProvider,
                                   ObjectProvider<JsonMapper> objectMapperProvider) {
        this.euclidSqsProvider = euclidSqsProvider;
        this.euclidEsmProvider = euclidEsmProvider;
        this.euclidEnsProvider = euclidEnsProvider;
        this.euclidEmoProvider = euclidEmoProvider;
        this.euclidEapProvider = euclidEapProvider;
        this.objectMapperProvider = objectMapperProvider;
    }

    /**
     * Takes every client as a provider and resolves none of them here, so that constructing the
     * container - which the bean post processors do while the context is still starting up - logs
     * nobody in and opens nothing. {@link #start()} resolves what the registered listeners
     * actually need, once the context is refreshed.
     */
    public void register(Object bean, Method method, String queueName, long maxMessages, long waitTime,
                          boolean autoDelete, int concurrency) {
        method.setAccessible(true);
        queueRegistrations.add(new QueueRegistration(bean, method, queueName, maxMessages, waitTime, autoDelete,
                concurrency));
    }

    /**
     * Registers a handler for the messages published to {@code topicName}, delivered through
     * {@code queueName} - the queue this listener subscribes to the topic.
     */
    public void registerTopic(Object bean, Method method, String topicName, String queueName, long maxMessages,
                              long waitTime, boolean autoDelete, int concurrency) {
        registerTopic(bean, method, topicName, queueName, maxMessages, waitTime, autoDelete, concurrency, 0);
    }

    /**
     * As {@link #registerTopic(Object, Method, String, String, long, long, boolean, int)}, with the
     * delivery queue's {@code maxReceiveCount}.
     *
     * @param maxRetries deliveries before a message is dead-lettered, 1 to 1000; zero leaves an
     *                   existing queue's limit alone and gives a new one the default of 3
     */
    public void registerTopic(Object bean, Method method, String topicName, String queueName, long maxMessages,
                              long waitTime, boolean autoDelete, int concurrency, int maxRetries) {
        method.setAccessible(true);
        topicRegistrations.add(new TopicRegistration(bean, method, topicName, queueName, maxMessages, waitTime,
                autoDelete, concurrency, maxRetries));
    }

    /**
     * Registers a handler for the object events of {@code bucketName} that match the filters,
     * delivered through a queue of this listener's own.
     */
    public void registerBucket(Object bean, Method method, String queueName, String bucketName, String prefix,
                               boolean directories, List<String> eventTypes, long maxMessages, long waitTime,
                               long visibilityTimeout, boolean autoDelete, int concurrency, boolean shared) {
        registerBucket(bean, method, queueName, bucketName, prefix, directories, eventTypes, maxMessages, waitTime,
                visibilityTimeout, autoDelete, concurrency, shared, 0);
    }

    /**
     * As {@link #registerBucket(Object, Method, String, String, String, boolean, List, long, long, long,
     * boolean, int, boolean)}, with the delivery queue's {@code maxReceiveCount}.
     *
     * @param maxRetries deliveries before an event is dead-lettered, 1 to 1000; zero leaves an
     *                   existing shared queue's limit alone and gives a new queue the default of 3
     */
    public void registerBucket(Object bean, Method method, String queueName, String bucketName, String prefix,
                               boolean directories, List<String> eventTypes, long maxMessages, long waitTime,
                               long visibilityTimeout, boolean autoDelete, int concurrency, boolean shared,
                               int maxRetries) {
        method.setAccessible(true);
        bucketRegistrations.add(new BucketRegistration(bean, method, queueName, bucketName, prefix, directories,
                eventTypes, maxMessages, waitTime, visibilityTimeout, autoDelete, concurrency, shared, maxRetries));
    }

    /**
     * Holds the JVM open for as long as listeners are running.
     *
     * <p>The pollers used to be non-daemon platform threads and kept it open by existing. Virtual
     * threads are always daemon, so an application whose only work is consuming would now reach
     * the end of main() and exit with its listeners still running. One thread that does nothing
     * but wait is what buys that back.
     */
    private Thread keepAlive;

    /**
     * Released by {@link #stop()}, which is the only thing {@link #keepAlive} is waiting for.
     */
    private CountDownLatch stopped;

    @Override
    public void start() {
        int listeners = concurrencySum(queueRegistrations) + concurrencySum(topicRegistrations) + concurrencySum(bucketRegistrations);
        if (listeners == 0 || !running.compareAndSet(false, true)) {
            return;
        }
        resolveClients();
        startUtilisationReporting();
        // One virtual thread per poller rather than a pool of platform threads. Every one of
        // them spends its life parked in a long poll, which is what a virtual thread costs least
        // to do, so what a listener's concurrency really costs is the requests it parks against
        // EQS - not the threads it holds here.
        executor = Executors.newVirtualThreadPerTaskExecutor();
        startKeepAlive();
        for (QueueRegistration registration : queueRegistrations) {
            startQueueListener(registration);
        }
        for (TopicRegistration registration : topicRegistrations) {
            startTopicListener(registration);
        }
        for (BucketRegistration registration : bucketRegistrations) {
            startBucketListener(registration);
        }
    }

    private void startKeepAlive() {
        stopped = new CountDownLatch(1);
        keepAlive = new Thread(() -> {
            try {
                stopped.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "euclid-listener-keepalive");
        keepAlive.setDaemon(false);
        keepAlive.start();
    }

    /**
     * How many threads the executor must hold for one kind of registration: each registration's
     * own {@code concurrency}, floored at one so a stray non-positive value cannot leave a listener
     * with no thread at all.
     */
    private static int concurrencySum(List<? extends HasConcurrency> registrations) {
        return registrations.stream().mapToInt(registration -> Math.max(1, registration.concurrency())).sum();
    }

    /**
     * Gives a bucket listener a queue of its own, subscribes that queue to the bucket's object
     * events, and then receives from it exactly as a queue listener does.
     *
     * <p>The queue belongs to this run alone - its name carries a per-run id - which is what makes
     * both ends of its life simple: nothing else is receiving from it, so it can be deleted
     * outright on shutdown, and a queue left behind by a run that never got to do that is
     * recognisable to the next one. Delivery is the server's business from then on; the filters
     * ride on the subscription, so only the matching events are ever put in.
     */
    private void startBucketListener(BucketRegistration registration) {
        executor.submit(() -> {
            // Retried as a whole: openBucketDelivery is safe to repeat, since creating a queue that
            // is already there returns it and ESM keys a subscription on source, type and target.
            String queueErn = untilStarted(registration, "subscribe to", () -> {
                String bucketErn = euclidEsm.getBucketErn(registration.bucketName()).ern();
                sweepOrphanedQueues(registration, bucketErn);
                return openBucketDelivery(registration, bucketErn);
            });
            if (queueErn != null) {
                poll(registration, queueErn);
            }
        });
    }

    /**
     * Runs the step a listener needs before it can poll - resolving its queue, subscribing it -
     * until it succeeds or this container stops, waiting longer after each failure.
     *
     * <p>Run on the listener's own thread, never on the one calling {@link #start()}: a listener
     * waiting for euclid to come back must not hold up the application context, nor every other
     * listener behind it. {@link #stop()} interrupts the wait like it interrupts a poll.
     *
     * <p>The first failure is logged with its stack trace and the ones after it without, so a
     * listener that cannot start is visible in the log for as long as it cannot - not just once,
     * at startup, where the next restart scrolls it away.
     *
     * @param action what the step does, as the log line says it - "subscribe to", "resolve"
     * @return the ERN of the queue to poll, or {@code null} if the container stopped first
     */
    private String untilStarted(MessageRegistration registration, String action, StartupStep step) {
        long delayMillis = STARTUP_RETRY_INITIAL.toMillis();
        for (int attempt = 1; running.get() && !Thread.currentThread().isInterrupted(); attempt++) {
            try {
                String ern = step.run();
                if (attempt > 1) {
                    logger.info("Listener for " + registration.describe() + " started after " + attempt + " attempts");
                }
                return ern;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            } catch (Exception e) {
                if (!running.get() || Thread.currentThread().isInterrupted()) {
                    return null;
                }
                String text = "Could not " + action + " " + registration.describe() + ", retrying in "
                              + delayMillis / 1000 + "s";
                if (attempt == 1) {
                    logger.warn(text, e);
                } else {
                    logger.warn(text + ": " + e.getMessage());
                }
                sleepQuietly(delayMillis);
                delayMillis = Math.min(delayMillis * 2, STARTUP_RETRY_MAX.toMillis());
            }
        }
        return null;
    }

    /** What {@link #untilStarted} retries: one attempt at getting a listener the queue it polls. */
    @FunctionalInterface
    private interface StartupStep {

        String run() throws Exception;
    }

    /**
     * Polls {@code ern} with the registration's concurrency. The calling thread becomes the first
     * of the pollers, so the executor holds exactly the concurrency() threads start() sized it for.
     */
    private void poll(MessageRegistration registration, String ern) {
        for (int i = 1; i < Math.max(1, registration.concurrency()); i++) {
            final int index = i;
            executor.submit(() -> pollMessages(registration, ern, index));
        }
        pollMessages(registration, ern, 0);
    }

    /**
     * Creates this run's delivery queue and subscribes it to the bucket, filtered.
     *
     * @return the ERN of the queue to receive from
     */
    private String openBucketDelivery(BucketRegistration registration, String bucketErn) throws Exception {

        // One queue for the listener, competed for by every instance - see BucketListener#shared.
        // Nothing here is per run, which is the point: the queue is found by name on the next
        // start, so it outlives the run and keeps what arrived while nothing was listening.
        if (registration.shared()) return openSharedBucketDelivery(registration, bucketErn);

        String queueName = registration.queueName() + "-" + runId;

        // The visibility timeout is the queue's, not the message's: it is what gives a handler
        // that dies mid-work its event back rather than losing it. The dead letter queue is where
        // it stops getting it back: after maxRetries deliveries the message is moved there instead
        // of being handed to the handler that has already failed on it. A fresh queue per run, so
        // the limit it is created with is the limit it has - nothing to apply afterwards.
        String queueErn = euclidSqs.createQueue(queueName, registration.visibilityTimeout(),
                createdMaxRetries(registration.maxRetries()), DEFAULT_MAX_MESSAGE_LENGTH,
                registration.queueName() + DLQ_SUFFIX, 0, DEFAULT_PRIORITY, true).ern();
        touchHeartbeat(queueErn);

        String subscriptionErn = euclidEsm.subscribe(bucketErn, "SQS", queueErn, registration.eventTypes(),
                registration.prefix(), registration.directories()).ern();
        bucketDeliveries.put(queueName, new BucketDelivery(queueErn, subscriptionErn));
        scheduleHeartbeat(queueErn);

        logger.info("Listening for " + registration.describe() + " on queue '" + queueName + "'");
        return queueErn;
    }

    /**
     * Opens the one queue every instance of this listener shares.
     *
     * <p>Nothing here is per run. The queue is named after the listener alone, found again by name
     * on the next start, and subscribed to the bucket once - so instances compete for what arrives
     * rather than each getting a copy, and what arrives while nothing is running is still there
     * when something is.
     *
     * <p>No heartbeat, and nothing here for the sweep to find. The heartbeat exists to tell "this
     * queue's owner crashed" from "its owner is running", a question a queue with no single owner
     * does not raise. The sweep still runs before this - it is how the per-run queues of an earlier
     * arrangement get cleared away - but it lists the prefix {@code <queueName>-} and this queue is
     * {@code <queueName>} exactly, so it is out of reach by construction rather than by a check
     * somebody has to remember.
     *
     * <p>Creating and subscribing are both safe to race. {@code createQueue} on an existing name
     * returns the queue that is there, and ESM keys a subscription on source, type and target - so
     * sixteen instances starting together end with one queue and one subscription between them.
     */
    private String openSharedBucketDelivery(BucketRegistration registration, String bucketErn) throws Exception {

        String queueName = registration.queueName();

        String queueErn = euclidSqs.createQueue(queueName, registration.visibilityTimeout(),
                createdMaxRetries(registration.maxRetries()), DEFAULT_MAX_MESSAGE_LENGTH, queueName + DLQ_SUFFIX, 0,
                DEFAULT_PRIORITY, true).ern();
        // createQueue on a name that exists returns that queue as it is, so a limit changed since
        // the queue was first made would otherwise never reach it.
        applyMaxRetries(registration, queueName, queueErn);

        euclidEsm.subscribe(bucketErn, "SQS", queueErn, registration.eventTypes(),
                registration.prefix(), registration.directories());

        // Deliberately not recorded in bucketDeliveries: that map is what closeBucketDeliveries()
        // tears down on shutdown, and tearing this one down would take the queue out from under
        // every other instance still reading it - and with it everything waiting in it.
        logger.info("Listening for " + registration.describe() + " on shared queue '" + queueName + "'");
        return queueErn;
    }

    /**
     * Deletes the queues an earlier run of this same listener left behind.
     *
     * <p>A queue is only deleted when its heartbeat tag has gone stale, because "left behind by a
     * crash" and "belonging to an instance running right now" look identical from the outside
     * otherwise - both are queues of this application, this bucket and this method, with a
     * different run id. The heartbeat is what separates them, and being generous about how stale
     * is stale costs only a queue that outlives its process by a few minutes, where being wrong
     * the other way would delete a live listener's deliveries.
     */
    private void sweepOrphanedQueues(BucketRegistration registration, String bucketErn) {
        try {
            String queuePrefix = registration.queueName() + "-";
            // Asking for internal queues, because these are internal queues. A delivery queue is
            // created with that flag so it stays out of listings people read, which also keeps it
            // out of this one unless it is asked for - and a sweep that cannot see the queues it
            // is sweeping deletes nothing at all.
            List<Queue> queues = euclidSqs.listQueues(queuePrefix, SWEEP_PAGE_SIZE, 0, "name", "asc", true).queues();
            Instant stale = Instant.now().minusSeconds(HEARTBEAT_STALE_SECONDS);
            Set<String> keptQueueErns = new HashSet<>();
            for (Queue queue : queues == null ? List.<Queue>of() : queues) {
                // The dead letter queue shares this prefix and never carries a heartbeat, so it
                // would look abandoned within minutes - and deleting it would throw away the
                // failures somebody is going to come looking for. It belongs to the listener, not
                // to a run of it.
                if (queue.name() != null && queue.name().endsWith(DLQ_SUFFIX)) {
                    if (queue.ern() != null) keptQueueErns.add(queue.ern());
                    continue;
                }
                if (queue.name() == null || queue.name().endsWith("-" + runId) || !isStale(queue, stale)) {
                    if (queue.ern() != null) {
                        keptQueueErns.add(queue.ern());
                    }
                    continue;
                }
                // Caught per queue, not once around the whole sweep. One queue that cannot be
                // deleted - the permission was missing, somebody deleted it underneath us, the
                // server was busy - used to abort the loop and take the subscription cleanup below
                // with it, so nothing was ever swept again and the debris only grew. Observed on a
                // development installation as 62 abandoned queues holding 11,946 messages, the
                // oldest three days old, several of them already unsubscribed - which is the state
                // this shape produces and no other.
                try {
                    euclidSqs.deleteQueue(queue.ern());
                    logger.info("Deleted queue '" + queue.name() + "', left behind by an earlier run of "
                            + registration.describe());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Exception e) {
                    // Kept, so the subscription that feeds it is kept too: a subscription removed
                    // while its queue survives leaves a queue nothing drains and nothing fills,
                    // which is worse than leaving both and trying again next time.
                    keptQueueErns.add(queue.ern());
                    logger.warn("Could not delete queue '" + queue.name() + "' left behind by "
                            + registration.describe() + ", leaving it and its subscription in place", e);
                }
            }
            sweepOrphanedSubscriptions(registration, bucketErn, queuePrefix, keptQueueErns);
        } catch (Exception e) {
            // A sweep that fails costs a queue nobody drains, not a listener: the one being
            // started has its own and works regardless.
            logger.warn("Could not sweep queues left behind by " + registration.describe(), e);
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Removes the bucket subscriptions that deliver into queues which no longer exist.
     *
     * <p>Deleting the queue is not enough: the subscription is what the server fans an event out
     * to, so one left pointing at a deleted queue makes every upload into this bucket produce a
     * "target queue not found" and a little wasted work, for ever. Since a subscription outlives
     * the process that made it and its ERN is only known to that process, an abandoned one can be
     * recognised only from the outside - by the queue it names being gone.
     *
     * <p>Scoped to this listener's own queues, by name: a bucket may be subscribed by other
     * applications whose queues are none of this one's business. Deletions made by the sweep above
     * are covered too, since those queues are gone by the time this runs.
     */
    private void sweepOrphanedSubscriptions(BucketRegistration registration, String bucketErn,
                                            String queuePrefix, Set<String> keptQueueErns)
            throws IOException, InterruptedException {
        List<de.jensvogt.euclid.dto.esm.model.Subscription> subscriptions =
                euclidEsm.listSubscriptions(bucketErn).subscriptions();
        if (subscriptions == null) {
            return;
        }
        for (de.jensvogt.euclid.dto.esm.model.Subscription subscription : subscriptions) {
            String targetErn = subscription.targetErn();
            if (targetErn == null || keptQueueErns.contains(targetErn)) {
                continue;
            }
            String queueName = targetErn.substring(targetErn.lastIndexOf(':') + 1);
            if (!queueName.startsWith(queuePrefix) || queueName.endsWith("-" + runId)) {
                continue;
            }
            euclidEsm.unsubscribe(subscription.ern());
            logger.info("Deleted subscription of queue '" + queueName + "', left behind by an earlier run of "
                    + registration.describe());
        }
    }

    /**
     * Whether a queue's owner has stopped saying it is alive - or never said so, in which case the
     * queue's own age decides, so one abandoned between being created and its first heartbeat is
     * swept too.
     */
    private static boolean isStale(Queue queue, Instant stale) {
        String beat = queue.tags() == null ? null : queue.tags().get(HEARTBEAT_TAG);
        String timestamp = StringUtils.hasText(beat) ? beat : queue.created();
        if (!StringUtils.hasText(timestamp)) {
            return false;
        }
        try {
            return Instant.parse(timestamp).isBefore(stale);
        } catch (DateTimeParseException e) {
            // Unreadable is not evidence of death, and deleting on a timestamp this cannot parse
            // would be the one failure here that loses another listener's events.
            return false;
        }
    }

    /**
     * Says this run is still alive, often enough that {@link #HEARTBEAT_STALE_SECONDS} is several
     * missed beats rather than one.
     */
    private void scheduleHeartbeat(String queueErn) {
        ensureScheduler();
        heartbeats.scheduleWithFixedDelay(() -> touchHeartbeat(queueErn),
                HEARTBEAT_SECONDS, HEARTBEAT_SECONDS, TimeUnit.SECONDS);
    }

    private void touchHeartbeat(String queueErn) {
        try {
            // add-queue-tag, which creates the tag or overwrites it. This was set-queue-tag, which
            // only changes a tag that already exists - and nothing ever created this one, so every
            // heartbeat of every listener was refused with 404 and no queue ever carried one. The
            // sweep then judged each queue by its creation date instead, and any per-run queue older
            // than HEARTBEAT_STALE_SECONDS looked abandoned: a second instance of the listener, or
            // the next start, deleted queues that were still being read.
            euclidSqsInternal.addQueueTag(queueErn, HEARTBEAT_TAG, Instant.now().toString());
            heartbeatFailed.remove(queueErn);
        } catch (Exception e) {
            // A warning the first time and a debug line after that. Debug alone is how the 404 above
            // went unnoticed for as long as it did; a warning every minute would bury everything else.
            if (heartbeatFailed.add(queueErn)) {
                logger.warn("Could not refresh the heartbeat of queue " + queueErn
                        + " - while it stays missing, another run's sweep may take the queue for abandoned", e);
            } else {
                logger.debug("Could not refresh the heartbeat of queue " + queueErn, e);
            }
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Queues whose last heartbeat failed, so a failure is reported once rather than every minute.
     */
    private final Set<String> heartbeatFailed = ConcurrentHashMap.newKeySet();

        /**
     * How often utilisation is reported, in seconds.
     *
     * <p>Matched to the autoscaler's own reconcile cadence: reporting faster gives it nothing to
     * act on sooner, and reporting much slower would let a burst come and go between two samples.
     */
    private static final long UTILISATION_PERIOD_SECONDS = 15;

    /**
     * How many reporting ticks pass between backlog readings.
     *
     * <p>Utilisation is free - a counter this process already keeps - but backlog is a call to EQS
     * for every queue this process polls, and every instance of an application polls the same
     * queues. Twenty instances of a listener with ten queues is two hundred calls a tick, for ten
     * numbers.
     *
     * <p>Reading it less often costs nothing that matters: EMO accumulates whatever arrives into
     * five-minute buckets before the autoscaler can see any of it, so a queue depth sampled every
     * fifteen seconds and one sampled every minute reach it as the same row.
     */
    private static final int BACKLOG_EVERY_N_TICKS = 4;

    /**
     * Counts reporting ticks, so backlog can be read on some of them and not others.
     */
    private final AtomicLong loadTicks = new AtomicLong();

    /**
     * The last backlog reading, reported again on the ticks that do not take a new one - a gauge
     * that vanished between samples would read as "no work waiting" rather than "not asked".
     */
    private final AtomicLong lastBacklog = new AtomicLong();

    /**
     * Reports how hard this instance is working, so the autoscaler can act on it.
     *
     * <p>Only when running as a euclid application: {@code EUCLID_INSTANCE_ID} is set by the
     * manager for the process it started, and without it there is no instance for a measurement to
     * be about - a listener running on a developer's laptop has nothing to scale.
     */
    private void startUtilisationReporting() {

        final String instanceId = System.getenv("EUCLID_INSTANCE_ID");
        final String applicationId = System.getenv("EUCLID_APPLICATION_ID");
        if (instanceId == null || instanceId.isBlank()) {
            // Said out loud, not at debug. This fires once, so it cannot become noise - and when
            // load reporting is silently absent, this is the line that explains why. An
            // application deployed through euclid always has this set; a process started by hand
            // never does, and for that one it is genuinely just information.
            logger.info("Not reporting load: EUCLID_INSTANCE_ID is not set, so this process was not started by euclid "
                                + "as an application instance and there is no instance for a measurement to be about");
            return;
        }

        // Resolved once, and neither is required. EAP carries the report the autoscaler acts on;
        // EMO carries the same numbers for the graphs. Missing EAP is the one worth a warning -
        // without it the pool never grows - where missing EMO costs history and nothing else.
        //
        // Both were behind one EuclidEmo check before, so an application wired without that bean
        // reported nothing to either, including to the road that would have worked.
        final EuclidEap euclidEap = euclidEapProvider.getIfAvailable();
        final EuclidEmo euclidEmo = euclidEmoProvider.getIfAvailable();
        if (euclidEap == null && euclidEmo == null) {
            // A warning rather than information: this process *is* a euclid application instance,
            // so load reporting was meant to happen and something is wrong with the wiring.
            logger.warn("Not reporting load for instance " + instanceId + ": neither a EuclidEap nor a EuclidEmo bean "
                                + "is available, so the autoscaler will see nothing from this instance");
            return;
        }
        if (euclidEap == null) {
            logger.warn("No EuclidEap bean is available, so instance " + instanceId + " reports only to EMO: the "
                                + "autoscaler reads the instance record, not the metrics store, and will not see it");
        }

        final int capacity = concurrencySum(queueRegistrations) + concurrencySum(topicRegistrations)
                             + concurrencySum(bucketRegistrations);
        ensureScheduler();
        heartbeats.scheduleAtFixedRate(
                () -> reportOnce(euclidEap, euclidEmo, instanceId, applicationId, capacity),
                UTILISATION_PERIOD_SECONDS, UTILISATION_PERIOD_SECONDS, TimeUnit.SECONDS);

        logger.info("Reporting load for instance "+instanceId+" every "+UTILISATION_PERIOD_SECONDS+"s, capacity "+capacity+" concurrent handlers");
    }

    /**
     * One reporting tick: measures the window just ended and sends it both ways.
     *
     * <p>Package-private rather than inlined in the scheduled task so that it can be driven
     * directly. Reporting only starts when {@code EUCLID_INSTANCE_ID} is in the environment, which
     * a test cannot arrange for itself, so as a lambda this was unreachable - which is how the two
     * sends came to share a try block with the essential one second, and nothing noticed.
     *
     * @param euclidEap     client the load report goes through, or {@code null} for none
     * @param euclidEmo     client the metrics push goes through, or {@code null} for none
     * @param instanceId    this instance, from {@code EUCLID_INSTANCE_ID}
     * @param applicationId the application, or {@code null} when it is not in the environment
     * @param capacity      concurrent handlers this process is sized for, which utilisation is
     *                      measured against
     */
    void reportOnce(EuclidEap euclidEap, EuclidEmo euclidEmo, String instanceId, String applicationId, int capacity) {
        try {
            long now = System.nanoTime();
            long windowStart = windowStartNanos.getAndSet(now);
            long busy = busyNanos.getAndSet(0);
            long elapsed = now - windowStart;
            if (elapsed <= 0 || capacity <= 0) {
                return;
            }

            // Against capacity, not the clock: a listener sized for eight concurrent handlers with
            // four of them running is half loaded, not fully. Dividing by elapsed alone would
            // report 400% and make every multi-threaded listener look saturated the moment two
            // messages arrived together.
            double utilisation = 100.0 * busy / ((double) elapsed * capacity);

            // Utilisation alone cannot tell "working through a burst, nearly done" from "cannot
            // keep up": both read as busy. The depth of what is still waiting is the other half,
            // and this process is the only party that knows which queues those are - a bucket
            // listener's delivery queue is created at runtime and named after this run.
            double reported = Math.min(100.0, utilisation);
            double backlog = currentBacklog();

            // EAP first, and the two are sent independently. They used to share a try block with
            // the EMO push above the EAP report, so anything that failed the push took the report
            // with it - and the one that failed was the push: emo:push-metrics was not in the
            // built-in "application" role, so every tick ended in a 403 before it reached the line
            // the autoscaler depends on. The warning even said the autoscaler would not see this
            // instance, which was true, and not for the reason it named.
            //
            // Order matters for the same reason: if one of them is going to fail, it should be the
            // one that only costs a gap in a graph.
            reportLoadToEap(euclidEap, instanceId, applicationId, reported, backlog);

            // An interrupt is this process shutting down, not a failed report - nothing else to do
            // on this tick.
            if (Thread.currentThread().isInterrupted()) {
                return;
            }

            pushMetricsToEmo(euclidEmo, instanceId, applicationId, reported, backlog);

        } catch (Exception e) {
            // Never fatal: the listeners are the point of this process, and reporting that cannot
            // get through must not stop them - an exception escaping here would also kill the
            // scheduled task and cost every report after it. Both roads handle their own failures,
            // so anything arriving here is the measurement itself having gone wrong.
            logger.debug("Load reporting tick failed", e);
        }
    }

    /**
     * Reports this instance's load to EAP, which is what the autoscaler acts on.
     *
     * <p>Straight onto the instance record the manager reads on its next reconcile - where EMO
     * holds a sample until its averaging bucket closes, five minutes as shipped, so a pool driven
     * from there is always scaling for the load before last.
     *
     * <p>Failures are swallowed after being logged: a report that does not arrive costs
     * responsiveness, and an exception escaping here would kill the scheduled task and cost every
     * report after it too. The first failure of a run is said out loud - a reporter that never
     * succeeds looks exactly like one that was never started - and the ones after it drop to debug
     * so a broken endpoint cannot fill the log.
     *
     * @param euclidEap     client to report through, or {@code null} when no bean is available
     * @param instanceId    this instance, from {@code EUCLID_INSTANCE_ID}
     * @param applicationId the application, or {@code null} when it is not in the environment
     * @param utilisation   how busy this instance is, 0-100
     * @param backlog       how much work is waiting across the queues it polls
     */
    private void reportLoadToEap(EuclidEap euclidEap, String instanceId, String applicationId,
                                 double utilisation, double backlog) {
        if (euclidEap == null) {
            return;
        }
        try {
            // The handler count goes with them, and is the one figure of the three that is read as
            // an instruction rather than as a measurement: scale-down passes over an instance
            // reporting any. Utilisation cannot stand in for it - it is an average over the window
            // just ended, so an instance that picked up a long message a moment ago reports next to
            // nothing and reads as the idlest one in the pool.
            euclidEap.reportLoad(instanceId, utilisation, Math.round(backlog), activeHandlers.get(),
                                 applicationId == null ? "" : applicationId);
            if (loadReportFailed.compareAndSet(true, false)) {
                logger.info("Load reporting for instance " + instanceId + " is working again");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            if (!running.get()) {
                // The same failure the pollers see on the way out, for the same reason: this
                // process is stopping and what it was reporting to is either gone or about to be.
                // A warning here would be the loudest line in a clean shutdown.
                logger.debug("Load report ended during shutdown", e);
            } else if (loadReportFailed.compareAndSet(false, true)) {
                logger.warn("Could not report load for instance " + instanceId
                                    + "; the autoscaler will not see this instance until it succeeds", e);
            } else {
                logger.debug("Could not report load", e);
            }
        }
    }

    /**
     * Pushes the same two figures to EMO, for the history and the dashboards.
     *
     * <p>Labelled by instance rather than by application: EMO averages the samples that share a
     * label, so three instances reporting their own depth under one application label would report
     * the mean rather than the total. The reader sums the series instead.
     *
     * <p>Handled apart from {@link #reportLoadToEap} so that neither can cost the other. What is
     * lost when this fails is a gap in a graph, which is why it goes second and why its warning
     * says that and not that the autoscaler is blind.
     *
     * @param euclidEmo     client to push through, or {@code null} when no bean is available
     * @param instanceId    this instance, from {@code EUCLID_INSTANCE_ID}
     * @param applicationId the application, or {@code null} when it is not in the environment
     * @param utilisation   how busy this instance is, 0-100
     * @param backlog       how much work is waiting across the queues it polls
     */
    private void pushMetricsToEmo(EuclidEmo euclidEmo, String instanceId, String applicationId,
                                  double utilisation, double backlog) {
        if (euclidEmo == null) {
            return;
        }
        try {
            euclidEmo.pushMetrics(applicationId == null ? "application" : applicationId,
                                  List.of(Metric.gauge("application-utilisation", "instance", instanceId, utilisation),
                                          Metric.gauge("application-backlog", "instance", instanceId, backlog)));
            if (metricsPushFailed.compareAndSet(true, false)) {
                logger.info("Metrics for instance " + instanceId + " are reaching EMO again");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            if (!running.get()) {
                logger.debug("Metrics push ended during shutdown", e);
            } else if (metricsPushFailed.compareAndSet(false, true)) {
                // Says what is actually lost. A 403 here means the principal does not hold
                // emo:push-metrics; scaling is unaffected either way, and saying otherwise sent
                // whoever read it looking in the wrong place.
                logger.warn("Could not push metrics for instance " + instanceId
                                    + "; its history and dashboards will have gaps until it succeeds. "
                                    + "Load reporting to EAP is separate and unaffected", e);
            } else {
                logger.debug("Could not push metrics", e);
            }
        }
    }

    /**
     * The backlog to report on this tick: freshly counted every {@link #BACKLOG_EVERY_N_TICKS},
     * and the previous reading in between.
     *
     * @return messages waiting across the queues this process polls
     */
    private double currentBacklog() {
        if (loadTicks.getAndIncrement() % BACKLOG_EVERY_N_TICKS == 0) {
            lastBacklog.set((long) backlog());
        }
        return lastBacklog.get();
    }

    /**
     * How many messages are waiting across the queues this process polls.
     *
     * <p>A queue that cannot be counted contributes the last count it gave, not zero. "Could not
     * count" is not "empty": counted as zero, a queue holding 180 000 messages reported no backlog
     * whenever EQS was slow enough for the count to time out, and the autoscaler took instances
     * away from the one application that most needed them. A queue never counted yet contributes
     * nothing, as before - there is nothing better to say about it.
     *
     * @return the total available message count
     */
    private double backlog() {
        long total = 0;
        for (String ern : polledQueueErns) {
            try {
                long available = euclidSqsInternal.getMessageCount(ern).available();
                lastCounts.put(ern, available);
                if (uncountable.remove(ern)) {
                    logger.info("Counting the messages of " + ern + " works again");
                }
                total += available;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return total;
            } catch (Exception e) {
                Long last = lastCounts.get(ern);
                // Said once, when it starts, rather than on every tick it goes on: the backlog this
                // instance reports is then a figure that has stopped moving, which is worth knowing,
                // and the reason is usually EQS being slow rather than anything here.
                if (uncountable.add(ern)) {
                    logger.warn("Could not count the messages of " + ern + ", reporting "
                                + (last == null ? "no backlog for it" : "its last count, " + last)
                                + " until it can be counted again: " + e.getMessage());
                }
                logger.debug("Could not count messages of " + ern, e);
                if (last != null) total += last;
            }
        }
        return total;
    }

    /**
     * Creates the heartbeat scheduler on first use. One thread for every bucket listener: a beat
     * is a single tag write, and a container with no bucket listeners should not hold a thread it
     * never uses.
     */
    private void ensureScheduler() {
        if (heartbeats == null) {
            heartbeats = Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "euclid-listener-heartbeat");
                thread.setDaemon(true);
                return thread;
            });
        }
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        final long startedAt = System.nanoTime();
        if (stopped != null) {
            stopped.countDown();
            stopped = null;
            keepAlive = null;
        }
        if (heartbeats != null) {
            heartbeats.shutdownNow();
            heartbeats = null;
        }

        // Pollers that are waiting are interrupted at once: clearing "running" only takes effect
        // when a poll returns, and a poll is parked for as long as its wait time - twenty seconds
        // by default - so a container that merely stopped re-issuing them would take that long to
        // go quiet.
        //
        // Handlers that are running are not. Interrupting one used to be the price of a quick stop,
        // and it was paid in the middle of whatever the handler was doing: a Postgres transaction
        // lost its connection, Spring closed the pool under it, and every scale-down filled the log
        // with errors. The message was never lost - it is deleted only after its handler returns -
        // but the work was done twice. So they are given shutdownGrace to finish, which euclid's
        // worker leaves room for before it sends SIGKILL; only what outlasts it is interrupted.
        for (Thread poller : pollers) {
            if (!handling.contains(poller)) poller.interrupt();
        }
        if (executor != null) {
            executor.shutdown();
            awaitHandlers(shutdownGrace);
            executor.shutdownNow();
        }

        // After the polling has been told to stop, not before. This deletes the delivery queue and
        // its subscription over the network, and doing it while this container's own long polls
        // are still parked against the same modules is asking to wait behind them.
        closeBucketDeliveries();

        if (executor != null) {
            try {
                // Short, because by now the threads have been interrupted and have nothing left to
                // do. Waiting longer would only delay a shutdown that has already happened.
                if (!executor.awaitTermination(2, TimeUnit.SECONDS)) {
                    logger.warn("Listener threads did not stop within 2s of being interrupted");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        logger.info("Listener container stopped in " + (System.nanoTime() - startedAt) / 1_000_000 + "ms");
    }

    /**
     * Waits until no handler is running, or the grace has passed.
     */
    private void awaitHandlers(Duration grace) {
        final long deadline = System.nanoTime() + grace.toNanos();
        while (!handling.isEmpty() && System.nanoTime() < deadline) {
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        if (!handling.isEmpty()) {
            logger.warn(handling.size() + " handler(s) still running " + grace.toMillis()
                        + "ms after stop was asked, interrupting them");
        }
    }

    /**
     * Unsubscribes and deletes what each bucket listener created. Both go, and in that order: a
     * subscription outliving its queue makes the server deliver to somewhere nothing reads, and a
     * queue outliving this process is one nobody will ever drain.
     *
     * <p>Failing here is logged and stepped over rather than thrown. A context is closing, the
     * next start sweeps whatever is left anyway, and one queue that would not delete should not
     * stop the others from being cleaned up.
     */
    private void closeBucketDeliveries() {
        for (Map.Entry<String, BucketDelivery> entry : bucketDeliveries.entrySet()) {
            BucketDelivery delivery = entry.getValue();
            try {
                euclidEsm.unsubscribe(delivery.subscriptionErn());
            } catch (Exception e) {
                logger.warn("Could not unsubscribe queue '" + entry.getKey() + "' from its bucket", e);
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
            }
            try {
                euclidSqs.deleteQueue(delivery.queueErn());
            } catch (Exception e) {
                logger.warn("Could not delete queue '" + entry.getKey() + "'", e);
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        bucketDeliveries.clear();
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    /**
     * Handlers running in this process right now - what the load report sends as {@code active},
     * and what keeps the autoscaler from stopping an instance part-way through a message.
     *
     * <p>Public because it is the one number here that is worth asking for from outside: a health
     * endpoint reporting it answers "what is this instance still doing" during a drain, which is
     * otherwise only visible in the autoscaler's own decision.
     *
     * @return handlers started and not yet returned
     */
    public long activeHandlers() {
        return activeHandlers.get();
    }

    /**
     * Resolves the clients the registered listeners need, and only those: an application whose
     * listeners are all {@code @QueueListener} never asks for an ENS or ESM client, so it never
     * needs those beans to exist. Called from {@link #start()} after the early return, so a
     * context that registered no listener at all resolves nothing.
     */
    private void resolveClients() {
        if (!queueRegistrations.isEmpty() || !topicRegistrations.isEmpty()) {
            euclidSqs = euclidSqsProvider.getObject();
        }
        if (!topicRegistrations.isEmpty()) {
            euclidEns = euclidEnsProvider.getObject();
        }
        if (!bucketRegistrations.isEmpty()) {
            euclidSqs = euclidSqsProvider.getObject();
            euclidEsm = euclidEsmProvider.getObject();
        }
        if (euclidSqs != null) {
            euclidSqsInternal = euclidSqs.asInternal();
        }
        jsonMapper = objectMapperProvider.getIfAvailable(JsonMapper::new);
        // An event payload carries every field ESM publishes, so a handler taking a type of its
        // own names the few it cares about rather than all fifteen.
        payloadMapper = jsonMapper.rebuild().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).build();
    }

    /**
     * Resolves the queue once, then hands the same ERN to {@link QueueRegistration#concurrency()}
     * independent polling threads - resolving once rather than per thread is what lets concurrency
     * be more than one without asking the same question that many times over.
     */
    private void startQueueListener(QueueRegistration registration) {
        executor.submit(() -> {
            String ern = untilStarted(registration, "resolve",
                    () -> euclidSqs.getQueueErn(registration.queueName()).ern());
            if (ern != null) {
                poll(registration, ern);
            }
        });
    }

    /**
     * Resolves - subscribing if not already - the delivery queue once, then hands the same ERN to
     * {@link TopicRegistration#concurrency()} independent polling threads. Resolving once rather
     * than per thread is also what keeps a first-time subscribe from being attempted more than
     * once.
     */
    private void startTopicListener(TopicRegistration registration) {
        executor.submit(() -> {
            String ern = untilStarted(registration, "subscribe to", () -> subscribedQueueErn(registration));
            if (ern != null) {
                poll(registration, ern);
            }
        });
    }

    /**
     * Resolves the queue a topic listener receives from, creating the queue and the subscription
     * delivering into it if they don't exist yet. A topic fans out to its subscribed queues and
     * has no other delivery, so this is what "listening to a topic" is.
     */
    private String subscribedQueueErn(TopicRegistration registration) throws Exception {
        String topicErn = euclidEns.getTopicErn(registration.topicName()).ern();
        String queueErn = queueErn(registration.queueName(), registration.maxRetries());
        applyMaxRetries(registration, registration.queueName(), queueErn);

        List<Subscription> subscriptions = euclidEns.listSubscriptions(topicErn).subscriptions();
        boolean subscribed = subscriptions != null && subscriptions.stream()
                .anyMatch(subscription -> queueErn.equals(subscription.targetErn()));
        if (!subscribed) {
            euclidEns.subscribe(topicErn, queueErn);
            logger.info("Subscribed queue '" + registration.queueName() + "' to topic '"
                    + registration.topicName() + "'");
        }
        return queueErn;
    }

    private void dispatch(MessageRegistration registration, Message message) {
        try {
            Method method = registration.method();
            Class<?> paramType = method.getParameterTypes()[0];
            Object arg = registration instanceof BucketRegistration
                    ? bucketArgument(message, paramType)
                    : messageArgument(message, paramType);
            // Timed around the handler alone, not around the receive that delivered the message:
            // a long poll waiting for work is the opposite of being busy, and counting it would
            // make an idle listener look fully loaded.
            long startedAt = System.nanoTime();
            activeHandlers.incrementAndGet();
            try {
                method.invoke(registration.bean(), arg);
            } finally {
                activeHandlers.decrementAndGet();
                busyNanos.addAndGet(System.nanoTime() - startedAt);
            }
            if (registration.autoDelete()) {
                euclidSqs.deleteMessage(message.receiptHandle());
            }
        } catch (Exception e) {
            // A handler abandoned while this container is stopping is not a fault to report, for
            // the same reason a poll that fails then is not. stop() interrupts whatever is running
            // rather than waiting for it - a deliberate decision, see the comment there - so the
            // interrupt is the shutdown working, not the handler failing. Nothing is lost either:
            // a message is deleted only after its handler returns, so one abandoned here keeps its
            // lease, becomes visible again when that expires, and goes to whoever runs next.
            //
            // Reported as an error it reads as though parsing had broken, and there is one per
            // message in flight - which at any concurrency makes a clean shutdown the loudest thing
            // in the log.
            if (!running.get() || Thread.currentThread().isInterrupted()) {
                // Info rather than debug, and deliberately not silent: this process cannot tell a
                // deploy from an autoscaler scaling it down, and under a pool that ramps it is the
                // second one - repeatedly, on work that was half done. How often that happens is
                // worth seeing. Without the stack trace, which says only that the interrupt landed
                // wherever the handler happened to be.
                logger.info("Listener for " + registration.describe() + " abandoned message "
                        + message.ern() + " while stopping, it will be redelivered");
                return;
            }
            // A handler that throws reaches here wrapped by reflection; what matters is what it
            // threw. Logged as one line: the handler has usually reported its own failure already,
            // and a reflection stack trace per redelivery buries everything else in the log. The
            // trace is still there at debug for when it is needed.
            Throwable cause = e instanceof InvocationTargetException ite && ite.getCause() != null
                    ? ite.getCause() : e;
            logger.error("Listener for " + registration.describe() + " failed to handle message "
                    + message.ern() + ": " + cause.getMessage());
            if (logger.isDebugEnabled()) {
                logger.debug("Listener for " + registration.describe() + " failed to handle message "
                        + message.ern(), cause);
            }
        }
    }

    /**
     * The argument a queue or topic handler is called with: the body, the envelope, or the body
     * read as the type the handler names.
     */
    private Object messageArgument(Message message, Class<?> paramType) {
        if (paramType == String.class) {
            return message.body();
        }
        if (paramType.isAssignableFrom(Message.class)) {
            return message;
        }
        return jsonMapper.readValue(message.body(), paramType);
    }

    /**
     * The argument a bucket handler is called with, rebuilt from the message the subscription
     * delivered so that handlers keep the {@code Event} they were written against.
     *
     * <p>The pieces come from both halves of the message: the notification's fields are its body,
     * while the event id and the delivery count are the queue's own - {@code messageId} names this
     * delivery, and {@code receivedCount} is what tells a first delivery from a redelivery of one
     * that failed or timed out. The event type is read from a message attribute when the server
     * sets one, falling back to the field the notification body carries.
     */
    private Object bucketArgument(Message message, Class<?> paramType) {
        Map<String, Object> payload = readPayload(message);
        if (paramType.isAssignableFrom(Map.class)) {
            return payload;
        }
        if (paramType.isAssignableFrom(Event.class)) {
            return new Event(message.messageId(), eventType(message, payload), "esm", payload,
                    message.receivedCount(), message.created());
        }
        return payloadMapper.convertValue(payload, paramType);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> readPayload(Message message) {
        return payloadMapper.readValue(message.body(), Map.class);
    }

    private static String eventType(Message message, Map<String, Object> payload) {
        Map<String, Variant> attributes = message.attributes();
        Variant attribute = attributes == null ? null : attributes.get(EVENT_TYPE_ATTRIBUTE);
        if (attribute != null && attribute.value() != null) {
            return String.valueOf(attribute.value());
        }
        Object fromBody = payload.get(EVENT_TYPE_ATTRIBUTE);
        return fromBody == null ? null : String.valueOf(fromBody);
    }

    /**
     * A registration that says how many threads it wants, which is all sizing the executor needs
     * to know about any of them.
     */
    private interface HasConcurrency {

        int concurrency();
    }

    /**
     * What the two message-driven listeners have in common: both receive from a queue and differ
     * only in how that queue is arrived at - named outright, or subscribed to a topic.
     */
    private sealed interface MessageRegistration extends HasConcurrency permits QueueRegistration, TopicRegistration, BucketRegistration {

        Object bean();

        Method method();

        long maxMessages();

        long waitTime();

        boolean autoDelete();

        /**
         * What this listener is called where a name has to be short and have no spaces in it - a
         * thread's, so a dump says which listener is busy rather than repeating one name.
         */
        String name();

        /**
         * How this listener is named in a log line, from the caller's point of view rather than
         * the queue's - a topic listener that says "queue" leaves the reader looking for a queue
         * nobody wrote down.
         */
        String describe();
    }

    private record QueueRegistration(Object bean, Method method, String queueName, long maxMessages, long waitTime,
                                     boolean autoDelete, int concurrency) implements MessageRegistration {

        @Override
        public String name() {
            return queueName;
        }

        @Override
        public String describe() {
            return "queue '" + queueName + "'";
        }
    }

    private record TopicRegistration(Object bean, Method method, String topicName, String queueName, long maxMessages,
                                     long waitTime, boolean autoDelete, int concurrency, int maxRetries)
            implements MessageRegistration {

        @Override
        public String name() {
            return topicName;
        }

        @Override
        public String describe() {
            return "topic '" + topicName + "' (queue '" + queueName + "')";
        }
    }

    private record BucketRegistration(Object bean, Method method, String queueName, String bucketName, String prefix,
                                      boolean directories, List<String> eventTypes, long maxMessages, long waitTime,
                                      long visibilityTimeout, boolean autoDelete, int concurrency, boolean shared,
                                      int maxRetries)
            implements MessageRegistration {

        @Override
        public String name() {
            return bucketName;
        }

        @Override
        public String describe() {
            return "bucket '" + bucketName + "'";
        }
    }

    /**
     * What a bucket listener created and therefore has to take down again.
     */
    private record BucketDelivery(String queueErn, String subscriptionErn) {
    }

    /**
     * The ERN of {@code queueName}, creating the queue if the server has none by that name - a
     * listener naming the queue its topic is delivered to should not also have to create it.
     *
     * <p>What it creates is an internal queue: where a topic listener's delivery queue came from
     * this method it is plumbing, and offering it in list-queues invites somebody to act on a
     * queue that is really an implementation detail of the subscription behind it. Being internal
     * hides it from listings and nothing else - this method finds it again by name on the next
     * start, which is what makes the queue outlive one run.
     */
    private String queueErn(String queueName, int maxRetries) throws Exception {
        try {
            String ern = euclidSqs.getQueueErn(queueName).ern();
            if (StringUtils.hasText(ern)) {
                return ern;
            }
        } catch (RuntimeException e) {
            logger.debug("Queue '" + queueName + "' could not be resolved, creating it", e);
        }
        // The defaults of createQueue(name), spelled out because saying "internal" means saying
        // all of them.
        return euclidSqs.createQueue(queueName, DEFAULT_VISIBILITY_SECONDS, createdMaxRetries(maxRetries),
                DEFAULT_MAX_MESSAGE_LENGTH, queueName + DLQ_SUFFIX, 0, DEFAULT_PRIORITY, true).ern();
    }

    /**
     * The {@code maxReceiveCount} a queue is created with: the configured one, or the default when
     * none was configured.
     */
    private static long createdMaxRetries(int maxRetries) {
        return maxRetries > 0 ? maxRetries : DEFAULT_MAX_RETRIES;
    }

    /**
     * Sets a queue that may already have existed to the configured {@code maxReceiveCount}.
     *
     * <p>Only when one was configured. Without that, an existing queue keeps the limit it has -
     * which may be one an operator set by hand, and a restart is no reason to undo it.
     *
     * <p>A failure is logged and the listener carries on: the queue still delivers, with the limit
     * it had, and a server from before {@code set-queue-max-retries} existed refuses the call
     * however often it is asked. Stopping the listener over it would trade a retry count for every
     * message the listener would otherwise have handled.
     */
    private void applyMaxRetries(MessageRegistration registration, String queueName, String queueErn) {
        int maxRetries = registration instanceof TopicRegistration topic ? topic.maxRetries()
                : registration instanceof BucketRegistration bucket ? bucket.maxRetries() : 0;
        if (maxRetries <= 0) {
            return;
        }
        try {
            euclidSqs.setQueueMaxRetries(queueErn, maxRetries);
            logger.debug("Queue '" + queueName + "' of " + registration.describe() + " allows " + maxRetries
                    + " deliveries before dead-lettering");
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            logger.warn("Could not set maxRetries of queue '" + queueName + "' of " + registration.describe()
                    + " to " + maxRetries + "; it keeps the limit it had", e);
        }
    }

    private void pollMessages(MessageRegistration registration, String ern, int index) {
        // Named here rather than by the thread factory: a virtual thread is created per task, so
        // this is the only place that knows which listener the thread about to block belongs to -
        // which is exactly what a thread dump is being read for.
        Thread.currentThread().setName("euclid-" + registration.name() + "-" + index);
        pollers.add(Thread.currentThread());
        try {
            pollQueue(registration, ern);
        } finally {
            pollers.remove(Thread.currentThread());
        }
    }

    private void pollQueue(MessageRegistration registration, String ern) {
        polledQueueErns.add(ern);
        boolean stopped = false;
        int failures = 0;
        long failureDelayMillis = POLL_RETRY_INITIAL.toMillis();
        long idleDelayMillis = IDLE_POLL_INITIAL.toMillis();
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                List<Message> messages = euclidSqs
                        .receiveMessages(ern, registration.maxMessages(), registration.waitTime())
                        .messages();
                if (stopped) {
                    logger.info("Queue of " + registration.describe() + " is available again, consuming resumed");
                    stopped = false;
                }
                if (failures > 0) {
                    logger.info("Polling " + registration.describe() + " recovered after " + failures
                                + " failed attempts");
                    failures = 0;
                    failureDelayMillis = POLL_RETRY_INITIAL.toMillis();
                }
                for (Message message : messages) {
                    // Marked as handling before "running" is read again, so stop() - which clears
                    // "running" first and then interrupts whoever is not handling - either leaves
                    // this thread alone and it stops here, or interrupts it and it stops here. A
                    // message not started keeps its lease and goes to whoever runs next.
                    handling.add(Thread.currentThread());
                    try {
                        if (!running.get()) break;
                        dispatch(registration, message);
                    } finally {
                        handling.remove(Thread.currentThread());
                    }
                }
                // A long poll has already waited on the server, so only a short one backs off here.
                // A queue with messages is asked again at once: it is likely to hold more.
                if (!messages.isEmpty() || registration.waitTime() > 0) {
                    idleDelayMillis = IDLE_POLL_INITIAL.toMillis();
                } else {
                    sleepQuietly(withJitter(idleDelayMillis));
                    idleDelayMillis = Math.min(idleDelayMillis * 2, IDLE_POLL_MAX.toMillis());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                // A poll that fails while this container is stopping is not a fault to report. The
                // request was in flight when the application was asked to shut down, and it is
                // being torn down along with everything else - the connection it was waiting on is
                // closed underneath it and it surfaces here as a timeout. Logged as an error, that
                // reads as though euclid had gone away, and it is the last thing in the log before
                // the process exits, which is where somebody looks first when a shutdown goes
                // wrong.
                if (!running.get() || Thread.currentThread().isInterrupted()) {
                    logger.debug("Poll of " + registration.describe() + " ended during shutdown", e);
                } else if (isQueueStopped(e)) {
                    // Somebody stopped the queue, which is an instruction rather than a fault, so
                    // it is not reported as one. Said once on the way in and once on the way out:
                    // repeating it every few seconds would bury the reason somebody stopped the
                    // queue under the consequence of having stopped it.
                    if (!stopped) {
                        logger.info("Queue of " + registration.describe()
                                            + " is stopped, consuming paused until it is available again");
                        stopped = true;
                    }
                    // The refusal comes back at once - EQS checks the queue's status before it
                    // would have held the long poll - so without a wait here a stopped queue would
                    // be asked harder than a running one, which is the opposite of what stopping
                    // it was for.
                    sleepQuietly(QUEUE_STOPPED_RETRY.toMillis());
                } else {
                    // Waited out for the same reason as a stopped queue: a refused connection comes
                    // back at once, so without a wait every poller of every listener would ask a
                    // euclid that is down as fast as it can refuse, and log each refusal. The first
                    // is logged with its stack trace and the rest in a line, as at startup.
                    failures++;
                    String text = "Error polling " + registration.describe() + ", retrying in "
                                  + failureDelayMillis / 1000 + "s";
                    if (failures == 1) {
                        logger.error(text, e);
                    } else {
                        logger.warn(text + " (" + failures + " failures in a row): " + e.getMessage());
                    }
                    sleepQuietly(failureDelayMillis);
                    failureDelayMillis = Math.min(failureDelayMillis * 2, POLL_RETRY_MAX.toMillis());
                }
            }
        }
    }

    /**
     * Whether a poll failed because the queue is stopped rather than because anything went wrong.
     *
     * <p>EQS refuses a receive on a stopped queue rather than answering it with an empty list, so
     * that a stopped queue stays distinguishable from one nobody happens to be writing to - which
     * is exactly the distinction whoever stopped it needs to be able to make. That refusal arrives
     * here as a 409.
     */
    private static boolean isQueueStopped(Exception e) {
        return e instanceof EuclidServiceException serviceException
               && serviceException.statusCode() == HTTP_CONFLICT;
    }

    /**
     * A wait somewhere between half and all of the given one, so that listener threads started
     * together - every thread of a listener, every listener of an application - do not keep
     * polling EQS in lockstep.
     */
    private static long withJitter(long millis) {
        return millis / 2 + ThreadLocalRandom.current().nextLong(millis / 2 + 1);
    }

    /** Waits without turning an interrupt into a failure - the loop's own check handles that. */
    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
