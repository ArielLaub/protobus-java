package io.github.ariellaub.protobus.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ariellaub.protobus.CalcService;
import io.github.ariellaub.protobus.CallContext;
import io.github.ariellaub.protobus.Config;
import io.github.ariellaub.protobus.Connection;
import io.github.ariellaub.protobus.Context;
import io.github.ariellaub.protobus.ContextOptions;
import io.github.ariellaub.protobus.CustomTypes;
import io.github.ariellaub.protobus.EventRetryOptions;
import io.github.ariellaub.protobus.LogLevel;
import io.github.ariellaub.protobus.Logger;
import io.github.ariellaub.protobus.MessageServiceOptions;
import io.github.ariellaub.protobus.QueueType;
import io.github.ariellaub.protobus.RetryOptions;
import io.github.ariellaub.protobus.amqp.AmqpException;
import io.github.ariellaub.protobus.testing.MemoryBroker;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import pbtest.AddRequest;
import pbtest.CalcProtobus;
import pbtest.FailRequest;
import pbtest.Nothing;
import pbtest.Ping;

/**
 * {@code queueType} against a real broker, on a vhost of this suite's own whose
 * default queue type is classic (the RabbitMQ default).
 *
 * The regression it pins: queues created quorum, services declaring without
 * {@code x-queue-type}, and RabbitMQ refusing every restart with 406 "inequivalent
 * arg 'x-queue-type'". With {@code QueueType.QUORUM} the same restart redeclares
 * cleanly, and RPC, request retry and event retry keep working on quorum queues.
 */
@Tag("integration")
class QueueTypeIntegrationTest {
    static final String VHOST = "protobus-java-queue-type-" + ProcessHandle.current().pid();
    static final String SVC = "pbtest.Calc.qt";
    static final List<String> DURABLE = List.of(SVC, SVC + ".Retry", SVC + ".DLQ", SVC + ".Events",
            SVC + ".Events.Retry", SVC + ".Events.DLQ");

    private final List<Context> contexts = new ArrayList<>();

    /** Fails {@code fail} the first {@code failuresLeft} times, then answers. */
    static final class Svc extends CalcService.Instance {
        final AtomicInteger failuresLeft = new AtomicInteger();
        final AtomicInteger eventFailuresLeft = new AtomicInteger();
        final List<String> events = new CopyOnWriteArrayList<>();

        Svc(Context c, MessageServiceOptions o) {
            super(c, o, SVC);
        }

        @Override
        public Nothing fail(FailRequest r, CallContext ctx) {
            if (failuresLeft.getAndUpdate(n -> Math.max(0, n - 1)) > 0) throw new IllegalStateException("transient");
            return Nothing.getDefaultInstance();
        }
    }

    @BeforeAll
    static void createVhost() {
        Broker.amqpUrl();
        assertTrue(Broker.request("PUT", "/api/vhosts/" + Broker.segment(VHOST), null).statusCode() < 300);
        HttpResponse<String> r = Broker.request("PUT", "/api/permissions/" + Broker.segment(VHOST) + "/guest",
                "{\"configure\":\".*\",\"write\":\".*\",\"read\":\".*\"}");
        assertTrue(r.statusCode() < 300, r.body());
    }

    @AfterAll
    static void deleteVhost() {
        Broker.request("DELETE", "/api/vhosts/" + Broker.segment(VHOST), null);
    }

    @BeforeEach
    void setUp() {
        Config.reset();
        Config.set("RPC_CALL_TIMEOUT_MS", "15000");
        if (System.getenv("PROTOBUS_TEST_LOG") == null) Logger.setLevel(LogLevel.SILENT);
    }

    @AfterEach
    void tearDown() {
        for (Context c : contexts) c.close();
        contexts.clear();
        for (String q : DURABLE) {
            Broker.request("DELETE", "/api/queues/" + Broker.segment(VHOST) + "/" + Broker.segment(q), null);
        }
        Config.reset();
        Logger.setLevel(LogLevel.INFO);
    }

    Svc start(QueueType type) {
        Context c = new Context(ContextOptions.DEFAULT.withReconnection(
                Connection.ReconnectionOptions.defaults().withInitialDelayMs(100).withMaxDelayMs(500)));
        c.init(Broker.amqpUrl(VHOST));
        contexts.add(c);
        Svc s = new Svc(c, MessageServiceOptions.DEFAULT.withQueueType(type)
                .withRetry(RetryOptions.defaults().withRetryDelayMs(200))
                .withEventRetry(EventRetryOptions.of(2).withRetryDelayMs(200)));
        s.init();
        s.subscribeEvent(Ping.class, (e, t, topic) -> {
            if (s.eventFailuresLeft.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                throw new IllegalStateException("event transient");
            }
            s.events.add(e.getId());
        });
        return s;
    }

    void stop(Svc s) {
        Context c = s.context();
        s.close();
        c.close();
        contexts.remove(c);
    }

    /** {type, arguments JSON} of a queue in this suite's vhost. */
    static String[] queue(String name) {
        HttpResponse<String> r = Broker.request("GET", "/api/queues/" + Broker.segment(VHOST) + "/"
                + Broker.segment(name) + "?columns=type,arguments", null);
        assertEquals(200, r.statusCode(), name + ": " + r.body());
        Matcher type = Pattern.compile("\"type\":\"(\\w+)\"").matcher(r.body());
        Matcher args = Pattern.compile("\"arguments\":(\\{[^}]*\\})").matcher(r.body());
        assertTrue(type.find() && args.find(), r.body());
        return new String[] {type.group(1), args.group(1)};
    }

    @Test
    void quorumEveryDurableQueueIsQuorumAndRpcRetryAndEventRetryWork() {
        Svc s = start(QueueType.QUORUM);
        for (String name : DURABLE) {
            String[] q = queue(name);
            assertEquals("quorum", q[0], name);
            assertTrue(q[1].contains("\"x-queue-type\":\"quorum\""), name + " " + q[1]);
        }

        CalcProtobus.Proxy client = new CalcProtobus.Proxy(s.context(), SVC);
        client.init();
        assertEquals(5, client.add(AddRequest.newBuilder().setA(2).setB(3).build()).getResult());

        // Two failures climb the .Retry ladder (TTL + dead-letter on a quorum queue) and succeed.
        s.failuresLeft.set(2);
        client.fail(FailRequest.newBuilder().setId("flaky").build());
        assertEquals(0, s.failuresLeft.get());

        s.eventFailuresLeft.set(1);
        s.context().publishEvent(Ping.newBuilder().setId("hello").setN(CustomTypes.bigint(1)).build());
        assertTrue(MemoryBroker.waitFor(() -> s.events.contains("hello"), Duration.ofSeconds(10)));
        assertEquals(0, s.eventFailuresLeft.get());

        // A restart redeclares every queue without a 406.
        stop(s);
        Svc again = start(QueueType.QUORUM);
        assertEquals("quorum", queue(SVC)[0]);
        stop(again);
    }

    @Test
    void reproducesTheOutageWithoutQueueTypeAndQuorumFixesIt() {
        stop(start(QueueType.QUORUM));
        // The vhost default is classic: a declare without x-queue-type is refused.
        AmqpException e = assertThrows(AmqpException.class, () -> start(null));
        assertEquals(406, e.replyCode());
        assertTrue(e.getMessage().contains("inequivalent arg 'x-queue-type'"), e.getMessage());
        stop(start(QueueType.QUORUM));
    }

    @Test
    void unsetTheQueuesAreTheVhostDefaultWithThePre21Arguments() {
        Svc s = start(null);
        String[] main = queue(SVC);
        assertEquals("classic", main[0]);
        // RabbitMQ 4.x records the vhost default it applied as x-queue-type on the
        // queue; nothing else may be there. What the client SENDS is pinned byte
        // for byte in QueueTypeTest.
        assertEquals("{}", main[1].replace("\"x-queue-type\":\"classic\"", ""));
        assertEquals("{}", queue(SVC + ".DLQ")[1].replace("\"x-queue-type\":\"classic\"", ""));
        assertFalse(queue(SVC + ".Events")[1].contains("quorum"));
        stop(s);
    }
}
