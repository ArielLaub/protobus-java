package io.github.ariellaub.protobus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ariellaub.protobus.amqp.AmqpChannel;
import io.github.ariellaub.protobus.amqp.AmqpException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * {@code queueType} decides the {@code x-queue-type} argument of every DURABLE NAMED
 * queue a service declares: the request queue, {@code <Service>.Events}, and the
 * retry ladder of each ({@code .Retry}, {@code .DLQ}).
 *
 * <ul>
 *   <li>unset, every declaration is byte-identical to 2.0.0 (no {@code x-queue-type}
 *       key at all), so an upgrade alone never meets a 406 on an existing queue;</li>
 *   <li>set, EVERY durable named queue carries it: a service whose main queue is
 *       quorum but whose {@code .Retry} is declared without a type restarts into
 *       exactly the 406 this option exists to prevent;</li>
 *   <li>anonymous queues never carry it: they are exclusive, and a quorum queue
 *       cannot be exclusive.</li>
 * </ul>
 */
class QueueTypeTest extends MemoryBus {
    static final String SVC = "pbtest.Calc";
    static final List<String> DURABLE = List.of(SVC, SVC + ".Retry", SVC + ".DLQ", SVC + ".Events",
            SVC + ".Events.Retry", SVC + ".Events.DLQ");

    /** Every durable queue protobus can declare: request and event retry on. */
    static MessageServiceOptions withEveryQueue() {
        return MessageServiceOptions.DEFAULT.withEventRetry(EventRetryOptions.of(2));
    }

    // ---- unset -------------------------------------------------------------------------

    @Test
    void unsetDeclaresEveryDurableQueueWithoutAnXQueueTypeKey() {
        serve(withEveryQueue());
        assertEquals(Map.of(), broker.queueArguments(SVC));
        assertEquals(Map.of(), broker.queueArguments(SVC + ".DLQ"));
        assertEquals(Map.of(), broker.queueArguments(SVC + ".Events"));
        assertEquals(Map.of(), broker.queueArguments(SVC + ".Events.DLQ"));
        assertEquals(Map.of("x-message-ttl", 5000L, "x-dead-letter-exchange", Config.busExchangeName()),
                broker.queueArguments(SVC + ".Retry"));
        assertEquals(List.of("x-message-ttl", "x-dead-letter-exchange"),
                new ArrayList<>(broker.queueArguments(SVC + ".Events.Retry").keySet()));
    }

    @Test
    void anEmptyOrOffEnvironmentValueIsUnset() {
        for (String raw : List.of("", "  ", "off", "OFF")) {
            Config.set("PROTOBUS_QUEUE_TYPE", raw);
            assertNull(Config.queueType(), raw);
            CalcService s = serve(withEveryQueue());
            for (String name : DURABLE) {
                assertFalse(broker.queueArguments(name).containsKey("x-queue-type"), name + " with '" + raw + "'");
            }
            s.close();
            services.remove(s);
        }
    }

    // ---- set ---------------------------------------------------------------------------

    @ParameterizedTest
    @EnumSource(QueueType.class)
    void theOptionStampsEveryDurableNamedQueue(QueueType type) {
        serve(withEveryQueue().withQueueType(type));
        for (String name : DURABLE) {
            assertEquals(type.value(), broker.queueArguments(name).get("x-queue-type"), name);
        }
    }

    @ParameterizedTest
    @EnumSource(QueueType.class)
    void theOtherArgumentsOfEachQueueAreKept(QueueType type) {
        serve(withEveryQueue().withQueueType(type)
                .withRetry(RetryOptions.defaults().withMessageTtlMs(60000L)));
        assertEquals(Map.of("x-message-ttl", 60000L, "x-queue-type", type.value()), broker.queueArguments(SVC));
        assertEquals(Map.of("x-message-ttl", 5000L, "x-dead-letter-exchange", Config.busExchangeName(),
                "x-queue-type", type.value()), broker.queueArguments(SVC + ".Retry"));
    }

    @ParameterizedTest
    @EnumSource(QueueType.class)
    void theEnvironmentSetsTheProcessWideDefault(QueueType type) {
        Config.set("PROTOBUS_QUEUE_TYPE", type.value().toUpperCase(java.util.Locale.ROOT));
        assertEquals(type, Config.queueType());
        serve(withEveryQueue());
        for (String name : DURABLE) {
            assertEquals(type.value(), broker.queueArguments(name).get("x-queue-type"), name);
        }
    }

    @ParameterizedTest
    @EnumSource(QueueType.class)
    void everyQueueIsRedeclaredWithTheSameTypeAfterAReconnection(QueueType type) {
        serve(withEveryQueue().withQueueType(type));
        AtomicInteger reconnected = new AtomicInteger();
        ctx.connection().onReconnected(reconnected::incrementAndGet);
        broker.killConnections();
        assertTrue(eventually(() -> reconnected.get() == 1));
        assertEquals(3, proxy().add(RpcTest.add(1, 2)).getResult());
        for (String name : DURABLE) {
            List<Map<String, Object>> declares = broker.queueDeclarations(name);
            assertTrue(declares.size() >= 2, name + " redeclared: " + declares.size());
            assertEquals(type.value(), declares.get(declares.size() - 1).get("x-queue-type"), name);
        }
    }

    @ParameterizedTest
    @EnumSource(QueueType.class)
    void anAnonymousQueueIsNeverStamped(QueueType type) {
        serve(withEveryQueue().withQueueType(type));
        proxy().add(RpcTest.add(1, 1)); // the callback queue
        EventListener anonymous = new EventListener(ctx.connection(), ctx.factory(), EventRetryOptions.of(2), type);
        anonymous.init(null, null);
        List<String> anon = broker.queueNames().stream().filter(n -> n.startsWith("amq.gen-")).toList();
        assertTrue(anon.size() >= 3, "callback, cancel and event queues: " + anon);
        for (String name : anon) {
            for (Map<String, Object> args : broker.queueDeclarations(name)) {
                assertFalse(args.containsKey("x-queue-type"), name);
            }
        }
        anonymous.close();
    }

    @Test
    void theServiceOptionWinsOverTheEnvironment() {
        Config.set("PROTOBUS_QUEUE_TYPE", "quorum");
        serve(withEveryQueue().withQueueType(QueueType.CLASSIC));
        assertEquals("classic", broker.queueArguments(SVC).get("x-queue-type"));
    }

    // ---- refusals, before any broker I/O -----------------------------------------------

    @Test
    void quorumTogetherWithMaxPriorityIsRefused() {
        InvalidQueueTypeError e = assertThrows(InvalidQueueTypeError.class, () -> new CalcService(ctx,
                MessageServiceOptions.DEFAULT.withQueueType(QueueType.QUORUM).withMaxPriority(2)));
        assertTrue(e.getMessage().contains("quorum") && e.getMessage().contains("maxPriority"), e.getMessage());
        assertFalse(broker.queueExists(SVC));
    }

    @Test
    void quorumFromTheEnvironmentTogetherWithMaxPriorityIsRefused() {
        Config.set("PROTOBUS_QUEUE_TYPE", "quorum");
        assertThrows(InvalidQueueTypeError.class,
                () -> new CalcService(ctx, MessageServiceOptions.DEFAULT.withMaxPriority(2)));
    }

    @Test
    void classicTogetherWithMaxPriorityIsAllowed() {
        serve(MessageServiceOptions.DEFAULT.withQueueType(QueueType.CLASSIC).withMaxPriority(2));
        assertEquals(Map.of("x-max-priority", 2, "x-queue-type", "classic"), broker.queueArguments(SVC));
    }

    @Test
    void anUnknownValueIsRefused() {
        InvalidQueueTypeError e = assertThrows(InvalidQueueTypeError.class, () -> QueueType.parse("stream"));
        assertTrue(e.getMessage().contains("'quorum', 'classic'"), e.getMessage());
        assertEquals(QueueType.QUORUM, QueueType.parse("quorum"));
    }

    @Test
    void anUnknownEnvironmentValueFailsTheServiceAtConstruction() {
        Config.set("PROTOBUS_QUEUE_TYPE", "quorom");
        InvalidQueueTypeError e = assertThrows(InvalidQueueTypeError.class,
                () -> new CalcService(ctx, MessageServiceOptions.DEFAULT));
        assertTrue(e.getMessage().contains("PROTOBUS_QUEUE_TYPE"), e.getMessage());
        assertFalse(broker.queueExists(SVC));
    }

    @Test
    void theErrorIsAProtobusException() {
        assertTrue(ProtobusException.class.isAssignableFrom(InvalidQueueTypeError.class));
    }

    // ---- the in-memory broker models x-queue-type equivalence --------------------------

    @Test
    void aTypelessRestartAgainstQuorumQueuesIs406AndTheOptionFixesIt() {
        CalcService first = serve(withEveryQueue().withQueueType(QueueType.QUORUM));
        first.close();
        services.remove(first);
        CalcService plain = new CalcService(ctx, withEveryQueue());
        AmqpException e = assertThrows(AmqpException.class, plain::init);
        assertEquals(406, e.replyCode());
        assertTrue(e.getMessage().contains("inequivalent arg 'x-queue-type' for queue 'pbtest.Calc'"), e.getMessage());
        assertTrue(e.getMessage().contains("received 'classic' but current is 'quorum'"), e.getMessage());
        serve(withEveryQueue().withQueueType(QueueType.QUORUM));
        assertEquals(3, proxy().add(RpcTest.add(1, 2)).getResult());
    }

    @Test
    void aTypelessDeclareIsComparedWithTheVhostDefault() {
        AmqpChannel ch = ctx.connection().openChannel();
        ctx.connection().declareQueue(ch, "q.classic", true, false, false, Map.of());
        // Explicitly classic against a queue created with the (classic) default: equivalent.
        ctx.connection().declareQueue(ch, "q.classic", true, false, false, Map.of("x-queue-type", "classic"));
        // And a quorum-default vhost refuses the explicit classic.
        broker.setDefaultQueueType("quorum");
        ctx.connection().declareQueue(ch, "q.quorum", true, false, false, Map.of());
        ctx.connection().declareQueue(ch, "q.quorum", true, false, false, Map.of("x-queue-type", "quorum"));
        AmqpException e = assertThrows(AmqpException.class, () -> ctx.connection().declareQueue(ch, "q.quorum", true,
                false, false, Map.of("x-queue-type", "classic")));
        assertTrue(e.getMessage().contains("received 'classic' but current is 'quorum'"), e.getMessage());
    }

    @Test
    void aQuorumQueueRefusesWhatRabbitMqRefuses() {
        Map<String, Object> quorum = Map.of("x-queue-type", "quorum");
        Map<String, Object> priority = new LinkedHashMap<>(quorum);
        priority.put("x-max-priority", 2);
        Object[][] cases = {
                {"exclusive", false, true, false, quorum},
                {"non-durable", false, false, false, quorum},
                {"auto-delete", true, false, true, quorum},
                {"x-max-priority", true, false, false, priority},
        };
        for (Object[] c : cases) {
            AmqpChannel ch = ctx.connection().openChannel();
            @SuppressWarnings("unchecked")
            Map<String, Object> args = (Map<String, Object>) c[4];
            AmqpException e = assertThrows(AmqpException.class, () -> ctx.connection().declareQueue(ch, "q." + c[0],
                    (Boolean) c[1], (Boolean) c[2], (Boolean) c[3], args));
            assertEquals(406, e.replyCode(), String.valueOf(c[0]));
            assertTrue(e.getMessage().contains(String.valueOf(c[0])), e.getMessage());
            assertFalse(broker.queueExists("q." + c[0]));
        }
    }
}
