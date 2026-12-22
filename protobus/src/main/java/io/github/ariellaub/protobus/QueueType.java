package io.github.ariellaub.protobus;

import java.util.Locale;

/**
 * The RabbitMQ queue type a service declares its durable queues with.
 *
 * <p>RabbitMQ fixes a queue's type at declare time, and a redeclare whose
 * {@code x-queue-type} differs from the existing queue's is a 406
 * PRECONDITION_FAILED ("inequivalent arg 'x-queue-type'"). A declare WITHOUT the
 * argument is compared with the vhost's default queue type, so a service that never
 * names a type cannot start against a quorum queue on a vhost whose default is
 * classic. Naming the type removes that dependency on the vhost.
 *
 * <p>Applies to every durable NAMED queue protobus declares for a service: the
 * request queue {@code <Service>}, the event queue {@code <Service>.Events}, and the
 * retry ladder of each ({@code .Retry}, {@code .DLQ}). Anonymous queues (RPC
 * replies, stream cancels, anonymous event listeners) are exclusive and
 * auto-delete, which a quorum queue cannot be, so they never carry it.
 *
 * <p>Left unset (null, the default), no {@code x-queue-type} argument is sent at
 * all, which is byte-identical to every version before 2.1.0.
 *
 * @see MessageServiceOptions#withQueueType(QueueType)
 * @see Config#queueType()
 */
public enum QueueType {
    /** A replicated quorum queue. Has no {@code x-max-priority}; see {@link #assertAllowsMaxPriority}. */
    QUORUM("quorum"),
    /** A classic queue: RabbitMQ's default type unless the vhost says otherwise. */
    CLASSIC("classic");

    private final String value;

    QueueType(String value) {
        this.value = value;
    }

    /** The {@code x-queue-type} argument value: {@code quorum} or {@code classic}. */
    public String value() {
        return value;
    }

    @Override
    public String toString() {
        return value;
    }

    /**
     * The type named by {@code value} ({@code quorum} or {@code classic}, exactly).
     *
     * @throws InvalidQueueTypeError for anything else
     */
    public static QueueType parse(String value) {
        return parse(value, "queueType");
    }

    static QueueType parse(String value, String label) {
        for (QueueType t : values()) {
            if (t.value.equals(value)) return t;
        }
        throw new InvalidQueueTypeError(label + " must be one of 'quorum', 'classic' or unset, got "
                + (value == null ? "null" : "\"" + value + "\""));
    }

    /**
     * Parse {@code PROTOBUS_QUEUE_TYPE}. Unset, empty and {@code off} mean "no
     * x-queue-type"; {@code quorum} / {@code classic} (any case) name the type;
     * anything else is refused, so a typo fails the service at startup instead of
     * quietly declaring the vhost's default type.
     */
    static QueueType fromEnv(String raw) {
        if (raw == null) return null;
        String v = raw.trim().toLowerCase(Locale.ROOT);
        if (v.isEmpty() || v.equals("off")) return null;
        return parse(v, "PROTOBUS_QUEUE_TYPE");
    }

    /**
     * Quorum queues have no {@code x-max-priority}: they carry two built-in levels
     * (a message priority of 5 or more is high, anything else normal). Asking for
     * both is refused rather than resolved silently either way: dropping the
     * priority changes ordering the service asked for, and sending it fails the
     * declare.
     */
    static void assertAllowsMaxPriority(QueueType queueType, Integer maxPriority) {
        if (queueType == QUORUM && maxPriority != null) {
            throw new InvalidQueueTypeError("queueType 'quorum' cannot be combined with maxPriority (" + maxPriority
                    + "): a quorum queue does not accept x-max-priority. Quorum queues have two built-in priority "
                    + "levels (message priority >= 5 is high). Drop maxPriority, or use queueType 'classic'.");
        }
    }
}
