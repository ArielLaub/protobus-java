package io.github.ariellaub.protobus;

/** How a service consumes. Immutable; each {@code with} method returns a copy. */
public final class MessageServiceOptions {
    public static final MessageServiceOptions DEFAULT =
            new MessageServiceOptions(null, RetryOptions.defaults(), true, null, null,
                    EventRetryOptions.none(), null);

    private final Integer maxConcurrent;
    private final RetryOptions retry;
    private final boolean lateAck;
    private final Long processingTimeoutMs;
    private final Integer maxPriority;
    private final EventRetryOptions eventRetry;
    private final QueueType queueType;

    private MessageServiceOptions(Integer maxConcurrent, RetryOptions retry, boolean lateAck, Long processingTimeoutMs,
                                  Integer maxPriority, EventRetryOptions eventRetry, QueueType queueType) {
        this.maxConcurrent = maxConcurrent;
        this.retry = retry;
        this.lateAck = lateAck;
        this.processingTimeoutMs = processingTimeoutMs;
        this.maxPriority = maxPriority;
        this.eventRetry = eventRetry;
        this.queueType = queueType;
    }

    /** Requests handled in parallel by this process: the queue's prefetch. Default 1. */
    public Integer maxConcurrent() {
        return maxConcurrent;
    }

    public RetryOptions retry() {
        return retry;
    }

    /**
     * Ack after the handler completes (the default) rather than on delivery. Acking
     * on delivery disables retry, dead-lettering and error replies: set it false
     * only for genuine at-most-once delivery.
     */
    public boolean lateAck() {
        return lateAck;
    }

    /** Per-request processing timeout; null for {@link Config#messageProcessingTimeout()}. */
    public Long processingTimeoutMs() {
        return processingTimeoutMs;
    }

    /** Declare the request queue as a priority queue with this {@code x-max-priority}; null for a plain queue. */
    public Integer maxPriority() {
        return maxPriority;
    }

    /** Retry for this service's EVENT subscriptions; off by default. */
    public EventRetryOptions eventRetry() {
        return eventRetry;
    }

    /**
     * The RabbitMQ queue type of every durable named queue this service declares:
     * the request queue, {@code <Service>.Events}, and the {@code .Retry} /
     * {@code .DLQ} of each. Null (the default) falls back to
     * {@link Config#queueType()} ({@code PROTOBUS_QUEUE_TYPE}), and with that unset
     * too no {@code x-queue-type} is sent: the pre-2.1.0 declaration.
     */
    public QueueType queueType() {
        return queueType;
    }

    public MessageServiceOptions withMaxConcurrent(int value) {
        return new MessageServiceOptions(value, retry, lateAck, processingTimeoutMs, maxPriority, eventRetry,
                queueType);
    }

    public MessageServiceOptions withRetry(RetryOptions value) {
        return new MessageServiceOptions(maxConcurrent, value, lateAck, processingTimeoutMs, maxPriority,
                eventRetry, queueType);
    }

    public MessageServiceOptions withLateAck(boolean value) {
        return new MessageServiceOptions(maxConcurrent, retry, value, processingTimeoutMs, maxPriority,
                eventRetry, queueType);
    }

    public MessageServiceOptions withProcessingTimeoutMs(long value) {
        return new MessageServiceOptions(maxConcurrent, retry, lateAck, value, maxPriority, eventRetry, queueType);
    }

    public MessageServiceOptions withMaxPriority(int value) {
        return new MessageServiceOptions(maxConcurrent, retry, lateAck, processingTimeoutMs, value,
                eventRetry, queueType);
    }

    public MessageServiceOptions withEventRetry(EventRetryOptions value) {
        return new MessageServiceOptions(maxConcurrent, retry, lateAck, processingTimeoutMs, maxPriority,
                value, queueType);
    }

    /**
     * Declare every durable named queue of this service with this
     * {@code x-queue-type}; null for the environment default. {@code QUORUM}
     * together with {@link #withMaxPriority} throws {@link InvalidQueueTypeError}
     * when the service is constructed. See {@link QueueType}.
     */
    public MessageServiceOptions withQueueType(QueueType value) {
        return new MessageServiceOptions(maxConcurrent, retry, lateAck, processingTimeoutMs, maxPriority, eventRetry,
                value);
    }
}
