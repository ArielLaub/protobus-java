package io.github.ariellaub.protobus;

/**
 * A {@code queueType} the broker would refuse, refused before anything reaches it:
 * an unknown {@code PROTOBUS_QUEUE_TYPE}, or {@code quorum} together with
 * {@code maxPriority} (a quorum queue has no {@code x-max-priority}). Thrown when the
 * service is constructed. See {@link QueueType}.
 */
public class InvalidQueueTypeError extends ProtobusException {
    private static final long serialVersionUID = 1L;

    public InvalidQueueTypeError(String message) {
        super(message, null);
    }

    public InvalidQueueTypeError(String message, Throwable cause) {
        super(message, null, cause);
    }
}
