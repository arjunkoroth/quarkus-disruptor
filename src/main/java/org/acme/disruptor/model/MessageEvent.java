package org.acme.disruptor.model;

/**
 * Represents the data structure that will carry our messages through the LMAX Disruptor RingBuffer.
 * <p>
 * In LMAX Disruptor, events are pre-allocated in the RingBuffer at startup to avoid garbage collection
 * overhead during runtime. When publishing, rather than creating new event instances, we retrieve a
 * pre-allocated event from the RingBuffer, update its fields with the new data, and publish it.
 * </p>
 */
public class MessageEvent {

    private String payload;
    private String producerThreadName;
    private long timestamp;

    /**
     * Retrieves the message payload.
     *
     * @return the payload content
     */
    public String getPayload() {
        return payload;
    }

    /**
     * Sets the message payload.
     *
     * @param payload the payload content
     */
    public void setPayload(String payload) {
        this.payload = payload;
    }

    /**
     * Retrieves the name of the thread that produced/published this event.
     *
     * @return the producer thread name
     */
    public String getProducerThreadName() {
        return producerThreadName;
    }

    /**
     * Sets the name of the thread that produced/published this event.
     *
     * @param producerThreadName the producer thread name
     */
    public void setProducerThreadName(String producerThreadName) {
        this.producerThreadName = producerThreadName;
    }

    /**
     * Retrieves the timestamp when the event was produced.
     *
     * @return the epoch millisecond timestamp
     */
    public long getTimestamp() {
        return timestamp;
    }

    /**
     * Sets the timestamp when the event was produced.
     *
     * @param timestamp the epoch millisecond timestamp
     */
    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    /**
     * Clears/resets the event properties to avoid memory leaks or state pollution.
     */
    public void clear() {
        this.payload = null;
        this.producerThreadName = null;
        this.timestamp = 0L;
    }

    @Override
    public String toString() {
        return "MessageEvent{" +
                "payload='" + payload + '\'' +
                ", producerThreadName='" + producerThreadName + '\'' +
                ", timestamp=" + timestamp +
                '}';
    }
}
