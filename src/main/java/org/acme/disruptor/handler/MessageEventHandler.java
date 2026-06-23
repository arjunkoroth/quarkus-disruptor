package org.acme.disruptor.handler;

import com.lmax.disruptor.EventHandler;
import org.acme.disruptor.model.MessageEvent;
import org.jboss.logging.Logger;

/**
 * Event consumer implementation of {@link EventHandler} that processes {@link MessageEvent}s.
 * <p>
 * This class represents the single consumer thread (the Single Queue Consumer) in our Multi-Producer,
 * Single-Consumer (MPSC) architecture. When the LMAX Disruptor is running, a single dedicated thread
 * will invoke {@link #onEvent(MessageEvent, long, boolean)} sequentially for each event in the RingBuffer.
 * </p>
 * <p>
 * In accordance with the single-threaded consumption model, we log the details of each processed event,
 * including the consumer thread name, the publishing thread name, and the event payload. This clearly
 * demonstrates that while multiple concurrent threads publish to the RingBuffer, all events are consumed
 * and executed by a single, serialized thread.
 * </p>
 */
public class MessageEventHandler implements EventHandler<MessageEvent> {

    private static final Logger LOG = Logger.getLogger(MessageEventHandler.class);

    /**
     * Callback method invoked by the Disruptor's single dedicated event processing thread.
     *
     * @param event      the {@link MessageEvent} published to the RingBuffer
     * @param sequence   the sequence number of the event being processed
     * @param endOfBatch {@code true} if this event is the last in a batch from the RingBuffer
     * @throws Exception if any error occurs during event processing
     */
    @Override
    public void onEvent(MessageEvent event, long sequence, boolean endOfBatch) throws Exception {
        String consumerThread = Thread.currentThread().getName();
        String producerThread = event.getProducerThreadName();
        String payload = event.getPayload();
        long latency = System.currentTimeMillis() - event.getTimestamp();

        LOG.infof("[CONSUMER] Processed event sequentially on thread '%s' | Sequence: %d | Producer: '%s' | Payload: '%s' | Latency: %d ms | EndOfBatch: %b",
                consumerThread, sequence, producerThread, payload, latency, endOfBatch);

        // Clear the event properties to allow GC of values and prevent memory leaks.
        event.clear();
    }
}
