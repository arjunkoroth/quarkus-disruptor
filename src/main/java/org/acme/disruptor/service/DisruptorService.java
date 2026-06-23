package org.acme.disruptor.service;

import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.EventTranslatorOneArg;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import org.acme.disruptor.factory.MessageEventFactory;
import org.acme.disruptor.handler.MessageEventHandler;
import org.acme.disruptor.model.MessageEvent;
import org.jboss.logging.Logger;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Service that integrates and manages the lifecycle of the LMAX Disruptor in the Quarkus container.
 * <p>
 * This class implements the Multi-Producer, Single-Consumer (MPSC) pattern. It initializes
 * the Disruptor with {@link ProducerType#MULTI} because multiple threads (e.g. HTTP threads) will
 * concurrently publish events. It assigns a single {@link MessageEventHandler} to consume the events,
 * which ensures that the processing of events remains strictly single-threaded.
 * </p>
 * <p>
 * The Disruptor lifecycle is managed using CDI events:
 * <ul>
 *   <li>{@link StartupEvent}: Bootstraps and starts the Disruptor.</li>
 *   <li>{@link ShutdownEvent}: Gracefully shuts down the Disruptor, ensuring all pending events are processed.</li>
 * </ul>
 * </p>
 */
@ApplicationScoped
public class DisruptorService {

    private static final Logger LOG = Logger.getLogger(DisruptorService.class);

    // Ring buffer size MUST be a power of 2
    private static final int BUFFER_SIZE = 1024;

    private Disruptor<MessageEvent> disruptor;
    private RingBuffer<MessageEvent> ringBuffer;

    /**
     * Translator to publish messages into the Disruptor RingBuffer.
     * <p>
     * Translators are a thread-safe way of populating events in the ring buffer. Instead of manually
     * claiming sequences and committing, the translator encapsulates the translation logic.
     * </p>
     */
    private static final EventTranslatorOneArg<MessageEvent, String> TRANSLATOR =
            (event, sequence, payload) -> {
                event.setPayload(payload);
                event.setProducerThreadName(Thread.currentThread().getName());
                event.setTimestamp(System.currentTimeMillis());
            };

    /**
     * Listens for application startup to initialize and start the LMAX Disruptor.
     *
     * @param event the Quarkus startup event
     */
    public void onStart(@Observes StartupEvent event) {
        LOG.info("Initializing LMAX Disruptor...");

        // Custom ThreadFactory to name the single consumer thread clearly in the log files
        ThreadFactory threadFactory = new ThreadFactory() {
            private final AtomicInteger counter = new AtomicInteger(1);
            @Override
            public Thread newThread(Runnable r) {
                Thread t = new Thread(r, "disruptor-consumer-thread-" + counter.getAndIncrement());
                t.setDaemon(true);
                return t;
            }
        };

        // Construct the Disruptor:
        // 1. MessageEventFactory: instantiates empty events to pre-populate the buffer.
        // 2. BUFFER_SIZE: size of ring buffer (must be power of 2).
        // 3. threadFactory: thread factory for event processor threads.
        // 4. ProducerType.MULTI: indicates that multiple threads will publish to the ring buffer.
        // 5. BlockingWaitStrategy: CPU-friendly waiting strategy for the consumer when the ring buffer is empty.
        this.disruptor = new Disruptor<>(
                new MessageEventFactory(),
                BUFFER_SIZE,
                threadFactory,
                ProducerType.MULTI,
                new BlockingWaitStrategy()
        );

        // Register our single consumer handler.
        // Since we register only one handler directly, the Disruptor will allocate exactly one thread
        // to execute it, achieving a single-threaded queue consumer.
        this.disruptor.handleEventsWith(new MessageEventHandler());

        // Start the Disruptor (this starts the consumer thread)
        this.disruptor.start();

        // Retrieve the RingBuffer for publishing events
        this.ringBuffer = this.disruptor.getRingBuffer();

        LOG.info("LMAX Disruptor started successfully.");
    }

    /**
     * Listens for application shutdown to stop the LMAX Disruptor cleanly.
     *
     * @param event the Quarkus shutdown event
     */
    public void onStop(@Observes ShutdownEvent event) {
        if (this.disruptor != null) {
            LOG.info("Shutting down LMAX Disruptor...");
            // shutdown() is a blocking call that waits until all events currently in the RingBuffer
            // have been processed by the consumer.
            this.disruptor.shutdown();
            LOG.info("LMAX Disruptor shut down successfully.");
        }
    }

    /**
     * Publishes a message payload to the Disruptor's RingBuffer.
     * <p>
     * This method is thread-safe and can be called concurrently by multiple threads. It translates
     * the incoming payload into a {@link MessageEvent} using the pre-allocated ring buffer slots.
     * </p>
     *
     * @param payload the message content to publish
     */
    public void publish(String payload) {
        if (this.ringBuffer == null) {
            throw new IllegalStateException("Disruptor RingBuffer is not initialized yet.");
        }
        LOG.infof("[PRODUCER] Thread '%s' publishing payload: '%s'", Thread.currentThread().getName(), payload);
        this.ringBuffer.publishEvent(TRANSLATOR, payload);
    }

    /**
     * Returns the remaining capacity of the RingBuffer.
     * Helpful for monitoring buffer usage.
     *
     * @return the number of available slots in the RingBuffer
     */
    public long getRemainingCapacity() {
        return this.ringBuffer != null ? this.ringBuffer.remainingCapacity() : 0;
    }

    /**
     * Returns the total capacity of the RingBuffer.
     *
     * @return total ring buffer size
     */
    public int getBufferSize() {
        return BUFFER_SIZE;
    }
}
