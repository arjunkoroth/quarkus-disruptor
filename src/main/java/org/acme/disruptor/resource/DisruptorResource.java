package org.acme.disruptor.resource;

import jakarta.inject.Inject;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.acme.disruptor.service.DisruptorService;
import org.jboss.logging.Logger;

import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * REST Resource exposing APIs to interact with and test the LMAX Disruptor.
 * <p>
 * This class exposes endpoints to:
 * <ul>
 * <li>Publish individual messages to the RingBuffer.</li>
 * <li>Check the capacity and status of the RingBuffer.</li>
 * <li>Trigger a concurrent stress test that spawns multiple parallel publisher
 * threads,
 * demonstrating the Multi-Producer, Single-Consumer (MPSC) pattern.</li>
 * </ul>
 * </p>
 */
@Path("/disruptor")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
public class DisruptorResource {

    private static final Logger LOG = Logger.getLogger(DisruptorResource.class);

    @Inject
    DisruptorService disruptorService;

    /**
     * Data Transfer Object (DTO) for publishing a message.
     */
    public static class PublishRequest {
        private String message;

        public String getMessage() {
            return message;
        }

        public void setMessage(String message) {
            this.message = message;
        }
    }

    /**
     * Publishes a single message to the LMAX Disruptor RingBuffer.
     * <p>
     * The thread handling this REST request (a Quarkus worker thread) acts as a
     * producer,
     * writing directly to the RingBuffer.
     * </p>
     *
     * @param request the request body containing the message payload
     * @return a JAX-RS Response indicating success
     */
    @POST
    @Path("/publish")
    public Response publishMessage(PublishRequest request) {
        if (request == null || request.getMessage() == null || request.getMessage().isBlank()) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", "Message payload cannot be empty"))
                    .build();
        }

        disruptorService.publish(request.getMessage());

        return Response.ok(Map.of(
                "status", "success",
                "message", "Message published to RingBuffer",
                "payload", request.getMessage())).build();
    }

    /**
     * Retrieves the current capacity status of the RingBuffer.
     *
     * @return JAX-RS response with buffer size and remaining slots
     */
    @GET
    @Path("/status")
    public Response getStatus() {
        int bufferSize = disruptorService.getBufferSize();
        long remaining = disruptorService.getRemainingCapacity();
        long used = bufferSize - remaining;

        return Response.ok(Map.of(
                "bufferSize", bufferSize,
                "remainingCapacity", remaining,
                "usedCapacity", used)).build();
    }

    /**
     * Triggers a stress test to demonstrate the Multi-Producer, Single-Consumer
     * behavior.
     * <p>
     * Spawns multiple parallel executor threads (Producers) that concurrently write
     * messages to the
     * Disruptor. In the logs, you will see multiple threads publishing events
     * concurrently,
     * while only one dedicated thread ("disruptor-consumer-thread-1") processes
     * them sequentially.
     * </p>
     *
     * @param threads           the number of parallel threads to spawn (default 5)
     * @param messagesPerThread number of messages each thread should write (default
     *                          10)
     * @return JAX-RS response indicating stress test start
     */
    @POST
    @Path("/stress")
    public Response triggerStressTest(
            @QueryParam("threads") @DefaultValue("5") int threads,
            @QueryParam("messagesPerThread") @DefaultValue("10") int messagesPerThread) {

        LOG.infof("Starting stress test: Spawning %d producer threads, each publishing %d messages...",
                threads, messagesPerThread);

        ExecutorService executor = Executors.newFixedThreadPool(threads);

        for (int i = 1; i <= threads; i++) {
            final int producerId = i;
            executor.submit(() -> {
                String threadName = Thread.currentThread().getName();
                Thread.currentThread().setName("stress-producer-thread-" + producerId);
                try {
                    for (int j = 1; j <= messagesPerThread; j++) {
                        String payload = String.format("Msg from Producer-%d #%d", producerId, j);
                        disruptorService.publish(payload);
                        // Small sleep to spread out the messages slightly
                        TimeUnit.MILLISECONDS.sleep(10);
                    }
                } catch (InterruptedException e) {
                    LOG.error("Producer thread was interrupted", e);
                    Thread.currentThread().interrupt();
                } finally {
                    // Restore original thread name
                    Thread.currentThread().setName(threadName);
                }
            });
        }

        // Shut down the executor service asynchronously
        executor.shutdown();

        return Response.ok(Map.of(
                "status", "Stress test triggered",
                "producerThreads", threads,
                "messagesPerProducerThread", messagesPerThread,
                "totalMessages", threads * messagesPerThread)).build();
    }
}
