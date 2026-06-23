package org.acme;

import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;
import org.junit.jupiter.api.Test;

import static io.restassured.RestAssured.given;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/**
 * Integration tests for {@link org.acme.disruptor.resource.DisruptorResource}.
 * Verifies that the REST endpoints function correctly and handle payloads as expected.
 */
@QuarkusTest
class DisruptorResourceTest {

    @Test
    void testStatusEndpoint() {
        given()
                .contentType(ContentType.JSON)
                .when()
                .get("/disruptor/status")
                .then()
                .statusCode(200)
                .body("bufferSize", is(1024))
                .body("remainingCapacity", is(1024))
                .body("usedCapacity", is(0));
    }

    @Test
    void testPublishEndpoint() {
        String payload = "Hello LMAX Disruptor Integration Test";

        given()
                .contentType(ContentType.JSON)
                .body(String.format("{\"message\": \"%s\"}", payload))
                .when()
                .post("/disruptor/publish")
                .then()
                .statusCode(200)
                .body("status", is("success"))
                .body("payload", is(payload));

        // Capacity check: since processing is asynchronous but fast,
        // used capacity should be 0 or 1, and remaining capacity should be close to 1024.
        given()
                .contentType(ContentType.JSON)
                .when()
                .get("/disruptor/status")
                .then()
                .statusCode(200)
                .body("bufferSize", is(1024))
                .body("remainingCapacity", greaterThanOrEqualTo(1023));
    }

    @Test
    void testPublishEndpointBadRequest() {
        // Test empty message payload
        given()
                .contentType(ContentType.JSON)
                .body("{\"message\": \"\"}")
                .when()
                .post("/disruptor/publish")
                .then()
                .statusCode(400)
                .body("error", is("Message payload cannot be empty"));
    }

    @Test
    void testStressEndpoint() {
        // Trigger a stress test with 3 threads and 5 messages per thread
        given()
                .contentType(ContentType.JSON)
                .queryParam("threads", 3)
                .queryParam("messagesPerThread", 5)
                .when()
                .post("/disruptor/stress")
                .then()
                .statusCode(200)
                .body("status", is("Stress test triggered"))
                .body("producerThreads", is(3))
                .body("messagesPerProducerThread", is(5))
                .body("totalMessages", is(15));
    }
}
