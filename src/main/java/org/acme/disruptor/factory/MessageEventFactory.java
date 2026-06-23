package org.acme.disruptor.factory;

import com.lmax.disruptor.EventFactory;
import org.acme.disruptor.model.MessageEvent;

/**
 * Factory class responsible for instantiating the {@link MessageEvent} objects.
 * <p>
 * During startup, the LMAX Disruptor RingBuffer uses this factory to pre-populate the entire buffer
 * with event instances. This pre-allocation is a key performance feature of Disruptor, eliminating the
 * need to instantiate new object wrappers dynamically at runtime (which would trigger GC collection pauses).
 * </p>
 */
public class MessageEventFactory implements EventFactory<MessageEvent> {

    /**
     * Instantiates a new empty {@link MessageEvent}.
     *
     * @return a new pre-allocated instance of MessageEvent
     */
    @Override
    public MessageEvent newInstance() {
        return new MessageEvent();
    }
}
