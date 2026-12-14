package com.eventflow.messaging;

import com.eventflow.config.RabbitMQConfig;
import com.eventflow.processor.EventProcessor;
import org.springframework.amqp.rabbit.annotation.RabbitListener;

public class EventConsumer {

    private final EventProcessor processor;

    public EventConsumer(EventProcessor processor) {
        this.processor = processor;
    }

    @RabbitListener(queues = RabbitMQConfig.QUEUE)
    public void receive(String eventId) {
        // AUTO acknowledges once the transactional processor has returned successfully.
        processor.process(eventId);
    }
}
