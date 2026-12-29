package com.eventflow.config;

import com.eventflow.messaging.EventConsumer;
import com.eventflow.messaging.EventPublisher;
import com.eventflow.processor.EventProcessor;
import com.eventflow.repository.OrderDeliveryRepository;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "eventflow.messaging.enabled", havingValue = "true", matchIfMissing = true)
@EnableScheduling
public class RabbitMQConfig {

    public static final String EXCHANGE = "eventflow.exchange";
    public static final String QUEUE = "eventflow.order.queue";
    public static final String ROUTING_KEY = "order.created";

    public static final String DEAD_LETTER_QUEUE = "eventflow.order.dlq";

    @Bean
    Queue deadLetterQueue() {
        return QueueBuilder.durable(DEAD_LETTER_QUEUE).build();
    }

    @Bean
    DirectExchange orderExchange() {
        return new DirectExchange(EXCHANGE, true, false);
    }

    @Bean
    Queue orderQueue() {
        return QueueBuilder.durable(QUEUE)
                .maxLength(1000)
                .maxPriority(2)
                .overflow(QueueBuilder.Overflow.rejectPublish)
                .build();
    }

    @Bean
    Binding orderBinding(Queue orderQueue, DirectExchange orderExchange) {
        return BindingBuilder.bind(orderQueue).to(orderExchange).with(ROUTING_KEY);
    }

    @Bean
    EventPublisher eventPublisher(RabbitTemplate rabbit, OrderDeliveryRepository orders, MeterRegistry registry) {
        return new EventPublisher(rabbit, orders, registry.timer("eventflow.publish.confirm"));
    }

    @Bean
    EventConsumer eventConsumer(EventProcessor processor) {
        return new EventConsumer(processor);
    }
}
